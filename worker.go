package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	randv2 "math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

type policy string

const (
	fixed        policy = "fixed"
	budgetedFIFO policy = "budgeted-fifo"
	budgeted     policy = "budgeted"
	fair         policy = "fair"
)

var policies = []policy{fixed, budgetedFIFO, budgeted, fair}

type workerSpec struct {
	RedisURL      string
	TrialID       string
	Receiver      string
	Group         int
	Count         int
	Policy        policy
	Seed          uint64
	Config        scenario
	TrackAttempts bool
}

func openRedis(url string) (*redis.Client, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, errors.New("invalid Redis connection URL")
	}
	opts.MaxRetries = -1 // An ambiguous queue transition invalidates the trial.
	opts.ContextTimeoutEnabled = true
	return redis.NewClient(opts), nil
}

func retryDelay(p policy, seed uint64, job claim) time.Duration {
	if p == fixed {
		return 40 * time.Millisecond
	}
	id, _ := strconv.ParseUint(job.ID, 10, 32)
	ceiling := (150 * time.Millisecond) << min(job.Attempt-1, 3)
	rng := randv2.New(randv2.NewPCG(seed, id<<32|uint64(job.Attempt)))
	return ceiling/2 + time.Duration(rng.Int64N(int64(ceiling/2)))
}

func runWorker(ctx context.Context, input io.Reader) error {
	var spec workerSpec
	if err := json.NewDecoder(io.LimitReader(input, 1<<20)).Decode(&spec); err != nil {
		return errors.New("invalid internal worker configuration")
	}
	endpoint, err := url.Parse(spec.Receiver)
	if err != nil || endpoint.Scheme != "http" || endpoint.Hostname() != "127.0.0.1" ||
		endpoint.Port() == "" || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.User != nil {
		return errors.New("worker receiver must be the local HTTP fixture")
	}
	if err := spec.Config.validate(); err != nil {
		return fmt.Errorf("invalid worker scenario: %w", err)
	}
	if spec.Group < 0 || spec.Group >= spec.Config.WorkerGroups || spec.Count < 1 ||
		spec.Count > spec.Config.Workers || !slices.Contains(policies, spec.Policy) {
		return errors.New("invalid worker group")
	}
	client, err := openRedis(spec.RedisURL)
	if err != nil {
		return err
	}
	defer client.Close()
	probe, cancelProbe := context.WithTimeout(ctx, 3*time.Second)
	err = client.Ping(probe).Err()
	cancelProbe()
	if err != nil {
		return fmt.Errorf("worker Redis connection: %w", err)
	}

	q := newQueue(client, spec.TrialID, spec.Policy, spec.Config.Tenants)
	q.trackAttempts = spec.TrackAttempts
	transport := &http.Transport{MaxIdleConnsPerHost: spec.Count}
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{
		Transport:     transport,
		Timeout:       ms(spec.Config.RequestMS),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var group sync.WaitGroup
	errs := make(chan error, 1)
	fmt.Println("ready")
	for range spec.Count {
		group.Go(func() {
			err := workerLoop(ctx, q, httpClient, spec)
			if err != nil && ctx.Err() == nil {
				select {
				case errs <- err:
				default:
				}
				cancel()
			}
		})
	}
	<-ctx.Done()
	group.Wait()
	select {
	case err := <-errs:
		return err
	default:
		return nil
	}
}

func workerLoop(ctx context.Context, q queue, client *http.Client, spec workerSpec) error {
	groupName := strconv.Itoa(spec.Group)
	for claims := 0; ctx.Err() == nil; {
		job, err := q.claim(ctx, spec.Config.LeaseMS, claims%4 == 3)
		if errors.Is(err, redis.Nil) {
			waitUntil(ctx, time.Now().Add(3*time.Millisecond))
			continue
		}
		if err != nil {
			return err
		}
		claims++
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, spec.Receiver+"/"+job.ID, nil)
		if err != nil {
			return err
		}
		req.Header.Set("Queue-Recovery-Worker", groupName)
		response, requestErr := client.Do(req)
		delay := retryDelay(spec.Policy, spec.Seed, job).Milliseconds()
		if response != nil {
			response.Body.Close()
			switch response.StatusCode {
			case http.StatusNoContent:
				delay = -1
			case http.StatusTooManyRequests, http.StatusServiceUnavailable:
			default:
				return fmt.Errorf("receiver returned %d for job %s", response.StatusCode, job.ID)
			}
		} else if requestErr != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		var timeout net.Error
		timedOut := errors.As(requestErr, &timeout) && timeout.Timeout()
		if _, err := q.settle(ctx, job, delay, spec.Config.MaxAttempts, timedOut); err != nil {
			return err
		}
	}
	return nil
}

type process struct {
	cmd  *exec.Cmd
	done chan error
}

func startProcess(ctx context.Context, spec workerSpec) (*process, error) {
	child, err := startFixtureProcess(ctx, "__worker", spec)
	if err != nil {
		return nil, fmt.Errorf("worker process %d: %w", spec.Group, err)
	}
	return child, nil
}

func startFixtureProcess(ctx context.Context, command string, spec any) (*process, error) {
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	return startFixtureCommand(ctx, self, []string{command}, spec)
}

func startFixtureCommand(ctx context.Context, executable string, args []string, spec any) (*process, error) {
	data, err := json.Marshal(spec)
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, executable, args...)
	cmd.Stdin = bytes.NewReader(data)
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	child := &process{cmd: cmd, done: make(chan error, 1)}
	ready := make(chan bool, 1)
	go func() {
		reader := bufio.NewReader(stdout)
		line, _ := reader.ReadString('\n')
		ready <- line == "ready\n"
		_, _ = io.Copy(io.Discard, reader)
		child.done <- cmd.Wait()
		close(child.done)
	}()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case ok := <-ready:
		if ok {
			return child, nil
		}
	case <-ctx.Done():
	case <-timer.C:
	}
	_ = cmd.Process.Kill()
	<-child.done
	return nil, errors.New("child process did not become ready")
}
