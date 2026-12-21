package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

func ms(value int) time.Duration { return time.Duration(value) * time.Millisecond }

func waitUntil(ctx context.Context, when time.Time) bool {
	timer := time.NewTimer(time.Until(when))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

type offeredJob struct {
	Tenant string
	At     time.Duration
}

func workload(cfg scenario) []offeredJob {
	var jobs []offeredJob
	for _, phase := range cfg.Load {
		for _, tenant := range cfg.Tenants {
			rate := phase.Rates[tenant.Name]
			for i := 0; rate > 0; i++ {
				at := ms(phase.FromMS) + time.Duration(i)*time.Second/time.Duration(rate)
				if at >= ms(phase.ToMS) {
					break
				}
				jobs = append(jobs, offeredJob{tenant.Name, at})
			}
		}
	}
	sort.SliceStable(jobs, func(i, j int) bool { return jobs[i].At < jobs[j].At })
	return jobs
}

type receiver struct {
	queue                                                 queue
	cfg                                                   scenario
	jobs                                                  []offeredJob
	start                                                 atomic.Pointer[time.Time]
	crashOnce                                             atomic.Bool
	crashID                                               atomic.Int64
	replayedCrash                                         atomic.Bool
	crashHit                                              chan int
	replays, requests, faultResponses, ambiguousResponses atomic.Int64
}

func (r *receiver) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if len(req.URL.Path) < 2 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	id, err := strconv.Atoi(req.URL.Path[1:])
	start := r.start.Load()
	if req.Method != http.MethodPost || err != nil || id < 0 || id >= len(r.jobs) || start == nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	r.requests.Add(1)
	elapsed := time.Since(*start)
	delay, status := r.cfg.HealthyMS, http.StatusNoContent
	for _, fault := range r.cfg.Faults {
		if elapsed >= ms(fault.FromMS) && elapsed < ms(fault.ToMS) &&
			(fault.Tenant == "" || fault.Tenant == r.jobs[id].Tenant) {
			delay, status = fault.DelayMS, fault.Status
			break
		}
	}
	if !waitUntil(req.Context(), time.Now().Add(ms(delay))) {
		return
	}
	if status != http.StatusNoContent {
		r.faultResponses.Add(1)
		w.WriteHeader(status)
		return
	}

	applied, err := r.queue.apply(req.Context(), strconv.Itoa(id))
	if err != nil || applied < 0 {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	if applied == 0 {
		r.replays.Add(1)
		if r.crashID.Load() == int64(id)+1 {
			r.replayedCrash.Store(true)
		}
	}
	if applied == 1 && r.cfg.Crash != nil && elapsed >= ms(r.cfg.Crash.AfterMS) &&
		elapsed < ms(r.cfg.RestoreMS) && req.Header.Get("Queue-Recovery-Worker") == "0" &&
		r.crashOnce.CompareAndSwap(false, true) {
		r.crashID.Store(int64(id) + 1)
		r.crashHit <- id
		// Hold the response until the connection closes. The child cannot ack.
		<-req.Context().Done()
		return
	}
	if applied == 1 && r.cfg.DuplicateEach > 0 && id%r.cfg.DuplicateEach == 0 {
		r.ambiguousResponses.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type event struct {
	AtMS int64  `json:"at_ms"`
	Kind string `json:"kind"`
	Job  *int   `json:"job_id,omitempty"`
}

func runTrial(parent context.Context, client *redis.Client, redisURL string, cfg scenario, p policy, seed uint64, includeJobs bool) (trialResult, error) {
	var idBytes [12]byte
	if _, err := rand.Read(idBytes[:]); err != nil {
		return trialResult{}, err
	}
	id := hex.EncodeToString(idBytes[:])
	q := newQueue(client, id, p, cfg.Tenants)
	q.trackAttempts = includeJobs
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := q.clear(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "cleanup for trial %s: %v\n", id, err)
		}
	}()

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return trialResult{}, err
	}
	jobs := workload(cfg)
	fixture := &receiver{queue: q, cfg: cfg, jobs: jobs, crashHit: make(chan int, 1)}
	server := &http.Server{Handler: fixture, ReadHeaderTimeout: time.Second}
	go func() { _ = server.Serve(listener) }()
	defer server.Close()

	workerCtx, stopWorkers := context.WithCancel(parent)
	children := make([]*process, cfg.WorkerGroups)
	defer func() {
		stopWorkers()
		for _, child := range children {
			if child != nil {
				<-child.done
			}
		}
	}()
	spawn := func(group int) error {
		size := cfg.Workers / cfg.WorkerGroups
		if group < cfg.Workers%cfg.WorkerGroups {
			size++
		}
		spec := workerSpec{RedisURL: redisURL, TrialID: id, Receiver: "http://" + listener.Addr().String(),
			Group: group, Count: size, Policy: p, Seed: seed, Config: cfg, TrackAttempts: includeJobs}
		child, err := startProcess(workerCtx, spec)
		if err == nil {
			children[group] = child
		}
		return err
	}
	for group := range children {
		if err := spawn(group); err != nil {
			return trialResult{}, err
		}
	}

	start := time.Now().Add(40 * time.Millisecond)
	fixture.start.Store(&start)
	ctx, cancel := context.WithDeadline(parent, start.Add(ms(cfg.DeadlineMS)))
	defer cancel()
	producer := make(chan error, 1)
	go func() {
		for id, job := range jobs {
			if !waitUntil(ctx, start.Add(job.At)) {
				producer <- ctx.Err()
				return
			}
			if err := q.enqueue(ctx, id, job.Tenant); err != nil {
				producer <- err
				return
			}
		}
		producer <- nil
	}()
	defer func() {
		cancel()
		if producer != nil {
			<-producer
		}
	}()

	var events []event
	var samples []sample
	var restartAt time.Time
	var producerDone bool
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	lastSample := time.Time{}
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case err := <-producer:
			producer = nil
			if err != nil && ctx.Err() == nil {
				return trialResult{}, fmt.Errorf("enqueue: %w", err)
			}
			producerDone = err == nil
		case crashID := <-fixture.crashHit:
			child := children[0]
			if err := child.cmd.Process.Kill(); err != nil {
				return trialResult{}, fmt.Errorf("kill target worker: %w", err)
			}
			<-child.done
			children[0] = nil
			events = append(events, event{time.Since(start).Milliseconds(), "worker-killed-after-effect", &crashID})
			restartAt = time.Now().Add(ms(cfg.Crash.RestartMS))
		case now := <-tick.C:
			for group, child := range children {
				if child == nil {
					continue
				}
				select {
				case err := <-child.done:
					return trialResult{}, fmt.Errorf("worker process %d exited before trial ended: %v", group, err)
				default:
				}
			}
			if !restartAt.IsZero() && !now.Before(restartAt) {
				if err := spawn(0); err != nil {
					return trialResult{}, err
				}
				restartAt = time.Time{}
				events = append(events, event{time.Since(start).Milliseconds(), "worker-restarted", nil})
			}
			if err := q.advance(ctx, p, cfg.MaxAttempts); err != nil {
				if ctx.Err() != nil {
					break loop
				}
				return trialResult{}, fmt.Errorf("advance queue: %w", err)
			}
			if !now.Before(start) && now.Sub(lastSample) >= 100*time.Millisecond {
				point, err := q.sample(ctx, now.Sub(start).Milliseconds())
				if err != nil {
					if ctx.Err() != nil {
						break loop
					}
					return trialResult{}, err
				}
				samples = append(samples, point)
				lastSample = now
				if producerDone && point.Completed+point.Dead == int64(len(jobs)) && restartAt.IsZero() {
					break loop
				}
			}
		}
	}

	stopWorkers()
	for _, child := range children {
		if child != nil {
			<-child.done
		}
	}
	// Unfinished requests have had their connections closed by child shutdown.
	shutdownCtx, stopShutdown := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopShutdown()
	if err := server.Shutdown(shutdownCtx); err != nil {
		return trialResult{}, err
	}
	if parent.Err() != nil {
		return trialResult{}, parent.Err()
	}
	verifyCtx, verifyCancel := context.WithTimeout(parent, 3*time.Second)
	defer verifyCancel()
	snapshot, err := q.snapshot(verifyCtx)
	if err != nil {
		return trialResult{}, err
	}
	if len(snapshot.accepted) == 0 {
		return trialResult{}, errors.New("trial did not accept any jobs")
	}
	result := summarize(cfg, p, seed, jobs, start, snapshot)
	if includeJobs {
		result.Jobs = collectJobOutcomes(jobs, start, snapshot)
		trace, err := q.client.LRange(verifyCtx, q.key("attempt-trace"), 0, -1).Result()
		if err != nil {
			return trialResult{}, err
		}
		if err := attachJobTrace(result.Jobs, start, trace); err != nil {
			return trialResult{}, err
		}
	}
	result.Samples, result.Events = samples, events
	result.ReceiverRequests = fixture.requests.Load()
	result.FaultResponses = fixture.faultResponses.Load()
	result.AmbiguousResponses = fixture.ambiguousResponses.Load()
	result.Replays = fixture.replays.Load()
	result.CrashJobReplayed = fixture.replayedCrash.Load()
	if cfg.Crash != nil && (len(events) != 2 || !result.CrashJobReplayed || result.ExpiredLeases < 1) {
		result.Invariants = append(result.Invariants, "did not demonstrate a crash, lease expiry, replay of the targeted job, and worker restart")
	}
	if cfg.DuplicateEach > 0 && result.AmbiguousResponses == 0 {
		result.Invariants = append(result.Invariants, "did not exercise the failure-after-effect path")
	}
	for _, fault := range cfg.Faults {
		if fault.DelayMS > cfg.RequestMS && result.ClientTimeouts == 0 {
			result.Invariants = append(result.Invariants, "slow receiver window did not exercise a client deadline")
			break
		}
	}
	result.evaluate(cfg.Limits)
	return result, nil
}
