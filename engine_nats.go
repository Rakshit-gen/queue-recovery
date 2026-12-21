package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func startJetStream(ctx context.Context, binary, directory string) (string, func(), error) {
	if binary == "" {
		binary = "nats-server"
	}
	log, err := os.Create(filepath.Join(directory, "nats.log"))
	if err != nil {
		return "", nil, err
	}
	defer log.Close()
	cmd := exec.Command(binary, "-a", "127.0.0.1", "-p", "-1", "-js", "-sd", directory, "--ports_file_dir", directory)
	cmd.Stdout, cmd.Stderr = log, log
	child, err := startManagedProcess(cmd)
	if err != nil {
		return "", nil, fmt.Errorf("start local nats-server (use -nats-server to set the path): %w", err)
	}
	ready, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	portsPattern := filepath.Join(directory, fmt.Sprintf("*_%d.ports", cmd.Process.Pid))
	for ready.Err() == nil {
		select {
		case <-child.done:
			output, _ := os.ReadFile(log.Name())
			return "", nil, fmt.Errorf("nats-server exited: %v\n%s", child.err, output)
		default:
		}
		ports, err := filepath.Glob(portsPattern)
		if err != nil {
			_ = child.kill()
			return "", nil, err
		}
		if len(ports) == 1 {
			data, _ := os.ReadFile(ports[0])
			var parsed struct {
				NATS []string `json:"nats"`
			}
			if json.Unmarshal(data, &parsed) == nil && len(parsed.NATS) == 1 {
				endpoint, err := url.Parse(parsed.NATS[0])
				if err == nil && endpoint.Scheme == "nats" && endpoint.Hostname() == "127.0.0.1" && endpoint.Port() != "" {
					return endpoint.String(), func() { _ = child.kill() }, nil
				}
			}
		}
		waitUntil(ready, time.Now().Add(10*time.Millisecond))
	}
	_ = child.kill()
	return "", nil, fmt.Errorf("nats-server readiness: %w", ready.Err())
}

type jetStreamEngine struct {
	conn     *nats.Conn
	js       jetstream.JetStream
	subject  string
	consumer jetstream.Consumer
}

const jetConsumer = "workers"

func openJetStream(ctx context.Context, spec engineSpec, create bool) (*jetStreamEngine, error) {
	conn, err := nats.Connect(spec.Endpoint, nats.Timeout(time.Second), nats.NoReconnect())
	if err != nil {
		return nil, err
	}
	closeOnError := true
	defer func() {
		if closeOnError {
			conn.Close()
		}
	}()
	js, err := jetstream.New(conn)
	if err != nil {
		return nil, err
	}
	subject := "queue-recovery." + spec.Namespace
	var consumer jetstream.Consumer
	if create {
		stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
			Name: spec.Namespace, Subjects: []string{subject}, Retention: jetstream.WorkQueuePolicy,
			Storage: jetstream.MemoryStorage, Replicas: 1,
		})
		if err != nil {
			return nil, err
		}
		consumer, err = stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
			Durable: jetConsumer, AckPolicy: jetstream.AckExplicitPolicy, AckWait: ms(spec.LeaseMS),
			MaxAckPending: 4096, MaxDeliver: -1,
		})
		if err != nil {
			return nil, err
		}
	} else {
		consumer, err = js.Consumer(ctx, spec.Namespace, jetConsumer)
		if err != nil {
			return nil, err
		}
	}
	closeOnError = false
	return &jetStreamEngine{conn, js, subject, consumer}, nil
}

func (e *jetStreamEngine) publish(ctx context.Context, id uint64) error {
	_, err := e.js.Publish(ctx, e.subject, []byte(strconv.FormatUint(id, 10)))
	return err
}

func (e *jetStreamEngine) pull(ctx context.Context) (delivery, error) {
	if err := ctx.Err(); err != nil {
		return delivery{}, err
	}
	msg, err := e.consumer.Next(jetstream.FetchMaxWait(25 * time.Millisecond))
	if errors.Is(err, nats.ErrTimeout) || errors.Is(err, jetstream.ErrNoMessages) {
		return delivery{}, emptyPull
	}
	if err != nil {
		return delivery{}, err
	}
	id, err := strconv.ParseUint(string(msg.Data()), 10, 64)
	if err != nil {
		return delivery{}, fmt.Errorf("decode JetStream delivery: %w", err)
	}
	return delivery{ID: id, acknowledge: func(ctx context.Context) (bool, error) {
		err := msg.DoubleAck(ctx)
		return err == nil, err
	}}, nil
}

func (e *jetStreamEngine) state(ctx context.Context) (engineState, error) {
	info, err := e.consumer.Info(ctx)
	if err != nil {
		return engineState{}, err
	}
	return engineState{Ready: info.NumPending, Pending: uint64(info.NumAckPending)}, nil
}

func (e *jetStreamEngine) close() { e.conn.Close() }
