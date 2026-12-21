package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

type driver string

const (
	streams       driver = "redis-streams"
	fencedStreams driver = "redis-streams-fenced"
	jetStream     driver = "jetstream"
)

var engineDrivers = []driver{streams, fencedStreams, jetStream}

type engineSpec struct {
	Driver    driver
	Endpoint  string
	Namespace string
	LeaseMS   int
}

type delivery struct {
	ID          uint64
	acknowledge func(context.Context) (bool, error)
}

type engineState struct {
	Ready   uint64 `json:"ready"`
	Pending uint64 `json:"pending"`
}

// Each Open call represents a new worker identity. An adapter must issue a
// broker-confirmed Publish or Acknowledge and distinguish empty pulls from errors.
type engine interface {
	publish(context.Context, uint64) error
	pull(context.Context) (delivery, error)
	state(context.Context) (engineState, error)
	close()
}

var emptyPull = errors.New("no delivery available")

func openEngine(ctx context.Context, spec engineSpec, owner string, create bool) (engine, error) {
	switch spec.Driver {
	case streams, fencedStreams:
		return openRedisEngine(ctx, spec, owner, create)
	case jetStream:
		return openJetStream(ctx, spec, create)
	default:
		return nil, fmt.Errorf("unknown engine %q", spec.Driver)
	}
}

func pullUntil(ctx context.Context, broker engine) (delivery, error) {
	for ctx.Err() == nil {
		item, err := broker.pull(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return delivery{}, ctx.Err()
			}
			if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
				return delivery{}, context.DeadlineExceeded
			}
		}
		if !errors.Is(err, emptyPull) {
			return item, err
		}
		waitUntil(ctx, time.Now().Add(2*time.Millisecond))
	}
	return delivery{}, ctx.Err()
}

type engineFixture struct {
	spec engineSpec
	stop func()
}

func startEngineFixture(ctx context.Context, selected driver, natsServer string, leaseMS int) (engineFixture, error) {
	root, err := os.MkdirTemp("/tmp", "qr-engine-")
	if err != nil {
		return engineFixture{}, err
	}
	var endpoint string
	var stop func()
	if selected == jetStream {
		endpoint, stop, err = startJetStream(ctx, natsServer, root)
	} else {
		endpoint = filepath.Join(root, "redis.sock")
		var child *storageProcess
		child, err = launchStorage(ctx, root, endpoint, "off")
		if err == nil {
			stop = func() { _ = child.kill() }
		}
	}
	if err != nil {
		os.RemoveAll(root)
		return engineFixture{}, err
	}
	return engineFixture{
		spec: engineSpec{Driver: selected, Endpoint: endpoint, LeaseMS: leaseMS},
		stop: func() {
			stop()
			os.RemoveAll(root)
		},
	}, nil
}
