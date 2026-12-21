package main

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func useTestStreams(t *testing.T, selected driver) (engineSpec, engine) {
	t.Helper()
	address := os.Getenv("QUEUE_RECOVERY_TEST_REDIS")
	if address == "" {
		t.Skip("run scripts/run-local.sh test to start isolated Redis")
	}
	options, err := redis.ParseURL(address)
	if err != nil || options.Network != "unix" {
		t.Fatalf("integration test requires a private Redis Unix socket: %v", err)
	}
	spec := engineSpec{Driver: selected, Endpoint: options.Addr,
		Namespace: "test-" + strconv.FormatInt(time.Now().UnixNano(), 10), LeaseMS: 65}
	broker, err := openEngine(t.Context(), spec, "producer", true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(broker.close)
	return spec, broker
}

func TestRedisStreamGuardFencesReusedOwnerName(t *testing.T) {
	spec, broker := useTestStreams(t, fencedStreams)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	result, err := staleHandoff(ctx, spec, broker, 1, true)
	if err != nil || len(result.Problems) != 0 || result.StaleAckAllowed == nil || *result.StaleAckAllowed ||
		result.Applied != 1 || result.Acknowledged != 1 {
		t.Fatalf("same-name obsolete generation was not fenced: %+v, %v", result, err)
	}
}

func TestRedisStreamGuardRejectsExpiredUnclaimedDelivery(t *testing.T) {
	spec, broker := useTestStreams(t, fencedStreams)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	worker, err := openEngine(ctx, spec, "worker", false)
	if err != nil {
		t.Fatal(err)
	}
	defer worker.close()
	if err := broker.publish(ctx, 1); err != nil {
		t.Fatal(err)
	}
	item, err := pullUntil(ctx, worker)
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(ctx, time.Now().Add(ms(spec.LeaseMS+20)))
	if ok, err := item.acknowledge(ctx); err != nil || ok {
		t.Fatalf("expired delivery settled without a live lease: %v, %v", ok, err)
	}
	reclaimed, err := pullUntil(ctx, worker)
	if err != nil || reclaimed.ID != item.ID {
		t.Fatalf("message was not reclaimed: %+v, %v", reclaimed, err)
	}
	if ok, err := reclaimed.acknowledge(ctx); err != nil || !ok {
		t.Fatalf("new generation cannot settle: %v, %v", ok, err)
	}
}

func TestNativeRedisStreamControlAcceptsSameNameObsoleteDelivery(t *testing.T) {
	spec, broker := useTestStreams(t, streams)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	result, err := staleHandoff(ctx, spec, broker, 1, true)
	if err != nil || len(result.Problems) != 0 || result.StaleAckAllowed == nil ||
		!*result.StaleAckAllowed || result.Missing != 1 || result.Broker != (engineState{}) {
		t.Fatalf("native control did not lose the unprocessed job after stale acknowledgment: %+v, %v", result, err)
	}
}
