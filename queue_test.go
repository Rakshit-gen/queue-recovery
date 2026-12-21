package main

import (
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func testQueue(t *testing.T, p policy) queue {
	t.Helper()
	url := os.Getenv("QUEUE_RECOVERY_TEST_REDIS")
	if url == "" {
		t.Skip("run scripts/run-local.sh test to start isolated Redis")
	}
	client, err := openRedis(url)
	if err != nil {
		t.Fatal(err)
	}
	q := newQueue(client, "test-"+strconv.FormatInt(time.Now().UnixNano(), 10), p,
		[]tenantConfig{{"busy"}, {"quiet"}})
	t.Cleanup(func() {
		if err := q.clear(context.Background()); err != nil {
			t.Error(err)
		}
		client.Close()
	})
	return q
}

func TestLeaseRecoveryFencesExpiredClaim(t *testing.T) {
	q := testQueue(t, budgeted)
	ctx := t.Context()
	if err := q.enqueue(ctx, 0, "busy"); err != nil {
		t.Fatal(err)
	}
	original, err := q.claim(ctx, 40, false)
	if err != nil || original.Attempt != 1 {
		t.Fatalf("first claim = %+v, %v", original, err)
	}
	if value, err := q.apply(ctx, original.ID); err != nil || value != 1 {
		t.Fatalf("first effect = %d, %v", value, err)
	}
	waitUntil(ctx, time.Now().Add(60*time.Millisecond))
	if ok, err := q.settle(ctx, original, -1, 5, false); err != nil || ok {
		t.Fatalf("expired claim acknowledged before reaper: %v, %v", ok, err)
	}
	if err := q.advance(ctx, budgeted, 5); err != nil {
		t.Fatal(err)
	}
	replacement, err := q.claim(ctx, 600, true)
	if err != nil || replacement.ID != original.ID || replacement.Attempt != 2 {
		t.Fatalf("replacement claim = %+v, %v", replacement, err)
	}
	if ok, err := q.settle(ctx, original, -1, 5, false); err != nil || ok {
		t.Fatalf("old worker acknowledged replacement lease: %v, %v", ok, err)
	}
	if value, err := q.apply(ctx, replacement.ID); err != nil || value != 0 {
		t.Fatalf("replay effect = %d, %v", value, err)
	}
	if ok, err := q.settle(ctx, replacement, -1, 5, false); err != nil || !ok {
		t.Fatalf("replacement did not acknowledge: %v, %v", ok, err)
	}
	snapshot, err := q.snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.done) != 1 || len(snapshot.pending) != 0 || snapshot.effects["0"] != "1" ||
		snapshot.counters["stale_settlements"] != "2" || snapshot.counters["expired_leases"] != "1" {
		t.Fatalf("incorrect settled state: %+v", snapshot)
	}
}

func TestRetryExhaustion(t *testing.T) {
	q := testQueue(t, fixed)
	ctx := t.Context()
	if err := q.enqueue(ctx, 2, "busy"); err != nil {
		t.Fatal(err)
	}
	for want := 1; want <= 2; want++ {
		job, err := q.claim(ctx, 600, false)
		if err != nil || job.Attempt != want {
			t.Fatalf("claim = %+v, %v; want attempt %d", job, err, want)
		}
		if ok, err := q.settle(ctx, job, 0, 2, false); err != nil || !ok {
			t.Fatalf("settle = %v, %v", ok, err)
		}
		if err := q.advance(ctx, fixed, 2); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := q.claim(ctx, 600, false); !errors.Is(err, redis.Nil) {
		t.Fatalf("exhausted job got another claim: %v", err)
	}
	snapshot, err := q.snapshot(ctx)
	if err != nil || len(snapshot.dead) != 1 || len(snapshot.pending) != 0 || len(snapshot.effects) != 0 {
		t.Fatalf("incorrect dead-letter state: %+v, %v", snapshot, err)
	}
}

func TestFairFreshClaimsAlternateTenants(t *testing.T) {
	q := testQueue(t, fair)
	ctx := t.Context()
	for i, tenant := range []string{"busy", "busy", "busy", "quiet"} {
		if err := q.enqueue(ctx, i, tenant); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []string{"0", "3", "1", "2"} {
		job, err := q.claim(ctx, 600, false)
		if err != nil || job.ID != want {
			t.Fatalf("claim = %+v, %v; want job %s", job, err, want)
		}
	}
}

func TestConcurrentDeliveryAppliesOnce(t *testing.T) {
	q := testQueue(t, fixed)
	ctx := t.Context()
	if err := q.enqueue(ctx, 1, "quiet"); err != nil {
		t.Fatal(err)
	}
	results := make(chan int, 12)
	for range cap(results) {
		go func() {
			applied, err := q.apply(ctx, "1")
			if err != nil {
				t.Error(err)
			}
			results <- applied
		}()
	}
	applied := 0
	for range cap(results) {
		applied += <-results
	}
	if applied != 1 {
		t.Fatalf("effects applied %d times, want one", applied)
	}
}

func TestRetryPromotionBudget(t *testing.T) {
	q := testQueue(t, fair)
	ctx := t.Context()
	for id := range 6 {
		if err := q.enqueue(ctx, id, "busy"); err != nil {
			t.Fatal(err)
		}
		job, err := q.claim(ctx, 600, false)
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := q.settle(ctx, job, 0, 3, id == 0); err != nil || !ok {
			t.Fatalf("schedule retry: %v, %v", ok, err)
		}
	}
	if err := q.advance(ctx, fair, 3); err != nil {
		t.Fatal(err)
	}
	point, err := q.sample(ctx, 0)
	if err != nil || point.Retry != 4 || point.Delayed != 2 || point.Accepted != 6 {
		t.Fatalf("first tick violated retry budget: %+v, %v", point, err)
	}
	if err := q.advance(ctx, fair, 3); err != nil {
		t.Fatal(err)
	}
	point, err = q.sample(ctx, 20)
	if err != nil || point.Retry != 6 || point.Delayed != 0 {
		t.Fatalf("second tick did not admit remaining retries: %+v, %v", point, err)
	}
	snapshot, err := q.snapshot(ctx)
	if err != nil || snapshot.counters["client_timeouts"] != "1" {
		t.Fatalf("timeout accounting: %+v, %v", snapshot, err)
	}
}

func TestExpiredFinalClaimIsDeadLettered(t *testing.T) {
	q := testQueue(t, fair)
	ctx := t.Context()
	if err := q.enqueue(ctx, 0, "quiet"); err != nil {
		t.Fatal(err)
	}
	if _, err := q.claim(ctx, 35, false); err != nil {
		t.Fatal(err)
	}
	waitUntil(ctx, time.Now().Add(50*time.Millisecond))
	if err := q.advance(ctx, fair, 1); err != nil {
		t.Fatal(err)
	}
	point, err := q.sample(ctx, 50)
	if err != nil || point.Dead != 1 || point.Delayed+point.Retry+point.Leased != 0 {
		t.Fatalf("last expired lease was not terminal: %+v, %v", point, err)
	}
}
