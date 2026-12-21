package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

type engineLoad struct {
	mu       sync.Mutex
	seen     []bool
	acked    []time.Time
	applied  int
	done     int
	replayed int
	failed   int
}

func (l *engineLoad) effect(id uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.seen[id] {
		l.replayed++
		return
	}
	l.seen[id] = true
	l.applied++
}

func (l *engineLoad) acknowledge(id uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.acked[id].IsZero() {
		l.acked[id] = time.Now()
		l.done++
	}
}

func runEngineLoad(parent context.Context, spec engineSpec, publisher engine, round, workers, count, rate int, fault bool) (engineTrial, error) {
	probe := "steady-load"
	if fault {
		probe = "dependency-blackout"
	}
	row := engineTrial{Driver: spec.Driver, Probe: probe, Round: round, Workers: workers, OfferedRate: rate, Problems: []string{}}
	loadTime := time.Duration(count) * time.Second / time.Duration(rate)
	ctx, cancel := context.WithTimeout(parent, loadTime+5*time.Second)
	defer cancel()
	start := time.Now().Add(75 * time.Millisecond)
	blackoutFrom := start.Add(loadTime / 4)
	blackoutTo := blackoutFrom.Add(min(250*time.Millisecond, loadTime/3))
	ledger := &engineLoad{seen: make([]bool, count), acked: make([]time.Time, count)}
	var group sync.WaitGroup
	errorsSeen := make(chan error, 1)
	defer func() { cancel(); group.Wait() }()
	for id := range workers {
		broker, err := openEngine(ctx, spec, fmt.Sprintf("load-worker-%d", id), false)
		if err != nil {
			return row, err
		}
		group.Go(func() {
			defer broker.close()
			err := consumeEngineLoad(ctx, broker, ledger, count, fault, blackoutFrom, blackoutTo)
			if err != nil && ctx.Err() == nil {
				select {
				case errorsSeen <- err:
				default:
				}
				cancel()
			}
		})
	}

	var publish, slip []int64
	for id := range count {
		at := start.Add(time.Duration(id) * time.Second / time.Duration(rate))
		if !waitUntil(ctx, at) {
			break
		}
		before := time.Now()
		if err := publisher.publish(ctx, uint64(id)); err != nil {
			select {
			case workerErr := <-errorsSeen:
				return row, workerErr
			default:
				return row, err
			}
		}
		publish = append(publish, time.Since(before).Microseconds())
		slip = append(slip, max(0, before.Sub(at).Microseconds()))
		row.Accepted++
	}
	for ctx.Err() == nil {
		ledger.mu.Lock()
		complete := ledger.done == count
		ledger.mu.Unlock()
		if complete {
			break
		}
		waitUntil(ctx, time.Now().Add(3*time.Millisecond))
	}
	cancel()
	group.Wait()
	select {
	case err := <-errorsSeen:
		return row, err
	default:
	}
	if parent.Err() != nil {
		return row, parent.Err()
	}
	var end time.Time
	var times []int64
	var backlogEnd time.Time
	for id, ack := range ledger.acked {
		if !ack.IsZero() {
			at := start.Add(time.Duration(id) * time.Second / time.Duration(rate))
			times = append(times, max(0, ack.Sub(at).Microseconds()))
			if ack.After(end) {
				end = ack
			}
			if fault && at.Before(blackoutTo) && ack.After(backlogEnd) {
				backlogEnd = ack
			}
		}
	}
	row.Acknowledged, row.Applied, row.EffectReplays = ledger.done, ledger.applied, ledger.replayed
	row.Missing = row.Accepted - row.Applied
	row.FailedAttempts = ledger.failed
	row.PublishP95US, row.EnqueueSlipP95US, row.DeliveryP95US = quantile(publish, 95), quantile(slip, 95), quantile(times, 95)
	if !end.IsZero() {
		row.ElapsedUS = end.Sub(start).Microseconds()
	}
	if fault && !backlogEnd.IsZero() {
		v := max(0, backlogEnd.Sub(blackoutTo).Microseconds())
		row.BacklogDrainUS = &v
	}
	checkCtx, finish := context.WithTimeout(parent, time.Second)
	defer finish()
	state, err := waitEngineEmpty(checkCtx, publisher)
	if err != nil {
		return row, err
	}
	row.Broker = state
	row.verifyFinished(count)
	if fault && ledger.failed == 0 {
		row.Problems = append(row.Problems, "no delivery encountered the dependency blackout")
	}
	return row, nil
}

func consumeEngineLoad(ctx context.Context, broker engine, ledger *engineLoad, count int, fault bool, from, to time.Time) error {
	for ctx.Err() == nil {
		item, err := pullUntil(ctx, broker)
		if err != nil {
			return err
		}
		if item.ID >= uint64(count) {
			return errors.New("broker delivered an ID outside the offered workload")
		}
		now := time.Now()
		if fault && !now.Before(from) && now.Before(to) {
			ledger.mu.Lock()
			ledger.failed++
			ledger.mu.Unlock()
			waitUntil(ctx, now.Add(5*time.Millisecond))
			continue
		}
		ledger.effect(item.ID)
		acked, err := item.acknowledge(ctx)
		if err != nil {
			return err
		}
		if acked {
			ledger.acknowledge(item.ID)
		}
	}
	return nil
}
