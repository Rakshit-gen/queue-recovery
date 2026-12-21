package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

type engineTrial struct {
	Driver           driver      `json:"engine"`
	Probe            string      `json:"probe"`
	Round            int         `json:"round"`
	Workers          int         `json:"workers,omitempty"`
	OfferedRate      int         `json:"offered_per_second,omitempty"`
	Accepted         int         `json:"accepted"`
	Acknowledged     int         `json:"acknowledged"`
	Applied          int         `json:"effects_applied"`
	BacklogDrainUS   *int64      `json:"post_blackout_backlog_drain_us,omitempty"`
	FailedAttempts   int         `json:"blackout_attempts,omitempty"`
	EffectReplays    int         `json:"effect_replays"`
	Missing          int         `json:"accepted_without_effect"`
	Broker           engineState `json:"broker_end_state"`
	StaleAckAllowed  *bool       `json:"stale_ack_allowed,omitempty"`
	RecoveryUS       *int64      `json:"kill_to_redelivery_us,omitempty"`
	DeliveryP95US    *int64      `json:"scheduled_to_ack_p95_us,omitempty"`
	PublishP95US     *int64      `json:"publish_p95_us,omitempty"`
	EnqueueSlipP95US *int64      `json:"schedule_slip_p95_us,omitempty"`
	ElapsedUS        int64       `json:"elapsed_us,omitempty"`
	Problems         []string    `json:"unexpected_findings"`
}

func (row *engineTrial) verifyFinished(expected int) {
	if row.Accepted != expected || row.Acknowledged != expected || row.Applied != expected ||
		row.Missing != 0 || row.Broker.Ready != 0 || row.Broker.Pending != 0 {
		row.Problems = append(row.Problems, "the acceptance, effect, acknowledgment, and broker ledgers do not reconcile")
	}
}

type engineWorkerSpec struct {
	Engine engineSpec
	Sink   string
}

func runEngineWorker(ctx context.Context, in io.Reader) error {
	var spec engineWorkerSpec
	if err := json.NewDecoder(io.LimitReader(in, 65536)).Decode(&spec); err != nil {
		return err
	}
	endpoint, err := url.Parse(spec.Sink)
	if err != nil || endpoint.Scheme != "http" || (endpoint.Hostname() != "127.0.0.1" && endpoint.Hostname() != "::1") ||
		endpoint.Port() == "" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawQuery != "" {
		return errors.New("worker requires a loopback effect sink")
	}
	broker, err := openEngine(ctx, spec.Engine, "crash-worker", false)
	if err != nil {
		return err
	}
	defer broker.close()
	item, err := pullUntil(ctx, broker)
	if err != nil {
		return err
	}
	if err := sendEffect(ctx, spec.Sink, item.ID); err != nil {
		return err
	}
	fmt.Println("ready")
	<-ctx.Done()
	return nil
}

func sendEffect(ctx context.Context, sink string, id uint64) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, sink+"/"+strconv.FormatUint(id, 10), nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("effect sink returned %d", resp.StatusCode)
	}
	return nil
}

func killAfterEffect(ctx context.Context, spec engineSpec, producer engine, round int) (engineTrial, error) {
	row := engineTrial{Driver: spec.Driver, Probe: "worker-kill-after-effect", Round: round, Problems: []string{}}
	directory, err := os.MkdirTemp("/tmp", "qr-engine-sink-")
	if err != nil {
		return row, err
	}
	defer os.RemoveAll(directory)
	path := filepath.Join(directory, "effects.log")
	journal, err := openEffectJournal(path)
	if err != nil {
		return row, err
	}
	defer func() { _ = journal.close() }()
	const id = 1
	var mu sync.Mutex
	var replays int
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/1" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		once, err := journal.apply("1", true)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if !once {
			replays++
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer sink.Close()
	if err := producer.publish(ctx, id); err != nil {
		return row, err
	}
	row.Accepted = 1
	child, err := startFixtureProcess(ctx, "__engine_worker", engineWorkerSpec{Engine: spec, Sink: sink.URL})
	if err != nil {
		return row, err
	}
	killed := time.Now()
	if err := child.cmd.Process.Kill(); err != nil {
		return row, err
	}
	<-child.done
	mu.Lock()
	if err := journal.close(); err != nil {
		mu.Unlock()
		return row, err
	}
	reopened, err := openEffectJournal(path)
	if err == nil {
		journal = reopened
	}
	mu.Unlock()
	if err != nil {
		return row, err
	}
	replacement, err := openEngine(ctx, spec, "replacement-worker", false)
	if err != nil {
		return row, err
	}
	defer replacement.close()
	item, err := pullUntil(ctx, replacement)
	if err != nil {
		return row, fmt.Errorf("waiting for crashed worker's delivery: %w", err)
	}
	duration := time.Since(killed).Microseconds()
	row.RecoveryUS = &duration
	if item.ID != id {
		return row, fmt.Errorf("replacement received job %d, want %d", item.ID, id)
	}
	if err := sendEffect(ctx, sink.URL, item.ID); err != nil {
		return row, err
	}
	ok, err := item.acknowledge(ctx)
	if err != nil {
		return row, err
	}
	if ok {
		row.Acknowledged = 1
	}
	mu.Lock()
	row.Applied = journal.seen["1"]
	row.EffectReplays = replays
	mu.Unlock()
	row.Missing = 1 - row.Applied
	row.Broker, err = waitEngineEmpty(ctx, producer)
	if err != nil {
		return row, err
	}
	row.verifyFinished(1)
	if row.EffectReplays != 1 {
		row.Problems = append(row.Problems, "did not observe exactly one replay at the sink")
	}
	return row, nil
}

func waitEngineEmpty(ctx context.Context, broker engine) (engineState, error) {
	var state engineState
	for i := 0; i < 12 && ctx.Err() == nil; i++ {
		var err error
		state, err = broker.state(ctx)
		if err != nil {
			return state, err
		}
		if state == (engineState{}) {
			return state, nil
		}
		waitUntil(ctx, time.Now().Add(5*time.Millisecond))
	}
	return state, ctx.Err()
}

// This adversarial contract probe asks an obsolete worker to acknowledge before
// any effect exists. That is an intentional application error, not normal use.
func staleHandoff(ctx context.Context, spec engineSpec, producer engine, round int, reuseOwner bool) (engineTrial, error) {
	probe := "stale-ack-after-handoff"
	replacementOwner := "replacement-owner"
	if reuseOwner {
		probe = "stale-ack-reused-owner"
		replacementOwner = "original-owner"
	}
	row := engineTrial{Driver: spec.Driver, Probe: probe, Round: round, Problems: []string{}}
	const id = 1
	if err := producer.publish(ctx, id); err != nil {
		return row, err
	}
	row.Accepted = 1
	old, err := openEngine(ctx, spec, "original-owner", false)
	if err != nil {
		return row, err
	}
	defer old.close()
	replaced, err := openEngine(ctx, spec, replacementOwner, false)
	if err != nil {
		return row, err
	}
	defer replaced.close()
	first, err := pullUntil(ctx, old)
	if err != nil {
		return row, err
	}
	second, err := pullUntil(ctx, replaced)
	if err != nil {
		return row, err
	}
	if first.ID != id || second.ID != id {
		return row, errors.New("handoff did not redeliver the same ID")
	}
	allowed, err := first.acknowledge(ctx)
	if err != nil {
		return row, err
	}
	row.StaleAckAllowed = &allowed
	replaced.close()
	final, err := openEngine(ctx, spec, "final-owner", false)
	if err != nil {
		return row, err
	}
	defer final.close()
	window, cancel := context.WithTimeout(ctx, ms(3*spec.LeaseMS+100))
	recovered, err := pullUntil(window, final)
	cancel()
	switch {
	case err == nil:
		if recovered.ID != id {
			return row, errors.New("recovery returned an unrelated job")
		}
		if err := applyRecoveredHandoff(&row, recovered.ID); err != nil {
			return row, err
		}
		ok, err := recovered.acknowledge(ctx)
		if err != nil {
			return row, err
		}
		if ok {
			row.Acknowledged = 1
		}
	case errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil:
		row.Missing = 1
		if allowed {
			row.Acknowledged = 1
		}
	default:
		return row, err
	}
	row.Broker, err = waitEngineEmpty(ctx, producer)
	if err != nil {
		return row, err
	}
	// Assert the native controls and the added fencing have distinct outcomes.
	if spec.Driver == fencedStreams {
		row.verifyFinished(1)
		if allowed {
			row.Problems = append(row.Problems, "fenced adapter accepted the obsolete acknowledgment")
		}
	} else if !allowed || row.Missing != 1 || row.Broker != (engineState{}) || row.Applied != 0 {
		row.Problems = append(row.Problems, "native control did not conclusively demonstrate stale acknowledgment behavior")
	}
	return row, nil
}

func applyRecoveredHandoff(row *engineTrial, id uint64) error {
	directory, err := os.MkdirTemp("/tmp", "qr-handoff-sink-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(directory)
	journal, err := openEffectJournal(filepath.Join(directory, "effects.log"))
	if err != nil {
		return err
	}
	defer journal.close()
	key := strconv.FormatUint(id, 10)
	if _, err := journal.apply(key, true); err != nil {
		return err
	}
	row.Applied = journal.seen[key]
	return nil
}
