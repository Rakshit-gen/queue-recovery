package main

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

type tenantResult struct {
	Name           string `json:"name"`
	Offered        int    `json:"offered"`
	Completed      int    `json:"completed"`
	Dead           int    `json:"dead_lettered"`
	PreWaitP95MS   *int64 `json:"pre_restore_queue_p95_ms"`
	FreshWaitP95MS *int64 `json:"fresh_queue_p95_ms"`
	DeliveryP95MS  *int64 `json:"delivery_p95_ms"`
	DeliveryP99MS  *int64 `json:"delivery_p99_ms"`
}

type jobAttemptEvent struct {
	Kind    string `json:"kind"`
	AtMS    int64  `json:"at_ms"`
	Attempt int64  `json:"attempt"`
	DueMS   *int64 `json:"due_ms,omitempty"`
}

type jobOutcome struct {
	Trace        []jobAttemptEvent `json:"attempt_trace,omitempty"`
	ID           int               `json:"id"`
	Tenant       string            `json:"tenant"`
	State        string            `json:"state"`
	Attempts     int64             `json:"attempts"`
	Effects      int64             `json:"effects"`
	OfferedMS    int64             `json:"offered_ms"`
	AcceptedMS   *int64            `json:"accepted_ms,omitempty"`
	FirstClaimMS *int64            `json:"first_claim_ms,omitempty"`
	TerminalMS   *int64            `json:"terminal_ms,omitempty"`
}

func attachJobTrace(jobs []jobOutcome, start time.Time, trace []string) error {
	for _, line := range trace {
		fields := strings.Split(line, ":")
		if len(fields) != 5 {
			return fmt.Errorf("invalid job trace entry %q", line)
		}
		id, err := strconv.Atoi(fields[0])
		at, atErr := strconv.ParseInt(fields[2], 10, 64)
		attempt, attemptErr := strconv.ParseInt(fields[3], 10, 64)
		due, dueErr := strconv.ParseInt(fields[4], 10, 64)
		if err != nil || atErr != nil || attemptErr != nil || dueErr != nil || id < 0 || id >= len(jobs) || attempt < 1 {
			return fmt.Errorf("invalid job trace entry %q", line)
		}
		event := jobAttemptEvent{Kind: fields[1], AtMS: at - start.UnixMilli(), Attempt: attempt}
		if due > 0 {
			relative := due - start.UnixMilli()
			event.DueMS = &relative
		}
		jobs[id].Trace = append(jobs[id].Trace, event)
	}
	return nil
}

func collectJobOutcomes(jobs []offeredJob, start time.Time, snapshot queueSnapshot) []jobOutcome {
	outcomes := make([]jobOutcome, 0, len(jobs))
	at := func(timestamp string) *int64 {
		if stamp := integer(timestamp); stamp != 0 {
			relative := stamp - start.UnixMilli()
			return &relative
		}
		return nil
	}
	for id, job := range jobs {
		key := strconv.Itoa(id)
		row := jobOutcome{ID: id, Tenant: job.Tenant, State: "missing", OfferedMS: job.At.Milliseconds(),
			AcceptedMS: at(snapshot.accepted[key]), FirstClaimMS: at(snapshot.first[key]),
			Attempts: integer(snapshot.attempts[key]), Effects: integer(snapshot.effects[key])}
		switch {
		case snapshot.done[key] != "":
			row.State = "completed"
			row.TerminalMS = at(snapshot.done[key])
		case snapshot.dead[key] != "":
			row.State = "dead"
			row.TerminalMS = at(snapshot.dead[key])
		case snapshot.pending[key] > 0:
			row.State = "pending"
		}
		outcomes = append(outcomes, row)
	}
	return outcomes
}

type trialResult struct {
	Scenario           string         `json:"scenario"`
	Policy             policy         `json:"policy"`
	Seed               uint64         `json:"seed"`
	Offered            int            `json:"offered"`
	Accepted           int            `json:"accepted"`
	Completed          int            `json:"completed"`
	Dead               int            `json:"dead_lettered"`
	Outstanding        int            `json:"outstanding"`
	Attempts           int64          `json:"attempts"`
	ExpiredLeases      int64          `json:"expired_leases"`
	ClientTimeouts     int64          `json:"client_timeouts"`
	StaleSettlements   int64          `json:"stale_settlements"`
	ReceiverRequests   int64          `json:"receiver_requests"`
	FaultResponses     int64          `json:"fault_responses"`
	AmbiguousResponses int64          `json:"fail_after_effect_responses"`
	Replays            int64          `json:"replayed_effect_requests"`
	CrashJobReplayed   bool           `json:"crashed_job_replayed"`
	DrainMS            *int64         `json:"pre_restore_terminal_drain_ms"`
	DeliveryP95MS      *int64         `json:"delivery_p95_ms"`
	EnqueueSlipP95MS   *int64         `json:"enqueue_schedule_slip_p95_ms"`
	FirstSecGoodput    int            `json:"first_post_restore_second_completions"`
	PeakOutstanding    int64          `json:"sampled_peak_outstanding"`
	Tenants            []tenantResult `json:"tenants"`
	Invariants         []string       `json:"invariant_violations"`
	GateFailures       []string       `json:"gate_failures"`
	Samples            []sample       `json:"samples"`
	Events             []event        `json:"events"`
	Jobs               []jobOutcome   `json:"job_ledger,omitempty"`
}

func quantile(samples []int64, p int) *int64 {
	if len(samples) == 0 {
		return nil
	}
	slices.Sort(samples)
	value := samples[(len(samples)*p+99)/100-1]
	return &value
}

func integer(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

type tenantTimings struct {
	pre, fresh, delivery []int64
}

func summarize(cfg scenario, p policy, seed uint64, jobs []offeredJob, start time.Time, snapshot queueSnapshot) trialResult {
	result := trialResult{
		Scenario: cfg.Name, Policy: p, Seed: seed, Offered: len(jobs), Accepted: len(snapshot.accepted),
		Completed: len(snapshot.done), Dead: len(snapshot.dead), Outstanding: len(snapshot.pending),
		Attempts: integer(snapshot.counters["claimed"]), ExpiredLeases: integer(snapshot.counters["expired_leases"]),
		StaleSettlements: integer(snapshot.counters["stale_settlements"]),
		ClientTimeouts:   integer(snapshot.counters["client_timeouts"]),
		Invariants:       []string{}, GateFailures: []string{},
	}
	indices := make(map[string]int)
	timings := make([]tenantTimings, len(cfg.Tenants))
	for i, tenant := range cfg.Tenants {
		indices[tenant.Name] = i
		result.Tenants = append(result.Tenants, tenantResult{Name: tenant.Name})
	}
	restore := start.UnixMilli() + int64(cfg.RestoreMS)
	drain := int64(0)
	drained := true
	var slips, allDelivery []int64
	issues := make(map[string]int)
	for id, offered := range jobs {
		key := strconv.Itoa(id)
		i := indices[offered.Tenant]
		tenant := &result.Tenants[i]
		tenant.Offered++
		timing := &timings[i]
		accepted := integer(snapshot.accepted[key])
		first := integer(snapshot.first[key])
		done := integer(snapshot.done[key])
		dead := integer(snapshot.dead[key])
		effects := integer(snapshot.effects[key])
		pending := snapshot.pending[key]
		beforeRestore := offered.At < ms(cfg.RestoreMS)
		switch {
		case accepted == 0:
			issues["scheduled jobs missing from accepted ledger"]++
		default:
			scheduled := start.Add(offered.At).UnixMilli()
			slips = append(slips, max(0, accepted-scheduled))
			if first > 0 {
				wait := max(0, first-accepted)
				if beforeRestore {
					timing.pre = append(timing.pre, wait)
				} else {
					timing.fresh = append(timing.fresh, wait)
				}
			}
		}
		states := pending
		if done != 0 {
			states++
			tenant.Completed++
			latency := max(0, done-accepted)
			allDelivery = append(allDelivery, latency)
			timing.delivery = append(timing.delivery, latency)
			if done >= restore && done < restore+1000 {
				result.FirstSecGoodput++
			}
		}
		if dead != 0 {
			states++
			tenant.Dead++
		}
		if accepted > 0 && states != 1 {
			issues["accepted jobs with missing or conflicting lifecycle state"]++
		}
		if done != 0 && effects != 1 {
			issues["acknowledged jobs without exactly one effect"]++
		}
		if done == 0 && effects > 0 {
			issues["effects without successful acknowledgment"]++
		}
		if effects > 1 {
			issues["jobs with duplicate effects"]++
		}
		if beforeRestore {
			terminal := max(done, dead)
			if terminal == 0 {
				drained = false
			} else {
				drain = max(drain, terminal-restore)
			}
		}
	}
	for _, ledger := range []map[string]string{snapshot.accepted, snapshot.done, snapshot.dead, snapshot.effects, snapshot.attempts} {
		for id := range ledger {
			number, err := strconv.Atoi(id)
			if err != nil || number < 0 || number >= len(jobs) || strconv.Itoa(number) != id {
				issues["ledger records for unknown jobs"]++
			}
		}
	}
	for id := range snapshot.pending {
		if snapshot.accepted[id] == "" {
			issues["pending occurrences without acceptance"]++
		}
	}
	keys := make([]string, 0, len(issues))
	for issue := range issues {
		keys = append(keys, issue)
	}
	slices.Sort(keys)
	for _, issue := range keys {
		result.Invariants = append(result.Invariants, fmt.Sprintf("%s: %d", issue, issues[issue]))
	}
	if drained {
		result.DrainMS = &drain
	}
	result.DeliveryP95MS = quantile(allDelivery, 95)
	result.EnqueueSlipP95MS = quantile(slips, 95)
	for i, timing := range timings {
		result.Tenants[i].PreWaitP95MS = quantile(timing.pre, 95)
		result.Tenants[i].FreshWaitP95MS = quantile(timing.fresh, 95)
		result.Tenants[i].DeliveryP95MS = quantile(timing.delivery, 95)
		result.Tenants[i].DeliveryP99MS = quantile(timing.delivery, 99)
	}
	return result
}

func (r *trialResult) evaluate(limits limits) {
	unbalanced := 0
	for _, point := range r.Samples {
		outstanding := point.Accepted - point.Completed - point.Dead
		r.PeakOutstanding = max(r.PeakOutstanding, outstanding)
		if outstanding != point.Fresh+point.Retry+point.Delayed+point.Leased {
			unbalanced++
		}
	}
	if unbalanced > 0 {
		r.Invariants = append(r.Invariants, fmt.Sprintf("queue totals failed to reconcile in %d timeline samples", unbalanced))
	}
	if len(r.Invariants) > 0 {
		r.GateFailures = append(r.GateFailures, "invariant violations")
	}
	if r.Outstanding > 0 || r.Completed+r.Dead != r.Offered {
		r.GateFailures = append(r.GateFailures, "offered work did not reach terminal states")
	}
	if r.Dead > limits.MaxDeadLetters {
		r.GateFailures = append(r.GateFailures, fmt.Sprintf("%d dead letters exceeds limit of %d", r.Dead, limits.MaxDeadLetters))
	}
	if r.DrainMS == nil || *r.DrainMS > int64(limits.MaxDrainMS) {
		r.GateFailures = append(r.GateFailures, fmt.Sprintf("backlog did not drain within %d ms", limits.MaxDrainMS))
	}
	for _, tenant := range r.Tenants {
		if limit, ok := limits.MaxQueueP95MS[tenant.Name]; ok &&
			(tenant.FreshWaitP95MS == nil || *tenant.FreshWaitP95MS > int64(limit)) {
			r.GateFailures = append(r.GateFailures, fmt.Sprintf("%s fresh queue p95 missed %d ms limit", tenant.Name, limit))
		}
	}
}

func metric(value *int64) string {
	if value == nil {
		return "—"
	}
	return fmt.Sprint(*value)
}

func printReport(results []trialResult) {
	fmt.Println("| Scenario | Policy | Seed | Done / offered | Dead | Attempts | Expired leases | Timeouts | Drain ms | Quiet fresh p95 ms | Gate |")
	fmt.Println("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|")
	for _, r := range results {
		var quiet *int64
		for _, tenant := range r.Tenants {
			if tenant.Name == "quiet" {
				quiet = tenant.FreshWaitP95MS
			}
		}
		fmt.Printf("| %s | %s | %d | %d / %d | %d | %d | %d | %d | %s | %s | %t |\n",
			r.Scenario, r.Policy, r.Seed, r.Completed, r.Offered, r.Dead, r.Attempts,
			r.ExpiredLeases, r.ClientTimeouts, metric(r.DrainMS), metric(quiet), len(r.GateFailures) == 0)
	}
}
