package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

type durableProfile struct {
	name, fsync                   string
	rollback, repair, redisDedupe bool
	barrier                       bool
}

var durabilityProfiles = []durableProfile{
	{name: "volatile", fsync: "off"},
	{name: "aof-everysec", fsync: "everysec"},
	{name: "aof-always", fsync: "always"},
	{name: "aof-waitaof", fsync: "everysec", barrier: true},
	{name: "rollback-only", fsync: "always", rollback: true},
	{name: "rollback-redis-dedupe", fsync: "always", rollback: true, repair: true, redisDedupe: true},
	{name: "rollback-reconciled", fsync: "always", rollback: true, repair: true},
}

type durableJob struct {
	Wave  int    `json:"wave"`
	ID    int    `json:"id"`
	State string `json:"state_at_fault"`
}

func (j durableJob) key() string { return fmt.Sprintf("%d/%d", j.Wave, j.ID) }

type durabilityTrial struct {
	Profile               string   `json:"profile"`
	Fsync                 string   `json:"appendfsync"`
	Round                 int      `json:"round"`
	Accepted              int      `json:"accepted_jobs"`
	MissingAtRestart      int      `json:"missing_at_restart"`
	MissingAfterRecovery  int      `json:"missing_after_recovery"`
	ReAdmitted            int      `json:"re_admitted"`
	Recovered             int      `json:"completed_after_recovery"`
	Dead                  int      `json:"dead_lettered_after_recovery"`
	Pending               int      `json:"pending_after_recovery"`
	DuplicateEffects      int      `json:"duplicate_effects"`
	SuppressedReplays     int      `json:"suppressed_effect_replays"`
	UnacknowledgedEffects int      `json:"effects_without_acknowledgment"`
	ExpiredLeases         int64    `json:"expired_leases"`
	RestartUS             int64    `json:"restart_us"`
	RecoveryUS            int64    `json:"reconciliation_and_drain_us"`
	BarrierUS             *int64   `json:"batch_waitaof_us,omitempty"`
	EnqueueP95US          *int64   `json:"enqueue_redis_p95_us"`
	Before                []sample `json:"before_fault"`
	Restored              []sample `json:"after_restart"`
	Problems              []string `json:"unexpected_findings"`
	ExpectationMet        bool     `json:"expectation_met"`
}

const leaseForDurability = 500
const durableAttemptLimit = 4

func createDurableJobs(wave, count int) []durableJob {
	// Queue ready work last, so the preceding jobs can be claimed deliberately.
	states := []string{"leased", "applied", "delayed", "completed", "dead", "ready"}
	jobs := make([]durableJob, 0, count)
	for class, state := range states {
		for i := range count / len(states) {
			jobs = append(jobs, durableJob{wave, class*(count/len(states)) + i, state})
		}
	}
	return jobs
}

func durableQueues(client *redis.Client) [2]queue {
	return [2]queue{newQueue(client, "durable-0", fixed, []tenantConfig{{"tenant"}}),
		newQueue(client, "durable-1", fixed, []tenantConfig{{"tenant"}})}
}

func durableEffect(ctx context.Context, profile durableProfile, q queue, journal *effectJournal, j durableJob) (bool, error) {
	if profile.redisDedupe {
		first, err := q.apply(ctx, strconv.Itoa(j.ID))
		if err != nil {
			return false, err
		}
		if first < 0 {
			return false, errors.New("receipt for unaccepted job")
		}
		if first == 0 {
			return false, nil
		}
	}
	return journal.apply(j.key(), !profile.redisDedupe)
}

func stageDurableWave(ctx context.Context, profile durableProfile, q queue, journal *effectJournal, jobs []durableJob) ([]int64, error) {
	var enqueueDurations []int64
	for _, job := range jobs {
		before := time.Now()
		if err := q.enqueue(ctx, job.ID, "tenant"); err != nil {
			return nil, err
		}
		enqueueDurations = append(enqueueDurations, time.Since(before).Microseconds())
		if job.State == "ready" {
			continue
		}
		claimed, err := q.claim(ctx, leaseForDurability, false)
		if err != nil {
			return nil, err
		}
		if claimed.ID != strconv.Itoa(job.ID) {
			return nil, fmt.Errorf("staged claim %s, expected job %d", claimed.ID, job.ID)
		}
		if job.State == "applied" || job.State == "completed" {
			if applied, err := durableEffect(ctx, profile, q, journal, job); err != nil || !applied {
				return nil, fmt.Errorf("initial effect for %s: applied=%v error=%v", job.key(), applied, err)
			}
		}
		switch job.State {
		case "delayed":
			err = settleDurable(ctx, q, claimed, 300, durableAttemptLimit)
		case "completed":
			err = settleDurable(ctx, q, claimed, -1, durableAttemptLimit)
		case "dead":
			err = settleDurable(ctx, q, claimed, 0, 1)
		}
		if err != nil {
			return nil, err
		}
	}
	return enqueueDurations, nil
}

func settleDurable(ctx context.Context, q queue, job claim, delay int64, attempts int) error {
	ok, err := q.settle(ctx, job, delay, attempts, false)
	if err == nil && !ok {
		return fmt.Errorf("lease expired or changed before settling job %s", job.ID)
	}
	return err
}

func drainDurableWave(ctx context.Context, profile durableProfile, q queue, journal *effectJournal, specs []durableJob, expected int) (int, error) {
	var replays int
	for ctx.Err() == nil {
		if err := q.advance(ctx, fixed, durableAttemptLimit); err != nil {
			return replays, err
		}
		job, err := q.claim(ctx, leaseForDurability, false)
		if errors.Is(err, redis.Nil) {
			status, err := q.sample(ctx, 0)
			if err != nil {
				return replays, err
			}
			if status.Completed+status.Dead == int64(expected) {
				return replays, nil
			}
			waitUntil(ctx, time.Now().Add(5*time.Millisecond))
			continue
		}
		if err != nil {
			return replays, err
		}
		id, err := strconv.Atoi(job.ID)
		if err != nil || id < 0 || id >= len(specs) {
			return replays, fmt.Errorf("unexpected restored job ID %q", job.ID)
		}
		spec := specs[id]
		if spec.State == "dead" {
			if err := settleDurable(ctx, q, job, 0, durableAttemptLimit); err != nil {
				return replays, err
			}
			continue
		}
		applied, err := durableEffect(ctx, profile, q, journal, spec)
		if err != nil {
			return replays, err
		}
		if !applied {
			replays++
		}
		if err := settleDurable(ctx, q, job, -1, durableAttemptLimit); err != nil {
			return replays, err
		}
	}
	return replays, ctx.Err()
}

func durabilityExperiment(parent context.Context, profile durableProfile, count, round int) (durabilityTrial, error) {
	ctx, cancel := context.WithTimeout(parent, 25*time.Second)
	defer cancel()
	result := durabilityTrial{Profile: profile.name, Fsync: profile.fsync, Round: round, Accepted: 2 * count, Problems: []string{}}
	root, err := os.MkdirTemp("/tmp", "qr-storage-")
	if err != nil {
		return result, err
	}
	defer os.RemoveAll(root)
	database, saved, socket := filepath.Join(root, "database"), filepath.Join(root, "checkpoint"), filepath.Join(root, "redis.sock")
	if err := os.Mkdir(database, 0700); err != nil {
		return result, err
	}
	server, err := launchStorage(ctx, database, socket, profile.fsync)
	if err != nil {
		return result, err
	}
	defer func() { _ = server.kill() }()
	client := storageClient(socket)
	defer func() { _ = client.Close() }()
	queues := durableQueues(client)
	connection, err := client.ClientID(ctx).Result()
	if err != nil {
		return result, err
	}
	effectPath, admissionPath := filepath.Join(root, "effects.log"), filepath.Join(root, "accepted.json")
	journal, err := openEffectJournal(effectPath)
	if err != nil {
		return result, err
	}
	defer func() { _ = journal.close() }()
	waves := [2][]durableJob{createDurableJobs(0, count), createDurableJobs(1, count)}
	var timings []int64
	var before [2]queueSnapshot
	for i, jobs := range waves {
		elapsed, err := stageDurableWave(ctx, profile, queues[i], journal, jobs)
		if err != nil {
			return result, err
		}
		timings = append(timings, elapsed...)
		before[i], err = queues[i].snapshot(ctx)
		if err != nil {
			return result, err
		}
		point, err := queues[i].sample(ctx, 0)
		if err != nil {
			return result, err
		}
		result.Before = append(result.Before, point)
		if i == 0 && profile.rollback {
			if err := flushAOF(ctx, client, connection); err != nil {
				return result, err
			}
			if err := copyAOFCheckpoint(database, saved); err != nil {
				return result, err
			}
		}
	}
	if err := syncAdmissionJournal(admissionPath, append(append([]durableJob{}, waves[0]...), waves[1]...)); err != nil {
		return result, err
	}
	result.EnqueueP95US = quantile(timings, 95)
	if profile.barrier {
		start := time.Now()
		if err := flushAOF(ctx, client, connection); err != nil {
			return result, err
		}
		elapsed := time.Since(start).Microseconds()
		result.BarrierUS = &elapsed
	}
	restart := time.Now()
	if err := server.kill(); err != nil {
		return result, err
	}
	_ = client.Close()
	_ = journal.close()

	if profile.rollback {
		database = saved
	}
	restarted, err := launchStorage(ctx, database, socket, profile.fsync)
	if err != nil {
		return result, err
	}
	server = restarted
	result.RestartUS = time.Since(restart).Microseconds()
	recovery := time.Now()
	client = storageClient(socket)
	queues = durableQueues(client)
	reopened, err := openEffectJournal(effectPath)
	if err != nil {
		return result, err
	}
	journal = reopened
	var restored [2]queueSnapshot
	for i, q := range queues {
		restored[i], err = q.snapshot(ctx)
		if err != nil {
			return result, err
		}
		point, err := q.sample(ctx, 0)
		if err != nil {
			return result, err
		}
		result.Restored = append(result.Restored, point)
		mustMatch := profile.barrier || (profile.fsync == "always" && (!profile.rollback || i == 0))
		if mustMatch && (!reflect.DeepEqual(before[i], restored[i]) || result.Before[i] != point) {
			result.Problems = append(result.Problems, fmt.Sprintf("wave %d changed across a persisted restart", i))
		}
		for _, j := range waves[i] {
			if restored[i].accepted[strconv.Itoa(j.ID)] == "" {
				result.MissingAtRestart++
			}
		}
	}
	expected := [2]int{len(restored[0].accepted), len(restored[1].accepted)}
	if profile.repair {
		published, err := readAdmissionJournal(admissionPath)
		if err != nil {
			return result, err
		}
		seen := make(map[string]bool)
		for _, j := range published {
			if j.Wave < 0 || j.Wave >= len(waves) || j.ID < 0 || j.ID >= count ||
				waves[j.Wave][j.ID] != j || seen[j.key()] {
				return result, errors.New("invalid durable admission journal")
			}
			seen[j.key()] = true
			if restored[j.Wave].accepted[strconv.Itoa(j.ID)] == "" {
				if err := queues[j.Wave].enqueue(ctx, j.ID, "tenant"); err != nil {
					return result, err
				}
				expected[j.Wave]++
				result.ReAdmitted++
			}
		}
		if len(seen) != result.Accepted {
			return result, errors.New("incomplete durable admission journal")
		}
	}
	for i, q := range queues {
		replays, err := drainDurableWave(ctx, profile, q, journal, waves[i], expected[i])
		if err != nil {
			return result, err
		}
		result.SuppressedReplays += replays
		final, err := q.snapshot(ctx)
		if err != nil {
			return result, err
		}
		for _, j := range waves[i] {
			key := strconv.Itoa(j.ID)
			applied := journal.seen[j.key()]
			if final.accepted[key] == "" {
				result.MissingAfterRecovery++
			}
			if applied > 1 {
				result.DuplicateEffects += applied - 1
			}
			if applied > 0 && final.done[key] == "" {
				result.UnacknowledgedEffects++
			}
			if final.done[key] != "" && (applied == 0 || j.State == "dead") {
				result.Problems = append(result.Problems, "acknowledged job has an invalid external effect: "+j.key())
			}
			if final.dead[key] != "" && (applied > 0 || j.State != "dead") {
				result.Problems = append(result.Problems, "incorrect dead-letter state: "+j.key())
			}
		}
		result.Recovered += len(final.done)
		result.Dead += len(final.dead)
		result.Pending += len(final.pending)
		result.ExpiredLeases += integer(final.counters["expired_leases"])
	}
	result.RecoveryUS = time.Since(recovery).Microseconds()
	result.verify(profile, count)
	return result, nil
}

func (result *durabilityTrial) verify(profile durableProfile, count int) {
	if result.Recovered+result.Dead+result.MissingAfterRecovery != result.Accepted || result.Pending != 0 {
		result.Problems = append(result.Problems, "accepted jobs did not reconcile to terminal or missing")
	}
	missing, duplicates := 0, 0
	if profile.fsync == "off" {
		missing = 2 * count
	} else if profile.rollback {
		missing = count
	}
	if profile.redisDedupe {
		duplicates = 2 * (count / 6)
	}
	if (profile.fsync != "everysec" || profile.barrier) && result.MissingAtRestart != missing {
		result.Problems = append(result.Problems, "unexpected restart loss")
	}
	if result.MissingAtRestart-result.ReAdmitted != result.MissingAfterRecovery {
		result.Problems = append(result.Problems, "repair changed the expected missing-job count")
	}
	if result.DuplicateEffects != duplicates {
		result.Problems = append(result.Problems, "unexpected duplicate-effect count")
	}
	if profile.repair && (result.ReAdmitted != missing || result.UnacknowledgedEffects != 0) {
		result.Problems = append(result.Problems, "repair did not restore all acknowledged admissions and effects")
	}
	result.ExpectationMet = len(result.Problems) == 0
}

func runDurability(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("durability", flag.ContinueOnError)
	selection := flags.String("profile", "all", "volatile, aof-everysec, aof-always, aof-waitaof, rollback-only, rollback-redis-dedupe, rollback-reconciled, or all")
	trials := flags.Int("trials", 1, "trials per durability profile")
	size := flags.Int("jobs-per-wave", 60, "jobs per wave, divisible by six (6–600)")
	jsonPath := flags.String("json", "", "write machine-readable results")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *trials < 1 || *trials > 30 || *size < 6 || *size > 600 || *size%6 != 0 {
		return errors.New("use 1–30 trials and 6–600 jobs per wave, divisible by six")
	}
	var profiles []durableProfile
	for _, profile := range durabilityProfiles {
		if *selection == "all" || *selection == profile.name {
			profiles = append(profiles, profile)
		}
	}
	if len(profiles) == 0 {
		return fmt.Errorf("unknown durability profile %q", *selection)
	}
	report := struct {
		Version     int               `json:"schema_version"`
		JobsPerWave int               `json:"jobs_per_wave"`
		Trials      []durabilityTrial `json:"trials"`
	}{Version: 1, JobsPerWave: *size}
	var runErr error
benchmark:
	for round := range *trials {
		for i := range profiles {
			profile := profiles[(round+i)%len(profiles)]
			fmt.Fprintf(os.Stderr, "Running %s round %d\n", profile.name, round+1)
			result, err := durabilityExperiment(ctx, profile, *size, round+1)
			if err != nil {
				runErr = fmt.Errorf("%s round %d: %w", profile.name, round+1, err)
				break benchmark
			}
			report.Trials = append(report.Trials, result)
		}
	}
	fmt.Println("| Profile | Round | Missing at restart | Re-admitted | Missing after | Duplicate effects | Restart µs | Drain µs | Expected outcome |")
	fmt.Println("|---|---:|---:|---:|---:|---:|---:|---:|---|")
	var failed bool
	for _, r := range report.Trials {
		fmt.Printf("| %s | %d | %d | %d | %d | %d | %d | %d | %t |\n", r.Profile, r.Round, r.MissingAtRestart, r.ReAdmitted,
			r.MissingAfterRecovery, r.DuplicateEffects, r.RestartUS, r.RecoveryUS, r.ExpectationMet)
		for _, problem := range r.Problems {
			fmt.Fprintln(os.Stderr, "  "+problem)
		}
		failed = failed || !r.ExpectationMet
	}
	if *jsonPath != "" && len(report.Trials) > 0 {
		data, err := json.MarshalIndent(report, "", "  ")
		if err == nil {
			err = writeOutput(*jsonPath, append(data, '\n'))
		}
		runErr = errors.Join(runErr, err)
	}
	if failed {
		runErr = errors.Join(runErr, errors.New("one or more durability profiles differed from expected outcomes"))
	}
	return runErr
}
