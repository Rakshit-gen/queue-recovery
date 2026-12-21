package main

import (
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
)

//go:embed scenarios/*.json
var examples embed.FS

type tenantConfig struct {
	Name string `json:"name"`
}

type loadPhase struct {
	FromMS int            `json:"from_ms"`
	ToMS   int            `json:"to_ms"`
	Rates  map[string]int `json:"jobs_per_second"`
}

type receiverFault struct {
	FromMS  int    `json:"from_ms"`
	ToMS    int    `json:"to_ms"`
	Tenant  string `json:"tenant,omitempty"`
	DelayMS int    `json:"delay_ms"`
	Status  int    `json:"status"`
}

type crashConfig struct {
	AfterMS   int `json:"after_ms"`
	RestartMS int `json:"restart_after_ms"`
}

type limits struct {
	MaxDrainMS     int            `json:"max_backlog_drain_ms"`
	MaxQueueP95MS  map[string]int `json:"max_fresh_queue_p95_ms"`
	MaxDeadLetters int            `json:"max_dead_letters"`
}

type scenario struct {
	Name          string          `json:"name"`
	Workers       int             `json:"workers"`
	WorkerGroups  int             `json:"worker_processes"`
	LeaseMS       int             `json:"lease_ms"`
	RequestMS     int             `json:"request_timeout_ms"`
	MaxAttempts   int             `json:"max_attempts"`
	HealthyMS     int             `json:"healthy_receiver_ms"`
	DuplicateEach int             `json:"fail_after_effect_every_n_jobs"`
	RestoreMS     int             `json:"measure_recovery_from_ms"`
	DeadlineMS    int             `json:"deadline_ms"`
	Tenants       []tenantConfig  `json:"tenants"`
	Load          []loadPhase     `json:"load"`
	Faults        []receiverFault `json:"receiver_faults,omitempty"`
	Crash         *crashConfig    `json:"worker_crash,omitempty"`
	Limits        limits          `json:"limits"`
}

var namePattern = regexp.MustCompile(`^[a-z][a-z0-9-]{0,39}$`)

func scenarioNames() ([]string, error) {
	entries, err := examples.ReadDir("scenarios")
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, strings.TrimSuffix(entry.Name(), ".json"))
	}
	return names, nil
}

func loadScenario(source string) (scenario, error) {
	var file io.ReadCloser
	var err error
	if namePattern.MatchString(source) {
		file, err = examples.Open("scenarios/" + source + ".json")
	} else {
		file, err = os.Open(source)
	}
	if err != nil {
		return scenario{}, err
	}
	defer file.Close()
	return decodeScenario(file)
}

func decodeScenario(r io.Reader) (scenario, error) {
	decoder := json.NewDecoder(io.LimitReader(r, 1<<20))
	decoder.DisallowUnknownFields()
	var cfg scenario
	if err := decoder.Decode(&cfg); err != nil {
		return scenario{}, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return scenario{}, errors.New("expected a single scenario document")
	}
	return cfg, cfg.validate()
}

func (cfg scenario) validate() error {
	if !namePattern.MatchString(cfg.Name) {
		return errors.New("invalid scenario name")
	}
	if cfg.Workers < 1 || cfg.Workers > 64 || cfg.WorkerGroups < 1 || cfg.WorkerGroups > min(cfg.Workers, 8) {
		return errors.New("use 1–64 workers and 1–8 worker processes, with at least one worker in each process")
	}
	if cfg.RequestMS < 30 || cfg.RequestMS > 10000 || cfg.LeaseMS <= cfg.RequestMS+50 || cfg.LeaseMS > 30000 {
		return errors.New("lease must exceed the request timeout by more than 50 ms")
	}
	if cfg.MaxAttempts < 1 || cfg.MaxAttempts > 100 || cfg.HealthyMS < 0 || cfg.HealthyMS >= cfg.RequestMS || cfg.DuplicateEach < 0 {
		return errors.New("invalid attempt limit, healthy delay, or failure-after-effect interval")
	}
	if cfg.RestoreMS < 0 || cfg.RestoreMS >= cfg.DeadlineMS || cfg.DeadlineMS > 120000 {
		return errors.New("recovery measurement and deadline must fall within a two-minute trial")
	}
	if len(cfg.Tenants) == 0 || len(cfg.Tenants) > 16 || len(cfg.Load) == 0 || len(cfg.Load) > 32 || len(cfg.Faults) > 32 {
		return errors.New("invalid number of tenants, load phases, or fault windows")
	}
	tenants := make(map[string]bool)
	for _, tenant := range cfg.Tenants {
		if !namePattern.MatchString(tenant.Name) || tenants[tenant.Name] {
			return fmt.Errorf("invalid or repeated tenant %q", tenant.Name)
		}
		tenants[tenant.Name] = true
	}
	total := 0
	lastEnd := 0
	fresh := make(map[string]bool)
	for _, phase := range cfg.Load {
		if phase.FromMS < lastEnd || phase.ToMS <= phase.FromMS || phase.ToMS >= cfg.DeadlineMS {
			return errors.New("load phases must be ordered, disjoint, and end before the deadline")
		}
		lastEnd = phase.ToMS
		combinedRate := 0
		for tenant, rate := range phase.Rates {
			if !tenants[tenant] || rate < 0 || rate > 1000 {
				return fmt.Errorf("invalid load rate for tenant %q", tenant)
			}
			combinedRate += rate
			total += ((phase.ToMS-phase.FromMS)*rate + 999) / 1000
			if rate > 0 && phase.ToMS > cfg.RestoreMS {
				fresh[tenant] = true
			}
		}
		if combinedRate > 2000 {
			return errors.New("total offered rate may not exceed 2000 jobs/s")
		}
	}
	if total < 1 || total > 20000 {
		return errors.New("a trial must schedule 1–20000 jobs")
	}
	for i, fault := range cfg.Faults {
		if fault.FromMS < 0 || fault.ToMS <= fault.FromMS || fault.ToMS > cfg.RestoreMS ||
			fault.DelayMS < 0 || fault.DelayMS > 30000 || (fault.Tenant != "" && !tenants[fault.Tenant]) ||
			(fault.Status != 204 && fault.Status != 429 && fault.Status != 503) {
			return fmt.Errorf("invalid fault window %d", i+1)
		}
		for _, prior := range cfg.Faults[:i] {
			if (prior.Tenant == "" || fault.Tenant == "" || prior.Tenant == fault.Tenant) &&
				prior.FromMS < fault.ToMS && fault.FromMS < prior.ToMS {
				return errors.New("overlapping faults cannot target the same tenant")
			}
		}
	}
	if cfg.Crash != nil && (cfg.WorkerGroups < 2 || cfg.Crash.AfterMS < 0 ||
		cfg.Crash.AfterMS >= cfg.RestoreMS || cfg.Crash.RestartMS < 0 || cfg.Crash.RestartMS >= cfg.DeadlineMS-cfg.Crash.AfterMS) {
		return errors.New("worker crash requires two processes and a crash window before recovery measurement")
	}
	if cfg.Limits.MaxDrainMS < 0 || cfg.Limits.MaxDeadLetters < 0 {
		return errors.New("limits must be nonnegative")
	}
	for tenant, limit := range cfg.Limits.MaxQueueP95MS {
		if !tenants[tenant] || !fresh[tenant] || limit < 0 {
			return fmt.Errorf("queue latency limit requires post-restore traffic for %q", tenant)
		}
	}
	return nil
}
