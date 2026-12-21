package main

import (
	"strings"
	"testing"
	"time"
)

func TestReconciliationSeparatesDeadLettersFromLostJobs(t *testing.T) {
	cfg := scenario{Name: "test", RestoreMS: 500, Tenants: []tenantConfig{{"quiet"}}}
	start := time.UnixMilli(1000)
	jobs := []offeredJob{{"quiet", 0}, {"quiet", time.Second}, {"quiet", time.Second}}
	snapshot := queueSnapshot{
		accepted: map[string]string{"0": "1000", "1": "2000", "2": "2000"},
		first:    map[string]string{"0": "1010", "1": "2025"},
		done:     map[string]string{"1": "2100"},
		dead:     map[string]string{"0": "1250"},
		effects:  map[string]string{"1": "1"},
		pending:  map[string]int{"2": 1},
	}
	result := summarize(cfg, fixed, 42, jobs, start, snapshot)
	result.evaluate(limits{MaxDrainMS: 200, MaxDeadLetters: 1})
	if len(result.Invariants) != 0 || result.Outstanding != 1 || result.Dead != 1 || *result.DrainMS != 0 ||
		*result.Tenants[0].FreshWaitP95MS != 25 || len(result.GateFailures) == 0 {
		t.Fatalf("unexpected reconciliation: %+v", result)
	}

	delete(snapshot.pending, "2")
	snapshot.effects["1"] = "2"
	result = summarize(cfg, fixed, 42, jobs, start, snapshot)
	issues := strings.Join(result.Invariants, "\n")
	if !strings.Contains(issues, "missing or conflicting") || !strings.Contains(issues, "duplicate effects") {
		t.Fatalf("lost jobs and duplicated effects must be detected: %s", issues)
	}
}

func TestBundledScenariosValidate(t *testing.T) {
	names, err := scenarioNames()
	if err != nil || len(names) == 0 {
		t.Fatalf("scenario list: %v, %v", names, err)
	}
	for _, name := range names {
		cfg, err := loadScenario(name)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if jobs := workload(cfg); len(jobs) == 0 || jobs[len(jobs)-1].At >= ms(cfg.DeadlineMS) {
			t.Fatalf("%s: missing or out-of-bounds workload", name)
		}
	}
}

func TestScenarioRejectsUnknownFields(t *testing.T) {
	if _, err := decodeScenario(strings.NewReader(`{"name":"invalid","surprise":42}`)); err == nil {
		t.Fatal("unknown scenario field accepted")
	}
}
