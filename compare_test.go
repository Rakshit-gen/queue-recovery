package main

import (
	"strings"
	"testing"
)

func comparisonFixture(drain ...int64) benchmarkReport {
	report := benchmarkReport{Version: 2, Platform: "local", Go: "test", Scenarios: []scenario{{Name: "fixture"}}}
	for i, timing := range drain {
		report.Trials = append(report.Trials, trialResult{
			Scenario: "fixture", Policy: fair, Seed: uint64(i), Offered: 10, Accepted: 10, Completed: 10,
			DrainMS: &timing,
		})
	}
	return report
}

func TestComparePairsSeedsBeforeComputingMedianChange(t *testing.T) {
	left := comparisonFixture(10, 100, 110)
	right := comparisonFixture(100, 105, 120)
	right.Trials[0], right.Trials[2] = right.Trials[2], right.Trials[0]
	report, err := compareReports(left, right, 0, 15)
	if err != nil || len(report.Rows) != 1 || report.Rows[0].DeltaMS != 10 || len(report.Regressions) != 0 {
		t.Fatalf("unexpected pairing result: %+v, err %v", report, err)
	}
}

func TestCompareRejectsScenarioDriftAndTracksAnyGateRegression(t *testing.T) {
	left, right := comparisonFixture(10), comparisonFixture(10)
	right.Scenarios[0].Limits.MaxDrainMS = 20
	if _, err := compareReports(left, right, 20, 25); err == nil {
		t.Fatal("incompatible scenario was accepted")
	}
	right.Scenarios[0].Limits.MaxDrainMS = 0
	right.Trials[0].GateFailures = []string{"example"}
	report, err := compareReports(left, right, 20, 25)
	if err != nil || len(report.Regressions) != 1 || !strings.Contains(report.Regressions[0], "gate failure") {
		t.Fatalf("gate regression not detected: %+v, err %v", report, err)
	}
}
