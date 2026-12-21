package main

import (
	"cmp"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"path/filepath"
	"slices"
)

type runGroup struct {
	scenario string
	policy   policy
}

type pairKey struct {
	runGroup
	seed uint64
}

type metricKey struct {
	runGroup
	metric string
}

type pairedTiming struct {
	before, after []int64
}

type comparisonRow struct {
	Scenario    string  `json:"scenario"`
	Policy      policy  `json:"policy"`
	Metric      string  `json:"metric"`
	Pairs       int     `json:"pairs"`
	BeforeMS    float64 `json:"median_before_ms"`
	AfterMS     float64 `json:"median_after_ms"`
	DeltaMS     float64 `json:"median_paired_change_ms"`
	AllowanceMS float64 `json:"allowed_change_ms"`
	Regressed   bool    `json:"regressed"`
}

type comparisonReport struct {
	Pairs       int             `json:"paired_trials"`
	Rows        []comparisonRow `json:"timing_comparisons"`
	Regressions []string        `json:"regressions"`
}

func medianInt(values []int64) float64 {
	slices.Sort(values)
	i := len(values) / 2
	if len(values)%2 == 1 {
		return float64(values[i])
	}
	return (float64(values[i-1]) + float64(values[i])) / 2
}

func indexTrials(report benchmarkReport) (map[pairKey]trialResult, error) {
	index := make(map[pairKey]trialResult, len(report.Trials))
	for _, trial := range report.Trials {
		key := pairKey{runGroup{trial.Scenario, trial.Policy}, trial.Seed}
		if _, present := index[key]; present {
			return nil, fmt.Errorf("duplicate trial %s/%s seed %d", key.scenario, key.policy, key.seed)
		}
		index[key] = trial
	}
	return index, nil
}

func verifyComparable(before, after benchmarkReport) error {
	if before.Aborted != "" || after.Aborted != "" {
		return errors.New("cannot compare an aborted benchmark")
	}
	if before.Platform != after.Platform || before.Go != after.Go {
		return errors.New("comparison requires matching platform and Go version")
	}
	index := make(map[string]string)
	for _, cfg := range before.Scenarios {
		value, err := json.Marshal(cfg)
		if err != nil {
			return err
		}
		if _, present := index[cfg.Name]; present {
			return errors.New("duplicate baseline scenario")
		}
		index[cfg.Name] = string(value)
	}
	for _, cfg := range after.Scenarios {
		value, err := json.Marshal(cfg)
		if err != nil {
			return err
		}
		if index[cfg.Name] != string(value) {
			return fmt.Errorf("scenario %q changed configuration or gates", cfg.Name)
		}
		delete(index, cfg.Name)
	}
	if len(index) != 0 {
		return errors.New("candidate scenario set does not match baseline")
	}
	return nil
}

func compareReports(before, after benchmarkReport, relative, floor float64) (comparisonReport, error) {
	result := comparisonReport{Rows: []comparisonRow{}, Regressions: []string{}}
	if err := verifyComparable(before, after); err != nil {
		return result, err
	}
	baseline, err := indexTrials(before)
	if err != nil {
		return result, err
	}
	candidate, err := indexTrials(after)
	if err != nil {
		return result, err
	}
	if len(baseline) != len(candidate) {
		return result, errors.New("reports contain different numbers of trial pairs")
	}
	keys := make([]pairKey, 0, len(baseline))
	for key := range baseline {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b pairKey) int {
		return cmp.Or(cmp.Compare(a.scenario, b.scenario), cmp.Compare(a.policy, b.policy), cmp.Compare(a.seed, b.seed))
	})
	points := make(map[metricKey]*pairedTiming)
	for _, key := range keys {
		left := baseline[key]
		right, ok := candidate[key]
		id := fmt.Sprintf("%s/%s seed %d", key.scenario, key.policy, key.seed)
		if !ok {
			return result, fmt.Errorf("missing candidate trial for %s", id)
		}
		result.Pairs++
		if len(left.Invariants) > 0 || left.Accepted != left.Offered ||
			left.Outstanding != 0 || left.Completed+left.Dead != left.Offered {
			return result, fmt.Errorf("baseline trial %s failed correctness or completion", id)
		}
		if len(right.Invariants) > 0 || right.Accepted != right.Offered ||
			right.Outstanding != 0 || right.Completed+right.Dead != right.Offered {
			result.Regressions = append(result.Regressions, id+" failed correctness or completion")
		}
		if right.Dead > left.Dead {
			result.Regressions = append(result.Regressions, fmt.Sprintf("%s dead letters increased from %d to %d", id, left.Dead, right.Dead))
		}
		if len(left.GateFailures) == 0 && len(right.GateFailures) > 0 {
			result.Regressions = append(result.Regressions, id+" regressed from gate pass to gate failure")
		}
		add := func(name string, left, right *int64) {
			if left != nil && right == nil {
				result.Regressions = append(result.Regressions, id+" lost metric "+name)
			}
			if left == nil || right == nil {
				return
			}
			metric := metricKey{key.runGroup, name}
			pair := points[metric]
			if pair == nil {
				pair = &pairedTiming{}
				points[metric] = pair
			}
			pair.before = append(pair.before, *left)
			pair.after = append(pair.after, *right)
		}
		add("backlog drain", left.DrainMS, right.DrainMS)
		add("delivery p95", left.DeliveryP95MS, right.DeliveryP95MS)
		for _, tenant := range left.Tenants {
			index := slices.IndexFunc(right.Tenants, func(t tenantResult) bool { return t.Name == tenant.Name })
			if index < 0 {
				result.Regressions = append(result.Regressions, id+" lost tenant "+tenant.Name)
				continue
			}
			add(tenant.Name+" fresh queue p95", tenant.FreshWaitP95MS, right.Tenants[index].FreshWaitP95MS)
		}
	}

	metrics := make([]metricKey, 0, len(points))
	for key := range points {
		metrics = append(metrics, key)
	}
	slices.SortFunc(metrics, func(a, b metricKey) int {
		return cmp.Or(cmp.Compare(a.scenario, b.scenario), cmp.Compare(a.policy, b.policy), cmp.Compare(a.metric, b.metric))
	})
	for _, key := range metrics {
		point := points[key]
		deltas := make([]int64, len(point.before))
		for i, left := range point.before {
			deltas[i] = point.after[i] - left
		}
		old, newer, delta := medianInt(point.before), medianInt(point.after), medianInt(deltas)
		allowance := math.Max(floor, old*relative/100)
		row := comparisonRow{key.scenario, key.policy, key.metric, len(deltas), old, newer, delta, allowance, delta > allowance}
		result.Rows = append(result.Rows, row)
		if row.Regressed {
			result.Regressions = append(result.Regressions, fmt.Sprintf("%s/%s %s grew %.1f ms (limit %.1f ms)", key.scenario, key.policy, key.metric, delta, allowance))
		}
	}
	return result, nil
}

func runCompare(args []string) error {
	flags := flag.NewFlagSet("compare", flag.ContinueOnError)
	beforePath := flags.String("before", "", "baseline queue benchmark JSON")
	afterPath := flags.String("after", "", "candidate queue benchmark JSON")
	relative := flags.Float64("max-relative-pct", 20, "relative timing regression allowance")
	floor := flags.Float64("noise-floor-ms", 25, "minimum allowed absolute timing change")
	jsonPath := flags.String("json", "", "write a comparison report")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *beforePath == "" || *afterPath == "" || *relative < 0 ||
		*floor < 0 || math.IsNaN(*relative) || math.IsNaN(*floor) || math.IsInf(*relative, 0) || math.IsInf(*floor, 0) {
		return errors.New("comparison requires two benchmark reports and finite nonnegative allowances")
	}
	if *jsonPath != "" {
		destination, err := filepath.Abs(*jsonPath)
		if err != nil {
			return err
		}
		for _, input := range []string{*beforePath, *afterPath} {
			source, err := filepath.Abs(input)
			if err != nil {
				return err
			}
			if source == destination {
				return errors.New("comparison output cannot overwrite an input report")
			}
		}
	}
	before, err := loadBenchmark(*beforePath)
	if err != nil {
		return fmt.Errorf("baseline: %w", err)
	}
	after, err := loadBenchmark(*afterPath)
	if err != nil {
		return fmt.Errorf("candidate: %w", err)
	}
	report, err := compareReports(before, after, *relative, *floor)
	if err != nil {
		return err
	}
	fmt.Println("| Scenario | Policy | Metric | Pairs | Before ms | After ms | Paired Δ ms | Allowance ms |")
	fmt.Println("|---|---|---|---:|---:|---:|---:|---:|")
	for _, row := range report.Rows {
		fmt.Printf("| %s | %s | %s | %d | %.1f | %.1f | %+.1f | %.1f |\n", row.Scenario, row.Policy, row.Metric, row.Pairs,
			row.BeforeMS, row.AfterMS, row.DeltaMS, row.AllowanceMS)
	}
	for _, failure := range report.Regressions {
		fmt.Println("- " + failure)
	}
	if *jsonPath != "" {
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return err
		}
		if err := writeOutput(*jsonPath, append(data, '\n')); err != nil {
			return err
		}
	}
	if len(report.Regressions) > 0 {
		return fmt.Errorf("%d regressions detected across %d trial pairs", len(report.Regressions), report.Pairs)
	}
	return nil
}
