package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
)

type engineTrialKey struct {
	engine driver
	round  int
	probe  string
	rate   int
}

// Verify both outcomes and experimental coverage. A short or aborted report
// cannot masquerade as clean evidence by omitting a failed probe.
func verifyEngineEvidence(report engineBenchmark, requireFence bool) error {
	if report.Version != 1 || report.Aborted != "" || report.LeaseMS <= 0 || len(report.Trials) == 0 {
		return errors.New("expected a complete engine report with schema version 1")
	}
	plan := report.Plan
	if plan.Rounds < 1 || plan.Rounds > 20 || plan.Jobs < 30 || plan.Jobs > 10000 ||
		plan.Workers < 1 || plan.Workers > 32 || len(plan.Drivers) == 0 || len(plan.Rates) == 0 || len(plan.Rates) > 8 {
		return errors.New("missing or invalid experiment plan")
	}
	drivers := make(map[driver]bool)
	for _, engine := range plan.Drivers {
		if drivers[engine] || !slices.Contains(engineDrivers, engine) {
			return errors.New("invalid or repeated planned engine")
		}
		drivers[engine] = true
	}
	rates := make(map[int]bool)
	for _, rate := range plan.Rates {
		if rate < 20 || rate > 4000 || rates[rate] || plan.Jobs*1000/rate < 300 || plan.Jobs > rate*30 {
			return errors.New("invalid or repeated planned rate")
		}
		rates[rate] = true
	}
	trials := make(map[engineTrialKey]engineTrial)
	var faults []error
	for _, row := range report.Trials {
		if row.Round < 1 || row.Round > plan.Rounds || !drivers[row.Driver] {
			return errors.New("invalid engine or round in evidence")
		}
		key := engineTrialKey{row.Driver, row.Round, row.Probe, row.OfferedRate}
		if _, found := trials[key]; found {
			return fmt.Errorf("duplicate engine trial: %+v", key)
		}
		trials[key] = row
		if len(row.Problems) != 0 || row.Broker != (engineState{}) {
			faults = append(faults, fmt.Errorf("%+v recorded unexpected findings or unsettled work", key))
		}
		switch row.Probe {
		case "worker-kill-after-effect":
			if row.OfferedRate != 0 || row.Accepted != 1 || row.Acknowledged != 1 || row.Applied != 1 ||
				row.EffectReplays != 1 || row.Missing != 0 || row.RecoveryUS == nil || *row.RecoveryUS <= 0 {
				faults = append(faults, fmt.Errorf("%+v did not verify one durable effect and one replay", key))
			}
		case "stale-ack-after-handoff", "stale-ack-reused-owner":
			wantAllowed := row.Driver != fencedStreams
			bad := row.OfferedRate != 0 || row.Accepted != 1 || row.Acknowledged != 1 ||
				row.StaleAckAllowed == nil || *row.StaleAckAllowed != wantAllowed
			if wantAllowed {
				bad = bad || row.Applied != 0 || row.Missing != 1 || requireFence
			} else {
				bad = bad || row.Applied != 1 || row.Missing != 0
			}
			if bad {
				faults = append(faults, fmt.Errorf("%+v failed the selected stale acknowledgment contract", key))
			}
		case "steady-load", "dependency-blackout":
			if row.Accepted != plan.Jobs || row.Workers != plan.Workers || !rates[row.OfferedRate] ||
				row.Acknowledged != row.Accepted || row.Applied != row.Accepted || row.Missing != 0 ||
				row.DeliveryP95US == nil || row.PublishP95US == nil || row.EnqueueSlipP95US == nil || row.ElapsedUS <= 0 {
				faults = append(faults, fmt.Errorf("%+v has incomplete load or timing evidence", key))
			}
			if row.Probe == "dependency-blackout" && (row.FailedAttempts <= 0 || row.BacklogDrainUS == nil) {
				faults = append(faults, fmt.Errorf("%+v did not measure blackout recovery", key))
			}
		default:
			return fmt.Errorf("unrecognized probe %q", row.Probe)
		}
	}
	if len(rates) == 0 {
		return errors.New("no load rate is present in the evidence")
	}
	required := func(engine driver, round int, probe string, rate int) {
		key := engineTrialKey{engine, round, probe, rate}
		if _, ok := trials[key]; !ok {
			faults = append(faults, fmt.Errorf("missing engine trial: %+v", key))
		}
	}
	for _, engine := range engineDrivers {
		if !drivers[engine] {
			continue
		}
		for round := 1; round <= plan.Rounds; round++ {
			for _, probe := range []string{"worker-kill-after-effect", "stale-ack-after-handoff", "stale-ack-reused-owner"} {
				required(engine, round, probe, 0)
			}
			for rate := range rates {
				required(engine, round, "steady-load", rate)
				required(engine, round, "dependency-blackout", rate)
			}
		}
	}
	return errors.Join(faults...)
}

func verifyEngineFile(path string, requireFence bool) error {
	input, err := os.Open(path)
	if err != nil {
		return err
	}
	defer input.Close()
	decoder := json.NewDecoder(io.LimitReader(input, 32<<20))
	var report engineBenchmark
	if err := decoder.Decode(&report); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("expected one engine report document")
	}
	if err := verifyEngineEvidence(report, requireFence); err != nil {
		return err
	}
	fmt.Printf("Verified %d engine trial records and their required probe coverage.\n", len(report.Trials))
	return nil
}
