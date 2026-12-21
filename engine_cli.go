package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

type enginePlan struct {
	Drivers []driver `json:"engines"`
	Rounds  int      `json:"rounds"`
	Jobs    int      `json:"jobs_per_load"`
	Workers int      `json:"workers"`
	Rates   []int    `json:"offered_rates"`
}

type engineBenchmark struct {
	Plan     enginePlan    `json:"plan"`
	Version  int           `json:"schema_version"`
	Go       string        `json:"go_version"`
	Platform string        `json:"platform"`
	Redis    string        `json:"redis_version,omitempty"`
	NATS     string        `json:"nats_version,omitempty"`
	LeaseMS  int           `json:"lease_ms"`
	Trials   []engineTrial `json:"trials"`
	Aborted  string        `json:"aborted,omitempty"`
}

func runEngineBench(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("engines", flag.ContinueOnError)
	selected := flags.String("engine", "all", "redis-streams, redis-streams-fenced, jetstream, or all")
	natsPath := flags.String("nats-server", "nats-server", "path to local JetStream server binary")
	rounds := flags.Int("trials", 1, "number of paired rounds per engine")
	jobs := flags.Int("jobs", 600, "jobs per load fixture")
	ratesFlag := flags.String("rates", "300,900", "comma-separated offered jobs/second for steady load and blackout")
	workers := flags.Int("workers", 8, "parallel worker sessions per load fixture")
	fencing := flags.Bool("require-fencing", false, "exit nonzero if an obsolete owner can settle")
	path := flags.String("json", "", "write a JSON benchmark report")
	verify := flags.String("verify", "", "verify a saved engine report without starting brokers")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *verify != "" {
		if flags.NArg() != 0 || *path != "" {
			return errors.New("offline verification takes one report and no output path")
		}
		return verifyEngineFile(*verify, *fencing)
	}
	if flags.NArg() != 0 || *jobs < 30 || *jobs > 10000 || *workers < 1 || *workers > 32 || *rounds < 1 || *rounds > 20 {
		return errors.New("use 30–10000 jobs, 1–32 workers and 1–20 trials")
	}
	rates := []int{}
	for _, raw := range strings.Split(*ratesFlag, ",") {
		rate, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || rate < 20 || rate > 4000 || *jobs*1000/rate < 300 || *jobs > rate*30 || slices.Contains(rates, rate) {
			return errors.New("rates must be distinct, in 20–4000 jobs/s, and schedule 300 ms to 30 s of work")
		}
		rates = append(rates, rate)
	}
	if len(rates) > 8 {
		return errors.New("use at most eight offered rates")
	}
	drivers := engineDrivers
	if *selected != "all" {
		if !slices.Contains(drivers, driver(*selected)) {
			return fmt.Errorf("unknown engine %q", *selected)
		}
		drivers = []driver{driver(*selected)}
	}
	report := engineBenchmark{Version: 1, Go: runtime.Version(), Platform: runtime.GOOS + "/" + runtime.GOARCH, LeaseMS: 200,
		Plan: enginePlan{Drivers: drivers, Rounds: *rounds, Jobs: *jobs, Workers: *workers, Rates: rates}}
	if slices.Contains(drivers, jetStream) {
		out, err := exec.CommandContext(ctx, *natsPath, "--version").Output()
		if err != nil {
			return fmt.Errorf("check nats-server (set -nats-server if needed): %w", err)
		}
		report.NATS = strings.TrimSpace(string(out))
	}
	if slices.Contains(drivers, streams) || slices.Contains(drivers, fencedStreams) {
		out, err := exec.CommandContext(ctx, "redis-server", "--version").Output()
		if err != nil {
			return fmt.Errorf("check redis-server: %w", err)
		}
		report.Redis = strings.TrimSpace(string(out))
	}
	runErr := runEngineMatrix(ctx, drivers, *natsPath, *rounds, *workers, *jobs, rates, &report)
	if runErr != nil {
		report.Aborted = runErr.Error()
	}
	fmt.Println("| Engine | Probe | Rate | Round | Acked / accepted | Effects | Missing | Replays | Stale ack | Latency p95 ms |")
	fmt.Println("|---|---|---:|---:|---:|---:|---:|---:|---|---:|")
	var failures int
	for _, row := range report.Trials {
		stale := "—"
		if row.StaleAckAllowed != nil {
			stale = strconv.FormatBool(*row.StaleAckAllowed)
			if *fencing && *row.StaleAckAllowed {
				failures++
			}
		}
		latency := "—"
		if row.DeliveryP95US != nil {
			latency = fmt.Sprintf("%.2f", float64(*row.DeliveryP95US)/1000)
		}
		fmt.Printf("| %s | %s | %d | %d | %d / %d | %d | %d | %d | %s | %s |\n", row.Driver, row.Probe, row.OfferedRate, row.Round,
			row.Acknowledged, row.Accepted, row.Applied, row.Missing, row.EffectReplays, stale, latency)
		for _, problem := range row.Problems {
			fmt.Fprintln(os.Stderr, "  "+problem)
			failures++
		}
	}
	if *path != "" {
		data, err := json.MarshalIndent(report, "", "  ")
		if err == nil {
			err = writeOutput(*path, append(data, '\n'))
		}
		runErr = errors.Join(runErr, err)
	}
	if runErr == nil && failures == 0 {
		runErr = verifyEngineEvidence(report, *fencing)
	}
	if failures > 0 {
		runErr = errors.Join(runErr, fmt.Errorf("%d engine contract findings failed configured expectations", failures))
	}
	return runErr
}

func runEngineMatrix(ctx context.Context, drivers []driver, natsServer string, rounds, workers, jobs int, rates []int, report *engineBenchmark) error {
	for i := range rounds {
		for j := range drivers {
			selected := drivers[(i+j)%len(drivers)]
			fmt.Fprintf(os.Stderr, "Running %s round %d\n", selected, i+1)
			rows, err := runEngineRound(ctx, selected, natsServer, report.LeaseMS, i+1, workers, jobs, rates)
			report.Trials = append(report.Trials, rows...)
			if err != nil {
				return fmt.Errorf("%s round %d: %w", selected, i+1, err)
			}
		}
	}
	return nil
}

func runEngineRound(ctx context.Context, selected driver, natsServer string, lease, round, workers, jobs int, rates []int) ([]engineTrial, error) {
	fixture, err := startEngineFixture(ctx, selected, natsServer, lease)
	if err != nil {
		return nil, err
	}
	defer fixture.stop()
	var rows []engineTrial
	run := func(namespace string, budget time.Duration, probe func(context.Context, engineSpec, engine) (engineTrial, error)) error {
		probeCtx, cancel := context.WithTimeout(ctx, budget)
		defer cancel()
		spec := fixture.spec
		spec.Namespace = namespace
		producer, err := openEngine(probeCtx, spec, "publisher", true)
		if err != nil {
			return err
		}
		defer producer.close()
		row, err := probe(probeCtx, spec, producer)
		if err != nil {
			return fmt.Errorf("%s: %w", namespace, err)
		}
		rows = append(rows, row)
		return nil
	}
	if err := run("crash", 7*time.Second, func(ctx context.Context, spec engineSpec, e engine) (engineTrial, error) {
		return killAfterEffect(ctx, spec, e, round)
	}); err != nil {
		return rows, err
	}
	for _, name := range []string{"handoff", "handoff-reused-owner"} {
		if err := run(name, 4*time.Second, func(ctx context.Context, spec engineSpec, e engine) (engineTrial, error) {
			return staleHandoff(ctx, spec, e, round, name == "handoff-reused-owner")
		}); err != nil {
			return rows, err
		}
	}
	for _, rate := range rates {
		for _, mode := range []string{"steady", "blackout"} {
			if err := run(fmt.Sprintf("%s-%d", mode, rate), time.Duration(jobs)*time.Second/time.Duration(rate)+8*time.Second,
				func(ctx context.Context, spec engineSpec, e engine) (engineTrial, error) {
					return runEngineLoad(ctx, spec, e, round, workers, jobs, rate, mode == "blackout")
				}); err != nil {
				return rows, err
			}
		}
	}
	return rows, nil
}
