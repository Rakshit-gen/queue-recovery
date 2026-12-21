package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
)

var version = "dev"

type benchmarkReport struct {
	Version   int           `json:"schema_version"`
	Go        string        `json:"go_version"`
	Platform  string        `json:"platform"`
	Aborted   string        `json:"aborted_reason,omitempty"`
	Scenarios []scenario    `json:"scenarios"`
	Trials    []trialResult `json:"trials"`
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("queue-recovery", flag.ContinueOnError)
	flags.Usage = func() {
		fmt.Fprintln(flags.Output(), "Usage: queue-recovery [benchmark flags]")
		fmt.Fprintln(flags.Output(), "       queue-recovery durability -help")
		fmt.Fprintln(flags.Output(), "       queue-recovery compare -help")
		fmt.Fprintln(flags.Output(), "       queue-recovery engines -help")
		fmt.Fprintln(flags.Output(), "       queue-recovery external -help")
		fmt.Fprintln(flags.Output(), "       queue-recovery failover -help")
		fmt.Fprintln(flags.Output(), "       queue-recovery web -help")
		flags.PrintDefaults()
	}
	redisURL := flags.String("redis", "redis://127.0.0.1:6379/0", "Redis connection URL")
	policyFlag := flags.String("policy", "all", "fixed, budgeted-fifo, budgeted, fair, or all")
	scenarioFlag := flags.String("scenario", "slow-receiver", "bundled scenario name or JSON file")
	suite := flags.Bool("suite", false, "run every bundled scenario")
	list := flags.Bool("list", false, "list bundled scenarios")
	trials := flags.Int("trials", 1, "number of trials per policy and scenario")
	seed := flags.Uint64("seed", 42, "first trial seed for retry jitter")
	drainLimit := flags.Int("drain-limit-ms", -1, "override pre-restore backlog drain limit")
	quietLimit := flags.Int("quiet-limit-ms", -1, "override quiet tenant p95 limit")
	enforce := flags.Bool("enforce", false, "exit nonzero if a selected trial misses a gate")
	jobLedger := flags.Bool("job-ledger", false, "include job-level evidence in JSON output")
	output := flags.String("json", "", "write scenario definitions and trial results")
	html := flags.String("html", "", "write a standalone interactive report")
	fromJSON := flags.String("from-json", "", "render a saved schema-v2 report without connecting to Redis")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() > 0 {
		return errors.New("unexpected positional argument")
	}
	if *fromJSON != "" {
		if *html == "" {
			return errors.New("-from-json requires an -html output path")
		}
		return renderSaved(*fromJSON, *html)
	}
	names, err := scenarioNames()
	if err != nil {
		return err
	}
	if *list {
		for _, name := range names {
			fmt.Println(name)
		}
		return nil
	}
	if *trials < 1 || *drainLimit < -1 || *quietLimit < -1 {
		return errors.New("trials must be positive and limit overrides must be nonnegative")
	}
	const maxReportSeed = 1<<53 - 1
	if *seed > maxReportSeed || uint64(*trials-1) > maxReportSeed-*seed {
		return errors.New("trial seeds must fit exactly in an HTML report")
	}
	if *output != "" && *html != "" {
		jsonPath, _ := filepath.Abs(*output)
		htmlPath, _ := filepath.Abs(*html)
		if jsonPath == htmlPath {
			return errors.New("JSON and HTML require different output files")
		}
	}

	selected := policies
	if *policyFlag != "all" {
		p := policy(*policyFlag)
		if !slices.Contains(policies, p) {
			return fmt.Errorf("unknown policy %q", p)
		}
		selected = []policy{p}
	}
	if !*suite {
		names = []string{*scenarioFlag}
	}
	report := benchmarkReport{Version: 2, Go: runtime.Version(), Platform: runtime.GOOS + "/" + runtime.GOARCH}
	for _, name := range names {
		cfg, err := loadScenario(name)
		if err != nil {
			return fmt.Errorf("scenario %s: %w", name, err)
		}
		if *drainLimit >= 0 {
			cfg.Limits.MaxDrainMS = *drainLimit
		}
		if *quietLimit >= 0 {
			if cfg.Limits.MaxQueueP95MS == nil {
				cfg.Limits.MaxQueueP95MS = make(map[string]int)
			}
			cfg.Limits.MaxQueueP95MS["quiet"] = *quietLimit
			if err := cfg.validate(); err != nil {
				return fmt.Errorf("quiet limit override: %w", err)
			}
		}
		report.Scenarios = append(report.Scenarios, cfg)
	}

	client, err := openRedis(*redisURL)
	if err != nil {
		return err
	}
	defer client.Close()
	probe, stopProbe := context.WithTimeout(ctx, 3*time.Second)
	err = client.Ping(probe).Err()
	stopProbe()
	if err != nil {
		return fmt.Errorf("connect to Redis: %w", err)
	}

	trialErr := runMatrix(ctx, client, *redisURL, selected, *trials, *seed, *enforce, *jobLedger, &report)
	if len(report.Trials) == 0 {
		return trialErr
	}
	printReport(report.Trials)
	var saveErr error
	if *output != "" {
		data, err := json.MarshalIndent(report, "", "  ")
		if err == nil {
			err = writeOutput(*output, append(data, '\n'))
		}
		saveErr = errors.Join(saveErr, err)
	}
	if *html != "" {
		saveErr = errors.Join(saveErr, writeHTML(*html, report))
	}
	return errors.Join(trialErr, saveErr)
}

func runMatrix(ctx context.Context, client *redis.Client, redisURL string, selected []policy,
	trials int, seed uint64, enforce, includeJobs bool, report *benchmarkReport) error {
	failedInvariant, failedGate := false, false
	for _, cfg := range report.Scenarios {
		for i := range trials {
			for j := range selected {
				p := selected[(i+j)%len(selected)]
				trialSeed := seed + uint64(i)
				fmt.Fprintf(os.Stderr, "Running %s / %s with seed %d\n", cfg.Name, p, trialSeed)
				result, err := runTrial(ctx, client, redisURL, cfg, p, trialSeed, includeJobs)
				if err != nil {
					err = fmt.Errorf("%s / %s seed %d: %w", cfg.Name, p, trialSeed, err)
					report.Aborted = err.Error()
					return err
				}
				report.Trials = append(report.Trials, result)
				failedInvariant = failedInvariant || len(result.Invariants) > 0
				failedGate = failedGate || len(result.GateFailures) > 0
				for _, issue := range result.Invariants {
					fmt.Fprintf(os.Stderr, "  invariant: %s\n", issue)
				}
				for _, failure := range result.GateFailures {
					fmt.Fprintf(os.Stderr, "  gate: %s\n", failure)
				}
			}
		}
	}
	if failedInvariant {
		return errors.New("one or more trials failed invariant checks")
	}
	if enforce && failedGate {
		return errors.New("one or more trials missed a reliability gate")
	}
	return nil
}

func renderSaved(input, output string) error {
	source, err := filepath.Abs(input)
	if err != nil {
		return err
	}
	destination, err := filepath.Abs(output)
	if err != nil {
		return err
	}
	if source == destination {
		return errors.New("cannot overwrite the input report")
	}
	report, err := loadBenchmark(input)
	if err != nil {
		return err
	}
	return writeHTML(output, report)
}

func loadBenchmark(path string) (benchmarkReport, error) {
	var report benchmarkReport
	file, err := os.Open(path)
	if err != nil {
		return report, err
	}
	defer file.Close()
	decoder := json.NewDecoder(io.LimitReader(file, 64<<20))
	if err := decoder.Decode(&report); err != nil {
		return report, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return report, errors.New("expected a single report document")
	}
	if report.Version != 2 || len(report.Scenarios) == 0 || len(report.Trials) == 0 {
		return report, errors.New("expected a schema-v2 queue recovery report with trials")
	}
	return report, nil
}

func writeOutput(path string, data []byte) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".queue-recovery-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	var err error
	if len(os.Args) == 2 && os.Args[1] == "-version" {
		fmt.Printf("queue-recovery %s\n", version)
	} else if len(os.Args) == 2 && os.Args[1] == "__worker" {
		err = runWorker(ctx, os.Stdin)
	} else if len(os.Args) > 1 && os.Args[1] == "durability" {
		err = runDurability(ctx, os.Args[2:])
	} else if len(os.Args) > 1 && os.Args[1] == "compare" {
		err = runCompare(os.Args[2:])
	} else if len(os.Args) > 1 && os.Args[1] == "engines" {
		err = runEngineBench(ctx, os.Args[2:])
	} else if len(os.Args) > 1 && os.Args[1] == "external" {
		err = runExternal(ctx, os.Args[2:])
	} else if len(os.Args) > 1 && os.Args[1] == "failover" {
		err = runFailover(ctx, os.Args[2:])
	} else if len(os.Args) > 1 && os.Args[1] == "web" {
		err = runWeb(ctx, os.Args[2:])
	} else if len(os.Args) == 2 && os.Args[1] == "__engine_worker" {
		err = runEngineWorker(ctx, os.Stdin)
	} else {
		err = run(ctx, os.Args[1:])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
