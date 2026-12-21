package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"

	"queue-recovery/internal/externalproto"
)

type postgresFixture struct {
	socket string
	port   int
	db     *pgx.Conn
}

const (
	pgUser     = "queue_recovery"
	pgDatabase = "postgres"
)

func pgBinary(dir, name string) string {
	if dir == "" {
		return name
	}
	return filepath.Join(dir, name)
}

func startPostgres(ctx context.Context, bin string) (postgresFixture, func(), error) {
	root, err := os.MkdirTemp("/tmp", "qr-pg-")
	if err != nil {
		return postgresFixture{}, nil, err
	}
	owned := true
	defer func() {
		if owned {
			_ = os.RemoveAll(root)
		}
	}()
	dataDir, socket := filepath.Join(root, "data"), filepath.Join(root, "socket")
	if err := os.Mkdir(socket, 0700); err != nil {
		return postgresFixture{}, nil, err
	}
	initCtx, cancelInit := context.WithTimeout(ctx, 30*time.Second)
	output, err := exec.CommandContext(initCtx, pgBinary(bin, "initdb"), "--no-locale", "--encoding=UTF8",
		"--auth=trust", "-U", pgUser, "-D", dataDir).CombinedOutput()
	cancelInit()
	if err != nil {
		return postgresFixture{}, nil, fmt.Errorf("initialize disposable Postgres (use -pg-bin if needed): %w\n%s", err, output)
	}
	log, err := os.Create(filepath.Join(root, "postgres.log"))
	if err != nil {
		return postgresFixture{}, nil, err
	}
	defer log.Close()
	const port = 55432 // each fixture has its own socket directory and opens no TCP port.
	cmd := exec.Command(pgBinary(bin, "postgres"), "-D", dataDir, "-h", "", "-k", socket, "-p", "55432",
		"-c", "fsync=on", "-c", "synchronous_commit=on", "-c", "unix_socket_permissions=0700")
	cmd.Stdout, cmd.Stderr = log, log
	child, err := startManagedProcess(cmd)
	if err != nil {
		return postgresFixture{}, nil, err
	}
	stopChild := func() {
		select {
		case <-child.done:
			return
		default:
		}
		_ = child.cmd.Process.Signal(syscall.SIGINT)
		select {
		case <-child.done:
		case <-time.After(5 * time.Second):
			_ = child.kill()
		}
	}
	ready, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	pg, err := pgx.ParseConfig("sslmode=disable")
	if err != nil {
		stopChild()
		return postgresFixture{}, nil, err
	}
	pg.Host, pg.Port, pg.Database, pg.User = socket, port, pgDatabase, pgUser
	pg.Password, pg.TLSConfig, pg.Fallbacks = "", nil, nil
	pg.RuntimeParams = map[string]string{}
	for ready.Err() == nil {
		select {
		case <-child.done:
			out, _ := os.ReadFile(log.Name())
			return postgresFixture{}, nil, fmt.Errorf("disposable Postgres exited: %v\n%s", child.err, out)
		default:
		}
		db, err := pgx.ConnectConfig(ready, pg)
		if err == nil {
			if _, err := db.Exec(ready, externalproto.Schema); err != nil {
				_ = db.Close(context.Background())
				stopChild()
				return postgresFixture{}, nil, err
			}
			owned = false
			return postgresFixture{socket, port, db}, func() {
				_ = db.Close(context.Background())
				stopChild()
				_ = os.RemoveAll(root)
			}, nil
		}
		waitUntil(ready, time.Now().Add(25*time.Millisecond))
	}
	stopChild()
	return postgresFixture{}, nil, fmt.Errorf("disposable Postgres did not start: %w", ready.Err())
}

type externalTrial struct {
	Mode       string        `json:"mode"`
	Round      int           `json:"round"`
	Accepted   int           `json:"accepted"`
	Before     externalState `json:"checkpoint"`
	Final      externalState `json:"final"`
	Missing    int           `json:"accepted_without_effect"`
	RecoveryMS int64         `json:"kill_to_replacement_outcome_ms"`
	Problems   []string      `json:"unexpected_findings"`
}

type externalState struct {
	Effects  []int64     `json:"effect_ids"`
	Attempts []string    `json:"delivery_attempts"`
	Queue    engineState `json:"queue"`
}

func observeExternal(ctx context.Context, db *pgx.Conn, broker engine, run string) (externalState, error) {
	result := externalState{Effects: []int64{}, Attempts: []string{}}
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return result, err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, "SELECT job_id FROM effects WHERE run_id=$1 ORDER BY job_id", run)
	if err != nil {
		return result, err
	}
	result.Effects, err = pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return result, err
	}
	if result.Effects == nil {
		result.Effects = []int64{}
	}
	attempts, err := tx.Query(ctx, "SELECT consumer || ':' || job_id FROM delivery_attempts WHERE run_id=$1 ORDER BY sequence", run)
	if err != nil {
		return result, err
	}
	result.Attempts, err = pgx.CollectRows(attempts, pgx.RowTo[string])
	if err != nil {
		return result, err
	}
	if result.Attempts == nil {
		result.Attempts = []string{}
	}
	if err := tx.Commit(ctx); err != nil {
		return result, err
	}
	result.Queue, err = broker.state(ctx)
	return result, err
}

func killFixtureChild(child *process) error {
	err := child.cmd.Process.Kill()
	<-child.done
	return err
}

func externalExperiment(parent context.Context, fixture engineFixture, pg postgresFixture, binary string, mode string, round int) (externalTrial, error) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	row := externalTrial{Mode: mode, Round: round, Problems: []string{}}
	spec := fixture.spec
	spec.Namespace = fmt.Sprintf("external-%s-%d", mode, round)
	producer, err := openEngine(ctx, spec, "publisher", true)
	if err != nil {
		return row, err
	}
	defer producer.close()
	if err := producer.publish(ctx, 1); err != nil {
		return row, err
	}
	row.Accepted = 1
	request := externalproto.Request{Version: externalproto.Version, RedisSocket: spec.Endpoint, Stream: "queue-recovery:" + spec.Namespace,
		Group: streamsGroup, Consumer: "original", PostgresSocket: pg.socket, PostgresPort: pg.port, PostgresUser: pgUser,
		Database: pgDatabase, RunID: spec.Namespace, LeaseMS: spec.LeaseMS, PollMS: 1800, PauseBetween: true, AckFirst: mode == "ack-first"}
	child, err := startFixtureCommand(ctx, binary, nil, request)
	if err != nil {
		return row, err
	}
	row.Before, err = observeExternal(ctx, pg.db, producer, request.RunID)
	killedAt := time.Now()
	killErr := killFixtureChild(child)
	if err := errors.Join(err, killErr); err != nil {
		return row, err
	}
	request.Consumer, request.PauseBetween, request.AckFirst = "replacement", false, false
	request.PollMS = max(800, 3*spec.LeaseMS)
	replacement, err := startFixtureCommand(ctx, binary, nil, request)
	if err != nil {
		return row, err
	}
	defer func() { _ = killFixtureChild(replacement) }()
	row.RecoveryMS = time.Since(killedAt).Milliseconds()
	row.Final, err = observeExternal(ctx, pg.db, producer, request.RunID)
	if err != nil {
		return row, err
	}
	row.Missing = 1 - len(row.Final.Effects)
	row.verify()
	return row, nil
}

func (row *externalTrial) verify() {
	if row.Final.Queue != (engineState{}) {
		row.Problems = append(row.Problems, "broker did not reach a terminal state")
	}
	if row.Mode == "safe" {
		if len(row.Before.Effects) != 1 || row.Before.Effects[0] != 1 || row.Before.Queue != (engineState{Pending: 1}) ||
			len(row.Final.Effects) != 1 || row.Final.Effects[0] != 1 ||
			len(row.Final.Attempts) != 2 || row.Final.Attempts[0] != "original:1" || row.Final.Attempts[1] != "replacement:1" {
			row.Problems = append(row.Problems, "safe worker did not commit once, retain its pending claim at crash, and replay the exact ID")
		}
	} else if row.Before.Queue != (engineState{}) || len(row.Before.Effects) != 0 || len(row.Final.Effects) != 0 || len(row.Final.Attempts) != 0 {
		row.Problems = append(row.Problems, "ack-first did not demonstrate a retired job with no effect")
	}
}

func runExternal(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("external", flag.ContinueOnError)
	path := flags.String("worker", "", "path to a compiled external worker")
	pgBin := flags.String("pg-bin", "", "directory containing initdb and postgres")
	profile := flags.String("profile", "all", "safe, ack-first, or all")
	trials := flags.Int("trials", 1, "rounds per selected profile")
	enforce := flags.Bool("require-safe", false, "fail if an accepted job has no PostgreSQL effect")
	output := flags.String("json", "", "write machine-readable evidence")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *path == "" || *trials < 1 || *trials > 20 {
		return errors.New("provide -worker and 1–20 trials")
	}
	binary, err := filepath.Abs(*path)
	if err != nil {
		return err
	}
	info, err := os.Stat(binary)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
		return errors.New("worker must be an executable file")
	}
	modes := []string{"safe", "ack-first"}
	switch *profile {
	case "safe", "ack-first":
		modes = []string{*profile}
	case "all":
	default:
		return errors.New("unknown external profile")
	}
	pg, stopPostgres, err := startPostgres(ctx, *pgBin)
	if err != nil {
		return err
	}
	defer stopPostgres()
	fixture, err := startEngineFixture(ctx, streams, "", 200)
	if err != nil {
		return err
	}
	defer fixture.stop()
	report := struct {
		Version  int             `json:"schema_version"`
		Postgres string          `json:"postgres_version"`
		Trials   []externalTrial `json:"trials"`
		Aborted  string          `json:"aborted,omitempty"`
	}{Version: 1}
	if err := pg.db.QueryRow(ctx, "SHOW server_version").Scan(&report.Postgres); err != nil {
		return err
	}
	fmt.Println("| Mode | Round | Accepted | Effects before kill | PostgreSQL attempts after | Effects after | Missing | Expected |")
	fmt.Println("|---|---:|---:|---:|---:|---:|---:|---|")
	var runErr error
rounds:
	for i := range *trials {
		for j := range modes {
			mode := modes[(i+j)%len(modes)]
			row, err := externalExperiment(ctx, fixture, pg, binary, mode, i+1)
			if err != nil {
				report.Aborted = fmt.Sprintf("%s round %d: %v", mode, i+1, err)
				runErr = errors.Join(runErr, errors.New(report.Aborted))
				break rounds
			}
			report.Trials = append(report.Trials, row)
			fmt.Printf("| %s | %d | %d | %d | %d | %d | %d | %t |\n", row.Mode, row.Round, row.Accepted, len(row.Before.Effects), len(row.Final.Attempts), len(row.Final.Effects), row.Missing, len(row.Problems) == 0)
			for _, problem := range row.Problems {
				runErr = errors.Join(runErr, errors.New(problem))
			}
			if *enforce && row.Missing > 0 {
				runErr = errors.Join(runErr, fmt.Errorf("%s round %d: accepted job has no PostgreSQL effect", mode, i+1))
			}
		}
	}
	if *output != "" {
		data, err := json.MarshalIndent(report, "", "  ")
		if err == nil {
			err = writeOutput(*output, append(data, '\n'))
		}
		runErr = errors.Join(runErr, err)
	}
	return runErr
}
