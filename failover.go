package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type clusterNode struct {
	name, client, route, logPath string
	process                      *storageProcess
}

type failoverTrial struct {
	Round               int      `json:"round"`
	OldLeader           string   `json:"killed_stream_leader"`
	NewLeader           string   `json:"new_stream_leader"`
	LeaderChangeMS      int64    `json:"kill_to_observed_leader_ms"`
	ConfirmedBefore     int      `json:"confirmed_before_kill"`
	ConfirmedDuring     int      `json:"confirmed_during_failover"`
	ConfirmedAfter      int      `json:"confirmed_after_leader_elected"`
	Confirmed           []int    `json:"confirmed_publish_ids"`
	Unknown             []int    `json:"publish_ids_without_confirmation"`
	UnknownFound        []int    `json:"unconfirmed_ids_with_effect"`
	ConfirmedMissing    []int    `json:"confirmed_ids_without_effect"`
	EffectIDs           []int    `json:"effect_ids"`
	DuplicateDeliveries int      `json:"suppressed_duplicate_deliveries"`
	HeldRedelivered     bool     `json:"abandoned_delivery_replayed"`
	Problems            []string `json:"unexpected_findings"`
}

func startJetCluster(ctx context.Context, binary, root string) ([]clusterNode, func(), error) {
	nodes := make([]clusterNode, 3)
	var ports []net.Listener
	defer func() {
		for _, l := range ports {
			_ = l.Close()
		}
	}()
	for i := range nodes {
		nodes[i].name = fmt.Sprintf("qr-%d", i+1)
		for _, address := range []*string{&nodes[i].client, &nodes[i].route} {
			l, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				return nil, nil, err
			}
			ports = append(ports, l)
			*address = l.Addr().String()
		}
	}
	stop := func() {
		for _, node := range nodes {
			if node.process != nil {
				_ = node.process.kill()
			}
		}
	}
	for i := range nodes {
		node := &nodes[i]
		dir := filepath.Join(root, node.name)
		if err := os.Mkdir(dir, 0700); err != nil {
			stop()
			return nil, nil, err
		}
		var peers []string
		for j, peer := range nodes {
			if j != i {
				peers = append(peers, strconv.Quote("nats-route://"+peer.route))
			}
		}
		config := fmt.Sprintf("server_name: %q\nlisten: %q\njetstream { store_dir: %q }\ncluster { name: QR, listen: %q, routes: [%s] }\n",
			node.name, node.client, filepath.Join(dir, "store"), node.route, strings.Join(peers, ", "))
		path := filepath.Join(dir, "nats.conf")
		if err := os.WriteFile(path, []byte(config), 0600); err != nil {
			stop()
			return nil, nil, err
		}
		node.logPath = filepath.Join(dir, "nats.log")
		log, err := os.Create(node.logPath)
		if err != nil {
			stop()
			return nil, nil, err
		}
		_ = ports[2*i].Close()
		_ = ports[2*i+1].Close()
		cmd := exec.Command(binary, "-c", path)
		cmd.Stdout, cmd.Stderr = log, log
		node.process, err = startManagedProcess(cmd)
		log.Close()
		if err != nil {
			stop()
			return nil, nil, err
		}
	}
	for _, node := range nodes {
		ready, cancel := context.WithTimeout(ctx, 8*time.Second)
		available := false
		for ready.Err() == nil {
			select {
			case <-node.process.done:
				data, _ := os.ReadFile(node.logPath)
				cancel()
				stop()
				return nil, nil, fmt.Errorf("%s exited: %v\n%s", node.name, node.process.err, data)
			default:
			}
			conn, err := nats.Connect("nats://"+node.client, nats.Timeout(75*time.Millisecond), nats.NoReconnect())
			if err == nil {
				conn.Close()
				available = true
				break
			}
			waitUntil(ready, time.Now().Add(25*time.Millisecond))
		}
		cancel()
		if !available {
			stop()
			return nil, nil, fmt.Errorf("%s did not start", node.name)
		}
	}
	return nodes, stop, nil
}

func failoverExperiment(parent context.Context, binary string, round, jobs int) (failoverTrial, error) {
	ctx, cancel := context.WithTimeout(parent, 75*time.Second)
	defer cancel()
	row := failoverTrial{Round: round, Confirmed: []int{}, Unknown: []int{}, UnknownFound: []int{},
		ConfirmedMissing: []int{}, EffectIDs: []int{}, Problems: []string{}}
	root, err := os.MkdirTemp("/tmp", "qr-cluster-")
	if err != nil {
		return row, err
	}
	defer os.RemoveAll(root)
	nodes, stop, err := startJetCluster(ctx, binary, root)
	if err != nil {
		return row, err
	}
	defer stop()
	urls := make([]string, 0, len(nodes))
	for _, node := range nodes {
		urls = append(urls, "nats://"+node.client)
	}
	conn, err := nats.Connect(strings.Join(urls, ","), nats.Timeout(time.Second), nats.ReconnectWait(20*time.Millisecond),
		nats.MaxReconnects(100), nats.ReconnectBufSize(-1))
	if err != nil {
		return row, err
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		return row, err
	}
	const subject = "queue-recovery.failover"
	createCtx, stopCreate := context.WithTimeout(ctx, 20*time.Second)
	defer stopCreate()
	var stream jetstream.Stream
	for createCtx.Err() == nil {
		attempt, finish := context.WithTimeout(createCtx, 500*time.Millisecond)
		stream, err = js.CreateStream(attempt, jetstream.StreamConfig{Name: "RECOVERY", Subjects: []string{subject}, Storage: jetstream.FileStorage,
			Retention: jetstream.WorkQueuePolicy, Replicas: 3})
		finish()
		if err == nil {
			break
		}
		waitUntil(createCtx, time.Now().Add(75*time.Millisecond))
	}
	if stream == nil {
		return row, fmt.Errorf("create replicated stream: %w", err)
	}
	row.OldLeader, err = waitStreamLeader(createCtx, stream, "", true)
	if err != nil {
		return row, err
	}
	var consumer jetstream.Consumer
	for createCtx.Err() == nil {
		attempt, finish := context.WithTimeout(createCtx, 750*time.Millisecond)
		consumer, err = stream.CreateConsumer(attempt, jetstream.ConsumerConfig{Durable: "workers", Replicas: 3,
			AckPolicy: jetstream.AckExplicitPolicy, AckWait: 500 * time.Millisecond, MaxAckPending: 4096})
		finish()
		if err == nil {
			break
		}
		waitUntil(createCtx, time.Now().Add(75*time.Millisecond))
	}
	if consumer == nil {
		return row, fmt.Errorf("create replicated consumer: %w", err)
	}
	if _, err := settledConsumerInfo(createCtx, consumer, ""); err != nil {
		return row, fmt.Errorf("wait for initial consumer leader: %w", err)
	}
	publish := func(ctx context.Context, id int) error {
		_, err := js.Publish(ctx, subject, []byte(strconv.Itoa(id)), jetstream.WithRetryAttempts(0))
		return err
	}
	const initial = 8
	const afterRecovery = 8
	cutoff := jobs - afterRecovery
	for id := range initial {
		if err := publish(ctx, id); err != nil {
			return row, fmt.Errorf("initial publication %d: %w", id, err)
		}
		row.Confirmed = append(row.Confirmed, id)
	}
	row.ConfirmedBefore = len(row.Confirmed)
	held, err := afterLeaderPull(createCtx, consumer)
	if err != nil {
		return row, fmt.Errorf("initial held delivery: %w", err)
	}
	heldID, err := strconv.Atoi(string(held.Data()))
	if err != nil || heldID < 0 || heldID >= initial {
		return row, errors.New("failed to hold an initial confirmed delivery")
	}

	index := slices.IndexFunc(nodes, func(node clusterNode) bool { return node.name == row.OldLeader })
	if index < 0 {
		return row, fmt.Errorf("unexpected stream leader %s", row.OldLeader)
	}
	// The first burst and the actual leader kill run concurrently. Never retry an
	// unconfirmed publication, so observed effects resolve its outcome by ID.
	var bursts []int
	type publishResult struct {
		id  int
		err error
	}
	published := make(chan publishResult, cutoff-initial)
	fire := make(chan struct{})
	for id := initial; id < min(cutoff, initial+12); id++ {
		bursts = append(bursts, id)
		go func() {
			<-fire
			request, finish := context.WithTimeout(ctx, 120*time.Millisecond)
			defer finish()
			published <- publishResult{id, publish(request, id)}
		}()
	}
	killedAt := time.Now()
	close(fire)
	if err := nodes[index].process.kill(); err != nil {
		return row, err
	}
	leaderWatch := watchLeader(ctx, stream, row.OldLeader, killedAt)
	for id := initial + len(bursts); id < cutoff; id++ {
		request, finish := context.WithTimeout(ctx, 120*time.Millisecond)
		err := publish(request, id)
		finish()
		published <- publishResult{id, err}
		waitUntil(ctx, time.Now().Add(4*time.Millisecond))
	}
	for range cutoff - initial {
		result := <-published
		if result.err == nil {
			row.Confirmed = append(row.Confirmed, result.id)
		} else {
			row.Unknown = append(row.Unknown, result.id)
		}
	}
	row.ConfirmedDuring = len(row.Confirmed) - row.ConfirmedBefore
	outcome := <-leaderWatch
	row.NewLeader, row.LeaderChangeMS = outcome.name, outcome.elapsed
	if outcome.err != nil {
		return row, outcome.err
	}
	for id := cutoff; id < jobs; id++ {
		request, finish := context.WithTimeout(ctx, 2*time.Second)
		err := publish(request, id)
		finish()
		if err != nil {
			row.Unknown = append(row.Unknown, id)
		} else {
			row.Confirmed = append(row.Confirmed, id)
			row.ConfirmedAfter++
		}
	}
	slices.Sort(row.Confirmed)
	slices.Sort(row.Unknown)
	if _, err := settledConsumerInfo(ctx, consumer, row.OldLeader); err != nil {
		return row, fmt.Errorf("wait for consumer after stream election: %w", err)
	}
	journal, err := openEffectJournal(filepath.Join(root, "effects.log"))
	if err != nil {
		return row, err
	}
	defer journal.close()
	for ctx.Err() == nil {
		message, err := afterLeaderPull(ctx, consumer)
		if errors.Is(err, nats.ErrTimeout) || errors.Is(err, jetstream.ErrNoMessages) {
			info, inspectErr := settledConsumerInfo(ctx, consumer, row.OldLeader)
			if inspectErr != nil {
				return row, fmt.Errorf("inspect recovered consumer: %w", inspectErr)
			}
			if info.NumPending == 0 && info.NumAckPending == 0 {
				break
			}
			continue
		}
		if err != nil {
			return row, fmt.Errorf("pull after election: %w", err)
		}
		id, err := strconv.Atoi(string(message.Data()))
		if err != nil || id < 0 || id >= jobs {
			return row, errors.New("received unknown ID")
		}
		metadata, err := message.Metadata()
		if err != nil {
			return row, err
		}
		if id == heldID && metadata.NumDelivered >= 2 {
			row.HeldRedelivered = true
		}
		applied, err := journal.apply(strconv.Itoa(id), true)
		if err != nil {
			return row, err
		}
		if applied {
			row.EffectIDs = append(row.EffectIDs, id)
		} else {
			row.DuplicateDeliveries++
		}
		if err := confirmRecoveredAck(ctx, message); err != nil {
			return row, fmt.Errorf("ack recovered job %d: %w", id, err)
		}
	}
	if ctx.Err() != nil {
		return row, ctx.Err()
	}
	slices.Sort(row.EffectIDs)
	for _, id := range row.Confirmed {
		if journal.seen[strconv.Itoa(id)] != 1 {
			row.ConfirmedMissing = append(row.ConfirmedMissing, id)
		}
	}
	for _, id := range row.Unknown {
		if journal.seen[strconv.Itoa(id)] == 1 {
			row.UnknownFound = append(row.UnknownFound, id)
		}
	}
	if row.ConfirmedAfter != afterRecovery {
		row.Problems = append(row.Problems, "post-election publications did not all receive confirmations")
	}
	if len(row.ConfirmedMissing) > 0 || !row.HeldRedelivered {
		row.Problems = append(row.Problems, "confirmed IDs did not all reach effects, or the abandoned delivery was not redelivered")
	}
	return row, nil
}

func retryableClusterResponse(err error) bool {
	return errors.Is(err, nats.ErrNoResponders) || errors.Is(err, nats.ErrDisconnected) ||
		errors.Is(err, jetstream.ErrJetStreamNotEnabled) || errors.Is(err, jetstream.ErrConsumerNotFound)
}

func afterLeaderPull(ctx context.Context, consumer jetstream.Consumer) (jetstream.Msg, error) {
	for ctx.Err() == nil {
		message, err := consumer.Next(jetstream.FetchMaxWait(300 * time.Millisecond))
		if !retryableClusterResponse(err) {
			return message, err
		}
		waitUntil(ctx, time.Now().Add(25*time.Millisecond))
	}
	return nil, ctx.Err()
}

func settledConsumerInfo(ctx context.Context, consumer jetstream.Consumer, killed string) (*jetstream.ConsumerInfo, error) {
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
		info, err := consumer.Info(attempt)
		cancel()
		if err == nil && info.Cluster != nil && info.Cluster.Leader != "" && info.Cluster.Leader != killed {
			return info, nil
		}
		waitUntil(ctx, time.Now().Add(25*time.Millisecond))
	}
	return nil, ctx.Err()
}

func confirmRecoveredAck(ctx context.Context, message jetstream.Msg) error {
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		err := message.DoubleAck(attempt)
		cancel()
		if !retryableClusterResponse(err) && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, nats.ErrTimeout) {
			return err
		}
		waitUntil(ctx, time.Now().Add(25*time.Millisecond))
	}
	return ctx.Err()
}

type leaderResult struct {
	name    string
	elapsed int64
	err     error
}

func watchLeader(ctx context.Context, stream jetstream.Stream, previous string, started time.Time) <-chan leaderResult {
	result := make(chan leaderResult, 1)
	go func() {
		watch, cancel := context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
		name, err := waitStreamLeader(watch, stream, previous, false)
		result <- leaderResult{name, time.Since(started).Milliseconds(), err}
	}()
	return result
}

func waitStreamLeader(ctx context.Context, stream jetstream.Stream, previous string, requireFollowers bool) (string, error) {
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		info, err := stream.Info(attempt)
		cancel()
		if err == nil && info.Cluster != nil && info.Cluster.Leader != "" && info.Cluster.Leader != previous {
			cluster := info.Cluster
			if !requireFollowers || (len(cluster.Replicas) == 2 && !slices.ContainsFunc(cluster.Replicas, func(peer *jetstream.PeerInfo) bool {
				return peer == nil || !peer.Current || peer.Offline
			})) {
				return cluster.Leader, nil
			}
		}
		waitUntil(ctx, time.Now().Add(25*time.Millisecond))
	}
	return "", fmt.Errorf("stream leader did not become available: %w", ctx.Err())
}

func runFailover(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("failover", flag.ContinueOnError)
	binary := flags.String("nats-server", "nats-server", "path to local nats-server")
	trials := flags.Int("trials", 1, "number of three-node trials")
	jobs := flags.Int("jobs", 60, "number of publication attempts per trial")
	path := flags.String("json", "", "write raw reconciliation report")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *trials < 1 || *trials > 20 || *jobs < 24 || *jobs > 200 {
		return errors.New("use 1–20 trials and 24–200 attempts")
	}
	report := struct {
		Version int             `json:"schema_version"`
		Trials  []failoverTrial `json:"trials"`
		Aborted string          `json:"aborted,omitempty"`
	}{Version: 1}
	fmt.Println("| Round | Confirmed | Unconfirmed | Unconfirmed with effect | Missing confirmed | Leader change ms | Held replayed |")
	fmt.Println("|---:|---:|---:|---:|---:|---:|---|")
	var runErr error
	for i := range *trials {
		row, err := failoverExperiment(ctx, *binary, i+1, *jobs)
		if err != nil {
			report.Aborted = err.Error()
			runErr = errors.Join(runErr, err)
			break
		}
		report.Trials = append(report.Trials, row)
		fmt.Printf("| %d | %d | %d | %d | %d | %d | %t |\n", row.Round, len(row.Confirmed), len(row.Unknown),
			len(row.UnknownFound), len(row.ConfirmedMissing), row.LeaderChangeMS, row.HeldRedelivered)
		for _, problem := range row.Problems {
			runErr = errors.Join(runErr, errors.New(problem))
		}
	}
	if *path != "" {
		data, err := json.MarshalIndent(report, "", "  ")
		if err == nil {
			err = writeOutput(*path, append(data, '\n'))
		}
		runErr = errors.Join(runErr, err)
	}
	return runErr
}
