// recovery-example-worker is a standalone Redis Streams consumer. It does not
// import the benchmark runner or its queue adapter.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	"queue-recovery/internal/externalproto"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	var request externalproto.Request
	d := json.NewDecoder(io.LimitReader(os.Stdin, 1<<16))
	d.DisallowUnknownFields()
	if err := d.Decode(&request); err != nil {
		return err
	}
	if request.Version != externalproto.Version || request.LeaseMS < 10 || request.PollMS < 10 ||
		!filepath.IsAbs(request.RedisSocket) || !filepath.IsAbs(request.PostgresSocket) {
		return errors.New("invalid external worker request")
	}
	client := redis.NewClient(&redis.Options{Network: "unix", Addr: request.RedisSocket, MaxRetries: -1,
		ContextTimeoutEnabled: true, PoolSize: 1})
	defer client.Close()
	pg, err := pgx.ParseConfig("")
	if err != nil {
		return err
	}
	pg.Host, pg.Port, pg.User, pg.Database = request.PostgresSocket, uint16(request.PostgresPort), request.PostgresUser, request.Database
	pg.Password, pg.TLSConfig, pg.Fallbacks = "", nil, nil
	pg.RuntimeParams = map[string]string{}
	db, err := pgx.ConnectConfig(ctx, pg)
	if err != nil {
		return err
	}
	defer db.Close(context.Background())
	poll, stopPoll := context.WithTimeout(ctx, time.Duration(request.PollMS)*time.Millisecond)
	message, err := pull(poll, request, client)
	stopPoll()
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil && !request.PauseBetween {
		return checkpoint(ctx)
	}
	if err != nil {
		return err
	}
	id, err := strconv.ParseInt(fmt.Sprint(message.Values["id"]), 10, 64)
	if err != nil || id < 0 {
		return errors.New("invalid job ID")
	}
	ack := func() error {
		count, err := client.XAck(ctx, request.Stream, request.Group, message.ID).Result()
		if err == nil && count != 1 {
			return errors.New("Redis did not acknowledge the delivery")
		}
		return err
	}
	effect := func() error {
		return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "INSERT INTO delivery_attempts(run_id, job_id, consumer) VALUES ($1,$2,$3)",
				request.RunID, id, request.Consumer); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, "INSERT INTO effects(run_id, job_id) VALUES ($1,$2) ON CONFLICT DO NOTHING",
				request.RunID, id)
			return err
		})
	}
	first, second := effect, ack
	if request.AckFirst {
		first, second = ack, effect
	}
	if err := first(); err != nil {
		return err
	}
	if request.PauseBetween {
		return checkpoint(ctx)
	}
	if err := second(); err != nil {
		return err
	}
	return checkpoint(ctx)
}

func checkpoint(ctx context.Context) error {
	fmt.Println("ready")
	<-ctx.Done()
	return nil
}

func pull(ctx context.Context, cfg externalproto.Request, client *redis.Client) (redis.XMessage, error) {
	cursor := "0-0"
	for ctx.Err() == nil {
		items, next, err := client.XAutoClaim(ctx, &redis.XAutoClaimArgs{Stream: cfg.Stream, Group: cfg.Group,
			Consumer: cfg.Consumer, MinIdle: time.Duration(cfg.LeaseMS) * time.Millisecond, Start: cursor, Count: 1}).Result()
		if err != nil {
			return redis.XMessage{}, pollError(ctx, err)
		}
		cursor = next
		if len(items) > 0 {
			return items[0], nil
		}
		groups, err := client.XReadGroup(ctx, &redis.XReadGroupArgs{Group: cfg.Group, Consumer: cfg.Consumer,
			Streams: []string{cfg.Stream, ">"}, Count: 1, Block: -1}).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return redis.XMessage{}, pollError(ctx, err)
		}
		if len(groups) > 0 && len(groups[0].Messages) > 0 {
			return groups[0].Messages[0], nil
		}
		timer := time.NewTimer(3 * time.Millisecond)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
	return redis.XMessage{}, ctx.Err()
}

func pollError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return err
}
