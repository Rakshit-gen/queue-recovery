package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const streamsGroup = "workers"

type redisEngine struct {
	client *redis.Client
	key    string
	owner  string
	lease  time.Duration
	fenced bool
	cursor string
}

func openRedisEngine(ctx context.Context, spec engineSpec, owner string, create bool) (*redisEngine, error) {
	e := &redisEngine{client: storageClient(spec.Endpoint), key: "queue-recovery:" + spec.Namespace,
		owner: owner, lease: ms(spec.LeaseMS), fenced: spec.Driver == fencedStreams, cursor: "0-0"}
	if create {
		if err := e.client.XGroupCreateMkStream(ctx, e.key, streamsGroup, "0").Err(); err != nil {
			e.close()
			return nil, err
		}
	}
	return e, nil
}

func (e *redisEngine) publish(ctx context.Context, id uint64) error {
	return e.client.XAdd(ctx, &redis.XAddArgs{Stream: e.key, Values: map[string]any{"id": id}}).Err()
}

// XPENDING and XACK run together, so a takeover cannot interleave with settlement.
var streamFence = redis.NewScript(`
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 or pending[1][2] ~= ARGV[3] or pending[1][3] >= tonumber(ARGV[4])
   or pending[1][4] ~= tonumber(ARGV[5]) then
  return 0
end
return redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
`)

func (e *redisEngine) delivery(messageID, payload string, generation int64) (delivery, error) {
	id, err := strconv.ParseUint(payload, 10, 64)
	if err != nil {
		return delivery{}, fmt.Errorf("decode Redis Streams delivery: %w", err)
	}
	return delivery{ID: id, acknowledge: func(ctx context.Context) (bool, error) {
		if e.fenced {
			n, err := streamFence.Run(ctx, e.client, []string{e.key}, streamsGroup, messageID, e.owner, e.lease.Milliseconds(), generation).Int()
			return n == 1, err
		}
		n, err := e.client.XAck(ctx, e.key, streamsGroup, messageID).Result()
		return n == 1, err
	}}, nil
}

// Fetch and generation capture share a Redis command boundary. If generation
// were read separately, a stalled worker could accidentally capture its successor's.
var fencedStreamClaim = redis.NewScript(`
local claimed = redis.call('XAUTOCLAIM', KEYS[1], ARGV[1], ARGV[2], ARGV[3], ARGV[4], 'COUNT', 1)
local entry = claimed[2][1]
if not entry then
  local fresh = redis.call('XREADGROUP', 'GROUP', ARGV[1], ARGV[2], 'COUNT', 1, 'STREAMS', KEYS[1], '>')
  if fresh then entry = fresh[1][2][1] end
end
if not entry then return {claimed[1]} end
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], entry[1], entry[1], 1)
if #pending ~= 1 then return redis.error_reply('missing delivery generation') end
return {claimed[1], entry[1], entry[2][2], tostring(pending[1][4])}
`)

func (e *redisEngine) pullFenced(ctx context.Context) (delivery, error) {
	values, err := fencedStreamClaim.Run(ctx, e.client, []string{e.key}, streamsGroup, e.owner, e.lease.Milliseconds(), e.cursor).StringSlice()
	if err != nil {
		return delivery{}, err
	}
	switch len(values) {
	case 1:
		e.cursor = values[0]
		return delivery{}, emptyPull
	case 4:
		e.cursor = values[0]
		generation, err := strconv.ParseInt(values[3], 10, 64)
		if err != nil {
			return delivery{}, err
		}
		return e.delivery(values[1], values[2], generation)
	default:
		return delivery{}, errors.New("invalid fenced Redis Streams claim")
	}
}

func (e *redisEngine) pull(ctx context.Context) (delivery, error) {
	if e.fenced {
		return e.pullFenced(ctx)
	}
	messages, cursor, err := e.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{Stream: e.key,
		Group: streamsGroup, Consumer: e.owner, MinIdle: e.lease, Start: e.cursor, Count: 1}).Result()
	if err != nil {
		return delivery{}, err
	}
	e.cursor = cursor
	if len(messages) > 0 {
		return e.delivery(messages[0].ID, fmt.Sprint(messages[0].Values["id"]), 0)
	}
	results, err := e.client.XReadGroup(ctx, &redis.XReadGroupArgs{Group: streamsGroup, Consumer: e.owner,
		Streams: []string{e.key, ">"}, Count: 1, Block: -1}).Result()
	if errors.Is(err, redis.Nil) {
		return delivery{}, emptyPull
	}
	if err != nil {
		return delivery{}, err
	}
	if len(results) == 0 || len(results[0].Messages) == 0 {
		return delivery{}, emptyPull
	}
	message := results[0].Messages[0]
	return e.delivery(message.ID, fmt.Sprint(message.Values["id"]), 0)
}

func (e *redisEngine) state(ctx context.Context) (engineState, error) {
	groups, err := e.client.XInfoGroups(ctx, e.key).Result()
	if err != nil {
		return engineState{}, err
	}
	if len(groups) != 1 || groups[0].Lag < 0 {
		return engineState{}, errors.New("unexpected or unavailable Redis Streams consumer group state")
	}
	return engineState{Ready: uint64(groups[0].Lag), Pending: uint64(groups[0].Pending)}, nil
}

func (e *redisEngine) close() { _ = e.client.Close() }
