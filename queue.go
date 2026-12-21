package main

import (
	"context"
	"strconv"

	"github.com/redis/go-redis/v9"
)

type queue struct {
	client        *redis.Client
	prefix        string
	fresh         []string
	lanes         map[string]string
	trackAttempts bool
}

func newQueue(client *redis.Client, id string, p policy, tenants []tenantConfig) queue {
	q := queue{client: client, prefix: "{queue-recovery:" + id + "}:", lanes: make(map[string]string)}
	if p != fair {
		q.fresh = []string{q.key("fresh")}
	}
	for _, tenant := range tenants {
		lane := q.key("fresh")
		if p == fair {
			lane = q.key("fresh:" + tenant.Name)
			q.fresh = append(q.fresh, lane)
		}
		q.lanes[tenant.Name] = lane
	}
	return q
}

func (q queue) traceFlag() int {
	if q.trackAttempts {
		return 1
	}
	return 0
}

func (q queue) key(name string) string { return q.prefix + name }

func (q queue) keys(names ...string) []string {
	keys := make([]string, len(names))
	for i, name := range names {
		keys[i] = q.key(name)
	}
	return keys
}

const redisClock = `
local function now_ms()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end
`

var enqueueJob = redis.NewScript(redisClock + `
if redis.call('HSETNX', KEYS[1], ARGV[1], now_ms()) == 1 then
  redis.call('RPUSH', KEYS[2], ARGV[1])
end
return 1
`)

func (q queue) enqueue(ctx context.Context, id int, tenant string) error {
	return enqueueJob.Run(ctx, q.client, []string{q.key("accepted"), q.lanes[tenant]}, id).Err()
}

type claim struct {
	ID      string
	Attempt int
}

var claimJob = redis.NewScript(redisClock + `
local function fresh()
  local count = #KEYS - 7
  if count == 1 then
    return redis.call('LPOP', KEYS[7])
  end
  local cursor = tonumber(redis.call('GET', KEYS[6]) or '0')
  for offset = 0, count - 1 do
    local i = (cursor + offset) % count
    local job = redis.call('LPOP', KEYS[7+i])
    if job then
      redis.call('SET', KEYS[6], (i + 1) % count)
      return job
    end
  end
end
local id
if ARGV[2] == '1' then
  id = redis.call('LPOP', KEYS[1]) or fresh()
else
  id = fresh() or redis.call('LPOP', KEYS[1])
end
if not id then return nil end
local now = now_ms()
local attempt = redis.call('HINCRBY', KEYS[2], id, 1)
redis.call('HSETNX', KEYS[3], id, now)
redis.call('ZADD', KEYS[4], now + tonumber(ARGV[1]), id)
redis.call('HINCRBY', KEYS[5], 'claimed', 1)
if ARGV[3] == '1' then
  redis.call('RPUSH', KEYS[#KEYS], table.concat({id, 'claimed', now, attempt, 0}, ':'))
end
return {id, tostring(attempt)}
`)

func (q queue) claim(ctx context.Context, leaseMS int, retryTurn bool) (claim, error) {
	preferred := 0
	if retryTurn {
		preferred = 1
	}
	keys := append(q.keys("retry-ready", "attempts", "first", "leases", "counters", "cursor"), q.fresh...)
	keys = append(keys, q.key("attempt-trace"))
	values, err := claimJob.Run(ctx, q.client, keys, leaseMS, preferred, q.traceFlag()).StringSlice()
	if err != nil {
		return claim{}, err
	}
	attempt, err := strconv.Atoi(values[1])
	return claim{ID: values[0], Attempt: attempt}, err
}

var settleJob = redis.NewScript(redisClock + `
local now = now_ms()
local lease = redis.call('ZSCORE', KEYS[1], ARGV[1])
local generation = redis.call('HGET', KEYS[2], ARGV[1])
if not lease or tonumber(lease) <= now or generation ~= ARGV[2] then
  redis.call('HINCRBY', KEYS[6], 'stale_settlements', 1)
  return 0
end
redis.call('ZREM', KEYS[1], ARGV[1])
if ARGV[5] == '1' then
  redis.call('HINCRBY', KEYS[6], 'client_timeouts', 1)
end
local delay = tonumber(ARGV[3])
local event, due = 'acknowledged', 0
if delay < 0 then
  redis.call('HSET', KEYS[3], ARGV[1], now)
elseif tonumber(generation) >= tonumber(ARGV[4]) then
  redis.call('HSET', KEYS[4], ARGV[1], now)
  event = 'dead-lettered'
else
  due = now + delay
  redis.call('ZADD', KEYS[5], due, ARGV[1])
  event = 'retry-scheduled'
end
if ARGV[6] == '1' then
  redis.call('RPUSH', KEYS[7], table.concat({ARGV[1], event, now, generation, due}, ':'))
end
return 1
`)

func (q queue) settle(ctx context.Context, job claim, delayMS int64, maxAttempts int, timeout bool) (bool, error) {
	timeoutFlag := 0
	if timeout {
		timeoutFlag = 1
	}
	value, err := settleJob.Run(ctx, q.client, q.keys("leases", "attempts", "done", "dead", "delayed", "counters", "attempt-trace"),
		job.ID, job.Attempt, delayMS, maxAttempts, timeoutFlag, q.traceFlag()).Int()
	return value == 1, err
}

var advanceQueue = redis.NewScript(redisClock + `
local now = now_ms()
local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, 256)
for _, id in ipairs(expired) do
  redis.call('ZREM', KEYS[1], id)
  local attempt = tonumber(redis.call('HGET', KEYS[2], id))
  local event = 'lease-expired'
  if attempt >= tonumber(ARGV[1]) then
    redis.call('HSET', KEYS[3], id, now)
    event = 'expired-to-dead-letter'
  else
    redis.call('ZADD', KEYS[4], now, id)
  end
  if ARGV[3] == '1' then
    redis.call('RPUSH', KEYS[7], table.concat({id, event, now, attempt, 0}, ':'))
  end
end
if #expired > 0 then
  redis.call('HINCRBY', KEYS[6], 'expired_leases', #expired)
end
local due = redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', now, 'LIMIT', 0, ARGV[2])
for _, id in ipairs(due) do
  redis.call('ZREM', KEYS[4], id)
  redis.call('RPUSH', KEYS[5], id)
end
return #due
`)

func (q queue) advance(ctx context.Context, p policy, maxAttempts int) error {
	destination, batch := q.key("retry-ready"), 4
	if p == fixed || p == budgetedFIFO {
		destination = q.fresh[0]
	}
	if p == fixed {
		batch = 256
	}
	return advanceQueue.Run(ctx, q.client, []string{q.key("leases"), q.key("attempts"), q.key("dead"),
		q.key("delayed"), destination, q.key("counters"), q.key("attempt-trace")}, maxAttempts, batch, q.traceFlag()).Err()
}

// A receipt and its application effect are committed in the same Redis script.
var applyEffect = redis.NewScript(`
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 0 then return -1 end
if redis.call('SADD', KEYS[2], ARGV[1]) == 0 then return 0 end
redis.call('HINCRBY', KEYS[3], ARGV[1], 1)
return 1
`)

func (q queue) apply(ctx context.Context, id string) (int, error) {
	return applyEffect.Run(ctx, q.client, q.keys("accepted", "receipts", "effects"), id).Int()
}

func (q queue) clear(ctx context.Context) error {
	keys := append(q.keys("retry-ready", "delayed", "leases", "accepted", "attempts", "first",
		"done", "dead", "receipts", "effects", "counters", "cursor", "attempt-trace"), q.fresh...)
	return q.client.Unlink(ctx, keys...).Err()
}

type sample struct {
	AtMS      int64 `json:"at_ms"`
	Fresh     int64 `json:"fresh_ready"`
	Retry     int64 `json:"separate_retry_ready"`
	Delayed   int64 `json:"delayed"`
	Leased    int64 `json:"leased"`
	Accepted  int64 `json:"accepted"`
	Completed int64 `json:"completed"`
	Dead      int64 `json:"dead_lettered"`
	Attempts  int64 `json:"attempts"`
}

func (q queue) sample(ctx context.Context, at int64) (sample, error) {
	p := q.client.TxPipeline()
	var lists []*redis.IntCmd
	for _, name := range q.fresh {
		lists = append(lists, p.LLen(ctx, name))
	}
	retry := p.LLen(ctx, q.key("retry-ready"))
	delayed := p.ZCard(ctx, q.key("delayed"))
	leased := p.ZCard(ctx, q.key("leases"))
	accepted := p.HLen(ctx, q.key("accepted"))
	done := p.HLen(ctx, q.key("done"))
	dead := p.HLen(ctx, q.key("dead"))
	attempts := p.HGet(ctx, q.key("counters"), "claimed")
	if _, err := p.Exec(ctx); err != nil && err != redis.Nil {
		return sample{}, err
	}
	var fresh int64
	for _, list := range lists {
		fresh += list.Val()
	}
	count, _ := strconv.ParseInt(attempts.Val(), 10, 64)
	return sample{at, fresh, retry.Val(), delayed.Val(), leased.Val(), accepted.Val(), done.Val(), dead.Val(), count}, nil
}

type queueSnapshot struct {
	accepted, first, attempts, done, dead, effects, counters map[string]string
	pending                                                  map[string]int
}

func (q queue) snapshot(ctx context.Context) (queueSnapshot, error) {
	p := q.client.TxPipeline()
	accepted := p.HGetAll(ctx, q.key("accepted"))
	first := p.HGetAll(ctx, q.key("first"))
	attempts := p.HGetAll(ctx, q.key("attempts"))
	done := p.HGetAll(ctx, q.key("done"))
	dead := p.HGetAll(ctx, q.key("dead"))
	effects := p.HGetAll(ctx, q.key("effects"))
	counters := p.HGetAll(ctx, q.key("counters"))
	leases := p.ZRange(ctx, q.key("leases"), 0, -1)
	delayed := p.ZRange(ctx, q.key("delayed"), 0, -1)
	var ready []*redis.StringSliceCmd
	for _, key := range append(q.keys("retry-ready"), q.fresh...) {
		ready = append(ready, p.LRange(ctx, key, 0, -1))
	}
	if _, err := p.Exec(ctx); err != nil {
		return queueSnapshot{}, err
	}
	pending := make(map[string]int)
	for _, list := range append(ready, leases, delayed) {
		for _, id := range list.Val() {
			pending[id]++
		}
	}
	return queueSnapshot{accepted.Val(), first.Val(), attempts.Val(), done.Val(), dead.Val(),
		effects.Val(), counters.Val(), pending}, nil
}
