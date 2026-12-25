package queue

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

type TaskState int

const (
	Available TaskState = iota
	Leased
)

type Task struct {
	ID         string
	Payload    []byte
	State      TaskState
	WorkerID   string
	VisibleAt  time.Time
	RetryCount int
	CreatedAt  int64
	LeaseToken string // proves ownership when acknowledging
	WaitedMs   int64  // queue wait if RetryCount == 0, otherwise handoff latency
}

// ErrLeaseLost means the task is gone or another delivery now owns it.
var ErrLeaseLost = errors.New("lease lost or task already acknowledged")

const (
	attemptsKey = "tasks:attempts"
	ownersKey   = "tasks:owners"
	leaseMs     = 2000 // visibility timeout
)

func randomID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

type RedisQueue struct {
	Client     *redis.Client // Capitalized
	QueueKey   string        // Capitalized
	PayloadKey string        // Capitalized
}

func NewRedisQueue(ctx context.Context, addr string) (*RedisQueue, error) {
	client := redis.NewClient(&redis.Options{
		Addr:     addr,
		PoolSize: 1000,
	})
	if err := client.Ping(ctx).Err(); err != nil {
		return nil, err
	}
	return &RedisQueue{
		Client:     client,
		QueueKey:   "tasks:queue",
		PayloadKey: "tasks:payloads",
	}, nil
}

// Scripts use Redis TIME so every timestamp comes from one clock.
var enqueueScript = redis.NewScript(`
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
redis.call('ZADD', KEYS[1], now, ARGV[1])
local tracked = KEYS[1] .. ':created'; local n = redis.pcall('ZCARD', tracked); if type(n) == 'number' and n < 10000 then redis.pcall('ZADD', tracked, now, ARGV[1]) end
return 1
`)

func (r *RedisQueue) Enqueue(ctx context.Context, payload []byte) (*Task, error) {
	id := randomID()
	err := enqueueScript.Run(ctx, r.Client, []string{r.QueueKey, r.PayloadKey}, id, payload).Err()
	if err != nil {
		return nil, err
	}
	return &Task{ID: id, Payload: payload}, nil
}

var dequeueScript = redis.NewScript(`
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)

local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'WITHSCORES', 'LIMIT', 0, 1)
if #due == 0 then return nil end
local id = due[1]

redis.call('ZADD', KEYS[1], now + tonumber(ARGV[1]), id)
local attempt = redis.call('HINCRBY', KEYS[2], id, 1)
redis.call('HSET', KEYS[3], id, ARGV[2])
local workers = KEYS[1] .. ':workers'; local n = redis.pcall('HLEN', workers); local exists = redis.pcall('HEXISTS', workers, id)
if type(n) == 'number' and type(exists) == 'number' and (n < 10000 or exists == 1) then
local w = ARGV[3] or ''; if #w > 128 then w = string.sub(w, 1, 100) .. '#' .. string.sub(redis.sha1hex(w), 1, 8) end
redis.pcall('HSET', workers, id, w)
end
if attempt > 1 then
local ok, encoded = pcall(cjson.encode, {time_ms=now, wait_ms=now-tonumber(due[2]), task_id=id, attempt=attempt})
if ok then
local n = redis.pcall('LPUSH', KEYS[1] .. ':handoffs', encoded)
if type(n) == 'number' then redis.pcall('LTRIM', KEYS[1] .. ':handoffs', 0, 999) end
end
end

return {id, now - tonumber(due[2]), attempt, redis.call('HGET', KEYS[4], id) or ''}
`)

func (r *RedisQueue) Dequeue(ctx context.Context, workerID string) (*Task, error) {
	token := randomID()
	res, err := dequeueScript.Run(ctx, r.Client,
        []string{r.QueueKey, attemptsKey, ownersKey, r.PayloadKey}, leaseMs, token, workerID).Slice()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	return &Task{
		ID:         res[0].(string),
		WaitedMs:   res[1].(int64),
		RetryCount: int(res[2].(int64)) - 1,
		Payload:    []byte(res[3].(string)),
		WorkerID:   workerID,
		State:      Leased,
		LeaseToken: token,
	}, nil
}

var ackScript = redis.NewScript(`
if redis.call('HGET', KEYS[3], ARGV[1]) ~= ARGV[2] then return 0 end
local created = redis.pcall('ZSCORE', KEYS[1] .. ':created', ARGV[1])
local worker = redis.pcall('HGET', KEYS[1] .. ':workers', ARGV[1])
local attempt = redis.pcall('HGET', KEYS[2], ARGV[1])
local t = redis.pcall('TIME')
redis.call('ZREM', KEYS[1], ARGV[1])
for i = 2, 4 do redis.call('HDEL', KEYS[i], ARGV[1]) end
redis.pcall('ZREM', KEYS[1] .. ':created', ARGV[1])
redis.pcall('HDEL', KEYS[1] .. ':workers', ARGV[1])
if type(t) == 'table' and t[1] and t[2] then
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local event = {time_ms = now}
if type(created) == 'string' and tonumber(created) then event.enqueue_to_ack_ms = math.max(0, now - tonumber(created)) end
if type(worker) == 'string' and worker ~= '' then event.worker_id = worker end
if type(attempt) == 'string' and tonumber(attempt) then event.attempt = tonumber(attempt) end
local ok, encoded = pcall(cjson.encode, event)
if ok then local n = redis.pcall('LPUSH', KEYS[1] .. ':completions', encoded); if type(n) == 'number' then redis.pcall('LTRIM', KEYS[1] .. ':completions', 0, 999) end end
end
return 1
`)

func (r *RedisQueue) Acknowledge(ctx context.Context, taskID, token string) error {
	ok, err := ackScript.Run(ctx, r.Client,
		[]string{r.QueueKey, attemptsKey, ownersKey, r.PayloadKey}, taskID, token).Int()
	if err != nil {
		return err
	}
	if ok == 0 {
		return ErrLeaseLost
	}
	return nil
}