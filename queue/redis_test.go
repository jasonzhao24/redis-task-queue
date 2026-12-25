package queue

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"
)

// Uses unique keys on an explicitly configured disposable Redis; no database flush.
func TestStaleWorkerCannotAck(t *testing.T) {
	ctx := context.Background()
	addr := os.Getenv("QUEUE_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set QUEUE_TEST_REDIS_ADDR to a disposable Redis")
	}
	q, err := NewRedisQueue(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	q.QueueKey = "skydive-test:" + randomID()
	q.PayloadKey = q.QueueKey + ":payload"
	defer q.Client.Close()
	defer q.Client.Del(ctx, q.QueueKey, q.PayloadKey, q.QueueKey+":created", q.QueueKey+":workers", q.QueueKey+":completions", q.QueueKey+":handoffs")
	task, err := q.Enqueue(ctx, []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Client.HDel(ctx, attemptsKey, task.ID)
	defer q.Client.HDel(ctx, ownersKey, task.ID)
	a, err := q.Dequeue(ctx, "a")
	if err != nil || a == nil {
		t.Fatal(a, err)
	}
	time.Sleep(2100 * time.Millisecond)
	b, err := q.Dequeue(ctx, "b")
	if err != nil || b == nil || b.RetryCount != 1 {
		t.Fatal(b, err)
	}
	if err := q.Acknowledge(ctx, a.ID, a.LeaseToken); err != ErrLeaseLost {
		t.Fatal("stale ack:", err)
	}
	if err := q.Acknowledge(ctx, b.ID, b.LeaseToken); err != nil {
		t.Fatal(err)
	}
	t.Log("handoff ms:", b.WaitedMs)
	handoff, err := q.Client.LIndex(ctx, q.QueueKey+":handoffs", 0).Result()
	if err != nil {
		t.Fatal(err)
	}
	var sample map[string]interface{}
	if err := json.Unmarshal([]byte(handoff), &sample); err != nil || sample["task_id"] != b.ID || sample["wait_ms"] != float64(b.WaitedMs) || sample["attempt"] != float64(2) {
		t.Fatalf("handoff: %v, %v", sample, err)
	}
	raw, err := q.Client.LIndex(ctx, q.QueueKey+":completions", 0).Result()
	if err != nil {
		t.Fatal(err)
	}
	var event struct {
		TimeMS         int64  `json:"time_ms"`
		EnqueueToACKMS *int64 `json:"enqueue_to_ack_ms"`
		WorkerID       string `json:"worker_id"`
		Attempt        int    `json:"attempt"`
	}
	if err := json.Unmarshal([]byte(raw), &event); err != nil {
		t.Fatal(err)
	}
	if event.TimeMS <= 0 || event.EnqueueToACKMS == nil || *event.EnqueueToACKMS < 2000 || event.WorkerID != "b" || event.Attempt != 2 {
		t.Fatalf("completion: %+v", event)
	}
	if n, err := q.Client.LLen(ctx, q.QueueKey+":completions").Result(); err != nil || n != 1 {
		t.Fatalf("completion count: %d, %v", n, err)
	}
	if n, err := q.Client.ZCard(ctx, q.QueueKey+":created").Result(); err != nil || n != 0 {
		t.Fatalf("created cleanup: %d, %v", n, err)
	}
	if n, err := q.Client.HLen(ctx, q.QueueKey+":workers").Result(); err != nil || n != 0 {
		t.Fatalf("worker cleanup: %d, %v", n, err)
	}
	// Optional telemetry failures must not prevent queue operations.
	for _, key := range []string{q.QueueKey + ":created", q.QueueKey + ":workers", q.QueueKey + ":completions"} {
		if err := q.Client.Set(ctx, key, "wrong-type", 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
	task2, err := q.Enqueue(ctx, []byte("y"))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Client.HDel(ctx, attemptsKey, task2.ID)
	defer q.Client.HDel(ctx, ownersKey, task2.ID)
	c, err := q.Dequeue(ctx, "c")
	if err != nil || c == nil || c.ID != task2.ID {
		t.Fatalf("lease with broken telemetry: %v, %v", c, err)
	}
	if err := q.Acknowledge(ctx, c.ID, c.LeaseToken); err != nil {
		t.Fatalf("ack with broken telemetry: %v", err)
	}
	if n, err := q.Client.ZCard(ctx, q.QueueKey).Result(); err != nil || n != 0 {
		t.Fatalf("queue after ack: %d, %v", n, err)
	}
}

func TestTelemetryBounds(t *testing.T) {
	ctx := context.Background()
	addr := os.Getenv("QUEUE_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set QUEUE_TEST_REDIS_ADDR to a disposable Redis")
	}
	q, err := NewRedisQueue(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	q.QueueKey = "skydive-test:" + randomID()
	q.PayloadKey = q.QueueKey + ":payload"
	defer q.Client.Close()
	created, workers, completions := q.QueueKey+":created", q.QueueKey+":workers", q.QueueKey+":completions"
	defer q.Client.Del(ctx, q.QueueKey, q.PayloadKey, created, workers, completions, q.QueueKey+":handoffs")
	seed := "for i=1,10000 do redis.call('ZADD',KEYS[1],i,'fake:'..i); redis.call('HSET',KEYS[2],'fake:'..i,'old') end; for i=1,1000 do redis.call('LPUSH',KEYS[3],'old:'..i) end; return 1"
	if err := q.Client.Eval(ctx, seed, []string{created, workers, completions}).Err(); err != nil {
		t.Fatal(err)
	}
	task1, err := q.Enqueue(ctx, []byte("one"))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Client.HDel(ctx, attemptsKey, task1.ID)
	defer q.Client.HDel(ctx, ownersKey, task1.ID)
	if n, err := q.Client.ZCard(ctx, created).Result(); err != nil || n != 10000 {
		t.Fatalf("created cap: %d, %v", n, err)
	}
	if n, err := q.Client.Eval(ctx, "return redis.call('ZSCORE', KEYS[1], ARGV[1]) == false and 1 or 0", []string{created}, task1.ID).Int(); err != nil || n != 1 {
		t.Fatalf("unexpected created record: %d, %v", n, err)
	}
	lease1, err := q.Dequeue(ctx, "worker-one")
	if err != nil || lease1 == nil || lease1.ID != task1.ID {
		t.Fatalf("lease: %v, %v", lease1, err)
	}
	if n, err := q.Client.HLen(ctx, workers).Result(); err != nil || n != 10000 {
		t.Fatalf("worker cap: %d, %v", n, err)
	}
	if exists, err := q.Client.HExists(ctx, workers, task1.ID).Result(); err != nil || exists {
		t.Fatalf("unexpected worker record: %v, %v", exists, err)
	}
	if err := q.Acknowledge(ctx, lease1.ID, lease1.LeaseToken); err != nil {
		t.Fatal(err)
	}
	if n, err := q.Client.LLen(ctx, completions).Result(); err != nil || n != 1000 {
		t.Fatalf("completion cap: %d, %v", n, err)
	}
	if oldest, err := q.Client.LIndex(ctx, completions, -1).Result(); err != nil || oldest != "old:2" {
		t.Fatalf("completion trim: %q, %v", oldest, err)
	}
	if err := q.Client.ZRem(ctx, created, "fake:1").Err(); err != nil {
		t.Fatal(err)
	}
	if err := q.Client.HDel(ctx, workers, "fake:1").Err(); err != nil {
		t.Fatal(err)
	}
	task2, err := q.Enqueue(ctx, []byte("two"))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Client.HDel(ctx, attemptsKey, task2.ID)
	defer q.Client.HDel(ctx, ownersKey, task2.ID)
	if _, err := q.Client.ZScore(ctx, created, task2.ID).Result(); err != nil {
		t.Fatalf("tracking did not resume: %v", err)
	}
	lease2, err := q.Dequeue(ctx, "worker-two")
	if err != nil || lease2 == nil || lease2.ID != task2.ID {
		t.Fatalf("lease: %v, %v", lease2, err)
	}
	if worker, err := q.Client.HGet(ctx, workers, task2.ID).Result(); err != nil || worker != "worker-two" {
		t.Fatalf("worker: %q, %v", worker, err)
	}
	if err := q.Client.Set(ctx, q.QueueKey+":handoffs", "wrong-type", 0).Err(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Duration(leaseMs+100) * time.Millisecond)
	lease3, err := q.Dequeue(ctx, "worker-three")
	if err != nil || lease3 == nil || lease3.ID != task2.ID {
		t.Fatalf("reclaim: %v, %v", lease3, err)
	}
	if worker, err := q.Client.HGet(ctx, workers, task2.ID).Result(); err != nil || worker != "worker-three" {
		t.Fatalf("worker update at cap: %q, %v", worker, err)
	}
	if err := q.Acknowledge(ctx, lease3.ID, lease3.LeaseToken); err != nil {
		t.Fatal(err)
	}
	if n, err := q.Client.ZCard(ctx, created).Result(); err != nil || n != 9999 {
		t.Fatalf("created cleanup: %d, %v", n, err)
	}
	if n, err := q.Client.HLen(ctx, workers).Result(); err != nil || n != 9999 {
		t.Fatalf("worker cleanup: %d, %v", n, err)
	}
	if n, err := q.Client.LLen(ctx, completions).Result(); err != nil || n != 1000 {
		t.Fatalf("completion cap: %d, %v", n, err)
	}

}
