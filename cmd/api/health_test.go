package main

import "context"
import "crypto/rand"
import "encoding/hex"
import "encoding/json"
import "net/http"
import "net/http/httptest"
import "os"
import "testing"
import "taskqueue/queue"

func TestHealthSnapshot(t *testing.T) {
	post := httptest.NewRecorder()
	serveHealth(post, httptest.NewRequest(http.MethodPost, "/api/health", nil))
	if post.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status = %d", post.Code)
	}
	addr := os.Getenv("QUEUE_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set QUEUE_TEST_REDIS_ADDR to a disposable Redis")
	}
	ctx := context.Background()
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		t.Fatal(err)
	}
	q, err := queue.NewRedisQueue(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	q.QueueKey = "skydive-health-test:" + hex.EncodeToString(id[:])
	defer q.Client.Close()
	defer q.Client.Del(ctx, q.QueueKey, q.QueueKey+":created", q.QueueKey+":completions")
	old := dashboardQueue
	dashboardQueue = q
	defer func() { dashboardQueue = old }()
	now, err := q.Client.Time(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	stamp := now.UnixMilli()
	run := func(args ...interface{}) {
		if err := q.Client.Do(ctx, args...).Err(); err != nil {
			t.Fatal(err)
		}
	}
	run("ZADD", q.QueueKey, stamp-120000, "ready", stamp+120000, "leased")
	run("ZADD", q.QueueKey+":created", stamp-10000, "ready")
	run("LPUSH", q.QueueKey+":completions", `{"time_ms":123}`, "not-json")
	get := func() *httptest.ResponseRecorder {
		r := httptest.NewRecorder()
		serveHealth(r, httptest.NewRequest(http.MethodGet, "/api/health", nil))
		return r
	}
	res := get()
	if res.Code != http.StatusOK {
		t.Fatalf("GET status = %d: %s", res.Code, res.Body.String())
	}
	if res.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("missing no-store")
	}
	var got map[string]interface{}
	if err := json.Unmarshal(res.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got["outstanding"] != float64(2) || got["eligible"] != float64(1) || got["unexpired_leases"] != float64(1) {
		t.Fatalf("counts: %v", got)
	}
	if got["tracked"] != float64(1) || got["oldest_tracked_ms"].(float64) < 10000 {
		t.Fatalf("tracking: %v", got)
	}
	if got["completion_store_ok"] != true || got["stored_completions"] != float64(2) || got["invalid_completions"] != float64(1) {
		t.Fatalf("completions: %v", got)
	}
	if len(got["completions"].([]interface{})) != 1 {
		t.Fatalf("samples: %v", got)
	}
	run("DEL", q.QueueKey+":created", q.QueueKey+":completions")
	run("SET", q.QueueKey+":created", "wrong-type")
	run("SET", q.QueueKey+":completions", "wrong-type")
	res = get()
	if res.Code != http.StatusOK {
		t.Fatalf("optional errors status = %d", res.Code)
	}
	if err := json.Unmarshal(res.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got["tracked"] != float64(-1) || got["oldest_tracked_ms"] != float64(-1) || got["completion_store_ok"] != false {
		t.Fatalf("optional errors: %v", got)
	}
	run("DEL", q.QueueKey)
	run("SET", q.QueueKey, "wrong-type")
	res = get()
	if res.Code != http.StatusServiceUnavailable {
		t.Fatalf("core error status = %d", res.Code)
	}

}
