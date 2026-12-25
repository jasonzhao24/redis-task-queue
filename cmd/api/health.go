package main

import (
	"encoding/json"
	"net/http"
)

// Read one atomic, bounded snapshot on the queue's clock.
const healthLua = `
local k = KEYS[1]
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local total = redis.call('ZCARD', k)
local eligible = redis.call('ZCOUNT', k, '-inf', now)
local tracked = redis.pcall('ZCARD', k .. ':created')
if type(tracked) ~= 'number' then tracked = -1 end
local oldest = -1
local v = redis.pcall('ZRANGE', k .. ':created', 0, 0, 'WITHSCORES')
if type(v) == 'table' and v[2] and tonumber(v[2]) then oldest = math.max(0, now - tonumber(v[2])) end
local events = redis.pcall('LRANGE', k .. ':completions', 0, 999)
local events_ok = 1
if type(events) ~= 'table' or events.err then events = {}; events_ok = 0 end
return {now, total, eligible, tracked, oldest, events_ok, events}
`

func serveHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	values, err := dashboardQueue.Client.Eval(r.Context(), healthLua, []string{dashboardQueue.QueueKey}).Slice()
	if err != nil || len(values) != 7 {
		http.Error(w, "Unable to load queue health", http.StatusServiceUnavailable)
		return
	}
	nums := make([]int64, 6)
	for i := range nums {
		v, ok := values[i].(int64)
		if !ok {
			http.Error(w, "Invalid queue snapshot", http.StatusServiceUnavailable)
			return
		}
		nums[i] = v
	}
	events, ok := values[6].([]interface{})
	if !ok {
		http.Error(w, "Invalid queue snapshot", http.StatusServiceUnavailable)
		return
	}
	samples := make([]json.RawMessage, 0, len(events))
	for _, item := range events {
		s, ok := item.(string)
		if ok && json.Valid([]byte(s)) {
			samples = append(samples, json.RawMessage(s))
		}
	}
	result := map[string]interface{}{"as_of_ms": nums[0], "outstanding": nums[1], "eligible": nums[2], "unexpired_leases": nums[1] - nums[2], "tracked": nums[3], "oldest_tracked_ms": nums[4], "completion_store_ok": nums[5] == 1, "stored_completions": len(events), "invalid_completions": len(events) - len(samples), "completions": samples}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(result)
}
