package main

import (
    _ "embed"
    "encoding/json"
    "net/http"
    "taskqueue/queue"
)

//go:embed dashboard.html
var dashboardHTML string
var dashboardQueue *queue.RedisQueue

//go:embed inter.woff2
var interFont []byte

//go:embed OFL.txt
var interLicense []byte

func registerDashboard(q *queue.RedisQueue) {
    http.HandleFunc("/inter.woff2", func(w http.ResponseWriter, r *http.Request) {
        w.Header().Set("Content-Type", "font/woff2")
        w.Header().Set("Cache-Control", "public, max-age=86400")
        w.Header().Set("Link", "</inter-license.txt>; rel=license")
        w.Write(interFont)
    })
    http.HandleFunc("/inter-license.txt", func(w http.ResponseWriter, r *http.Request) {
        w.Header().Set("Content-Type", "text/plain; charset=utf-8")
        w.Write(interLicense)
    })
    dashboardQueue = q
    http.HandleFunc("/dashboard", serveDashboard)
    http.HandleFunc("/api/handoffs", serveHandoffs)
    http.HandleFunc("/api/health", serveHealth)
}

func serveDashboard(w http.ResponseWriter, r *http.Request) {
    if r.Method != http.MethodGet { http.Error(w, "Method not allowed", http.StatusMethodNotAllowed); return }
    w.Header().Set("Content-Type", "text/html; charset=utf-8")
    _, _ = w.Write([]byte(dashboardHTML))
}

func serveHandoffs(w http.ResponseWriter, r *http.Request) {
    if r.Method != http.MethodGet { http.Error(w, "Method not allowed", http.StatusMethodNotAllowed); return }
    samples, err := dashboardQueue.Client.LRange(r.Context(), dashboardQueue.QueueKey+":handoffs", 0, 999).Result()
    if err != nil { http.Error(w, "Unable to load handoffs", http.StatusServiceUnavailable); return }
    events := make([]json.RawMessage, 0, len(samples))
    for _, sample := range samples { if json.Valid([]byte(sample)) { events = append(events, json.RawMessage(sample)) } }
    w.Header().Set("Content-Type", "application/json")
    w.Header().Set("Cache-Control", "no-store")
    _ = json.NewEncoder(w).Encode(events)
}
