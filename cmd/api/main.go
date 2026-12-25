package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"

	"taskqueue/queue"
)

type EnqueueRequest struct {
	Payload string `json:"payload"`
}

type AcknowledgeRequest struct {
	TaskID     string `json:"task_id"`
	LeaseToken string `json:"lease_token"`
}

func main() {
	ctx := context.Background()

	// Use the queue package prefix here:
	q, err := queue.NewRedisQueue(ctx, "redis:6379")
	if err != nil {
		log.Fatalf("Failed to initialize Redis client: %v", err)
	}
	registerDashboard(q)

	http.HandleFunc("/enqueue", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req EnqueueRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}

		task, err := q.Enqueue(ctx, []byte(req.Payload))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"task_id": task.ID})
	})

	http.HandleFunc("/dequeue", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		workerID := r.URL.Query().Get("worker_id")
		if workerID == "" {
			http.Error(w, "worker_id is required", http.StatusBadRequest)
			return
		}

		task, err := q.Dequeue(ctx, workerID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if task == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		log.Printf("dequeue task=%s worker=%s retry=%d waited_ms=%d", task.ID, workerID, task.RetryCount, task.WaitedMs)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(task)
	})

	http.HandleFunc("/acknowledge", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req AcknowledgeRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}

		err := q.Acknowledge(ctx, req.TaskID, req.LeaseToken)
		if errors.Is(err, queue.ErrLeaseLost) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	fmt.Println("Server is running on port 8080...")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
