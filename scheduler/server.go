package scheduler

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type Server struct{ service *Service }

func NewServer(service *Service) *Server { return &Server{service: service} }

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) == 2 && parts[0] == "v1" && parts[1] == "queues" && r.Method == http.MethodPost {
		var in struct {
			Name         string `json:"name"`
			LeaseSeconds int64  `json:"lease_seconds"`
			MaxAttempts  int    `json:"max_attempts"`
		}
		if !decode(w, r, &in) {
			return
		}
		value, err := s.service.RegisterQueue(in.Name, time.Duration(in.LeaseSeconds)*time.Second, in.MaxAttempts)
		respond(w, value, err)
		return
	}
	if len(parts) == 2 && parts[0] == "v1" && parts[1] == "jobs" && r.Method == http.MethodPost {
		var in struct {
			Queue       string    `json:"queue"`
			Key         string    `json:"key"`
			Payload     []byte    `json:"payload"`
			Priority    int       `json:"priority"`
			ScheduledAt time.Time `json:"scheduled_at"`
		}
		if !decode(w, r, &in) {
			return
		}
		value, err := s.service.Submit(SubmitRequest{Queue: in.Queue, IdempotencyKey: in.Key, Payload: in.Payload, Priority: in.Priority, ScheduledAt: in.ScheduledAt}, time.Now().UTC())
		respond(w, value, err)
		return
	}
	if len(parts) == 3 && parts[0] == "v1" && parts[1] == "claim" && r.Method == http.MethodPost {
		var in struct {
			Worker string `json:"worker"`
		}
		if !decode(w, r, &in) {
			return
		}
		value, err := s.service.Claim(parts[2], in.Worker, time.Now().UTC())
		respond(w, value, err)
		return
	}
	if len(parts) == 4 && parts[0] == "v1" && parts[1] == "jobs" && r.Method == http.MethodPost {
		var in struct {
			Token            string `json:"token"`
			DelaySeconds     int64  `json:"delay_seconds"`
			ExtensionSeconds int64  `json:"extension_seconds"`
		}
		if !decode(w, r, &in) {
			return
		}
		now := time.Now().UTC()
		var value Job
		var err error
		switch parts[3] {
		case "heartbeat":
			value, err = s.service.Heartbeat(parts[2], in.Token, now, time.Duration(in.ExtensionSeconds)*time.Second)
		case "complete":
			value, err = s.service.Complete(parts[2], in.Token, now)
		case "fail":
			value, err = s.service.Fail(parts[2], in.Token, now, time.Duration(in.DelaySeconds)*time.Second)
		case "cancel":
			value, err = s.service.Cancel(parts[2], now)
		default:
			http.NotFound(w, r)
			return
		}
		respond(w, value, err)
		return
	}
	if len(parts) == 3 && parts[0] == "v1" && parts[1] == "jobs" && r.Method == http.MethodGet {
		value, err := s.service.Job(parts[2])
		respond(w, value, err)
		return
	}
	if len(parts) == 2 && parts[0] == "v1" && parts[1] == "jobs" && r.Method == http.MethodGet {
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		respond(w, s.service.List(r.URL.Query().Get("queue"), r.URL.Query().Get("state"), r.URL.Query().Get("after_id"), limit), nil)
		return
	}
	if len(parts) == 2 && parts[0] == "v1" && parts[1] == "audit" && r.Method == http.MethodGet {
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		respond(w, s.service.Audit(r.URL.Query().Get("queue"), r.URL.Query().Get("action"), limit), nil)
		return
	}
	http.NotFound(w, r)
}

func decode(w http.ResponseWriter, r *http.Request, value any) bool {
	if err := json.NewDecoder(r.Body).Decode(value); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return false
	}
	return true
}

func respond(w http.ResponseWriter, value any, err error) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	_ = json.NewEncoder(w).Encode(value)
}
