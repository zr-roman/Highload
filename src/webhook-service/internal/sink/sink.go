// Package sink implements a test-only webhook receiver. Its state is in memory.
package sink

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	"webhook-service/internal/clock"
	"webhook-service/internal/signature"
)

const maxBody = 1 << 20

// Config selects one deterministic receiver behavior. The secret is never returned or logged.
type Config struct {
	Secret     string
	Mode       string
	Delay      time.Duration
	Status     int
	RetryAfter string
	FailEvery  int
}

func (c Config) Validate() error {
	if c.Secret == "" {
		return errors.New("SINK_SECRET must not be empty")
	}
	switch c.Mode {
	case "normal", "hang", "disconnect":
	case "delay":
		if c.Delay <= 0 || c.Delay > time.Hour {
			return errors.New("SINK_DELAY must be greater than zero and at most one hour")
		}
	case "status":
		if c.Status < 400 || c.Status > 599 {
			return errors.New("SINK_STATUS must be from 400 to 599")
		}
	case "every":
		if c.FailEvery < 1 {
			return errors.New("SINK_FAIL_EVERY must be at least one")
		}
	default:
		return errors.New("SINK_MODE must be normal, delay, status, hang, disconnect or every")
	}
	return nil
}

type received struct {
	ID         string          `json:"id"`
	Body       json.RawMessage `json:"body"`
	Deliveries int             `json:"deliveries"`
	Duplicates int             `json:"duplicates"`
}

type Receiver struct {
	cfg      Config
	clock    clock.Clock
	mu       sync.Mutex
	attempts int
	events   map[string]*received
}

func New(cfg Config, now clock.Clock) (*Receiver, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if now == nil {
		return nil, errors.New("clock must not be nil")
	}
	return &Receiver{cfg: cfg, clock: now, events: make(map[string]*received)}, nil
}

func (s *Receiver) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("GET /received", s.list)
	mux.HandleFunc("POST /webhook", s.accept)
	return mux
}

func (s *Receiver) list(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	items := make([]received, 0, len(s.events))
	for _, event := range s.events {
		items = append(items, *event)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(struct {
		Attempts int        `json:"attempts"`
		Events   []received `json:"events"`
	}{s.attempts, items})
}

func (s *Receiver) accept(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		http.Error(w, "invalid or oversized body", http.StatusBadRequest)
		return
	}
	id := r.Header.Get("Webhook-Id")
	if id == "" || signature.Verify(s.cfg.Secret, id, r.Header.Get("Webhook-Timestamp"), r.Header.Get("Webhook-Signature"), body, s.clock.Now()) != nil {
		http.Error(w, "invalid signature", http.StatusUnauthorized)
		return
	}
	var event struct {
		ID string `json:"eventId"`
	}
	if json.Unmarshal(body, &event) != nil || event.ID != id {
		http.Error(w, "eventId must match Webhook-Id", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.attempts++
	attempt := s.attempts
	s.mu.Unlock()
	switch s.cfg.Mode {
	case "hang":
		<-r.Context().Done()
		return
	case "delay":
		timer := time.NewTimer(s.cfg.Delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.Context().Done():
			return
		}
	case "disconnect":
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "connection cannot be hijacked", http.StatusInternalServerError)
			return
		}
		conn, _, err := hijacker.Hijack()
		if err == nil {
			_ = conn.Close()
		}
		return
	case "status":
		if s.cfg.RetryAfter != "" && (s.cfg.Status == 429 || s.cfg.Status == 503) {
			w.Header().Set("Retry-After", s.cfg.RetryAfter)
		}
		w.WriteHeader(s.cfg.Status)
		return
	case "every":
		if attempt%s.cfg.FailEvery == 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
	}
	s.mu.Lock()
	if old, ok := s.events[id]; ok {
		old.Deliveries++
		old.Duplicates++
	} else {
		s.events[id] = &received{ID: id, Body: json.RawMessage(body), Deliveries: 1}
	}
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}
