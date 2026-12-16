package main

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"
)

const readinessTimeout = 1500 * time.Millisecond
const consumerHeartbeatLimit = 30 * time.Second

type consumerHealth struct{ last atomic.Int64 }

func (h *consumerHealth) heartbeat() { h.last.Store(time.Now().UnixNano()) }
func (h *consumerHealth) stop()      { h.last.Store(0) }
func (h *consumerHealth) alive() bool {
	last := h.last.Load()
	return last != 0 && time.Since(time.Unix(0, last)) < consumerHeartbeatLimit
}

type readiness struct {
	consumer     *consumerHealth
	databasePing func(context.Context) error
	kafkaPing    func(context.Context) error
	work         context.Context
}

func (r *readiness) serveHTTP(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), readinessTimeout)
	defer cancel()
	if r == nil || r.consumer == nil || r.databasePing == nil || r.kafkaPing == nil || r.work == nil || r.work.Err() != nil || !r.consumer.alive() || r.databasePing(ctx) != nil || r.kafkaPing(ctx) != nil || ctx.Err() != nil || r.work.Err() != nil || !r.consumer.alive() {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = w.Write([]byte("ok"))
}
