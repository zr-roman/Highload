// Package metrics exposes process-local attempt counters and database-backed queue gauges.
package metrics

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

var bounds = []float64{0.1, 0.5, 1, 2.5, 5, 10}

type Registry struct {
	mu                                           sync.Mutex
	success, failure, writeErrors, invalidEvents uint64
	counts                                       [6]uint64
	count                                        uint64
	sum                                          float64
}

var Default = &Registry{}

// Observe records HTTP attempt outcomes, not a guarantee that the result was persisted.
func (r *Registry) Observe(duration time.Duration, success bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if success {
		r.success++
	} else {
		r.failure++
	}
	seconds := duration.Seconds()
	r.count++
	r.sum += seconds
	for i, b := range bounds {
		if seconds <= b {
			r.counts[i]++
		}
	}
}
func (r *Registry) WriteError() { r.mu.Lock(); r.writeErrors++; r.mu.Unlock() }

// InvalidEvent counts handling attempts; a failed Kafka commit may count the same record again.
func (r *Registry) InvalidEvent() { r.mu.Lock(); r.invalidEvents++; r.mu.Unlock() }

// Handler emits no queue gauges when PostgreSQL cannot be queried; zero is never substituted for unknown.
func (r *Registry) Handler(databaseURL string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/metrics" {
			http.NotFound(w, req)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		r.mu.Lock()
		success, failure, writeErrors, invalidEvents, counts, count, sum := r.success, r.failure, r.writeErrors, r.invalidEvents, r.counts, r.count, r.sum
		r.mu.Unlock()
		_, _ = fmt.Fprintln(w, "# HELP webhook_delivery_attempts_total HTTP delivery attempts by outcome.\n# TYPE webhook_delivery_attempts_total counter")
		_, _ = fmt.Fprintf(w, "webhook_delivery_attempts_total{result=\"success\"} %d\nwebhook_delivery_attempts_total{result=\"error\"} %d\n", success, failure)
		_, _ = fmt.Fprintln(w, "# HELP webhook_delivery_result_write_errors_total Failed attempts to persist a delivery result.\n# TYPE webhook_delivery_result_write_errors_total counter")
		_, _ = fmt.Fprintf(w, "webhook_delivery_result_write_errors_total %d\n", writeErrors)
		_, _ = fmt.Fprintln(w, "# HELP webhook_inbox_invalid_events_total Invalid Kafka event handling attempts; may repeat if offset commit fails.\n# TYPE webhook_inbox_invalid_events_total counter")
		_, _ = fmt.Fprintf(w, "webhook_inbox_invalid_events_total %d\n", invalidEvents)
		_, _ = fmt.Fprintln(w, "# HELP webhook_delivery_duration_seconds Time spent sending an HTTP attempt.\n# TYPE webhook_delivery_duration_seconds histogram")
		for i, b := range bounds {
			_, _ = fmt.Fprintf(w, "webhook_delivery_duration_seconds_bucket{le=\"%g\"} %d\n", b, counts[i])
		}
		_, _ = fmt.Fprintf(w, "webhook_delivery_duration_seconds_bucket{le=\"+Inf\"} %d\nwebhook_delivery_duration_seconds_sum %g\nwebhook_delivery_duration_seconds_count %d\n", count, sum, count)
		ctx, cancel := context.WithTimeout(req.Context(), 2*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, databaseURL)
		var pending, inflight, dead, disabled int64
		var oldest float64
		if err == nil {
			defer func() { _ = conn.Close(context.Background()) }()
			err = conn.QueryRow(ctx, queueQuery).Scan(&pending, &inflight, &dead, &disabled, &oldest)
		}
		_, _ = fmt.Fprintln(w, "# HELP webhook_queue_scrape_success Whether PostgreSQL queue metrics were read.\n# TYPE webhook_queue_scrape_success gauge")
		if err != nil {
			_, _ = fmt.Fprintln(w, "webhook_queue_scrape_success 0")
			return
		}
		_, _ = fmt.Fprintln(w, "webhook_queue_scrape_success 1")
		_, _ = fmt.Fprintln(w, "# HELP webhook_queue_deliveries Number of deliveries by queue status.\n# TYPE webhook_queue_deliveries gauge")
		_, _ = fmt.Fprintf(w, "webhook_queue_deliveries{status=\"pending\"} %d\nwebhook_queue_deliveries{status=\"in_flight\"} %d\nwebhook_queue_deliveries{status=\"dead\"} %d\nwebhook_queue_deliveries{status=\"disabled\"} %d\n", pending, inflight, dead, disabled)
		_, _ = fmt.Fprintln(w, "# HELP webhook_queue_oldest_overdue_seconds Seconds since the earliest due pending delivery or expired lease for an enabled subscription.\n# TYPE webhook_queue_oldest_overdue_seconds gauge")
		_, _ = fmt.Fprintf(w, "webhook_queue_oldest_overdue_seconds %g\n", oldest)
	})
}

// Separate status predicates allow PostgreSQL to use partial queue indexes without scanning delivered rows.
const queueQuery = `SELECT
 (SELECT count(*) FROM deliveries d JOIN subscriptions s USING (merchant_id) WHERE d.status='pending' AND s.enabled),
 (SELECT count(*) FROM deliveries d JOIN subscriptions s USING (merchant_id) WHERE d.status='in_flight' AND s.enabled),
 (SELECT count(*) FROM deliveries WHERE status='dead'),
 (SELECT count(*) FROM deliveries d LEFT JOIN subscriptions s USING (merchant_id) WHERE d.status='pending' AND NOT coalesce(s.enabled,false)) +
 (SELECT count(*) FROM deliveries d LEFT JOIN subscriptions s USING (merchant_id) WHERE d.status='in_flight' AND NOT coalesce(s.enabled,false)),
 coalesce(extract(epoch from (now()-least(
   (SELECT min(d.next_attempt_at) FROM deliveries d JOIN subscriptions s USING (merchant_id) WHERE d.status='pending' AND s.enabled AND d.next_attempt_at<=now()),
   (SELECT min(d.lease_until) FROM deliveries d JOIN subscriptions s USING (merchant_id) WHERE d.status='in_flight' AND s.enabled AND d.lease_until<=now())
 ))),0)::float8`
