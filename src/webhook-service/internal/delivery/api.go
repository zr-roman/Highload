package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"webhook-service/internal/database"
)

// RegisterAPI exposes a limited, unauthenticated administrative API for the closed test stand.
func RegisterAPI(mux *http.ServeMux, databaseURL string) {
	mux.HandleFunc("GET /merchants/{merchantId}/webhook-deliveries", func(w http.ResponseWriter, r *http.Request) {
		merchant, err := strconv.ParseInt(r.PathValue("merchantId"), 10, 64)
		if err != nil || merchant <= 0 || r.URL.Query().Get("status") != "dead" {
			http.Error(w, "invalid merchant or status", http.StatusBadRequest)
			return
		}
		conn, err := pgx.Connect(r.Context(), databaseURL)
		if err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		defer func() { _ = conn.Close(r.Context()) }()
		rows, err := conn.Query(r.Context(), `SELECT id,payment_id::text,type,attempts,last_http_status,last_error,created_at FROM deliveries WHERE merchant_id=$1 AND status='dead' ORDER BY created_at DESC,id LIMIT 100`, merchant)
		if err != nil {
			http.Error(w, "query failed", 500)
			return
		}
		defer rows.Close()
		type item struct {
			ID         string    `json:"id"`
			PaymentID  string    `json:"paymentId"`
			Type       string    `json:"type"`
			Attempts   int       `json:"attempts"`
			HTTPStatus *int      `json:"lastHttpStatus"`
			Error      *string   `json:"lastError"`
			CreatedAt  time.Time `json:"createdAt"`
		}
		items := make([]item, 0)
		for rows.Next() {
			var x item
			if err := rows.Scan(&x.ID, &x.PaymentID, &x.Type, &x.Attempts, &x.HTTPStatus, &x.Error, &x.CreatedAt); err != nil {
				http.Error(w, "query failed", 500)
				return
			}
			items = append(items, x)
		}
		if rows.Err() != nil {
			http.Error(w, "query failed", 500)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			Items []item `json:"items"`
		}{items})
	})
	mux.HandleFunc("POST /merchants/{merchantId}/webhook-deliveries/{deliveryId}/replay", func(w http.ResponseWriter, r *http.Request) {
		merchant, err := strconv.ParseInt(r.PathValue("merchantId"), 10, 64)
		if err != nil || merchant <= 0 {
			http.Error(w, "invalid merchant", 400)
			return
		}
		conn, err := pgx.Connect(r.Context(), databaseURL)
		if err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		defer func() { _ = conn.Close(context.Background()) }()
		tx, err := conn.Begin(r.Context())
		if err != nil {
			http.Error(w, "update failed", 500)
			return
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		if err = database.LockDeliveryQueue(r.Context(), tx); err != nil {
			http.Error(w, "update failed", 500)
			return
		}
		var enabled bool
		err = tx.QueryRow(r.Context(), `SELECT coalesce(s.enabled,false) FROM deliveries d LEFT JOIN subscriptions s ON s.merchant_id=d.merchant_id WHERE d.id=$1 AND d.merchant_id=$2 AND d.status='dead'`, r.PathValue("deliveryId"), merchant).Scan(&enabled)
		if errors.Is(err, pgx.ErrNoRows) {
			http.Error(w, "delivery not found or not dead", 404)
			return
		}
		if err != nil {
			http.Error(w, "query failed", 500)
			return
		}
		if !enabled {
			http.Error(w, "subscription is disabled", http.StatusConflict)
			return
		}
		result, err := tx.Exec(r.Context(), `UPDATE deliveries SET status='pending',attempts=0,next_attempt_at=now(),lease_until=NULL,last_http_status=NULL,last_error=NULL,updated_at=now() WHERE id=$1 AND merchant_id=$2 AND status='dead'`, r.PathValue("deliveryId"), merchant)
		if err != nil {
			http.Error(w, "update failed", 500)
			return
		}
		if result.RowsAffected() == 0 {
			http.Error(w, "delivery not found or not dead", 404)
			return
		}
		if err = tx.Commit(r.Context()); err != nil {
			http.Error(w, "update failed", 500)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
}
