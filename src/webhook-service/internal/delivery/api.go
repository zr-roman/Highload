package delivery

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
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
			http.Error(w, "database unavailable", 503)
			return
		}
		defer conn.Close(r.Context())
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
			http.Error(w, "database unavailable", 503)
			return
		}
		defer conn.Close(r.Context())
		result, err := conn.Exec(r.Context(), `UPDATE deliveries SET status='pending',attempts=0,next_attempt_at=now(),lease_until=NULL,last_http_status=NULL,last_error=NULL,updated_at=now() WHERE id=$1 AND merchant_id=$2 AND status='dead'`, r.PathValue("deliveryId"), merchant)
		if err != nil {
			http.Error(w, "update failed", 500)
			return
		}
		if result.RowsAffected() == 0 {
			http.Error(w, "delivery not found or not dead", 404)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
}
