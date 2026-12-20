// Package subscriptions implements the closed-stand webhook subscription API.
package subscriptions

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"webhook-service/internal/address"
	"webhook-service/internal/apiresponse"
	"webhook-service/internal/database"
)

// Validation diagnostics use fixed categories: resolver errors may contain sensitive hostnames.
func validationErrorClass(err error) string {
	var networkError net.Error
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.As(err, &networkError) && networkError.Timeout():
		return "timeout"
	case errors.Is(err, address.ErrBlockedAddress):
		return "blocked_address"
	case errors.Is(err, address.ErrInvalidAddress):
		return "invalid_address"
	case errors.Is(err, address.ErrDNSNotFound):
		return "dns_not_found"
	case errors.Is(err, address.ErrDNS):
		return "dns"
	default:
		return "unknown"
	}
}

func Register(mux *http.ServeMux, db *pgxpool.Pool, policy *address.Policy) {
	merchantID := func(r *http.Request) (int64, error) {
		id, err := strconv.ParseInt(r.PathValue("merchantId"), 10, 64)
		if err != nil || id <= 0 {
			return 0, errors.New("invalid merchant")
		}
		return id, nil
	}
	mux.HandleFunc("PUT /merchants/{merchantId}/webhook", func(w http.ResponseWriter, r *http.Request) {
		id, err := merchantID(r)
		if err != nil {
			apiresponse.Error(w, "invalid merchant", 400)
			return
		}
		var body struct {
			URL string `json:"url"`
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		dec.DisallowUnknownFields()
		if err = dec.Decode(&body); err != nil {
			apiresponse.Error(w, "invalid request", 400)
			return
		}
		if err = dec.Decode(&struct{}{}); err != io.EOF {
			apiresponse.Error(w, "invalid request", 400)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		if err = policy.Validate(ctx, body.URL); err != nil {
			slog.Warn("webhook subscription address validation failed", "error_class", validationErrorClass(err))
			if errors.Is(err, address.ErrDNSNotFound) {
				// The name does not exist: most likely a typo, so a client error. The hint covers a record that was
				// created a moment ago and has not reached the resolver yet. 5xx is kept for what the client cannot fix.
				apiresponse.Error(w, "receiver host name not found; if its DNS record was just created, retry later", http.StatusBadRequest)
				return
			}
			if errors.Is(err, address.ErrDNS) {
				apiresponse.Error(w, "receiver DNS resolution failed; retry later", http.StatusServiceUnavailable)
				return
			}
			apiresponse.Error(w, "invalid receiver URL", 400)
			return
		}
		secretBytes := make([]byte, 32)
		if _, err = rand.Read(secretBytes); err != nil {
			apiresponse.Error(w, "cannot create subscription", 500)
			return
		}
		secret := "whsec_" + base64.StdEncoding.EncodeToString(secretBytes)
		conn, err := db.Acquire(ctx)
		if err != nil {
			apiresponse.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		defer conn.Release()
		tx, err := conn.Begin(ctx)
		if err != nil {
			apiresponse.Error(w, "cannot save subscription", 500)
			return
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		if err = database.LockDeliveryQueue(ctx, tx); err != nil {
			apiresponse.Error(w, "cannot save subscription", 500)
			return
		}
		var inserted int64
		err = tx.QueryRow(ctx, `INSERT INTO subscriptions (merchant_id,url,secret) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING RETURNING merchant_id`, id, body.URL, secret).Scan(&inserted)
		created := err == nil
		if errors.Is(err, pgx.ErrNoRows) && r.Header.Get("If-None-Match") == "*" {
			apiresponse.Error(w, "subscription already exists", http.StatusPreconditionFailed)
			return
		}
		if errors.Is(err, pgx.ErrNoRows) {
			_, err = tx.Exec(ctx, `UPDATE subscriptions SET url=$2,enabled=true,updated_at=now() WHERE merchant_id=$1`, id, body.URL)
		}
		if err != nil {
			apiresponse.Error(w, "cannot save subscription", 500)
			return
		}
		if err = tx.Commit(ctx); err != nil {
			apiresponse.Error(w, "cannot save subscription", 500)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		if created {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(struct {
				MerchantID int64  `json:"merchantId"`
				URL        string `json:"url"`
				Secret     string `json:"secret"`
			}{id, body.URL, secret})
			return
		}
		_ = json.NewEncoder(w).Encode(struct {
			MerchantID int64  `json:"merchantId"`
			URL        string `json:"url"`
		}{id, body.URL})
	})
	mux.HandleFunc("GET /merchants/{merchantId}/webhook", func(w http.ResponseWriter, r *http.Request) {
		id, err := merchantID(r)
		if err != nil {
			apiresponse.Error(w, "invalid merchant", 400)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		conn, err := db.Acquire(ctx)
		if err != nil {
			apiresponse.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		defer conn.Release()
		var result struct {
			MerchantID int64     `json:"merchantId"`
			URL        string    `json:"url"`
			Enabled    bool      `json:"enabled"`
			CreatedAt  time.Time `json:"createdAt"`
			UpdatedAt  time.Time `json:"updatedAt"`
		}
		err = conn.QueryRow(ctx, "SELECT merchant_id,url,enabled,created_at,updated_at FROM subscriptions WHERE merchant_id=$1", id).Scan(&result.MerchantID, &result.URL, &result.Enabled, &result.CreatedAt, &result.UpdatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			apiresponse.Error(w, "subscription not found", http.StatusNotFound)
			return
		}
		if err != nil {
			apiresponse.Error(w, "query failed", 500)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(result)
	})
	mux.HandleFunc("DELETE /merchants/{merchantId}/webhook", func(w http.ResponseWriter, r *http.Request) {
		id, err := merchantID(r)
		if err != nil {
			apiresponse.Error(w, "invalid merchant", 400)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		conn, err := db.Acquire(ctx)
		if err != nil {
			apiresponse.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		defer conn.Release()
		tx, err := conn.Begin(ctx)
		if err != nil {
			apiresponse.Error(w, "update failed", 500)
			return
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		if err = database.LockDeliveryQueue(ctx, tx); err != nil {
			apiresponse.Error(w, "update failed", 500)
			return
		}
		found, err := database.DisableSubscription(ctx, tx, id, nil)
		if err != nil {
			apiresponse.Error(w, "update failed", 500)
			return
		}
		if !found {
			apiresponse.Error(w, "subscription not found", http.StatusNotFound)
			return
		}
		if err = tx.Commit(ctx); err != nil {
			apiresponse.Error(w, "update failed", 500)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
}
