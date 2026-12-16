package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"webhook-service/internal/address"
	"webhook-service/internal/clock"
)

func Test_API_Errors_Are_JSON(t *testing.T) {
	pool, err := pgxpool.New(context.Background(), "postgres://127.0.0.1:1/no?connect_timeout=1")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	h := handlerWithPolicy(pool, address.New(nil))
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{"GET", "/missing", "", 404},
		{"POST", "/merchants/1/webhook", "", 405},
		{"GET", "/merchants/no/webhook", "", 400},
		{"PUT", "/merchants/1/webhook", "{", 400},
		{"GET", "/merchants/1/webhook-deliveries?status=wrong", "", 400},
		{"GET", "/merchants/1/webhook", "", 503},
		{"GET", "/merchants/1/webhook-deliveries?status=dead", "", 503},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		var body struct {
			Error string `json:"error"`
		}
		if w.Code != tc.status || w.Header().Get("Content-Type") != "application/json" || json.Unmarshal(w.Body.Bytes(), &body) != nil || body.Error == "" {
			t.Errorf("%s %s: status=%d type=%q body=%q", tc.method, tc.path, w.Code, w.Header().Get("Content-Type"), w.Body.String())
		}
		if tc.status == 405 && w.Header().Get("Allow") == "" {
			t.Errorf("405 missing Allow header")
		}
	}
}

func TestDefaultAddress(t *testing.T) {
	t.Setenv("WEBHOOK_DATABASE_URL", "postgres://localhost:5433/webhooks")
	t.Setenv("WEBHOOK_ADDR", "")
	t.Setenv("WEBHOOK_METRICS_ADDR", "")
	if err := os.Unsetenv("WEBHOOK_ADDR"); err != nil {
		t.Fatal(err)
	}
	if err := os.Unsetenv("WEBHOOK_METRICS_ADDR"); err != nil {
		t.Fatal(err)
	}
	cfg, err := configFromEnv()
	if err != nil || cfg.Addr != ":5700" {
		t.Fatalf("default address %q, error %v", cfg.Addr, err)
	}
	if cfg.MetricsAddr != ":5701" {
		t.Fatalf("default metrics address = %q", cfg.MetricsAddr)
	}
}

func TestMetricsAddressValidation(t *testing.T) {
	t.Setenv("WEBHOOK_DATABASE_URL", "postgres://localhost:5433/webhooks")
	for _, tc := range []struct {
		addr string
		ok   bool
	}{{":5701", true}, {"127.0.0.1:5701", true}, {"", false}, {":0", false}, {"localhost", false}, {":65536", false}} {
		t.Setenv("WEBHOOK_METRICS_ADDR", tc.addr)
		_, err := configFromEnv()
		if (err == nil) != tc.ok {
			t.Errorf("metrics address %q: %v", tc.addr, err)
		}
	}
}

func TestApplicationUsesInjectedClock(t *testing.T) {
	start := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	fake := clock.NewFake(start)
	app := &application{clock: fake}
	fake.Advance(time.Minute)
	if got := app.clock.Now(); !got.Equal(start.Add(time.Minute)) {
		t.Fatalf("clock = %s", got)
	}
}

func TestConfigAddress(t *testing.T) {
	t.Setenv("WEBHOOK_DATABASE_URL", "postgres://localhost:5433/webhooks")
	for _, tc := range []struct {
		addr string
		ok   bool
	}{
		{":5700", true}, {"127.0.0.1:5700", true}, {"[::1]:5700", true},
		{"", false}, {":0", false}, {":65536", false}, {":http", false}, {":+5700", false},
		{"localhost", false}, {"http://localhost:5700", false}, {"bad host:5700", false},
	} {
		t.Run(tc.addr, func(t *testing.T) {
			t.Setenv("WEBHOOK_ADDR", tc.addr)
			_, err := configFromEnv()
			if (err == nil) != tc.ok {
				t.Fatalf("configFromEnv(%q) error = %v", tc.addr, err)
			}
		})
	}
}

func TestConfigRequiresDatabase(t *testing.T) {
	t.Setenv("WEBHOOK_ADDR", ":5700")
	for _, url := range []string{"", "postgres://[invalid"} {
		t.Setenv("WEBHOOK_DATABASE_URL", url)
		if _, err := configFromEnv(); err == nil {
			t.Fatalf("accepted invalid database configuration")
		}
	}
}

func Test_Delivery_Settings_Are_Validated(t *testing.T) {
	t.Setenv("WEBHOOK_DATABASE_URL", "postgres://localhost:5433/webhooks")
	for _, tc := range []struct{ key, value string }{
		{"WEBHOOK_DELIVERY_WORKERS", "0"}, {"WEBHOOK_DELIVERY_WORKERS", "129"},
		{"WEBHOOK_DELIVERY_DB_MAX_CONNS", "0"}, {"WEBHOOK_DELIVERY_DB_MAX_CONNS", "5"},
		{"WEBHOOK_API_DB_MAX_CONNS", "0"}, {"WEBHOOK_API_DB_MAX_CONNS", "33"},
		{"WEBHOOK_DELIVERY_PER_URL", "-1"}, {"WEBHOOK_DELIVERY_PER_URL", "abc"},
		{"WEBHOOK_DELIVERY_LEASE", "14s"}, {"WEBHOOK_DELIVERY_LEASE", "invalid"},
		{"WEBHOOK_DELIVERED_RETENTION", "23h"}, {"WEBHOOK_CLEANUP_INTERVAL", "1s"}, {"WEBHOOK_CLEANUP_BATCH_SIZE", "0"},
	} {
		t.Run(tc.key+tc.value, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			if _, err := configFromEnv(); err == nil {
				t.Fatal("invalid setting accepted")
			}
		})
	}
	t.Setenv("WEBHOOK_DELIVERY_WORKERS", "8")
	t.Setenv("WEBHOOK_DELIVERY_DB_MAX_CONNS", "6")
	t.Setenv("WEBHOOK_DELIVERY_PER_URL", "2")
	t.Setenv("WEBHOOK_DELIVERY_LEASE", "45s")
	cfg, err := configFromEnv()
	if err != nil || cfg.DeliveryWorkers != 8 || cfg.DeliveryPoolMax != 6 || cfg.DeliveryPerURL != 2 || cfg.DeliveryLease != 45*time.Second {
		t.Fatalf("configuration: %+v %v", cfg, err)
	}
}

func TestConfigDeliveryURLs(t *testing.T) {
	t.Setenv("WEBHOOK_DATABASE_URL", "postgres://localhost:5433/webhooks")
	for _, tc := range []struct {
		value string
		ok    bool
		count int
	}{
		{"", true, 0}, {"http://webhook-sink:5600/webhook", true, 1},
		{"http://a/webhook,https://b/webhook", true, 2}, {"http://user:secret@a/", false, 0},
		{"file:///etc/passwd", false, 0}, {"http://a/#fragment", false, 0}, {"http://a/,", false, 0},
	} {
		t.Setenv("WEBHOOK_DELIVERY_URLS", tc.value)
		cfg, err := configFromEnv()
		if (err == nil) != tc.ok || (err == nil && len(cfg.DeliveryURLs) != tc.count) {
			t.Fatalf("URL config %q: %+v, %v", tc.value, cfg.DeliveryURLs, err)
		}
	}
}

func TestHealthz(t *testing.T) {
	for _, tc := range []struct {
		method, path string
		status       int
	}{{"GET", "/healthz", http.StatusOK}, {"POST", "/healthz", http.StatusMethodNotAllowed}, {"GET", "/", http.StatusNotFound}} {
		w := httptest.NewRecorder()
		handler().ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != tc.status {
			t.Errorf("%s %s: got %d, want %d", tc.method, tc.path, w.Code, tc.status)
		}
		if tc.status == http.StatusOK && w.Body.String() != "ok" {
			t.Errorf("health body = %q", w.Body.String())
		}
	}
}

func TestServeStopsOnCancellation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	server := &http.Server{Handler: handler(), ReadHeaderTimeout: time.Second}
	done := make(chan error, 1)
	go func() { done <- serve(ctx, server, listener, slog.New(slog.NewTextHandler(io.Discard, nil))) }()
	client := &http.Client{Timeout: 3 * time.Second}
	response, err := client.Get("http://" + listener.Addr().String() + "/healthz")
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	_ = response.Body.Close()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server did not stop")
	}
}
