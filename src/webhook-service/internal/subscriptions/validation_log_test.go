package subscriptions

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"

	"webhook-service/internal/address"
)

type failingResolver struct{}

func (failingResolver) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return nil, errors.New("sensitive-hostname-and-token")
}

type emptyResolver struct{}

func (emptyResolver) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return nil, nil
}

type resolverError struct{ err error }

func (r resolverError) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return nil, r.err
}

func Test_Address_Validation_Separates_DNS_And_Invalid_Address(t *testing.T) {
	tests := []struct {
		name     string
		url      string
		resolver address.Resolver
		status   int
		message  string
	}{
		{"temporary DNS", "https://receiver.example/webhook", resolverError{&net.DNSError{Err: "temporary", IsTemporary: true}}, http.StatusServiceUnavailable, "receiver DNS resolution failed"},
		{"DNS timeout", "https://receiver.example/webhook", resolverError{&net.DNSError{Err: "i/o timeout", IsTimeout: true}}, http.StatusServiceUnavailable, "receiver DNS resolution failed"},
		{"name not found", "https://receiver.example/webhook", resolverError{&net.DNSError{Err: "no such host", IsNotFound: true}}, http.StatusBadRequest, "host name not found; if its DNS record was just created"},
		{"name without addresses", "https://receiver.example/webhook", emptyResolver{}, http.StatusBadRequest, "host name not found; if its DNS record was just created"},
		{"invalid scheme", "http://receiver.example/webhook", nil, http.StatusBadRequest, "invalid receiver URL"},
		{"blocked address", "https://127.0.0.1/webhook", nil, http.StatusBadRequest, "invalid receiver URL"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			policy := address.New(nil)
			if tt.resolver != nil {
				policy.Resolver = tt.resolver
			}
			mux := http.NewServeMux()
			Register(mux, nil, policy)
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, httptest.NewRequest(http.MethodPut, "/merchants/42/webhook", strings.NewReader(`{"url":"`+tt.url+`"}`)))
			if w.Code != tt.status {
				t.Fatalf("got status %d, want %d", w.Code, tt.status)
			}
			if !strings.Contains(w.Body.String(), tt.message) {
				t.Fatalf("body %q does not contain %q", w.Body.String(), tt.message)
			}
			if strings.Contains(w.Body.String(), "receiver.example") {
				t.Fatalf("hostname leaked in response: %s", w.Body.String())
			}
		})
	}
}

func Test_Address_Validation_Logs_Category_Of_Name_Not_Found(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	policy := address.New(nil)
	policy.Resolver = resolverError{&net.DNSError{Err: "no such host", Name: "sensitive-hostname-and-token.example", IsNotFound: true}}
	mux := http.NewServeMux()
	Register(mux, nil, policy)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodPut, "/merchants/42/webhook", strings.NewReader(`{"url":"https://sensitive-hostname-and-token.example/webhook"}`)))
	if w.Code != http.StatusBadRequest || !strings.Contains(logs.String(), "error_class=dns_not_found") {
		t.Fatalf("status=%d logs=%q", w.Code, logs.String())
	}
	if strings.Contains(logs.String(), "sensitive-hostname-and-token") || strings.Contains(w.Body.String(), "sensitive-hostname-and-token") {
		t.Fatal("hostname leaked, although the resolver error carried it")
	}
}

func Test_Address_Validation_Logs_Only_Safe_Category(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	policy := address.New(nil)
	policy.Resolver = failingResolver{}
	mux := http.NewServeMux()
	Register(mux, nil, policy)
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPut, "/merchants/42/webhook", strings.NewReader(`{"url":"https://sensitive-hostname-and-token.example/webhook?token=secret-token"}`))
	mux.ServeHTTP(w, r)
	if w.Code != http.StatusServiceUnavailable || !strings.Contains(logs.String(), "error_class=dns") || !strings.Contains(w.Body.String(), "receiver DNS resolution failed") {
		t.Fatalf("status=%d logs=%q", w.Code, logs.String())
	}
	if strings.Contains(logs.String(), "sensitive-hostname-and-token") || strings.Contains(logs.String(), "secret-token") || strings.Contains(w.Body.String(), "sensitive-hostname-and-token") || strings.Contains(w.Body.String(), "secret-token") {
		t.Fatal("sensitive data in validation diagnostics or response")
	}
}
