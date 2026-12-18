package subscriptions

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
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
	if w.Code != http.StatusBadRequest || !strings.Contains(logs.String(), "error_class=dns") {
		t.Fatalf("status=%d logs=%q", w.Code, logs.String())
	}
	if strings.Contains(logs.String(), "sensitive-hostname-and-token") || strings.Contains(logs.String(), "secret-token") {
		t.Fatalf("sensitive data in logs: %q", logs.String())
	}
}
