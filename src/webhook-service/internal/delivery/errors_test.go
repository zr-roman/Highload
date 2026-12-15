package delivery

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"syscall"
	"testing"

	"webhook-service/internal/address"
)

func TestErrorClassUsesOnlySafeCategories(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		err    error
		want   string
	}{
		{"success", 204, nil, ""},
		{"timeout", 0, fmt.Errorf("secret URL: %w", context.DeadlineExceeded), "timeout"},
		{"dns-timeout", 0, &net.DNSError{Err: "private hostname", IsTimeout: true}, "timeout"},
		{"dns", 0, fmt.Errorf("lookup private host: %w", address.ErrDNS), "dns"},
		{"dns-wrapped", 0, &url.Error{Op: "Post", URL: "https://secret.example/token", Err: &net.DNSError{Err: "missing", Name: "secret.example"}}, "dns"},
		{"connect", 0, &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, "connect"},
		{"read", 0, &net.OpError{Op: "read", Err: io.EOF}, "network"},
		{"blocked", 0, fmt.Errorf("private URL: %w", address.ErrBlockedAddress), "blocked_address"},
		{"invalid", 0, address.ErrInvalidAddress, "invalid_address"},
		{"canceled", 0, context.Canceled, "canceled"},
		{"5xx", 503, errors.New("secret response"), "http_5xx"},
		{"4xx", 410, errors.New("secret response"), "http_4xx"},
		{"redirect", 302, errors.New("secret redirect"), "http_3xx"},
		{"unknown", 0, errors.New("private URL or secret"), "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := errorClass(tc.status, tc.err); got != tc.want {
				t.Fatalf("got %q want %q", got, tc.want)
			}
		})
	}
}
