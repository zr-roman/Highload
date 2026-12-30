package delivery

import (
	"context"
	"errors"
	"net"

	"webhook-service/internal/address"
)

// storableStatus matches the CHECK on deliveries.last_http_status. net/http accepts any three-digit code, and a rejected
// code would roll back the whole result: no attempt counted, no breaker, the same request after every lease.
func storableStatus(code int) bool { return code >= 100 && code <= 599 }

// errorClass returns only fixed strings: error messages can contain URLs, tokens or response data.
func errorClass(status int, err error) string {
	if err == nil {
		return ""
	}
	switch {
	case status >= 500 && status <= 599:
		return "http_5xx"
	case status >= 400 && status <= 499:
		return "http_4xx"
	case status >= 300 && status <= 399:
		return "http_3xx"
	case status != 0:
		return "http_other"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	var networkError net.Error
	if errors.As(err, &networkError) && networkError.Timeout() {
		return "timeout"
	}
	if errors.Is(err, address.ErrBlockedAddress) {
		return "blocked_address"
	}
	if errors.Is(err, address.ErrInvalidAddress) {
		return "invalid_address"
	}
	var dnsError *net.DNSError
	if errors.Is(err, address.ErrDNS) || errors.As(err, &dnsError) {
		return "dns"
	}
	var opError *net.OpError
	if errors.As(err, &opError) {
		if opError.Op == "dial" {
			return "connect"
		}
		return "network"
	}
	return "unknown"
}
