// Package address validates receiver URLs and pins validated DNS results during connection.
package address

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
)

var forbidden = func() []netip.Prefix {
	var result []netip.Prefix
	for _, s := range []string{"0.0.0.0/8", "100.64.0.0/10", "192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24", "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "224.0.0.0/4", "240.0.0.0/4", "2001:db8::/32", "2001::/23", "2002::/16"} {
		result = append(result, netip.MustParsePrefix(s))
	}
	return result
}()

func public(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsValid() || !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsMulticast() {
		return false
	}
	if ip.Is6() && !netip.MustParsePrefix("2000::/3").Contains(ip) {
		return false
	}
	for _, p := range forbidden {
		if p.Contains(ip) {
			return false
		}
	}
	return true
}

type Resolver interface {
	LookupNetIP(context.Context, string, string) ([]netip.Addr, error)
}

// Error categories do not contain the receiver address or other user data.
var (
	ErrInvalidAddress = errors.New("invalid receiver address")
	ErrBlockedAddress = errors.New("receiver address is not public")
	// ErrDNS is every failure to resolve the name. ErrDNSNotFound is the permanent-looking part of it: the name does
	// not exist or has no addresses. A timeout or a temporary failure is ErrDNS only.
	ErrDNS         = errors.New("cannot resolve receiver")
	ErrDNSNotFound = errors.New("receiver name not found")
)

type Policy struct {
	Exceptions map[string]bool
	Resolver   Resolver
	dial       func(context.Context, string, string) (net.Conn, error)
}

func New(exceptions []string) *Policy {
	p := &Policy{Exceptions: map[string]bool{}, Resolver: net.DefaultResolver}
	for _, v := range exceptions {
		p.Exceptions[v] = true
	}
	return p
}

func (p *Policy) Validate(ctx context.Context, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.Fragment != "" || strings.ContainsAny(raw, "\r\n\t") {
		return ErrInvalidAddress
	}
	if port := u.Port(); port != "" {
		n, e := strconv.Atoi(port)
		if e != nil || n < 1 || n > 65535 {
			return ErrInvalidAddress
		}
	}
	if p.Exceptions[raw] {
		return nil
	}
	if u.Scheme != "https" || effectivePort(u) != "443" {
		return ErrInvalidAddress
	}
	_, err = p.resolve(ctx, u.Hostname())
	return err
}

func (p *Policy) resolve(ctx context.Context, host string) ([]netip.Addr, error) {
	if ip, err := netip.ParseAddr(host); err == nil {
		if !public(ip) {
			return nil, ErrBlockedAddress
		}
		return []netip.Addr{ip.Unmap()}, nil
	}
	addresses, err := p.Resolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		var dnsErr *net.DNSError
		if errors.As(err, &dnsErr) && dnsErr.IsNotFound {
			return nil, fmt.Errorf("%w: %w: %w", ErrDNS, ErrDNSNotFound, err)
		}
		return nil, fmt.Errorf("%w: %w", ErrDNS, err)
	}
	if len(addresses) == 0 {
		return nil, fmt.Errorf("%w: %w", ErrDNS, ErrDNSNotFound)
	}
	for _, ip := range addresses {
		if !public(ip) {
			return nil, ErrBlockedAddress
		}
	}
	return addresses, nil
}

// Dial re-resolves each time and connects directly to an inspected IP, avoiding DNS rebinding.
func (p *Policy) Dial(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	// An exception permits only the configured host and port; Validate checks the complete URL.
	if raw, ok := ctx.Value(urlKey{}).(string); ok && p.Exceptions[raw] {
		u, _ := url.Parse(raw)
		if u != nil && strings.EqualFold(u.Hostname(), host) && effectivePort(u) == port {
			return (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, network, addr)
		}
	}
	addresses, err := p.resolve(ctx, host)
	if err != nil {
		return nil, err
	}
	if port != "443" {
		return nil, ErrInvalidAddress
	}
	// Keep resolver order within each family while preferring IPv4 on IPv4-only stands.
	ordered := make([]netip.Addr, 0, len(addresses))
	for _, ip := range addresses {
		if ip.Unmap().Is4() {
			ordered = append(ordered, ip.Unmap())
		}
	}
	for _, ip := range addresses {
		if !ip.Unmap().Is4() {
			ordered = append(ordered, ip)
		}
	}
	dial := p.dial
	if dial == nil {
		dial = (&net.Dialer{Timeout: 2 * time.Second}).DialContext
	}
	var last error
	for _, ip := range ordered {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c, e := dial(ctx, network, net.JoinHostPort(ip.String(), port))
		if e == nil {
			return c, nil
		}
		last = e
	}
	return nil, fmt.Errorf("receiver connection failed: %w", last)
}

func effectivePort(u *url.URL) string {
	if u.Port() != "" {
		return u.Port()
	}
	if u.Scheme == "https" {
		return "443"
	}
	return "80"
}

type urlKey struct{}

func WithURL(ctx context.Context, raw string) context.Context {
	return context.WithValue(ctx, urlKey{}, raw)
}
