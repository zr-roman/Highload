package address

import (
	"context"
	"errors"
	"net/netip"
	"testing"
)

type errorResolver struct{ err error }

func (r errorResolver) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return nil, r.err
}

func TestAddressErrorCategories(t *testing.T) {
	p := New(nil)
	if err := p.Validate(context.Background(), "http://127.0.0.1/"); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("blocked: %v", err)
	}
	if err := p.Validate(context.Background(), "file:///tmp/x"); !errors.Is(err, ErrInvalidAddress) {
		t.Fatalf("invalid: %v", err)
	}
	p.Resolver = errorResolver{context.DeadlineExceeded}
	if err := p.Validate(context.Background(), "http://receiver.example/"); !errors.Is(err, ErrDNS) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("DNS timeout cause lost: %v", err)
	}
}

type fakeResolver struct {
	answers [][]netip.Addr
	calls   int
}

func (r *fakeResolver) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	i := r.calls
	r.calls++
	if i >= len(r.answers) {
		i = len(r.answers) - 1
	}
	return r.answers[i], nil
}

func TestRejectInternalAndReserved(t *testing.T) {
	p := New(nil)
	ctx := context.Background()
	for _, raw := range []string{"http://127.0.0.1/", "http://169.254.169.254/", "http://10.2.3.4/", "http://100.64.0.1/", "http://[::1]/", "http://[::ffff:127.0.0.1]/", "http://user:pass@8.8.8.8/", "file:///tmp/x", "http://8.8.8.8:99999/"} {
		if err := p.Validate(ctx, raw); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
	if err := p.Validate(ctx, "https://8.8.8.8/webhook"); err != nil {
		t.Fatal(err)
	}
}

func TestDNSRebindingBlockedAtDial(t *testing.T) {
	r := &fakeResolver{answers: [][]netip.Addr{{netip.MustParseAddr("8.8.8.8")}, {netip.MustParseAddr("169.254.169.254")}}}
	p := &Policy{Exceptions: map[string]bool{}, Resolver: r}
	ctx := context.Background()
	if err := p.Validate(ctx, "http://receiver.example/webhook"); err != nil {
		t.Fatal(err)
	}
	if c, err := p.Dial(ctx, "tcp", "receiver.example:80"); err == nil {
		_ = c.Close()
		t.Fatal("rebound address accepted")
	}
}

func TestExceptionIsExactURL(t *testing.T) {
	p := New([]string{"http://webhook-sink:5600/webhook"})
	p.Resolver = &fakeResolver{answers: [][]netip.Addr{{netip.MustParseAddr("10.0.0.1")}}}
	if err := p.Validate(context.Background(), "http://webhook-sink:5600/webhook"); err != nil {
		t.Fatal(err)
	}
	if err := p.Validate(context.Background(), "http://webhook-sink:5600/admin"); err == nil {
		t.Fatal("accepted another path")
	}
	if c, err := p.Dial(context.Background(), "tcp", "webhook-sink:5600"); err == nil {
		_ = c.Close()
		t.Fatal("exception without matching URL context")
	}
}
