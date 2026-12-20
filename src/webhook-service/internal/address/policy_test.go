package address

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"reflect"
	"testing"
	"time"
)

type errorResolver struct{ err error }

func (r errorResolver) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return nil, r.err
}

func Test_Dial_Prefers_IPv4_And_Tries_Next_Address(t *testing.T) {
	p := New(nil)
	p.Resolver = &fakeResolver{answers: [][]netip.Addr{{netip.MustParseAddr("2606:4700:4700::1111"), netip.MustParseAddr("8.8.8.8"), netip.MustParseAddr("1.1.1.1")}}}
	var calls []string
	p.dial = func(_ context.Context, _, addr string) (net.Conn, error) {
		calls = append(calls, addr)
		if len(calls) == 1 {
			return nil, errors.New("unreachable")
		}
		client, server := net.Pipe()
		_ = server.Close()
		return client, nil
	}
	c, err := p.Dial(context.Background(), "tcp", "receiver.example:443")
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	if !reflect.DeepEqual(calls, []string{"8.8.8.8:443", "1.1.1.1:443"}) {
		t.Fatalf("unexpected attempts: %v", calls)
	}
}

func Test_Dial_Respects_Overall_Deadline(t *testing.T) {
	p := New(nil)
	p.Resolver = &fakeResolver{answers: [][]netip.Addr{{netip.MustParseAddr("8.8.8.8"), netip.MustParseAddr("1.1.1.1")}}}
	calls := 0
	p.dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
		calls++
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := p.Dial(ctx, "tcp", "receiver.example:443")
	if !errors.Is(err, context.DeadlineExceeded) || calls != 1 {
		t.Fatalf("deadline: err=%v calls=%d", err, calls)
	}
}

func Test_Dial_Falls_Back_To_IPv6(t *testing.T) {
	p := New(nil)
	p.Resolver = &fakeResolver{answers: [][]netip.Addr{{netip.MustParseAddr("2606:4700:4700::1111"), netip.MustParseAddr("8.8.8.8")}}}
	var calls []string
	p.dial = func(_ context.Context, _, addr string) (net.Conn, error) {
		calls = append(calls, addr)
		if len(calls) == 1 {
			return nil, errors.New("IPv4 unreachable")
		}
		client, server := net.Pipe()
		_ = server.Close()
		return client, nil
	}
	c, err := p.Dial(context.Background(), "tcp", "receiver.example:443")
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	if !reflect.DeepEqual(calls, []string{"8.8.8.8:443", "[2606:4700:4700::1111]:443"}) {
		t.Fatalf("unexpected attempts: %v", calls)
	}
}

func Test_Dial_Rejects_Mixed_Public_And_Private_Answers(t *testing.T) {
	p := New(nil)
	p.Resolver = &fakeResolver{answers: [][]netip.Addr{{netip.MustParseAddr("8.8.8.8"), netip.MustParseAddr("::1")}}}
	p.dial = func(context.Context, string, string) (net.Conn, error) {
		t.Fatal("unexpected connection")
		return nil, nil
	}
	if _, err := p.Dial(context.Background(), "tcp", "receiver.example:443"); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("got %v", err)
	}
}

func Test_DNS_Not_Found_Is_Told_Apart_From_Temporary_Failures(t *testing.T) {
	const receiver = "https://receiver.example/webhook"
	cases := []struct {
		name     string
		resolver Resolver
		notFound bool
	}{
		{"name does not exist", errorResolver{&net.DNSError{Err: "no such host", IsNotFound: true}}, true},
		{"name has no addresses", &fakeResolver{answers: [][]netip.Addr{{}}}, true},
		{"temporary failure", errorResolver{&net.DNSError{Err: "server misbehaving", IsTemporary: true}}, false},
		{"resolver timeout", errorResolver{&net.DNSError{Err: "i/o timeout", IsTimeout: true}}, false},
		{"context deadline", errorResolver{context.DeadlineExceeded}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := New(nil)
			p.Resolver = c.resolver
			err := p.Validate(context.Background(), receiver)
			if !errors.Is(err, ErrDNS) {
				t.Fatalf("every resolution failure must stay ErrDNS: %v", err)
			}
			if got := errors.Is(err, ErrDNSNotFound); got != c.notFound {
				t.Fatalf("ErrDNSNotFound = %v, want %v (%v)", got, c.notFound, err)
			}
		})
	}
}

func TestAddressErrorCategories(t *testing.T) {
	p := New(nil)
	if err := p.Validate(context.Background(), "https://127.0.0.1/"); !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("blocked: %v", err)
	}
	if err := p.Validate(context.Background(), "file:///tmp/x"); !errors.Is(err, ErrInvalidAddress) {
		t.Fatalf("invalid: %v", err)
	}
	p.Resolver = errorResolver{context.DeadlineExceeded}
	if err := p.Validate(context.Background(), "https://receiver.example/"); !errors.Is(err, ErrDNS) || !errors.Is(err, context.DeadlineExceeded) {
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
	for _, raw := range []string{"https://127.0.0.1/", "https://169.254.169.254/", "https://10.2.3.4/", "https://100.64.0.1/", "https://[::1]/", "https://[::ffff:127.0.0.1]/", "https://user:pass@8.8.8.8/", "file:///tmp/x", "https://8.8.8.8:99999/"} {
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
	if err := p.Validate(ctx, "https://receiver.example/webhook"); err != nil {
		t.Fatal(err)
	}
	if c, err := p.Dial(ctx, "tcp", "receiver.example:443"); err == nil {
		_ = c.Close()
		t.Fatal("rebound address accepted")
	}
}

func Test_HTTPS_Required_Except_Exact_Trusted_URL(t *testing.T) {
	ctx := context.Background()
	p := New([]string{"http://webhook-sink:5600/webhook"})
	p.Resolver = &fakeResolver{answers: [][]netip.Addr{{netip.MustParseAddr("8.8.8.8")}}}
	for _, raw := range []string{"http://8.8.8.8/webhook", "https://8.8.8.8:8443/webhook", "http://receiver.example/webhook", "http://webhook-sink:5600/other", "http://webhook-sink:5600/webhook?different=1"} {
		if err := p.Validate(ctx, raw); !errors.Is(err, ErrInvalidAddress) {
			t.Errorf("expected HTTPS requirement for %s: %v", raw, err)
		}
	}
	for _, raw := range []string{"https://8.8.8.8/webhook", "https://receiver.example:443/webhook", "http://webhook-sink:5600/webhook"} {
		if err := p.Validate(ctx, raw); err != nil {
			t.Errorf("expected accepted %s: %v", raw, err)
		}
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
