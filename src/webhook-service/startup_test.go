package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"webhook-service/internal/database"
)

var quietLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// pgx keeps the cause inside ConnectError unexported, so the tests join the two errors with %w the way
// errors.As sees them in a real failure.
func connectFailure() error {
	return fmt.Errorf("connect to webhook database: %w: %w", &pgconn.ConnectError{}, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED})
}

// The DNS failure is built by hand: a real lookup of an unknown name took 22 s on Windows (20.12.2026), and
// connect_timeout does not bound it.
func dnsFailure() error {
	return fmt.Errorf("connect to webhook database: %w: %w", &pgconn.ConnectError{}, &net.DNSError{Err: "server misbehaving", Name: "pg-rw", IsTemporary: true})
}

func serverAnswer(code string) error {
	return fmt.Errorf("connect to webhook database: %w: %w", &pgconn.ConnectError{}, &pgconn.PgError{Severity: "FATAL", Code: code})
}

// recordWaits returns at once and remembers the delays, so the schedule is checked without sleeping.
func recordWaits(delays *[]time.Duration) func(context.Context, time.Duration) error {
	return func(_ context.Context, d time.Duration) error {
		*delays = append(*delays, d)
		return nil
	}
}

func Test_Database_That_Comes_Up_Later_Lets_The_Service_Start(t *testing.T) {
	calls := 0
	var delays []time.Duration
	err := applySchemaWithRetry(context.Background(), func(context.Context) error {
		calls++
		if calls < 7 {
			return connectFailure()
		}
		return nil
	}, recordWaits(&delays), time.Minute, quietLogger)
	if err != nil || calls != 7 {
		t.Fatalf("err=%v calls=%d, want success on the 7th attempt", err, calls)
	}
	want := []time.Duration{1, 2, 4, 8, 10, 10}
	for i := range want {
		want[i] *= time.Second
	}
	if !reflect.DeepEqual(delays, want) {
		t.Fatalf("delays = %v, want %v", delays, want)
	}
}

func Test_Hanging_Attempts_Do_Not_Stretch_The_Start_Past_The_Limit(t *testing.T) {
	const limit = 300 * time.Millisecond
	start := time.Now()
	err := applySchemaWithRetry(context.Background(), func(ctx context.Context) error {
		<-ctx.Done() // a connect that never gets an answer, cut only by the context
		return fmt.Errorf("connect to webhook database: %w: %w", &pgconn.ConnectError{}, &net.OpError{Op: "dial", Net: "tcp", Err: ctx.Err()})
	}, sleepContext, limit, quietLogger)
	elapsed := time.Since(start)
	var connectErr *pgconn.ConnectError
	if !errors.As(err, &connectErr) {
		t.Fatalf("err = %v, want the last connect error kept for the log", err)
	}
	if elapsed > limit+200*time.Millisecond {
		t.Fatalf("start took %v, limit %v", elapsed, limit)
	}
}

func Test_Wrong_Password_And_Missing_Database_Stop_At_Once(t *testing.T) {
	for _, code := range []string{"28P01", "3D000", "28000"} {
		calls := 0
		var delays []time.Duration
		err := applySchemaWithRetry(context.Background(), func(context.Context) error { calls++; return serverAnswer(code) }, recordWaits(&delays), time.Minute, quietLogger)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != code || calls != 1 || len(delays) != 0 {
			t.Errorf("%s: err=%v calls=%d delays=%v, want one attempt and the server error", code, err, calls, delays)
		}
	}
}

func Test_Database_Still_Starting_Up_Is_Retried(t *testing.T) {
	calls := 0
	var delays []time.Duration
	err := applySchemaWithRetry(context.Background(), func(context.Context) error {
		calls++
		if calls == 1 {
			return serverAnswer(cannotConnectNow)
		}
		return nil
	}, recordWaits(&delays), time.Minute, quietLogger)
	if err != nil || calls != 2 {
		t.Fatalf("err=%v calls=%d, want a retry after 57P03", err, calls)
	}
}

func Test_Failed_Migration_Is_Not_Retried(t *testing.T) {
	calls := 0
	var delays []time.Duration
	broken := errors.New("apply webhook migration 6: syntax error")
	err := applySchemaWithRetry(context.Background(), func(context.Context) error { calls++; return broken }, recordWaits(&delays), time.Minute, quietLogger)
	if !errors.Is(err, broken) || calls != 1 || len(delays) != 0 {
		t.Fatalf("err=%v calls=%d delays=%v, want one attempt and no waiting", err, calls, delays)
	}
}

func Test_Zero_Wait_Keeps_The_Old_Fail_Fast_Start(t *testing.T) {
	calls := 0
	err := applySchemaWithRetry(context.Background(), func(context.Context) error { calls++; return connectFailure() }, sleepContext, 0, quietLogger)
	if err == nil || calls != 1 {
		t.Fatalf("err=%v calls=%d, want one failed attempt", err, calls)
	}
}

func Test_Stop_Signal_Ends_The_Wait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := applySchemaWithRetry(ctx, func(context.Context) error { return connectFailure() }, sleepContext, time.Minute, quietLogger)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

func Test_Startup_Wait_Outside_0s_To_2m_Stops_The_Service(t *testing.T) {
	t.Setenv("WEBHOOK_DATABASE_URL", "postgres://localhost:5433/webhooks")
	for _, raw := range []string{"-1s", "121s", "soon"} {
		t.Setenv("WEBHOOK_STARTUP_DB_WAIT", raw)
		if _, err := configFromEnv(); err == nil {
			t.Errorf("WEBHOOK_STARTUP_DB_WAIT=%q accepted", raw)
		}
	}
	t.Setenv("WEBHOOK_STARTUP_DB_WAIT", "0s")
	if cfg, err := configFromEnv(); err != nil || cfg.StartupDBWait != 0 {
		t.Fatalf("0s: cfg=%v err=%v, want fail-fast start allowed", cfg.StartupDBWait, err)
	}
}

func Test_Database_Name_Not_Resolving_Yet_Is_Retried(t *testing.T) {
	calls := 0
	var delays []time.Duration
	err := applySchemaWithRetry(context.Background(), func(context.Context) error {
		calls++
		if calls == 1 {
			return dnsFailure()
		}
		return nil
	}, recordWaits(&delays), time.Minute, quietLogger)
	if err != nil || calls != 2 {
		t.Fatalf("err=%v calls=%d, want a retry after a DNS error", err, calls)
	}
}

// The checks below run the real pgx driver, so they test how it wraps errors, not how the test assumes it does.
func Test_Refused_Connection_From_The_Driver_Is_Temporary(t *testing.T) {
	err := database.Apply(context.Background(), "postgres://app@127.0.0.1:1/webhooks?connect_timeout=2&sslmode=disable")
	if !temporaryConnectError(err) {
		t.Fatalf("err = %v, want a temporary connect error", err)
	}
}

func Test_Untrusted_Certificate_Stops_At_Once(t *testing.T) {
	addr := fakeTLSPostgres(t, true)
	err := database.Apply(context.Background(), "postgres://app@"+addr+"/webhooks?connect_timeout=2&sslmode=verify-full")
	var certErr *tls.CertificateVerificationError
	if !errors.As(err, &certErr) {
		t.Fatalf("err = %v, want a certificate verification error", err)
	}
	if temporaryConnectError(err) {
		t.Fatalf("certificate error %v counted as temporary", err)
	}
}

func Test_Server_Refusing_TLS_Stops_At_Once(t *testing.T) {
	addr := fakeTLSPostgres(t, false)
	err := database.Apply(context.Background(), "postgres://app@"+addr+"/webhooks?connect_timeout=2&sslmode=require")
	if err == nil || !strings.Contains(err.Error(), "server refused TLS") {
		t.Fatalf("err = %v, want the TLS refusal", err)
	}
	if temporaryConnectError(err) {
		t.Fatalf("TLS refusal %v counted as temporary", err)
	}
}

// fakeTLSPostgres answers the PostgreSQL SSLRequest: with acceptTLS it starts TLS with a self-signed
// certificate the client does not trust, otherwise it replies 'N' (no TLS), as a server without ssl does.
func fakeTLSPostgres(t *testing.T, acceptTLS bool) string {
	t.Helper()
	self := httptest.NewTLSServer(nil) // only to borrow its self-signed certificate for 127.0.0.1
	certificates := self.TLS.Certificates
	self.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer func() { _ = conn.Close() }()
				sslRequest := make([]byte, 8)
				if _, err := io.ReadFull(conn, sslRequest); err != nil {
					return
				}
				if !acceptTLS {
					_, _ = conn.Write([]byte("N"))
					return
				}
				if _, err := conn.Write([]byte("S")); err != nil {
					return
				}
				_ = tls.Server(conn, &tls.Config{Certificates: certificates}).Handshake()
			}(conn)
		}
	}()
	return listener.Addr().String()
}
