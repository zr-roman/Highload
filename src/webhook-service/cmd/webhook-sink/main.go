// Command webhook-sink is a test receiver, not a production merchant endpoint.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"webhook-service/internal/clock"
	"webhook-service/internal/sink"
)

func env(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok {
		return value
	}
	return fallback
}

func configFromEnv() (string, sink.Config, error) {
	addr := env("SINK_ADDR", ":5600")
	host, port, err := net.SplitHostPort(addr)
	if err != nil || strings.ContainsAny(host, " \t\r\n/") {
		return "", sink.Config{}, errors.New("SINK_ADDR must be host:port")
	}
	n, err := strconv.Atoi(port)
	if err != nil || strings.Trim(port, "0123456789") != "" || n < 1 || n > 65535 {
		return "", sink.Config{}, errors.New("SINK_ADDR port must be from 1 to 65535")
	}
	delay, err := time.ParseDuration(env("SINK_DELAY", "100ms"))
	if err != nil {
		return "", sink.Config{}, fmt.Errorf("invalid SINK_DELAY: %w", err)
	}
	status, err := strconv.Atoi(env("SINK_STATUS", "503"))
	if err != nil {
		return "", sink.Config{}, errors.New("SINK_STATUS must be a number")
	}
	every, err := strconv.Atoi(env("SINK_FAIL_EVERY", "2"))
	if err != nil {
		return "", sink.Config{}, errors.New("SINK_FAIL_EVERY must be a number")
	}
	allowTestSecrets, err := strconv.ParseBool(env("SINK_ALLOW_TEST_SECRETS", "false"))
	if err != nil {
		return "", sink.Config{}, errors.New("SINK_ALLOW_TEST_SECRETS must be true or false")
	}
	cfg := sink.Config{Secret: env("SINK_SECRET", ""), Mode: env("SINK_MODE", "normal"), Delay: delay,
		Status: status, RetryAfter: env("SINK_RETRY_AFTER", ""), FailEvery: every, AllowTestSecrets: allowTestSecrets}
	if err := cfg.Validate(); err != nil {
		return "", sink.Config{}, err
	}
	return addr, cfg, nil
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	addr, cfg, err := configFromEnv()
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	receiver, err := sink.New(cfg, clock.System{})
	if err != nil {
		logger.Error("invalid receiver configuration", "error", err)
		os.Exit(1)
	}
	server := &http.Server{Addr: addr, Handler: receiver.Handler(), ReadHeaderTimeout: 5 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	errs := make(chan error, 1)
	go func() { errs <- server.ListenAndServe() }()
	logger.Info("test webhook receiver is listening", "addr", addr, "mode", cfg.Mode)
	select {
	case err := <-errs:
		if !errors.Is(err, http.ErrServerClosed) {
			logger.Error("receiver failed", "error", err)
			os.Exit(1)
		}
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
			logger.Error("shutdown failed", "error", err)
			os.Exit(1)
		}
	}
}
