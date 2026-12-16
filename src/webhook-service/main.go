// Command webhook-service is the foundation of the webhook delivery service.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"webhook-service/internal/address"
	"webhook-service/internal/apiresponse"
	"webhook-service/internal/clock"
	"webhook-service/internal/database"
	"webhook-service/internal/delivery"
	"webhook-service/internal/inbox"
	"webhook-service/internal/metrics"
	"webhook-service/internal/retention"
	"webhook-service/internal/subscriptions"
)

// application owns dependencies for future delivery and retry logic.
type application struct {
	clock         clock.Clock
	addressPolicy *address.Policy
	apiPool       *pgxpool.Pool
	readiness     *readiness
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	cfg, err := configFromEnv()
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	migrationCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	err = database.Apply(migrationCtx, cfg.DatabaseURL)
	cancel()
	if err != nil {
		logger.Error("webhook schema initialization failed", "error", err)
		os.Exit(1)
	}
	logger.Info("webhook database schema is ready")
	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		logger.Error("invalid API database pool configuration")
		os.Exit(1)
	}
	poolCfg.MaxConns = int32(cfg.APIPoolMax)
	if poolCfg.MinConns > poolCfg.MaxConns || poolCfg.MinIdleConns > poolCfg.MaxConns {
		logger.Error("invalid API database pool limits")
		os.Exit(1)
	}
	apiPool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		logger.Error("API database pool failed", "error", err)
		os.Exit(1)
	}
	defer apiPool.Close()
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.KafkaBrokers...), kgo.ConsumerGroup("webhooks"), kgo.ConsumeTopics("payments.captured", "payments.finalized"), kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.BlockRebalanceOnPoll())
	if err != nil {
		logger.Error("invalid Kafka configuration", "error", err)
		os.Exit(1)
	}
	defer client.Close()
	workCtx, cancelWork := context.WithCancel(ctx)
	defer cancelWork()
	cleanupDone := make(chan struct{})
	go func() {
		defer close(cleanupDone)
		retention.Run(workCtx, cfg.DatabaseURL, cfg.Retention, cfg.CleanupInterval, cfg.CleanupBatch, logger)
	}()
	metricsListener, err := net.Listen("tcp", cfg.MetricsAddr)
	if err != nil {
		logger.Error("metrics listener failed", "error", err)
		os.Exit(1)
	}
	metricsDone := make(chan error, 1)
	go func() {
		err := serve(workCtx, &http.Server{Handler: metrics.Default.Handler(apiPool), ReadHeaderTimeout: 5 * time.Second}, metricsListener, logger)
		metricsDone <- err
		if err != nil {
			cancelWork()
		}
	}()
	consumerDone := make(chan error, 1)
	consumerState := &consumerHealth{}
	go func() {
		defer consumerState.stop()
		err := inbox.RunWithHeartbeat(workCtx, client, cfg.DatabaseURL, consumerState.heartbeat)
		consumerDone <- err
		if err != nil {
			cancelWork()
		}
	}()
	addressPolicy := address.New(cfg.DeliveryURLs)
	app := &application{clock: clock.System{}, addressPolicy: addressPolicy, apiPool: apiPool, readiness: &readiness{consumer: consumerState, databasePing: apiPool.Ping, kafkaPing: client.Ping, work: workCtx}}
	var deliveryDone chan struct{}
	{
		deliveryDone = make(chan struct{})
		runner := &delivery.Runner{DatabaseURL: cfg.DatabaseURL, Workers: cfg.DeliveryWorkers, PoolMaxConns: cfg.DeliveryPoolMax, Lease: cfg.DeliveryLease, PerURL: cfg.DeliveryPerURL, Clock: app.clock, Logger: logger, Client: delivery.NewSecureClient(addressPolicy), Policy: cfg.DeliveryPolicy, AddressPolicy: addressPolicy}
		go func() { runner.Run(workCtx); close(deliveryDone) }()
	}
	if err := app.run(workCtx, cfg, logger); err != nil {
		logger.Error("webhook service failed", "error", err)
		os.Exit(1)
	}
	cancelWork()
	<-cleanupDone
	if deliveryDone != nil {
		<-deliveryDone
	}
	if err := <-metricsDone; err != nil {
		logger.Error("metrics server failed", "error", err)
		os.Exit(1)
	}
	if err := <-consumerDone; err != nil {
		logger.Error("webhook consumer failed", "error", err)
		os.Exit(1)
	}
}

func handler() http.Handler {
	return handlerWithPolicy(nil, address.New(nil))
}

func handlerWithPolicy(pool *pgxpool.Pool, policy *address.Policy, checks ...*readiness) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte("ok"))
	})
	var ready *readiness
	if len(checks) > 0 {
		ready = checks[0]
	}
	mux.HandleFunc("GET /readyz", ready.serveHTTP)
	delivery.RegisterAPI(mux, pool)
	subscriptions.Register(mux, pool, policy)
	return apiresponse.Routes(mux)
}

func (app *application) run(ctx context.Context, cfg config, logger *slog.Logger) error {
	listener, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: handlerWithPolicy(app.apiPool, app.addressPolicy, app.readiness), ReadHeaderTimeout: 5 * time.Second}
	return serve(ctx, server, listener, logger)
}

func serve(ctx context.Context, server *http.Server, listener net.Listener, logger *slog.Logger) error {
	errs := make(chan error, 1)
	go func() { errs <- server.Serve(listener) }()
	logger.Info("webhook service is listening", "addr", listener.Addr().String())

	select {
	case err := <-errs:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		logger.Info("shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
			return err
		}
		if err := <-errs; err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
