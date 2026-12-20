package main

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"webhook-service/internal/delivery"
)

type config struct {
	Addr            string
	MetricsAddr     string
	DatabaseURL     string
	KafkaBrokers    []string
	DeliveryURLs    []string
	DeliveryPolicy  delivery.Policy
	DeliveryWorkers int
	DeliveryPoolMax int
	APIPoolMax      int
	DeliveryLease   time.Duration
	DeliveryPerURL  int
	Retention       time.Duration
	CleanupInterval time.Duration
	CleanupBatch    int
	StartupDBWait   time.Duration
}

// configFromEnv validates the listener before the service starts.
func configFromEnv() (config, error) {
	addr, present := os.LookupEnv("WEBHOOK_ADDR")
	if !present {
		addr = ":5700"
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || strings.ContainsAny(host, " \t\r\n/") {
		return config{}, fmt.Errorf("WEBHOOK_ADDR: expected host:port, for example :5700")
	}
	n, err := strconv.Atoi(port)
	if err != nil || strings.Trim(port, "0123456789") != "" || n < 1 || n > 65535 {
		return config{}, fmt.Errorf("WEBHOOK_ADDR: port must be a number between 1 and 65535")
	}
	metricsAddr, present := os.LookupEnv("WEBHOOK_METRICS_ADDR")
	if !present {
		metricsAddr = ":5701"
	}
	metricsHost, metricsPort, err := net.SplitHostPort(metricsAddr)
	if err != nil || strings.ContainsAny(metricsHost, " \t\r\n/") {
		return config{}, fmt.Errorf("WEBHOOK_METRICS_ADDR: expected host:port")
	}
	metricsNum, err := strconv.Atoi(metricsPort)
	if err != nil || strings.Trim(metricsPort, "0123456789") != "" || metricsNum < 1 || metricsNum > 65535 {
		return config{}, fmt.Errorf("WEBHOOK_METRICS_ADDR: invalid port")
	}
	databaseURL := os.Getenv("WEBHOOK_DATABASE_URL")
	if databaseURL == "" {
		return config{}, fmt.Errorf("WEBHOOK_DATABASE_URL is required")
	}
	if _, err := pgx.ParseConfig(databaseURL); err != nil {
		return config{}, fmt.Errorf("WEBHOOK_DATABASE_URL is invalid")
	}
	brokers := os.Getenv("WEBHOOK_KAFKA_BROKERS")
	if brokers == "" {
		brokers = "localhost:9092"
	}
	var kafkaBrokers []string
	for _, broker := range strings.Split(brokers, ",") {
		broker = strings.TrimSpace(broker)
		if _, _, err := net.SplitHostPort(broker); err != nil {
			return config{}, fmt.Errorf("WEBHOOK_KAFKA_BROKERS: invalid broker address")
		}
		kafkaBrokers = append(kafkaBrokers, broker)
	}
	var deliveryURLs []string
	if allowed := strings.TrimSpace(os.Getenv("WEBHOOK_DELIVERY_URLS")); allowed != "" {
		for _, raw := range strings.Split(allowed, ",") {
			raw = strings.TrimSpace(raw)
			u, err := url.Parse(raw)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.Fragment != "" {
				return config{}, fmt.Errorf("WEBHOOK_DELIVERY_URLS: invalid receiver URL")
			}
			deliveryURLs = append(deliveryURLs, raw)
		}
	}
	policy, err := delivery.PolicyFromEnv(os.Getenv)
	if err != nil {
		return config{}, err
	}
	workers, err := positiveEnv("WEBHOOK_DELIVERY_WORKERS", 4, 128)
	if err != nil {
		return config{}, err
	}
	poolMax, err := positiveEnv("WEBHOOK_DELIVERY_DB_MAX_CONNS", min(workers, 16), workers)
	if err != nil {
		return config{}, err
	}
	if err := delivery.ValidatePoolConfig(databaseURL, workers, poolMax); err != nil {
		return config{}, fmt.Errorf("invalid webhook delivery pool configuration")
	}
	apiPoolMax, err := positiveEnv("WEBHOOK_API_DB_MAX_CONNS", 4, 32)
	if err != nil {
		return config{}, err
	}
	perURL, err := positiveEnv("WEBHOOK_DELIVERY_PER_URL", 1, 128)
	if err != nil {
		return config{}, err
	}
	lease := 30 * time.Second
	if raw, ok := os.LookupEnv("WEBHOOK_DELIVERY_LEASE"); ok {
		lease, err = time.ParseDuration(raw)
		if err != nil || lease < 15*time.Second || lease > 24*time.Hour {
			return config{}, fmt.Errorf("WEBHOOK_DELIVERY_LEASE must be between 15s and 24h")
		}
	}
	retention, err := durationEnv("WEBHOOK_DELIVERED_RETENTION", 30*24*time.Hour, 24*time.Hour)
	if err != nil {
		return config{}, err
	}
	interval, err := durationEnv("WEBHOOK_CLEANUP_INTERVAL", time.Hour, time.Minute)
	if err != nil {
		return config{}, err
	}
	batch, err := positiveEnv("WEBHOOK_CLEANUP_BATCH_SIZE", 500, 10000)
	if err != nil {
		return config{}, err
	}
	// 0 keeps the old fail-fast start. The 2m cap is kept below the 150 s startupProbe in
	// deploy/k8s/webhook-service.yaml; raising one means raising the other, or the probe kills the wait.
	startupWait := time.Minute
	if raw, ok := os.LookupEnv("WEBHOOK_STARTUP_DB_WAIT"); ok {
		startupWait, err = time.ParseDuration(raw)
		if err != nil || startupWait < 0 || startupWait > 2*time.Minute {
			return config{}, fmt.Errorf("WEBHOOK_STARTUP_DB_WAIT must be between 0s and 2m")
		}
	}
	return config{Addr: addr, MetricsAddr: metricsAddr, DatabaseURL: databaseURL, KafkaBrokers: kafkaBrokers, DeliveryURLs: deliveryURLs, DeliveryPolicy: policy, DeliveryWorkers: workers, DeliveryPoolMax: poolMax, APIPoolMax: apiPoolMax, DeliveryLease: lease, DeliveryPerURL: perURL, Retention: retention, CleanupInterval: interval, CleanupBatch: batch, StartupDBWait: startupWait}, nil
}

func durationEnv(name string, fallback, minimum time.Duration) (time.Duration, error) {
	raw, ok := os.LookupEnv(name)
	if !ok {
		return fallback, nil
	}
	value, err := time.ParseDuration(raw)
	if err != nil || value < minimum || value > 10*365*24*time.Hour {
		return 0, fmt.Errorf("%s must be between %s and 87600h", name, minimum)
	}
	return value, nil
}

func positiveEnv(name string, fallback, max int) (int, error) {
	raw, ok := os.LookupEnv(name)
	if !ok {
		return fallback, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > max {
		return 0, fmt.Errorf("%s must be between 1 and %d", name, max)
	}
	return n, nil
}
