package main

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

type config struct {
	Addr        string
	DatabaseURL string
}

// configFromEnv validates the listener before the service starts.
func configFromEnv() (config, error) {
	addr, present := os.LookupEnv("WEBHOOK_ADDR")
	if !present {
		addr = ":5500"
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || strings.ContainsAny(host, " \t\r\n/") {
		return config{}, fmt.Errorf("WEBHOOK_ADDR: expected host:port, for example :5500")
	}
	n, err := strconv.Atoi(port)
	if err != nil || strings.Trim(port, "0123456789") != "" || n < 1 || n > 65535 {
		return config{}, fmt.Errorf("WEBHOOK_ADDR: port must be a number between 1 and 65535")
	}
	databaseURL := os.Getenv("WEBHOOK_DATABASE_URL")
	if databaseURL == "" {
		return config{}, fmt.Errorf("WEBHOOK_DATABASE_URL is required")
	}
	if _, err := pgx.ParseConfig(databaseURL); err != nil {
		return config{}, fmt.Errorf("WEBHOOK_DATABASE_URL is invalid")
	}
	return config{Addr: addr, DatabaseURL: databaseURL}, nil
}
