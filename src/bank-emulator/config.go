package main

import (
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

// MerchantRange is an inclusive range of merchant ids; an empty range has From 0 and matches none.
type MerchantRange struct {
	From int64
	To   int64
}

func (r MerchantRange) Contains(id int64) bool {
	return r.From != 0 && r.From <= id && id <= r.To
}

// Config comes from environment variables, so the same binary can play a fast and reliable bank
// or a slow and flaky one without code changes.
type Config struct {
	Addr             string        // BANK_ADDR: where to listen
	Latency          time.Duration // BANK_LATENCY_MS: how long a normal authorization takes
	Jitter           time.Duration // BANK_JITTER_MS: up to this much is added at random
	DeclinePercent   int           // BANK_DECLINE_PERCENT: share of payments the bank declines
	ErrorPercent     int           // BANK_ERROR_PERCENT: requests that fail with 500 before anything is decided
	SlowPercent      int           // BANK_SLOW_PERCENT: requests that are decided and stored, but answered late
	SlowDelay        time.Duration // BANK_SLOW_MS: how late such an answer comes
	ErrorMerchant    int64         // BANK_ERROR_MERCHANT: a merchant whose every authorization fails with 500; 0: none
	DeclineMerchants MerchantRange // BANK_DECLINE_MERCHANTS: FROM-TO range always declined for smoke; empty: none
}

func configFromEnv() (Config, error) {
	var errs []error
	millis := func(name string, def int) time.Duration {
		v, err := envInt(name, def, 0, 600_000)
		errs = append(errs, err)
		return time.Duration(v) * time.Millisecond
	}
	percent := func(name string, def int) int {
		v, err := envInt(name, def, 0, 100)
		errs = append(errs, err)
		return v
	}
	merchant := func(name string) int64 {
		v, err := envInt(name, 0, 0, math.MaxInt)
		errs = append(errs, err)
		return int64(v)
	}

	declineMerchants, rangeErr := parseMerchantRange("BANK_DECLINE_MERCHANTS", os.Getenv("BANK_DECLINE_MERCHANTS"))
	errs = append(errs, rangeErr)

	cfg := Config{
		Addr:             envString("BANK_ADDR", ":5300"),
		Latency:          millis("BANK_LATENCY_MS", 50),
		Jitter:           millis("BANK_JITTER_MS", 20),
		DeclinePercent:   percent("BANK_DECLINE_PERCENT", 2),
		ErrorPercent:     percent("BANK_ERROR_PERCENT", 0),
		SlowPercent:      percent("BANK_SLOW_PERCENT", 0),
		SlowDelay:        millis("BANK_SLOW_MS", 5000),
		ErrorMerchant:    merchant("BANK_ERROR_MERCHANT"),
		DeclineMerchants: declineMerchants,
	}
	// errors.Join drops nil errors and returns nil when nothing went wrong.
	return cfg, errors.Join(errs...)
}

func parseMerchantRange(name, raw string) (MerchantRange, error) {
	if raw == "" {
		return MerchantRange{}, nil
	}
	fromRaw, toRaw, ok := strings.Cut(raw, "-")
	if !ok {
		return MerchantRange{}, fmt.Errorf("%s=%q: want FROM-TO with positive merchant ids, for example 980000000-980099999", name, raw)
	}
	from, err := strconv.ParseInt(fromRaw, 10, 64)
	if err != nil || from <= 0 {
		return MerchantRange{}, fmt.Errorf("%s=%q: want FROM-TO with positive merchant ids, for example 980000000-980099999", name, raw)
	}
	to, err := strconv.ParseInt(toRaw, 10, 64)
	if err != nil || to < from {
		return MerchantRange{}, fmt.Errorf("%s=%q: want FROM-TO with FROM not above TO", name, raw)
	}
	return MerchantRange{From: from, To: to}, nil
}

func envString(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func envInt(name string, def, lo, hi int) (int, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return def, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < lo || v > hi {
		return def, fmt.Errorf("%s=%q: want a whole number from %d to %d", name, raw, lo, hi)
	}
	return v, nil
}
