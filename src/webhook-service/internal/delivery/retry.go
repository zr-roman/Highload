package delivery

import (
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type Policy struct {
	Schedule         []time.Duration
	Jitter           float64
	RetryAfterMax    time.Duration
	BreakerThreshold int
	BreakerPause     time.Duration
}

func DefaultPolicy() Policy {
	return Policy{[]time.Duration{time.Second, 5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute, time.Hour, 6 * time.Hour}, 0.2, time.Hour, 3, time.Minute}
}

func (p Policy) Validate() error {
	if len(p.Schedule) == 0 || len(p.Schedule) > 32 || math.IsNaN(p.Jitter) || p.Jitter < 0 || p.Jitter > 1 || p.RetryAfterMax <= 0 || p.BreakerThreshold < 1 || p.BreakerPause <= 0 {
		return fmt.Errorf("invalid webhook retry policy")
	}
	for _, d := range p.Schedule {
		if d <= 0 || d > 7*24*time.Hour {
			return fmt.Errorf("invalid retry interval")
		}
	}
	return nil
}

func PolicyFromEnv(get func(string) string) (Policy, error) {
	p := DefaultPolicy()
	if v := get("WEBHOOK_RETRY_INTERVALS"); v != "" {
		p.Schedule = nil
		for _, s := range strings.Split(v, ",") {
			d, err := time.ParseDuration(strings.TrimSpace(s))
			if err != nil {
				return p, fmt.Errorf("WEBHOOK_RETRY_INTERVALS: %w", err)
			}
			p.Schedule = append(p.Schedule, d)
		}
	}
	if v := get("WEBHOOK_RETRY_JITTER"); v != "" {
		n, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return p, fmt.Errorf("WEBHOOK_RETRY_JITTER: %w", err)
		}
		p.Jitter = n
	}
	if v := get("WEBHOOK_RETRY_AFTER_MAX"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return p, fmt.Errorf("WEBHOOK_RETRY_AFTER_MAX: %w", err)
		}
		p.RetryAfterMax = d
	}
	if v := get("WEBHOOK_BREAKER_THRESHOLD"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return p, fmt.Errorf("WEBHOOK_BREAKER_THRESHOLD: %w", err)
		}
		p.BreakerThreshold = n
	}
	if v := get("WEBHOOK_BREAKER_PAUSE"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return p, fmt.Errorf("WEBHOOK_BREAKER_PAUSE: %w", err)
		}
		p.BreakerPause = d
	}
	return p, p.Validate()
}

func (p Policy) next(now time.Time, failures int, retryAfter string, random float64) (time.Time, bool) {
	if failures > len(p.Schedule) {
		return time.Time{}, false
	}
	d := time.Duration(float64(p.Schedule[failures-1]) * (1 + p.Jitter*(2*random-1)))
	var wait time.Duration
	if n, err := strconv.ParseInt(strings.TrimSpace(retryAfter), 10, 64); err == nil && n >= 0 {
		if n > int64(p.RetryAfterMax/time.Second) {
			wait = p.RetryAfterMax
		} else {
			wait = time.Duration(n) * time.Second
		}
	} else if date, err := http.ParseTime(retryAfter); err == nil && date.After(now) {
		wait = date.Sub(now)
		if wait > p.RetryAfterMax {
			wait = p.RetryAfterMax
		}
	}
	if wait > d {
		d = wait
	}
	return now.Add(d), true
}

func randomJitter() float64 { return rand.Float64() }
