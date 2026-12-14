package delivery

import (
	"net/http"
	"testing"
	"time"
)

func TestRetryScheduleAndRetryAfter(t *testing.T) {
	p := DefaultPolicy()
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	for i, want := range p.Schedule {
		at, ok := p.next(now, i+1, "", 0.5)
		if !ok || at.Sub(now) != want {
			t.Fatalf("attempt %d: %v %v", i+1, at, ok)
		}
	}
	if _, ok := p.next(now, 8, "", 0.5); ok {
		t.Fatal("expected dead after eighth failure")
	}
	if at, _ := p.next(now, 1, "120", 0.5); at.Sub(now) != 2*time.Minute {
		t.Fatal(at)
	}
	if at, _ := p.next(now, 1, "999999999", 0.5); at.Sub(now) != time.Hour {
		t.Fatal(at)
	}
	if at, _ := p.next(now, 1, now.Add(30*time.Second).Format(http.TimeFormat), 0.5); at.Sub(now) != 30*time.Second {
		t.Fatal(at)
	}
	if at, _ := p.next(now, 7, "999999999", 0.5); at.Sub(now) != 6*time.Hour {
		t.Fatal(at)
	}
	if at, _ := p.next(now, 1, "", 0); at.Sub(now) != 800*time.Millisecond {
		t.Fatal(at)
	}
	if at, _ := p.next(now, 1, "", 1); at.Sub(now) != 1200*time.Millisecond {
		t.Fatal(at)
	}
}

func TestPolicyConfiguration(t *testing.T) {
	for _, v := range []string{"0s", "-1s", "garbage"} {
		_, err := PolicyFromEnv(func(k string) string {
			if k == "WEBHOOK_RETRY_INTERVALS" {
				return v
			}
			return ""
		})
		if err == nil {
			t.Fatalf("accepted %q", v)
		}
	}
	_, err := PolicyFromEnv(func(k string) string {
		if k == "WEBHOOK_RETRY_JITTER" {
			return "NaN"
		}
		return ""
	})
	if err == nil {
		t.Fatal("accepted NaN")
	}
}
