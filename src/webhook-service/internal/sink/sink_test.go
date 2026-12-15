package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"webhook-service/internal/clock"
	"webhook-service/internal/signature"
)

var testTime = time.Unix(1797156930, 0)

const testSecret = "whsec_test"
const testID = "evt_123"

func Test_Per_Merchant_Test_Secret_Is_Opt_In_And_Can_Be_Removed(t *testing.T) {
	path := "/__test__/secrets/42"
	disabled := receiver(t, Config{Mode: "normal"})
	w := httptest.NewRecorder()
	disabled.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPut, path, strings.NewReader(`{"secret":"another"}`)))
	if w.Code != http.StatusNotFound {
		t.Fatalf("disabled endpoint: %d", w.Code)
	}
	s := receiver(t, Config{Mode: "normal", AllowTestSecrets: true})
	w = httptest.NewRecorder()
	s.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPut, path, strings.NewReader(`{"secret":"another"}`)))
	if w.Code != http.StatusNoContent {
		t.Fatalf("register secret: %d", w.Code)
	}
	body := []byte(`{"eventId":"evt_123","data":{"merchantId":42}}`)
	r := request(testTime, body)
	r.Header.Set("Webhook-Signature", signature.Sign("another", testID, testTime.Unix(), body))
	w = httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != http.StatusNoContent {
		t.Fatalf("registered secret: %d", w.Code)
	}
	w = httptest.NewRecorder()
	s.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodDelete, path, nil))
	if w.Code != http.StatusNoContent {
		t.Fatalf("remove secret: %d", w.Code)
	}
	r = request(testTime, body)
	r.Header.Set("Webhook-Signature", signature.Sign("another", testID, testTime.Unix(), body))
	w = httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("removed secret still accepted: %d", w.Code)
	}
}

var testBody = []byte(`{"eventId":"evt_123","type":"payment.captured"}`)

func receiver(t *testing.T, cfg Config) *Receiver {
	t.Helper()
	cfg.Secret = testSecret
	s, err := New(cfg, clock.NewFake(testTime))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func request(at time.Time, body []byte) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/webhook", bytes.NewReader(body))
	r.Header.Set("Webhook-Id", testID)
	r.Header.Set("Webhook-Timestamp", strconv.FormatInt(at.Unix(), 10))
	r.Header.Set("Webhook-Signature", signature.Sign(testSecret, testID, at.Unix(), body))
	return r
}

func TestAcceptDuplicatesAndRejectInvalid(t *testing.T) {
	s := receiver(t, Config{Mode: "normal"})
	for i := 0; i < 2; i++ {
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, request(testTime, testBody))
		if w.Code != http.StatusNoContent {
			t.Fatalf("delivery %d: %d", i, w.Code)
		}
	}
	bad := request(testTime, testBody)
	bad.Header.Set("Webhook-Signature", "v1,invalid")
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, bad)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("bad signature: %d", w.Code)
	}
	w = httptest.NewRecorder()
	s.Handler().ServeHTTP(w, request(testTime.Add(-6*time.Minute), testBody))
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("old timestamp: %d", w.Code)
	}
	w = httptest.NewRecorder()
	s.Handler().ServeHTTP(w, request(testTime, []byte(`{"eventId":"other"}`)))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("mismatched id: %d", w.Code)
	}
	w = httptest.NewRecorder()
	s.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/received", nil))
	var got struct {
		Attempts int        `json:"attempts"`
		Events   []received `json:"events"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Attempts != 2 || len(got.Events) != 1 || got.Events[0].Deliveries != 2 || got.Events[0].Duplicates != 1 || string(got.Events[0].Body) != string(testBody) {
		t.Fatalf("unexpected state: %+v", got)
	}
}

func TestInjectedClockControlsTimestampValidation(t *testing.T) {
	fake := clock.NewFake(testTime)
	s, err := New(Config{Mode: "normal", Secret: testSecret}, fake)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, request(testTime, testBody))
	if w.Code != http.StatusNoContent {
		t.Fatalf("initial delivery: %d", w.Code)
	}
	fake.Advance(6 * time.Minute)
	w = httptest.NewRecorder()
	s.Handler().ServeHTTP(w, request(testTime, testBody))
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expired delivery: %d", w.Code)
	}
}

func TestStatusAndEveryModes(t *testing.T) {
	for _, code := range []int{http.StatusServiceUnavailable, http.StatusTooManyRequests, http.StatusGone} {
		s := receiver(t, Config{Mode: "status", Status: code, RetryAfter: "5"})
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, request(testTime, testBody))
		if w.Code != code {
			t.Fatalf("want %d, got %d", code, w.Code)
		}
		if (code == 429 || code == 503) && w.Header().Get("Retry-After") != "5" {
			t.Fatal("Retry-After missing")
		}
		if code == 410 && w.Header().Get("Retry-After") != "" {
			t.Fatal("unexpected Retry-After")
		}
	}
	s := receiver(t, Config{Mode: "every", FailEvery: 2})
	for _, want := range []int{204, 503, 204, 503} {
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, request(testTime, testBody))
		if w.Code != want {
			t.Fatalf("want %d, got %d", want, w.Code)
		}
	}
}

func TestConcurrentDuplicatesAreCounted(t *testing.T) {
	s := receiver(t, Config{Mode: "normal"})
	const count = 32
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := httptest.NewRecorder()
			s.Handler().ServeHTTP(w, request(testTime, testBody))
			if w.Code != http.StatusNoContent {
				t.Errorf("delivery: %d", w.Code)
			}
		}()
	}
	wg.Wait()
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/received", nil))
	var result struct {
		Attempts int        `json:"attempts"`
		Events   []received `json:"events"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Attempts != count || len(result.Events) != 1 || result.Events[0].Duplicates != count-1 {
		t.Fatalf("unexpected concurrent results: %+v", result)
	}
}

func TestDelayAndHangRespectCancellation(t *testing.T) {
	for _, cfg := range []Config{{Mode: "delay", Delay: time.Hour}, {Mode: "hang"}} {
		s := receiver(t, cfg)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		done := make(chan struct{})
		go func() {
			s.Handler().ServeHTTP(httptest.NewRecorder(), request(testTime, testBody).WithContext(ctx))
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("handler did not exit")
		}
	}
	s := receiver(t, Config{Mode: "delay", Delay: time.Millisecond})
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, request(testTime, testBody))
	if w.Code != 204 {
		t.Fatalf("delay mode: %d", w.Code)
	}
}

func TestDisconnectClosesRealConnection(t *testing.T) {
	s := httptest.NewServer(receiver(t, Config{Mode: "disconnect"}).Handler())
	defer s.Close()
	r := request(testTime, testBody)
	r.URL.Scheme, r.URL.Host, r.RequestURI = "http", strings.TrimPrefix(s.URL, "http://"), ""
	client := &http.Client{Timeout: time.Second}
	response, err := client.Do(r)
	if err == nil {
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		t.Fatal("expected connection error")
	}
}

func TestInvalidConfig(t *testing.T) {
	for _, cfg := range []Config{{Mode: "normal"}, {Secret: testSecret, Mode: "bad"},
		{Secret: testSecret, Mode: "delay"}, {Secret: testSecret, Mode: "status", Status: 200},
		{Secret: testSecret, Mode: "every", FailEvery: 0}} {
		if err := cfg.Validate(); err == nil {
			t.Fatalf("accepted %+v", cfg)
		}
	}
}
