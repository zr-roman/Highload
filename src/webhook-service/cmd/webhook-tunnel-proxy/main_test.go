package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func Test_Configuration_Accepts_Only_Local_Origins(t *testing.T) {
	for _, tc := range []struct {
		listen, upstream string
		ok               bool
	}{
		{"127.0.0.1:15601", "http://127.0.0.1:15600", true},
		{"[::1]:1234", "http://[::1]:5678/", true},
		{"127.0.0.1:1234", "http://127.0.0.2:5678", true},
		{":1234", "http://127.0.0.1:15600", false},
		{"0.0.0.0:1234", "http://127.0.0.1:15600", false},
		{"localhost:1234", "http://127.0.0.1:15600", false},
		{"127.0.0.1:0", "http://127.0.0.1:15600", false},
		{"127.0.0.1:15601", "http://example.com:80", false},
		{"127.0.0.1:15601", "http://127.0.0.1:99999", false},
		{"127.0.0.1:15601", "https://127.0.0.1:15600", false},
		{"127.0.0.1:15601", "http://127.0.0.1:15600/received", false},
		{"127.0.0.1:15601", "http://127.0.0.1:15600?x=1", false},
		{"127.0.0.1:15601", "http://user@127.0.0.1:15600", false},
		{"127.0.0.1:15601", "://bad", false},
	} {
		_, err := configuration(tc.listen, tc.upstream)
		if (err == nil) != tc.ok {
			t.Errorf("listen=%q upstream=%q: %v", tc.listen, tc.upstream, err)
		}
	}
}

func Test_Only_Webhook_Post_Is_Forwarded(t *testing.T) {
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		body, _ := io.ReadAll(r.Body)
		if string(body) != "payload" || r.Header.Get("Webhook-Signature") != "signature" {
			t.Error("body or signature changed")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	u, _ := url.Parse(upstream.URL)
	h := handler(u)
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"POST", "/webhook", 204}, {"GET", "/webhook", 404},
		{"GET", "/received", 404}, {"PUT", "/__test__/secrets/1", 404},
		{"POST", "/%77ebhook", 404}, {"POST", "/webhook?x=1", 404},
	} {
		r := httptest.NewRequest(tc.method, tc.path, strings.NewReader("payload"))
		r.Header.Set("Webhook-Signature", "signature")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Errorf("%s %s: got %d", tc.method, tc.path, w.Code)
		}
	}
	if calls != 1 {
		t.Fatalf("upstream got %d calls", calls)
	}
}
