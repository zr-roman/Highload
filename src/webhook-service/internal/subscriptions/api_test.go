package subscriptions

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"webhook-service/internal/address"
	"webhook-service/internal/database"
)

func TestSubscriptionAPI(t *testing.T) {
	base := os.Getenv("WEBHOOK_TEST_DATABASE_URL")
	if base == "" {
		t.Fatal("WEBHOOK_TEST_DATABASE_URL is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	schema := fmt.Sprintf("subscriptions_test_%d", time.Now().UnixNano())
	ident := pgx.Identifier{schema}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+ident); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(context.Background(), "DROP SCHEMA "+ident+" CASCADE")
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	db := u.String()
	if err = database.Apply(ctx, db); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	Register(mux, db, address.New([]string{"http://webhook-sink:5600/webhook"}))
	call := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		return w
	}
	w := call("PUT", "/merchants/42/webhook", `{"url":"http://169.254.169.254/"}`)
	if w.Code != 400 {
		t.Fatalf("metadata IP accepted: %d", w.Code)
	}
	w = call("PUT", "/merchants/42/webhook", `{"url":"http://webhook-sink:5600/webhook"}`)
	if w.Code != 201 || !strings.Contains(w.Body.String(), "whsec_") {
		t.Fatalf("create %d %s", w.Code, w.Body.String())
	}
	w = call("GET", "/merchants/42/webhook", "")
	if w.Code != 200 || strings.Contains(w.Body.String(), "secret") || strings.Contains(w.Body.String(), "whsec_") {
		t.Fatalf("get leaked secret: %d %s", w.Code, w.Body.String())
	}
	w = call("PUT", "/merchants/42/webhook", `{"url":"http://webhook-sink:5600/webhook"}`)
	if w.Code != 200 || strings.Contains(w.Body.String(), "secret") {
		t.Fatalf("update leaked secret: %d %s", w.Code, w.Body.String())
	}
	w = call("DELETE", "/merchants/42/webhook", "")
	if w.Code != 204 {
		t.Fatalf("delete: %d", w.Code)
	}
	w = call("GET", "/merchants/42/webhook", "")
	if !strings.Contains(w.Body.String(), `"enabled":false`) {
		t.Fatalf("not disabled: %s", w.Body.String())
	}
}
