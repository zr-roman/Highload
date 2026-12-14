package inbox

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/twmb/franz-go/pkg/kgo"
	"strings"
	"testing"
)

const captured = `{"paymentId":"0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c42","merchantId":42,"amount":150000,"fee":500,"currency":"RUB","createdAt":"2026-12-13T10:15:29.987654Z","capturedAt":"2026-12-13T10:15:30.123456Z"}`

func TestDecodeCaptured(t *testing.T) {
	_, event, err := decode("payments.captured", []byte(captured))
	if err != nil {
		t.Fatal(err)
	}
	if event.EventID != "evt_0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c42" || event.Type != "payment.captured" || event.CreatedAt != "2026-12-13T10:15:30.123456Z" {
		t.Fatalf("unexpected event: %+v", event)
	}
	body, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), "fee") {
		t.Fatalf("fee leaked: %s", body)
	}
}

func TestCommitOnlyAfterStore(t *testing.T) {
	ctx := context.Background()
	record := &kgo.Record{Topic: "payments.captured"}
	stored, committed := 0, 0
	store := func(context.Context, *kgo.Record) error { stored++; return nil }
	commit := func(context.Context, *kgo.Record) error { committed++; return nil }
	fail := func(context.Context, *kgo.Record) error { return errors.New("unavailable") }
	if process(ctx, record, fail, commit) == nil || committed != 0 {
		t.Fatal("committed failed write")
	}
	if process(ctx, record, store, fail) == nil || stored != 1 {
		t.Fatal("expected commit failure after storage")
	}
	if err := process(ctx, record, store, commit); err != nil || stored != 2 || committed != 1 {
		t.Fatalf("retry: %v", err)
	}
}

func TestDecodeFinalized(t *testing.T) {
	for _, status := range []string{"declined", "voided", "captured"} {
		raw := `{"paymentId":"0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c42","merchantId":42,"amount":1,"currency":"RUB","status":"` + status + `","createdAt":"2026-12-13T10:15:29Z","finalizedAt":"2026-12-13T10:15:30Z"}`
		_, event, err := decode("payments.finalized", []byte(raw))
		if status == "captured" {
			if err == nil {
				t.Fatal("captured accepted")
			}
			continue
		}
		if err != nil || event.Type != "payment."+status {
			t.Fatalf("event %+v error %v", event, err)
		}
	}
}

func TestStoreFailureDoesNotSucceed(t *testing.T) {
	err := Store(context.Background(), "postgres://localhost:1/webhooks?connect_timeout=1", "payments.captured", []byte(captured))
	if err == nil {
		t.Fatal("expected database error")
	}
}
