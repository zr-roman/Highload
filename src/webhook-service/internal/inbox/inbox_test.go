package inbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	if err == nil || errors.Is(err, ErrInvalidEvent) {
		t.Fatal("expected database error")
	}
}

func TestInvalidEventsAreClassifiedBeforeDatabase(t *testing.T) {
	for name, raw := range map[string]string{
		"malformed":     `{`,
		"amount":        strings.Replace(captured, `"amount":150000`, `"amount":0`, 1),
		"uuid":          strings.Replace(captured, `0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c42`, `not-a-uuid`, 1),
		"bad-delimiter": strings.Replace(captured, `0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c42`, `0198d3a4X7b2e-7c11-9a55-3f0e6d1b8c42`, 1),
		"invalid-utf8":  string([]byte{0xff}),
		"year-10000":    strings.Replace(captured, `2026-12-13T10:15:30.123456Z`, `9999-12-31T23:59:59-01:00`, 1),
		"year-0":        strings.Replace(captured, `2026-12-13T10:15:30.123456Z`, `0000-06-01T00:00:00Z`, 1),
		"created-10000": strings.Replace(captured, `2026-12-13T10:15:29.987654Z`, `9999-12-31T23:59:59-01:00`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			err := Store(context.Background(), "invalid database", "payments.captured", []byte(raw))
			if !errors.Is(err, ErrInvalidEvent) {
				t.Fatalf("expected permanent event error, got %v", err)
			}
		})
	}
}

func TestInvalidEventIsCommittedButInfrastructureErrorIsNot(t *testing.T) {
	ctx := context.Background()
	record := &kgo.Record{Topic: "payments.captured", Partition: 0, Offset: 123}
	commits := 0
	commit := func(context.Context, *kgo.Record) error { commits++; return nil }
	invalid := func(context.Context, *kgo.Record) error { return fmt.Errorf("%w: invalid field", ErrInvalidEvent) }
	if err := process(ctx, record, invalid, commit); err != nil || commits != 1 {
		t.Fatalf("invalid event: commits=%d err=%v", commits, err)
	}
	failedCommit := func(context.Context, *kgo.Record) error { return errors.New("Kafka unavailable") }
	if err := process(ctx, record, invalid, failedCommit); err == nil {
		t.Fatal("commit failure ignored")
	}
	dbError := func(context.Context, *kgo.Record) error { return errors.New("database unavailable") }
	if err := process(ctx, record, dbError, commit); err == nil || commits != 1 {
		t.Fatalf("database failure committed: commits=%d err=%v", commits, err)
	}
}

func TestProcessBatchPreservesOffsetSafety(t *testing.T) {
	ctx := context.Background()
	records := []*kgo.Record{{Topic: "payments.captured", Partition: 0, Offset: 4, Value: []byte(captured)}, {Topic: "payments.captured", Partition: 0, Offset: 5, Value: []byte(`{`)}, {Topic: "payments.captured", Partition: 1, Offset: 7, Value: []byte(captured)}}
	stored, committed := 0, 0
	store := func(_ context.Context, entries []entry) error {
		stored++
		if len(entries) != 2 {
			t.Fatalf("valid entries=%d", len(entries))
		}
		return nil
	}
	commit := func(_ context.Context, got ...*kgo.Record) error {
		committed++
		if len(got) != len(records) {
			t.Fatalf("committed records=%d", len(got))
		}
		return nil
	}
	if err := processBatch(ctx, records, store, commit); err != nil || stored != 1 || committed != 1 {
		t.Fatalf("stored=%d committed=%d err=%v", stored, committed, err)
	}
	failedStore := func(context.Context, []entry) error { return errors.New("database unavailable") }
	if err := processBatch(ctx, records, failedStore, commit); err == nil || committed != 1 {
		t.Fatalf("database failure committed: %d %v", committed, err)
	}
	failedCommit := func(context.Context, ...*kgo.Record) error { return errors.New("Kafka unavailable") }
	if err := processBatch(ctx, records, store, failedCommit); err == nil {
		t.Fatal("commit failure ignored")
	}
	unknown := []*kgo.Record{{Topic: "unexpected", Value: []byte(captured)}}
	if err := processBatch(ctx, unknown, store, commit); err == nil || committed != 1 {
		t.Fatalf("unknown topic was committed: %d %v", committed, err)
	}
}
