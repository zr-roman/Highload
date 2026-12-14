// Package inbox transforms final payment events into durable delivery records.
package inbox

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
)

type payment struct {
	PaymentID   string    `json:"paymentId"`
	MerchantID  int64     `json:"merchantId"`
	Amount      int64     `json:"amount"`
	Currency    string    `json:"currency"`
	Status      string    `json:"status"`
	CreatedAt   time.Time `json:"createdAt"`
	CapturedAt  time.Time `json:"capturedAt"`
	FinalizedAt time.Time `json:"finalizedAt"`
}

type data struct {
	PaymentID        string `json:"paymentId"`
	MerchantID       int64  `json:"merchantId"`
	Amount           int64  `json:"amount"`
	Currency         string `json:"currency"`
	Status           string `json:"status"`
	PaymentCreatedAt string `json:"paymentCreatedAt"`
}

type envelope struct {
	EventID   string `json:"eventId"`
	Type      string `json:"type"`
	CreatedAt string `json:"createdAt"`
	Data      data   `json:"data"`
}

func timestamp(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000000Z") }

func decode(topic string, raw []byte) (payment, envelope, error) {
	var p payment
	if err := json.Unmarshal(raw, &p); err != nil {
		return p, envelope{}, fmt.Errorf("decode payment: %w", err)
	}
	var status string
	var final time.Time
	switch topic {
	case "payments.captured":
		status, final = "captured", p.CapturedAt
	case "payments.finalized":
		status, final = p.Status, p.FinalizedAt
		if status != "declined" && status != "voided" {
			return p, envelope{}, fmt.Errorf("invalid final status %q", status)
		}
	default:
		return p, envelope{}, fmt.Errorf("unexpected topic %q", topic)
	}
	if p.PaymentID == "" || p.MerchantID <= 0 || p.Amount <= 0 || p.Currency == "" || p.CreatedAt.IsZero() || final.IsZero() {
		return p, envelope{}, fmt.Errorf("incomplete payment event")
	}
	id := "evt_" + strings.ToLower(p.PaymentID)
	return p, envelope{id, "payment." + status, timestamp(final), data{p.PaymentID, p.MerchantID, p.Amount, p.Currency, status, timestamp(p.CreatedAt)}}, nil
}

// Store writes one event atomically; duplicate deliveries and events without an eligible subscription are ignored.
func Store(ctx context.Context, databaseURL, topic string, raw []byte) error {
	p, event, err := decode(topic, raw)
	if err != nil {
		return err
	}
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	finalTime, err := time.Parse(time.RFC3339Nano, event.CreatedAt)
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return fmt.Errorf("connect database: %w", err)
	}
	defer conn.Close(context.Background())
	_, err = conn.Exec(ctx, `INSERT INTO deliveries (id, payment_id, merchant_id, type, body)
		SELECT $1, $2::uuid, $3, $4, $5 FROM subscriptions
		WHERE merchant_id = $3 AND enabled AND created_at <= $6
		ON CONFLICT (payment_id, type) DO NOTHING`, event.EventID, p.PaymentID, p.MerchantID, event.Type, body, finalTime)
	if err != nil {
		return fmt.Errorf("insert delivery: %w", err)
	}
	return nil
}

func process(ctx context.Context, record *kgo.Record, store func(context.Context, *kgo.Record) error, commit func(context.Context, *kgo.Record) error) error {
	if err := store(ctx, record); err != nil {
		return fmt.Errorf("store: %w", err)
	}
	if err := commit(ctx, record); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// Run processes records one at a time, keeping the assignment until storage and offset commit succeed.
func Run(ctx context.Context, client *kgo.Client, databaseURL string) error {
	for ctx.Err() == nil {
		fetches := client.PollRecords(ctx, 1)
		if ctx.Err() != nil {
			client.AllowRebalance()
			break
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			client.AllowRebalance()
			return fmt.Errorf("kafka fetch: %w", errs[0].Err)
		}
		iter := fetches.RecordIter()
		if iter.Done() {
			client.AllowRebalance()
			continue
		}
		record := iter.Next()
		err := process(ctx, record, func(ctx context.Context, record *kgo.Record) error {
			return Store(ctx, databaseURL, record.Topic, record.Value)
		}, func(ctx context.Context, record *kgo.Record) error { return client.CommitRecords(ctx, record) })
		if err != nil {
			client.AllowRebalance()
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("process %s partition %d offset %d: %w", record.Topic, record.Partition, record.Offset, err)
		}
		client.AllowRebalance()
	}
	return nil
}
