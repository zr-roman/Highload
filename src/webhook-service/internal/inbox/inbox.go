// Package inbox transforms final payment events into durable delivery records.
package inbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"webhook-service/internal/database"
	"webhook-service/internal/metrics"
)

// ErrInvalidEvent identifies a permanent payload error, not an infrastructure failure.
var ErrInvalidEvent = errors.New("invalid payment event")

const maxBatchRecords = 100

// eventTimeForm is the pattern of EventTimeConverter in src/Contracts, which the ledger and the history read with: change
// both, and tests/contracts/invalid-events.json with them.
var eventTimeForm = regexp.MustCompile(`\A[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?(Z|[+-](0[0-9]|1[0-3]):[0-5][0-9]|[+-]14:00)\z`)

// eventTime is a time of an event in the one form all the consumers accept. time.Time alone reads more than RFC 3339 has:
// the offsets +05:60 and +24:00, a comma before the fraction, an hour of one digit. The merchant would get a webhook for an
// event that the ledger and the history refused.
type eventTime struct{ time.Time }

func (t *eventTime) UnmarshalJSON(raw []byte) error {
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return err
	}
	if !eventTimeForm.MatchString(text) {
		return errors.New("not a time of an event")
	}
	parsed, err := time.Parse(time.RFC3339, text)
	if err != nil {
		return err
	}
	t.Time = parsed
	return nil
}

// Fee is a pointer to tell a missing one from zero, which is a valid fee. It is only checked: a merchant does not get it.
type payment struct {
	PaymentID   string    `json:"paymentId"`
	MerchantID  int64     `json:"merchantId"`
	Amount      int64     `json:"amount"`
	Fee         *int64    `json:"fee"`
	Currency    string    `json:"currency"`
	Status      string    `json:"status"`
	CreatedAt   eventTime `json:"createdAt"`
	CapturedAt  eventTime `json:"capturedAt"`
	FinalizedAt eventTime `json:"finalizedAt"`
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

// representable tells whether timestamp gives a time that can be read back and stored. An offset can move a time that
// JSON accepts out of the years 1 to 9999 in UTC; without this check such an event stopped the consumer at every start.
func representable(t time.Time) bool {
	year := t.UTC().Year()
	return year >= 1 && year <= 9999
}

func decode(topic string, raw []byte) (payment, envelope, error) {
	var p payment
	if !utf8.Valid(raw) {
		return p, envelope{}, fmt.Errorf("%w: invalid UTF-8", ErrInvalidEvent)
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return p, envelope{}, fmt.Errorf("%w: malformed JSON or field type", ErrInvalidEvent)
	}
	var status string
	var final time.Time
	switch topic {
	case "payments.captured":
		status, final = "captured", p.CapturedAt.Time
	case "payments.finalized":
		status, final = p.Status, p.FinalizedAt.Time
		if status != "declined" && status != "voided" {
			return p, envelope{}, fmt.Errorf("%w: invalid final status", ErrInvalidEvent)
		}
	default:
		return p, envelope{}, fmt.Errorf("unexpected topic %q", topic)
	}
	if p.PaymentID == "" || p.MerchantID <= 0 || p.Amount <= 0 || p.Currency == "" || p.CreatedAt.IsZero() || final.IsZero() {
		return p, envelope{}, fmt.Errorf("%w: missing or invalid required fields", ErrInvalidEvent)
	}
	// As the ledger and the history do (PaymentEventRules in src/Contracts). With a wrong fee the amount may be wrong too, and
	// a webhook cannot be taken back: the correct event of the same payment would be skipped as a repeat.
	if topic == "payments.captured" && (p.Fee == nil || *p.Fee < 0 || *p.Fee > p.Amount) {
		return p, envelope{}, fmt.Errorf("%w: fee is missing or not between 0 and amount", ErrInvalidEvent)
	}
	if !representable(p.CreatedAt.Time) || !representable(final) {
		return p, envelope{}, fmt.Errorf("%w: time out of range", ErrInvalidEvent)
	}
	var uuid pgtype.UUID
	if len(p.PaymentID) != 36 || p.PaymentID[8] != '-' || p.PaymentID[13] != '-' || p.PaymentID[18] != '-' || p.PaymentID[23] != '-' || uuid.Scan(p.PaymentID) != nil || uuid.Bytes == [16]byte{} {
		return p, envelope{}, fmt.Errorf("%w: invalid payment UUID", ErrInvalidEvent)
	}
	p.PaymentID = strings.ToLower(p.PaymentID)
	id := "evt_" + strings.ToLower(p.PaymentID)
	return p, envelope{id, "payment." + status, timestamp(final), data{p.PaymentID, p.MerchantID, p.Amount, p.Currency, status, timestamp(p.CreatedAt.Time)}}, nil
}

type entry struct {
	ID         string    `json:"id"`
	PaymentID  string    `json:"payment_id"`
	MerchantID int64     `json:"merchant_id"`
	Type       string    `json:"type"`
	Body       []byte    `json:"body"`
	FinalAt    time.Time `json:"final_at"`
}

func prepare(topic string, raw []byte) (entry, error) {
	p, event, err := decode(topic, raw)
	if err != nil {
		return entry{}, err
	}
	body, err := json.Marshal(event)
	if err != nil {
		return entry{}, err
	}
	finalTime, err := time.Parse(time.RFC3339Nano, event.CreatedAt)
	if err != nil {
		return entry{}, err
	}
	return entry{event.EventID, p.PaymentID, p.MerchantID, event.Type, body, finalTime}, nil
}

type transactionStarter interface {
	Begin(context.Context) (pgx.Tx, error)
}

func storeBatch(ctx context.Context, db transactionStarter, entries []entry) error {
	if len(entries) == 0 {
		return nil
	}
	data, err := json.Marshal(entries)
	if err != nil {
		return fmt.Errorf("encode inbox batch: %w", err)
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin inbox transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = database.LockDeliveryQueue(ctx, tx); err != nil {
		return fmt.Errorf("lock inbox transaction: %w", err)
	}
	_, err = tx.Exec(ctx, `WITH input AS MATERIALIZED (
	 SELECT * FROM jsonb_to_recordset($1::jsonb) AS x(id text,payment_id uuid,merchant_id bigint,type text,body text,final_at timestamptz)
	), eligible AS MATERIALIZED (
	 SELECT s.merchant_id,s.created_at FROM subscriptions s
	 WHERE s.enabled AND s.merchant_id IN (SELECT merchant_id FROM input)
	 ORDER BY s.merchant_id FOR UPDATE OF s
	)
	INSERT INTO deliveries (id,payment_id,merchant_id,type,body)
	SELECT i.id,i.payment_id,i.merchant_id,i.type,decode(i.body,'base64')
	FROM input i JOIN eligible s ON s.merchant_id=i.merchant_id AND s.created_at<=i.final_at
	WHERE NOT EXISTS (SELECT 1 FROM webhook_delivery_tombstones t WHERE t.id=i.id)
	  AND NOT EXISTS (SELECT 1 FROM webhook_delivery_tombstones t WHERE t.payment_id=i.payment_id AND t.type=i.type)
	ON CONFLICT DO NOTHING`, data)
	if err != nil {
		return fmt.Errorf("insert inbox batch: %w", err)
	}
	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit inbox transaction: %w", err)
	}
	return nil
}

// Store supports individual events, including callers outside the long-running consumer.
func Store(ctx context.Context, databaseURL, topic string, raw []byte) error {
	prepared, err := prepare(topic, raw)
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return fmt.Errorf("connect database: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	return storeBatch(ctx, conn, []entry{prepared})
}

func processBatch(ctx context.Context, records []*kgo.Record, store func(context.Context, []entry) error, commit func(context.Context, ...*kgo.Record) error) error {
	entries, err := prepareBatch(records)
	if err != nil {
		return err
	}
	return storeAndCommit(ctx, records, entries, store, commit)
}

// prepareBatch runs once per batch, outside the retries, so an invalid event is logged and counted once.
func prepareBatch(records []*kgo.Record) ([]entry, error) {
	entries := make([]entry, 0, len(records))
	for _, record := range records {
		e, err := prepare(record.Topic, record.Value)
		if err != nil {
			if !errors.Is(err, ErrInvalidEvent) {
				return nil, fmt.Errorf("prepare %s partition %d offset %d: %w", record.Topic, record.Partition, record.Offset, err)
			}
			slog.Warn("skipping invalid payment event", "topic", record.Topic, "partition", record.Partition, "offset", record.Offset, "reason", err.Error())
			metrics.Default.InvalidEvent()
			continue
		}
		entries = append(entries, e)
	}
	return entries, nil
}

func storeAndCommit(ctx context.Context, records []*kgo.Record, entries []entry, store func(context.Context, []entry) error, commit func(context.Context, ...*kgo.Record) error) error {
	if err := store(ctx, entries); err != nil {
		return fmt.Errorf("store batch: %w", err)
	}
	if err := commit(ctx, records...); err != nil {
		return fmt.Errorf("commit offsets: %w", err)
	}
	return nil
}

func process(ctx context.Context, record *kgo.Record, store func(context.Context, *kgo.Record) error, commit func(context.Context, *kgo.Record) error) error {
	if err := store(ctx, record); err != nil {
		if !errors.Is(err, ErrInvalidEvent) {
			return fmt.Errorf("store: %w", err)
		}
		// Do not log the payload or identifiers within it. A failed commit replays this record.
		slog.Warn("skipping invalid payment event", "topic", record.Topic, "partition", record.Partition, "offset", record.Offset, "reason", err.Error())
		metrics.Default.InvalidEvent()
	}
	if err := commit(ctx, record); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// Run keeps the assignment until the entire batch is stored and its offsets are committed.
func Run(ctx context.Context, client *kgo.Client, databaseURL string) error {
	return RunWithHeartbeat(ctx, client, databaseURL, nil)
}

// RunWithHeartbeat reports completed poll cycles and processed batches, including idle polls.
func RunWithHeartbeat(ctx context.Context, client *kgo.Client, databaseURL string, heartbeat func()) error {
	poolConfig, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return fmt.Errorf("parse inbox pool: %w", err)
	}
	poolConfig.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return fmt.Errorf("create inbox pool: %w", err)
	}
	defer pool.Close()
	for ctx.Err() == nil {
		if heartbeat != nil {
			heartbeat()
		}
		pollCtx, cancelPoll := context.WithTimeout(ctx, 3*time.Second)
		fetches := client.PollRecords(pollCtx, maxBatchRecords)
		pollTimedOut := errors.Is(pollCtx.Err(), context.DeadlineExceeded)
		cancelPoll()
		if ctx.Err() != nil {
			client.AllowRebalance()
			break
		}
		for _, fetchErr := range fetches.Errors() {
			if pollTimedOut && errors.Is(fetchErr.Err, context.DeadlineExceeded) {
				continue
			}
			if continuableFetchError(fetchErr.Err) {
				// Records from other partitions in the same fetch are still processed below: franz-go has
				// already moved past them and would not return them again.
				slog.Warn("kafka fetch failed, continuing", "topic", fetchErr.Topic, "partition", fetchErr.Partition, "error", fetchErr.Err)
				continue
			}
			client.AllowRebalance()
			return fmt.Errorf("kafka fetch: %w", fetchErr.Err)
		}
		iter := fetches.RecordIter()
		if iter.Done() {
			client.AllowRebalance()
			continue
		}
		var records []*kgo.Record
		for !iter.Done() {
			records = append(records, iter.Next())
		}
		entries, err := prepareBatch(records)
		if err == nil {
			err = retryBatch(ctx, batchRetryLimit, sleepContext, func(ctx context.Context) error {
				return storeAndCommit(ctx, records, entries, func(ctx context.Context, entries []entry) error { return storeBatch(ctx, pool, entries) }, client.CommitRecords)
			})
		}
		if err != nil {
			client.AllowRebalance()
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("process inbox batch (%d records): %w", len(records), err)
		}
		client.AllowRebalance()
	}
	return nil
}
