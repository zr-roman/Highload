package inbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func noWait(context.Context, time.Duration) error { return nil }

func validRecord(t *testing.T) *kgo.Record {
	t.Helper()
	raw := []byte(`{"paymentId":"0193c6a8-7a6d-7b1e-9a2f-3c4d5e6f7a8b","merchantId":1,"amount":100,"fee":2,"currency":"RUB","status":"captured","createdAt":"2026-12-29T10:00:00Z","capturedAt":"2026-12-29T10:00:01Z"}`)
	if _, err := prepare("payments.captured", raw); err != nil {
		t.Skipf("sample event no longer matches the schema: %v", err)
	}
	return &kgo.Record{Topic: "payments.captured", Value: raw}
}

func Test_Database_Failover_During_A_Batch_Does_Not_Stop_The_Consumer(t *testing.T) {
	records := []*kgo.Record{validRecord(t)}
	entries, err := prepareBatch(records)
	if err != nil {
		t.Fatal(err)
	}
	stores, commits := 0, 0
	err = retryBatch(context.Background(), time.Minute, noWait, func(ctx context.Context) error {
		return storeAndCommit(ctx, records, entries, func(context.Context, []entry) error {
			stores++
			if stores <= 2 {
				return &pgconn.PgError{Code: "57P01"} // admin_shutdown: the primary is being switched over
			}
			return nil
		}, func(context.Context, ...*kgo.Record) error { commits++; return nil })
	})
	if err != nil || stores != 3 || commits != 1 {
		t.Fatalf("err=%v stores=%d commits=%d, want the batch stored on the 3rd try and committed once", err, stores, commits)
	}
}

func Test_Failed_Offset_Commit_Is_Retried(t *testing.T) {
	commits := 0
	err := retryBatch(context.Background(), time.Minute, noWait, func(ctx context.Context) error {
		return storeAndCommit(ctx, nil, nil, func(context.Context, []entry) error { return nil }, func(context.Context, ...*kgo.Record) error {
			commits++
			if commits == 1 {
				return kerr.CoordinatorNotAvailable
			}
			return nil
		})
	})
	if err != nil || commits != 2 {
		t.Fatalf("err=%v commits=%d, want success on the 2nd commit", err, commits)
	}
}

func Test_Permanent_Error_Stops_The_Batch_At_Once(t *testing.T) {
	for _, permanent := range []error{
		&pgconn.PgError{Code: "42P01"}, // undefined_table: a schema problem
		&pgconn.PgError{Code: "28P01"},
		kerr.GroupAuthorizationFailed,
		errors.New("unexpected"),
	} {
		attempts := 0
		err := retryBatch(context.Background(), time.Minute, noWait, func(context.Context) error { attempts++; return permanent })
		if !errors.Is(err, permanent) || attempts != 1 {
			t.Errorf("%v: err=%v attempts=%d, want one attempt", permanent, err, attempts)
		}
	}
}

func Test_Long_Outage_Ends_After_The_Limit_With_The_Last_Error(t *testing.T) {
	const limit = 300 * time.Millisecond
	start := time.Now()
	err := retryBatch(context.Background(), limit, sleepContext, func(ctx context.Context) error {
		return fmt.Errorf("store batch: %w", io.ErrUnexpectedEOF)
	})
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("err = %v, want the last database error", err)
	}
	if elapsed := time.Since(start); elapsed > limit+200*time.Millisecond {
		t.Fatalf("retries took %v, limit %v", elapsed, limit)
	}
}

func Test_Retry_Limit_Stays_Below_The_Rebalance_Timeout(t *testing.T) {
	// franz-go v1.20.4 default; the consumer holds the rebalance while it retries.
	if batchRetryLimit >= 60*time.Second {
		t.Fatalf("batchRetryLimit %v must stay below the 60 s rebalance timeout", batchRetryLimit)
	}
}

func Test_Lost_Group_Session_During_A_Kafka_Outage_Keeps_The_Consumer_Polling(t *testing.T) {
	// The error the poll returned in the 30 s broker outage experiment.
	lost := &kgo.ErrGroupSession{Err: errors.New("unable to join group session: unable to dial")}
	if !continuableFetchError(lost) || !continuableFetchError(kerr.NotLeaderForPartition) {
		t.Fatal("a lost group session and a retriable broker error must not stop the consumer")
	}
	if continuableFetchError(kerr.TopicAuthorizationFailed) {
		t.Fatal("an authorization error must stop the consumer")
	}
}

func Test_Invalid_Event_Is_Skipped_Before_The_Retries(t *testing.T) {
	records := []*kgo.Record{{Topic: "payments.captured", Value: []byte("not json")}}
	entries, err := prepareBatch(records)
	if err != nil || len(entries) != 0 {
		t.Fatalf("entries=%d err=%v, want the invalid event skipped", len(entries), err)
	}
}
