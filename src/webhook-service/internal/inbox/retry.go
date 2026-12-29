package inbox

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// batchRetryLimit bounds how long one batch is retried in place. The consumer holds the rebalance
// (BlockRebalanceOnPoll) while it retries, and franz-go's default rebalance timeout is 60 s (kgo config.go,
// v1.20.4): past it the group would drop this member and the offsets we commit would no longer be ours.
// 45 s leaves room for the last attempt. A longer outage still ends the process and Kubernetes restarts it;
// nothing is lost because the offsets were not committed.
const batchRetryLimit = 45 * time.Second

// retryBatch repeats storing and committing a batch while the failure is temporary. The batch is retried in
// place rather than released with AllowRebalance: if the partitions stayed with this member franz-go would
// not fetch the records again, and if they moved our later commit would be for partitions we no longer own.
// Repeating the whole batch is safe: the insert uses ON CONFLICT DO NOTHING and a
// repeated offset commit is idempotent. The heartbeat is not touched here, so /readyz turns 503 while the
// consumer stands still.
func retryBatch(ctx context.Context, limit time.Duration, wait func(context.Context, time.Duration) error, attempt func(context.Context) error) error {
	limitCtx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	delay := time.Second
	for n := 1; ; n++ {
		err := attempt(limitCtx)
		if err == nil || !temporaryBatchError(err) || ctx.Err() != nil || limitCtx.Err() != nil {
			return err
		}
		pause := jitter(delay)
		slog.Warn("inbox batch failed, retrying", "attempt", n, "retry_in", pause, "error", err)
		if wait(limitCtx, pause) != nil {
			return err
		}
		delay = min(2*delay, 10*time.Second)
	}
}

// jitter spreads retries of several replicas over ±20 % so they do not hit a recovering database together.
func jitter(d time.Duration) time.Duration {
	return d + time.Duration((rand.Float64()*0.4-0.2)*float64(d))
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// temporaryBatchError lists the failures that waiting can fix; anything else (a schema or SQL error, an
// invalid configuration, an authorization error) still stops the consumer at once.
func temporaryBatchError(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		// Class 08 is connection exceptions; 57P01-57P03 are a server shutting down or starting up, which a
		// CNPG switchover produces.
		return strings.HasPrefix(pgErr.Code, "08") || pgErr.Code == "57P01" || pgErr.Code == "57P02" || pgErr.Code == "57P03"
	}
	if pgconn.Timeout(err) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) {
		return true
	}
	var dnsErr *net.DNSError
	var opErr *net.OpError
	if errors.As(err, &dnsErr) || errors.As(err, &opErr) {
		return true
	}
	return temporaryKafkaError(err)
}

// continuableFetchError is checked on errors from PollRecords. With the broker stopped for 30 s (experiment
// 30.12.2026, apache/kafka 4.3.2, franz-go v1.20.4) the poll returned *kgo.ErrGroupSession within 0.1 s and
// on most polls after it; before this check the consumer returned it and the whole process exited. franz-go
// keeps rejoining the group by itself, and after the broker came back the uncommitted record was fetched
// again from the committed offset, so continuing the loop is safe.
func continuableFetchError(err error) bool {
	var groupErr *kgo.ErrGroupSession
	return errors.As(err, &groupErr) || temporaryKafkaError(err)
}

func temporaryKafkaError(err error) bool {
	return kerr.IsRetriable(err) || kgo.IsRetryableBrokerErr(err)
}
