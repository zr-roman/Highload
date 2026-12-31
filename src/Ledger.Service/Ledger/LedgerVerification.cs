using System.Data;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Npgsql;

namespace Ledger.Service.Ledger;

/// <summary>What <see cref="LedgerVerification"/> found. Lists hold a sample of the payments; the counts are complete.</summary>
/// <param name="Captured">Captured payments in the snapshot of Payments.Api.</param>
/// <param name="Booked">Payments with postings in the snapshot of the ledger.</param>
/// <param name="Matched">Payments whose postings say the same as the row: the merchant, the amount and the fee,
/// on accounts of one partition.</param>
/// <param name="CaughtUpWhileWaiting">Payments without postings at first that the consumer booked during the settle time.
/// Each is also in Matched or in Mismatched.</param>
/// <param name="Missing">Captured payments without postings, still after the settle time, and with no event to explain it.</param>
/// <param name="Rejected">Captured payments without postings whose event waits in rejected_events for a person.</param>
/// <param name="ResolvedWithoutPostings">The same, but the event is marked as resolved. An error all the same: the
/// mark is set after the correct event is booked (docs/observability.md), so here that step was skipped or has failed, and
/// nothing else reports it any more.</param>
/// <param name="Mismatched">Payments whose postings differ from the row, or are not one of each kind.</param>
/// <param name="Orphans">Payments with postings that Payments.Api has not captured.</param>
/// <param name="UnresolvedEvents">
/// Every event in rejected_events nobody has sorted out, also one whose payment is booked by now or cannot be told.
/// </param>
/// <param name="UnreadableEvents">Those of the unresolved events that do not name their payment.</param>
public sealed record LedgerVerificationReport(
    long Captured,
    long Booked,
    long Matched,
    long CaughtUpWhileWaiting,
    long Missing,
    long Rejected,
    long ResolvedWithoutPostings,
    long Mismatched,
    long Orphans,
    long UnresolvedEvents,
    long UnreadableEvents,
    IReadOnlyList<string> MissingSample,
    IReadOnlyList<string> RejectedSample,
    IReadOnlyList<string> ResolvedSample,
    IReadOnlyList<string> MismatchedSample,
    IReadOnlyList<string> OrphanSample)
{
    /// <summary>
    /// Unlike /invariants, this counts the unresolved events: the invariants are about what is booked, this is about
    /// whether everything captured is booked. Every captured payment is in exactly one of Matched, Missing, Rejected,
    /// ResolvedWithoutPostings and Mismatched, so comparing two totals covers all the ways not to match, also one added
    /// later.
    /// </summary>
    public bool Ok => Captured == Matched && Orphans == 0 && UnresolvedEvents == 0;
}

/// <summary>
/// Compares every captured payment of Payments.Api with its postings, both ways. /invariants cannot do this: a payment
/// that never reached the ledger, or one booked with another amount, leaves the books of the ledger balanced.
/// </summary>
/// <remarks>
/// <para>
/// The snapshot of the ledger is taken first, the one of Payments.Api second. The event is written in the transaction that
/// captures the payment, so whatever the first snapshot has booked, the second has captured: an orphan is an error at once.
/// The other way round a payment without postings may only be late, so it is looked up again after <c>settle</c>.
/// </para>
/// <para>
/// One pass over two streams in the order of the payment id. A lookup by batches of ids, as HistoryVerification of
/// History.Service does it, would read all the postings for every batch: they have no index on payment_id, and one would
/// cost every write.
/// </para>
/// <para>
/// Of the payments without postings only the ids are kept, and the second look is the same pass over them alone: whatever
/// the consumer has booked meanwhile is compared as it is read, so the memory grows by the ids and not by the postings.
/// The rows of Payments.Api are read anew: a captured payment never changes.
/// </para>
/// <para>
/// The snapshots stay open for the whole pass, and meanwhile VACUUM and HOT updates cannot reclaim the old versions of
/// rows: run it after a load, not during one. Both are closed before the settle time.
/// </para>
/// </remarks>
public sealed class LedgerVerification(NpgsqlDataSource payments, NpgsqlDataSource ledger)
{
    private const int SampleSize = 20;

    // The account ids come back whole and are compared here with the ones LedgerAccounts builds: LIKE only sorts the
    // postings by kind, and merchant:42:x0 passes it although no balance of merchant 42 includes that account.
    private const string BookedColumns = """
        payment_id,
        count(*) = 3
            AND count(*) FILTER (WHERE account_id LIKE 'clearing:%') = 1
            AND count(*) FILTER (WHERE account_id LIKE 'merchant:%') = 1
            AND count(*) FILTER (WHERE account_id LIKE 'fee:%') = 1,
        coalesce(min(account_id) FILTER (WHERE account_id LIKE 'clearing:%'), ''),
        coalesce(min(account_id) FILTER (WHERE account_id LIKE 'merchant:%'), ''),
        coalesce(min(account_id) FILTER (WHERE account_id LIKE 'fee:%'), ''),
        coalesce(sum(amount) FILTER (WHERE account_id LIKE 'clearing:%'), 0)::bigint,
        coalesce(sum(amount) FILTER (WHERE account_id LIKE 'merchant:%'), 0)::bigint,
        coalesce(sum(amount) FILTER (WHERE account_id LIKE 'fee:%'), 0)::bigint
        """;

    private sealed record CapturedPayment(Guid Id, long MerchantId, long Amount, long? Fee);

    private sealed record BookedPayment(
        Guid Id, bool OneOfEachKind, string ClearingAccount, string MerchantAccount, string FeeAccount,
        long Clearing, long MerchantAmount, long Fee);

    public async Task<LedgerVerificationReport> RunAsync(TimeSpan settle, CancellationToken cancellationToken)
    {
        long captured = 0, booked = 0, matched = 0;
        var absent = new List<Guid>();   // in the order of the id, as the streams
        var mismatched = new Sample();
        var orphans = new Sample();

        void Compare(CapturedPayment payment, BookedPayment postings)
        {
            var differences = Differences(payment, postings);
            if (differences.Count == 0)
                matched++;
            else
                mismatched.Add($"{payment.Id}: {string.Join(", ", differences)}");
        }

        await using (var ledgerConnection = await ledger.OpenConnectionAsync(cancellationToken))
        await using (var ledgerSnapshot = await BeginSnapshotAsync(ledgerConnection, cancellationToken))
        await using (var paymentsConnection = await payments.OpenConnectionAsync(cancellationToken))
        await using (var paymentsSnapshot = await BeginSnapshotAsync(paymentsConnection, cancellationToken))
        {
            await using var rows = CapturedAsync(paymentsConnection, paymentsSnapshot, cancellationToken).GetAsyncEnumerator(cancellationToken);
            await using var books = BookedAsync(ledgerConnection, ledgerSnapshot, cancellationToken).GetAsyncEnumerator(cancellationToken);

            var hasRow = await rows.MoveNextAsync();
            var hasBook = await books.MoveNextAsync();

            while (hasRow || hasBook)
            {
                // Guid compares from the first byte to the last, as uuid in Postgres does (LedgerVerificationTests).
                var order = !hasRow ? 1 : !hasBook ? -1 : rows.Current.Id.CompareTo(books.Current.Id);

                if (order < 0)
                    absent.Add(rows.Current.Id);
                else if (order > 0)
                    orphans.Add(books.Current.Id.ToString());
                else
                    Compare(rows.Current, books.Current);

                if (order <= 0)
                {
                    captured++;
                    hasRow = await rows.MoveNextAsync();
                }

                if (order >= 0)
                {
                    booked++;
                    hasBook = await books.MoveNextAsync();
                }
            }
        }

        long caughtUp = 0;
        if (absent.Count > 0)
        {
            if (settle > TimeSpan.Zero)
            {
                Console.WriteLine($"Ledger verification: {absent.Count} payments have no postings yet, waiting {settle.TotalSeconds:0} s for the consumer.");
                await Task.Delay(settle, cancellationToken);
            }

            Guid[] late = [.. absent];
            absent.Clear();

            await using var ledgerConnection = await ledger.OpenConnectionAsync(cancellationToken);
            await using var ledgerSnapshot = await BeginSnapshotAsync(ledgerConnection, cancellationToken);

            // If nothing was booked meanwhile, as when the payments are lost, the postings need not be read again.
            if (!await AnyProcessedAsync(ledgerConnection, ledgerSnapshot, late, cancellationToken))
            {
                absent.AddRange(late);
            }
            else
            {
                await using var paymentsConnection = await payments.OpenConnectionAsync(cancellationToken);
                await using var paymentsSnapshot = await BeginSnapshotAsync(paymentsConnection, cancellationToken);
                await using var rows = CapturedAsync(paymentsConnection, paymentsSnapshot, cancellationToken, late).GetAsyncEnumerator(cancellationToken);
                await using var books = BookedAsync(ledgerConnection, ledgerSnapshot, cancellationToken, late).GetAsyncEnumerator(cancellationToken);

                var hasRow = await rows.MoveNextAsync();
                var hasBook = await books.MoveNextAsync();

                foreach (var id in late)
                {
                    var payment = hasRow && rows.Current.Id == id ? rows.Current : null;
                    if (payment is not null)
                        hasRow = await rows.MoveNextAsync();

                    if (!hasBook || books.Current.Id != id)
                    {
                        absent.Add(id);
                        continue;
                    }

                    caughtUp++;

                    // Payments.Api never takes the status back: without the row, somebody has changed the table by hand.
                    if (payment is null)
                        mismatched.Add($"{id}: not captured any more");
                    else
                        Compare(payment, books.Current);

                    hasBook = await books.MoveNextAsync();
                }
            }
        }

        // Read last: an event of the payments above may have been rejected during the settle time.
        var events = await RejectedAsync(cancellationToken);
        var missing = new Sample();
        var rejected = new Sample();
        var resolved = new Sample();

        foreach (var id in absent)
        {
            var sample = events.Unresolved.Contains(id) ? rejected : events.Resolved.Contains(id) ? resolved : missing;
            sample.Add(id.ToString());
        }

        return new LedgerVerificationReport(captured, booked, matched, caughtUp, missing.Count, rejected.Count, resolved.Count,
            mismatched.Count, orphans.Count, events.UnresolvedCount, events.UnreadableCount,
            missing.Items, rejected.Items, resolved.Items, mismatched.Items, orphans.Items);
    }

    private static List<string> Differences(CapturedPayment payment, BookedPayment postings)
    {
        // The sums below mean nothing if a posting is missing or there are two of a kind.
        if (!postings.OneOfEachKind)
            return ["postings"];

        var differences = new List<string>();

        CompareAccounts(payment, postings, differences);
        if (postings.Clearing != -payment.Amount) differences.Add("amount");
        if (postings.Fee != payment.Fee) differences.Add("fee");
        if (postings.MerchantAmount != payment.Amount - payment.Fee) differences.Add("merchantAmount");

        return differences;
    }

    /// <summary>The names of the three accounts, and that they are of one partition: a partition has one writer.</summary>
    private static void CompareAccounts(CapturedPayment payment, BookedPayment postings, List<string> differences)
    {
        var clearing = LedgerAccounts.PartitionOf(postings.ClearingAccount);
        if (clearing is not { } c || postings.ClearingAccount != LedgerAccounts.Clearing(c))
        {
            differences.Add("clearingAccount");
            clearing = null;
        }

        var fee = LedgerAccounts.PartitionOf(postings.FeeAccount);
        if (fee is not { } f || postings.FeeAccount != LedgerAccounts.Fee(f))
        {
            differences.Add("feeAccount");
            fee = null;
        }

        int? merchant = null;

        // The one account a merchant had before the sub-accounts names no partition: there is nothing to compare.
        if (postings.MerchantAccount != LedgerAccounts.MerchantBeforeSubAccounts(payment.MerchantId))
        {
            merchant = LedgerAccounts.PartitionOf(postings.MerchantAccount);
            if (merchant is not { } m || postings.MerchantAccount != LedgerAccounts.Merchant(payment.MerchantId, m))
            {
                var named = postings.MerchantAccount.Split(':')[1];
                differences.Add(named == payment.MerchantId.ToString(CultureInfo.InvariantCulture) ? "merchantAccount" : "merchantId");
                merchant = null;
            }
        }

        // Only the names that are right: a wrong one is reported already.
        if ((clearing ?? fee ?? merchant) is { } partition
            && ((fee ?? partition) != partition || (merchant ?? partition) != partition))
            differences.Add("partition");
    }

    /// <summary>
    /// A REPEATABLE READ transaction whose snapshot is already taken: BEGIN alone does not take one, the first query does.
    /// </summary>
    /// <remarks>
    /// The timeouts of the connection string are for the statements of a service. This reads whole tables, and the
    /// connection of one database waits while the other one sorts. READ ONLY: the verification writes nothing.
    /// </remarks>
    private static async Task<NpgsqlTransaction> BeginSnapshotAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);

        await using var command = new NpgsqlCommand("""
            SET TRANSACTION READ ONLY;
            SET LOCAL statement_timeout = 0;
            SET LOCAL idle_in_transaction_session_timeout = 0;
            SELECT pg_current_snapshot();
            """, connection, transaction);
        await command.ExecuteNonQueryAsync(cancellationToken);

        return transaction;
    }

    /// <summary>The captured payments in the order of the id: all of them, or those of <paramref name="only"/>.</summary>
    private static async IAsyncEnumerable<CapturedPayment> CapturedAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, [EnumeratorCancellation] CancellationToken cancellationToken,
        Guid[]? only = null)
    {
        var filter = only is null ? "" : "AND id = ANY($1)";
        await using var command = new NpgsqlCommand(
            $"SELECT id, merchant_id, amount, fee FROM payments WHERE status = 'captured' {filter} ORDER BY id", connection, transaction);
        command.CommandTimeout = 0;
        if (only is not null)
            command.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = only });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
            yield return new CapturedPayment(
                reader.GetGuid(0), reader.GetInt64(1), reader.GetInt64(2), reader.IsDBNull(3) ? null : reader.GetInt64(3));
    }

    /// <summary>The postings by payment in the order of its id: of all payments, or of those of <paramref name="only"/>.</summary>
    private static async IAsyncEnumerable<BookedPayment> BookedAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, [EnumeratorCancellation] CancellationToken cancellationToken,
        Guid[]? only = null)
    {
        var filter = only is null ? "" : "WHERE payment_id = ANY($1)";
        await using var command = new NpgsqlCommand(
            $"SELECT {BookedColumns} FROM postings {filter} GROUP BY payment_id ORDER BY payment_id", connection, transaction);
        command.CommandTimeout = 0;
        if (only is not null)
            command.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = only });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
            yield return ReadBooked(reader);
    }

    /// <summary>Whether any of the payments is booked by now: processed_payments has an index on the id, postings has none.</summary>
    private static async Task<bool> AnyProcessedAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, Guid[] ids, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            "SELECT EXISTS (SELECT FROM processed_payments WHERE payment_id = ANY($1))", connection, transaction);
        command.CommandTimeout = 0;
        command.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = ids });

        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    private static BookedPayment ReadBooked(NpgsqlDataReader reader) => new(
        reader.GetGuid(0), reader.GetBoolean(1), reader.GetString(2), reader.GetString(3), reader.GetString(4),
        reader.GetInt64(5), reader.GetInt64(6), reader.GetInt64(7));

    private sealed record RejectedPayments(HashSet<Guid> Unresolved, HashSet<Guid> Resolved, long UnresolvedCount, long UnreadableCount);

    private async Task<RejectedPayments> RejectedAsync(CancellationToken cancellationToken)
    {
        // The service creates the table when it starts, and the verification changes no schema. Without it no event has
        // been kept yet, so there is nothing to explain a payment without postings: such a payment counts as missing.
        await using (var exists = ledger.CreateCommand("SELECT to_regclass('rejected_events') IS NOT NULL"))
        {
            if (!(bool)(await exists.ExecuteScalarAsync(cancellationToken))!)
            {
                Console.WriteLine("Ledger verification: no table rejected_events, this version of Ledger.Service has not started on the database yet.");
                return new RejectedPayments([], [], 0, 0);
            }
        }

        await using var command = ledger.CreateCommand("SELECT payload, resolved_at IS NOT NULL FROM rejected_events");
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        var unresolved = new HashSet<Guid>();
        var resolved = new HashSet<Guid>();
        long unresolvedCount = 0, unreadableCount = 0;

        while (await reader.ReadAsync(cancellationToken))
        {
            var id = reader.IsDBNull(0) ? null : PaymentIdOf(reader.GetFieldValue<byte[]>(0));

            if (reader.GetBoolean(1))
            {
                if (id is { } known)
                    resolved.Add(known);

                continue;
            }

            unresolvedCount++;
            if (id is { } named)
                unresolved.Add(named);
            else
                unreadableCount++;
        }

        return new RejectedPayments(unresolved, resolved, unresolvedCount, unreadableCount);
    }

    /// <summary>
    /// The payment a rejected event names; null if it does not. Not read as a PaymentCaptured: another field of the event is
    /// wrong, and it would take the id with it.
    /// </summary>
    private static Guid? PaymentIdOf(byte[] payload)
    {
        try
        {
            using var json = JsonDocument.Parse(payload);

            return json.RootElement.ValueKind == JsonValueKind.Object
                && json.RootElement.TryGetProperty("paymentId", out var property)
                && property.ValueKind == JsonValueKind.String
                && property.TryGetGuid(out var id)
                    ? id
                    : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>A complete count and the first few of what was counted.</summary>
    private sealed class Sample
    {
        private readonly List<string> items = [];

        public long Count { get; private set; }

        public IReadOnlyList<string> Items => items;

        public void Add(string item)
        {
            Count++;
            if (items.Count < SampleSize)
                items.Add(item);
        }
    }
}
