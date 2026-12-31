using System.Data;
using MongoDB.Bson;
using MongoDB.Driver;
using Npgsql;

namespace History.Service.History;

/// <summary>What <see cref="HistoryVerification"/> found. Lists hold a sample of the ids; the counts are complete.</summary>
/// <param name="PostgresFinal">Final payments in the PostgreSQL snapshot.</param>
/// <param name="MongoDocuments">
/// Documents of the history that the second pass walked, before the settle time: one written during it may not be counted.
/// </param>
/// <param name="Matched">Payments whose document says the same as the row, field by field.</param>
/// <param name="Missing">Rows with no document, still after the settle time: the history lost them.</param>
/// <param name="Mismatched">Rows whose document differs: a field that should never differ.</param>
/// <param name="Orphans">Documents of payments that PostgreSQL has not got in a final status, not even now.</param>
/// <param name="CaughtUpWhileWaiting">
/// The part of Matched whose documents the consumer wrote during the settle time. A late document that differs is only in
/// Mismatched.
/// </param>
/// <param name="NewerThanSnapshot">Documents of payments that became final after the snapshot: not an error.</param>
public sealed record VerificationReport(
    long PostgresFinal,
    long MongoDocuments,
    long Matched,
    long Missing,
    long Mismatched,
    long Orphans,
    long CaughtUpWhileWaiting,
    long NewerThanSnapshot,
    IReadOnlyList<string> MissingSample,
    IReadOnlyList<string> MismatchedSample,
    IReadOnlyList<string> OrphanSample)
{
    public bool Ok => Missing == 0 && Mismatched == 0 && Orphans == 0;
}

/// <summary>
/// Compares every final payment of PostgreSQL with its document in the history, both ways, field by field. The history
/// is a copy that keeps no guarantee (README, "Guarantees and their cost"), so this is how one knows that the copy is whole
/// after a backfill, an outage of MongoDB, or a consumer that fell behind.
/// </summary>
/// <remarks>
/// <para>
/// One REPEATABLE READ snapshot for both passes, as in <see cref="HistoryBackfill"/>: a payment that becomes final
/// during the run is not in it, so it can neither be «missing» nor change the count. While it is open, VACUUM cannot
/// reclaim the old versions of rows, so it is closed before the settle time.
/// </para>
/// <para>
/// A row without a document is not yet an error: its event may still be in Kafka. The first pass collects the
/// ids of such rows, and after both passes and <c>settle</c> they are looked up again; only those still absent are
/// reported. Their rows are read anew, without the snapshot: a final payment never changes. A document without a row in
/// the snapshot is looked up once more outside it: a payment that is final now was just finalised after the snapshot
/// (not an error), one that is not final at all is an orphan.
/// </para>
/// <para>
/// A document is written whole from one event and never updated, so any difference between a document and its row is
/// a defect, not a delay. finalizedAt is compared to the millisecond: a BSON date holds no more.
/// </para>
/// </remarks>
public sealed class HistoryVerification(NpgsqlDataSource postgres, HistoryStore history)
{
    public const int BatchSize = 500;
    private const int SampleSize = 20;

    public async Task<VerificationReport> RunAsync(TimeSpan settle, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);

        long postgresFinal = 0, matched = 0, mismatched = 0;
        var absent = new List<Guid>();   // ids alone: with the history lost, this is every final payment
        var mismatchedSample = new List<string>();
        Guid? after = null;

        // Pass 1: every row of the snapshot must have its document.
        while (true)
        {
            var batch = await ReadRowsAsync(connection, transaction, after, cancellationToken);
            if (batch.Count == 0)
                break;

            postgresFinal += batch.Count;
            after = batch[^1].PaymentId;

            var documents = await FindDocumentsAsync(batch.Select(row => row.PaymentId), cancellationToken);

            foreach (var row in batch)
            {
                if (!documents.TryGetValue(row.PaymentId, out var document))
                {
                    absent.Add(row.PaymentId);
                    continue;
                }

                var differences = Differences(row, document);
                if (differences.Count == 0)
                {
                    matched++;
                    continue;
                }

                mismatched++;
                if (mismatchedSample.Count < SampleSize)
                    mismatchedSample.Add($"{row.PaymentId}: {string.Join(", ", differences)}");
            }

            Console.WriteLine($"History verification, rows: {postgresFinal} checked, {absent.Count} without a document, {mismatched} differ.");
        }

        // Pass 2: every document must have its row. The same snapshot, so «no row» means «not final when it began».
        long mongoDocuments = 0, orphans = 0, newer = 0;
        var orphanSample = new List<string>();
        BsonBinaryData? last = null;

        while (true)
        {
            var filter = last is null
                ? FilterDefinition<BsonDocument>.Empty
                : Builders<BsonDocument>.Filter.Gt("_id", last);

            var ids = await history.Payments.Find(filter)
                .Sort(Builders<BsonDocument>.Sort.Ascending("_id"))
                .Project(Builders<BsonDocument>.Projection.Include("_id"))
                .Limit(BatchSize)
                .ToListAsync(cancellationToken);

            if (ids.Count == 0)
                break;

            mongoDocuments += ids.Count;
            last = ids[^1]["_id"].AsBsonBinaryData;

            var batchIds = ids.Select(document => document["_id"].AsBsonBinaryData.ToGuid(GuidRepresentation.Standard)).ToArray();
            var inSnapshot = await FinalIdsAsync(connection, transaction, batchIds, cancellationToken);
            var notInSnapshot = batchIds.Where(id => !inSnapshot.Contains(id)).ToArray();

            if (notInSnapshot.Length == 0)
                continue;

            // Outside the snapshot: final now means finalised after it began.
            var finalNow = await FinalIdsAsync(connection: null, transaction: null, notInSnapshot, cancellationToken);

            foreach (var id in notInSnapshot)
            {
                if (finalNow.Contains(id))
                {
                    newer++;
                    continue;
                }

                orphans++;

                if (orphanSample.Count < SampleSize)
                    orphanSample.Add(id.ToString());
            }
        }

        await transaction.CommitAsync(cancellationToken);

        // Rows without a document: give the consumer the settle time, then look again. The snapshot is closed by now.
        long caughtUp = 0;
        long missing = 0;
        var missingSample = new List<string>();

        if (absent.Count > 0 && settle > TimeSpan.Zero)
        {
            Console.WriteLine($"History verification: {absent.Count} rows have no document yet, waiting {settle.TotalSeconds:0} s for the consumer.");
            await Task.Delay(settle, cancellationToken);
        }

        foreach (var chunk in absent.Chunk(BatchSize))
        {
            var documents = await FindDocumentsAsync(chunk, cancellationToken);
            var rows = await FinalRowsAsync([.. documents.Keys], cancellationToken);

            foreach (var id in chunk)
            {
                if (!documents.TryGetValue(id, out var document))
                {
                    missing++;
                    if (missingSample.Count < SampleSize)
                        missingSample.Add(id.ToString());

                    continue;
                }

                // Payments.Api never takes a final status back: without the row, somebody has changed the table by hand.
                var differences = rows.TryGetValue(id, out var row) ? Differences(row, document) : ["not final any more"];
                if (differences.Count == 0)
                {
                    caughtUp++;
                    matched++;
                    continue;
                }

                mismatched++;
                if (mismatchedSample.Count < SampleSize)
                    mismatchedSample.Add($"{id}: {string.Join(", ", differences)}");
            }
        }

        return new VerificationReport(postgresFinal, mongoDocuments, matched, missing, mismatched, orphans, caughtUp, newer,
            missingSample, mismatchedSample, orphanSample);
    }

    /// <summary>The fields in which the document is not what the row says; empty when they agree.</summary>
    public static IReadOnlyList<string> Differences(PaymentDocument row, PaymentDocument document)
    {
        var differences = new List<string>();

        if (row.MerchantId != document.MerchantId) differences.Add("merchantId");
        if (row.Amount != document.Amount) differences.Add("amount");
        if (row.Fee != document.Fee) differences.Add("fee");
        if (row.Currency != document.Currency) differences.Add("currency");
        if (row.Status != document.Status) differences.Add("status");
        if (PaymentDocument.Microseconds(row.CreatedAt) != PaymentDocument.Microseconds(document.CreatedAt)) differences.Add("createdAt");
        if (Milliseconds(row.FinalizedAt) != Milliseconds(document.FinalizedAt)) differences.Add("finalizedAt");

        return differences;
    }

    private static long Milliseconds(DateTimeOffset time) =>
        (time.UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) / TimeSpan.TicksPerMillisecond;

    private async Task<Dictionary<Guid, PaymentDocument>> FindDocumentsAsync(IEnumerable<Guid> ids, CancellationToken cancellationToken)
    {
        var keys = ids.Select(id => new BsonBinaryData(id, GuidRepresentation.Standard)).ToList();
        var found = await history.Payments.Find(Builders<BsonDocument>.Filter.In("_id", keys)).ToListAsync(cancellationToken);
        return found.Select(PaymentDocument.FromBson).ToDictionary(document => document.PaymentId);
    }

    private static async Task<List<PaymentDocument>> ReadRowsAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, Guid? after, CancellationToken cancellationToken)
    {
        // The same statement as the backfill: what it copies is what this checks.
        var predicate = after.HasValue ? "AND id > $1" : "";

        await using var command = new NpgsqlCommand($"""
            SELECT id, merchant_id, amount, fee, currency, status, created_at, updated_at
            FROM payments
            WHERE status IN ('captured', 'declined', 'voided') {predicate}
            ORDER BY id
            LIMIT {BatchSize}
            """, connection, transaction);

        if (after is { } id)
            command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });

        var batch = new List<PaymentDocument>(BatchSize);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            batch.Add(ReadRow(reader));
        }

        return batch;
    }

    /// <summary>Those of the payments that are final now, outside the snapshot.</summary>
    private async Task<Dictionary<Guid, PaymentDocument>> FinalRowsAsync(Guid[] ids, CancellationToken cancellationToken)
    {
        var rows = new Dictionary<Guid, PaymentDocument>(ids.Length);
        if (ids.Length == 0)
            return rows;

        await using var command = postgres.CreateCommand("""
            SELECT id, merchant_id, amount, fee, currency, status, created_at, updated_at
            FROM payments
            WHERE id = ANY($1) AND status IN ('captured', 'declined', 'voided')
            """);
        command.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = ids });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            var row = ReadRow(reader);
            rows.Add(row.PaymentId, row);
        }

        return rows;
    }

    private static PaymentDocument ReadRow(NpgsqlDataReader reader) => new(
        reader.GetGuid(0), reader.GetInt64(1), reader.GetInt64(2),
        reader.IsDBNull(3) ? null : reader.GetInt64(3),
        reader.GetString(4), reader.GetString(5),
        reader.GetFieldValue<DateTimeOffset>(6), reader.GetFieldValue<DateTimeOffset>(7));

    /// <summary>Which of the ids are final payments: in the snapshot of the transaction, or, with none, as of now.</summary>
    private async Task<HashSet<Guid>> FinalIdsAsync(
        NpgsqlConnection? connection, NpgsqlTransaction? transaction, Guid[] ids, CancellationToken cancellationToken)
    {
        const string sql = "SELECT id FROM payments WHERE id = ANY($1) AND status IN ('captured', 'declined', 'voided')";

        await using var command = connection is null
            ? postgres.CreateCommand(sql)
            : new NpgsqlCommand(sql, connection, transaction);

        command.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = ids });

        var found = new HashSet<Guid>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
            found.Add(reader.GetGuid(0));

        return found;
    }
}
