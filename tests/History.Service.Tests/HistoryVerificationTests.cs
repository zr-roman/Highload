using History.Service.History;
using History.Service.Tests.Infrastructure;
using MongoDB.Bson;
using MongoDB.Driver;
using MongoDB.Driver.Core.Events;
using Microsoft.Extensions.Options;
using Npgsql;
using Testcontainers.PostgreSql;

namespace History.Service.Tests;

[Collection("Mongo")]
public sealed class HistoryVerificationTests(MongoFixture mongo)
{
    private const int FinalRows = 1203;
    private static readonly Guid NotFinal = Guid.Parse("ffffffff-ffff-ffff-ffff-ffffffffffff");

    [Fact]
    public async Task A_History_Written_By_The_Backfill_Verifies_Clean()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = await StartPostgresAsync(ct);
        await using var db = NpgsqlDataSource.Create(postgres.GetConnectionString());
        var store = await FilledStoreAsync(db, ct);

        var report = await new HistoryVerification(db, store).RunAsync(TimeSpan.Zero, ct);

        Assert.True(report.Ok);
        // More than two batches of 500: the keyset of both passes crosses batch borders.
        Assert.Equal(FinalRows, report.PostgresFinal);
        Assert.Equal(FinalRows, report.MongoDocuments);
        Assert.Equal(FinalRows, report.Matched);
        Assert.Equal(0, report.Missing + report.Mismatched + report.Orphans + report.CaughtUpWhileWaiting + report.NewerThanSnapshot);
    }

    [Fact]
    public async Task A_Lost_A_Changed_And_A_Stray_Document_Are_Each_Reported()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = await StartPostgresAsync(ct);
        await using var db = NpgsqlDataSource.Create(postgres.GetConnectionString());
        var store = await FilledStoreAsync(db, ct);

        var all = (await store.Payments.Find(FilterDefinition<BsonDocument>.Empty).ToListAsync(ct))
            .Select(PaymentDocument.FromBson).OrderBy(document => document.PaymentId).ToList();

        var lost = all[10].PaymentId;
        var changed = all[700].PaymentId;
        var stray = Guid.NewGuid();

        await store.Payments.DeleteOneAsync(IdFilter(lost), ct);
        await store.Payments.UpdateOneAsync(IdFilter(changed), Builders<BsonDocument>.Update.Inc("amount", 1L), cancellationToken: ct);

        var created = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        // One for a payment that PostgreSQL has not got at all, one for a payment that is not final there.
        await store.WriteAsync([
            new PaymentDocument(stray, 7, 100, null, "RUB", "declined", created, created),
            new PaymentDocument(NotFinal, 99, 100, null, "RUB", "declined", created, created)], ct);

        var report = await new HistoryVerification(db, store).RunAsync(TimeSpan.Zero, ct);

        Assert.False(report.Ok);
        Assert.Equal(1, report.Missing);
        Assert.Equal(lost.ToString(), Assert.Single(report.MissingSample));
        Assert.Equal(1, report.Mismatched);
        Assert.Equal($"{changed}: amount", Assert.Single(report.MismatchedSample));
        Assert.Equal(2, report.Orphans);
        Assert.Contains(stray.ToString(), report.OrphanSample);
        Assert.Contains(NotFinal.ToString(), report.OrphanSample);
        Assert.Equal(FinalRows - 2, report.Matched);
        Assert.Equal(FinalRows - 1 + 2, report.MongoDocuments);
    }

    [Fact]
    public async Task A_Row_Without_A_Document_Gets_The_Settle_Time_Before_It_Counts_As_Lost()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = await StartPostgresAsync(ct);
        await using var db = NpgsqlDataSource.Create(postgres.GetConnectionString());
        var store = await FilledStoreAsync(db, ct);

        var first = (await store.Payments.Find(FilterDefinition<BsonDocument>.Empty).Sort(Builders<BsonDocument>.Sort.Ascending("_id"))
            .Limit(1).ToListAsync(ct)).Select(PaymentDocument.FromBson).Single();

        await store.Payments.DeleteOneAsync(IdFilter(first.PaymentId), ct);

        // The consumer writes the event a moment after the verification has looked.
        var consumer = Task.Run(async () =>
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            await store.WriteAsync([first], ct);
        }, ct);

        var report = await new HistoryVerification(db, store).RunAsync(TimeSpan.FromSeconds(10), ct);
        await consumer;

        // Either it was written before pass 1 reached the row or during the settle time: never «missing».
        Assert.True(report.Ok);
        Assert.Equal(0, report.Missing);
        Assert.Equal(FinalRows, report.Matched);
    }

    [Fact]
    public async Task No_Transaction_Stays_Open_While_The_Consumer_Is_Given_The_Settle_Time()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = await StartPostgresAsync(ct);
        await using var db = NpgsqlDataSource.Create(postgres.GetConnectionString());
        var store = await FilledStoreAsync(db, ct);

        var first = (await store.Payments.Find(FilterDefinition<BsonDocument>.Empty).Limit(1).ToListAsync(ct))
            .Select(PaymentDocument.FromBson).Single();
        await store.Payments.DeleteOneAsync(IdFilter(first.PaymentId), ct);

        var firstFind = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var continueFind = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var findSeen = 0;
        var settings = MongoClientSettings.FromConnectionString(mongo.ConnectionString);
        settings.ClusterConfigurator = cluster => cluster.Subscribe<CommandStartedEvent>(eventData =>
        {
            if (eventData.CommandName == "find" && Interlocked.Exchange(ref findSeen, 1) == 0)
            {
                firstFind.TrySetResult();
                continueFind.Task.GetAwaiter().GetResult();
            }
        });
        using var verifierClient = new MongoClient(settings);
        var verifierStore = new HistoryStore(verifierClient, Options.Create(new HistoryOptions
        {
            Database = store.Payments.Database.DatabaseNamespace.DatabaseName,
        }));

        // Far longer than the test: the verification is still waiting when the transactions are counted.
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var verification = Task.Run(() => new HistoryVerification(db, verifierStore).RunAsync(TimeSpan.FromMinutes(10), stop.Token), ct);

        try
        {
            // The snapshot is open during the passes, so the count below does see it.
            await firstFind.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
            Assert.Equal(1, await OpenTransactionsAsync(db, ct));
            continueFind.TrySetResult();

            using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
            limit.CancelAfter(TimeSpan.FromSeconds(30));
            while (await OpenTransactionsAsync(db, limit.Token) > 0)
                await Task.Delay(TimeSpan.FromMilliseconds(50), limit.Token);

            Assert.False(verification.IsCompleted);
        }
        finally
        {
            continueFind.TrySetResult();
            await stop.CancelAsync();
        }

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => verification);
    }

    [Fact]
    public async Task Payment_Finalised_After_Snapshot_Is_Not_Reported_As_An_Orphan()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = await StartPostgresAsync(ct);
        await using var db = NpgsqlDataSource.Create(postgres.GetConnectionString());
        var store = await FilledStoreAsync(db, ct);
        var firstFind = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var continueFind = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var findSeen = 0;
        var settings = MongoClientSettings.FromConnectionString(mongo.ConnectionString);
        settings.ClusterConfigurator = cluster => cluster.Subscribe<CommandStartedEvent>(eventData =>
        {
            if (eventData.CommandName == "find" && Interlocked.Exchange(ref findSeen, 1) == 0)
            {
                firstFind.TrySetResult();
                continueFind.Task.GetAwaiter().GetResult();
            }
        });
        using var verifierClient = new MongoClient(settings);
        var verifierStore = new HistoryStore(verifierClient, Options.Create(new HistoryOptions
        {
            Database = store.Payments.Database.DatabaseNamespace.DatabaseName,
        }));
        var verification = Task.Run(() => new HistoryVerification(db, verifierStore).RunAsync(TimeSpan.Zero, ct), ct);

        try
        {
            // The first MongoDB read follows the first PostgreSQL read, which establishes the repeatable-read snapshot.
            await firstFind.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
            await using var change = db.CreateCommand("""
                UPDATE payments SET status = 'declined', updated_at = '2026-01-02T00:00:00Z'
                WHERE id = 'ffffffff-ffff-ffff-ffff-ffffffffffff'
                """);
            Assert.Equal(1, await change.ExecuteNonQueryAsync(ct));
            var created = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
            var final = new DateTimeOffset(2026, 1, 2, 0, 0, 0, TimeSpan.Zero);
            await store.WriteAsync([new PaymentDocument(NotFinal, 99, 100, null, "RUB", "declined", created, final)], ct);
        }
        finally
        {
            continueFind.TrySetResult();
        }

        var report = await verification;
        Assert.True(report.Ok);
        Assert.Equal(FinalRows, report.PostgresFinal);
        Assert.Equal(FinalRows, report.Matched);
        Assert.Equal(FinalRows + 1, report.MongoDocuments);
        Assert.Equal(1, report.NewerThanSnapshot);
        Assert.Equal(0, report.Orphans);
    }

    [Fact]
    public void A_Difference_Of_A_Field_Is_Named_And_A_Microsecond_Of_The_Final_Time_Is_Not_One()
    {
        var created = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero).AddTicks(1_234_560);
        var final = new DateTimeOffset(2026, 1, 2, 0, 0, 0, TimeSpan.Zero).AddTicks(2_345_670);
        var row = new PaymentDocument(Guid.NewGuid(), 42, 1000, 20, "RUB", "captured", created, final);

        // A BSON date holds milliseconds: the document keeps the final time cut to them.
        var cut = row with { FinalizedAt = final.AddTicks(-(final.UtcTicks % TimeSpan.TicksPerMillisecond)) };
        Assert.Empty(HistoryVerification.Differences(row, cut));

        var other = row with { Amount = 1001, Fee = null, Status = "voided", CreatedAt = created.AddTicks(10) };
        Assert.Equal("amount, fee, status, createdAt", string.Join(", ", HistoryVerification.Differences(row, other)));
    }

    private static FilterDefinition<BsonDocument> IdFilter(Guid id) =>
        Builders<BsonDocument>.Filter.Eq("_id", new BsonBinaryData(id, GuidRepresentation.Standard));

    /// <summary>Transactions of the other sessions of this database.</summary>
    private static async Task<long> OpenTransactionsAsync(NpgsqlDataSource db, CancellationToken ct)
    {
        await using var command = db.CreateCommand("""
            SELECT count(*) FROM pg_stat_activity
            WHERE datname = current_database() AND backend_type = 'client backend'
              AND pid <> pg_backend_pid() AND xact_start IS NOT NULL
            """);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<PostgreSqlContainer> StartPostgresAsync(CancellationToken ct)
    {
        var postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
        await postgres.StartAsync(ct);
        return postgres;
    }

    /// <summary>1200 final payments plus three more, one of them a UUID of zeros, and two that are not final.</summary>
    private async Task<HistoryStore> FilledStoreAsync(NpgsqlDataSource db, CancellationToken ct)
    {
        await using (var setup = db.CreateCommand("""
            CREATE TABLE payments (
                id uuid PRIMARY KEY, merchant_id bigint NOT NULL, amount bigint NOT NULL,
                fee bigint, currency char(3) NOT NULL, status text NOT NULL,
                created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL
            );
            INSERT INTO payments
            SELECT md5(n::text)::uuid, 42 + n % 5, 1000 + n,
                   CASE WHEN n % 3 = 0 THEN 20 ELSE NULL END,
                   'RUB', (ARRAY['captured', 'declined', 'voided'])[1 + n % 3],
                   '2026-01-01T00:00:00.123456Z'::timestamptz + n * interval '1 microsecond',
                   '2026-01-02T00:00:00.234567Z'::timestamptz
            FROM generate_series(1, 1200) AS n;
            INSERT INTO payments VALUES
              ('00000000-0000-0000-0000-000000000000', 99, 100, 2, 'RUB', 'captured',
               '2026-01-01T00:00:00.123456Z', '2026-01-02T00:00:00.234567Z'),
              ('ffffffff-ffff-ffff-ffff-ffffffffffff', 99, 100, NULL, 'RUB', 'created',
               '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'),
              ('eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee', 99, 100, NULL, 'RUB', 'authorized',
               '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'),
              ('dddddddd-dddd-dddd-dddd-dddddddddddd', 99, 100, NULL, 'RUB', 'voided',
               '2026-01-01T00:00:00Z', '2026-01-02T00:00:00Z'),
              ('cccccccc-cccc-cccc-cccc-cccccccccccc', 99, 100, NULL, 'RUB', 'declined',
               '2026-01-01T00:00:00Z', '2026-01-02T00:00:00Z');
            """))
        {
            await setup.ExecuteNonQueryAsync(ct);
        }

        var store = mongo.NewStore(out _);
        await store.EnsureIndexesAsync(ct);
        await new HistoryBackfill(db, store).RunAsync(ct);
        return store;
    }
}
