using History.Service.History;
using History.Service.Tests.Infrastructure;
using System.Diagnostics;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;
using MongoDB.Driver.Core.Events;
using Npgsql;
using Testcontainers.PostgreSql;

namespace History.Service.Tests;

[Collection("Mongo")]
public sealed class HistoryBackfillTests(MongoFixture mongo)
{
    [Fact]
    public async Task Restores_Final_Payments_In_Batches_And_Is_Safe_To_Repeat()
    {
        var ct = TestContext.Current.CancellationToken;

        await using var postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
        await postgres.StartAsync(ct);
        await using var db = NpgsqlDataSource.Create(postgres.GetConnectionString());

        await using (var setup = db.CreateCommand("""
            CREATE TABLE payments (
                id uuid PRIMARY KEY, merchant_id bigint NOT NULL, amount bigint NOT NULL,
                fee bigint, currency char(3) NOT NULL, status text NOT NULL,
                created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL
            );
            INSERT INTO payments
            SELECT md5(n::text)::uuid, 42, 1000 + n,
                   CASE WHEN n % 3 = 0 THEN 20 ELSE NULL END,
                   'RUB', (ARRAY['captured', 'declined', 'voided'])[1 + n % 3],
                   '2026-01-01T00:00:00.123456Z'::timestamptz + n * interval '1 microsecond',
                   '2026-01-02T00:00:00.234567Z'::timestamptz
            FROM generate_series(1, 505) AS n;
            INSERT INTO payments VALUES
              ('00000000-0000-0000-0000-000000000000', 99, 100, 2, 'RUB', 'captured',
               '2026-01-01T00:00:00.123456Z', '2026-01-02T00:00:00.234567Z'),
              ('ffffffff-ffff-ffff-ffff-ffffffffffff', 99, 100, NULL, 'RUB', 'created',
               '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'),
              ('eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee', 99, 100, NULL, 'RUB', 'authorized',
               '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
            """))
        {
            await setup.ExecuteNonQueryAsync(ct);
        }

        var store = mongo.NewStore(out var client);

        using (client)
        {
            await store.EnsureIndexesAsync(ct);
            var backfill = new HistoryBackfill(db, store);

            var repeatedEvent = new PaymentDocument(Guid.Empty, 99, 100, 2, "RUB", "captured",
                new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero).AddTicks(1_234_560),
                new DateTimeOffset(2026, 1, 2, 0, 0, 0, TimeSpan.Zero).AddTicks(2_345_670));

            // One event arrived before the CLI was started: the other documents must be restored from PostgreSQL.
            await store.WriteAsync([repeatedEvent], ct);

            var processInfo = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true };

            processInfo.ArgumentList.Add(typeof(HistoryBackfill).Assembly.Location);
            processInfo.ArgumentList.Add("--backfill");
            processInfo.Environment["ConnectionStrings__Payments"] = postgres.GetConnectionString();
            processInfo.Environment["ConnectionStrings__History"] = mongo.ConnectionString;
            processInfo.Environment["History__Database"] = store.Payments.Database.DatabaseNamespace.DatabaseName;

            using var process = Process.Start(processInfo) ?? throw new InvalidOperationException("Could not start backfill.");
            var stdout = process.StandardOutput.ReadToEndAsync(ct);
            var stderr = process.StandardError.ReadToEndAsync(ct);
            await process.WaitForExitAsync(ct);
            
            Assert.True(process.ExitCode == 0, await stderr);
            Assert.Contains("History backfill completed: 506 payments processed.", await stdout);
            var rerun = backfill.RunAsync(ct);
            await Task.WhenAll(rerun, store.WriteAsync([repeatedEvent], ct));
            Assert.Equal(506, await rerun);
            var missing = Builders<BsonDocument>.Filter.Eq("_id", new BsonBinaryData(Guid.Empty, GuidRepresentation.Standard));
            Assert.Equal(1, (await store.Payments.DeleteOneAsync(missing, ct)).DeletedCount);
            Assert.Equal(506, await backfill.RunAsync(ct));
            var documents = await store.Payments.Find(FilterDefinition<BsonDocument>.Empty).ToListAsync(ct);
            Assert.Equal(506, documents.Count);
            var restored = documents.Select(PaymentDocument.FromBson).ToDictionary(item => item.PaymentId);
            Assert.True(restored.ContainsKey(Guid.Empty));
            Assert.DoesNotContain(Guid.Parse("ffffffff-ffff-ffff-ffff-ffffffffffff"), restored.Keys);
            Assert.DoesNotContain(Guid.Parse("eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee"), restored.Keys);

            await using var query = db.CreateCommand("""
                SELECT id, merchant_id, amount, fee, currency, status, created_at, updated_at
                FROM payments WHERE status IN ('captured', 'declined', 'voided')
                """);

            await using var reader = await query.ExecuteReaderAsync(ct);

            while (await reader.ReadAsync(ct))
            {
                var document = restored[reader.GetGuid(0)];
                Assert.Equal(reader.GetInt64(1), document.MerchantId);
                Assert.Equal(reader.GetInt64(2), document.Amount);
                Assert.Equal(reader.IsDBNull(3) ? null : reader.GetInt64(3), document.Fee);
                Assert.Equal(reader.GetString(4), document.Currency);
                Assert.Equal(reader.GetString(5), document.Status);
                Assert.Equal(reader.GetFieldValue<DateTimeOffset>(6), document.CreatedAt);
                var final = reader.GetFieldValue<DateTimeOffset>(7);
                Assert.Equal(final.AddTicks(-(final.UtcTicks % TimeSpan.TicksPerMillisecond)), document.FinalizedAt);
            }

            // Stop the first write after PostgreSQL has read the first batch and established its snapshot.
            var firstWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var continueWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var writeSeen = 0;
            var mongoSettings = MongoClientSettings.FromConnectionString(mongo.ConnectionString);

            mongoSettings.ClusterConfigurator = cluster => cluster.Subscribe<CommandStartedEvent>(eventData =>
            {
                if (eventData.CommandName == "update" && Interlocked.Exchange(ref writeSeen, 1) == 0)
                {
                    firstWrite.TrySetResult();
                    continueWrite.Task.GetAwaiter().GetResult();
                }
            });

            using var snapshotClient = new MongoClient(mongoSettings);

            var snapshotStore = new HistoryStore(snapshotClient,
                Options.Create(new HistoryOptions { Database = $"snapshot_{Guid.NewGuid():N}" }));

            var snapshotRun = Task.Run(() => new HistoryBackfill(db, snapshotStore).RunAsync(ct), ct);

            try
            {
                await firstWrite.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);

                await using var change = db.CreateCommand("""
                    UPDATE payments SET status = 'declined'
                    WHERE id = 'ffffffff-ffff-ffff-ffff-ffffffffffff';
                    INSERT INTO payments VALUES
                      ('dddddddd-dddd-dddd-dddd-dddddddddddd', 99, 100, NULL, 'RUB', 'voided',
                       '2026-01-01T00:00:00Z', '2026-01-02T00:00:00Z');
                    """);

                await change.ExecuteNonQueryAsync(ct);
            }
            finally
            {
                continueWrite.TrySetResult();
            }

            Assert.Equal(506, await snapshotRun);

            Assert.Equal(506, await snapshotStore.Payments.CountDocumentsAsync(
                FilterDefinition<BsonDocument>.Empty, cancellationToken: ct));

            Assert.Equal(508, await new HistoryBackfill(db, snapshotStore).RunAsync(ct));
        }
    }
}
