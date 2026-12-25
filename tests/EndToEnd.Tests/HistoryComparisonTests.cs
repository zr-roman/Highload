using Contracts;
using EndToEnd.Tests.Infrastructure;
using History.Service.History;
using Microsoft.Extensions.Options;
using MongoDB.Driver;
using Npgsql;
using Payments.Api.Payments;
using Testcontainers.MongoDb;

namespace EndToEnd.Tests;

[Collection("Platform")]
public sealed class HistoryComparisonTests(PlatformFixture platform)
{
    [Fact]
    public async Task Finalized_Payments_Have_The_Same_Pages_In_Both_Databases()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var mongo = new MongoDbBuilder("mongo:8.0").Build();
        await mongo.StartAsync(ct);
        using var client = new MongoClient(mongo.GetConnectionString());
        var history = new HistoryStore(client, Options.Create(new HistoryOptions { Database = "comparison" }));
        await history.EnsureIndexesAsync(ct);
        var merchant = Random.Shared.NextInt64(10_000_000, 20_000_000);
        try
        {
            var start = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
            var documents = new List<PaymentDocument>();
            for (var i = 0; i < 18; i++)
            {
                var status = new[] { "captured", "declined", "voided" }[i % 3];
                var item = new PaymentDocument(Guid.NewGuid(), merchant, 1000 + i,
                    status == "captured" ? 20 : null, "RUB", status,
                    start.AddTicks(i / 3 * TimeSpan.TicksPerMicrosecond), start);
                documents.Add(item);
                await using var command = platform.PaymentsDb.CreateCommand("""
                    INSERT INTO payments (id, merchant_id, idempotency_key, request_hash, amount, currency, fee, status, created_at)
                    VALUES ($1, $2, $1::text, 'test', $3, $4, $5, $6, $7)
                    """);
                command.Parameters.AddWithValue(item.PaymentId);
                command.Parameters.AddWithValue(item.MerchantId);
                command.Parameters.AddWithValue(item.Amount);
                command.Parameters.AddWithValue(item.Currency);
                command.Parameters.Add(new NpgsqlParameter { Value = (object?)item.Fee ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint });
                command.Parameters.AddWithValue(item.Status);
                command.Parameters.AddWithValue(item.CreatedAt);
                await command.ExecuteNonQueryAsync(ct);
            }

            await history.WriteAsync(documents, ct);
            var postgres = new PaymentList(platform.PaymentsDb);
            foreach (var status in new string?[] { null, "captured", "declined", "voided", "created" })
            {
                var query = new PaymentListQuery(merchant, start, start.AddSeconds(1), status, null, 2);
                for (var pageNumber = 0; ; pageNumber++)
                {
                    Assert.True(pageNumber < 20);
                    var expected = await postgres.PageAsync(query, ct);
                    var actual = await history.ListAsync(query, ct);
                    Assert.Equal(expected.Items, actual.Items);
                    Assert.Equal(expected.NextCursor, actual.NextCursor);
                    if (expected.NextCursor is null)
                        break;
                    query = query with { After = PaymentListCursor.TryDecode(expected.NextCursor) };
                }
            }
        }
        finally
        {
            await using var cleanup = platform.PaymentsDb.CreateCommand("DELETE FROM payments WHERE merchant_id = $1");
            cleanup.Parameters.AddWithValue(merchant);
            await cleanup.ExecuteNonQueryAsync(CancellationToken.None);
        }
    }
}
