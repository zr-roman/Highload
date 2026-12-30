using System.Text.Json;
using Contracts;
using History.Service.Consuming;
using History.Service.History;
using History.Service.Tests.Infrastructure;
using MongoDB.Bson;
using MongoDB.Driver;

namespace History.Service.Tests;

/// <summary>
/// The documents of the history in MongoDB (HistoryStore) and the events they are made of: a document per payment,
/// a repeat writes the same one, and the times keep the microseconds of PostgreSQL.
/// </summary>
[Collection("Mongo")]
public sealed class HistoryStoreTests(MongoFixture mongo)
{
    private static readonly DateTimeOffset Created = new DateTimeOffset(2026, 11, 24, 12, 0, 0, TimeSpan.Zero).AddTicks(1_234_560);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Repeated_Event_Leaves_One_Document()
    {
        var store = mongo.NewStore(out _);
        var payment = Captured();

        await store.WriteAsync([payment], Ct);
        await store.WriteAsync([payment, payment], Ct);     // a batch read again after a failure, with a repeat in it

        var document = Assert.Single(await AllAsync(store));
        Assert.Equal(Stored(payment), PaymentDocument.FromBson(document));
    }

    [Fact]
    public async Task Batch_Of_Many_Payments_Is_Written_In_One_Go()
    {
        var store = mongo.NewStore(out _);
        var payments = Enumerable.Range(0, 1_000).Select(i => Captured(amount: 1_000 + i)).ToList();

        await store.WriteAsync(payments, Ct);

        Assert.Equal(1_000, await store.Payments.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: Ct));
    }

    [Fact]
    public async Task Document_Keeps_What_The_Event_Says_To_The_Microsecond()
    {
        var store = mongo.NewStore(out _);
        var captured = new PaymentCaptured(Guid.CreateVersion7(), 42, 150_000, 3_000, "RUB", Created.AddSeconds(1), Created);
        var voided = new PaymentFinalized(Guid.CreateVersion7(), 42, 150_000, "RUB", PaymentFinalStatus.Voided, Created, Created.AddSeconds(2));

        await store.WriteAsync(
        [
            HistoryConsumer.Parse(Topics.PaymentsCaptured, JsonSerializer.Serialize(captured, ContractsJson.Default.PaymentCaptured)),
            HistoryConsumer.Parse(Topics.PaymentsFinalized, JsonSerializer.Serialize(voided, ContractsJson.Default.PaymentFinalized)),
        ], Ct);

        var documents = (await AllAsync(store)).Select(PaymentDocument.FromBson).ToDictionary(document => document.PaymentId);

        Assert.Equal(
            Stored(new PaymentDocument(captured.PaymentId, 42, 150_000, 3_000, "RUB", "captured", Created, Created.AddSeconds(1))),
            documents[captured.PaymentId]);

        Assert.Equal(
            Stored(new PaymentDocument(voided.PaymentId, 42, 150_000, null, "RUB", "voided", Created, Created.AddSeconds(2))),
            documents[voided.PaymentId]);

        Assert.Equal(Created, documents[voided.PaymentId].CreatedAt);       // the microseconds of created_at are kept
    }

    [Fact]
    public async Task Index_Of_The_List_Is_There_And_A_Second_Start_Changes_Nothing()
    {
        var store = mongo.NewStore(out _);

        await store.EnsureIndexesAsync(Ct);
        await store.EnsureIndexesAsync(Ct);

        var indexes = await (await store.Payments.Indexes.ListAsync(Ct)).ToListAsync(Ct);
        var index = Assert.Single(indexes, index => index["name"] == HistoryStore.MerchantCreatedIndex);

        Assert.Equal(new BsonDocument { { "merchantId", 1 }, { "createdAtUs", -1 }, { "_id", -1 } }, index["key"].AsBsonDocument);
    }

    [Theory]
    [InlineData("payments.captured", null)]
    [InlineData("payments.captured", "not json")]
    [InlineData("payments.captured", "null")]
    // A PaymentCaptured from before stage 5: no createdAt.
    [InlineData("payments.captured", """{"paymentId":"0193a0a0-0000-7000-8000-000000000001","merchantId":42,"amount":150000,"fee":3000,"currency":"RUB","capturedAt":"2026-11-24T12:00:00Z"}""")]
    // No fee: it would go to the history as a payment that was free.
    [InlineData("payments.captured", """{"paymentId":"0193a0a0-0000-7000-8000-000000000001","merchantId":42,"amount":150000,"currency":"RUB","capturedAt":"2026-11-24T12:00:00Z","createdAt":"2026-11-24T12:00:00Z"}""")]
    public void Message_That_Is_Not_A_Payment_Of_The_History_Is_Malformed(string topic, string? json) =>
        Assert.Throws<JsonException>(() => HistoryConsumer.Parse(topic, json));

    [Fact]
    public async Task Pages_Order_By_Microsecond_Then_Uuid_Without_Gaps()
    {
        var store = mongo.NewStore(out _);
        await store.EnsureIndexesAsync(Ct);

        var payments = Enumerable.Range(0, 6).Select(i => Captured() with
        {
            PaymentId = Guid.NewGuid(),
            CreatedAt = Created.AddTicks(i / 3 * TimeSpan.TicksPerMicrosecond),
        }).ToList();

        await store.WriteAsync(payments, Ct);
        var query = new PaymentListQuery(42, null, null, null, null, 2);
        var ids = new List<Guid>();

        for (var pageNumber = 1; pageNumber <= 3; pageNumber++)
        {
            var page = await store.ListAsync(query, Ct);
            Assert.Equal(2, page.Items.Count);
            ids.AddRange(page.Items.Select(item => item.Id));
            if (pageNumber == 3)
            {
                Assert.Null(page.NextCursor);
                break;
            }

            Assert.NotNull(page.NextCursor);
            var cursor = PaymentListCursor.TryDecode(page.NextCursor);
            Assert.NotNull(cursor);
            query = query with { After = cursor };
        }

        Assert.Equal(payments
            .OrderByDescending(p => p.CreatedAt)
            .ThenByDescending(p => p.PaymentId)
            .Select(p => p.PaymentId), ids);
    }

    [Fact]
    public async Task List_Filters_Merchant_Status_And_Half_Open_Time_Window()
    {
        var store = mongo.NewStore(out _);
        var payment = Captured() with { Status = "declined", Fee = null };
        var end = Created.AddTicks(TimeSpan.TicksPerMicrosecond);

        await store.WriteAsync([
            payment,
            Captured(),
            payment with { PaymentId = Guid.NewGuid(), MerchantId = 7 },
            payment with { PaymentId = Guid.NewGuid(), CreatedAt = Created.AddTicks(-TimeSpan.TicksPerMicrosecond) },
            payment with { PaymentId = Guid.NewGuid(), CreatedAt = end },
        ], Ct);

        var query = new PaymentListQuery(42, Created, end, "declined", null, 10);
        var page = await store.ListAsync(query, Ct);

        Assert.Equal(new PaymentResponse(payment.PaymentId, 42, payment.Amount, "RUB", null, "declined", Created),
            Assert.Single(page.Items));

        Assert.Null(page.NextCursor);

        foreach (var status in new[] { "created", "authorized", "voided" })
        {
            var empty = await store.ListAsync(query with { Status = status }, Ct);
            Assert.Empty(empty.Items);
            Assert.Null(empty.NextCursor);
        }
    }

    [Fact]
    public async Task List_Query_Uses_Index_For_First_And_Cursor_Pages()
    {
        var store = mongo.NewStore(out var client);
        await store.EnsureIndexesAsync(Ct);
        var payments = Enumerable.Range(0, 3000).Select(i => Captured() with
        {
            MerchantId = i % 3 == 0 ? 7 : 42,
            CreatedAt = Created.AddTicks(i * TimeSpan.TicksPerMicrosecond),
            Status = i % 50 == 0 ? "declined" : "captured",
        }).ToList();
        await store.WriteAsync(payments, Ct);
        var query = new PaymentListQuery(42, null, null, null, null, 10);
        var first = await store.ListAsync(query, Ct);
        var after = PaymentListCursor.TryDecode(first.NextCursor!);
        foreach (var candidate in new[] { query, query with { After = after }, query with { After = after, Status = "declined" } })
        {
            var serializer = store.Payments.DocumentSerializer;
            var registry = store.Payments.Settings.SerializerRegistry;
            var filter = HistoryStore.CreateFilter(candidate).Render(new RenderArgs<BsonDocument>(serializer, registry));
            var explain = new BsonDocument
            {
                { "explain", new BsonDocument
                    {
                        { "find", HistoryStore.Collection },
                        { "filter", filter },
                        { "sort", new BsonDocument { { "createdAtUs", -1 }, { "_id", -1 } } },
                        { "limit", candidate.Limit + 1 },
                    }
                },
                { "verbosity", "executionStats" },
            };
            var result = await store.Payments.Database.RunCommandAsync<BsonDocument>(explain, cancellationToken: Ct);
            var plan = result["queryPlanner"]["winningPlan"].ToJson();
            Assert.Contains(HistoryStore.MerchantCreatedIndex, plan);
            Assert.DoesNotContain("COLLSCAN", plan);
            Assert.DoesNotContain("\"stage\" : \"SORT\"", plan);
            Assert.Equal(candidate.Limit + 1, result["executionStats"]["nReturned"].ToInt32());
        }
    }

    private static PaymentDocument Captured(long amount = 150_000) =>
        new(Guid.CreateVersion7(), 42, amount, 3_000, "RUB", "captured", Created, Created.AddSeconds(1));

    // A BSON date holds milliseconds: finalizedAt, which only the lag and a person read, comes back without the rest.
    // createdAt keeps its microseconds in createdAtUs.
    private static PaymentDocument Stored(PaymentDocument document) => document with
    {
        FinalizedAt = new DateTimeOffset(
            document.FinalizedAt.UtcTicks - document.FinalizedAt.UtcTicks % TimeSpan.TicksPerMillisecond, TimeSpan.Zero),
    };

    private static async Task<List<BsonDocument>> AllAsync(HistoryStore store) =>
        await store.Payments.Find(FilterDefinition<BsonDocument>.Empty).ToListAsync(Ct);
}
