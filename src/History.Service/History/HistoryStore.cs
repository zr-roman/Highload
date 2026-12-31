using Contracts;
using MongoDB.Bson;
using MongoDB.Driver;

namespace History.Service.History;

/// <summary>Where the history is: the section History of the service, History__Database of --backfill and --verify.</summary>
public sealed class HistoryOptions
{
    public const string DatabaseVariable = "History__Database";

    public string Database { get; set; } = "history";

    public bool IsValid => !string.IsNullOrWhiteSpace(Database);

    public static string Rules => "History:Database must not be empty";

    /// <summary>For --backfill and --verify, which read the environment and not appsettings.json.</summary>
    public static HistoryOptions FromEnvironment() => FromDatabase(Environment.GetEnvironmentVariable(DatabaseVariable));

    /// <summary>
    /// Not set: the default. Empty is an error and not the default: the name decides where the backfill writes, and an
    /// empty one is most likely a substitution that found nothing.
    /// </summary>
    public static HistoryOptions FromDatabase(string? database)
    {
        var options = new HistoryOptions();
        if (database is not null)
            options.Database = database;

        return options.IsValid ? options : throw new InvalidOperationException($"{DatabaseVariable} must not be empty.");
    }
}

/// <summary>The collection payments of MongoDB: the history of payments that History.Service writes and reads.</summary>
public sealed class HistoryStore(IMongoClient client, Microsoft.Extensions.Options.IOptions<HistoryOptions> options)
{
    public const string Collection = "payments";

    /// <summary>
    /// The list of a merchant's payments, newest first, page by page (task 5 of stage 5): the same order as the index
    /// payments_merchant_created of PostgreSQL, so a page reads the index from the cursor on and stops at the limit.
    /// </summary>
    public const string MerchantCreatedIndex = "merchant_created";

    public IMongoCollection<BsonDocument> Payments { get; } =
        client.GetDatabase(options.Value.Database).GetCollection<BsonDocument>(Collection);

    public async Task<PaymentPage> ListAsync(PaymentListQuery query, CancellationToken cancellationToken)
    {
        if (query.Status is "created" or "authorized")
            return new PaymentPage([], null);

        var filter = CreateFilter(query);
        var order = Builders<BsonDocument>.Sort.Descending("createdAtUs").Descending("_id");
        var documents = await Payments.Find(filter).Sort(order).Limit(query.Limit + 1).ToListAsync(cancellationToken);

        var items = documents.Select(PaymentDocument.FromBson)
            .Select(p => new PaymentResponse(p.PaymentId, p.MerchantId, p.Amount, p.Currency, p.Fee, p.Status, p.CreatedAt))
            .ToList();

        return PaymentPage.FromRows(items, query.Limit);
    }

    public static FilterDefinition<BsonDocument> CreateFilter(PaymentListQuery query)
    {
        var filters = Builders<BsonDocument>.Filter;
        var filter = filters.Eq("merchantId", query.MerchantId);

        if (query.From is { } from)
            filter &= filters.Gte("createdAtUs", PaymentDocument.Microseconds(from));

        if (query.To is { } to)
            filter &= filters.Lt("createdAtUs", PaymentDocument.Microseconds(to));

        if (query.Status is { } status)
            filter &= filters.Eq("status", status);

        if (query.After is { } after)
        {
            var time = PaymentDocument.Microseconds(after.CreatedAt);
            var id = new BsonBinaryData(after.Id, GuidRepresentation.Standard);
            filter &= filters.Lt("createdAtUs", time) |
                      (filters.Eq("createdAtUs", time) & filters.Lt("_id", id));
        }

        return filter;
    }

    /// <summary>On every start: a no-op when the index is there with the same keys.</summary>
    public async Task EnsureIndexesAsync(CancellationToken cancellationToken)
    {
        var keys = Builders<BsonDocument>.IndexKeys.Ascending("merchantId").Descending("createdAtUs").Descending("_id");
        await Payments.Indexes.CreateOneAsync(
            new CreateIndexModel<BsonDocument>(keys, new CreateIndexOptions { Name = MerchantCreatedIndex }),
            cancellationToken: cancellationToken);
    }

    /// <summary>
    /// Writes the documents of a batch in one request: a replace with upsert for each, by _id. A document that is
    /// there already is replaced by the same one, so a repeated event, or a batch written again after a failure,
    /// changes nothing. Unordered: one failed document does not stop the rest, and the server may write them in
    /// parallel. A payment twice in one batch is written once, its last copy: they are the same anyway.
    /// </summary>
    public async Task WriteAsync(IReadOnlyCollection<PaymentDocument> documents, CancellationToken cancellationToken)
    {
        var models = documents
            .GroupBy(document => document.PaymentId)
            .Select(group => group.Last())
            .Select(document => new ReplaceOneModel<BsonDocument>(
                Builders<BsonDocument>.Filter.Eq("_id", new BsonBinaryData(document.PaymentId, GuidRepresentation.Standard)),
                document.ToBson())
            {
                IsUpsert = true,
            })
            .ToList();

        if (models.Count == 0)
            return;

        await Payments.BulkWriteAsync(models, new BulkWriteOptions { IsOrdered = false }, cancellationToken);
    }
}
