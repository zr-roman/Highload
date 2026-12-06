using Contracts;
using System.Diagnostics;
using History.Service.Telemetry;
using MongoDB.Driver;

namespace History.Service.History;

public static partial class HistoryEndpoints
{
    [LoggerMessage(Level = LogLevel.Warning, Message = "Could not read payment history from MongoDB")]
    private static partial void LogReadFailure(ILogger logger, Exception exception);

    public static void MapHistoryEndpoints(this WebApplication app) =>
        app.MapGet("/merchants/{merchantId:long}/payments", ListAsync);

    private static async Task<IResult> ListAsync(
        long merchantId, DateTimeOffset? from, DateTimeOffset? to, string? status,
        string? cursor, int? limit, HistoryStore store, HistoryMetrics metrics, ILogger<HistoryStore> logger,
        CancellationToken cancellationToken)
    {
        var query = PaymentListQuery.TryParse(merchantId, from, to, status, cursor, limit, out var errors);
        if (query is null)
            return Results.ValidationProblem(errors);

        var started = Stopwatch.GetTimestamp();
        try
        {
            var page = await store.ListAsync(query, cancellationToken);
            metrics.ReadCompleted(Stopwatch.GetElapsedTime(started), page.Items.Count);
            return Results.Ok(page);
        }
        catch (Exception ex) when (ex is MongoConnectionException or TimeoutException)
        {
            cancellationToken.ThrowIfCancellationRequested();
            metrics.ReadCompleted(Stopwatch.GetElapsedTime(started), null);
            LogReadFailure(logger, ex);
            return Results.Problem(statusCode: StatusCodes.Status503ServiceUnavailable,
                title: "Payment history is temporarily unavailable.");
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            metrics.ReadCompleted(Stopwatch.GetElapsedTime(started), null);
            throw;
        }
    }
}
