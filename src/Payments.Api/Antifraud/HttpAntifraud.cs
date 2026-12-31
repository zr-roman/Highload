using System.Net;
using System.Text.Json.Serialization;
using Payments.Api.Payments;
using Payments.Api.RateLimiting;
using Polly;
using Polly.CircuitBreaker;

namespace Payments.Api.Antifraud;

/// <summary>The client of the antifraud service (src/antifraud-service): POST /v1/checks.</summary>
public sealed class HttpAntifraud(HttpClient http, MerchantQuotas quotas, ILogger<HttpAntifraud> logger) : IAntifraud
{
    private const string ChecksEndpoint = "v1/checks";
    private const string AllowDecision = "allow";
    private const string DenyDecision = "deny";
    private const string LargeMerchantClass = "large";

    public async Task<AntifraudDecision> CheckAsync(Payment payment, CancellationToken cancellationToken)
    {
        try
        {
            using var response = await http.PostAsJsonAsync(ChecksEndpoint, CheckRequestOf(payment), cancellationToken);

            // 400: our request broke the contract (antifraud validates it strictly). A retry would get the same, and
            // Unknown would hide a bug of Payments.Api behind fail open: it must be seen at once.
            if (response.StatusCode == HttpStatusCode.BadRequest)
            {
                var error = await response.Content.ReadAsStringAsync(cancellationToken);
                throw new InvalidOperationException($"Antifraud rejected the check of payment {payment.Id}: {error}");
            }

            // 503 is antifraud without Redis: no stored decision and no counter, so no answer to trust.
            if ((int)response.StatusCode >= (int)HttpStatusCode.InternalServerError)
            {
                HttpAntifraudLog.CheckRejected(logger, (int)response.StatusCode, payment.Id);
                return AntifraudDecision.Unknown;
            }

            if (!response.IsSuccessStatusCode)
                throw new InvalidOperationException($"Antifraud answered {(int)response.StatusCode} to the check of payment {payment.Id}");

            var body = await response.Content.ReadFromJsonAsync<CheckResponse>(cancellationToken)
                ?? throw new InvalidOperationException($"Contract violation: empty check of payment {payment.Id}");

            // A decision on another payment, or one that does not say which (Guid.Empty). Not Unknown, as with the 400
            // above: fail open would capture the payment. GrpcAntifraud does the same.
            if (body.PaymentId != payment.Id)
                throw new InvalidOperationException($"Contract violation: antifraud answered for payment {body.PaymentId} to the check of {payment.Id}");

            var outcome = body.Decision switch
            {
                AllowDecision => AntifraudOutcome.Allow,
                DenyDecision => AntifraudOutcome.Deny,
                _ => throw new InvalidOperationException($"Unknown antifraud decision '{body.Decision}' for payment {payment.Id}"),
            };

            return new AntifraudDecision(outcome, body.Score, body.Reasons ?? [], body.ModelVersion);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or ExecutionRejectedException && !cancellationToken.IsCancellationRequested)
        {
            // While the circuit is open every check fails this way, and Polly logs the opening itself.
            if (ex is Polly.Timeout.TimeoutRejectedException) BenchDiagnostics.Record("pipelineTimeout");
            var circuitOpen = ex is BrokenCircuitException;
            HttpAntifraudLog.CheckFailed(logger, circuitOpen ? LogLevel.Debug : LogLevel.Warning, ex, payment.Id);
            return circuitOpen ? AntifraudDecision.Unavailable : AntifraudDecision.Unknown;
        }
    }

    // A large merchant, one with a quota of its own, comes with its class and quota, the burst included: the velocity
    // rule takes its limit from the quota, which lives here only, and must not deny what the limiter let through. The
    // standard one sends none of them: antifraud rejects a quota without the large class (400).
    private CheckRequest CheckRequestOf(Payment payment)
    {
        var quota = quotas.Of(payment.MerchantId);
        return new CheckRequest(
            payment.Id, payment.MerchantId, payment.Amount, payment.Currency, payment.CreatedAt,
            quota.IsOverride ? LargeMerchantClass : null,
            quota.IsOverride ? quota.TokensPerSecond : null,
            quota.IsOverride ? quota.Burst : null);
    }
}

// createdAt goes with its offset (DateTimeOffset): antifraud counts the velocity window from it and rejects a time
// without an offset.
internal sealed record CheckRequest(
    Guid PaymentId,
    long MerchantId,
    long Amount,
    string Currency,
    DateTimeOffset CreatedAt,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? MerchantClass,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] double? QuotaPerSecond,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] int? QuotaBurst);

internal sealed record CheckResponse(Guid PaymentId, string Decision, double Score, string[]? Reasons, string? ModelVersion);

internal static partial class HttpAntifraudLog
{
    [LoggerMessage(EventId = 1024, Level = LogLevel.Warning, Message = "Antifraud answered {StatusCode} for payment {PaymentId}, outcome unknown")]
    internal static partial void CheckRejected(ILogger logger, int statusCode, Guid paymentId);

    [LoggerMessage(EventId = 1025, Message = "Antifraud check of payment {PaymentId} failed, outcome unknown")]
    internal static partial void CheckFailed(ILogger logger, LogLevel level, Exception? exception, Guid paymentId);
}
