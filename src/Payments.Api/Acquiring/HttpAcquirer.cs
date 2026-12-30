using Payments.Api.Payments;
using Payments.Api.RateLimiting;
using Polly;
using Polly.CircuitBreaker;
using System.Net;

namespace Payments.Api.Acquiring;

public sealed class HttpAcquirer(HttpClient http, MerchantQuotas quotas, ILogger<HttpAcquirer> logger) : IAcquirer
{
    private const string ApprovedStatus = "approved";
    private const string DeclinedStatus = "declined";
    private const string VoidedStatus = "voided";
    private const string AuthorizationsEndpoint = "v1/authorizations";

    public async Task<AcquirerDecision> AuthorizeAsync(Payment payment, CancellationToken cancellationToken)
    {
        try
        {
            var authRequest = new BankAuthorizationRequest(payment.Id, payment.MerchantId, payment.Amount, payment.Currency);
            using var request = new HttpRequestMessage(HttpMethod.Post, AuthorizationsEndpoint) { Content = JsonContent.Create(authRequest) };
            request.Options.Set(BankPipeline.Key, BankPipeline.Of(payment.MerchantId, quotas.Of(payment.MerchantId)));

            using var response = await http.SendAsync(request, cancellationToken);

            if (response.StatusCode is HttpStatusCode.BadRequest or HttpStatusCode.Conflict)
            {
                var msg = await response.Content.ReadAsStringAsync(cancellationToken);
                throw new InvalidOperationException($"Response Code = {response.StatusCode}, paymentId = {payment.Id}, message = {msg} ");
            }

            if ((int)response.StatusCode >= (int)HttpStatusCode.InternalServerError)
            {
                HttpAcquirerLog.AuthorizationRejected(logger, (int)response.StatusCode, payment.Id);
                return AcquirerDecision.Unknown;
            }

            if (!response.IsSuccessStatusCode)
                throw new InvalidOperationException($"Bank answered {(int)response.StatusCode} to the authorization of payment {payment.Id}");

            var body = await ReadAnswerAsync(response, payment.Id, cancellationToken);
            var decision = CreateAcquirerDecision(payment.Id, body);

            if (decision.Outcome == AcquirerOutcome.Voided)
            {
                // Only a payment voided before can get this: the saga voids an authorization it has already written.
                HttpAcquirerLog.AlreadyVoided(logger, payment.Id);
            }

            return decision;
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or ExecutionRejectedException && !cancellationToken.IsCancellationRequested)
        {
            // While the circuit is open every payment fails this way, and Polly logs the opening itself.
            var circuitOpen = ex is BrokenCircuitException;
            HttpAcquirerLog.AuthorizationFailed(logger, circuitOpen ? LogLevel.Debug : LogLevel.Warning, ex, payment.Id);
            return circuitOpen ? AcquirerDecision.Unavailable : AcquirerDecision.Unknown;
        }
    }

    // Lookups go through the shared pipeline, whoever the merchant (BankPipeline). Only recovery makes them, it puts off a
    // payment whose lookup got no answer, and it stops a pass once this circuit is open (PaymentRecovery). When the
    // bank fails a large merchant, that merchant's breaker is open, and a lookup through it would not reach the bank;
    // through the shared one it gets its 404, and recovery reverses the payment.
    public async Task<AcquirerDecision?> FindDecisionAsync(Guid paymentId, CancellationToken cancellationToken)
    {
        try
        {
            using var response = await http.GetAsync($"{AuthorizationsEndpoint}/{paymentId}", cancellationToken);

            if (response.StatusCode == HttpStatusCode.NotFound)
                return null;

            if ((int)response.StatusCode >= (int)HttpStatusCode.InternalServerError)
            {
                HttpAcquirerLog.LookupRejected(logger, (int)response.StatusCode, paymentId);
                return AcquirerDecision.Unknown;
            }

            if (!response.IsSuccessStatusCode)
                throw new InvalidOperationException($"Bank answered {(int)response.StatusCode} to a decision lookup for payment {paymentId}");

            var body = await ReadAnswerAsync(response, paymentId, cancellationToken);
            return CreateAcquirerDecision(paymentId, body);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or ExecutionRejectedException && !cancellationToken.IsCancellationRequested)
        {
            // While the circuit is open every payment fails this way, and Polly logs the opening itself.
            var circuitOpen = ex is BrokenCircuitException;
            HttpAcquirerLog.LookupFailed(logger, circuitOpen ? LogLevel.Debug : LogLevel.Warning, ex, paymentId);
            return circuitOpen ? AcquirerDecision.Unavailable : AcquirerDecision.Unknown;
        }
    }

    // The void goes through the merchant's own pipeline, as the authorization does (BankPipeline): when the bank fails
    // a large merchant, its voids must not open the circuit of everyone else. Retrying this POST is safe only because
    // the void is idempotent at the bank: a repeat gets the same answer with the same voidedAt.
    public async Task<VoidOutcome> VoidAsync(Payment payment, CancellationToken cancellationToken)
    {
        try
        {
            using var request = new HttpRequestMessage(HttpMethod.Post, $"{AuthorizationsEndpoint}/{payment.Id}/void");
            request.Options.Set(BankPipeline.Key, BankPipeline.Of(payment.MerchantId, quotas.Of(payment.MerchantId)));

            using var response = await http.SendAsync(request, cancellationToken);

            switch (response.StatusCode)
            {
                case HttpStatusCode.NotFound:
                    // Not in the normal flow: the emulator records the void of a payment it does not know.
                    HttpAcquirerLog.MissingDecision(logger, payment.Id);
                    return VoidOutcome.NotFound;

                case HttpStatusCode.Conflict:
                    HttpAcquirerLog.Declined(logger, payment.Id);
                    return VoidOutcome.Conflict;
            }

            if ((int)response.StatusCode >= (int)HttpStatusCode.InternalServerError)
            {
                HttpAcquirerLog.VoidRejected(logger, (int)response.StatusCode, payment.Id);
                return VoidOutcome.Unknown;
            }

            if (!response.IsSuccessStatusCode)
                throw new InvalidOperationException($"Bank answered {(int)response.StatusCode} to the void of payment {payment.Id}");

            var body = await ReadAnswerAsync(response, payment.Id, cancellationToken);

            if (body.Status != VoidedStatus)
                throw new InvalidOperationException($"Contract violation: the void of payment {payment.Id} answered status '{body.Status}'");

            return VoidOutcome.Voided;
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or ExecutionRejectedException && !cancellationToken.IsCancellationRequested)
        {
            // While the circuit is open every void fails this way, and Polly logs the opening itself.
            var circuitOpen = ex is BrokenCircuitException;
            HttpAcquirerLog.VoidFailed(logger, circuitOpen ? LogLevel.Debug : LogLevel.Warning, ex, payment.Id);
            return circuitOpen ? VoidOutcome.Unavailable : VoidOutcome.Unknown;
        }
    }

    // An answer about another payment, or one that does not say which (Guid.Empty), decides nothing here: taken for ours,
    // it would capture money the bank does not hold, or settle a void the bank has not made. Thrown, not Unknown: a
    // lookup with Unknown is repeated for ever, while an exception takes the payment to manual review.
    private static async Task<BankAuthorizationResponse> ReadAnswerAsync(
        HttpResponseMessage response, Guid paymentId, CancellationToken cancellationToken)
    {
        var body = await response.Content.ReadFromJsonAsync<BankAuthorizationResponse>(cancellationToken)
            ?? throw new InvalidOperationException($"Contract violation: empty answer of the bank for payment {paymentId}");

        if (body.PaymentId != paymentId)
            throw new InvalidOperationException($"Contract violation: the bank answered for payment {body.PaymentId} to a request for {paymentId}");

        return body;
    }

    private static AcquirerDecision CreateAcquirerDecision(Guid paymentId, BankAuthorizationResponse body)
    {
        return body.Status switch
        {
            ApprovedStatus => new AcquirerDecision(AcquirerOutcome.Approved, body.AuthorizationCode),
            DeclinedStatus => new AcquirerDecision(AcquirerOutcome.Declined, body.AuthorizationCode),
            VoidedStatus => new AcquirerDecision(AcquirerOutcome.Voided, body.AuthorizationCode),
            _ => throw new InvalidOperationException($"Unknown bank status '{body.Status}' for payment {paymentId}"),
        };
    }
}

internal sealed record BankAuthorizationRequest(Guid PaymentId, long MerchantId, long Amount, string Currency);
internal sealed record BankAuthorizationResponse(
    Guid PaymentId, string Status, string? AuthorizationCode, DateTimeOffset DecidedAt, DateTimeOffset? VoidedAt = null);

internal static partial class HttpAcquirerLog
{
    [LoggerMessage(EventId = 1014, Level = LogLevel.Warning, Message = "Bank answered {StatusCode} for payment {PaymentId}, outcome unknown")]
    internal static partial void AuthorizationRejected(ILogger logger, int statusCode, Guid paymentId);

    [LoggerMessage(EventId = 1015, Level = LogLevel.Warning, Message = "Bank answered the authorization of payment {PaymentId} with voided: it was voided before")]
    internal static partial void AlreadyVoided(ILogger logger, Guid paymentId);

    [LoggerMessage(EventId = 1016, Message = "Bank call for payment {PaymentId} failed, outcome unknown")]
    internal static partial void AuthorizationFailed(ILogger logger, LogLevel level, Exception? exception, Guid paymentId);

    [LoggerMessage(EventId = 1017, Level = LogLevel.Warning, Message = "Bank answered {StatusCode} to a decision lookup for payment {PaymentId}")]
    internal static partial void LookupRejected(ILogger logger, int statusCode, Guid paymentId);

    [LoggerMessage(EventId = 1018, Message = "Decision lookup for payment {PaymentId} failed, outcome unknown")]
    internal static partial void LookupFailed(ILogger logger, LogLevel level, Exception? exception, Guid paymentId);

    [LoggerMessage(EventId = 1019, Level = LogLevel.Warning, Message = "Bank has no decision to void for payment {PaymentId}")]
    internal static partial void MissingDecision(ILogger logger, Guid paymentId);

    [LoggerMessage(EventId = 1020, Level = LogLevel.Warning, Message = "Bank declined payment {PaymentId}, there is nothing to void")]
    internal static partial void Declined(ILogger logger, Guid paymentId);

    [LoggerMessage(EventId = 1021, Level = LogLevel.Warning, Message = "Bank answered {StatusCode} to the void of payment {PaymentId}, outcome unknown")]
    internal static partial void VoidRejected(ILogger logger, int statusCode, Guid paymentId);

    [LoggerMessage(EventId = 1022, Message = "Void of payment {PaymentId} failed, outcome unknown")]
    internal static partial void VoidFailed(ILogger logger, LogLevel level, Exception? exception, Guid paymentId);
}
