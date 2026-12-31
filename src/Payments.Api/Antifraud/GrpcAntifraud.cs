using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Microsoft.Extensions.Options;
using Payments.Api.Payments;
using Payments.Api.RateLimiting;
using Polly;
using Polly.CircuitBreaker;
using Polly.Registry;

namespace Payments.Api.Antifraud;

public sealed class GrpcAntifraud(
    GrpcAntifraudClients clients,
    MerchantQuotas quotas,
    ResiliencePipelineProvider<string> pipelines,
    IOptions<AntifraudOptions> options,
    ILogger<GrpcAntifraud> logger) : IAntifraud
{
    internal const string PipelineName = "antifraud-grpc";
    private readonly ResiliencePipeline pipeline = pipelines.GetPipeline(PipelineName);
    private readonly TimeSpan attemptTimeout = options.Value.Resilience.AttemptTimeout.Timeout;

    public async Task<AntifraudDecision> CheckAsync(Payment payment, CancellationToken cancellationToken)
    {
        var request = new V1.CheckPaymentRequest
        {
            PaymentId = payment.Id.ToString("D"),
            MerchantId = payment.MerchantId,
            Amount = payment.Amount,
            Currency = payment.Currency,
            CreatedAt = Timestamp.FromDateTimeOffset(payment.CreatedAt),
        };

        var quota = quotas.Of(payment.MerchantId);
        if (quota.IsOverride)
        {
            request.QuotaPerSecond = quota.TokensPerSecond;
            request.QuotaBurst = quota.Burst;
        }

        try
        {
            var client = clients.Next();
            var attempts = 0;
            var reply = await pipeline.ExecuteAsync(ct =>
            {
                BenchDiagnostics.Record("attempt");
                if (++attempts > 1) BenchDiagnostics.Record("retry");
                return CallAsync(client, request, ct);
            }, cancellationToken);
            var outcome = reply.Decision switch
            {
                V1.Decision.Allow => AntifraudOutcome.Allow,
                V1.Decision.Deny => AntifraudOutcome.Deny,
                _ => throw new InvalidOperationException($"Unexpected antifraud decision {reply.Decision} for {payment.Id}"),
            };

            if (reply.PaymentId != request.PaymentId)
                throw new InvalidOperationException($"Antifraud replied for {reply.PaymentId} to check of {payment.Id}");

            return new AntifraudDecision(outcome, reply.Score, reply.Reasons.ToArray(), reply.ModelVersion);
        }
        catch (BrokenCircuitException)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return AntifraudDecision.Unavailable;
        }
        catch (Exception ex) when (ex is ExecutionRejectedException || ex is RpcException rpc && IsTransient(rpc))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (ex is Polly.Timeout.TimeoutRejectedException) BenchDiagnostics.Record("pipelineTimeout");
            GrpcAntifraudLog.CheckFailed(logger, ex, payment.Id);
            return AntifraudDecision.Unknown;
        }
    }

    internal static bool IsTransient(RpcException exception) => exception.StatusCode is
        StatusCode.Unavailable or StatusCode.DeadlineExceeded or StatusCode.ResourceExhausted or
        StatusCode.Internal or StatusCode.Unknown or StatusCode.Cancelled;

    private async ValueTask<V1.CheckPaymentReply> CallAsync(V1.Antifraud.AntifraudClient client, V1.CheckPaymentRequest request, CancellationToken ct)
    {
        var trace = Environment.GetEnvironmentVariable("MATRIX_GRPC_TRACE") == "1";
        var id = trace ? Guid.NewGuid().ToString("N") : null;
        var start = System.Diagnostics.Stopwatch.GetTimestamp();
        Metadata? headers = trace ? new Metadata { { "x-matrix-attempt", id! } } : null;
        if (trace) Trace(id!, "start", 0, "");
        try
        {
            using var call = client.CheckPaymentAsync(request, headers: headers, deadline: DateTime.UtcNow + attemptTimeout, cancellationToken: ct);
            var reply = await call.ResponseAsync;
            if (trace) Trace(id!, "finish", System.Diagnostics.Stopwatch.GetElapsedTime(start).TotalMilliseconds, "ok");
            return reply;
        }
        catch (Exception ex) when (trace && LogFailure(id!, start, ex)) { throw; }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.DeadlineExceeded && !ct.IsCancellationRequested)
        {
            BenchDiagnostics.Record("deadline");
            throw;
        }
        catch (RpcException) when (ct.IsCancellationRequested)
        {
            // Let Polly distinguish its total timeout from cancellation by the saga.
            throw new OperationCanceledException(ct);
        }
    }

    private static bool LogFailure(string id, long start, Exception ex)
    {
        Trace(id, "finish", System.Diagnostics.Stopwatch.GetElapsedTime(start).TotalMilliseconds,
            ex is RpcException rpc ? rpc.StatusCode.ToString() : ex.GetType().Name);
        return false;
    }

    private static void Trace(string id, string phase, double elapsedMs, string status) =>
        Console.WriteLine("AF_TRACE " + System.Text.Json.JsonSerializer.Serialize(new
        {
            id,
            phase,
            side = "client",
            unixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            elapsedMs,
            status,
        }));
}

internal static partial class GrpcAntifraudLog
{
    [LoggerMessage(EventId = 1023, Level = LogLevel.Warning, Message = "Antifraud check of payment {PaymentId} failed, outcome unknown")]
    internal static partial void CheckFailed(ILogger logger, Exception? exception, Guid paymentId);
}
