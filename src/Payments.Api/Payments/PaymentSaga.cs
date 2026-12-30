using Microsoft.Extensions.Options;
using Payments.Api.Acquiring;
using Payments.Api.Antifraud;
using Payments.Api.Telemetry;

namespace Payments.Api.Payments;

/// <summary>
/// The orchestrator of a payment (stage 4): the bank authorizes, the antifraud checks, and the payment is captured, or
/// its authorization is voided. The state of the saga is the payment's status: each step is written before the next one
/// starts, so a process that dies anywhere leaves a status that says where to go on from. The bank and the antifraud
/// know nothing of the saga, they answer calls, and both keep their answer by payment id, so a step repeated after a
/// failure does no harm. The antifraud keeps its answer in Redis, which may lose it: a deny is therefore written here
/// before the bank is told to void.
/// </summary>
/// <remarks>
/// One saga for both paths: the request (<see cref="RunAsync"/>) and recovery (<see cref="ContinueAsync"/>). They
/// differ in three things only: how the bank is asked, that recovery never fails open, and that only the request writes
/// its transitions in batches (<see cref="PaymentTransitions"/>).
/// Transient, like the typed HTTP clients of the bank and the antifraud it calls: a singleton would keep their
/// handlers for good. Orchestration rather than choreography: every step belongs to one payment of this service, and
/// the bank is an HTTP API that listens to no events of ours.
/// </remarks>
public sealed class PaymentSaga(
    PaymentStore store,
    PaymentTransitions transitions,
    PaymentCompletion completion,
    IAcquirer acquirer,
    IAntifraud antifraud,
    IOptions<AntifraudOptions> antifraudOptions,
    PaymentsMetrics metrics,
    ILogger<PaymentSaga> logger)
{
    /// <summary>
    /// The request path, for a payment just written in 'created'. Returns the payment as it stands now: final
    /// ('captured', 'declined', 'voided') or in progress ('created', 'authorized'), and then recovery finishes it.
    /// </summary>
    /// <param name="cancellationToken">
    /// Not the request's: once the bank is called, a client that goes away must not stop the saga before its answer is
    /// written.
    /// </param>
    public async Task<Payment> RunAsync(Payment payment, CancellationToken cancellationToken)
    {
        var decision = await acquirer.AuthorizeAsync(payment, cancellationToken);

        if (decision.Outcome == AcquirerOutcome.Unknown)
            metrics.Unknown();

        var result = await AfterBankAsync(payment, decision, SagaPath.Request, cancellationToken);
        return Counted(result, SagaPath.Request).Payment;
    }

    /// <summary>
    /// Recovery: goes on from where the saga of a stuck payment stopped. From 'created' it asks the bank for its
    /// decision instead of authorizing again; from 'authorized' it goes straight to the antifraud, which answers a
    /// repeated check with its stored decision. No fail open: nobody waits for recovery, so a payment without a decision
    /// of the antifraud waits for one. A payment already 'voided' still owes the bank a void, after a deny or a reversal.
    /// </summary>
    public async Task<SagaResult> ContinueAsync(Payment payment, CancellationToken cancellationToken)
    {
        switch (payment.Status)
        {
            case PaymentStatus.Created:
                var decision = await acquirer.FindDecisionAsync(payment.Id, cancellationToken);

                // 404 says that no money is held now, not that none will be: the authorization may still be on its way.
                return Counted(decision is null
                    ? await ReverseAsync(payment, cancellationToken)
                    : await AfterBankAsync(payment, decision, SagaPath.Recovery, cancellationToken), SagaPath.Recovery);

            case PaymentStatus.Authorized:
                return Counted(await CheckAsync(payment, SagaPath.Recovery, cancellationToken), SagaPath.Recovery);

            case PaymentStatus.Voided:
                return await PayVoidDebtAsync(payment, "voided before", cancellationToken);

            default:
                throw new InvalidOperationException($"Payment {payment.Id} is {payment.Status}: the saga has nothing to continue");
        }
    }

    // A saga that stopped short of a final status is counted once, where it ends, whatever step it stopped at.
    private SagaResult Counted(SagaResult result, SagaPath path)
    {
        if (result.Step is SagaStep.WaitsForBank or SagaStep.WaitsForAntifraud)
            metrics.LeftInProgress(result.Step, path);

        return result;
    }

    private async Task<SagaResult> AfterBankAsync(
        Payment payment, AcquirerDecision decision, SagaPath path, CancellationToken cancellationToken)
    {
        switch (decision.Outcome)
        {
            case AcquirerOutcome.Approved:
                // The money is held. 'authorized' is written before the antifraud is asked, so a process that dies
                // during the check leaves the payment where recovery goes on from the antifraud, not from the bank.
                if (!await transitions.AuthorizeAsync(payment.Id, path, cancellationToken))
                    return await MovedOnAsync(payment.Id, cancellationToken);

                return await CheckAsync(payment with { Status = PaymentStatus.Authorized }, path, cancellationToken);

            case AcquirerOutcome.Declined:
                return await DeclineAsync(payment, "the bank declined it", cancellationToken);

            case AcquirerOutcome.Unknown:
                // The bank may or may not have approved: the payment waits in 'created', and recovery asks the bank.
                return decision.CircuitOpen
                    ? new SagaResult(payment, SagaStep.WaitsForBank, "the circuit to the bank is open") { BankDown = true }
                    : new SagaResult(payment, SagaStep.WaitsForBank, "no answer from the bank");

            case AcquirerOutcome.Voided:
                // Voided before (HttpAcquirer logs it): no money is held, and approving it again is impossible.
                return await RecordVoidedAsync(payment, "the bank had voided the authorization", VoidReason.BankVoided, path,
                    cancellationToken);

            default:
                throw new InvalidOperationException($"Unexpected acquirer outcome {decision.Outcome} for payment {payment.Id}");
        }
    }

    private async Task<SagaResult> CheckAsync(Payment authorized, SagaPath path, CancellationToken cancellationToken)
    {
        var check = await antifraud.CheckAsync(authorized, cancellationToken);
        metrics.AntifraudDecision(check.Outcome, path);

        if (BenchDiagnostics.Enabled)
        {
            BenchDiagnostics.Record($"{path}{check.Outcome}");
            if (check.CircuitOpen) BenchDiagnostics.Record("breakerRejected");
        }

        // Only the request fails open: a client waits for it. Nobody waits for recovery.
        var failOpen = path == SagaPath.Request;
        var threshold = antifraudOptions.Value.FailOpenBelowAmount;

        switch (check.Outcome)
        {
            case AntifraudOutcome.Allow:
                return await CaptureAsync(authorized, "the antifraud allowed it", path, cancellationToken);

            case AntifraudOutcome.Deny:
                if (logger.IsEnabled(LogLevel.Information))
                {
                    var reasons = string.Join(", ", check.Reasons ?? []);
                    PaymentSagaLog.Denied(logger,
                        authorized.Id, reasons);
                }
                return await DenyAsync(authorized, path, cancellationToken);

            case AntifraudOutcome.Unknown when failOpen && authorized.Amount < threshold:
                // Fail open: a small fraud costs less than a lost sale and a client kept waiting.
                PaymentSagaLog.CapturedUnchecked(logger,
                    authorized.Id, authorized.Amount, threshold);

                var captured = await CaptureAsync(authorized, "captured unchecked, the antifraud gave no decision", path, cancellationToken);

                if (captured.Step == SagaStep.Done)
                    metrics.FailOpen();

                return captured;

            case AntifraudOutcome.Unknown:
                // A large payment, or any payment in recovery, waits for a real check in 'authorized'.
                return check.CircuitOpen
                    ? new SagaResult(authorized, SagaStep.WaitsForAntifraud, "the circuit to the antifraud is open") { AntifraudDown = true }
                    : new SagaResult(authorized, SagaStep.WaitsForAntifraud, "no decision from the antifraud");

            default:
                throw new InvalidOperationException($"Unexpected antifraud outcome {check.Outcome} for payment {authorized.Id}");
        }
    }

    private async Task<SagaResult> CaptureAsync(Payment authorized, string reason, SagaPath path, CancellationToken cancellationToken) =>
        await completion.CaptureAsync(authorized, path, cancellationToken) is { } fee
            ? new SagaResult(authorized with { Status = PaymentStatus.Captured, Fee = fee }, SagaStep.Done, reason)
            : await MovedOnAsync(authorized.Id, cancellationToken);

    private async Task<SagaResult> DeclineAsync(Payment payment, string reason, CancellationToken cancellationToken) =>
        await completion.DeclineOnBankDenialAsync(payment, cancellationToken)
            ? new SagaResult(payment with { Status = PaymentStatus.Declined }, SagaStep.Done, reason)
            : await MovedOnAsync(payment.Id, cancellationToken);

    // Timeout reversal. The request may be alive still, only late: it may authorize the payment at any moment, and no
    // lease or time budget calls back a request already sent to the bank. So the decision is made where both sides meet:
    // first here, in the row, where of 'created -> voided' and 'created -> authorized' one wins; then at the bank, where
    // the void of this payment id wins over an authorization that comes after it and releases the hold of one before it.
    private async Task<SagaResult> ReverseAsync(Payment payment, CancellationToken cancellationToken)
    {
        if (!await completion.ReverseAsync(payment, cancellationToken))
            return await MovedOnAsync(payment.Id, cancellationToken);

        metrics.Voided(VoidReason.TimeoutReversal, SagaPath.Recovery);
        return await PayVoidDebtAsync(payment with { Status = PaymentStatus.Voided }, "the bank had no decision, reversed", cancellationToken);
    }

    private async Task<SagaResult> PayVoidDebtAsync(Payment voided, string reason, CancellationToken cancellationToken)
    {
        var outcome = await acquirer.VoidAsync(voided, cancellationToken);

        switch (outcome)
        {
            case VoidOutcome.Voided:
                await store.SettleVoidAsync(voided.Id, cancellationToken);
                return new SagaResult(voided, SagaStep.Done, reason);

            case VoidOutcome.Conflict:
                // Declined; after a reversal, that was the late authorization. The debt is paid only because a decline is
                // final at the bank: no later authorization of the same payment id can be approved (docs/decisions.md).
                await store.SettleVoidAsync(voided.Id, cancellationToken);
                return new SagaResult(voided, SagaStep.Done, $"{reason}; the bank had declined it, there is nothing to void");

            case VoidOutcome.NotFound:
                // Not an answer to rely on: a bank that does not remember the void would approve a late authorization.
                return new SagaResult(voided, SagaStep.OwesVoid, "the bank does not know the payment and has not recorded its void");

            case VoidOutcome.Unknown:
                return new SagaResult(voided, SagaStep.OwesVoid, "no answer from the bank to the void");

            case VoidOutcome.Unavailable:
                return new SagaResult(voided, SagaStep.OwesVoid, "the circuit to the bank is open") { BankDown = true };

            default:
                throw new InvalidOperationException($"Unexpected void outcome {outcome} for payment {voided.Id}");
        }
    }

    // The compensation of the authorization. As in a reversal, the decision is made in the row first, where of 'captured'
    // and 'voided' one wins, and only the winner calls the bank: whatever the antifraud answers to a later check, and
    // whoever else works on the payment, a payment whose void was sent is never captured.
    private async Task<SagaResult> DenyAsync(Payment authorized, SagaPath path, CancellationToken cancellationToken)
    {
        if (!await completion.DenyAsync(authorized, cancellationToken))
            return await MovedOnAsync(authorized.Id, cancellationToken);

        metrics.Voided(VoidReason.AntifraudDeny, path);
        return await PayVoidDebtAsync(authorized with { Status = PaymentStatus.Voided }, "the antifraud denied it", cancellationToken);
    }

    private async Task<SagaResult> RecordVoidedAsync(
        Payment payment, string reason, VoidReason voidReason, SagaPath path, CancellationToken cancellationToken)
    {
        if (!await completion.RecordVoidedAsync(payment, cancellationToken))
            return await MovedOnAsync(payment.Id, cancellationToken);

        metrics.Voided(voidReason, path);
        return new SagaResult(payment with { Status = PaymentStatus.Voided }, SagaStep.Done, reason);
    }

    // A transition found the payment no longer in its source status: someone else moved it on, recovery and the
    // request working on one payment at once. What that one wrote is the answer.
    private async Task<SagaResult> MovedOnAsync(Guid paymentId, CancellationToken cancellationToken)
    {
        PaymentSagaLog.Superseded(logger, paymentId);
        var recorded = await store.FindByIdAsync(paymentId, cancellationToken)
            ?? throw new InvalidOperationException($"Payment {paymentId} is not in the database");

        return new SagaResult(recorded, SagaStep.MovedOn, "moved on by another saga");
    }
}

/// <summary>Who runs the saga: the request, which may fail open, or recovery, which never does.</summary>
public enum SagaPath
{
    Request,
    Recovery,
}

/// <summary>Why a payment ended in 'voided': for the metric.</summary>
public enum VoidReason
{
    /// <summary>The compensation: the antifraud denied. Counted with the decision, before the bank has confirmed the void.</summary>
    AntifraudDeny,

    /// <summary>The bank answered the authorization or the lookup with an authorization voided before.</summary>
    BankVoided,

    /// <summary>The bank had no decision for a stuck payment: recovery voided it here first, then at the bank.</summary>
    TimeoutReversal,
}

/// <summary>Where a saga stopped.</summary>
public enum SagaStep
{
    /// <summary>This saga brought the payment to a final status.</summary>
    Done,

    /// <summary>Another saga had moved the payment on first; <see cref="SagaResult.Payment"/> is what it recorded.</summary>
    MovedOn,

    /// <summary>The bank gave no answer to the authorization or the lookup: the payment waits in 'created'.</summary>
    WaitsForBank,

    /// <summary>The antifraud gave no decision, and the payment did not fail open: it waits in 'authorized'.</summary>
    WaitsForAntifraud,

    /// <summary>The payment is 'voided' for good, but the bank has not confirmed the void: recovery sends it again.</summary>
    OwesVoid,
}

/// <summary>The payment as the saga left it, where it stopped, and why, in words for the log.</summary>
public sealed record SagaResult(Payment Payment, SagaStep Step, string Reason)
{
    /// <summary>
    /// With <see cref="SagaStep.WaitsForBank"/>: the circuit to the bank is open, so it is down, not silent about this
    /// one payment (<see cref="AcquirerDecision.CircuitOpen"/>). With <see cref="SagaStep.OwesVoid"/>: the circuit of the
    /// merchant's pipeline is open, which says nothing of the other merchants (<see cref="VoidOutcome.Unavailable"/>).
    /// </summary>
    public bool BankDown { get; init; }

    /// <summary>
    /// With <see cref="SagaStep.WaitsForAntifraud"/>: the circuit to the antifraud is open, so it is down, not short of
    /// a decision on this one payment (<see cref="AntifraudDecision.CircuitOpen"/>).
    /// </summary>
    public bool AntifraudDown { get; init; }
}

internal static partial class PaymentSagaLog
{
    [LoggerMessage(EventId = 1035, Level = LogLevel.Information, Message = "Antifraud denied payment {PaymentId} ({Reasons}): voiding its authorization")]
    internal static partial void Denied(ILogger logger, Guid paymentId, string reasons);

    [LoggerMessage(EventId = 1036, Level = LogLevel.Information, Message = "Antifraud gave no decision on payment {PaymentId}: captured unchecked, the amount {Amount} is below {FailOpenBelowAmount}")]
    internal static partial void CapturedUnchecked(ILogger logger, Guid paymentId, long amount, long failOpenBelowAmount);

    [LoggerMessage(EventId = 1039, Level = LogLevel.Information, Message = "Payment {PaymentId} moved on without this saga: answering with what is recorded")]
    internal static partial void Superseded(ILogger logger, Guid paymentId);
}
