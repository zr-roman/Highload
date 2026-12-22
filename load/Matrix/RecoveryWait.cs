namespace Matrix;

/// <summary>
/// Rows of pending_payments: the payments without a final status. ManualReview are those recovery gave up on after five
/// failures: it never takes them again, and only a person takes them out of the queue.
/// </summary>
public readonly record struct QueueState(long Payments, long ManualReview)
{
    public bool Empty => Payments == 0;

    /// <summary>Only payments in manual review are left: no wait empties the queue.</summary>
    public bool Stuck => Payments > 0 && ManualReview >= Payments;

    public override string ToString() => $"{Payments} payments in pending_payments, {ManualReview} of them in manual review";
}

/// <summary>How a wait for the queue ended: when it was empty, or, with EmptyAt null, what was left in it.</summary>
public readonly record struct QueueWait(DateTimeOffset? EmptyAt, QueueState Left);

/// <summary>
/// The waits for the queue of recovery. A payment that a load left in progress is finished by recovery later: were it
/// in the queue when the next background or load is measured, that one would pay for it. An empty outbox and no lag do
/// not tell: a payment in progress has written nothing there yet.
/// </summary>
public sealed class RecoveryWait(Func<CancellationToken, Task<QueueState>> read, TimeProvider time)
{
    /// <summary>
    /// Recovery takes a payment after StaleAfter, in a pass every 10 s, 100 at a time: what a load left is gone within
    /// a minute or two, unless the bank or the antifraud keeps failing it. Longer, and the repeat is invalid.
    /// </summary>
    public static readonly TimeSpan AfterLoadTimeout = TimeSpan.FromMinutes(5);

    /// <summary>What a measurement waits, on top of that, for the load before it. Longer, and the series stops.</summary>
    public static readonly TimeSpan BeforeMeasurementTimeout = TimeSpan.FromMinutes(15);

    private static readonly TimeSpan Period = TimeSpan.FromSeconds(1);

    /// <summary>After the load of a repeat. A queue that is not empty in time makes the repeat invalid and stops nothing.</summary>
    public Task<QueueWait> WaitAfterLoadAsync(CancellationToken ct) => WaitAsync(AfterLoadTimeout, ct);

    /// <summary>
    /// Before a background is measured or the stand restarts. It throws rather than go on: every repeat after it would
    /// be measured with the recovery of this load in it.
    /// </summary>
    public async Task EnsureEmptyAsync(string before, CancellationToken ct)
    {
        var started = time.GetTimestamp();
        var (emptyAt, left) = await WaitAsync(BeforeMeasurementTimeout, ct);
        if (emptyAt is not null)
            return;

        throw new MatrixException(
            $"The series is stopped before {before}: the queue of recovery is not empty after {time.GetElapsedTime(started).TotalMinutes:0} min of waiting, {left}. " +
            (left.Stuck ? "Recovery does not take payments in manual review again, so waiting longer is no use. " : "") +
            "The repeats done so far are in the report. See the warnings of recovery in the logs of Payments.Api; --fresh starts with an empty queue.");
    }

    private async Task<QueueWait> WaitAsync(TimeSpan timeout, CancellationToken ct)
    {
        var started = time.GetTimestamp();
        var reported = TimeSpan.Zero;

        while (true)
        {
            var state = await read(ct);
            if (state.Empty)
                return new QueueWait(time.GetLocalNow(), state);

            var waited = time.GetElapsedTime(started);
            if (state.Stuck || waited >= timeout)
                return new QueueWait(null, state);

            if (waited - reported >= TimeSpan.FromMinutes(1))
            {
                reported = waited;
                Console.WriteLine($"  Waiting for recovery, {waited.TotalMinutes:0} of {timeout.TotalMinutes:0} min: {state}");
            }

            await Task.Delay(Period, time, ct);
        }
    }
}
