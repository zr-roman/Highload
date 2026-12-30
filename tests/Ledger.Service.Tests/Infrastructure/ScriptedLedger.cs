using System.Collections.Concurrent;
using Contracts;
using Ledger.Service.Ledger;
using Payments.Api.Tests.Infrastructure;

namespace Ledger.Service.Tests.Infrastructure;

/// <summary>
/// The ledger as the writers of the partitions see it, with the test in between: it takes note of every batch, and one
/// can be made to fail or to wait on its way to the database. Without a database behind it every payment is new.
/// </summary>
public sealed class ScriptedLedger(ILedgerWriter? database = null) : ILedgerWriter
{
    private readonly ConcurrentDictionary<int, ConcurrentQueue<Step>> script = new();
    private readonly ConcurrentQueue<Batch> attempts = new();
    private readonly ConcurrentQueue<Batch> written = new();
    private readonly ConcurrentQueue<Batch> failed = new();
    private readonly ConcurrentQueue<HeldBatch> holds = new();
    private readonly ConcurrentQueue<RejectedEvent> rejected = new();

    /// <summary>Every batch the writers brought, in the order they came, a failed one as many times as it was tried.</summary>
    public IReadOnlyList<Batch> Attempts => [.. attempts];

    /// <summary>The batches that are in the ledger, in the order they got there.</summary>
    public IReadOnlyList<Batch> Written => [.. written];

    /// <summary>The attempts that did not get there.</summary>
    public IReadOnlyList<Batch> Failed => [.. failed];

    /// <summary>The events that were kept as rejected, in the order they came.</summary>
    public IReadOnlyList<RejectedEvent> Rejected => [.. rejected];

    /// <summary>How many times from now on an event cannot be kept as rejected.</summary>
    public int FailsToReject { get; set; }

    public IReadOnlyList<Guid> WrittenOf(int partition) =>
        [.. written.Where(batch => batch.Partition == partition).SelectMany(batch => batch.Payments)];

    /// <summary>The next batch of the partition that is not in the script yet does not get through.</summary>
    public void Fail(int partition) =>
        Steps(partition).Enqueue(new Step(_ => Task.FromException(new InvalidOperationException("The ledger does not answer."))));

    /// <summary>
    /// The next batch of the partition that is not in the script yet waits for the test. An interruption cuts it off, unless
    /// it is <paramref name="deaf"/>, as a statement on a server that did not get the word.
    /// </summary>
    public HeldBatch Hold(int partition, bool deaf = false)
    {
        var held = new HeldBatch();
        holds.Enqueue(held);
        Steps(partition).Enqueue(new Step(held.WaitAsync, deaf));
        return held;
    }

    /// <summary>No batch waits for the test any more.</summary>
    public void LetGo()
    {
        foreach (var held in holds)
            held.Release();
    }

    /// <summary>
    /// Ends when no batch is on its way. A writer that nobody waits for may still be at it after the service has stopped, and
    /// would write into the database of the next test.
    /// </summary>
    public Task WaitUntilQuietAsync(TimeSpan timeout) =>
        Eventually.WaitUntilAsync(() => attempts.Count == written.Count + failed.Count, timeout);

    public async Task<int> WriteBatchAsync(int partition, IReadOnlyList<PaymentCaptured> payments, CancellationToken cancellationToken)
    {
        var batch = new Batch(partition, [.. payments.Select(payment => payment.PaymentId)]);
        attempts.Enqueue(batch);

        try
        {
            if (Steps(partition).TryDequeue(out var step))
            {
                if (step.Deaf)
                    cancellationToken = CancellationToken.None;
                await step.RunAsync(cancellationToken);
            }

            var applied = database is null ? payments.Count : await database.WriteBatchAsync(partition, payments, cancellationToken);
            written.Enqueue(batch);
            return applied;
        }
        catch
        {
            failed.Enqueue(batch);
            throw;
        }
    }

    public async Task RejectAsync(IReadOnlyList<RejectedEvent> events, CancellationToken cancellationToken)
    {
        if (FailsToReject > 0)
        {
            FailsToReject--;
            throw new InvalidOperationException("The ledger does not answer.");
        }

        if (database is not null)
            await database.RejectAsync(events, cancellationToken);
        foreach (var one in events)
            rejected.Enqueue(one);
    }

    private ConcurrentQueue<Step> Steps(int partition) => script.GetOrAdd(partition, _ => new());

    public sealed record Batch(int Partition, IReadOnlyList<Guid> Payments);

    private sealed record Step(Func<CancellationToken, Task> RunAsync, bool Deaf = false);
}

/// <summary>A batch on its way to the database, or a request on its way to Kafka: it is there once <see cref="Reached"/>, and goes on after <see cref="Release"/>.</summary>
public sealed class HeldBatch
{
    private readonly TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource released = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public Task Reached => reached.Task;

    public void Release() => released.TrySetResult();

    public async Task WaitAsync(CancellationToken cancellationToken)
    {
        reached.TrySetResult();
        await released.Task.WaitAsync(cancellationToken);
    }
}
