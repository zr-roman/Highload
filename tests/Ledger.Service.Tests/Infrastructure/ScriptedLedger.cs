using System.Collections.Concurrent;
using Contracts;
using Ledger.Service.Ledger;

namespace Ledger.Service.Tests.Infrastructure;

/// <summary>
/// The ledger as the writers of the partitions see it, with the test in between: it takes note of every batch, and one
/// can be made to fail or to wait on its way to the database. Without a database behind it every payment is new.
/// </summary>
public sealed class ScriptedLedger(ILedgerWriter? database = null) : ILedgerWriter
{
    private readonly ConcurrentDictionary<int, ConcurrentQueue<Func<CancellationToken, Task>>> script = new();
    private readonly ConcurrentQueue<Batch> attempts = new();
    private readonly ConcurrentQueue<Batch> written = new();
    private readonly ConcurrentQueue<Batch> failed = new();

    /// <summary>Every batch the writers brought, in the order they came, a failed one as many times as it was tried.</summary>
    public IReadOnlyList<Batch> Attempts => [.. attempts];

    /// <summary>The batches that are in the ledger, in the order they got there.</summary>
    public IReadOnlyList<Batch> Written => [.. written];

    /// <summary>The attempts that did not get there.</summary>
    public IReadOnlyList<Batch> Failed => [.. failed];

    public IReadOnlyList<Guid> WrittenOf(int partition) =>
        [.. written.Where(batch => batch.Partition == partition).SelectMany(batch => batch.Payments)];

    /// <summary>The next batch of the partition that is not in the script yet does not get through.</summary>
    public void Fail(int partition) =>
        Steps(partition).Enqueue(_ => Task.FromException(new InvalidOperationException("The ledger does not answer.")));

    /// <summary>The next batch of the partition that is not in the script yet waits for the test.</summary>
    public HeldBatch Hold(int partition)
    {
        var held = new HeldBatch();
        Steps(partition).Enqueue(held.WaitAsync);
        return held;
    }

    public async Task<int> WriteBatchAsync(int partition, IReadOnlyList<PaymentCaptured> payments, CancellationToken cancellationToken)
    {
        var batch = new Batch(partition, [.. payments.Select(payment => payment.PaymentId)]);
        attempts.Enqueue(batch);

        try
        {
            if (Steps(partition).TryDequeue(out var step))
                await step(cancellationToken);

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

    private ConcurrentQueue<Func<CancellationToken, Task>> Steps(int partition) => script.GetOrAdd(partition, _ => new());

    public sealed record Batch(int Partition, IReadOnlyList<Guid> Payments);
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
