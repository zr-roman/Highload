using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Confluent.Kafka;

namespace Ledger.Service.Tests.Infrastructure;

/// <summary>
/// The Kafka client of the ledger with the test in between: a real one, except that the test sees the offsets the ledger
/// commits, and can keep them from Kafka.
/// </summary>
public class ObservedKafka : DispatchProxy
{
    private readonly ConcurrentQueue<TopicPartitionOffset> commits = new();
    private readonly ConcurrentQueue<TopicPartitionOffset> handedOver = new();
    private IConsumer<string, string> client = null!;
    private volatile HeldBatch? held;
    private long consumingSince;

    /// <summary>Every commit fails, and Kafka does not get the offset.</summary>
    public bool FailsCommits { get; set; }

    /// <summary>
    /// How long the last call of Consume has taken so far. The ledger waits 100 ms for a message at most: a longer one is
    /// a rebalance, which runs inside it.
    /// </summary>
    public TimeSpan ConsumingFor =>
        Volatile.Read(ref consumingSince) is var since and not 0 ? Stopwatch.GetElapsedTime(since) : TimeSpan.Zero;

    /// <summary>The next commits hang until the gate is released, as without a coordinator of the group.</summary>
    public HeldBatch HoldCommits() => held = new HeldBatch();

    /// <summary>Nothing hangs any more.</summary>
    public void LetGo() => held?.Release();

    /// <summary>The offsets the ledger has committed or tried to, in this order.</summary>
    public IReadOnlyList<long> CommitsOf(int partition) =>
        [.. commits.Where(offset => offset.Partition.Value == partition).Select(offset => offset.Offset.Value)];

    /// <summary>Those among them that were committed inside a rebalance, as partitions went.</summary>
    public IReadOnlyList<TopicPartitionOffset> HandedOver => [.. handedOver];

    public static IConsumer<string, string> Around(IConsumer<string, string> client, out ObservedKafka observed)
    {
        var proxy = Create<IConsumer<string, string>, ObservedKafka>();
        observed = (ObservedKafka)proxy;
        observed.client = client;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        if (targetMethod!.Name == nameof(IConsumer<,>.Commit) && args is [IEnumerable<TopicPartitionOffset> offsets])
        {
            foreach (var offset in offsets)
            {
                commits.Enqueue(offset);
                if (Volatile.Read(ref consumingSince) != 0)
                    handedOver.Enqueue(offset);
            }

            held?.WaitAsync(CancellationToken.None).GetAwaiter().GetResult();

            if (FailsCommits)
                throw new KafkaException(ErrorCode.NotCoordinatorForGroup);
        }

        var consumes = targetMethod.Name == nameof(IConsumer<,>.Consume);
        try
        {
            if (consumes)
                Volatile.Write(ref consumingSince, Stopwatch.GetTimestamp());
            return targetMethod.Invoke(client, args);
        }
        catch (TargetInvocationException e)
        {
            ExceptionDispatchInfo.Capture(e.InnerException!).Throw();
            throw;
        }
        finally
        {
            if (consumes)
                Volatile.Write(ref consumingSince, 0);
        }
    }
}
