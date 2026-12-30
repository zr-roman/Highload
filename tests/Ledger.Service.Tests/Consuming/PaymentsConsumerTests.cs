using System.Diagnostics.Metrics;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Contracts;
using Ledger.Service.Consuming;
using Ledger.Service.Ledger;
using Ledger.Service.Telemetry;
using Ledger.Service.Tests.Infrastructure;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.Metrics.Testing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using Payments.Api.Tests.Infrastructure;
using Platform;

namespace Ledger.Service.Tests.Consuming;

/// <summary>
/// The consumer on a real Kafka and a real PostgreSQL: the partitions are written side by side, an offset follows its
/// payments and never the other way round, and a partition can go and come back in the middle of a write.
/// </summary>
[Collection("Consumer")]
public sealed class PaymentsConsumerTests(KafkaFixture kafka, PostgresFixture db) : IAsyncLifetime
{
    private static readonly TimeSpan CatchUp = TimeSpan.FromSeconds(30);

    /// <summary>A partition is paused at 20 messages.</summary>
    private static readonly Dictionary<string, string?> SmallLimit = new()
    {
        ["Consumer:BatchSize"] = "10",
        ["Consumer:MaxUnwrittenPerPartition"] = "20",
        ["Consumer:MaxUnwritten"] = "160",
    };

    /// <summary>However slow the machine is, the test releases the batch in time.</summary>
    private static readonly Dictionary<string, string?> LongRevokeWait = new() { ["Consumer:RevokeWaitMs"] = "10000" };

    /// <summary>Less than <see cref="LongRevokeWait"/>, and plenty for a rebalance that waits for no writer.</summary>
    private static readonly TimeSpan NoWait = TimeSpan.FromSeconds(9);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    [Fact]
    public async Task Partition_Stuck_In_The_Database_Holds_Up_Nobody_But_Itself()
    {
        // Another transaction has the clearing account of partition 0: whatever the partition writes waits for it.
        await using var other = await db.DataSource.OpenConnectionAsync(Ct);
        await using var transaction = await LockClearingAccountAsync(other, partition: 0);

        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, new()
        {
            ["Consumer:BatchSize"] = "10",
            ["Consumer:MaxUnwrittenPerPartition"] = "50",
            ["Consumer:MaxUnwritten"] = "400",
        });

        // 1. Partition 0 comes first, with more than an instance keeps of it in memory.
        var stuck = await kafka.SendAsync(partition: 0, count: 200);
        await service.WaitForGaugeAsync("ledger.consumer.unwritten", partition: 0, value: 50);

        // 2. The payments of the others come after it and are booked and committed all the same.
        foreach (var partition in Enumerable.Range(1, 7))
            await kafka.SendAsync(partition, count: 30);
        await Eventually.WaitUntilAsync(async () => (await kafka.UncommittedAsync(group)).Sum() == stuck.Length, CatchUp);
        Assert.Equal(7 * 30, await db.CountProcessedPaymentsAsync(Ct));

        // Partition 0 waits all the while: the others did not have to wait until its statement timed out.
        Assert.Empty(service.Ledger.Failed);

        // 3. Partition 0 has written nothing, committed nothing and taken no more memory. It is not read, but its lag is
        //    the true one: more payments come, and the gauge has them.
        Assert.Equal(stuck.Length, (await kafka.UncommittedAsync(group))[0]);
        stuck = [.. stuck, .. await kafka.SendAsync(partition: 0, count: 100)];
        await service.WaitForGaugeAsync("ledger.consumer.lag", partition: 0, value: stuck.Length);
        await service.WaitForGaugeAsync("ledger.consumer.unwritten", partition: 0, value: 50);

        // 4. The account is free: the partition catches up, in its order, with nothing lost and nothing booked twice.
        await transaction.RollbackAsync(Ct);
        await service.WaitUntilCommittedAsync();
        Assert.Equal(stuck, service.Ledger.WrittenOf(0));
        Assert.Equal(7 * 30 + stuck.Length, await db.CountProcessedPaymentsAsync(Ct));
        Assert.Equal(3 * (7 * 30 + stuck.Length), await db.CountPostingsAsync(Ct));
    }

    [Fact]
    public async Task Payments_Whose_Offsets_Kafka_Did_Not_Get_Are_Read_Again_And_Booked_Once()
    {
        var group = await kafka.NewGroupAsync();
        foreach (var partition in Enumerable.Range(0, 8))
            await kafka.SendAsync(partition, count: 25);

        // 1. The payments are in the ledger, their offsets are not in Kafka.
        await using (var first = Start(group, failsCommits: true))
        {
            await Eventually.WaitUntilAsync(async () => await db.CountProcessedPaymentsAsync(Ct) == 200, CatchUp);
            await Eventually.WaitUntilAsync(() => Enumerable.Range(0, 8).All(partition => first.Kafka.CommitsOf(partition).Count > 0));
        }

        Assert.Equal(200, (await kafka.UncommittedAsync(group)).Sum());
        var accounts = await db.AccountsAsync(Ct);

        // 2. So the next instance reads all of them again, and processed_payments skips every one.
        await using var second = Start(group);
        await second.WaitUntilCommittedAsync();

        Assert.Equal(200, second.Total("ledger.payments.duplicates"));
        Assert.Equal(0, second.Total("ledger.payments.applied"));
        Assert.Equal(3 * 200, await db.CountPostingsAsync(Ct));
        Assert.Equal(accounts, await db.AccountsAsync(Ct));
    }

    [Fact]
    public async Task Payment_Is_Booked_In_Its_Trace_And_Without_One_If_The_Header_Is_Broken()
    {
        const int partition = 6;
        using var spans = new RecordedSpans(LedgerTelemetry.ActivitySource);
        var trace = RecordedSpans.NewTrace();
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group);

        var broken = await kafka.SendAsync(partition, count: 1, MessageTrace.ToHeaders("no trace"));
        var traced = await kafka.SendAsync(partition, count: 1, MessageTrace.ToHeaders(RecordedSpans.TraceParent(trace)));
        await service.WaitUntilCommittedAsync();

        Assert.Equal([.. broken, .. traced], service.Ledger.WrittenOf(partition));
        await Eventually.WaitUntilAsync(() => spans.LinkedTo(trace.TraceId, "ledger batch").Count == 1);
        Assert.Equal(partition, spans.LinkedTo(trace.TraceId, "ledger batch")[0].GetTagItem("messaging.destination.partition.id"));
    }

    [Fact]
    public async Task Events_That_Must_Not_Be_Booked_Are_Kept_As_They_Came_And_The_Partition_Goes_On()
    {
        const int partition = 5;
        var valid = JsonSerializer.Serialize(LedgerData.Payment(merchantId: 42), ContractsJson.Default.PaymentCaptured);
        string?[] events =
        [
            "{}",
            """{"fee":0}""",
            valid.Replace("\"fee\":3000,", "", StringComparison.Ordinal),      // would be booked without its fee
            "not json",
            "null",
            null,
            "zero byte \0",
            valid.Replace("\"RUB\"", "\"USD\"", StringComparison.Ordinal),
            valid.Replace("\"RUB\"", "\"\\ud800\"", StringComparison.Ordinal),               // half of a surrogate pair
            valid.Replace("\"fee\":3000", "\"fee\":150001", StringComparison.Ordinal),
            valid.Replace("\"fee\":3000", $"\"fee\":{long.MinValue}", StringComparison.Ordinal),  // would overflow in the statement
            valid.Replace("\"amount\":150000", $"\"amount\":{long.MaxValue}", StringComparison.Ordinal),
        ];
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group);

        var before = await kafka.SendAsync(partition, count: 1);
        await kafka.SendRawAsync(partition, events);
        var after = await kafka.SendAsync(partition, count: 1);
        await service.WaitUntilCommittedAsync();

        Assert.Equal([.. before, .. after], service.Ledger.WrittenOf(partition));
        Assert.Equal(2, await db.CountProcessedPaymentsAsync(Ct));
        var rejected = await db.RejectedEventsAsync(Ct);
        Assert.Equal(events, rejected.Select(e => e.Payload is null ? null : Encoding.UTF8.GetString(e.Payload)));
        Assert.All(rejected, e => Assert.Equal(partition, e.Partition));
        Assert.Equal(events.Length, service.Total("ledger.messages.malformed"));
        Assert.Empty(service.Ledger.Failed);
    }

    [Fact]
    public async Task Correct_Event_Is_Booked_After_A_Wrong_One_Of_The_Same_Payment()
    {
        // A wrong event that was booked would take the id in processed_payments, and the correct one would be a repeat.
        var payment = LedgerData.Payment(merchantId: 42);
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group);

        await kafka.SendRawAsync(partition: 1,
            JsonSerializer.Serialize(payment with { Amount = 0, Fee = 0 }, ContractsJson.Default.PaymentCaptured),
            JsonSerializer.Serialize(payment, ContractsJson.Default.PaymentCaptured));
        await service.WaitUntilCommittedAsync();

        Assert.Single(await db.RejectedEventsAsync(Ct));
        Assert.Equal([payment.PaymentId], service.Ledger.WrittenOf(1));
        Assert.Equal(3, await db.CountPostingsAsync(Ct));
    }

    [Fact]
    public async Task Offset_That_Failed_To_Be_Committed_Gets_There_Without_New_Payments()
    {
        const int partition = 2;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, failsCommits: true);

        await kafka.SendAsync(partition, count: 5);
        await Eventually.WaitUntilAsync(() => service.Kafka.CommitsOf(partition).Count > 0, CatchUp);
        Assert.Equal(5, (await kafka.UncommittedAsync(group)).Sum());

        service.Kafka.FailsCommits = false;
        await service.WaitUntilCommittedAsync();
    }

    [Fact]
    public async Task Partition_That_Goes_Takes_Its_Last_Batch_And_Its_Offset_With_It()
    {
        const int partition = 2;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, LongRevokeWait);

        // 1. The payments are on their way to the database when another member joins: it gets nothing until they are there.
        var held = service.Ledger.Hold(partition);
        var payments = await kafka.SendAsync(partition, count: 5);
        await held.Reached.WaitAsync(CatchUp, Ct);
        var rebalance = kafka.JoinAndLeaveAsync(group, Ct);
        await Eventually.WaitUntilAsync(() => service.Kafka.ConsumingFor > TimeSpan.FromSeconds(1), CatchUp);
        Assert.False(rebalance.IsCompleted);

        // 2. They are, and nobody reads them again.
        held.Release();
        await rebalance.WaitAsync(CatchUp, Ct);
        await service.WaitUntilCommittedAsync();
        Assert.Equal(payments, service.Ledger.WrittenOf(partition));
        Assert.Equal(0, service.Total("ledger.payments.duplicates"));
        Assert.NotEmpty(service.Kafka.HandedOver);
    }

    [Fact]
    public async Task Service_That_Stops_Finishes_The_Batch_It_Is_Writing_And_Commits_It()
    {
        const int partition = 2;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, LongRevokeWait);
        var held = service.Ledger.Hold(partition);
        await kafka.SendAsync(partition, count: 5);
        await held.Reached.WaitAsync(CatchUp, Ct);

        var stop = service.StopAsync();
        await Task.Delay(200, Ct);
        Assert.False(stop.IsCompleted);
        held.Release();
        await stop.WaitAsync(CatchUp, Ct);

        // On a slow machine the batch went without some of the payments: those are left to the next owner.
        var written = Assert.Single(service.Ledger.Attempts).Payments.Count;
        Assert.Equal(written, await db.CountProcessedPaymentsAsync(Ct));
        Assert.Equal(5 - written, (await kafka.UncommittedAsync(group)).Sum());
    }

    [Fact]
    public async Task Service_That_Stops_Interrupts_A_Stuck_Batch_And_The_Next_One_Writes_It()
    {
        const int partition = 2;
        await using var other = await db.DataSource.OpenConnectionAsync(Ct);
        await using var transaction = await LockClearingAccountAsync(other, partition);
        var group = await kafka.NewGroupAsync();
        var payments = await kafka.SendAsync(partition, count: 5);

        await using (var first = Start(group, new() { ["Consumer:RevokeWaitMs"] = "200" }))
        {
            await Eventually.WaitUntilAsync(async () => await StuckStatementsAsync() == 1, CatchUp);

            // The account stays locked: only the interruption ends the statement.
            await first.StopAsync().WaitAsync(CatchUp, Ct);
            Assert.Empty(first.Ledger.Written);
        }

        Assert.Equal(0, await StuckStatementsAsync());
        Assert.Equal(5, (await kafka.UncommittedAsync(group)).Sum());
        await transaction.RollbackAsync(Ct);

        await using var second = Start(group);
        await second.WaitUntilCommittedAsync();
        Assert.Equal(payments, second.Ledger.WrittenOf(partition));
        Assert.Equal(0, second.Total("ledger.payments.duplicates"));
    }

    [Fact]
    public async Task Writers_That_Finish_After_Their_Partition_Left_And_Came_Back_Do_Not_Touch_The_Offset()
    {
        const int partition = 3;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, new() { ["Consumer:RevokeWaitMs"] = "100" });

        // 1. The first payments of the partition are on their way to the database, for long, and the database will not hear
        //    that nobody waits for them any more. The partition is revoked and given back, and its next writer gets no
        //    further with the same payments, nor does the one after it.
        var late = Enumerable.Range(0, 3).Select(_ => service.Ledger.Hold(partition, deaf: true)).ToList();
        await kafka.SendAsync(partition, count: 5);
        foreach (var writer in late)
        {
            await writer.Reached.WaitAsync(CatchUp, Ct);
            await kafka.JoinAndLeaveAsync(group, Ct);
        }

        // 2. The fourth reads the same payments again, and more, and writes them.
        await kafka.SendAsync(partition, count: 5);
        await service.WaitUntilCommittedAsync();
        Assert.Equal(10, await db.CountProcessedPaymentsAsync(Ct));
        var offsets = service.Kafka.CommitsOf(partition);

        // 3. The old ones get through at last. Their payments are booked already, and their offsets are behind the committed one.
        Assert.Equal(10, service.Ledger.WrittenOf(partition).Count);
        late.ForEach(writer => writer.Release());
        await service.Ledger.WaitUntilQuietAsync(CatchUp);
        Assert.Empty(service.Ledger.Failed);
        await kafka.SendAsync(partition, count: 1);
        await service.WaitUntilCommittedAsync();

        // The consumer has given Kafka one more offset since, the new writer's.
        Assert.Equal([.. offsets, offsets[^1] + 1], service.Kafka.CommitsOf(partition));
        Assert.Equal(11, await db.CountProcessedPaymentsAsync(Ct));
        Assert.Equal(3 * 11, await db.CountPostingsAsync(Ct));
    }

    [Fact]
    public async Task Partition_That_Kafka_Took_Without_Asking_Is_Not_Committed_And_Its_Writer_Keeps_Nobody_Waiting()
    {
        // 1. Kafka gives a consumer up that has not asked for messages for 6 s. This one is stuck in a commit, while one batch
        //    gets to the ledger and another does not. The statement that is stuck hears no interruption: whoever waits for
        //    it waits 13 s.
        const int written = 1, stuck = 3;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, LongRevokeWait, givenUpAfter: TimeSpan.FromSeconds(6));
        var onTheWay = service.Ledger.Hold(written);
        var late = service.Ledger.Hold(stuck, deaf: true);
        await kafka.SendAsync(written, count: 5);
        await kafka.SendAsync(stuck, count: 5);
        await onTheWay.Reached.WaitAsync(CatchUp, Ct);
        await late.Reached.WaitAsync(CatchUp, Ct);
        await service.WaitForGaugeAsync("ledger.consumer.unwritten", written, value: 5);
        var commit = service.Kafka.HoldCommits();
        await kafka.SendAsync(partition: 0, count: 5);
        await commit.Reached.WaitAsync(CatchUp, Ct);
        onTheWay.Release();
        await Task.Delay(TimeSpan.FromSeconds(8), Ct);
        Assert.Equal(5, service.Ledger.WrittenOf(written).Count);

        // 2. The partitions are lost and come back at once, and their new writers read everything again: the batch that got
        //    to the ledger too, for its offset may not be committed any more.
        commit.Release();
        await Eventually.WaitUntilAsync(
            () => service.Ledger.WrittenOf(written).Count == 10 && service.Ledger.WrittenOf(stuck).Count == 5, NoWait);
        Assert.Empty(service.Kafka.HandedOver);
        await service.WaitUntilCommittedAsync();

        // 3. The old writer is still at it. The partitions go again, and nobody waits for it now either.
        await service.StopAsync().WaitAsync(NoWait, Ct);
        Assert.Equal(5, service.Ledger.WrittenOf(stuck).Count);
        Assert.Equal(15, await db.CountProcessedPaymentsAsync(Ct));

        // 4. Nor does it add anything when it gets through at last.
        late.Release();
        await service.Ledger.WaitUntilQuietAsync(CatchUp);
        Assert.Empty(service.Ledger.Failed);
        Assert.Equal(15, await db.CountProcessedPaymentsAsync(Ct));
        Assert.Equal(3 * 15, await db.CountPostingsAsync(Ct));
    }

    [Fact]
    public async Task Partition_That_Leaves_Again_And_Again_While_The_Database_Is_Stuck_Takes_One_Connection_And_Loses_Nothing()
    {
        // 1. Another transaction has the clearing account: whoever gets the partition gets as far as that.
        const int partition = 4;
        await using var other = await db.DataSource.OpenConnectionAsync(Ct);
        await using var transaction = await LockClearingAccountAsync(other, partition);

        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, new() { ["Consumer:RevokeWaitMs"] = "200" });
        var payments = await kafka.SendAsync(partition, count: 20);

        // 2. A rebalance may give the partition away twice.
        for (var owners = 1; owners <= 3; owners++)
        {
            await Eventually.WaitUntilAsync(() => service.Ledger.Attempts.Count >= owners, CatchUp);
            await kafka.JoinAndLeaveAsync(group, Ct);
        }

        // 3. Those who had to leave have let their connections go.
        Assert.InRange(await StuckStatementsAsync(), 0, 1);

        // 4. The account is free, and the last owner writes the payments: nobody else is left to do it.
        await transaction.RollbackAsync(Ct);
        await service.WaitUntilCommittedAsync();
        Assert.Equal(payments, service.Ledger.WrittenOf(partition));
        Assert.Equal(0, service.Total("ledger.payments.duplicates"));
        Assert.Equal(3 * payments.Length, await db.CountPostingsAsync(Ct));
    }

    [Fact]
    public async Task Commit_That_Hangs_Stops_The_Reading_But_Not_The_Writes_And_Reading_Goes_On_After_It()
    {
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group);

        // 1. Partition 1 has its payments read and on their way to the database when the commit of partition 0 hangs.
        var onTheWay = service.Ledger.Hold(partition: 1);
        await kafka.SendAsync(partition: 1, count: 5);
        await onTheWay.Reached.WaitAsync(CatchUp, Ct);
        await service.WaitForGaugeAsync("ledger.consumer.unwritten", partition: 1, value: 5);
        var commit = service.Kafka.HoldCommits();
        await kafka.SendAsync(partition: 0, count: 1);
        await commit.Reached.WaitAsync(CatchUp, Ct);

        // 2. What has been read is written.
        onTheWay.Release();
        await Eventually.WaitUntilAsync(async () => await db.CountProcessedPaymentsAsync(Ct) == 6, CatchUp);

        // 3. What comes now waits for the commit, and no longer than that.
        await kafka.SendAsync(partition: 2, count: 5);
        await Task.Delay(500, Ct);
        Assert.Equal(6, await db.CountProcessedPaymentsAsync(Ct));

        commit.Release();
        await service.WaitUntilCommittedAsync();
        Assert.Equal(11, await db.CountProcessedPaymentsAsync(Ct));
    }

    [Fact]
    public async Task Partition_That_Was_Paused_When_It_Left_Is_Read_When_It_Comes_Back()
    {
        const int partition = 5;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, SmallLimit);

        var held = service.Ledger.Hold(partition);
        var payments = await kafka.SendAsync(partition, count: 100);
        await held.Reached.WaitAsync(CatchUp, Ct);
        await service.WaitForGaugeAsync("ledger.consumer.unwritten", partition, value: 20);

        // The Kafka client keeps the pause of a partition that comes back: without a resume nobody would read it again.
        await kafka.JoinAndLeaveAsync(group, Ct);
        held.Release();

        await service.WaitUntilCommittedAsync();
        Assert.Equal(payments.Length, await db.CountProcessedPaymentsAsync(Ct));
    }

    [Fact]
    public async Task Instance_Keeps_No_More_In_Memory_Than_It_May_When_All_Its_Partitions_Are_Stuck()
    {
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, new()
        {
            ["Consumer:BatchSize"] = "5",
            ["Consumer:MaxUnwrittenPerPartition"] = "50",
            ["Consumer:MaxUnwritten"] = "80",
        });
        var partitions = Enumerable.Range(0, 8).ToList();
        var held = partitions.Select(partition => service.Ledger.Hold(partition)).ToList();

        // A partition alone may keep 50. Eight share the 80 of the instance, and each is paused at 10.
        foreach (var partition in partitions)
            await kafka.SendAsync(partition, count: 60);
        foreach (var partition in partitions)
            await service.WaitForGaugeAsync("ledger.consumer.unwritten", partition, value: 10);

        // It stays so, although there is more to read.
        await Task.Delay(1500, Ct);
        Assert.Equal(80, partitions.Sum(partition => service.Gauge("ledger.consumer.unwritten", partition)));

        held.ForEach(batch => batch.Release());
        await service.WaitUntilCommittedAsync();
        Assert.Equal(8 * 60, await db.CountProcessedPaymentsAsync(Ct));
    }

    [Fact]
    public async Task Lag_That_Cannot_Be_Asked_For_Does_Not_Stop_The_Payments()
    {
        const int partition = 6;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, SmallLimit);
        service.Ends.Error = new InvalidOperationException("Not an error of Kafka.");

        // 1. The partition is paused, so its end is asked for, and what comes back is an error nobody has thought of.
        var held = service.Ledger.Hold(partition);
        var payments = await kafka.SendAsync(partition, count: 100);
        await Eventually.WaitUntilAsync(() => service.Ends.Asked >= 2, CatchUp);

        // 2. The payments are read on, and when Kafka answers again the lag is the true one.
        await kafka.SendAsync(partition: 0, count: 5);
        await Eventually.WaitUntilAsync(async () => await db.CountProcessedPaymentsAsync(Ct) == 5, CatchUp);
        service.Ends.Error = null;
        payments = [.. payments, .. await kafka.SendAsync(partition, count: 100)];
        await service.WaitForGaugeAsync("ledger.consumer.lag", partition, value: payments.Length);

        held.Release();
        await service.WaitUntilCommittedAsync();
        Assert.Equal(payments, service.Ledger.WrittenOf(partition));
    }

    [Fact]
    public async Task Partition_May_Leave_And_Come_Back_While_Kafka_Is_Being_Asked_For_Its_End()
    {
        const int partition = 6;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, SmallLimit);

        var question = service.Ends.Hold();
        var held = service.Ledger.Hold(partition);
        var payments = await kafka.SendAsync(partition, count: 100);
        await question.Reached.WaitAsync(CatchUp, Ct);

        // The rebalance does not wait for the answer, nor do the payments. The answer finds the partition with another owner.
        await kafka.JoinAndLeaveAsync(group, Ct);
        held.Release();
        await service.WaitUntilCommittedAsync();
        question.Release();

        await kafka.SendAsync(partition, count: 1);
        await service.WaitUntilCommittedAsync();
        Assert.Equal(payments.Length + 1, await db.CountProcessedPaymentsAsync(Ct));
    }

    [Fact]
    public async Task Service_Stopped_While_Kafka_Is_Being_Asked_For_An_End_Commits_What_It_Has_Written()
    {
        const int partition = 6;
        var group = await kafka.NewGroupAsync();
        await using var service = Start(group, new(SmallLimit) { ["Consumer:RevokeWaitMs"] = "0" });

        // 1. The partition is stuck and paused, and its end is being asked for. Nobody waits for its batch.
        var question = service.Ends.Hold();
        service.Ledger.Hold(partition);
        await kafka.SendAsync(partition, count: 100);
        await question.Reached.WaitAsync(CatchUp, Ct);
        await kafka.SendAsync(partition: 0, count: 5);
        await Eventually.WaitUntilAsync(async () => await db.CountProcessedPaymentsAsync(Ct) == 5, CatchUp);

        // 2. The client must not go away under the question: the consumer waits for the answer, and then leaves in order.
        var stop = service.StopAsync();
        await Task.Delay(500, Ct);
        Assert.False(stop.IsCompleted);
        question.Release();
        await stop.WaitAsync(CatchUp, Ct);

        var uncommitted = await kafka.UncommittedAsync(group);
        Assert.Equal((0, 100), (uncommitted[0], uncommitted[partition]));
    }

    [Theory]
    [InlineData("ledger", 500, 20, 50, 10_000, 40_000, 2_000, true)]
    [InlineData("ledger", 1, 0, 1, 1, 8, 2_000, true)]                    // a statement for every payment
    [InlineData("ledger", 1, 0, 1, 1, 7, 2_000, false)]                   // less than a message for each of the 8 partitions
    [InlineData("", 500, 20, 50, 10_000, 40_000, 2_000, false)]
    [InlineData("ledger", 0, 20, 50, 10_000, 40_000, 2_000, false)]
    [InlineData("ledger", 500, -1, 50, 10_000, 40_000, 2_000, false)]
    [InlineData("ledger", 500, 1001, 50, 10_000, 40_000, 2_000, false)]
    [InlineData("ledger", 500, 20, 0, 10_000, 40_000, 2_000, false)]      // Kafka would never hear of the offsets
    [InlineData("ledger", 500, 20, 1001, 10_000, 40_000, 2_000, false)]
    [InlineData("ledger", 500, 20, 50, 499, 40_000, 2_000, false)]        // a batch would never be full
    [InlineData("ledger", 500, 20, 50, 10_000, 40_000, 0, true)]          // a batch being written is interrupted at once
    [InlineData("ledger", 500, 20, 50, 10_000, 40_000, -1, false)]
    [InlineData("ledger", 500, 20, 50, 10_000, 40_000, 10_001, false)]
    [InlineData("ledger", 500, 20, 50, 10_000, 9_999, 2_000, false)]      // one partition could not get its limit
    public void Settings_Out_Of_Range_Stop_The_Service_At_Start(
        string group, int batchSize, int batchDelay, int commitInterval, int perPartition, int perInstance, int revokeWait, bool valid)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Consumer:GroupId"] = group,
            ["Consumer:BatchSize"] = $"{batchSize}",
            ["Consumer:MaxBatchDelayMs"] = $"{batchDelay}",
            ["Consumer:CommitIntervalMs"] = $"{commitInterval}",
            ["Consumer:MaxUnwrittenPerPartition"] = $"{perPartition}",
            ["Consumer:MaxUnwritten"] = $"{perInstance}",
            ["Consumer:RevokeWaitMs"] = $"{revokeWait}",
        }).Build();
        using var provider = new ServiceCollection().AddPaymentsConsumer(configuration.GetSection("Consumer")).BuildServiceProvider();

        var error = Record.Exception(provider.GetRequiredService<IStartupValidator>().Validate);    // what the host calls first

        Assert.Equal(valid, error is null);
        if (!valid)
            Assert.IsType<OptionsValidationException>(error);
    }

    [Theory]
    [InlineData(1, 10_000)]
    [InlineData(4, 10_000)]     // two instances: each partition has its full limit
    [InlineData(8, 5_000)]      // one instance: they share what the instance may keep
    public void Partitions_Share_The_Limit_Of_The_Instance_Equally(int partitions, int limit) =>
        Assert.Equal(limit, new ConsumerOptions().UnwrittenLimit(partitions));

    /// <summary>Whatever the partition writes waits until the transaction ends.</summary>
    private static async Task<NpgsqlTransaction> LockClearingAccountAsync(NpgsqlConnection connection, int partition)
    {
        var transaction = await connection.BeginTransactionAsync(Ct);
        await using var insert = new NpgsqlCommand($"INSERT INTO accounts (id, balance) VALUES ('clearing:p{partition}', 0)", connection, transaction);
        await insert.ExecuteNonQueryAsync(Ct);
        return transaction;
    }

    /// <summary>How many statements wait for a lock in the ledger now: each has a connection.</summary>
    private async Task<long> StuckStatementsAsync()
    {
        await using var command = db.DataSource.CreateCommand(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'");
        return (long)(await command.ExecuteScalarAsync(Ct))!;
    }

    private RunningConsumer Start(
        string group, Dictionary<string, string?>? settings = null, bool failsCommits = false, TimeSpan? givenUpAfter = null)
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(settings ?? [])
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ConnectionStrings:Kafka"] = kafka.BootstrapServers,
                ["Consumer:GroupId"] = group,
            })
            .Build();

        // As Program.cs has it, but the ledger and the Kafka client are the ones a test can watch.
        var services = new ServiceCollection()
            .AddMetrics()
            .AddLogging()
            .AddSingleton<IConfiguration>(configuration)
            .AddSingleton(TimeProvider.System)
            .AddSingleton(db.DataSource)
            .AddPaymentsConsumer(configuration.GetSection("Consumer"))
            .AddSingleton(provider => new ScriptedLedger(ActivatorUtilities.CreateInstance<LedgerWriter>(provider)))
            .AddSingleton<ILedgerWriter>(provider => provider.GetRequiredService<ScriptedLedger>())
            .BuildServiceProvider();

        return new RunningConsumer(services, kafka, group, failsCommits, givenUpAfter);
    }

    private sealed class RunningConsumer : IAsyncDisposable
    {
        private readonly ServiceProvider services;
        private readonly KafkaFixture kafka;
        private readonly string group;
        private readonly ObservedConsumer consumer;
        private readonly Dictionary<string, MetricCollector<long>> metrics;

        public RunningConsumer(ServiceProvider services, KafkaFixture kafka, string group, bool failsCommits, TimeSpan? givenUpAfter)
        {
            this.services = services;
            this.kafka = kafka;
            this.group = group;
            string[] instruments = ["ledger.consumer.lag", "ledger.consumer.unwritten", "ledger.payments.applied", "ledger.payments.duplicates", "ledger.messages.malformed"];
            metrics = instruments.ToDictionary(
                name => name, name => new MetricCollector<long>(services.GetRequiredService<IMeterFactory>(), LedgerMetrics.MeterName, name));

            consumer = ActivatorUtilities.CreateInstance<ObservedConsumer>(services);
            consumer.FailsCommits = failsCommits;
            consumer.GivenUpAfter = givenUpAfter;
            _ = consumer.StartAsync(CancellationToken.None);
        }

        public ScriptedLedger Ledger => services.GetRequiredService<ScriptedLedger>();

        /// <summary>The consumer makes its client on a thread of its own: there may be none yet right after the start.</summary>
        public ObservedKafka Kafka => SpinWait.SpinUntil(() => consumer.Client is not null, CatchUp)
            ? consumer.Client!
            : throw new TimeoutException("The consumer has not started.");

        /// <summary>How the ends of the paused partitions are asked for.</summary>
        public AskedEnds Ends => consumer.Ends;

        public long Total(string counter) => metrics[counter].GetMeasurementSnapshot().Sum(measurement => measurement.Value);

        public long? Gauge(string gauge, int partition)
        {
            metrics[gauge].RecordObservableInstruments();
            return metrics[gauge].GetMeasurementSnapshot().LastOrDefault(m => (int)m.Tags["partition"]! == partition)?.Value;
        }

        public Task WaitForGaugeAsync(string gauge, int partition, long value) =>
            Eventually.WaitUntilAsync(() => Gauge(gauge, partition) == value, CatchUp);

        public Task WaitUntilCommittedAsync() =>
            Eventually.WaitUntilAsync(async () => (await kafka.UncommittedAsync(group)).All(left => left == 0), CatchUp);

        /// <summary>Stops the consumer as the host does; what the loop has failed with, if it has, comes out here.</summary>
        public async Task StopAsync()
        {
            await consumer.StopAsync(CancellationToken.None);
            await consumer.ExecuteTask!;
        }

        // A test that has failed may have left something hanging, and the consumer would never stop.
        public async ValueTask DisposeAsync()
        {
            Ledger.LetGo();
            Ends.LetGo();
            consumer.Client?.LetGo();
            await consumer.StopAsync(CancellationToken.None).WaitAsync(CatchUp);
            await Ledger.WaitUntilQuietAsync(CatchUp);

            consumer.Dispose();
            await services.DisposeAsync();
        }
    }

    private sealed class ObservedConsumer(
        IConfiguration configuration, IOptions<ConsumerOptions> options, ILedgerWriter ledger, LedgerMetrics metrics,
        TimeProvider time, ILogger<PaymentsConsumer> logger) : PaymentsConsumer(configuration, options, ledger, metrics, time, logger)
    {
        private volatile ObservedKafka? client;

        public bool FailsCommits { get; set; }

        /// <summary>How long the consumer may go without asking for messages before it loses its partitions; 5 minutes by default.</summary>
        public TimeSpan? GivenUpAfter { get; set; }

        public AskedEnds Ends { get; } = new();

        public ObservedKafka? Client => client;

        protected override ConsumerConfig NewConfig()
        {
            var config = base.NewConfig();

            // The client does not take a limit below the session timeout.
            if (GivenUpAfter is { } limit)
                config.MaxPollIntervalMs = config.SessionTimeoutMs = (int)limit.TotalMilliseconds;

            return config;
        }

        protected override IConsumer<string, string> Build(ConsumerBuilder<string, string> builder)
        {
            var consumer = ObservedKafka.Around(base.Build(builder), out var observed);
            observed.FailsCommits = FailsCommits;
            client = observed;
            return consumer;
        }

        protected override async Task<Dictionary<int, long>> AskEndsAsync(IReadOnlyCollection<TopicPartition> partitions)
        {
            await Ends.AskAsync();
            return await base.AskEndsAsync(partitions);
        }
    }

    /// <summary>The questions to Kafka for the ends of the paused partitions, with the test in between.</summary>
    private sealed class AskedEnds
    {
        private int asked;
        private volatile HeldBatch? held;
        private volatile Exception? error;

        public int Asked => Volatile.Read(ref asked);

        /// <summary>What comes back instead of an answer.</summary>
        public Exception? Error { get => error; set => error = value; }

        /// <summary>The next questions wait until the gate is released.</summary>
        public HeldBatch Hold() => held = new HeldBatch();

        /// <summary>No question waits any more.</summary>
        public void LetGo() => held?.Release();

        public async Task AskAsync()
        {
            Interlocked.Increment(ref asked);
            if (held is { } gate)
                await gate.WaitAsync(CancellationToken.None);
            if (error is { } failure)
                throw failure;
        }
    }
}
