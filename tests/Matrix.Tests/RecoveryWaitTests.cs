namespace Matrix.Tests;

/// <summary>The waits for pending_payments, on a clock that jumps from one poll to the next.</summary>
public class RecoveryWaitTests
{
    private static readonly QueueState Empty = new(0, 0);

    private readonly JumpingTime time = new();
    private int polls;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Queue_That_Empties_Within_Five_Minutes_Leaves_The_Repeat_Valid()
    {
        var wait = await Queue(emptyAfter: TimeSpan.FromSeconds(299)).WaitAfterLoadAsync(Ct);

        Assert.Equal(time.GetLocalNow(), wait.EmptyAt);
        Assert.Equal(TimeSpan.FromSeconds(299), time.Passed);
    }

    [Fact]
    public async Task Queue_Not_Empty_In_Five_Minutes_Is_Reported_And_Stops_Nothing()
    {
        var wait = await Queue(emptyAfter: TimeSpan.FromHours(1)).WaitAfterLoadAsync(Ct);

        Assert.Null(wait.EmptyAt);
        Assert.Equal(new QueueState(12, 3), wait.Left);
        Assert.Equal(TimeSpan.FromMinutes(5), time.Passed);
    }

    [Fact]
    public async Task Next_Measurement_Waits_Up_To_Fifteen_Minutes_More()
    {
        var queue = Queue(emptyAfter: TimeSpan.FromMinutes(19));

        Assert.Null((await queue.WaitAfterLoadAsync(Ct)).EmptyAt);
        await queue.EnsureEmptyAsync("run 1000b", Ct);

        Assert.Equal(TimeSpan.FromMinutes(19), time.Passed);
    }

    [Fact]
    public async Task Queue_That_Never_Empties_Stops_The_Series_And_Says_What_Is_Left()
    {
        var queue = Queue(emptyAfter: TimeSpan.FromHours(1));

        var error = await Assert.ThrowsAsync<MatrixException>(() => queue.EnsureEmptyAsync("run 1000b", Ct));

        Assert.Equal(TimeSpan.FromMinutes(15), time.Passed);
        Assert.Contains("stopped before run 1000b", error.Message, StringComparison.Ordinal);
        Assert.Contains("not empty after 15 min", error.Message, StringComparison.Ordinal);
        Assert.Contains("12 payments in pending_payments, 3 of them in manual review", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Queue_Of_Manual_Review_Alone_Is_Not_Waited_For()
    {
        var queue = new RecoveryWait(_ => Task.FromResult(new QueueState(2, 2)), time);

        Assert.Null((await queue.WaitAfterLoadAsync(Ct)).EmptyAt);
        var error = await Assert.ThrowsAsync<MatrixException>(() => queue.EnsureEmptyAsync("run 1000b", Ct));

        Assert.Equal(TimeSpan.Zero, time.Passed);
        Assert.Contains("waiting longer is no use", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Empty_Queue_Is_Polled_Once()
    {
        await Queue(emptyAfter: TimeSpan.Zero).EnsureEmptyAsync("run 1000a", Ct);

        Assert.Equal(1, polls);
        Assert.Equal(TimeSpan.Zero, time.Passed);
    }

    private RecoveryWait Queue(TimeSpan emptyAfter) => new(
        _ =>
        {
            polls++;
            return Task.FromResult(time.Passed >= emptyAfter ? Empty : new QueueState(12, 3));
        },
        time);

    /// <summary>
    /// A timer moves the clock to its due time and fires at once: 15 min of polls take no time. FakeTimeProvider would
    /// have the test move the clock between two polls, and guess when the wait has set its next timer.
    /// </summary>
    private sealed class JumpingTime : TimeProvider
    {
        private static readonly DateTimeOffset Start = new(2026, 12, 22, 12, 0, 0, TimeSpan.Zero);

        public TimeSpan Passed { get; private set; }

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Passed.Ticks;

        public override DateTimeOffset GetUtcNow() => Start + Passed;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            Passed += dueTime;
            return System.CreateTimer(callback, state, TimeSpan.Zero, Timeout.InfiniteTimeSpan);
        }
    }
}
