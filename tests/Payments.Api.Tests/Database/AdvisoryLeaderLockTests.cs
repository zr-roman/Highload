using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Payments.Api.Database;
using Payments.Api.Tests.Infrastructure;

namespace Payments.Api.Tests.Database;

/// <summary>
/// The lock of a job is free as soon as its owner lets it go, while the pool of the owner still keeps the session open.
/// With No Reset On Close=true nothing else would free it; without it, only the next use of the same connection.
/// </summary>
[Collection("Postgres")]
public sealed class AdvisoryLeaderLockTests(PostgresFixture db)
{
    // A key of its own: the locks of the jobs belong to the tests of recovery.
    private const long Key = 7_399_001;

    private const string Owner = "leader-lock-owner";

    // A free lock is taken by the first try. The second one comes 5 s later, so a lock still held fails the test.
    private static readonly TimeSpan FirstTry = TimeSpan.FromSeconds(3);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Disposed_Lock_Goes_To_The_Next_Instance_At_Once(bool noResetOnClose)
    {
        await using var owner = OwnerPool(noResetOnClose);
        var leader = await AcquireAsync(owner, NullLogger.Instance);
        await Assert.ThrowsAsync<TimeoutException>(() => TakeOverAsync(TimeSpan.FromMilliseconds(300)));

        await leader.DisposeAsync();

        await using var next = await TakeOverAsync(FirstTry);
        Assert.Equal(1, await CountOwnerSessionsAsync());
    }

    [Fact]
    public async Task Acquisition_That_Fails_After_The_Lock_Is_Granted_Frees_It()
    {
        await using var owner = OwnerPool(noResetOnClose: true);

        // The failure between the grant and the return, as a cancellation at that moment is.
        await Assert.ThrowsAsync<GrantedException>(() => AcquireAsync(owner, new ThrowsOnceGranted()));

        await using var next = await TakeOverAsync(FirstTry);
        Assert.Equal(1, await CountOwnerSessionsAsync());
    }

    [Fact]
    public async Task Lock_Of_A_Broken_Connection_Is_Disposed_Without_An_Error()
    {
        await using var owner = OwnerPool(noResetOnClose: true);
        var leader = await AcquireAsync(owner, NullLogger.Instance);
        await KillOwnerSessionsAsync();

        await leader.DisposeAsync();

        await using var next = await TakeOverAsync(FirstTry);
        Assert.Equal(0, await CountOwnerSessionsAsync());
    }

    [Fact]
    public async Task Job_Ends_When_The_Session_Is_Lost_And_Only_Then_Starts_Again()
    {
        await using var owner = OwnerPool(noResetOnClose: true);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        int started = 0, running = 0, together = 0;
        var leading = AdvisoryLeaderLock.RunAsLeaderAsync(owner, Key, "Test job", NullLogger.Instance, async lost =>
        {
            Interlocked.Increment(ref started);
            together = Math.Max(together, Interlocked.Increment(ref running));
            try
            {
                await Task.Delay(Timeout.Infinite, lost);
            }
            finally
            {
                await Task.Delay(TimeSpan.FromMilliseconds(200), CancellationToken.None);   // a job slow to stop
                Interlocked.Decrement(ref running);
            }
        }, stop.Token);
        await Eventually.WaitUntilAsync(() => Volatile.Read(ref started) == 1);

        await KillOwnerSessionsAsync();

        await Eventually.WaitUntilAsync(() => Volatile.Read(ref started) == 2);
        Assert.Equal(1, together);

        // Stopping frees the lock at once, as before.
        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => leading);
        await using var next = await TakeOverAsync(FirstTry);
    }

    [Fact]
    public async Task Waiting_Instance_Survives_The_Loss_Of_Its_Connection()
    {
        await using var owner = OwnerPool(noResetOnClose: true);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task waiting;
        await using (await AdvisoryLeaderLock.AcquireAsync(db.DataSource, Key, "Leader", NullLogger.Instance, Ct))
        {
            waiting = AdvisoryLeaderLock.RunAsLeaderAsync(owner, Key, "Test job", NullLogger.Instance, lost =>
            {
                started.SetResult();
                return Task.Delay(Timeout.Infinite, lost);
            }, stop.Token);
            await Eventually.WaitUntilAsync(async () => await CountOwnerSessionsAsync() == 1);
            await KillOwnerSessionsAsync();
        }

        // Its next try fails 5 s after the first one, and the one 5 s later takes the lock.
        await started.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);

        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting);
    }

    [Fact]
    public async Task Failure_Of_The_Job_Itself_Is_Not_Hidden()
    {
        await using var owner = OwnerPool(noResetOnClose: true);

        await Assert.ThrowsAsync<GrantedException>(() => AdvisoryLeaderLock.RunAsLeaderAsync(
            owner, Key, "Test job", NullLogger.Instance, _ => Task.FromException(new GrantedException()), Ct));

        await using var next = await TakeOverAsync(FirstTry);
    }

    [Fact]
    public async Task Session_That_Fails_To_Release_The_Lock_Is_Closed_Instead_Of_Going_Back_To_The_Pool()
    {
        // The search path puts this function before the one of the server: the release fails, the session lives on.
        await ExecuteAsync("""
            CREATE SCHEMA broken_unlock;
            CREATE FUNCTION broken_unlock.pg_advisory_unlock_all() RETURNS void LANGUAGE plpgsql
                AS $$ BEGIN RAISE EXCEPTION 'the release fails'; END $$;
            """);
        try
        {
            await using var owner = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(db.ConnectionString)
            {
                ApplicationName = Owner,
                NoResetOnClose = true,
                Options = "-c search_path=broken_unlock,pg_catalog",
            });
            var leader = await AcquireAsync(owner, NullLogger.Instance);

            await leader.DisposeAsync();

            // The server frees the lock when it ends the session, a moment after the client has closed it.
            await Eventually.WaitUntilAsync(async () => await CountOwnerSessionsAsync() == 0);
            await using var next = await TakeOverAsync(FirstTry);
        }
        finally
        {
            await ExecuteAsync("DROP SCHEMA broken_unlock CASCADE");
        }
    }

    private NpgsqlDataSource OwnerPool(bool noResetOnClose) => NpgsqlDataSource.Create(
        new NpgsqlConnectionStringBuilder(db.ConnectionString) { ApplicationName = Owner, NoResetOnClose = noResetOnClose });

    private static Task<AdvisoryLeaderLock> AcquireAsync(NpgsqlDataSource pool, ILogger logger) =>
        AdvisoryLeaderLock.AcquireAsync(pool, Key, "Test job", logger, Ct);

    /// <summary>Another instance of the service, with a pool of its own, that gives up after the timeout.</summary>
    private async Task<AdvisoryLeaderLock> TakeOverAsync(TimeSpan timeout)
    {
        using var giveUp = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        giveUp.CancelAfter(timeout);
        try
        {
            return await AdvisoryLeaderLock.AcquireAsync(db.DataSource, Key, "Next instance", NullLogger.Instance, giveUp.Token);
        }
        catch (OperationCanceledException) when (!Ct.IsCancellationRequested)
        {
            throw new TimeoutException($"The lock was still held after {timeout}");
        }
    }

    private Task KillOwnerSessionsAsync() =>
        ExecuteAsync($"SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE application_name = '{Owner}'");

    private async Task ExecuteAsync(string sql)
    {
        await using var command = db.DataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(Ct);
    }

    private async Task<long> CountOwnerSessionsAsync()
    {
        await using var command = db.DataSource.CreateCommand($"SELECT count(*) FROM pg_stat_activity WHERE application_name = '{Owner}'");
        return (long)(await command.ExecuteScalarAsync(Ct))!;
    }

    private sealed class GrantedException : Exception;

    /// <summary>Fails on the first message after the lock is granted: "is the leader".</summary>
    private sealed class ThrowsOnceGranted : ILogger
    {
        private const int Acquired = 1027;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (eventId.Id == Acquired)
                throw new GrantedException();
        }
    }
}
