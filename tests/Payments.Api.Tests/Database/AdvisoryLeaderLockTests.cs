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
        await using (var kill = db.DataSource.CreateCommand(
            $"SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE application_name = '{Owner}'"))
            await kill.ExecuteNonQueryAsync(Ct);

        await leader.DisposeAsync();

        await using var next = await TakeOverAsync(FirstTry);
        Assert.Equal(0, await CountOwnerSessionsAsync());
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
