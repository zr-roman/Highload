using Npgsql;
using System.Diagnostics;
using Payments.Api.Telemetry;

namespace Payments.Api.Database;

/// <summary>
/// A session lock on a connection of its own: when the process dies, the connection closes and another instance becomes
/// the leader. The connection is idle, but not "idle in transaction".
/// The service is the leader for as long as that session lives, and the server may end it while the process works on: a
/// failover, a cut network. The jobs therefore run in <see cref="RunAsLeaderAsync"/>, which watches the session. For a
/// moment there can still be two leaders, until the former one notices, so what the leader writes must not rely on being
/// the only one. DisposeAsync frees the lock explicitly, because the connection goes
/// back to the pool and the session lives on with the lock. DISCARD ALL would free it only when the connection is next
/// taken from the pool, and with No Reset On Close=true it is not sent at all.
/// </summary>
internal sealed class AdvisoryLeaderLock : IAsyncDisposable
{
    private readonly NpgsqlDataSource dataSource;
    private readonly NpgsqlConnection connection;
    private readonly ILogger logger;
    private readonly string jobName;

    private AdvisoryLeaderLock(NpgsqlDataSource dataSource, NpgsqlConnection connection, string jobName, ILogger logger)
    {
        this.dataSource = dataSource;
        this.connection = connection;
        this.jobName = jobName;
        this.logger = logger;
    }

    private static readonly TimeSpan RetryInterval = TimeSpan.FromSeconds(5);

    // A session that ends says so at once. A network that has gone silent shows only when a query gets no answer: 10 s in
    // all, before the server gives the lock away (its keepalives take 25 s, deploy/k8s/postgres.yaml).
    private static readonly TimeSpan CheckInterval = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan CheckTimeout = TimeSpan.FromSeconds(5);

    // The unlock runs while the service stops: a connection that no longer answers must not take up the shutdown timeout.
    private const int UnlockTimeoutSeconds = 5;

    private Task lastCheck = Task.CompletedTask;

    /// <summary>
    /// Runs the job while this instance is the leader. When the session with the lock is lost, the token of the job is
    /// cancelled, and only after the job has ended does the instance try to become the leader again. A failure to get the
    /// lock is retried too: the database may be away for a moment. Ends when the service stops or the job itself fails.
    /// </summary>
    internal static async Task RunAsLeaderAsync(
        NpgsqlDataSource dataSource, long lockKey, string jobName, ILogger logger,
        Func<CancellationToken, Task> job, CancellationToken stoppingToken, BackgroundWorkerMetrics? metrics = null)
    {
        while (true)
        {
            AdvisoryLeaderLock leader;
            try
            {
                leader = await AcquireAsync(dataSource, lockKey, jobName, logger, stoppingToken);
            }
            catch (Exception e) when (!stoppingToken.IsCancellationRequested)
            {
                AdvisoryLeaderLockLog.AcquireFailed(logger, e, jobName, RetryInterval);
                await Task.Delay(RetryInterval, stoppingToken);
                continue;
            }

            await using (leader)
            {
                using var leadership = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                var lost = leader.WaitUntilLostAsync(leadership.Token);
                metrics?.Acquired();
                Task work;
                try
                {
                    work = job(leadership.Token);
                    await Task.WhenAny(lost, work);
                }
                finally
                {
                    // Report loss before waiting for a potentially stuck job to drain.
                    metrics?.Released(lost.IsCompletedSuccessfully && !stoppingToken.IsCancellationRequested);
                }
                await leadership.CancelAsync();

                // Both end before the lock is let go: the watch uses its connection, and the next leader may be this very
                // instance.
                await Task.WhenAll(lost, work).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

                if (!lost.IsCompletedSuccessfully)
                {
                    await work;
                    return;
                }

                // Torn away from its work, the job may fail in any way, not only as cancelled.
                if (work.Exception is { } failure)
                    AdvisoryLeaderLockLog.JobFailedAfterLoss(logger, failure, jobName);
            }
        }
    }

    internal static async Task<AdvisoryLeaderLock> AcquireAsync(
        NpgsqlDataSource dataSource, long lockKey, string jobName, ILogger logger, CancellationToken cancellationToken)
    {
        var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        try
        {
            AdvisoryLeaderLockLog.Waiting(logger, jobName);

            var started = Stopwatch.GetTimestamp();

            while (!await TryBecomeLeaderAsync(lockKey, connection, cancellationToken))
                await Task.Delay(RetryInterval, cancellationToken);

            if (logger.IsEnabled(LogLevel.Information))
            {
                var waitTime = Stopwatch.GetElapsedTime(started);
                AdvisoryLeaderLockLog.Acquired(logger,
                    jobName, Environment.MachineName, Environment.ProcessId, waitTime);
            }

            return new AdvisoryLeaderLock(dataSource, connection, jobName, logger);
        }
        catch
        {
            // The lock may be ours already: the server had granted it when the wait was cancelled.
            await ReleaseAsync(dataSource, connection, jobName, logger);
            throw;
        }
    }

    private static async Task<bool> TryBecomeLeaderAsync(long leaderLockKey, NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT pg_try_advisory_lock($1)", connection);
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = leaderLockKey });
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    // Returns when the session with the lock is gone or no longer answers; throws only when cancelled.
    private async Task WaitUntilLostAsync(CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                // Nothing is ever sent to this session, so the wait ends with the interval or with the connection.
                await connection.WaitAsync(CheckInterval, cancellationToken);

                // Not left to the timeout of the command alone: with a silent network Npgsql first tries to cancel the
                // query over a new connection, which takes longer.
                var check = CheckAsync(cancellationToken);
                lastCheck = check;
                await check.WaitAsync(CheckTimeout, cancellationToken);
            }
        }
        catch (Exception e) when (!cancellationToken.IsCancellationRequested)
        {
            AdvisoryLeaderLockLog.Lost(logger, e, jobName);
        }
    }

    private async Task CheckAsync(CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT 1", connection) { CommandTimeout = (int)CheckTimeout.TotalSeconds };
        await command.ExecuteScalarAsync(cancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        // A check given up on may still be using the connection.
        await lastCheck.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        await ReleaseAsync(dataSource, connection, jobName, logger);
    }

    /// <summary>Frees the lock and gives the connection back to the pool. It does not throw: the caller is stopping anyway.</summary>
    private static async ValueTask ReleaseAsync(
        NpgsqlDataSource dataSource, NpgsqlConnection connection, string jobName, ILogger logger)
    {
        try
        {
            // A broken connection is not given back to the pool, and the server drops its locks with the session.
            if (connection.State == System.Data.ConnectionState.Open)
            {
                // All the locks of the session, and it has no others: unlike pg_advisory_unlock, no warning in the log
                // of the server when the lock was never granted.
                await using var command = new NpgsqlCommand("SELECT pg_advisory_unlock_all()", connection) { CommandTimeout = UnlockTimeoutSeconds };
                await command.ExecuteNonQueryAsync(CancellationToken.None);
            }
        }
        catch (Exception e) when (e is NpgsqlException or InvalidOperationException)
        {
            // The session may still hold the lock, so it must not live on in the pool: Clear closes this connection
            // too, once it is returned; the pool opens others when it needs them. Not NpgsqlConnection.ClearPool: it
            // does nothing to the pool of an NpgsqlDataSource.
            AdvisoryLeaderLockLog.UnlockFailed(logger, e, jobName);
            dataSource.Clear();
        }
        finally
        {
            await connection.DisposeAsync();
        }
    }
}

internal static partial class AdvisoryLeaderLockLog
{
    [LoggerMessage(EventId = 1026, Level = LogLevel.Information, Message = "{JobName} is waiting for leadership")]
    internal static partial void Waiting(ILogger logger, string jobName);

    [LoggerMessage(EventId = 1027, Level = LogLevel.Information, Message = "{JobName} is the leader on {MachineName}, process {ProcessId}. Became the leader after {WaitTime}")]
    internal static partial void Acquired(ILogger logger, string jobName, string machineName, int processId, TimeSpan waitTime);

    [LoggerMessage(EventId = 1060, Level = LogLevel.Warning, Message = "{JobName} could not release its leader lock: closing the connections of the pool")]
    internal static partial void UnlockFailed(ILogger logger, Exception exception, string jobName);

    [LoggerMessage(EventId = 1070, Level = LogLevel.Warning, Message = "{JobName} lost its leadership: the session with the lock is gone")]
    internal static partial void Lost(ILogger logger, Exception exception, string jobName);

    [LoggerMessage(EventId = 1071, Level = LogLevel.Warning, Message = "{JobName} could not ask for leadership, retrying in {RetryInterval}")]
    internal static partial void AcquireFailed(ILogger logger, Exception exception, string jobName, TimeSpan retryInterval);

    [LoggerMessage(EventId = 1072, Level = LogLevel.Warning, Message = "{JobName} failed while it stopped after losing its leadership")]
    internal static partial void JobFailedAfterLoss(ILogger logger, Exception exception, string jobName);
}
