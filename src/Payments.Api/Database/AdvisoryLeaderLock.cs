using Npgsql;
using System.Diagnostics;

namespace Payments.Api.Database;

/// <summary>
/// Сессионная блокировка на отдельном соединении;
/// процесс умер — соединение закрылось — лидером стал другой экземпляр;
/// соединение простаивает, но не в состоянии «idle in transaction».
/// Пока объект жив, сервис — лидер, а DisposeAsync отпускает блокировку явно: соединение возвращается в пул,
/// и сессия с блокировкой живёт дальше. DISCARD ALL снял бы её, только когда соединение снова возьмут из пула,
/// а с No Reset On Close=true его нет совсем.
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

    // The unlock runs while the service stops: a connection that no longer answers must not take up the shutdown timeout.
    private const int UnlockTimeoutSeconds = 5;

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

    public ValueTask DisposeAsync() => ReleaseAsync(dataSource, connection, jobName, logger);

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
}
