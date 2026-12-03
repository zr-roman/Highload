using Npgsql;
using System.Diagnostics;

namespace Payments.Api.Database;

/// <summary>
/// Сессионная блокировка на отдельном соединении;
/// процесс умер — соединение закрылось — лидером стал другой экземпляр;
/// соединение простаивает, но не в состоянии «idle in transaction».
/// Пока объект жив, сервис — лидер, а DisposeAsync отпускает блокировку.
/// </summary>
internal sealed class AdvisoryLeaderLock : IAsyncDisposable
{
    private readonly NpgsqlConnection connection;
    private AdvisoryLeaderLock(NpgsqlConnection connection) => this.connection = connection;
    private static readonly TimeSpan RetryInterval = TimeSpan.FromSeconds(5);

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

            return new AdvisoryLeaderLock(connection);
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    private static async Task<bool> TryBecomeLeaderAsync(long leaderLockKey, NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT pg_try_advisory_lock($1)", connection);
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = leaderLockKey });
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    public ValueTask DisposeAsync() => connection.DisposeAsync();
}

internal static partial class AdvisoryLeaderLockLog
{
    [LoggerMessage(EventId = 1026, Level = LogLevel.Information, Message = "{JobName} is waiting for leadership")]
    internal static partial void Waiting(ILogger logger, string jobName);

    [LoggerMessage(EventId = 1027, Level = LogLevel.Information, Message = "{JobName} is the leader on {MachineName}, process {ProcessId}. Became the leader after {WaitTime}")]
    internal static partial void Acquired(ILogger logger, string jobName, string machineName, int processId, TimeSpan waitTime);
}
