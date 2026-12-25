using Npgsql;

namespace Payments.Api.Tests.Infrastructure;

/// <summary>A Postgres of its own for the tests that crash it: the one of the "Postgres" collection serves all the others.</summary>
public sealed class CrashingPostgres : IAsyncLifetime
{
    public PostgresFixture Db { get; } = new();

    public async ValueTask InitializeAsync()
    {
        await Db.InitializeAsync();

        // Testcontainers starts Postgres with synchronous_commit off, to be fast: a crash would take any status then.
        await using var command = Db.DataSource.CreateCommand("ALTER ROLE ALL SET synchronous_commit = on");
        await command.ExecuteNonQueryAsync();
        Db.DataSource.Clear();
    }

    public ValueTask DisposeAsync() => Db.DisposeAsync();

    /// <summary>
    /// From now on the WAL gets to the disk only with a commit that waits for it. Otherwise the WAL writer takes it there a
    /// fraction of a second later, and what a crash loses would be a matter of luck.
    /// </summary>
    public async Task HoldWalWriterAsync(CancellationToken cancellationToken) =>
        await SignalAsync("STOP", await WalWriterAsync(cancellationToken), cancellationToken);

    /// <summary>
    /// Kills the WAL writer. To Postgres the death of any of its processes is a crash: it ends all of them, drops the shared
    /// memory with the WAL not written yet, and recovers from what is on the disk. Returns when it takes connections again.
    /// </summary>
    public async Task CrashAsync(CancellationToken cancellationToken)
    {
        var killed = await WalWriterAsync(cancellationToken);
        try
        {
            await SignalAsync("KILL", killed, cancellationToken);
        }
        catch (NpgsqlException)
        {
            // This connection has gone with all the others.
        }

        await Eventually.WaitUntilAsync(async () =>
        {
            try
            {
                Db.DataSource.Clear();
                return await WalWriterAsync(cancellationToken) is var another && another != 0 && another != killed;
            }
            catch (NpgsqlException)
            {
                return false;       // it recovers
            }
        }, timeout: TimeSpan.FromSeconds(30));
    }

    private async Task<int> WalWriterAsync(CancellationToken cancellationToken)
    {
        await using var command = Db.DataSource.CreateCommand("SELECT coalesce(min(pid), 0) FROM pg_stat_activity WHERE backend_type = 'walwriter'");
        return (int)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    // From the inside: a superuser may start a program on the server, and it runs as the user Postgres itself runs as.
    private async Task SignalAsync(string signal, int process, CancellationToken cancellationToken)
    {
        await using var command = Db.DataSource.CreateCommand($"COPY (SELECT 1) TO PROGRAM 'kill -{signal} {process}'");
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
