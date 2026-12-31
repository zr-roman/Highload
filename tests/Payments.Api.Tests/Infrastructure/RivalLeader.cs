using Npgsql;

namespace Payments.Api.Tests.Infrastructure;

/// <summary>
/// Takes the leader lock of a job away from the instance that holds it, as a failover of the database does: the session
/// of the leader ends while its process works on. The rival stands in the queue for the lock before that, so the server
/// gives it the lock at once, and no instance under test can be faster. They lead again after DisposeAsync.
/// </summary>
public sealed class RivalLeader : IAsyncDisposable
{
    // As pg_locks shows a key below 2^32: in objid, with 0 in classid.
    private const string LocksOfTheKey = "FROM pg_locks WHERE locktype = 'advisory' AND classid = 0 AND objid = $1::bigint::oid";

    private readonly NpgsqlConnection connection;

    private RivalLeader(NpgsqlConnection connection) => this.connection = connection;

    public static async Task<RivalLeader> OustAsync(PostgresFixture db, long lockKey, CancellationToken cancellationToken)
    {
        var connection = await db.DataSource.OpenConnectionAsync(cancellationToken);
        try
        {
            await using var take = Command(connection, "SELECT pg_advisory_lock($1)", lockKey);
            var taken = take.ExecuteNonQueryAsync(cancellationToken);
            await Eventually.WaitUntilAsync(async () =>
            {
                await using var queued = db.DataSource.CreateCommand($"SELECT count(*) {LocksOfTheKey} AND NOT granted");
                queued.Parameters.Add(new NpgsqlParameter<long> { TypedValue = lockKey });
                return await queued.ExecuteScalarAsync(cancellationToken) is 1L;
            });

            await using (var kill = db.DataSource.CreateCommand($"SELECT pg_terminate_backend(pid, 5000) {LocksOfTheKey} AND granted"))
            {
                kill.Parameters.Add(new NpgsqlParameter<long> { TypedValue = lockKey });
                Assert.Equal(true, await kill.ExecuteScalarAsync(cancellationToken));
            }

            await taken;
            return new RivalLeader(connection);
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    public async ValueTask DisposeAsync()
    {
        await using (var release = new NpgsqlCommand("SELECT pg_advisory_unlock_all()", connection))
            await release.ExecuteNonQueryAsync(CancellationToken.None);
        await connection.DisposeAsync();
    }

    private static NpgsqlCommand Command(NpgsqlConnection connection, string sql, long lockKey)
    {
        var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = lockKey });
        return command;
    }
}
