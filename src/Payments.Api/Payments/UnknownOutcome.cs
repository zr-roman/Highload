using Npgsql;

namespace Payments.Api.Payments;

/// <summary>
/// A statement whose answer is lost, the connection broken or silent, may have been committed. Sent again it does no harm:
/// an insert has ON CONFLICT DO NOTHING, a transition its source status. But then it reports what the first attempt wrote
/// as written by another, and it takes a look at the row to tell: at its id after an insert (<see cref="PaymentIntake"/>),
/// at its status after a transition (<see cref="PaymentTransitions"/>).
/// </summary>
internal static class UnknownOutcome
{
    /// <summary>Once: a database that is away for longer is not waited for with requests in hand.</summary>
    /// <param name="retrying">Told of the first failure, before the statement is sent again.</param>
    public static async Task<T> RetryOnceAsync<T>(Func<Task<T>> statement, Action<Exception> retrying)
    {
        try
        {
            return await statement();
        }
        // Network and timeouts, and errors of the server that pass: a deadlock, a restart.
        catch (NpgsqlException e) when (e.IsTransient)
        {
            retrying(e);
            return await statement();
        }
    }
}
