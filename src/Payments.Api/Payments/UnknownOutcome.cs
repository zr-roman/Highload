using Npgsql;

namespace Payments.Api.Payments;

/// <summary>
/// An insert whose answer is lost, the connection broken or silent, may have been committed. Sent again it does no harm:
/// ON CONFLICT DO NOTHING. But then it reports the payment as existing, and only its id tells whose row that is
/// (<see cref="PaymentIntake"/>).
/// </summary>
internal static class UnknownOutcome
{
    /// <summary>Once: a database that is away for longer is not waited for with requests in hand.</summary>
    /// <param name="retrying">Told of the first failure, before the insert is sent again.</param>
    public static async Task<T> RetryOnceAsync<T>(Func<Task<T>> insert, Action<Exception> retrying)
    {
        try
        {
            return await insert();
        }
        // Network and timeouts, and errors of the server that pass: a deadlock, a restart.
        catch (NpgsqlException e) when (e.IsTransient)
        {
            retrying(e);
            return await insert();
        }
    }
}
