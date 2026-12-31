namespace Payments.Api.Recovery;

public sealed class RecoveryOptions
{
    /// <summary>Target of the recovery drill. The application binds this only in the RecoveryDrill environment.</summary>
    public Guid? DrillPaymentId { get; set; }

    /// <summary>Disable injected failures outside the explicitly selected drill environment.</summary>
    public void RestrictDrill(string environmentName)
    {
        if (!string.Equals(environmentName, "RecoveryDrill", StringComparison.OrdinalIgnoreCase))
            DrillPaymentId = null;
    }

    /// <summary>The pause between passes when the batch was not full (no more stale payments), its payments all failed, or the
    /// bank or the antifraud was unavailable. After a full batch that made progress the next one is taken at once.</summary>
    public TimeSpan Interval { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>How long a payment must stay in the queue before recovery takes it. Must be longer than two of the
    /// longest sagas of a request (the authorization, the antifraud check and the void, each call up to the total timeout
    /// of its pipeline): otherwise recovery takes over a payment whose endpoint still waits for an answer or is sending
    /// the void.</summary>
    public TimeSpan StaleAfter { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>How many stale payments one query takes from the database. Each of the three queues (the decisions of
    /// the bank, the voids and the antifraud) has a query of its own.</summary>
    public int BatchSize { get; set; } = 100;

    /// <summary>How many payments of one queue are recovered at the same time; there are three queues, so three times as
    /// many in all. Small, because recovery shares the rate limiter and the circuit breaker with the payments.</summary>
    public int MaxParallelism { get; set; } = 8;
}
