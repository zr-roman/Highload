using System.Globalization;

namespace Matrix;

/// <summary>
/// Why a repeat is invalid: it stays in the report, with the reason, and out of the medians and of the prices by
/// outcome. Log is for the console, Report for table.md. Dropped iterations are not a flaw: k6 drops them when the stand
/// answers slowly, and without its slow repeats a run would look faster than it is (RunResult.LoadDelivered).
/// </summary>
public sealed record RepeatFlaw(string Log, string Report)
{
    /// <summary>
    /// The least share of a pure run (--outcomes) that must end the way it is named for. The other payments have a price
    /// of their own: 1 % of them at twice the price moves the result by 1 %, below the spread of the repeats.
    /// </summary>
    public const int PurePercent = 99;

    /// <summary>
    /// The most that processes outside the stand may use, in logical processors, unless --max-foreign-cores says
    /// otherwise. It is of one laptop, with 8 of them, and another one needs a value of its own. In the 27 quiet repeats of 23.12 they
    /// used 0.2 to 0.6; in those with a browser and chats open 0.7 to 3.1, and p99 at 500/s went from 114 ms to 2 s.
    /// </summary>
    public const double DefaultMaxForeignCores = 0.7;

    private static readonly NumberFormatInfo Numbers = new() { NumberDecimalSeparator = ",", NumberGroupSeparator = " " };

    /// <summary>
    /// The flaw of a repeat whose books are not known to be right: the numbers of a stand that loses money are not a result.
    /// Null if /invariants says ok. <paramref name="ledger"/> is null if it did not answer.
    /// </summary>
    public static RepeatFlaw? OfLedger(LedgerCheck? ledger) => ledger switch
    {
        { Ok: true } => null,
        null => new RepeatFlaw("/invariants did not answer, the ledger is not checked", "`/invariants` не ответил, журнал не проверен"),
        _ => new RepeatFlaw("the invariants of the ledger are broken", "инварианты журнала нарушены"),
    };

    /// <summary>
    /// The flaws of a repeat whose payments did not all reach the ledger; /invariants is ok with that, it is about what is
    /// booked. If recovery was still at work, a payment without postings may only be late: the repeat is invalid for its
    /// queue already, and nothing is said of a loss.
    /// </summary>
    public static IReadOnlyList<RepeatFlaw> OfLosses(LedgerLosses losses, PaymentOutcomes outcomes, QueueWait queue)
    {
        var flaws = new List<RepeatFlaw>();

        if (losses.Missing > 0 && queue.EmptyAt is not null)
            flaws.Add(new RepeatFlaw(
                $"{losses.Missing} of {outcomes.Captured} captured payments have no postings in the ledger",
                string.Create(Numbers, $"проведённых платежей без проводок в журнале: {losses.Missing:#,0} из {outcomes.Captured:#,0}")));

        if (losses.RejectedEvents > 0)
            flaws.Add(new RepeatFlaw(
                $"the ledger rejected {losses.RejectedEvents} events during the repeat, see rejected_events",
                string.Create(Numbers, $"Ledger отклонил событий за повтор: {losses.RejectedEvents:#,0} (таблица `rejected_events`)")));

        return flaws;
    }

    /// <summary>What makes the measurement itself unreliable; none: it can be trusted.</summary>
    public static IReadOnlyList<RepeatFlaw> Of(RunOutcome wanted, PaymentOutcomes outcomes, QueueWait queue, PaymentCost cost, double maxForeignCores)
    {
        var flaws = new List<RepeatFlaw>();

        if (queue.EmptyAt is null)
        {
            var minutes = RecoveryWait.AfterLoadTimeout.TotalMinutes;
            flaws.Add(new RepeatFlaw(
                $"the queue of recovery did not empty within {minutes:0} min after the load: {queue.Left}",
                string.Create(Numbers, $"очередь восстановления не опустела за {minutes:0} мин после нагрузки: в `pending_payments` осталось {queue.Left.Payments:#,0}, из них на ручном разборе — {queue.Left.ManualReview:#,0}")));
        }

        if (cost.ForeignCores is { } foreign && foreign > maxForeignCores)
        {
            var top = cost.TopForeign(3);
            flaws.Add(new RepeatFlaw(
                string.Create(CultureInfo.InvariantCulture, $"processes outside the stand used {foreign:0.00} logical processors, more than {maxForeignCores}: {string.Join(", ", top.Select(process => string.Create(CultureInfo.InvariantCulture, $"{process.Name} {process.Cores:0.00}")))}"),
                string.Create(Numbers, $"посторонние процессы заняли {foreign:0.00} логического процессора, больше {maxForeignCores}: {string.Join(", ", top.Select(process => string.Create(Numbers, $"`{process.Name}` {process.Cores:0.00}")))}")));
        }

        if (outcomes.Made == 0)
            flaws.Add(new RepeatFlaw("no payment was made", "не создано ни одного платежа"));

        // With the queue not empty they are what is left in it, and that flaw is there already. With an empty one recovery
        // does not know of them and never finishes them.
        if (outcomes.InProgress > 0 && queue.EmptyAt is not null)
            flaws.Add(new RepeatFlaw(
                $"{outcomes.InProgress} payments are still in progress though the queue of recovery is empty",
                string.Create(Numbers, $"без итогового статуса осталось платежей: {outcomes.InProgress:#,0}, хотя очередь восстановления пуста")));

        if (wanted == RunOutcome.Mix || outcomes.Made == 0)
            return flaws;

        // Of all the payments made, not of the final ones: those in progress are not of the wanted outcome either.
        var reached = wanted switch
        {
            RunOutcome.Captured => outcomes.Captured,
            RunOutcome.Declined => outcomes.Declined,
            _ => outcomes.Voided,
        };
        var name = wanted.ToString().ToLowerInvariant();

        if (reached * 100 < outcomes.Made * PurePercent)
            flaws.Add(new RepeatFlaw(
                $"{reached} of {outcomes.Made} payments are {name}, a pure run needs {PurePercent}%",
                string.Create(Numbers, $"`{name}` — {reached:#,0} из {outcomes.Made:#,0} созданных платежей, нужно не меньше {PurePercent} %")));

        return flaws;
    }
}
