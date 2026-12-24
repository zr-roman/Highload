using System.Globalization;

namespace Matrix;

/// <summary>
/// Why a repeat is invalid: it stays in the report, with the reason, and out of the medians and of the prices by
/// outcome. Log is for the console, Report for table.md.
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

    /// <summary>All the flaws of a repeat; none: it is valid.</summary>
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

        if (wanted == RunOutcome.Mix)
            return flaws;

        // Of all the payments made, not of the final ones: those in progress are not of the wanted outcome either.
        var reached = wanted switch
        {
            RunOutcome.Captured => outcomes.Captured,
            RunOutcome.Declined => outcomes.Declined,
            _ => outcomes.Voided,
        };
        var name = wanted.ToString().ToLowerInvariant();

        if (outcomes.Made == 0)
            flaws.Add(new RepeatFlaw("no payment was made", "не создано ни одного платежа"));
        else if (reached * 100 < outcomes.Made * PurePercent)
            flaws.Add(new RepeatFlaw(
                $"{reached} of {outcomes.Made} payments are {name}, a pure run needs {PurePercent}%",
                string.Create(Numbers, $"`{name}` — {reached:#,0} из {outcomes.Made:#,0} созданных платежей, нужно не меньше {PurePercent} %")));

        if (outcomes.InProgress > 0)
            flaws.Add(new RepeatFlaw(
                $"{outcomes.InProgress} payments are still in progress, a pure run needs none",
                string.Create(Numbers, $"без итогового статуса осталось платежей: {outcomes.InProgress:#,0}, в чистом прогоне их быть не должно")));

        return flaws;
    }
}
