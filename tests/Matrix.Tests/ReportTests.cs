namespace Matrix.Tests;

/// <summary>table.md as it is written: which repeats its medians are of, and what it says of the others.</summary>
public sealed class ReportTests : IDisposable
{
    private const string Prices = "## Цена платежа";
    private const string PriceCheck = "Проверка цены исходов";
    private const string Medians = "## Медиана повторов";
    private const string Postgres = "PostgreSQL, мс на платёж";

    private static readonly MatrixRun Mix = MatrixRun.Step(1000);
    private static readonly MatrixRun Captured = Mix with { Outcome = RunOutcome.Captured };
    private static readonly MatrixRun Declined = Mix with { Outcome = RunOutcome.Declined };
    private static readonly QueueWait NotEmpty = new(null, new QueueState(1200, 0));

    private readonly string path = Path.GetTempFileName();

    [Fact]
    public void Median_Is_Of_The_Valid_Repeats_Alone()
    {
        var report = Write(MixRepeat(0, postgres: 40), MixRepeat(1, postgres: 60), MixRepeat(2, postgres: 900, NotEmpty));

        var median = Row(report, Prices, "1000 (повторов 2 из 3)");
        Assert.Equal("5,00", median[Postgres]);
        Assert.NotNull(Row(report, Medians, "1000 (повторов 2 из 3)"));
    }

    [Fact]
    public void Invalid_Repeat_Stays_In_The_Report_With_Its_Reason_And_Its_Numbers()
    {
        var report = Write(MixRepeat(0, postgres: 40), MixRepeat(1, postgres: 900, NotEmpty));

        Assert.Contains("очередь восстановления не опустела за 5 мин", Row(report, "## Недействительные повторы", "1000b")["Почему"], StringComparison.Ordinal);
        Assert.Equal("90,00", Row(report, "Те же цифры по повторам", "1000b (недействителен)")[Postgres]);
    }

    [Fact]
    public void Run_Without_A_Valid_Repeat_Has_No_Median()
    {
        var report = Write(MixRepeat(0, postgres: 40, NotEmpty));

        Assert.Equal("—", Row(report, Prices, "1000 (повторов 0 из 1)")[Postgres]);
        Assert.Equal("—", Row(report, Medians, "1000 (повторов 0 из 1)")["Пороги"]);
    }

    [Fact]
    public void Series_Says_Whether_The_Connections_Are_Reset()
    {
        var repeat = MixRepeat(0, postgres: 40);

        Assert.Contains("соединения сбрасываются (`DISCARD ALL`); ", Write(repeat), StringComparison.Ordinal);
        Assert.Contains("без сброса соединений (`No Reset On Close=true`) — задано параметром", WriteWith(["--rates", "1000", "--reset-on-close", "off"], repeat), StringComparison.Ordinal);
    }

    [Fact]
    public void Series_Says_Whether_The_Payments_Are_Inserted_In_Groups()
    {
        var repeat = MixRepeat(0, postgres: 40);

        Assert.Contains("каждый платёж вставляется своим `INSERT`; ", Write(repeat), StringComparison.Ordinal);
        Assert.Contains("один `INSERT` на пачку — задано параметром `--insert-batching`", WriteWith(["--rates", "1000", "--insert-batching", "on"], repeat), StringComparison.Ordinal);
    }

    [Fact]
    public void Series_Says_Whether_The_Transitions_Are_Written_In_Groups()
    {
        var repeat = MixRepeat(0, postgres: 40);

        Assert.Contains("каждый переход статуса пишется своей командой; ", Write(repeat), StringComparison.Ordinal);
        Assert.Contains("одна команда на пачку — задано параметром `--transition-batching`", WriteWith(["--rates", "1000", "--transition-batching", "on"], repeat), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("off", "off", "это три команды")]
    [InlineData("on", "off", "это две своих команды, `authorized` и итог, и доля в `INSERT`")]
    [InlineData("off", "on", "это свой `INSERT` и доли в командах двух пачек")]
    [InlineData("on", "on", "это доли в командах трёх пачек")]
    public void Commits_Are_Explained_By_What_The_Series_Writes_In_Groups(string inserts, string transitions, string explanation) =>
        Assert.Contains(explanation,
            WriteWith(["--rates", "1000", "--insert-batching", inserts, "--transition-batching", transitions], MixRepeat(0, postgres: 40)), StringComparison.Ordinal);

    [Fact]
    public void Series_Says_Whether_Authorized_Waits_For_The_Disk()
    {
        var repeat = MixRepeat(0, postgres: 40);

        Assert.Contains("все команды ждут записи на диск; ", Write(repeat), StringComparison.Ordinal);
        Assert.Contains("переход в `authorized` не ждёт записи на диск (`synchronous_commit = off` на одну команду) — задано параметром `--async-authorized`",
            WriteWith(["--rates", "1000", "--async-authorized", "on"], repeat), StringComparison.Ordinal);
    }

    [Fact]
    public void Series_Says_How_Long_The_Relay_Waits_After_A_Batch()
    {
        var repeat = MixRepeat(0, postgres: 40);

        Assert.Contains("relay отправляет пачки без пауз; ", Write(repeat), StringComparison.Ordinal);
        Assert.Contains("relay отправляет пачки без пауз — задано параметром `--relay-pause`; ", WriteWith(["--rates", "1000", "--relay-pause", "0"], repeat), StringComparison.Ordinal);
        Assert.Contains("relay ждёт 20 мс после каждой отправленной пачки (`Outbox:BusyDelayMs`) — задано параметром `--relay-pause`; ",
            WriteWith(["--rates", "1000", "--relay-pause", "20"], repeat), StringComparison.Ordinal);
    }

    [Fact]
    public void Series_Says_Whether_Traces_Go_Through_Kafka()
    {
        var repeat = MixRepeat(0, postgres: 40);

        Assert.Contains("трейс платежа заканчивается на строке outbox. ", Write(repeat), StringComparison.Ordinal);
        Assert.Contains("трейс платежа идёт через Kafka до журнала — задано параметром `--kafka-trace`. ",
            WriteWith(["--rates", "1000", "--kafka-trace", "on"], repeat), StringComparison.Ordinal);
    }

    [Fact]
    public void Price_Has_Docker_And_The_Whole_Stand()
    {
        var cost = new PaymentCost(
            Samples.Window(100, commits: 0),
            Samples.Window(100, commits: 0, (PaymentCost.Postgres, 20), ("vmmemWSL", 18), ("chrome.exe", 50)),
            BusyShare: null,
            FinalPayments: 10_000);

        var row = Row(Write(Samples.Repeat(Mix, 0, Samples.Outcomes(captured: 10_000), cost)), Prices, "1000");

        Assert.Equal(("1,80", "3,80"), (row["Docker, мс на платёж"], row["Весь стенд, мс на платёж"]));
    }

    [Fact]
    public void Delay_Of_The_Ledger_Is_The_Median_Of_The_Repeats()
    {
        RunResult Repeat(int repeat, LedgerDelay? delay) =>
            Samples.Repeat(Mix, repeat, Samples.Outcomes(captured: 10_000), Samples.Cost(40, 10_000), delay: delay);

        var report = Write(Repeat(0, new LedgerDelay(P50: 40, P99: 90)), Repeat(1, new LedgerDelay(P50: 44, P99: 130)), Repeat(2, new LedgerDelay(P50: 43, P99: 100)));

        var row = Row(report, Medians, "1000");
        Assert.Equal(("43", "100"), (row["Задержка журнала p50, мс"], row["Задержка журнала p99, мс"]));
        Assert.Equal("—", Row(Write(Repeat(0, null)), Medians, "1000")["Задержка журнала p99, мс"]);
    }

    [Fact]
    public void Price_Has_How_Many_Payments_One_Insert_And_One_Capture_Wrote()
    {
        RunResult Repeat(int repeat, StatementSizes sizes) =>
            Samples.Repeat(Mix, repeat, Samples.Outcomes(captured: 10_000), Samples.Cost(40, 10_000), inserts: sizes,
                captures: sizes with { Statements = 2 * sizes.Statements });

        var report = Write(
            Repeat(0, new StatementSizes(Statements: 2500, Payments: 10_000, P95: 9)),
            Repeat(1, new StatementSizes(Statements: 1600, Payments: 10_000, P95: 12)),
            Repeat(2, new StatementSizes(Statements: 0, Payments: 0, P95: 0)));     // nothing was written: not a size of zero

        Assert.Equal(("5,1", "11", "2,6"), Sizes("1000"));                    // of the two that have it: 4 and 6.25, 9 and 12
        Assert.Equal(("4,0", "9", "2,0"), Sizes("1000a"));
        Assert.Equal(("—", "—", "—"), Sizes("1000c"));

        (string, string, string) Sizes(string name)
        {
            var row = Row(report, name == "1000" ? Prices : "Те же цифры по повторам", name);
            return (row["Платежей в одном INSERT"], row["Платежей в одном INSERT, p95"], row["Платежей в одной записи captured"]);
        }
    }

    [Fact]
    public void Series_Says_What_The_Foreign_Processes_May_Use()
    {
        var repeat = MixRepeat(0, postgres: 40);

        Assert.Contains("Порог посторонних процессов — 0,7 логического процессора", Write(repeat), StringComparison.Ordinal);
        Assert.Contains("Порог посторонних процессов — 1,5 логического процессора", WriteWith(["--rates", "1000", "--max-foreign-cores", "1.5"], repeat), StringComparison.Ordinal);
    }

    [Fact]
    public void Broken_Ledger_Of_An_Invalid_Repeat_Is_Not_Hidden_By_The_Median()
    {
        var broken = Samples.Repeat(Mix, 1, Samples.Outcomes(captured: 9800, declined: 200), Samples.Cost(40, 10_000), NotEmpty, invariants: false);

        Assert.Equal("нарушены в 1 из 2", Row(Write(MixRepeat(0, postgres: 40), broken), Medians, "1000 (повторов 1 из 2)")["`/invariants`"]);
    }

    [Fact]
    public void Repeat_With_A_Broken_Ledger_Is_Out_Of_The_Medians()
    {
        var broken = Samples.Repeat(Mix, 1, Samples.Outcomes(captured: 9800, declined: 200), Samples.Cost(900, 10_000), invariants: false);

        var report = Write(MixRepeat(0, postgres: 40), broken);

        Assert.Equal("4,00", Row(report, Prices, "1000 (повторов 1 из 2)")[Postgres]);
        Assert.Equal("инварианты журнала нарушены", Row(report, "## Недействительные повторы", "1000b")["Почему"]);
        Assert.Equal("нет", Row(report, Medians, "1000 (повторов 1 из 2)")["Засчитан"]);
    }

    [Fact]
    public void Overloaded_Repeats_Stay_In_The_Median_And_The_Run_Is_Marked()
    {
        // The step of 500/s of 23.12: without its two overloaded repeats the p99 would be 114 ms.
        var report = Write(Loaded(0, p99: 438, dropped: 2600), Loaded(1, p99: 114, dropped: 0), Loaded(2, p99: 2053, dropped: 10_800));

        var median = Row(report, Medians, "1000");
        Assert.Equal(("≥ 438", "в 1 из 3", "нет"), (median["p99 other, мс"], median["Нагрузка подана"], median["Засчитан"]));

        const string Repeats = "## Все повторы";
        Assert.Equal(("≥ 438", "нет", "нет"), Marks(Row(report, Repeats, "1000a")));
        Assert.Equal(("114", "да", "да"), Marks(Row(report, Repeats, "1000b")));
        Assert.DoesNotContain("## Недействительные повторы", report, StringComparison.Ordinal);

        static RunResult Loaded(int repeat, double p99, long dropped) =>
            Samples.Repeat(Mix, repeat, Samples.Outcomes(captured: 9800, declined: 200), Samples.Cost(40, 10_000), p99: p99, dropped: dropped);

        static (string, string, string) Marks(Dictionary<string, string> row) => (row["p99 other, мс"], row["Нагрузка подана"], row["Засчитан"]);
    }

    [Fact]
    public void Share_Of_429_Of_The_Others_Is_In_The_Tables()
    {
        // 10 000 payments made and 2500 refused: 2.5 % of the 100 000 planned.
        var limited = Samples.Repeat(Mix, 0, Samples.Outcomes(captured: 10_000), Samples.Cost(40, 10_000), otherRateLimited: 2500);

        var row = Row(Write(limited), Medians, "1000");

        Assert.Equal(("20 %", "в 0 из 1", "нет"), (row["429 у other"], row["Нагрузка подана"], row["Засчитан"]));
    }

    [Fact]
    public void Run_Passes_Only_If_Every_Repeat_Does()
    {
        Assert.Equal("да", Row(Write(MixRepeat(0, postgres: 40), MixRepeat(1, postgres: 40)), Medians, "1000")["Засчитан"]);
        Assert.Equal("нет", Row(Write(MixRepeat(0, postgres: 40), MixRepeat(1, postgres: 40, NotEmpty)), Medians, "1000 (повторов 1 из 2)")["Засчитан"]);
    }

    [Theory]
    [InlineData(true, "нет", "ни один её прогон не засчитан")]
    [InlineData(false, "да", "Это предупреждение")]
    public void Failed_Verification_Rejects_The_Series_Only_If_The_Data_Is_Its_Own(bool ownData, string passed, string explanation)
    {
        var report = Write(new SeriesVerification(VerificationStatus.Failed, ownData, ["mismatched: 1."]), MixRepeat(0, postgres: 40));

        Assert.Equal(passed, Row(report, Medians, "1000")["Засчитан"]);
        Assert.Equal(passed, Row(report, "## Все повторы", "1000a")["Засчитан"]);
        Assert.Contains(explanation, report, StringComparison.Ordinal);
        Assert.Contains("mismatched: 1.", report, StringComparison.Ordinal);
    }

    [Fact]
    public void Report_Says_Why_There_Is_No_Verification()
    {
        Assert.Contains("отметки «Засчитан» предварительные", Write(MixRepeat(0, postgres: 40)), StringComparison.Ordinal);

        var skipped = Write(SeriesVerification.Skipped, MixRepeat(0, postgres: 40));
        Assert.Contains("Пропущена: платежей `--prefill`", skipped, StringComparison.Ordinal);
        Assert.Equal("да", Row(skipped, Medians, "1000")["Засчитан"]);
    }

    [Fact]
    public void Series_Without_Invalid_Repeats_Does_Not_Mention_Them()
    {
        var report = Write(MixRepeat(0, postgres: 40));

        Assert.DoesNotContain("## Недействительные повторы", report, StringComparison.Ordinal);
        Assert.Equal("4,00", Row(report, Prices, "1000")[Postgres]);
    }

    [Fact]
    public void Price_Of_The_Mix_Is_Checked_Against_The_Pure_Runs_By_Its_Shares()
    {
        // 98 % at 4 ms and 2 % at 2 ms: 3.96 expected, 4 measured.
        var report = Write(
            MixRepeat(0, postgres: 40),
            Samples.Repeat(Captured, 0, Samples.Outcomes(captured: 10_000), Samples.Cost(40, 10_000)),
            Samples.Repeat(Declined, 0, Samples.Outcomes(declined: 10_000), Samples.Cost(20, 10_000)));

        Assert.Equal("3,96 / 4,00", Row(report, PriceCheck, "1000")["PostgreSQL, мс"]);
    }

    [Fact]
    public void Impure_Repeat_Does_Not_Enter_The_Price_Of_Its_Outcome()
    {
        var report = Write(
            MixRepeat(0, postgres: 40),
            Samples.Repeat(Captured, 0, Samples.Outcomes(captured: 10_000), Samples.Cost(40, 10_000)),
            Samples.Repeat(Declined, 0, Samples.Outcomes(declined: 10_000), Samples.Cost(20, 10_000)),
            Samples.Repeat(Declined, 1, Samples.Outcomes(declined: 5000, captured: 5000), Samples.Cost(900, 10_000)));

        Assert.Equal("2,00", Row(report, Prices, "1000-declined (повторов 1 из 2)")[Postgres]);
        Assert.Equal("3,96 / 4,00", Row(report, PriceCheck, "1000")["PostgreSQL, мс"]);
    }

    [Fact]
    public void Price_Of_The_Mix_Is_Not_Checked_When_An_Outcome_Has_No_Valid_Repeat()
    {
        var report = Write(
            MixRepeat(0, postgres: 40),
            Samples.Repeat(Captured, 0, Samples.Outcomes(captured: 10_000), Samples.Cost(40, 10_000)),
            Samples.Repeat(Declined, 0, Samples.Outcomes(declined: 5000, captured: 5000), Samples.Cost(900, 10_000)));

        Assert.DoesNotContain(PriceCheck + ":", report, StringComparison.Ordinal);
    }

    public void Dispose() => File.Delete(path);

    // 10 000 payments, 98 % captured: so many seconds of Postgres are a tenth as many milliseconds a payment.
    private static RunResult MixRepeat(int repeat, double postgres, QueueWait? queue = null) =>
        Samples.Repeat(Mix, repeat, Samples.Outcomes(captured: 9800, declined: 200), Samples.Cost(postgres, 10_000), queue);

    private string Write(params RunResult[] results) => WriteWith(["--rates", "1000"], results);

    private string Write(SeriesVerification verification, params RunResult[] results)
    {
        new Report(path, Samples.Stand, Samples.Settings, MatrixOptions.Parse(["--rates", "1000"])).Write(results, verification);
        return File.ReadAllText(path);
    }

    private string WriteWith(string[] options, params RunResult[] results)
    {
        new Report(path, Samples.Stand, Samples.Settings, MatrixOptions.Parse(options)).Write(results);
        return File.ReadAllText(path);
    }

    /// <summary>The line of the first table after <paramref name="heading"/> that begins with <paramref name="name"/>, by column.</summary>
    private static Dictionary<string, string> Row(string report, string heading, string name)
    {
        var from = report.IndexOf(heading, StringComparison.Ordinal);
        Assert.True(from >= 0, $"No {heading} in the report");

        var table = report[from..].Split('\n').SkipWhile(line => !line.StartsWith('|')).TakeWhile(line => line.StartsWith('|')).Select(Cells).ToList();
        var row = Assert.Single(table, cells => cells[0] == name);
        return table[0].Zip(row).ToDictionary(cell => cell.First, cell => cell.Second);
    }

    private static string[] Cells(string line) => [.. line.Trim('|').Split(" | ").Select(cell => cell.Trim())];
}
