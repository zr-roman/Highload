using System.Diagnostics;
using Confluent.Kafka;
using Npgsql;

namespace Matrix;

/// <summary>The matrix from start to end: checks, the build, the stand, then the repeats one by one, with the table after each.</summary>
public static class MatrixRunner
{
    public static async Task RunAsync(MatrixOptions options, CancellationToken ct)
    {
        var repository = FindRepository();
        var settings = StandSettings.Read(repository);
        if (options.HotQuota > 0)
            settings = settings with { HotTokensPerSecond = options.HotQuota, HotBurst = options.HotBurst };
        var reports = Path.Combine(repository, "load", "reports", $"matrix-{DateTime.Now:yyyyMMdd-HHmmss}");
        Directory.CreateDirectory(reports);

        // The runs with the limiter first, then Payments.Api restarts without it; the same for each outcome of --outcomes.
        // In each group the repeats go round the runs (1a 2a ... 1b 2b ...): a slow minute of the laptop then spreads
        // over the runs instead of hitting one.
        var groups = options.SelectedRuns
            .GroupBy(run => (run.Limiter, run.Outcome))
            .OrderByDescending(group => group.Key.Limiter)
            .ThenBy(group => group.Key.Outcome)
            .ToList();

        var repeats = groups.Sum(group => group.Count()) * options.Repeats;

        // A repeat takes its background, its load, three waits for the counters of the commits and about 40 s more: k6 starting
        // and stopping, the catch-up and /invariants, which reads the whole ledger: 20-60 s with millions of payments in it.
        var minutes = (repeats * (options.BackgroundSeconds + options.DurationSeconds + 3 * CostMeter.SettleTime.TotalSeconds + 40) + groups.Count * (options.WarmupSeconds + 30)) / 60.0;
        Console.WriteLine($"{repeats} repeat{(repeats == 1 ? "" : "s")} of {options.DurationSeconds} s, about {Math.Ceiling(minutes)} min. Report: {reports}");

        var ignored = Environment.GetEnvironmentVariables().Keys.Cast<string>().Where(Processes.IsStandSetting).Order().ToList();
        if (ignored.Count > 0)
            Console.WriteLine($"Not passed on to the stand from this shell: {string.Join(", ", ignored)}");

        // With the reset, whatever Payments.Api does: PaymentsTable lifts statement_timeout with a SET of the session, and
        // the next user of the connection must not get it.
        await using var payments = NpgsqlDataSource.Create(settings.PaymentsDatabaseWith(resetOnClose: true));
        await using var ledgerDatabase = NpgsqlDataSource.Create(settings.LedgerDatabase);

        // A container of the antifraud left by a matrix that was killed would hold its port for the checks.
        if (options.Antifraud)
            await AntifraudContainer.RemoveAsync();

        Console.WriteLine("Checking the stand");
        StandInfo info;
        using (var checks = KafkaClient(settings))
        {
            info = await Preflight.CheckAsync(
                repository, settings, payments, checks, Stand.PaymentsApiUrlsOf(options.Instances), Stand.LedgerUrlsOf(options.Ledgers),
                options.Antifraud, ct);

            // After the checks: the services are not running, so nothing holds the tables, the topic or the group.
            if (options.Fresh)
            {
                Console.WriteLine("Emptying the stand (--fresh)");
                await FreshStart.EmptyAsync(settings, checks, ct);
            }
        }

        // A client of its own for the samples: the one that saw the topic deleted keeps that in its metadata,
        // and for the topic the services create anew it found "No leaders" sample after sample.
        using var kafka = KafkaClient(settings);

        using var stand = new Stand(repository, reports, settings, options);
        if (options.RedisPauseSeconds > 0)
            await stand.EnsureRedisCanPauseAsync(ct);

        Console.WriteLine(options.Antifraud ? "Building the services in Release and the image of the antifraud" : "Building the services in Release");
        await stand.BuildAsync(ct);

        var backlog = new Backlog(payments, kafka, settings.LedgerGroup, stand.EnsureRunning);
        var table = new PaymentsTable(payments);
        // A process of the stand that has died ends the wait at once: without Payments.Api nobody empties the queue.
        var queue = new RecoveryWait(
            token =>
            {
                stand.EnsureRunning();
                return table.ReadQueueAsync(token);
            },
            TimeProvider.System);
        var k6 = new K6(Path.Combine(repository, "load", "payments.js"), reports, stand.PaymentsApiUrls);
        // /invariants reads every posting of the ledger, which takes a while on a big one.
        using var ledger = new HttpClient { BaseAddress = new Uri(Stand.LedgerUrl), Timeout = TimeSpan.FromMinutes(3) };
        var report = new Report(Path.Combine(reports, "table.md"), info, settings, options);
        var results = new List<RunResult>();

        foreach (var group in groups)
        {
            // The emulator of the bank restarted for another outcome has forgotten its decisions: recovery would finish
            // the payments of the last group by the rules of this one.
            if (group != groups[0])
                await queue.EnsureEmptyAsync($"the restart for run {group.First().Name}", ct);

            Console.WriteLine($"{(group == groups[0] ? "Starting the stand" : "Restarting Payments.Api")}, limiter {(group.Key.Limiter ? "on" : "off")}" +
                (group.Key.Outcome == RunOutcome.Mix ? "" : $", every payment {group.Key.Outcome.ToString().ToLowerInvariant()}") +
                (options.Instances > 1 ? $", {options.Instances} instances of Payments.Api" : "") +
                (options.Ledgers > 1 ? $", {options.Ledgers} instances of Ledger" : "") +
                (options.ResetOnClose is { } reset ? $", No Reset On Close={(reset ? "false" : "true")}" : "") +
                (options.InsertBatching is { } batches ? $", the group insert {(batches ? "on" : "off")}" : "") +
                (options.TransitionBatching is { } transitions ? $", the group write of transitions {(transitions ? "on" : "off")}" : "") +
                (options.AsyncAuthorized is { } async ? $", authorized {(async ? "does not wait" : "waits")} for the disk" : "") +
                (options.RelayPauseMs is { } relayPause ? $", a pause of the relay of {relayPause} ms" : "") +
                (options.KafkaTrace is { } kafkaTrace ? $", the trace through Kafka {(kafkaTrace ? "on" : "off")}" : "") +
                (options.Antifraud ? $", the antifraud in a container with {options.Workers} processes" : ""));
            await stand.StartAsync(group.First(), ct);
            await backlog.WaitLedgerAssignedAsync(options.Ledgers, ct);

            // After the start: Payments.Api has applied schema.sql, so the table is there.
            if (group == groups[0] && (options.PrefillRows > 0 || options.StaleIndex is not null))
            {
                Console.WriteLine("Preparing the table payments");
                if (options.PrefillRows > 0)
                    await table.PrefillAsync(options.PrefillRows, ct);
                if (options.StaleIndex is { } staleIndex)
                    await table.SetStaleIndexAsync(staleIndex, ct);
            }

            if (options.WarmupSeconds > 0)
            {
                Console.WriteLine($"Warm-up, {options.WarmupSeconds} s");
                await k6.WarmUpAsync(group.First(), options.WarmupSeconds, ct);
            }

            for (var repeat = 0; repeat < options.Repeats; repeat++)
                foreach (var run in group)
                {
                    var result = await MeasureAsync(run, run.Label(repeat));
                    results.Add(result);
                    report.Write(results);

                    // The check reads the whole ledger: once broken, it fails in every repeat after this one as well.
                    if (result.Ledger is { Ok: false })
                        throw new MatrixException(
                            $"The invariants of the ledger are broken after run {result.Label}, the series is stopped. " +
                            $"See run-{result.Label}-invariants.json next to {report.Path}; --fresh would delete the evidence.");
                }
        }

        SeriesVerification verification;
        if (options.PrefillRows > 0)
        {
            verification = SeriesVerification.Skipped;
            Console.WriteLine("The ledger is not verified against Payments.Api: the payments of --prefill are not in it on purpose");
        }
        else
        {
            Console.WriteLine("Verifying the ledger against Payments.Api");
            verification = await stand.VerifyLedgerAsync(ownData: options.Fresh, ct);
            foreach (var finding in verification.Findings)
                Console.WriteLine($"  {finding}");
        }
        report.Write(results, verification);

        var invalid = results.Count(result => !result.Valid);
        Console.WriteLine($"Done{(invalid > 0 ? $", {invalid} of {results.Count} repeats INVALID and out of the medians" : "")}: {report.Path}");

        if (verification.RejectsSeries)
            throw new MatrixException(
                $"The ledger {(verification.Status == VerificationStatus.Failed ? "does not match Payments.Api" : "could not be verified against Payments.Api")}, " +
                $"no run of the series passes. See ledger-verify.log next to {report.Path}; --fresh would delete the evidence.");
        if (verification.Status is VerificationStatus.Failed or VerificationStatus.NotCompleted)
            Console.WriteLine("  WARNING: the verification of the ledger did not pass. Without --fresh the cause may be the data of an earlier series.");

        async Task<RunResult> MeasureAsync(MatrixRun run, string label)
        {
            // Every run starts from a stand that has caught up with the load before it: the warm-up or the run before.
            // The queue first: a payment that recovery finishes goes through the outbox and the ledger after that.
            Console.WriteLine($"Waiting for the stand to catch up before run {label}");
            await queue.EnsureEmptyAsync($"run {label}", ct);
            await backlog.WaitCaughtUpAsync(ct);
            var ledgerMembers = await backlog.ReadLedgerAssignmentAsync(ct);
            var updatesBefore = await table.ReadUpdatesAsync(ct);

            // The idle stand, sampled as under load: what it costs is taken off the price of the payments. After the wait
            // neither the commits of the load before nor the JIT that finishes behind a warm-up are in it.
            await Task.Delay(CostMeter.SettleTime, ct);
            Console.WriteLine($"Background before run {label}, {options.BackgroundSeconds} s");
            CostWindow background;
            using (var idle = await CostMeter.StartAsync(payments, settings, ct))
            {
                await backlog.RecordAsync(Task.Delay(TimeSpan.FromSeconds(options.BackgroundSeconds), ct), csvPath: null, start: null, ct);
                background = await idle.StopAsync(ct);
            }

            // A sample of its own, not the last of the background: that one is older by the wait of StopAsync, and the
            // record of every repeat would begin with a gap of 12 s, hiding the real ones.
            var start = await backlog.WaitCaughtUpAsync(ct);
            var rejectedBefore = await LedgerLosses.CountRejectedAsync(ledgerDatabase, ct);

            if (stand.Antifraud is { } antifraud)
            {
                await AntifraudContainer.FlushAsync();
                antifraud.StartSampling(label);
            }

            Console.WriteLine($"Run {label}: {run.Rate}/s, hot share {run.HotShare}, limiter {(run.Limiter ? "on" : "off")}, {options.DurationSeconds} s");

            using var cost = await CostMeter.StartAsync(payments, settings, ct);
            using var stopLoad = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var load = k6.RunAsync(run, label, options.DurationSeconds, stopLoad.Token);
            var busy = cost.BusyUntilAsync(load);

            // --redis-pause: in the middle of the load, so that there is load before the outage and after it.
            var pause = options.RedisPauseSeconds > 0
                ? stand.PauseRedisAsync(
                    after: TimeSpan.FromSeconds((options.DurationSeconds - options.RedisPauseSeconds) / 2.0),
                    duration: TimeSpan.FromSeconds(options.RedisPauseSeconds),
                    stopLoad.Token)
                : Task.CompletedTask;

            IReadOnlyList<BacklogSample> samples;
            double? antifraudCores;
            try
            {
                samples = await backlog.RecordAsync(load, Path.Combine(reports, $"run-{label}-backlog.csv"), start, ct);
            }
            catch
            {
                stand.Antifraud?.StopSampling(DateTimeOffset.Now);
                // A process of the stand died, or the stand never caught up: k6 is killed, and waited for, so that it
                // does not go on loading a broken stand after the matrix has exited.
                stopLoad.Cancel();
                try
                {
                    await Task.WhenAll(load, pause);
                }
                catch
                {
                    // How k6 ended is not news: the error that stopped the run is.
                }
                throw;
            }
            var k6Result = await load;
            await pause;
            antifraudCores = stand.Antifraud?.StopSampling(until: k6Result.Finished);
            if (stand.Antifraud is not null)
                await stand.Antifraud.EnsureRunningAsync();

            // The payments the repeat left in progress get their final status before the outcomes are read and the next
            // repeat starts. Those recovery finishes write the outbox once more: the stand catches up with them too.
            // A queue that is not empty in time makes the repeat invalid (RepeatFlaw); the next one waits for it further.
            var queueWait = await queue.WaitAfterLoadAsync(ct);
            await backlog.WaitCaughtUpAsync(ct);
            // Before the outcomes: they are a scan of payments, and the scan is not a price of the payments.
            var loadCost = await cost.StopAsync(ct);
            var outcomes = await table.ReadOutcomesAsync(k6Result.Started, k6Result.Finished, settings.StaleAfter, K6.HotMerchant, ct);
            var inserts = await table.ReadInsertSizesAsync(k6Result.Started, k6Result.Finished, ct);
            var captures = await table.ReadCaptureSizesAsync(k6Result.Started, k6Result.Finished, ct);
            var arrival = await LedgerDelay.ReadAsync(payments, ledgerDatabase, k6Result.Started, k6Result.Finished, ct);
            var losses = new LedgerLosses(arrival.Missing.Count, await LedgerLosses.CountRejectedAsync(ledgerDatabase, ct) - rejectedBefore);
            if (losses.Missing > 0 && queueWait.EmptyAt is not null)
                await File.WriteAllLinesAsync(Path.Combine(reports, $"run-{label}-missing.txt"),
                    arrival.Missing.Take(LedgerLosses.SampleSize).Select(payment => payment.ToString()), ct);

            var check = await CheckLedgerAsync(label);
            var updatesAfter = await table.ReadUpdatesAsync(ct);
            var staleSearch = await table.ExplainStaleSearchAsync(ct);

            if (stand.Antifraud is not null)
            {
                await Task.Delay(1200, ct); // Let both heartbeat loops publish the last full second.
                await stand.Antifraud.SaveLogsAsync();
                AntifraudSamples.Write(reports, label, k6Result.Started, k6Result.Finished);
            }

            var result = new RunResult(
                run,
                label,
                options.DurationSeconds,
                k6Result,
                BacklogSummary.Of(samples, k6Result.Finished),
                LimiterOutages: stand.RedisTimeouts(k6Result.Started, k6Result.Finished),
                Ledger: check,
                LedgerMembers: ledgerMembers,
                HotShare: UpdateCounts.HotShare(updatesBefore, updatesAfter),
                StaleSearch: staleSearch,
                Outcomes: outcomes,
                Inserts: inserts,
                Captures: captures,
                Delay: arrival.Delay,
                Losses: losses,
                Queue: queueWait,
                Antifraud: stand.Antifraud is null ? null : stand.AntifraudEvents(k6Result.Started, k6Result.Finished),
                AntifraudCores: antifraudCores,
                Cost: new PaymentCost(background, loadCost, await busy, outcomes.Final),
                options.MaxForeignCores);
            result.Cost.WriteCsv(Path.Combine(reports, $"run-{label}-cpu.csv"));
            if (result.Antifraud is { } af)
            {
                var summary = new
                {
                    run.Rate, options.Grpc, options.GrpcChannels, result.AntifraudCores,
                    result.K6.P99Other, result.K6.Dropped, result.K6.OtherRateLimited, result.K6.CrossedThresholds,
                    result.Valid, result.LoadDelivered, result.PerformancePassed, result.Passed, Invariants = result.Ledger?.Ok, result.Outcomes.Made, af.FailOpen,
                    OverLimit = result.OverLimit(settings), result.LimiterOutages,
                };
                await File.WriteAllTextAsync(Path.Combine(reports, $"run-{label}-summary.json"),
                    System.Text.Json.JsonSerializer.Serialize(summary), ct);
            }
            Console.WriteLine(Describe(result, settings));
            return result;
        }

        // The stand has caught up: every payment captured during the run is in the ledger by now. A check that fails
        // leaves its repeat without it, not the matrix without the repeats after it.
        async Task<LedgerCheck?> CheckLedgerAsync(string label)
        {
            var took = Stopwatch.StartNew();
            try
            {
                var invariants = await ledger.GetStringAsync("/invariants", ct);
                await File.WriteAllTextAsync(Path.Combine(reports, $"run-{label}-invariants.json"), invariants, ct);
                return LedgerCheck.Read(invariants, took.Elapsed);
            }
            catch (Exception e) when (e is HttpRequestException || (e is TaskCanceledException && !ct.IsCancellationRequested))
            {
                Console.WriteLine($"  /invariants of the ledger failed after {took.Elapsed.TotalSeconds:0} s: {e.Message}");
                return null;
            }
        }
    }

    private static string Describe(RunResult result, StandSettings settings)
    {
        var cost = result.Cost;
        var line = $"  sent {result.SentPerSecond:0}/s of {result.Run.Rate}, final {result.FinalPerSecond:0}/s; " +
            $"per payment: Postgres {Ms(PaymentCost.Postgres)}, Payments.Api {Ms(PaymentCost.PaymentsApi)}, Ledger {Ms(PaymentCost.Ledger)}, " +
            $"k6 {Ms(PaymentCost.K6)}, Docker {Price(cost.DockerMilliseconds)}, the whole stand {Price(cost.StandMilliseconds)}, commits {(cost.PaymentsCommits is { } commits ? $"{commits:0.00}" : "unknown")}, WAL writes {(cost.WalWrites is { } writes ? $"{writes:0.00}" : "unknown")}; " +
            $"payments per insert {(result.Inserts.Average is { } average ? $"{average:0.0}, p95 {result.Inserts.P95}" : "unknown")}, per capture {(result.Captures.Average is { } captures ? $"{captures:0.0}" : "unknown")}; processors busy {(cost.BusyShare is { } busy ? $"{busy:0%}" : "unknown")}, " +
            $"outside the stand {(cost.ForeignCores is { } foreign ? $"{foreign:0.00} of {Environment.ProcessorCount}" : "unknown")}\n" +
            $"  p50 other {result.K6.P50Other:0.0} ms, p99 other {result.K6.P99Other:0} ms, 202 other {result.K6.Other202Share:0.#%}";
        if (result.Run.HasHotMerchant)
        {
            line += $", hot 201 {result.K6.P99Hot201:0} ms, 202 hot {result.K6.Hot202Share:0.#%}; hot accepted {(double)result.HotAccepted / result.DurationSeconds:0}/s";
            if (result.Run.Limiter)
                line += $", over the limit {result.OverLimit(settings)}, Redis failures {result.LimiterOutages}";
        }

        line += $"; ledger wrote at most {result.Backlog.PeakWriteTotal:0}/s";
        line += $"; HOT updates {(result.HotShare is { } hot ? $"{hot:0.#%}" : "none")}, stale search {result.StaleSearch.Milliseconds:0} ms ({result.StaleSearch.Scan})";
        if (result.HotPartitionPeakWrite is { } hotWrite)
            line += $", {hotWrite:0}/s to the hot partition";

        var made = Math.Max(1, result.Outcomes.Made);
        line += $"; recovered {(double)result.Outcomes.Recovered / made:0.##%}, voided: other {result.Outcomes.VoidedOther}, hot {result.Outcomes.VoidedHot}" +
            $", queue empty {(result.QueueEmptySeconds is { } empty ? $"{empty:0} s" : "NOT")} after the load";
        if (result.Antifraud is { } antifraud)
            line += $"; antifraud: no decision {(double)antifraud.Unknown / result.DurationSeconds:0.#}/s, fail open {(double)antifraud.FailOpen / made:0.##%}" +
                $", circuit opened {antifraud.CircuitOpened}, recovery paused {antifraud.RecoveryPaused}" +
                $", {(result.AntifraudCores is { } cores ? $"{cores:0.00} cores" : "cpu unknown")}";

        return line +
            $"; dropped {result.K6.Dropped} ({result.DroppedShare:0.##%}), 429 other {result.K6.OtherRateLimited}{(result.LoadDelivered ? "" : ", LOAD NOT DELIVERED")}; outbox max {result.Backlog.OutboxMaxAgeSeconds:0.0} s; lag max {result.Backlog.LagMax.Max()}" +
            $"; caught up in {result.Backlog.CaughtUpSeconds:0} s; in the ledger after {(result.Delay is { } delay ? $"{delay.P50:0} ms, p99 {delay.P99:0} ms" : "unknown")}; samples at most {result.Backlog.LongestGapSeconds:0} s apart" +
            $"; thresholds {(result.PerformancePassed ? "ok" : "CROSSED")}" +
            (result.Ledger is { } check ? $"; invariants {(check.Ok ? "ok" : "BROKEN")} in {check.Took.TotalSeconds:0} s" : "; invariants not checked") +
            string.Concat(result.Flaws.Select(flaw => $"\n  INVALID, out of the medians: {flaw.Log}"));

        string Ms(string process) => Price(cost.Milliseconds(process));

        static string Price(double? milliseconds) => milliseconds is { } ms ? $"{ms:0.00} ms" : "unknown";
    }

    private static IAdminClient KafkaClient(StandSettings settings) =>
        new AdminClientBuilder(new AdminClientConfig { BootstrapServers = settings.Kafka })
            .SetLogHandler((_, _) => { }) // librdkafka's own log is noise here: a call that fails throws anyway
            .Build();

    // dotnet run starts the matrix from load/Matrix/bin/<configuration>/net10.0; the repository is above, with the solution.
    private static string FindRepository()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
            if (File.Exists(Path.Combine(directory.FullName, "payments-platform.slnx")))
                return directory.FullName;

        throw new MatrixException($"payments-platform.slnx not found above {AppContext.BaseDirectory}");
    }
}
