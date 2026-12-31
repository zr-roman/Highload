using System.Globalization;

namespace Matrix;

/// <summary>The command line of the matrix.</summary>
public sealed record MatrixOptions(
    IReadOnlyList<int> Runs, int Repeats, int DurationSeconds, int WarmupSeconds, bool Fresh, int Instances, int RedisPauseSeconds,
    int HotQuota, bool BankFailsHot, int Ledgers, int LedgerBatch, int PrefillRows, bool? StaleIndex,
    bool Antifraud = false, int? AntifraudWorkers = null, int? AntifraudVelocity = null, bool Grpc = false, int GrpcChannels = 1,
    int? Rate = null, bool GrpcTrace = false,
    IReadOnlyList<int>? Rates = null, IReadOnlyList<RunOutcome>? Outcomes = null, int BackgroundSeconds = 30,
    bool? ResetOnClose = null, bool? InsertBatching = null, bool? TransitionBatching = null, bool? AsyncAuthorized = null,
    int? RelayPauseMs = null, bool? KafkaTrace = null, double MaxForeignCores = RepeatFlaw.DefaultMaxForeignCores)
{
    /// <summary>uvicorn processes of the antifraud container: four, as the second measurement of the antifraud held 1000 a second with.</summary>
    public int Workers => AntifraudWorkers ?? 4;

    /// <summary>
    /// Payments a minute the velocity rule lets a standard merchant, ANTIFRAUD_VELOCITY_LIMIT. 100 by default in the
    /// service; the plan of stage 4 (task 7) puts it above the profile of run 3, where each of the 49 other merchants
    /// gets about 120 a minute: 300. The hot merchant, with no quota of its own, is held to it as well, and what the
    /// limiter lets through of it above that is denied and voided.
    /// </summary>
    public int Velocity => AntifraudVelocity ?? 300;

    /// <summary>
    /// Payments a minute each of the other merchants gets in a run: the velocity rule denies those of a merchant above
    /// <see cref="Velocity"/>, and in the runs without a hot merchant every merchant gets several times 300.
    /// </summary>
    public static double OtherMerchantPerMinute(MatrixRun run) => run.Rate * (1 - run.HotShare) / (K6.Merchants - 1) * 60;

    /// <summary>The burst of the hot merchant's quota: twice its rate, as the default limit has it (200 and 400).</summary>
    public int HotBurst => 2 * HotQuota;

    /// <summary>The steps of --rates, or else the runs of --runs; each once for every outcome of --outcomes.</summary>
    public IEnumerable<MatrixRun> SelectedRuns =>
        from run in Rates?.Select(MatrixRun.Step)
            ?? MatrixRun.All.Where(run => Runs.Contains(run.Id)).Select(run => Rate is int rate ? run with { Rate = rate } : run)
        from outcome in Outcomes ?? [RunOutcome.Mix]
        select run with { Outcome = outcome };

    public const string Usage = """
        Stage 3 load matrix: starts the bank emulator and both services, runs the loads one by one
        and writes load/reports/matrix-<time>/table.md.

        From the repository root, with docker compose up -d and Postgres running:
          dotnet run --project load\Matrix -c Release
          dotnet run --project load\Matrix -c Release -- --runs 3,6 --repeats 1 --duration 60
          dotnet run --project load\Matrix -c Release -- --fresh --repeats 3
          dotnet run --project load\Matrix -c Release -- --runs 2,5 --repeats 3 --instances 2 --redis-pause 10
          dotnet run --project load\Matrix -c Release -- --fresh --runs 3,5 --repeats 3 --hot-quota 1000
          dotnet run --project load\Matrix -c Release -- --fresh --runs 3 --repeats 1 --hot-quota 1000 --bank-fails-hot
          dotnet run --project load\Matrix -c Release -- --fresh --runs 1,3 --repeats 1 --duration 60 --hot-quota 1000 --ledger-batch 1 --ledgers 2
          dotnet run --project load\Matrix -c Release -- --fresh --runs 6 --repeats 1 --duration 60 --ledger-batch 1
          dotnet run --project load\Matrix -c Release -- --fresh --prefill 5000000 --stale-index off --runs 1,4 --repeats 3
          dotnet run --project load\Matrix -c Release -- --fresh --runs 1,4 --repeats 3 --antifraud --antifraud-velocity 1000000

          dotnet run --project load\Matrix -c Release -- --fresh --rates 1000,1250,1500,1750,2000 --repeats 3
          dotnet run --project load\Matrix -c Release -- --fresh --rates 1000 --outcomes mix,captured,declined,voided --repeats 3

          --rates N,N,... steps without a hot merchant at these rates, limiter on, instead of the runs of the matrix;
                          each repeat climbs all the steps
          --outcomes O,... how the payments of a run end: mix, the stand as it is (default), or captured, declined or
                          voided, all of them that way; the runs are repeated for each. The price of a payment by
                          outcome comes from the last three: a mixed run cannot tell them apart
          --background S  seconds the idle stand is measured before each repeat; its processor time and commits are
                          taken off those of the load (default: 30)
          --rate N        override payments/s for run 3 only, including warm-up up to 1000/s
          --runs 1,2,...  the runs of the matrix to do (default: all six)
          --repeats N     how many times each run is repeated (default: 2)
          --duration S    seconds of load in a run (default: 120)
          --warmup S      seconds of unmeasured load after each start of Payments.Api (default: 60; 0: none)
          --fresh         empty the databases payments and ledger, delete the topics payments.captured and
                          payments.finalized and the consumer group of the ledger first: every matrix then starts
                          from the same stand
          --instances N   instances of Payments.Api, on ports 5100, 5101, ...; k6 sends to them in turn (default: 1)
          --redis-pause S hold every command to Redis for S seconds in the middle of each repeat, as a Redis
                          that hangs (default: 0, no pause)
          --hot-quota R   a quota of its own for the hot merchant: R a second and a burst of 2R
                          (default: 0, the default limit of every merchant)
          --bank-fails-hot the bank emulator answers 500 to every authorization of the hot merchant
                          (BANK_ERROR_MERCHANT) and serves the others as usual
          --ledgers N     instances of Ledger.Service, on ports 5200, 5201, ...; Kafka splits the partitions
                          between them (default: 1)
          --ledger-batch B at most B payments in a batch of the ledger, Consumer:BatchSize; 1: a statement per
                          payment, a slow writer (default: 0, the value of appsettings.json)
          --max-foreign-cores C  a repeat is invalid when the processes outside the stand used more than C logical
                          processors (default: 0.7, measured on a laptop with 8 of them)
          --reset-on-close on|off  Payments.Api resets a connection taken from the pool again with DISCARD ALL, a commit
                          of its own, or does not, No Reset On Close=true (default: as in appsettings.json)
          --insert-batching on|off  Payments.Api inserts the payments of a few milliseconds with one statement, one commit
                          for all of them, or every payment with its own (default: as in appsettings.json)
          --transition-batching on|off  Payments.Api writes the payments that become authorized at about the same time with
                          one statement, one commit for all of them, and the captured ones with another, or every
                          transition with its own (default: as in appsettings.json)
          --async-authorized on|off  Payments.Api commits the status authorized without waiting for the disk,
                          synchronous_commit = off for that statement alone, or waits as with the others
                          (default: as in appsettings.json)
          --relay-pause MS  the relay of the outbox waits so many milliseconds after every batch it has published,
                          Outbox:BusyDelayMs: larger batches for Kafka, and payments reach the ledger later by up to the
                          pause; 0: no pause (default: as in appsettings.json)
          --kafka-trace on|off  the events of the sampled payments carry their traces through the outbox and Kafka to the
                          ledger, PaymentStore:TraceEvents, or a trace ends with the outbox row
                          (default: as in appsettings.json)
          --prefill N     write N captured payments a day old into payments before the warm-up, as on a stand
                          that has worked for days; needs --fresh (default: 0)
          --stale-index on|off  put the partial index of the first measurement of the search for stale payments
                          into payments, or drop the one it left (default: leave payments as it is)
          --antifraud-grpc  enable the antifraud service over gRPC instead of HTTP
          --grpc-channels N  number of independent gRPC client channels (1 to 32, default: 1; needs --antifraud-grpc)
          --antifraud     the antifraud service in the way of a payment: its container from
                          src/antifraud-service/Dockerfile on 127.0.0.1:5400, on database 1 of Redis of docker compose;
                          Payments.Api calls it (Antifraud:Mode Http). Without it FakeAntifraud decides in the
                          process and allows every payment
          --antifraud-workers N  uvicorn processes of the antifraud container (default: 4); needs --antifraud
          --antifraud-velocity N  payments a minute the velocity rule lets a merchant without a quota (default: 300,
                          above the 120 a minute of the other merchants of run 3); 1000000 for runs 1 and 4, where
                          each merchant gets about 1200 and 1800 a minute; needs --antifraud
        """;

    public static MatrixOptions Parse(string[] args)
    {
        var options = new MatrixOptions(
            MatrixRun.All.Select(run => run.Id).ToList(), 
            Repeats: 2, 
            DurationSeconds: 120, 
            // 20 s were not enough: the repeats got faster one after another for half an hour.
            WarmupSeconds: 60,
            Fresh: false,
            Instances: 1,
            RedisPauseSeconds: 0,
            HotQuota: 0,
            BankFailsHot: false,
            Ledgers: 1,
            LedgerBatch: 0,
            PrefillRows: 0,
            StaleIndex: null);

        var runsGiven = false;

        for (var i = 0; i < args.Length; i++)
        {
            var name = args[i];
            string Value() => ++i < args.Length ? args[i] : throw Error($"{name} needs a value");

            runsGiven |= name == "--runs";
            options = name switch
            {
                "--rates" => options with { Rates = ParseRates(Value()) },
                "--outcomes" => options with { Outcomes = ParseOutcomes(Value()) },
                "--background" => options with { BackgroundSeconds = ParseNumber(name, Value(), min: 10) },
                "--fresh" => options with { Fresh = true },
                "--grpc-trace" => options with { GrpcTrace = true },
                "--rate" => options with { Rate = ParseNumber(name, Value(), min: 1) },
                "--runs" => options with { Runs = ParseRuns(Value()) },
                "--repeats" => options with { Repeats = ParseNumber(name, Value(), min: 1) },
                "--duration" => options with { DurationSeconds = ParseNumber(name, Value(), min: 10) },
                "--warmup" => options with { WarmupSeconds = ParseNumber(name, Value(), min: 0) },
                "--instances" => options with { Instances = ParseNumber(name, Value(), min: 1) },
                "--redis-pause" => options with { RedisPauseSeconds = ParseNumber(name, Value(), min: 0) },
                "--hot-quota" => options with { HotQuota = ParseNumber(name, Value(), min: 0) },
                "--bank-fails-hot" => options with { BankFailsHot = true },
                "--ledgers" => options with { Ledgers = ParseNumber(name, Value(), min: 1) },
                "--ledger-batch" => options with { LedgerBatch = ParseNumber(name, Value(), min: 1) },
                "--max-foreign-cores" => options with { MaxForeignCores = ParseCores(name, Value()) },
                "--reset-on-close" => options with { ResetOnClose = ParseOnOff(name, Value()) },
                "--insert-batching" => options with { InsertBatching = ParseOnOff(name, Value()) },
                "--transition-batching" => options with { TransitionBatching = ParseOnOff(name, Value()) },
                "--async-authorized" => options with { AsyncAuthorized = ParseOnOff(name, Value()) },
                "--relay-pause" => options with { RelayPauseMs = ParseNumber(name, Value(), min: 0) },
                "--kafka-trace" => options with { KafkaTrace = ParseOnOff(name, Value()) },
                "--prefill" => options with { PrefillRows = ParseNumber(name, Value(), min: 1) },
                "--antifraud-grpc" => options with { Antifraud = true, Grpc = true },
                "--grpc-channels" => options with { GrpcChannels = ParseNumber(name, Value(), min: 1) },
                "--antifraud" => options with { Antifraud = true },
                "--antifraud-workers" => options with { AntifraudWorkers = ParseNumber(name, Value(), min: 1) },
                "--antifraud-velocity" => options with { AntifraudVelocity = ParseNumber(name, Value(), min: 1) },
                "--stale-index" => options with { StaleIndex = ParseOnOff(name, Value()) },
                _ => throw Error($"Unknown option {name}"),
            };
        }

        if (options.GrpcTrace && !options.Grpc)
            throw Error("--grpc-trace requires --antifraud-grpc");

        if (options.Rate.HasValue && options.Runs is not [3])
            throw Error("--rate requires --runs 3");

        if (options.Rates is not null && (runsGiven || options.Rate.HasValue))
            throw Error("--rates replaces the runs of the matrix: it does not go with --runs or --rate");

        // Voided comes from the fake antifraud, which --antifraud replaces, and a bank that fails decides nothing.
        if (options.Outcomes is { } outcomes && outcomes.Any(outcome => outcome != RunOutcome.Mix) && (options.Antifraud || options.BankFailsHot))
            throw Error("--outcomes captured, declined and voided do not go with --antifraud or --bank-fails-hot");

        // The pause sits in the middle of the load, with load before and after it.
        if (options.RedisPauseSeconds >= options.DurationSeconds)
            throw Error($"--redis-pause {options.RedisPauseSeconds} must be shorter than --duration {options.DurationSeconds}");

        if (options.GrpcChannels > 32 || (options.GrpcChannels != 1 && !options.Grpc))
            throw Error("--grpc-channels must be from 1 to 32 and needs --antifraud-grpc when greater than 1");

        if ((options.AntifraudWorkers is not null || options.AntifraudVelocity is not null) && !options.Antifraud)
            throw Error("--antifraud-workers and --antifraud-velocity need --antifraud: without it the antifraud decides in Payments.Api");

        // Half an hour of load that measures voids instead of the check is better stopped before it starts.
        if (options.Antifraud && options.SelectedRuns.FirstOrDefault(run => OtherMerchantPerMinute(run) >= options.Velocity) is { } denied)
            throw Error($"--antifraud-velocity {options.Velocity}: in run {denied.Id} each of the other merchants gets about " +
                $"{OtherMerchantPerMinute(denied):0} payments a minute, and the antifraud would deny most of them; raise it above that");

        // The prefilled ids are the row numbers: a second fill would collide with the first.
        if (options.PrefillRows > 0 && !options.Fresh)
            throw Error("--prefill needs --fresh: it writes into an empty payments");

        return options;
    }

    private static List<int> ParseRuns(string value)
    {
        var runs = value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(run => int.TryParse(run, out var id) && MatrixRun.All.Any(r => r.Id == id) ? id : throw Error($"No run {run} in the matrix"))
            .ToList();

        return runs.Count > 0 ? runs : throw Error("--runs names no run");
    }

    private static List<int> ParseRates(string value)
    {
        // From 10: below it a step would have the id of a run of the matrix.
        var rates = value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(rate => ParseNumber("--rates", rate, min: 10))
            .Distinct()
            .ToList();

        return rates.Count > 0 ? rates : throw Error("--rates names no rate");
    }

    private static List<RunOutcome> ParseOutcomes(string value)
    {
        var outcomes = value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(outcome => outcome switch
            {
                "mix" => RunOutcome.Mix,
                "captured" => RunOutcome.Captured,
                "declined" => RunOutcome.Declined,
                "voided" => RunOutcome.Voided,
                _ => throw Error($"--outcomes takes mix, captured, declined and voided, got {outcome}"),
            })
            .Distinct()
            .ToList();

        return outcomes.Count > 0 ? outcomes : throw Error("--outcomes names no outcome");
    }

    private static int ParseNumber(string name, string value, int min) =>
        int.TryParse(value, out var number) && number >= min
            ? number
            : throw Error($"{name} takes a whole number from {min}, got {value}");

    private static bool ParseOnOff(string name, string value) =>
        value switch { "on" => true, "off" => false, _ => throw Error($"{name} takes on or off, got {value}") };

    private static double ParseCores(string name, string value) =>
        double.TryParse(value, NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out var cores) && cores > 0
            ? cores
            : throw Error($"{name} takes a number above 0, with a dot, such as 0.7, got {value}");

    private static MatrixException Error(string message) => new($"{message}\n\n{Usage}");
}
