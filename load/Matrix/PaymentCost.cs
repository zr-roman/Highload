using System.Globalization;
using Npgsql;

namespace Matrix;

/// <summary>
/// What a stretch of time cost: the processor by process and the commits of both databases. Processor is null where
/// the meter does not work (ProcessorMeter.Start), LedgerCommits if the ledger's database is on another server.
/// The commits are read later than the processor (CostMeter.SettleTime), so they have a length of their own.
/// </summary>
public sealed record CostWindow(TimeSpan Length, ProcessorUsage? Processor, TimeSpan CommitsLength, long PaymentsCommits, long? LedgerCommits)
{
    /// <summary>
    /// How many times Postgres, the whole server, wrote its WAL to the disk; null where pg_stat_wal does not tell (18 and
    /// later). A commit is counted whether it waits for the disk or not: what a commit without waiting saves is seen here.
    /// Commits that come at once share a write.
    /// </summary>
    public long? WalWrites { get; init; }

    public double? WalWritesPerSecond => WalWrites / CommitsLength.TotalSeconds;

    public double PaymentsCommitsPerSecond => PaymentsCommits / CommitsLength.TotalSeconds;

    public double? LedgerCommitsPerSecond => LedgerCommits / CommitsLength.TotalSeconds;
}

/// <summary>
/// Measures a <see cref="CostWindow"/>. The background before a load and the load itself are measured the same way,
/// with the matrix sampling the backlog in both: what the samples cost is then in the background as well and goes away
/// with it.
/// </summary>
public sealed class CostMeter : IDisposable
{
    /// <summary>
    /// A backend of Postgres reports its commits at most once a second, and what it did after the last report only once it
    /// has been idle for 10 s. Read at once, the counter misses up to a second of the load, and the next window gets it:
    /// the background after a warm-up of 300/s showed 83 commits a second instead of a few (22.12).
    /// </summary>
    public static readonly TimeSpan SettleTime = TimeSpan.FromSeconds(12);

    private readonly NpgsqlDataSource payments;
    private readonly StandSettings settings;
    private readonly (long Payments, long? Ledger, long? WalWrites) before;
    private readonly ProcessorMeter? processor;
    private readonly long started;

    private CostMeter(NpgsqlDataSource payments, StandSettings settings, (long Payments, long? Ledger, long? WalWrites) before)
    {
        this.payments = payments;
        this.settings = settings;
        this.before = before;
        processor = ProcessorMeter.Start();
        started = TimeProvider.System.GetTimestamp();
    }

    /// <summary>The counters of the commits must have settled before: <see cref="SettleTime"/> after any load.</summary>
    public static async Task<CostMeter> StartAsync(NpgsqlDataSource payments, StandSettings settings, CancellationToken ct) =>
        new(payments, settings, await ReadCountersAsync(payments, settings, ct));

    /// <summary>The share of the processors in use from the start to the end of the load; null if it is not known.</summary>
    public async Task<double?> BusyUntilAsync(Task load)
    {
        await load.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing); // the caller gets the error of the load from its task
        return processor?.Read().Busy;
    }

    public async Task<CostWindow> StopAsync(CancellationToken ct)
    {
        var used = processor?.Read();
        var length = TimeProvider.System.GetElapsedTime(started);
        await Task.Delay(SettleTime, ct);
        var after = await ReadCountersAsync(payments, settings, ct);
        return new CostWindow(length, used, TimeProvider.System.GetElapsedTime(started), after.Payments - before.Payments, after.Ledger - before.Ledger)
        {
            WalWrites = after.WalWrites - before.WalWrites,
        };
    }

    public void Dispose() => processor?.Dispose();

    // A command without BEGIN is a transaction of its own, a read as well, and Npgsql makes two of it: it resets a
    // connection taken from the pool with DISCARD ALL, sent along with the first command, and that is a transaction too.
    // The backends report their writes of the WAL as they do the commits. Postgres 18 has moved the column to pg_stat_io: through
    // JSON a column that is not there is a null and not an error.
    private static async Task<(long Payments, long? Ledger, long? WalWrites)> ReadCountersAsync(NpgsqlDataSource payments, StandSettings settings, CancellationToken ct)
    {
        await using var command = payments.CreateCommand("""
            SELECT (SELECT xact_commit FROM pg_stat_database WHERE datname = $1),
                   (SELECT xact_commit FROM pg_stat_database WHERE datname = $2),
                   (SELECT (to_jsonb(wal) ->> 'wal_write')::bigint FROM pg_stat_wal AS wal)
            """);
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = Database(settings.PaymentsDatabase) });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = Database(settings.LedgerDatabase) });
        await using var reader = await command.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        return (reader.GetInt64(0), reader.IsDBNull(1) ? null : reader.GetInt64(1), reader.IsDBNull(2) ? null : reader.GetInt64(2));
    }

    private static string Database(string connectionString) => new NpgsqlConnectionStringBuilder(connectionString).Database!;
}

/// <summary>
/// The price of a repeat per payment that reached a final status. The load window runs from the start of k6 until the
/// stand has caught up and the queue of recovery is empty: relay, ledger and recovery are part of the price. The
/// background is what the idle stand used before the load; it is taken off by the second, so the windows need not be
/// of one length. BusyShare is the share of the laptop's processors in use while k6 ran.
/// </summary>
public sealed record PaymentCost(CostWindow Background, CostWindow Load, double? BusyShare, long FinalPayments)
{
    // The names of the processes as Windows has them: dotnet run starts the .exe of the service.
    public const string Postgres = "postgres.exe";
    public const string PaymentsApi = "Payments.Api.exe";
    public const string Ledger = "Ledger.Service.exe";
    public const string K6 = "k6.exe";

    // Docker with its virtual machine, where Kafka and Redis run: from Windows one container cannot be told from another.
    // The names of Docker and WSL are those of Windows 10 and 11.
    private static readonly HashSet<string> DockerProcesses = new(StringComparer.OrdinalIgnoreCase)
    {
        "vmmem", "vmmemWSL", "wsl.exe", "wslservice.exe", "wslrelay.exe", "wslhost.exe",
        "com.docker.backend.exe", "com.docker.build.exe", "Docker Desktop.exe",
    };

    // What the stand is made of: the services, the load, the matrix and Docker.
    private static readonly HashSet<string> StandProcesses = new(
        [Postgres, PaymentsApi, Ledger, K6, "bank-emulator.exe", "Matrix.exe", .. DockerProcesses], StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Processor time per payment, all processes of the name together, without the background. Null if no such process
    /// was seen: a zero would pass for a free one.
    /// </summary>
    public double? Milliseconds(string process) => Milliseconds([process]);

    /// <summary>The same of Docker as a whole: Kafka, Redis and every other container.</summary>
    public double? DockerMilliseconds => Milliseconds(DockerProcesses);

    /// <summary>
    /// The same of the whole stand. What one process saves another may take: the relay and the ledger, for one, write
    /// smaller batches on a freer processor, and Kafka works more. A payment has become cheaper only if this went down.
    /// </summary>
    public double? StandMilliseconds => Milliseconds(StandProcesses);

    private double? Milliseconds(IReadOnlyCollection<string> processes) =>
        Load.Processor is { } load && processes.Any(load.Seconds.ContainsKey)
            ? PerPayment(processes.Sum(process => load.Seconds.GetValueOrDefault(process)), processes.Sum(process => BackgroundCores(process) ?? 0), Load.Length) * 1000
            : null;

    public double? PaymentsCommits => PerPayment(Load.PaymentsCommits, Background.PaymentsCommitsPerSecond, Load.CommitsLength);

    public double? LedgerCommits =>
        Load.LedgerCommits is { } load && Background.LedgerCommitsPerSecond is { } background
            ? PerPayment(load, background, Load.CommitsLength)
            : null;

    /// <summary>Writes of the WAL to the disk per payment, of the services together: both databases are on one server.</summary>
    public double? WalWrites =>
        Load.WalWrites is { } load && Background.WalWritesPerSecond is { } background
            ? PerPayment(load, background, Load.CommitsLength)
            : null;

    /// <summary>Processor seconds a second of the process on the idle stand: 1 is one logical processor.</summary>
    public double? BackgroundCores(string process) =>
        Background.Processor is { } background && background.Seconds.TryGetValue(process, out var seconds)
            ? seconds / background.Length.TotalSeconds
            : null;

    /// <summary>
    /// Processor seconds a second of everything that is not the stand, over the load window: the browser, the antivirus,
    /// Windows itself. Without the background taken off: what they use, the stand does not get. Null without the meter.
    /// </summary>
    public double? ForeignCores => Load.Processor is { } load ? Foreign(load).Sum(process => process.Value) / load.Length.TotalSeconds : null;

    /// <summary>The foreign processes that used the most, with their processor seconds a second.</summary>
    public IReadOnlyList<(string Name, double Cores)> TopForeign(int count) =>
        Load.Processor is { } load
            ? [.. Foreign(load).OrderByDescending(process => process.Value).Take(count).Select(process => (process.Key, process.Value / load.Length.TotalSeconds))]
            : [];

    private static IEnumerable<KeyValuePair<string, double>> Foreign(ProcessorUsage used) =>
        used.Seconds.Where(process => !StandProcesses.Contains(process.Key));

    private double? PerPayment(double used, double backgroundPerSecond, TimeSpan length) =>
        FinalPayments > 0 ? (used - backgroundPerSecond * length.TotalSeconds) / FinalPayments : null;

    /// <summary>Every process of both windows, the most expensive first: what else the laptop was busy with.</summary>
    public void WriteCsv(string path)
    {
        if (Load.Processor is not { } load)
            return;

        var lines = load.Seconds.OrderByDescending(process => process.Value).Select(process => string.Create(CultureInfo.InvariantCulture,
            $"\"{process.Key}\",{BackgroundCores(process.Key) ?? 0:0.000},{process.Value / load.Length.TotalSeconds:0.000}"));
        File.WriteAllLines(path, ["process,background_cores,load_cores", .. lines]);
    }
}
