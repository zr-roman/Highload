using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using Confluent.Kafka;
using Microsoft.Win32;
using Npgsql;

namespace Matrix;

/// <summary>What the report says about the stand besides its settings.</summary>
public sealed record StandInfo(
    string? Commit, bool UncommittedChanges, string K6Version, string? DockerPriority, string Laptop, string Postgres,
    IReadOnlyList<string>? Containers);

/// <summary>Checks before half an hour of load: whatever is missing stops the matrix at once, not after the first run.</summary>
public static class Preflight
{
    public static async Task<StandInfo> CheckAsync(
        string repository, StandSettings settings, NpgsqlDataSource payments, IAdminClient kafka, IReadOnlyList<string> paymentsApiUrls,
        IReadOnlyList<string> ledgerUrls, bool antifraud, CancellationToken ct)
    {
        // A service left from a manual run, maybe a Debug build, would take the load instead of the matrix's own.
        // With --antifraud that is also an antifraud started by hand on its port, uv run or a container of the bench.
        foreach (var url in (string[])[.. paymentsApiUrls, .. ledgerUrls, Stand.BankUrl, .. antifraud ? [AntifraudContainer.Url] : (string[])[]])
        {
            var uri = new Uri(url);
            if (await ListensAsync(uri.Host, uri.Port, ct))
                throw new MatrixException($"Port {uri.Port} is taken: stop what runs there, the matrix starts the stand itself.");
        }

        try
        {
            kafka.GetMetadata(TimeSpan.FromSeconds(5));
        }
        catch (KafkaException e)
        {
            throw new MatrixException($"Kafka does not answer at {settings.Kafka} ({e.Error.Reason}): docker compose up -d");
        }

        string postgres;
        try
        {
            postgres = await DescribePostgresAsync(payments, ct);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            // Not only NpgsqlException: a PGPASSFILE that names a missing file, for one, fails as FileNotFoundException.
            throw new MatrixException($"Postgres of Payments.Api: {e.Message}");
        }

        var (redisHost, redisPort) = settings.RedisEndpoint;
        if (!await ListensAsync(redisHost, redisPort, ct))
            throw new MatrixException($"Redis does not answer at {redisHost}:{redisPort}: docker compose up -d. Without it the limiter lets everything through.");

        if (!await ListensAsync("localhost", 4317, ct))
            Console.WriteLine("Warning: the dashboard does not answer on port 4317, so ledger.payment.delay and ledger.batch.size of the runs will be lost.");

        // "k6 v1.1.0 (commit/..., go1.24.4, windows/amd64)", on Windows "k6.exe v2.2.0 (...)": the version is enough.
        var k6 = await Processes.ReadAsync("k6", "version") ?? throw new MatrixException("k6 not found: winget install k6 --source winget");

        var head = await Processes.ReadAsync("git", "-C", repository, "rev-parse", "--short", "HEAD");
        var changes = await Processes.ReadAsync("git", "-C", repository, "status", "--porcelain");

        // Everything in Docker shares the processor with the stand, the k3d cluster first of all.
        var containers = (await Processes.ReadAsync("docker", "ps", "--format", "{{.Names}}"))?
            .Split('\n', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries).Order(StringComparer.Ordinal).ToList();
        if (containers?.Any(name => name.StartsWith("k3d-", StringComparison.Ordinal)) == true)
            Console.WriteLine("Warning: a k3d cluster is running and takes the processor from the stand: k3d cluster stop highload");

        if (!OperatingSystem.IsWindows())
            Console.WriteLine("Warning: the processor time of the processes is read on Windows only: the report goes without it.");

        return new StandInfo(
            head, changes is { Length: > 0 }, k6.Split(" (")[0].Replace("k6.exe", "k6"), await CheckDockerPriorityAsync(settings.KafkaPort),
            DescribeLaptop(repository), postgres, containers);
    }

    // The settings that decide what a commit costs, as the server has them, not as postgresql.conf says.
    private static async Task<string> DescribePostgresAsync(NpgsqlDataSource payments, CancellationToken ct)
    {
        await using var connection = await payments.OpenConnectionAsync(ct);
        await using (var source = new NpgsqlCommand("SELECT setting, source FROM pg_settings WHERE name = 'synchronous_commit'", connection))
        await using (var reader = await source.ExecuteReaderAsync(ct))
            if (await reader.ReadAsync(ct) && reader.GetString(0) == "off")
                Console.WriteLine($"Warning: synchronous_commit is off (set by: {reader.GetString(1)}): a commit does not wait for the disk, " +
                    "and a crash of Postgres loses the last payments it confirmed. The numbers do not compare with those of a stand that has it on.");

        string[] names = ["synchronous_commit", "fsync", "shared_buffers", "max_wal_size", "shared_preload_libraries"];
        await using var command = new NpgsqlCommand(
            "SELECT string_agg(name || ' = ' || coalesce(nullif(current_setting(name), ''), '—'), ', ' ORDER BY n) FROM unnest($1) WITH ORDINALITY AS s(name, n)",
            connection);
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = names });
        var described = $"PostgreSQL {connection.PostgreSqlVersion}: {await command.ExecuteScalarAsync(ct)}";

        // The payments of a series go to the disk of Postgres, which need not be the one of the repository. Postgres is
        // on this laptop, so its directory is a local path.
        await using var directory = new NpgsqlCommand("SELECT current_setting('data_directory')", connection);
        var root = Path.GetPathRoot((string)(await directory.ExecuteScalarAsync(ct))!);
        return string.IsNullOrEmpty(root)
            ? described
            : string.Create(CultureInfo.InvariantCulture, $"{described}, свободно на его диске {root.TrimEnd('/', '\\')} — {FreeGigabytes(root):0} ГБ");
    }

    private static double FreeGigabytes(string path) => new DriveInfo(path).AvailableFreeSpace / (double)(1L << 30);

    private static string DescribeLaptop(string repository)
    {
        var processor = OperatingSystem.IsWindows()
            ? Registry.GetValue(@"HKEY_LOCAL_MACHINE\HARDWARE\DESCRIPTION\System\CentralProcessor\0", "ProcessorNameString", null) as string
            : null;
        const double GB = 1L << 30;
        return string.Create(CultureInfo.InvariantCulture,
            $"{processor?.Trim() ?? "процессор неизвестен"}, логических процессоров — {Environment.ProcessorCount}, памяти — {GC.GetGCMemoryInfo().TotalAvailableMemoryBytes / GB:0} ГБ, " +
            $"{RuntimeInformation.OSDescription.Trim()}, .NET {Environment.Version}, свободно на диске репозитория — {FreeGigabytes(repository):0} ГБ");
    }

    /// <summary>
    /// In efficiency mode Windows runs Docker's relay of the Kafka port at Idle priority, and under load the relay nearly stops
    /// (docs/load-testing.md, "The asynchronous part"); docs/running.md, step 8, checks it by hand. Returns what the report shows:
    /// the processes that listen on the port, with their priorities. Null: nothing was checked.
    /// </summary>
    private static async Task<string?> CheckDockerPriorityAsync(int kafkaPort)
    {
        if (!OperatingSystem.IsWindows())
            return null;

        // A line "name=priority" for every process that listens on the port. Process 0 is left out: it is the System
        // Idle Process, which Windows names as the owner of a socket it does not attribute to a process, and it has no
        // priority. The priority is read by Select-Object, as in the command of docs/running.md: where Windows does not let it be
        // read, as for a process of another user, Select-Object leaves it empty instead of failing.
        // The exit code is not looked at: an error that SilentlyContinue hides, as for a process that has exited in between,
        // still makes Windows PowerShell exit with 1, and the lines of the other processes are all there. The hidden errors
        // go to the error stream at the end, for the warning when no line comes out.
        var result = await Processes.RunCommandAsync("powershell", "-NoProfile", "-Command",
            $"Get-NetTCPConnection -LocalPort {kafkaPort} -State Listen -ErrorAction SilentlyContinue" +
            " | Select-Object -ExpandProperty OwningProcess -Unique" +
            " | Where-Object { $_ -ne 0 }" +
            " | ForEach-Object { Get-Process -Id $_ -ErrorAction SilentlyContinue }" +
            " | Select-Object ProcessName, PriorityClass" +
            " | ForEach-Object { $_.ProcessName + '=' + $_.PriorityClass }" +
            "; $Error | ForEach-Object { [Console]::Error.WriteLine($_) }");

        if (result is null)
        {
            Console.WriteLine("Warning: powershell not found, so the priority of Docker's process is not checked (docs/running.md, step 8).");
            return null;
        }

        var listeners = result.Output.Split('\n', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries)
            .Select(line => line.Split('=', 2))
            .Where(parts => parts.Length == 2 && parts[0].Length > 0) // a process that exited in between has no name
            .Select(parts => (Name: parts[0], Priority: parts[1]))
            .ToList();
        var shown = string.Join(", ", listeners.Select(listener => $"{listener.Name}: {(listener.Priority.Length > 0 ? listener.Priority : "?")}"));

        if (listeners.Count == 0)
        {
            Console.WriteLine(result.Errors.Length > 0
                ? $"Warning: PowerShell did not tell the priority of Docker's process (docs/running.md, step 8): {result.Errors.Split('\n')[0].Trim()}"
                : $"Warning: no Windows process listens on port {kafkaPort}, so there is no priority to check (docs/running.md, step 8).");
            return null;
        }

        if (listeners.Any(listener => listener.Priority.Length > 0 && listener.Priority != "Normal"))
            throw new MatrixException(
                $"Port {kafkaPort} is served by {shown}, not Normal: under load the relay nearly stops (docs/running.md, step 8). " +
                "Turn off efficiency mode for it in Task Manager and start again.");

        var hidden = listeners.Where(listener => listener.Priority.Length == 0).Select(listener => listener.Name).ToList();

        if (hidden.Count > 0)
            Console.WriteLine($"Warning: Windows does not show the priority of {string.Join(", ", hidden)} on port {kafkaPort} (docs/running.md, step 8).");
        
        return shown;
    }

    // Every address of the host at once, and the first that connects settles it. "localhost" is ::1 first, Docker publishes
    // its ports on 127.0.0.1 only, and on Windows a refused connection takes about 2 s: one address after another,
    // the right one comes too late.
    private static async Task<bool> ListensAsync(string host, int port, CancellationToken ct)
    {
        using var settled = CancellationTokenSource.CreateLinkedTokenSource(ct);

        var attempts = (await Dns.GetHostAddressesAsync(host, ct))
            .Select(address => ConnectsAsync(address, port, settled.Token))
            .ToList();

        while (attempts.Count > 0)
        {
            var attempt = await Task.WhenAny(attempts);
            if (await attempt)
            {
                settled.Cancel(); // the other attempts are not needed any more
                return true;
            }
            attempts.Remove(attempt);
        }
        return false;
    }

    private static async Task<bool> ConnectsAsync(IPAddress address, int port, CancellationToken ct)
    {
        using var client = new TcpClient(address.AddressFamily);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(3));
        try
        {
            await client.ConnectAsync(address, port, timeout.Token);
            return true;
        }
        catch (Exception e) when (e is SocketException || (e is OperationCanceledException && !ct.IsCancellationRequested))
        {
            return false;
        }
    }
}
