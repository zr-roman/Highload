using System.Globalization;
using System.Text;
using System.Text.Json;
using SagaDrill;

const string lagQuery = "sum(kafka_consumergroup_lag{job=\"kafka-exporter\",consumergroup=\"ledger\",topic=\"payments.captured\"} >= 0)";
const string partitionsQuery = "count(kafka_consumergroup_lag{job=\"kafka-exporter\",consumergroup=\"ledger\",topic=\"payments.captured\"} >= 0)";
const string firingQuery = "ALERTS{alertname=\"LedgerConsumerBacklog\",alertstate=\"firing\"}";
const string pauseAnnotation = "argocd.argoproj.io/skip-reconcile";

if (args is ["--help"] or ["-h"])
{
    Console.WriteLine("""
        LedgerDrill: проверка LedgerConsumerBacklog на стенде k3d-highload.
        Запуск из корня репозитория: dotnet run --project load/LedgerDrill -c Release
        Только проверка готовности без остановки и нагрузки: добавить -- --preflight
        Требуются kubectl, Docker, стенд и Prometheus. Сценарий останавливает Ledger,
        создаёт тестовые платежи через API и затем восстанавливает исходное число реплик.
        Результаты: load/reports/ledger-drill-<UTC>/report.md и журналы нагрузки.
        Не запускайте одновременно с другой нагрузкой или изменением настроек стенда.
        Первый Ctrl+C запускает восстановление; принудительное завершение может ему помешать.
        """);
    return 0;
}

var preflightOnly = args is ["--preflight"];

if (args.Length != 0 && !preflightOnly)
{
    Console.Error.WriteLine("Неизвестные параметры. Используйте --help.");
    return 2;
}

CultureInfo.DefaultThreadCurrentCulture = CultureInfo.InvariantCulture;

using var stop = new CancellationTokenSource();

Console.CancelKeyPress += (_, e) => { e.Cancel = true; stop.Cancel(); Console.Error.WriteLine("Остановка: возвращаем стенд в исходное состояние."); };

var report = new StringBuilder("# Учение Ledger\n\n");

// history-seed appends a batch and iteration to this value; the API accepts at most 64 characters.
var runPrefix = $"ld-{Guid.NewGuid():N}";
var folder = Path.Combine("load", "reports", $"ledger-drill-{DateTime.UtcNow:yyyyMMdd-HHmmss}-{Guid.NewGuid():N}");

Directory.CreateDirectory(folder);

void Note(string message) { Console.WriteLine(message); report.AppendLine(message); }

async Task<string> Command(string file, TimeSpan timeout, CancellationToken ct, params string[] arguments)
{
    var result = await Shell.RunAsync(file, arguments, timeout, ct);
    if (!result.Ok) throw new DrillException($"{file} {string.Join(' ', arguments)}: {result.Errors} {result.Output}");
    return result.Output;
}

Task<string> Kube(CancellationToken ct, params string[] arguments) => Command("kubectl", TimeSpan.FromSeconds(30), ct, arguments);

async Task<double> Value(Prometheus prom, string query, CancellationToken ct)
{
    var result = await prom.QueryAsync(query, ct);
    if (result.Error is not null || result.Series.Count != 1 || !double.IsFinite(result.Series[0].Value))
        throw new DrillException($"Нет однозначной метрики {query}: {result.Error ?? $"рядов {result.Series.Count}"}");
    return result.Series[0].Value;
}

async Task<bool> Firing(Prometheus prom, CancellationToken ct)
{
    var result = await prom.QueryAsync(firingQuery, ct);
    if (result.Error is not null) throw new DrillException($"Не удалось прочитать алерт: {result.Error}");
    return result.Series.Any(s => s.Value == 1);
}

var restoreReplicas = 0;
var paused = false;
var scaled = false;
var exit = 1;

try
{
    if (await Kube(stop.Token, "config", "current-context") != "k3d-highload")
        throw new DrillException("Ожидался контекст k3d-highload. Учение не начато.");

    await Command("docker", TimeSpan.FromSeconds(15), stop.Token, "info", "--format", "{{.ServerVersion}}");
    await Command("docker", TimeSpan.FromSeconds(15), stop.Token, "image", "inspect", "grafana/k6:2.2.0");

    if (!File.Exists("load/history-seed.js")) throw new DrillException("Не найден load/history-seed.js: запустите из корня проекта.");

    using (var brokers = JsonDocument.Parse(await Kube(stop.Token, "-n", "highload", "get", "pods", "-l", "strimzi.io/pool-name=broker", "-o", "json")))
    {
        var pods = brokers.RootElement.GetProperty("items").EnumerateArray().ToArray();
        if (pods.Length != 3 || pods.Any(p => !p.GetProperty("status").GetProperty("conditions").EnumerateArray().Any(c => c.GetProperty("type").GetString() == "Ready" && c.GetProperty("status").GetString() == "True")))
            throw new DrillException("Три брокера Kafka должны быть готовы до учения.");
    }

    using var app = JsonDocument.Parse(await Kube(stop.Token, "-n", "argocd", "get", "application", "highload", "-o", "json"));
    var root = app.RootElement;

    if (root.GetProperty("status").GetProperty("sync").GetProperty("status").GetString() != "Synced" ||
        root.GetProperty("status").GetProperty("health").GetProperty("status").GetString() != "Healthy")
        throw new DrillException("Argo CD не Synced/Healthy.");

    if (root.GetProperty("metadata").TryGetProperty("annotations", out var annotations) && annotations.TryGetProperty(pauseAnnotation, out _))
        throw new DrillException("У приложения уже задан skip-reconcile; учение не будет его изменять.");

    var (replicas, error) = await Stand.DeploymentAsync("ledger-service");
    if (replicas is null || replicas.Desired < 1 || replicas.Ready != replicas.Desired)
        throw new DrillException($"Ledger не готов: {error}");

    restoreReplicas = replicas.Desired;
    var (exporter, exporterError) = await Stand.DeploymentAsync("kafka-kafka-exporter");

    if (exporter is null || exporter.Ready < 1) throw new DrillException($"Kafka Exporter не готов: {exporterError}");

    using var prom = await Prometheus.OpenAsync(null, folder, stop.Token);

    var rules = await prom.AlertRulesAsync("highload.async", stop.Token);
    var backlogRule = rules?.Rules.SingleOrDefault(r => r.Name == "LedgerConsumerBacklog");

    if (backlogRule is null || backlogRule.Health != "ok" || backlogRule.Duration != 120 || !backlogRule.Query.Contains("> 1000", StringComparison.Ordinal))
        throw new DrillException("Ожидаемое правило LedgerConsumerBacklog (> 1000, 2 минуты) не загружено или работает с ошибкой.");

    if (await Value(prom, partitionsQuery, stop.Token) != 8 || await Value(prom, lagQuery, stop.Token) != 0 || await Firing(prom, stop.Token))
        throw new DrillException("До учения нужны все восемь партиций, нулевое отставание и неактивный алерт.");

    if (preflightOnly) { Console.WriteLine("Предварительные проверки пройдены. Ledger не останавливался, платежи не создавались."); return 0; }

    Note($"Старт UTC: {DateTime.UtcNow:O}; реплик Ledger: {restoreReplicas}.");
    Note("Сценарий создаёт платежи продавца 889945672; записи сохраняются на стенде.");

    // Mark before mutation: if a command times out after the server applied it, finally still restores the state.
    paused = true;
    await Kube(stop.Token, "-n", "argocd", "annotate", "application", "highload", $"{pauseAnnotation}=true", "--overwrite");
    scaled = true;
    var downAt = DateTime.UtcNow;

    await Kube(stop.Token, "-n", "highload", "scale", "deployment/ledger-service", "--replicas=0");
    await Command("kubectl", TimeSpan.FromSeconds(110), stop.Token, "-n", "highload", "wait", "--for=delete", "pod", "-l", "app.kubernetes.io/name=ledger-service", "--timeout=90s");
    
    var peak = 0d;

    for (var batch = 1; batch <= 6; batch++)
    {
        stop.Token.ThrowIfCancellationRequested();
        if (DateTime.UtcNow - downAt > TimeSpan.FromMinutes(12)) throw new DrillException("Превышено ограничение времени остановки Ledger.");

        var (current, _) = await Stand.DeploymentAsync("ledger-service");
        if (current is null || current.Desired != 0 || current.Ready != 0) throw new DrillException("Ledger неожиданно запущен; сравнение невозможно.");

        var run = $"{runPrefix}-{batch}";
        Note($"Партия {batch}: до 20 запросов/с в течение 60 секунд.");
        CommandResult result;
        try
        {
            result = await Shell.RunAsync("docker", ["run", "--name", run, "--rm", "-v", $"{Path.GetFullPath("load")}:/scripts", "grafana/k6:2.2.0", "run", "-e", "BASE_URL=http://host.docker.internal:8080", "-e", "MERCHANT=889945672", "-e", $"RUN_ID={run}", "-e", "RATE=20", "-e", "DURATION=60s", "/scripts/history-seed.js"], TimeSpan.FromSeconds(100), stop.Token);
        }
        finally
        {
            // Killing the Docker CLI does not necessarily stop its container. The random name belongs to this run.
            await Shell.RunAsync("docker", ["stop", "--time", "1", run], TimeSpan.FromSeconds(15));
        }

        await File.WriteAllTextAsync(Path.Combine(folder, $"batch-{batch}.txt"), result.Output + "\n" + result.Errors, CancellationToken.None);

        if (!result.Ok) throw new DrillException($"Нагрузка завершилась ошибкой, exit={result.ExitCode}; см. batch-{batch}.txt");
        if (await Value(prom, partitionsQuery, stop.Token) != 8) throw new DrillException("Часть метрик партиций отсутствует.");

        peak = Math.Max(peak, await Value(prom, lagQuery, stop.Token));
        Note($"Отставание после партии: {peak:0} сообщений.");

        if (peak > 1000) break;
    }

    if (peak <= 1000) throw new DrillException("За шесть партий не удалось превысить порог; Ledger будет восстановлен.");

    var deadline = DateTime.UtcNow + TimeSpan.FromMinutes(4);

    while (DateTime.UtcNow < deadline && DateTime.UtcNow - downAt < TimeSpan.FromMinutes(12))
    {
        if (await Value(prom, partitionsQuery, stop.Token) != 8 || await Value(prom, lagQuery, stop.Token) <= 1000)
            throw new DrillException("Порог или метрики пропали до срабатывания алерта.");

        if (await Firing(prom, stop.Token)) { Note("LedgerConsumerBacklog перешёл в Firing."); exit = 0; break; }

        await Task.Delay(TimeSpan.FromSeconds(5), stop.Token);
    }

    if (exit != 0)
        throw new DrillException("Алерт не сработал за отведённое время.");
}
catch (Exception e) when (e is not OutOfMemoryException)
{
    Note($"Ошибка или отмена: {e.Message}");
    exit = 1;
}
finally
{
    if (scaled)
    {
        try
        {
            await Kube(CancellationToken.None, "-n", "highload", "scale", "deployment/ledger-service", $"--replicas={restoreReplicas}");
            await Command("kubectl", TimeSpan.FromSeconds(200), CancellationToken.None, "-n", "highload", "rollout", "status", "deployment/ledger-service", "--timeout=180s");
            Note($"Ledger восстановлен: {restoreReplicas} реплик.");
        }
        catch (Exception e) { Note($"ОШИБКА ВОССТАНОВЛЕНИЯ LEDGER: {e.Message}"); exit = 1; }
    }
    if (paused)
    {
        try { await Kube(CancellationToken.None, "-n", "argocd", "annotate", "application", "highload", pauseAnnotation + "-"); Note("Синхронизация Argo CD возобновлена."); }
        catch (Exception e) { Note($"ОШИБКА ВОССТАНОВЛЕНИЯ ARGO CD: {e.Message}"); exit = 1; }
    }
}

if (scaled)
{
    try
    {
        using var prom = await Prometheus.OpenAsync(null, folder, stop.Token);

        var deadline = DateTime.UtcNow + TimeSpan.FromMinutes(3);
        var recovered = false;

        while (DateTime.UtcNow < deadline)
        {
            if (await Value(prom, partitionsQuery, stop.Token) == 8 && await Value(prom, lagQuery, stop.Token) == 0 && !await Firing(prom, stop.Token))
            {
                recovered = true;
                Note("Очередь обработана, все восемь партиций на месте, алерт погас.");
                break;
            }

            await Task.Delay(TimeSpan.FromSeconds(5), stop.Token);
        }

        if (!recovered)
            throw new DrillException("Очередь не опустела или алерт не погас за три минуты.");

        if (exit == 0)
        {
            var primary = await Kube(stop.Token, "-n", "highload", "get", "cluster", "pg", "-o", "jsonpath={.status.currentPrimary}");
            if (string.IsNullOrWhiteSpace(primary)) throw new DrillException("Не найден основной PostgreSQL.");

            var query = $"SELECT id FROM payments WHERE merchant_id=889945672 AND status='captured' AND idempotency_key LIKE 'history-seed-{runPrefix}-%' ORDER BY created_at LIMIT 20";
            var idsText = await Kube(stop.Token, "-n", "highload", "exec", primary, "-c", "postgres", "--", "psql", "-U", "postgres", "-d", "payments", "-At", "-c", query);
            var ids = idsText.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

            if (ids.Length == 0 || ids.Any(id => !Guid.TryParse(id, out _))) throw new DrillException("Не удалось получить ID проведённых тестовых платежей.");
            var idArray = string.Join(",", ids.Select(id => $"'{id}'"));
            var check = $"SELECT count(*) FROM unnest(ARRAY[{idArray}]::uuid[]) e(id) WHERE (SELECT count(*) FROM postings p WHERE p.payment_id=e.id)<>3 OR (SELECT count(*) FROM processed_payments p WHERE p.payment_id=e.id)<>1";
            var bad = await Kube(stop.Token, "-n", "highload", "exec", primary, "-c", "postgres", "--", "psql", "-U", "postgres", "-d", "ledger", "-At", "-c", check);

            if (bad.Trim() != "0")
                throw new DrillException($"Проводки тестовых платежей не совпадают: {bad}");

            Note($"Проверена выборка из {ids.Length} проведённых тестовых платежей: три проводки и одна отметка обработки у каждого.");
        }
    }
    catch (Exception e) when (e is not OutOfMemoryException) { Note($"Проверка после восстановления не выполнена: {e.Message}"); exit = 1; }
}

await File.WriteAllTextAsync(Path.Combine(folder, "report.md"), report.ToString(), CancellationToken.None);
Console.WriteLine($"Отчёт: {Path.Combine(folder, "report.md")}");

return exit;
