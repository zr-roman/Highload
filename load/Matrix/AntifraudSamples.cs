using System.Text;
using System.Text.Json;

namespace Matrix;

internal static class AntifraudSamples
{
    internal static void Write(string folder, string label, DateTimeOffset from, DateTimeOffset to)
    {
        var first = (from.ToUnixTimeMilliseconds() + 999) / 1000;
        var end = to.ToUnixTimeSeconds();
        var files = Directory.GetFiles(folder, "payments-api*-limiter-*.log").Append(Path.Combine(folder, "antifraud.log"));
        var invalid = 0;
        var samples = new List<Sample>();

        foreach (var line in files.SelectMany(ReadLiveLog))
        {
            // Docker can concatenate writes from several Python workers on one line.
            var parts = line.Split("AF_SAMPLE ", StringSplitOptions.None);
            foreach (var part in parts.Skip(1))
            {
                try
                {
                    var sample = JsonSerializer.Deserialize<Sample>(part.Trim());
                    if (sample?.counts is null) { invalid++; continue; }
                    if (sample.second >= first && sample.second < end) samples.Add(sample);
                }
                catch (JsonException) { invalid++; }
            }
        }

        var diagnostics = new { first, end, invalid, samples };
        File.WriteAllText(Path.Combine(folder, $"run-{label}-antifraud.json"), JsonSerializer.Serialize(diagnostics));
        var output = new StringBuilder();

        if (invalid > 0)
            output.AppendLine(System.Globalization.CultureInfo.InvariantCulture, $"WARNING: {invalid} malformed diagnostic samples were discarded; results may be incomplete.");
        
        output.AppendLine().AppendLine(System.Globalization.CultureInfo.InvariantCulture, $"### Антифрод {label} ({end - first} полных секунд)");
        var client = samples.Where(s => s.pid == 0).ToArray();
        long Total(string key) => client.Sum(s => s.counts.GetValueOrDefault(key));

        if (client.Length == 0)
            output.AppendLine("Нет данных Payments.Api.");
        else
        {
            foreach (var path in new[] { "Request", "Recovery" })
            {
                var decided = Total(path + "Allow") + Total(path + "Deny");
                var total = decided + Total(path + "Unknown");
                var share = total == 0 ? "—" : ((double)decided / total).ToString("P2", System.Globalization.CultureInfo.InvariantCulture);
                output.AppendLine(System.Globalization.CultureInfo.InvariantCulture, $"- {path}: решений {decided} из {total} ({share}).");
            }

            var peak = client.GroupBy(s => s.second).Max(g => g.Sum(s => s.counts.GetValueOrDefault("http2")));
            output.AppendLine(System.Globalization.CultureInfo.InvariantCulture, $"- Попыток {Total("attempt")}, из них повторных {Total("retry")}, отказов breaker {Total("breakerRejected")}.");
            output.AppendLine(System.Globalization.CultureInfo.InvariantCulture, $"- DeadlineExceeded {Total("deadline")}, таймаутов pipeline {Total("pipelineTimeout")}, отмен HTTP {Total("httpCancelled")}, пик HTTP/2 соединений по снимкам {peak}.");
            output.AppendLine(System.Globalization.CultureInfo.InvariantCulture, $"- Секунд с данными клиента {client.Select(s => s.second).Distinct().Count()}.");
        }

        output.AppendLine().AppendLine("| PID | Секунд | HTTP | RPC | Завершено | Среднее, мс | Макс., мс | Макс. задержка event loop, мс |")
            .AppendLine("|---|---|---|---|---|---|---|---|");

        foreach (var worker in samples.Where(s => s.pid != 0).GroupBy(s => s.pid))
        {
            long Sum(string key) => worker.Sum(s => s.counts.GetValueOrDefault(key));
            double Max(string key) => worker.Max(s => s.counts.GetValueOrDefault(key)) / 1000d;
            var mean = Sum("finished") == 0 ? "—" : (Sum("us") / 1000d / Sum("finished")).ToString("F2", System.Globalization.CultureInfo.InvariantCulture);
            output.AppendLine(System.Globalization.CultureInfo.InvariantCulture, $"| {worker.Key} | {worker.Count()} | {Sum("http")} | {Sum("grpc")} | {Sum("finished")} | {mean} | {Max("maxUs"):F2} | {Max("lagUs"):F2} |");
        }

        if (!samples.Any(s => s.pid != 0)) output.AppendLine("Нет данных Python.");
        File.WriteAllText(Path.Combine(folder, $"run-{label}-antifraud.md"), output.ToString());
    }

    private static IEnumerable<string> ReadLiveLog(string path)
    {
        using var reader = new StreamReader(File.Open(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite));

        while (reader.ReadLine() is { } line)
            yield return line;
    }

    private sealed record Sample(long second, int pid, Dictionary<string, long> counts);
}
