using Contracts;
using History.Service.Consuming;
using History.Service.History;
using History.Service.Telemetry;
using MongoDB.Driver;
using Npgsql;
using Platform;
using Microsoft.Extensions.Options;

if (args is ["--backfill"])
{
    var postgresConnection = Environment.GetEnvironmentVariable("ConnectionStrings__Payments")
        ?? throw new InvalidOperationException("ConnectionStrings__Payments is required for history backfill.");

    var mongoConnection = Environment.GetEnvironmentVariable("ConnectionStrings__History")
        ?? throw new InvalidOperationException("ConnectionStrings__History is required for history backfill.");

    var database = Environment.GetEnvironmentVariable("History__Database") ?? "history";
    await using var postgres = NpgsqlDataSource.Create(postgresConnection);
    using var mongoClient = new MongoClient(mongoConnection);
    var history = new HistoryStore(mongoClient, Options.Create(new HistoryOptions { Database = database }));
    using var cancellation = new CancellationTokenSource();

    Console.CancelKeyPress += (_, eventArgs) =>
    {
        eventArgs.Cancel = true;
        cancellation.Cancel();
    };

    await history.EnsureIndexesAsync(cancellation.Token);
    var count = await new HistoryBackfill(postgres, history).RunAsync(cancellation.Token);

    Console.WriteLine($"History backfill completed: {count} payments processed.");

    return;
}

if (args is ["--verify"])
{
    var postgresConnection = Environment.GetEnvironmentVariable("ConnectionStrings__Payments")
        ?? throw new InvalidOperationException("ConnectionStrings__Payments is required for history verification.");

    var mongoConnection = Environment.GetEnvironmentVariable("ConnectionStrings__History")
        ?? throw new InvalidOperationException("ConnectionStrings__History is required for history verification.");

    var database = Environment.GetEnvironmentVariable("History__Database") ?? "history";

    // How long a row without a document may wait for the consumer before it counts as lost.
    var settleSeconds = int.TryParse(Environment.GetEnvironmentVariable("History__VerifySettleSeconds"), out var configured)
        ? configured
        : 30;

    await using var postgres = NpgsqlDataSource.Create(postgresConnection);
    using var mongoClient = new MongoClient(mongoConnection);
    var history = new HistoryStore(mongoClient, Options.Create(new HistoryOptions { Database = database }));
    using var cancellation = new CancellationTokenSource();

    Console.CancelKeyPress += (_, eventArgs) =>
    {
        eventArgs.Cancel = true;
        cancellation.Cancel();
    };

    var report = await new HistoryVerification(postgres, history)
        .RunAsync(TimeSpan.FromSeconds(settleSeconds), cancellation.Token);

    Console.WriteLine($"History verification: PostgreSQL final payments: {report.PostgresFinal}.");
    Console.WriteLine($"History verification: documents walked in MongoDB: {report.MongoDocuments}.");
    Console.WriteLine($"History verification: matched: {report.Matched}.");
    Console.WriteLine($"History verification: caught up while waiting: {report.CaughtUpWhileWaiting}.");
    Console.WriteLine($"History verification: finalised after the snapshot, not an error: {report.NewerThanSnapshot}.");
    Console.WriteLine($"History verification: missing: {report.Missing}. {string.Join(", ", report.MissingSample)}");
    Console.WriteLine($"History verification: mismatched: {report.Mismatched}. {string.Join("; ", report.MismatchedSample)}");
    Console.WriteLine($"History verification: orphans: {report.Orphans}. {string.Join(", ", report.OrphanSample)}");
    Console.WriteLine(report.Ok ? "History verification: OK." : "History verification: FAILED.");

    // A non-zero exit fails the Job of Kubernetes and a script that calls this alike.
    Environment.ExitCode = report.Ok ? 0 : 1;

    return;
}

var builder = WebApplication.CreateBuilder(args);
builder.AddPlatformTelemetry("history-service", HistoryMetrics.MeterName);

var mongo = builder.Configuration.GetConnectionString("History")
    ?? throw new InvalidOperationException("Connection string 'History' is not configured.");

var kafka = builder.Configuration.GetConnectionString("Kafka")
    ?? throw new InvalidOperationException("Connection string 'Kafka' is not configured.");

// One client for the process: it holds the pool of connections and watches the server.
builder.Services.AddSingleton<IMongoClient>(_ => new MongoClient(mongo));
builder.Services.Configure<HistoryOptions>(builder.Configuration.GetSection("History"));
builder.Services.Configure<ConsumerOptions>(builder.Configuration.GetSection("Consumer"));
builder.Services.AddSingleton<HistoryStore>();
builder.Services.AddSingleton<HistoryMetrics>();
builder.Services.AddHostedService<HistoryConsumer>();

builder.Services.AddHealthChecks()
    .AddCheck<MongoHealthCheck>("mongodb", tags: [HealthCheckEndpoints.ReadyTag], timeout: TimeSpan.FromSeconds(2));

var app = builder.Build();

// MongoDB and Kafka may be out of reach for a moment while a pod starts: see StartupRetry. The topics are those of
// Payments.Api; created here as well, so that the consumer does not subscribe to topics that are not there yet.
await StartupRetry.RunAsync("History indexes", ct =>
    app.Services.GetRequiredService<HistoryStore>().EnsureIndexesAsync(ct), app.Logger);

await StartupRetry.RunAsync("Kafka topics", _ => KafkaTopics.EnsureCreatedAsync(kafka,
    [(Topics.PaymentsCaptured, Topics.PaymentsCapturedPartitions), (Topics.PaymentsFinalized, Topics.PaymentsFinalizedPartitions)],
    app.Logger), app.Logger);

// Every counter at zero from the first export on: see HistoryMetrics.StartCountersAtZero.
app.Lifetime.ApplicationStarted.Register(app.Services.GetRequiredService<HistoryMetrics>().StartCountersAtZero);

app.MapPlatformHealthChecks();
app.MapHistoryEndpoints();

await app.RunAsync();
