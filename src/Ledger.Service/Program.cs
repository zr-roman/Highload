using Contracts;
using Ledger.Service.Consuming;
using Ledger.Service.Ledger;
using Ledger.Service.Telemetry;
using Npgsql;
using Platform;

if (args is ["--verify"])
{
    // From the environment and not from appsettings.json: the service itself has no access to the database of Payments.Api.
    var paymentsConnection = Environment.GetEnvironmentVariable("ConnectionStrings__Payments")
        ?? throw new InvalidOperationException("ConnectionStrings__Payments is required for ledger verification.");

    var ledgerConnection = Environment.GetEnvironmentVariable("ConnectionStrings__Ledger")
        ?? throw new InvalidOperationException("ConnectionStrings__Ledger is required for ledger verification.");

    // How long a captured payment may wait for its postings before it counts as lost.
    var settleSeconds = 30;
    if (Environment.GetEnvironmentVariable("Ledger__VerifySettleSeconds") is { Length: > 0 } configured
        && (!int.TryParse(configured, out settleSeconds) || settleSeconds < 0))
        throw new InvalidOperationException("Ledger__VerifySettleSeconds must be a whole number of seconds, 0 or more.");

    await using var paymentsSource = NpgsqlDataSource.Create(paymentsConnection);
    await using var ledgerSource = NpgsqlDataSource.Create(ledgerConnection);
    using var cancellation = new CancellationTokenSource();

    Console.CancelKeyPress += (_, eventArgs) =>
    {
        eventArgs.Cancel = true;
        cancellation.Cancel();
    };

    var report = await new LedgerVerification(paymentsSource, ledgerSource)
        .RunAsync(TimeSpan.FromSeconds(settleSeconds), cancellation.Token);

    Console.WriteLine($"Ledger verification: captured in Payments.Api: {report.Captured}.");
    Console.WriteLine($"Ledger verification: booked in the ledger: {report.Booked}.");
    Console.WriteLine($"Ledger verification: matched: {report.Matched}.");
    Console.WriteLine($"Ledger verification: caught up while waiting: {report.CaughtUpWhileWaiting}.");
    Console.WriteLine($"Ledger verification: missing: {report.Missing}. {string.Join(", ", report.MissingSample)}");
    Console.WriteLine($"Ledger verification: not booked, the event is rejected: {report.Rejected}. {string.Join(", ", report.RejectedSample)}");
    Console.WriteLine($"Ledger verification: not booked, the event is resolved, not an error: {report.ResolvedWithoutPostings}. {string.Join(", ", report.ResolvedSample)}");
    Console.WriteLine($"Ledger verification: mismatched: {report.Mismatched}. {string.Join("; ", report.MismatchedSample)}");
    Console.WriteLine($"Ledger verification: orphans: {report.Orphans}. {string.Join(", ", report.OrphanSample)}");
    Console.WriteLine($"Ledger verification: rejected events not sorted out: {report.UnresolvedEvents}, {report.UnreadableEvents} of them without a payment id.");
    Console.WriteLine(report.Ok ? "Ledger verification: OK." : "Ledger verification: FAILED.");

    // A non-zero exit fails the Job of Kubernetes and a script that calls this alike.
    Environment.ExitCode = report.Ok ? 0 : 1;

    return;
}

var builder = WebApplication.CreateBuilder(args);
builder.AddPlatformTelemetry("ledger-service", LedgerMetrics.MeterName);

var corsOrigins = builder.Configuration.GetSection("Cors:AllowedOrigins").Get<string[]>() ?? [];
if (corsOrigins.Length > 0)
    builder.Services.AddCors(options => options.AddDefaultPolicy(policy => policy
        .WithOrigins(corsOrigins)
        .WithMethods("GET")
        .WithHeaders("Content-Type")
        .WithExposedHeaders("Retry-After")));

var postgres = builder.Configuration.GetConnectionString("Ledger")
    ?? throw new InvalidOperationException("Connection string 'Ledger' is not configured.");

var kafka = builder.Configuration.GetConnectionString("Kafka")
    ?? throw new InvalidOperationException("Connection string 'Kafka' is not configured.");

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(postgres));
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton<LedgerQueries>();
builder.Services.AddPaymentsConsumer(builder.Configuration.GetSection("Consumer"));

builder.Services.AddHealthChecks()
    .AddCheck<PostgresHealthCheck>("postgres", tags: [HealthCheckEndpoints.ReadyTag], timeout: TimeSpan.FromSeconds(2));

var app = builder.Build();
if (corsOrigins.Length > 0)
    app.UseCors();

// From the content root, like appsettings.json. Not from AppContext.BaseDirectory: when the end-to-end tests host
// both services in one process, that is the tests' folder, and both services' schema.sql would land on one path there.
// Postgres and Kafka may be out of reach for a moment while a pod starts: see StartupRetry.
await StartupRetry.RunAsync("Database schema", ct => DatabaseSchema.ApplyAsync(
    app.Services.GetRequiredService<NpgsqlDataSource>(),
    Path.Combine(app.Environment.ContentRootPath, "Database", "schema.sql"), ct), app.Logger);
await StartupRetry.RunAsync("Kafka topic", _ => KafkaTopics.EnsureCreatedAsync(
    kafka, Topics.PaymentsCaptured, Topics.PaymentsCapturedPartitions, app.Logger), app.Logger);

// A warning and not a failed start: the books are right with any number of partitions, and Kafka keeps the events for an
// hour only, so a ledger that refuses to start loses them.
await KafkaTopics.WarnIfPartitionsDifferAsync(
    kafka, Topics.PaymentsCaptured, Topics.PaymentsCapturedPartitions, app.Logger);

// Every counter at zero from the first export on: see LedgerMetrics.StartCountersAtZero. Once the host has started:
// the OpenTelemetry SDK begins to listen to the meters with the host, and zeros recorded before that go nowhere.
app.Lifetime.ApplicationStarted.Register(app.Services.GetRequiredService<LedgerMetrics>().StartCountersAtZero);

app.MapGet("/balances/merchants/{merchantId:long}", async (long merchantId, LedgerQueries queries, CancellationToken ct) =>
    await queries.GetMerchantBalanceAsync(merchantId, ct) is { } balance
        ? Results.Ok(new { merchantId, balance })
        : Results.NotFound());

app.MapGet("/balances/platform-fees", async (LedgerQueries queries, CancellationToken ct) =>
    Results.Ok(new { balance = await queries.GetPlatformFeesAsync(ct) }));

// Heavy on a large ledger: for demos and chaos tests, not for production traffic.
app.MapGet("/invariants", async (LedgerQueries queries, CancellationToken ct) =>
    Results.Ok(await queries.CheckInvariantsAsync(ct)));

app.MapPlatformHealthChecks();

await app.RunAsync();
