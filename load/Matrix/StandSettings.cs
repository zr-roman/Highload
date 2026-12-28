using System.Globalization;
﻿using System.Text.Json;
using Npgsql;

namespace Matrix;

/// <summary>
/// The stand as the services see it, from their appsettings.json: the matrix watches the same Postgres and Kafka
/// and holds the hot merchant against the same limit.
/// </summary>
public sealed record StandSettings(
    string PaymentsDatabase, string LedgerDatabase, string Kafka, string Redis, string LedgerGroup, int TokensPerSecond, int Burst,
    TimeSpan StaleAfter)
{
    /// <summary>The limit the hot merchant is held against: the default one, or its own quota (--hot-quota).</summary>
    public int HotTokensPerSecond { get; init; } = TokensPerSecond;

    public int HotBurst { get; init; } = Burst;

    /// <summary>Whether Payments.Api inserts the payments of a few milliseconds with one statement.</summary>
    public bool BatchesInserts { get; init; }

    /// <summary>Whether Payments.Api writes the transitions of several payments with one statement.</summary>
    public bool BatchesTransitions { get; init; }

    /// <summary>Whether Payments.Api commits 'authorized' without waiting for the disk.</summary>
    public bool AsyncAuthorized { get; init; }

    /// <summary>Whether the events carry the traces of their payments through Kafka to the ledger.</summary>
    public bool TracesEvents { get; init; }

    /// <summary>How long the relay of the outbox waits after a batch it has published; 0, as OutboxOptions has it, if not set.</summary>
    public int RelayPauseMs { get; init; }

    public static StandSettings Read(string repository)
    {
        var paymentsApi = ReadAppSettings(repository, "Payments.Api");
        var ledger = ReadAppSettings(repository, "Ledger.Service");
        var connections = paymentsApi.GetProperty("ConnectionStrings");
        var limit = paymentsApi.GetProperty("RateLimiting").GetProperty("Merchant");

        return new StandSettings(
            PaymentsDatabase: connections.GetProperty("Payments").GetString()!,
            LedgerDatabase: ledger.GetProperty("ConnectionStrings").GetProperty("Ledger").GetString()!,
            Kafka: connections.GetProperty(nameof(Kafka)).GetString()!,
            Redis: connections.GetProperty(nameof(Redis)).GetString()!,
            LedgerGroup: ledger.GetProperty("Consumer").GetProperty("GroupId").GetString()!,
            TokensPerSecond: limit.GetProperty(nameof(TokensPerSecond)).GetInt32(),
            Burst: limit.GetProperty(nameof(Burst)).GetInt32(),
            // Recovery takes a payment once it is this old: a payment finished later than that after it went through recovery.
            StaleAfter: TimeSpan.Parse(paymentsApi.GetProperty("Recovery").GetProperty(nameof(StaleAfter)).GetString()!, System.Globalization.CultureInfo.InvariantCulture))
        {
            BatchesInserts = paymentsApi.GetProperty("InsertBatching").GetProperty("Enabled").GetBoolean(),
            BatchesTransitions = paymentsApi.GetProperty("TransitionBatching").GetProperty("Enabled").GetBoolean(),
            AsyncAuthorized = paymentsApi.GetProperty("PaymentStore").GetProperty("AsyncAuthorizedCommit").GetBoolean(),
            TracesEvents = paymentsApi.GetProperty("PaymentStore").GetProperty("TraceEvents").GetBoolean(),
            RelayPauseMs = paymentsApi.GetProperty("Outbox").TryGetProperty("BusyDelayMs", out var pause) ? pause.GetInt32() : 0,
        };
    }

    /// <summary>Connections to Postgres of one instance of Payments.Api.</summary>
    public int PoolSize => new NpgsqlConnectionStringBuilder(PaymentsDatabase).MaxPoolSize;

    /// <summary>Whether Payments.Api resets the connections of its pool, as its connection string has it.</summary>
    public bool ResetsOnClose => !new NpgsqlConnectionStringBuilder(PaymentsDatabase).NoResetOnClose;

    /// <summary>
    /// <see cref="PaymentsDatabase"/> with DISCARD ALL or without it (--reset-on-close). Npgsql sends one before the first
    /// command on every connection taken from the pool again, and a service that opens a connection per statement pays for
    /// two commits instead of one. The price of going without: the state of a session, such as a SET, outlives its user.
    /// </summary>
    public string PaymentsDatabaseWith(bool resetOnClose) =>
        new NpgsqlConnectionStringBuilder(PaymentsDatabase) { NoResetOnClose = !resetOnClose }.ConnectionString;

    /// <summary>The port of Kafka: its bootstrap server is host:port.</summary>
    public int KafkaPort => int.Parse(Kafka[(Kafka.LastIndexOf(':') + 1)..], CultureInfo.InvariantCulture);

    /// <summary>Host and port of Redis: its connection string starts with them, and the options follow after commas.</summary>
    public (string Host, int Port) RedisEndpoint
    {
        get
        {
            var endpoint = Redis.Split(',')[0];
            var colon = endpoint.LastIndexOf(':');
            return (endpoint[..colon], int.Parse(endpoint[(colon + 1)..], CultureInfo.InvariantCulture));
        }
    }

    private static JsonElement ReadAppSettings(string repository, string project)
    {
        // appsettings.json has comments, which plain JSON does not allow.
        using var document = JsonDocument.Parse(
            File.ReadAllText(Path.Combine(repository, "src", project, "appsettings.json")),
            new JsonDocumentOptions { CommentHandling = JsonCommentHandling.Skip, AllowTrailingCommas = true });

        return document.RootElement.Clone();
    }
}
