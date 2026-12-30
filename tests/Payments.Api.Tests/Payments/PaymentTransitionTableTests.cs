using Contracts;
using Npgsql;
using Payments.Api.Payments;
using Payments.Api.Tests.Infrastructure;

namespace Payments.Api.Tests.Payments;

/// <summary>
/// The state machine of a payment as one table: every transition of PaymentStore from every status, on a real Postgres.
/// The table is a copy of the rules, not their source: what decides is the WHERE of each statement, and a statement that
/// allows more or less than its row here fails the test. The same table for a reader is in README, "Payment statuses".
/// </summary>
/// <remarks>
/// A transition to 'authorized' or 'captured' has two statements, for one payment and for a batch, with a WHERE of their
/// own each: both are here. What the events say is checked in <see cref="PaymentStoreTests"/>.
/// </remarks>
[Collection("Postgres")]
public sealed class PaymentTransitionTableTests(PostgresFixture db) : IAsyncLifetime
{
    private const long Fee = 3_000;

    private static readonly Dictionary<Transition, Rule> Rules = new()
    {
        [Transition.Authorize] = new([PaymentStatus.Created], PaymentStatus.Authorized, Queue.InProgress, Topic: null),
        [Transition.AuthorizeBatch] = new([PaymentStatus.Created], PaymentStatus.Authorized, Queue.InProgress, Topic: null),
        [Transition.Capture] = new([PaymentStatus.Authorized], PaymentStatus.Captured, Queue.Left, Topics.PaymentsCaptured),
        [Transition.CaptureBatch] = new([PaymentStatus.Authorized], PaymentStatus.Captured, Queue.Left, Topics.PaymentsCaptured),
        [Transition.Decline] = new([PaymentStatus.Created], PaymentStatus.Declined, Queue.Left, Topics.PaymentsFinalized),

        // The bank has voided it already: nothing is owed.
        [Transition.RecordVoided] =
            new([PaymentStatus.Created, PaymentStatus.Authorized], PaymentStatus.Voided, Queue.Left, Topics.PaymentsFinalized),

        // The compensations: the void is still to be sent. A deny finds 'created' if a crash took 'authorized' back.
        [Transition.Deny] =
            new([PaymentStatus.Created, PaymentStatus.Authorized], PaymentStatus.Voided, Queue.OwesVoid, Topics.PaymentsFinalized),
        [Transition.Reverse] = new([PaymentStatus.Created], PaymentStatus.Voided, Queue.OwesVoid, Topics.PaymentsFinalized),
    };

    private readonly PaymentStore store = new(db.DataSource);

    public enum Transition
    {
        Authorize,
        AuthorizeBatch,
        Capture,
        CaptureBatch,
        Decline,
        RecordVoided,
        Deny,
        Reverse,
    }

    /// <summary>The row of the payment in pending_payments.</summary>
    private enum Queue
    {
        Left,
        InProgress,
        OwesVoid,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // Made from the enums: a new status or a new transition gets its cases, and a transition without a rule fails.
    public static TheoryData<Transition, PaymentStatus> EveryTransitionFromEveryStatus()
    {
        var cases = new TheoryData<Transition, PaymentStatus>();
        foreach (var transition in Enum.GetValues<Transition>())
            foreach (var from in Enum.GetValues<PaymentStatus>())
                cases.Add(transition, from);
        return cases;
    }

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    [Theory]
    [MemberData(nameof(EveryTransitionFromEveryStatus))]
    public async Task Payment_Moves_Only_As_The_Table_Says(Transition transition, PaymentStatus from)
    {
        var rule = Rules[transition];
        var id = await db.InsertPaymentAsync(TimeSpan.FromSeconds(1), from.ToDb(), Ct);
        var before = await RowsAsync(id);
        var updatedBefore = await UpdatedAtAsync(id);

        var moved = await ApplyAsync(transition, id);

        if (!rule.From.Contains(from))
        {
            // false tells the saga that somebody else has moved the payment on.
            Assert.False(moved);
            Assert.Equal(before, await RowsAsync(id));      // no column of either row, updated_at and fee included
            Assert.Equal(0L, await db.CountOutboxAsync(Ct));
            return;
        }

        Assert.True(moved);
        Assert.Equal(rule.To.ToDb(), await db.GetStatusAsync(id, Ct));
        Assert.True(await UpdatedAtAsync(id) > updatedBefore);     // the events take the time of the final status from it
        Assert.Equal(rule.To == PaymentStatus.Captured ? Fee : null, await db.GetFeeAsync(id, Ct));
        Assert.Equal(rule.Queue, await QueueAsync(id));
        Assert.Equal(rule.Topic is null ? 0L : 1L, await db.CountOutboxAsync(Ct));
        if (rule.Topic is not null)
            Assert.Equal(1L, await db.CountOutboxAsync(rule.Topic, Ct));
    }

    private async Task<bool> ApplyAsync(Transition transition, Guid id) => transition switch
    {
        Transition.Authorize => await store.MarkAuthorizedAsync(id, Ct),
        Transition.AuthorizeBatch => (await store.MarkAuthorizedBatchAsync([id], Ct)).Contains(id),
        Transition.Capture => await store.MarkCapturedAsync(id, Fee, "42", Ct) is not null,
        Transition.CaptureBatch => (await store.MarkCapturedBatchAsync([new Capture(id, Fee, "42")], Ct)).Contains(id),
        Transition.Decline => await store.MarkDeclinedAsync(id, "42", Ct),
        Transition.RecordVoided => await store.MarkVoidedAsync(id, "42", Ct),
        Transition.Deny => await store.MarkDeniedAsync(id, "42", Ct),
        Transition.Reverse => await store.MarkReversedAsync(id, "42", Ct),
        _ => throw new ArgumentOutOfRangeException(nameof(transition), transition, null),
    };

    // The payment and its row of the queue, every column of both, as text.
    private async Task<string> RowsAsync(Guid id)
    {
        await using var command = db.DataSource.CreateCommand(
            "SELECT concat(p::text, ' / ', q::text) FROM payments p LEFT JOIN pending_payments q ON q.id = p.id WHERE p.id = $1");
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        return (string)(await command.ExecuteScalarAsync(Ct))!;
    }

    private async Task<DateTime> UpdatedAtAsync(Guid id)
    {
        await using var command = db.DataSource.CreateCommand("SELECT updated_at FROM payments WHERE id = $1");
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        return (DateTime)(await command.ExecuteScalarAsync(Ct))!;
    }

    private async Task<Queue> QueueAsync(Guid id)
    {
        await using var command = db.DataSource.CreateCommand("SELECT bank_void_owed FROM pending_payments WHERE id = $1");
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        return await command.ExecuteScalarAsync(Ct) switch
        {
            null => Queue.Left,
            true => Queue.OwesVoid,
            _ => Queue.InProgress,
        };
    }

    private sealed record Rule(PaymentStatus[] From, PaymentStatus To, Queue Queue, string? Topic);
}
