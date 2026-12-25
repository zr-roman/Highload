using Contracts;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Payments.Api.Acquiring;
using Payments.Api.Payments;
using Payments.Api.Tests.Infrastructure;

namespace Payments.Api.Tests.Payments;

/// <summary>
/// What a crash of Postgres takes from an 'authorized' that did not wait for the disk
/// (<see cref="PaymentStoreOptions.AsyncAuthorizedCommit"/>), and that it takes nothing else. In the collection of the other
/// tests of the database, though with a Postgres of its own: RecoveryHost listens to the spans of the whole process.
/// </summary>
[Collection("Postgres")]
public sealed class AuthorizedCommitTests(CrashingPostgres postgres) : IClassFixture<CrashingPostgres>, IAsyncLifetime
{
    // Older than RecoveryHost.StaleAfter: recovery takes such a payment on its first pass.
    private static readonly TimeSpan Stale = TimeSpan.FromMinutes(1);

    private readonly PostgresFixture db = postgres.Db;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await db.ResetAsync(Ct);

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    [Fact]
    public async Task Authorized_Lost_In_A_Crash_Is_Finished_By_Recovery_Without_Authorizing_Again()
    {
        var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        await postgres.HoldWalWriterAsync(Ct);

        Assert.True(await Store(asyncAuthorizedCommit: true).MarkAuthorizedAsync(id, Ct));
        Assert.Equal("authorized", await db.GetStatusAsync(id, Ct));       // a client may see it already
        await postgres.CrashAsync(Ct);

        Assert.Equal("created", await db.GetStatusAsync(id, Ct));          // the price
        Assert.Equal(1L, await db.CountPendingAsync(Ct));

        var bank = new FakeBank();
        bank.Answer(id, AcquirerOutcome.Approved);
        await using var host = await RecoveryHost.StartAsync(db, bank, new FakeTimeProvider(), cancellationToken: Ct);
        await host.WaitForPassesAsync(1);

        Assert.Equal("captured", await db.GetStatusAsync(id, Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
        Assert.Equal(1, bank.LookupsFor(id));
        Assert.Empty(bank.Unscripted);                                     // an authorization would be here
    }

    [Fact]
    public async Task Captured_Survives_A_Crash_Although_Its_Authorized_Did_Not_Wait()
    {
        var store = Store(asyncAuthorizedCommit: true);
        var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        await postgres.HoldWalWriterAsync(Ct);

        Assert.True(await store.MarkAuthorizedAsync(id, Ct));
        Assert.NotNull(await store.MarkCapturedAsync(id, fee: 3000, messageKey: "42", Ct));
        await postgres.CrashAsync(Ct);

        Assert.Equal("captured", await db.GetStatusAsync(id, Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsCaptured, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
    }

    [Fact]
    public async Task Voided_Survives_A_Crash_Although_Its_Authorized_Did_Not_Wait()
    {
        var store = Store(asyncAuthorizedCommit: true);
        var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        await postgres.HoldWalWriterAsync(Ct);

        Assert.True(await store.MarkAuthorizedAsync(id, Ct));
        Assert.True(await store.MarkVoidedAsync(id, messageKey: "42", Ct));
        await postgres.CrashAsync(Ct);

        Assert.Equal("voided", await db.GetStatusAsync(id, Ct));
        Assert.Equal(1L, await db.CountOutboxAsync(Topics.PaymentsFinalized, Ct));
        Assert.Equal(0L, await db.CountPendingAsync(Ct));
    }

    [Fact]
    public async Task Authorized_That_Waits_For_The_Disk_Survives_A_Crash()
    {
        var id = await db.InsertPaymentAsync(Stale, cancellationToken: Ct);
        await postgres.HoldWalWriterAsync(Ct);

        Assert.True(await Store(asyncAuthorizedCommit: false).MarkAuthorizedAsync(id, Ct));
        await postgres.CrashAsync(Ct);

        Assert.Equal("authorized", await db.GetStatusAsync(id, Ct));
    }

    private PaymentStore Store(bool asyncAuthorizedCommit) =>
        new(db.DataSource, Options.Create(new PaymentStoreOptions { AsyncAuthorizedCommit = asyncAuthorizedCommit }));
}
