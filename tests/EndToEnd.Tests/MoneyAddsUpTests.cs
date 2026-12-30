using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Contracts;
using EndToEnd.Tests.Infrastructure;
using Ledger.Service.Ledger;
using Npgsql;
using Payments.Api.Payments;
using Payments.Api.Tests.Infrastructure;

namespace EndToEnd.Tests;

/// <summary>
/// The README's guarantees, checked through the whole platform under concurrent load: no payment is charged twice,
/// no captured payment is lost or booked twice on its way through the outbox and Kafka, every declined or voided
/// payment has its one PaymentFinalized, and the money in Payments.Api and in Ledger.Service adds up. Also when the ledger stops in the middle of the load,
/// when it reads again the payments it has already booked, and when one merchant gets most of the payments.
/// </summary>
/// <remarks>
/// The tests share one platform and leave their payments in it, so the checks cover everything in the databases
/// and hold whichever tests ran before.
/// </remarks>
[Collection("Platform")]
public sealed class MoneyAddsUpTests(PlatformFixture platform, ITestOutputHelper output)
{
    private const int Merchants = 50;
    private const int HotMerchant = 1;
    private const int DuplicatedOrders = 20;
    private const int CopiesOfDuplicate = 5;
    private const int Concurrency = 16;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Invariants_Response_Includes_Posting_Count_Check()
    {
        var json = await platform.Ledger.GetFromJsonAsync<JsonElement>("/invariants", Ct);
        Assert.True(json.GetProperty("incorrectPostingCounts").GetInt64() >= 0);
    }

    [Fact]
    public async Task Money_Adds_Up_Across_Services_Under_Concurrent_Load()
    {
        var orders = NewOrders(new Random(2026), singles: 2000);   // the same merchants and amounts on every run

        var answers = await PayAllAsync(orders);

        await AssertNoDoubleChargeAsync(orders, answers);
        var captured = await AssertMoneyAddsUpAsync();

        output.WriteLine($"{answers.Count} requests, {orders.Count} payments, {captured} captured and booked by the ledger");
    }

    [Fact]
    public async Task Money_Adds_Up_When_One_Merchant_Gets_Most_Payments()
    {
        // 90% of the orders go to one merchant, a large one (PlatformFixture). Its payments are spread over the partitions,
        // and the writer of each partition books them to the merchant's sub-account of that partition.
        var orders = NewOrders(new Random(2029), singles: 2000, hotShare: 0.9);

        // The load is skewed indeed: if the share got lost on the way, the test would check an even load and pass.
        // Counted on the orders, not on captured payments: those of the other tests are in the same databases.
        var hotOrders = orders.Count(order => order.MerchantId == HotMerchant);
        Assert.InRange((double)hotOrders / orders.Count, 0.85, 0.95);

        var answers = await PayAllAsync(orders);

        await AssertNoDoubleChargeAsync(orders, answers);
        var captured = await AssertMoneyAddsUpAsync();

        // Spread indeed: the hot merchant has a sub-account in every partition, so its eight keys found eight partitions
        // (Topics.PaymentsCapturedKey). The other merchants keep one: all their payments come from one partition.
        Assert.Equal(Topics.PaymentsCapturedPartitions, await ScalarAsync(platform.LedgerDb,
            $"SELECT count(*) FROM accounts WHERE id LIKE 'merchant:{HotMerchant}:p%'"));
        Assert.Equal(1, await ScalarAsync(platform.LedgerDb, $"""
            SELECT max(n) FROM (
                SELECT count(*) AS n FROM accounts
                WHERE id LIKE 'merchant:%' AND id NOT LIKE 'merchant:{HotMerchant}:%'
                GROUP BY split_part(id, ':', 2)) AS sub_accounts
            """));

        // The hot merchant on its own, through the ledger's API: what the merchant sees, the sum of its sub-accounts.
        var balance = await platform.Ledger.GetFromJsonAsync<MerchantBalance>($"/balances/merchants/{HotMerchant}", Ct);
        Assert.NotNull(balance);
        Assert.Equal(await OwedToMerchantAsync(HotMerchant), balance.Balance);

        output.WriteLine($"{answers.Count} requests, {orders.Count} payments, {hotOrders} of them to merchant {HotMerchant}, " +
            $"{captured} captured and booked by the ledger; its balance {balance.Balance}");
    }

    [Fact]
    public async Task Money_Adds_Up_When_The_Ledger_Restarts_Under_Load()
    {
        var random = new Random(2027);
        var orders = NewOrders(random, singles: 2000);
        var ordersWhileDown = NewOrders(random, singles: 300);
        var bookedBefore = await BookedAsync();

        // 1. The load runs in the background, and the ledger books a part of it. The wait also ends when the load
        //    is over: if it failed, awaiting it below shows why.
        var load = PayAllAsync(orders);
        await Eventually.WaitUntilAsync(
            async () => load.IsCompleted || await BookedAsync() >= bookedBefore + 300,
            timeout: TimeSpan.FromSeconds(30));

        // 2. The ledger stops in the middle of the load: the batches it has read but not written are dropped.
        await platform.StopLedgerAsync();
        IReadOnlyCollection<Answer> answersWhileDown;
        try
        {
            // 3. Payments.Api goes on accepting payments, and their events wait in Kafka. The load may be over by now:
            //    a stop takes as long as it takes. So the test sends more payments itself, and these surely arrive
            //    while the ledger is down.
            answersWhileDown = await PayAllAsync(ordersWhileDown);
        }
        finally
        {
            // 4. A new instance joins the group and goes on from the committed offsets,
            //    so it reads again the batches the old one had read but not written.
            platform.StartLedger();
        }

        // 5. The same checks as without the restart, over both loads.
        var answers = await load;
        await AssertNoDoubleChargeAsync([.. orders, .. ordersWhileDown], [.. answers, .. answersWhileDown]);
        var captured = await AssertMoneyAddsUpAsync();

        output.WriteLine($"{captured} captured and booked by the ledger, {ordersWhileDown.Count} orders sent while it was down");
    }

    [Fact]
    public async Task Payment_Deleted_From_The_Ledger_Is_Named_By_The_Verification()
    {
        await PayAllAsync(NewOrders(new Random(2030), singles: 100));
        await AssertMoneyAddsUpAsync();

        // Lost the way Kafka loses it when the ledger lags for longer than the retention: no trace of it in the ledger.
        // The rows are put back afterwards: the other tests share this ledger.
        await using var pick = platform.LedgerDb.CreateCommand("SELECT payment_id FROM processed_payments LIMIT 1");
        var lost = (Guid)(await pick.ExecuteScalarAsync(Ct))!;

        await LedgerAsync($"""
            CREATE TABLE lost_postings AS SELECT payment_id, account_id, amount FROM postings WHERE payment_id = '{lost}';
            DELETE FROM postings WHERE payment_id = '{lost}';
            DELETE FROM processed_payments WHERE payment_id = '{lost}';
            """);

        try
        {
            var report = await new LedgerVerification(platform.PaymentsDb, platform.LedgerDb).RunAsync(TimeSpan.Zero, Ct);

            Assert.False(report.Ok);
            Assert.Equal(1, report.Missing);
            Assert.Equal([lost.ToString()], report.MissingSample);
            Assert.Equal(0, report.Mismatched + report.Orphans);
        }
        finally
        {
            await LedgerAsync($"""
                INSERT INTO postings (payment_id, account_id, amount) SELECT payment_id, account_id, amount FROM lost_postings;
                INSERT INTO processed_payments (payment_id) VALUES ('{lost}');
                DROP TABLE lost_postings;
                """);
        }

        await AssertMoneyAddsUpAsync();
    }

    [Fact]
    public async Task Ledger_Books_Nothing_Twice_When_Its_Offset_Commits_Are_Lost()
    {
        // 1. Payments the ledger has booked. The load is not the point here, so there are fewer of them.
        var orders = NewOrders(new Random(2028), singles: 500);
        await AssertNoDoubleChargeAsync(orders, await PayAllAsync(orders));
        var captured = await AssertMoneyAddsUpAsync();
        var postings = await PostingsAsync();
        var balances = await AccountsAsync();

        // 2. The failure the ledger is built for: a batch is in its database, but the batch's offsets never reached Kafka,
        //    so after a restart the batch is read again. A test cannot crash the ledger at that very point, so it stops
        //    the ledger and takes its commits back. All of them: the worst case, every payment in the topic is read again.
        await platform.StopLedgerAsync();
        long reread;
        try
        {
            await platform.RewindLedgerAsync();
            reread = await platform.LedgerLagAsync();
        }
        finally
        {
            platform.StartLedger();
        }

        // 3. The ledger reads the whole topic again, and processed_payments skips every payment in it:
        //    not one posting is added, not one balance changes.
        Assert.True(reread >= captured, $"{reread} messages to read again for {captured} captured payments");
        await AssertMoneyAddsUpAsync();
        Assert.Equal(postings, await PostingsAsync());
        Assert.Equal(balances, await AccountsAsync());

        output.WriteLine($"The ledger read {reread} messages again, all of them already booked: no posting or balance changed");
    }

    /// <summary>
    /// Sends the orders, 16 at a time. The copies of a duplicated order are sent all at once,
    /// the way a client retries when its first request seems to hang.
    /// </summary>
    private async Task<IReadOnlyCollection<Answer>> PayAllAsync(IReadOnlyCollection<Order> orders)
    {
        var answers = new ConcurrentBag<Answer>();
        var parallel = new ParallelOptions { MaxDegreeOfParallelism = Concurrency, CancellationToken = Ct };
        await Parallel.ForEachAsync(orders, parallel, async (order, ct) =>
        {
            foreach (var answer in await Task.WhenAll(Enumerable.Range(0, order.Copies).Select(_ => PayAsync(order, ct))))
                answers.Add(answer);
        });
        return answers;
    }

    /// <summary>No double charge: every order, however many copies, is one payment.</summary>
    private async Task AssertNoDoubleChargeAsync(IReadOnlyCollection<Order> orders, IReadOnlyCollection<Answer> answers)
    {
        foreach (var copies in answers.GroupBy(a => a.Order.Key))
        {
            Assert.Single(copies.Select(a => a.Payment.Id).Distinct());
            Assert.Single(copies, a => a.Status == HttpStatusCode.Created);   // the copy that won; the rest are replays
        }

        var keys = orders.Select(o => o.Key).ToArray();
        Assert.Equal(keys.Length, await PaymentsWithKeysAsync(keys));
    }

    /// <summary>
    /// Waits until the asynchronous part has caught up, then checks that no captured payment was lost or booked twice
    /// on the way and that the money adds up across the services. Returns the number of captured payments.
    /// </summary>
    private async Task<long> AssertMoneyAddsUpAsync()
    {
        // 1. Caught up: the outbox is empty, so every event is in Kafka, and after that the ledger has committed
        //    everything in Kafka; it commits a batch only after writing it. In this order: the other way round,
        //    the relay could still publish the last events in between.
        await Eventually.WaitUntilAsync(
            async () => await ScalarAsync(platform.PaymentsDb, "SELECT count(*) FROM outbox") == 0
                && await platform.LedgerLagAsync() == 0,
            timeout: TimeSpan.FromSeconds(60));

        // 2. Nothing is lost on the way: the ledger has every captured payment, and no payment is left unfinished.
        //    A voided payment, denied by the antifraud after the bank, has no event: the ledger never hears of it.
        var captured = await CapturedAsync();
        Assert.Equal(captured, await BookedAsync());
        Assert.Equal(0, await ScalarAsync(platform.PaymentsDb, "SELECT count(*) FROM payments WHERE status IN ('created', 'authorized')"));
        Assert.Equal(0, await ScalarAsync(platform.PaymentsDb, "SELECT count(*) FROM pending_payments"));

        // 3. The history hears of every declined and voided payment, once, with the status the row has: one
        //    PaymentFinalized each; of the captured ones it hears through payments.captured, checked in 1. Once here
        //    because nothing in these tests stops the relay between its publish and its delete; delivery itself is at
        //    least once, and the history writes a payment by its id.
        var finalized = await platform.FinalizedEventsAsync();
        var notCaptured = await NotCapturedStatusesAsync();
        Assert.Equal(notCaptured.Count, finalized.Count);
        Assert.Equal(notCaptured, new SortedDictionary<Guid, string>(finalized.ToDictionary(e => e.PaymentId, e => e.Status)));

        // 4. Money adds up across the services: what Payments.Api captured is what the ledger booked, once.
        //    The ledger keeps a merchant's money in sub-accounts, merchant:{id}:p{partition}: they are added up by merchant.
        var owedToMerchants = await BalancesAsync(platform.PaymentsDb, """
            SELECT 'merchant:' || merchant_id, sum(amount - fee)::bigint
            FROM payments WHERE status = 'captured' GROUP BY merchant_id
            """);
        var merchantAccounts = await BalancesAsync(platform.LedgerDb, """
            SELECT 'merchant:' || split_part(id, ':', 2), sum(balance)::bigint
            FROM accounts WHERE id LIKE 'merchant:%' GROUP BY split_part(id, ':', 2)
            """);
        Assert.Equal(owedToMerchants, merchantAccounts);

        Assert.Equal(
            await ScalarAsync(platform.PaymentsDb, "SELECT coalesce(sum(fee), 0)::bigint FROM payments WHERE status = 'captured'"),
            await ScalarAsync(platform.LedgerDb, "SELECT coalesce(sum(balance), 0)::bigint FROM accounts WHERE id LIKE 'fee:%'"));
        Assert.Equal(
            -(await ScalarAsync(platform.PaymentsDb, "SELECT coalesce(sum(amount), 0)::bigint FROM payments WHERE status = 'captured'")),
            await ScalarAsync(platform.LedgerDb, "SELECT coalesce(sum(balance), 0)::bigint FROM accounts WHERE id LIKE 'clearing:%'"));

        // 5. And the ledger's own invariants: the check the load ladder prints after every step.
        var json = await platform.Ledger.GetFromJsonAsync<JsonElement>("/invariants", Ct);
        Assert.Equal(0, json.GetProperty("incorrectPostingCounts").GetInt64());
        var invariants = json.Deserialize<LedgerInvariants>(JsonSerializerOptions.Web);
        Assert.NotNull(invariants);
        Assert.True(invariants.Ok, invariants.ToString());
        Assert.Equal(captured, invariants.Payments);

        // 6. The same payment by payment: totals agree even when two payments have swapped their amounts.
        var verification = await new LedgerVerification(platform.PaymentsDb, platform.LedgerDb).RunAsync(TimeSpan.Zero, Ct);
        Assert.True(verification.Ok, verification.ToString());
        Assert.Equal(captured, verification.Matched);

        return captured;
    }

    private async Task<Answer> PayAsync(Order order, CancellationToken cancellationToken)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, "/payments")
        {
            Content = JsonContent.Create(new CreatePaymentRequest(order.MerchantId, order.Amount, "RUB")),
        };
        request.Headers.Add("Idempotency-Key", order.Key);

        using var response = await platform.Payments.SendAsync(request, cancellationToken);
        if (!response.IsSuccessStatusCode)
        {
            var problem = await response.Content.ReadAsStringAsync(cancellationToken);
            throw new InvalidOperationException($"POST /payments answered {(int)response.StatusCode}: {problem}");
        }

        var payment = await response.Content.ReadFromJsonAsync<PaymentResponse>(cancellationToken);
        return new Answer(order, response.StatusCode, payment!);
    }

    /// <summary>The status of every declined or voided payment, by id.</summary>
    private async Task<SortedDictionary<Guid, string>> NotCapturedStatusesAsync()
    {
        var statuses = new SortedDictionary<Guid, string>();

        await using var command = platform.PaymentsDb.CreateCommand(
            "SELECT id, status FROM payments WHERE status IN ('declined', 'voided')");
        await using var reader = await command.ExecuteReaderAsync(Ct);

        while (await reader.ReadAsync(Ct))
            statuses.Add(reader.GetGuid(0), reader.GetString(1));

        return statuses;
    }

    private async Task LedgerAsync(string sql)
    {
        await using var command = platform.LedgerDb.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(CancellationToken.None);
    }

    private Task<long> CapturedAsync() =>
        ScalarAsync(platform.PaymentsDb, "SELECT count(*) FROM payments WHERE status = 'captured'");

    /// <summary>Payments the ledger has booked.</summary>
    private Task<long> BookedAsync() =>
        ScalarAsync(platform.LedgerDb, "SELECT count(*) FROM processed_payments");

    private Task<long> PostingsAsync() =>
        ScalarAsync(platform.LedgerDb, "SELECT count(*) FROM postings");

    private Task<SortedDictionary<string, long>> AccountsAsync() =>
        BalancesAsync(platform.LedgerDb, "SELECT id, balance FROM accounts");

    /// <summary>What the ledger owes a merchant for its captured payments: <c>amount − fee</c> of each.</summary>
    private async Task<long> OwedToMerchantAsync(long merchantId)
    {
        await using var command = platform.PaymentsDb.CreateCommand(
            "SELECT coalesce(sum(amount - fee), 0)::bigint FROM payments WHERE status = 'captured' AND merchant_id = $1");
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = merchantId });
        return (long)(await command.ExecuteScalarAsync(Ct))!;
    }

    private async Task<long> PaymentsWithKeysAsync(string[] keys)
    {
        await using var command = platform.PaymentsDb.CreateCommand("SELECT count(*) FROM payments WHERE idempotency_key = ANY($1)");
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = keys });
        return (long)(await command.ExecuteScalarAsync(Ct))!;
    }

    private static async Task<long> ScalarAsync(NpgsqlDataSource database, string sql)
    {
        await using var command = database.CreateCommand(sql);
        return (long)(await command.ExecuteScalarAsync(Ct))!;
    }

    private static async Task<SortedDictionary<string, long>> BalancesAsync(NpgsqlDataSource database, string sql)
    {
        var balances = new SortedDictionary<string, long>(StringComparer.Ordinal);

        await using var command = database.CreateCommand(sql);
        await using var reader = await command.ExecuteReaderAsync(Ct);

        while (await reader.ReadAsync(Ct))
            balances.Add(reader.GetString(0), reader.GetInt64(1));

        return balances;
    }

    /// <summary>
    /// The orders of a test, shuffled: single ones, and 20 more that the client sends five times each.
    /// <paramref name="hotShare"/> of them go to <see cref="HotMerchant"/> and the rest to the other merchants equally;
    /// without it, all merchants are equal.
    /// </summary>
    private static List<Order> NewOrders(Random random, int singles, double hotShare = 0) =>
        Enumerable.Range(0, singles).Select(_ => NewOrder(random, copies: 1, hotShare))
            .Concat(Enumerable.Range(0, DuplicatedOrders).Select(_ => NewOrder(random, copies: CopiesOfDuplicate, hotShare)))
            .OrderBy(_ => random.Next())
            .ToList();

    private static Order NewOrder(Random random, int copies, double hotShare) =>
        new(Guid.NewGuid().ToString(), MerchantId: PickMerchant(random, hotShare), Amount: 1_000 + random.Next(99_001), copies);

    // Without a hot merchant: one draw, as before, so the other tests keep the orders their seeds have always given.
    // With one: the others are drawn from 1 to Merchants - 1, and those at or above the hot merchant move up by one,
    // which skips it without a second draw.
    private static int PickMerchant(Random random, double hotShare)
    {
        if (hotShare == 0)
            return 1 + random.Next(Merchants);

        if (random.NextDouble() < hotShare)
            return HotMerchant;

        var other = 1 + random.Next(Merchants - 1);

        return other >= HotMerchant ? other + 1 : other;
    }

    /// <summary>One payment a client wants made: a key, a body, and how many times the client sends it.</summary>
    private sealed record Order(string Key, long MerchantId, long Amount, int Copies);

    /// <summary>What the client got back for one copy of an order.</summary>
    private sealed record Answer(Order Order, HttpStatusCode Status, PaymentResponse Payment);

    /// <summary>The answer of <c>GET /balances/merchants/{id}</c>.</summary>
    private sealed record MerchantBalance(long MerchantId, long Balance);
}
