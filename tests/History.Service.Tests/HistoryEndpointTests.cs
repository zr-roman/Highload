using System.Net;
using System.Net.Http.Json;
using System.Diagnostics.Metrics;
using Contracts;
using History.Service.History;
using History.Service.Telemetry;
using History.Service.Tests.Infrastructure;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Driver;

namespace History.Service.Tests;

[Collection("Mongo")]
public sealed class HistoryEndpointTests(MongoFixture mongo) : IAsyncLifetime
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private readonly HttpClient http = new();
    private WebApplication app = null!;
    private HistoryStore store = null!;
    private IMongoClient client = null!;

    public async ValueTask InitializeAsync()
    {
        store = mongo.NewStore(out client, TimeSpan.FromSeconds(2));
        await store.EnsureIndexesAsync(Ct);
        var builder = WebApplication.CreateBuilder();
        builder.Services.AddSingleton(store);
        builder.Services.AddMetrics();
        builder.Services.AddSingleton<HistoryMetrics>();
        app = builder.Build();
        app.MapHistoryEndpoints();
        app.Urls.Add("http://127.0.0.1:0");
        await app.StartAsync(Ct);
        http.BaseAddress = new Uri(app.Urls.Single());
    }

    public async ValueTask DisposeAsync()
    {
        http.Dispose();
        await app.DisposeAsync();
        client.Dispose();
    }

    [Fact]
    public async Task Pages_Respect_Filters_And_Return_An_Empty_List_For_Another_Merchant()
    {
        var time = DateTimeOffset.UnixEpoch.AddDays(1);
        var first = new PaymentDocument(Guid.NewGuid(), 42, 100, 2, "RUB", "captured", time, time);
        var second = first with { PaymentId = Guid.NewGuid(), CreatedAt = time.AddSeconds(-1) };
        await store.WriteAsync([first, second,
            first with { PaymentId = Guid.NewGuid(), Status = "voided", Fee = null },
            first with { PaymentId = Guid.NewGuid(), CreatedAt = time.AddDays(1) }], Ct);

        const string path = "/merchants/42/payments?limit=1&status=captured&from=1970-01-01&to=1970-01-03";
        var page = await http.GetFromJsonAsync<PaymentPage>(path, Ct);
        Assert.Equal(first.PaymentId, Assert.Single(page!.Items).Id);
        Assert.NotNull(page.NextCursor);
        var last = await http.GetFromJsonAsync<PaymentPage>($"{path}&cursor={page.NextCursor}", Ct);
        Assert.Equal(second.PaymentId, Assert.Single(last!.Items).Id);
        Assert.Null(last.NextCursor);
        var empty = await http.GetFromJsonAsync<PaymentPage>("/merchants/7/payments", Ct);
        Assert.Empty(empty!.Items);
        Assert.Null(empty.NextCursor);
    }

    [Fact]
    public async Task Successful_Read_Records_Request_Duration_And_Page_Size()
    {
        var measurements = new List<(string Name, double Value, string? Outcome)>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == HistoryMetrics.MeterName)
                meterListener.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
            measurements.Add((instrument.Name, value, tags.ToArray().FirstOrDefault(tag => tag.Key == "outcome").Value as string)));
        listener.SetMeasurementEventCallback<int>((instrument, value, tags, _) =>
            measurements.Add((instrument.Name, value, null)));
        listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) =>
            measurements.Add((instrument.Name, value, tags.ToArray().FirstOrDefault(tag => tag.Key == "outcome").Value as string)));
        listener.Start();

        using var response = await http.GetAsync("/merchants/42/payments", Ct);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Contains(measurements, m => m.Name == "history.read.requests" && m.Value == 1 && m.Outcome == "success");
        Assert.Contains(measurements, m => m.Name == "history.read.duration" && m.Value >= 0 && m.Outcome == "success");
        Assert.Contains(measurements, m => m.Name == "history.read.page.size" && m.Value == 0);
    }

    [Theory]
    [InlineData("0/payments", "merchantId")]
    [InlineData("42/payments?limit=101", "limit")]
    [InlineData("42/payments?status=unknown", "status")]
    [InlineData("42/payments?from=2026-01-02&to=2026-01-01", "to")]
    [InlineData("42/payments?cursor=bad", "cursor")]
    [InlineData("42/payments?cursor=f_________8AAAAAAAAAAAAAAAAAAAAA", "cursor")]
    public async Task Invalid_Query_Returns_Field_Error(string path, string field)
    {
        using var response = await http.GetAsync("/merchants/" + path, Ct);
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        var problem = await response.Content.ReadFromJsonAsync<ValidationProblemDetails>(Ct);
        Assert.Contains(field, problem!.Errors.Keys);
    }

    [Fact]
    public async Task Unavailable_Mongo_Returns_503()
    {
        await mongo.PauseAsync();
        try
        {
            using var response = await http.GetAsync("/merchants/42/payments", Ct);
            Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        }
        finally
        {
            await mongo.UnpauseAsync();
        }
    }
}
