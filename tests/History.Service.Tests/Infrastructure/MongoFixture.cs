using History.Service.History;
using DotNet.Testcontainers.Containers;
using Microsoft.Extensions.Options;
using MongoDB.Driver;
using Testcontainers.MongoDb;

namespace History.Service.Tests.Infrastructure;

/// <summary>MongoDB as on the stand: the image of docker-compose.yml, one node.</summary>
public sealed class MongoFixture : IAsyncLifetime
{
    private MongoDbContainer container = CreateContainer();

    public string ConnectionString => container.GetConnectionString();

    private static MongoDbContainer CreateContainer() => new MongoDbBuilder("mongo:8.0").Build();

    public async ValueTask InitializeAsync()
    {
        try
        {
            await container.StartAsync();
        }
        catch (ContainerNotRunningException ex) when (
            ex.Message.Contains("0.0.0.0:27017", StringComparison.Ordinal) &&
            ex.Message.Contains("Address already in use", StringComparison.Ordinal))
        {
            // Retry only the internal bind failure after the image's temporary mongod.
            Console.WriteLine("MongoDB could not bind port 27017 inside the container. Retrying once in a fresh container.");
            await container.DisposeAsync();
            container = CreateContainer();
            await container.StartAsync();
        }
    }

    public async ValueTask DisposeAsync() => await container.DisposeAsync();

    /// <summary>MongoDB stops answering, as a server that hangs: connections stay open, nothing comes back.</summary>
    public Task PauseAsync() => container.PauseAsync();

    public Task UnpauseAsync() => container.UnpauseAsync();

    /// <summary>A store on a database of its own: the tests of a class do not see each other's documents.</summary>
    public HistoryStore NewStore(out IMongoClient client, TimeSpan? socketTimeout = null)
    {
        var settings = MongoClientSettings.FromConnectionString(container.GetConnectionString());
        // The outage tests opt into a short socket timeout; ordinary writes can take longer on a busy runner.
        settings.ServerSelectionTimeout = TimeSpan.FromSeconds(2);
        settings.SocketTimeout = socketTimeout ?? TimeSpan.FromSeconds(15);
        client = new MongoClient(settings);
        return new HistoryStore(client, Options.Create(new HistoryOptions { Database = $"history_{Guid.NewGuid():N}" }));
    }
}

[CollectionDefinition("Mongo")]
public sealed class MongoCollection : ICollectionFixture<MongoFixture>;
