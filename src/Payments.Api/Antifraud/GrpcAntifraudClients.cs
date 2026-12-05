using Grpc.Net.ClientFactory;
using Microsoft.Extensions.Options;

namespace Payments.Api.Antifraud;

/// <summary>Long-lived clients with separate HTTP handler pools and one shared resilience pipeline.</summary>
public sealed class GrpcAntifraudClients
{
    private readonly V1.Antifraud.AntifraudClient[] clients;
    private int next = -1;

    public GrpcAntifraudClients(IServiceProvider services, IOptions<AntifraudOptions> options, GrpcClientFactory factory)
    {
        var count = options.Value.GrpcChannelCount;
        clients = count == 1
            ? [services.GetRequiredService<V1.Antifraud.AntifraudClient>()]
            : Enumerable.Range(0, count).Select(i => factory.CreateClient<V1.Antifraud.AntifraudClient>($"antifraud-channel-{i}")).ToArray();
    }

    public V1.Antifraud.AntifraudClient Next() => clients[(int)((uint)Interlocked.Increment(ref next) % (uint)clients.Length)];
}
