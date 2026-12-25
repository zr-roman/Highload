using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Npgsql;

namespace Payments.Api.Tests.Infrastructure;

/// <summary>
/// A network between a service and Postgres that loses an answer: the statement reaches the server and is committed, and
/// the connection breaks before the client hears of it.
/// </summary>
public sealed class LossyProxy : IAsyncDisposable
{
    private readonly TcpListener listener = new(IPAddress.Loopback, 0);
    private readonly ConcurrentBag<TcpClient> clients = [];
    private readonly CancellationTokenSource stop = new();
    private readonly NpgsqlConnectionStringBuilder postgres;
    private readonly Task accepting;
    private byte[] marker = [];
    private int toLose;
    private int lost;

    /// <param name="postgres">The connection string of the server behind the proxy.</param>
    public LossyProxy(string postgres)
    {
        this.postgres = new NpgsqlConnectionStringBuilder(postgres);
        listener.Start();
        accepting = AcceptAsync();
    }

    /// <summary>The same database through the proxy, with a small pool: the server has 100 connections for all the tests.</summary>
    public string ConnectionString => new NpgsqlConnectionStringBuilder(postgres.ConnectionString)
    {
        Host = "127.0.0.1",
        Port = ((IPEndPoint)listener.LocalEndpoint).Port,
        MaxPoolSize = 10,
    }.ConnectionString;

    /// <summary>Answers lost so far.</summary>
    public int Lost => Volatile.Read(ref lost);

    /// <summary>Lose the answers to the next statements that contain this text.</summary>
    public void LoseAnswersTo(string statement, int count = 1)
    {
        marker = Encoding.UTF8.GetBytes(statement);
        Volatile.Write(ref toLose, count);
    }

    private async Task AcceptAsync()
    {
        try
        {
            while (true)
            {
                var client = await listener.AcceptTcpClientAsync(stop.Token);
                var server = new TcpClient();
                clients.Add(client);
                clients.Add(server);
                await server.ConnectAsync(postgres.Host!, postgres.Port, stop.Token);
                _ = RelayAsync(client, server);
            }
        }
        catch (Exception e) when (e is OperationCanceledException or SocketException or ObjectDisposedException)
        {
            // Stopped.
        }
    }

    private async Task RelayAsync(TcpClient client, TcpClient server)
    {
        var losing = false;

        async Task CopyAsync(NetworkStream from, NetworkStream to, bool answers)
        {
            var buffer = new byte[64 * 1024];
            int read;
            while ((read = await from.ReadAsync(buffer, stop.Token)) > 0)
            {
                // The server answers when the statement is done, with its implicit transaction: committed.
                if (answers && Volatile.Read(ref losing))
                {
                    Interlocked.Increment(ref lost);
                    return;
                }

                if (!answers && buffer.AsSpan(0, read).IndexOf(marker) >= 0 && marker.Length > 0 && Interlocked.Decrement(ref toLose) >= 0)
                    Volatile.Write(ref losing, true);

                await to.WriteAsync(buffer.AsMemory(0, read), stop.Token);
            }
        }

        try
        {
            using (client)
            using (server)
                await await Task.WhenAny(
                    CopyAsync(client.GetStream(), server.GetStream(), answers: false),
                    CopyAsync(server.GetStream(), client.GetStream(), answers: true));
        }
        catch (Exception e) when (e is OperationCanceledException or IOException or ObjectDisposedException)
        {
            // One side has gone, and the other with it.
        }
    }

    public async ValueTask DisposeAsync()
    {
        await stop.CancelAsync();
        listener.Stop();
        await accepting;
        foreach (var client in clients)
            client.Dispose();
        stop.Dispose();
    }
}
