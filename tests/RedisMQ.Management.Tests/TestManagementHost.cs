using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Memory;
using RedisMQ.Broker.Server;
using RedisMQ.Management;

namespace RedisMQ.Management.Tests;

internal sealed class TestManagementHost : IAsyncDisposable
{
    public const string Key = "0123456789abcdef";

    private readonly AmqpBrokerServer _broker;
    private readonly BrokerManagementServer _management;

    private TestManagementHost(
        AmqpBrokerServer broker,
        BrokerManagementServer management,
        IRouteEngine engine,
        string prefix)
    {
        _broker = broker;
        _management = management;
        Engine = engine;
        Prefix = prefix;
    }

    public IRouteEngine Engine { get; }

    public string Prefix { get; }

    public AmqpBrokerServer Broker => _broker;

    public BrokerManagementServer Management => _management;

    public static async Task<TestManagementHost> StartAsync(
        Action<BrokerManagementOptions>? configure = null,
        IRouteEngine? engine = null,
        BrokerDiagnostics? diagnostics = null)
    {
        var brokerOptions = new BrokerServerOptions
        {
            Vhosts = ["/"],
            Users = [BrokerUser.FullAccess("guest", "guest", "/")],
        };
        engine ??= new InMemoryEngine(brokerOptions.Vhosts);
        var broker = new AmqpBrokerServer(brokerOptions, engine, diagnostics: diagnostics);
        await broker.StartAsync();

        try
        {
            // Choosing a free port and binding it are two steps, so another process can
            // take the port in between. Retry with a fresh port instead of flaking.
            for (int attempt = 0; ; attempt++)
            {
                var managementOptions = new BrokerManagementOptions
                {
                    Prefix = $"http://127.0.0.1:{FreePort()}/",
                    ApiKey = Key,
                };
                configure?.Invoke(managementOptions);

                var management = new BrokerManagementServer(broker, managementOptions);
                try
                {
                    await management.StartAsync();
                }
                catch (HttpListenerException) when (attempt < 2)
                {
                    await management.DisposeAsync();
                    continue;
                }

                return new TestManagementHost(
                    broker,
                    management,
                    engine,
                    management.Prefix);
            }
        }
        catch
        {
            await broker.StopAsync();
            throw;
        }
    }

    public HttpClient CreateClient(string? apiKey = Key)
    {
        var client = new HttpClient { BaseAddress = new Uri(Prefix) };
        if (apiKey is not null)
        {
            client.DefaultRequestHeaders.Authorization =
                new AuthenticationHeaderValue("Bearer", apiKey);
        }

        return client;
    }

    public async ValueTask DisposeAsync()
    {
        await _management.DisposeAsync();
        await _broker.StopAsync();
    }

    public static StringContent Json(string json) =>
        new(json, Encoding.UTF8, "application/json");

    public static async Task<JsonDocument> ReadJsonAsync(
        HttpResponseMessage response,
        CancellationToken cancellationToken = default) =>
        JsonDocument.Parse(await response.Content.ReadAsStringAsync(cancellationToken));

    private static int FreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }
}
