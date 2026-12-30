using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RedisMQ.Broker.Memory;
using RedisMQ.Broker.Server;
using RedisMQ.Broker.Transport;
using RedisMQ.Management;
using RedisMQ.Redis;
using Xunit;

namespace RedisMQ.Hosting.Tests;

public sealed class HostingLifecycleTests
{
    private static IHost BuildHost(params (string Key, string Value)[] settings)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.Sources.Clear();
        // Later entries win; callers override MemoryBroker() values by appending keys.
        Dictionary<string, string?> values = [];
        foreach (var (key, value) in settings)
        {
            values[key] = value;
        }

        builder.Configuration.AddInMemoryCollection(values);
        builder.Services.AddRedisMQBroker(builder.Configuration);
        return builder.Build();
    }

    private static (string, string)[] MemoryBroker(int port = 0) =>
    [
        ("RedisMQ:Broker:Port", port.ToString()),
        ("RedisMQ:Broker:Vhosts:0", "/"),
        ("RedisMQ:Broker:Users:0:Name", "guest"),
        ("RedisMQ:Broker:Users:0:Password", "guest"),
        ("RedisMQ:Broker:Users:0:Permissions:0:Vhost", "/"),
        ("RedisMQ:Broker:Users:0:Permissions:0:Configure", ".*"),
        ("RedisMQ:Broker:Users:0:Permissions:0:Write", ".*"),
        ("RedisMQ:Broker:Users:0:Permissions:0:Read", ".*"),
        ("RedisMQ:Redis:ConnectionString", ""),
    ];

    private const string ManagementKey = "0123456789abcdef";

    private static IHost BuildHostWithManagement(int port, string apiKey = ManagementKey)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.Sources.Clear();
        var values = MemoryBroker()
            .ToDictionary(pair => pair.Item1, pair => (string?)pair.Item2);
        values["RedisMQ:Management:Prefix"] = $"http://127.0.0.1:{port}/";
        values["RedisMQ:Management:ApiKey"] = apiKey;
        builder.Configuration.AddInMemoryCollection(values);
        builder.Services.AddRedisMQBroker(builder.Configuration);
        builder.Services.AddRedisMQManagement(builder.Configuration);
        return builder.Build();
    }

    [Fact]
    public async Task AddRedisMQManagement_starts_with_the_host_and_answers_health()
    {
        var port = FreePort();
        using var host = BuildHostWithManagement(port);

        await host.StartAsync(TestContext.Current.CancellationToken);
        var management =
            host.Services.GetRequiredService<BrokerManagementServer>();
        Assert.Equal($"http://127.0.0.1:{port}/", management.Prefix);

        using var client = new HttpClient { BaseAddress = new Uri(management.Prefix) };
        client.DefaultRequestHeaders.Authorization =
            new AuthenticationHeaderValue("Bearer", ManagementKey);
        using var response =
            await client.GetAsync("v1/health", TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);

        await host.StopAsync(TestContext.Current.CancellationToken);
        Assert.False(CanConnect(port));
    }

    [Fact]
    public async Task Invalid_management_key_fails_startup()
    {
        using var host = BuildHostWithManagement(FreePort(), apiKey: "short");

        await Assert.ThrowsAsync<BrokerConfigurationException>(
            () => host.StartAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public void Registering_management_twice_does_not_duplicate_services()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.Sources.Clear();
        var values = MemoryBroker()
            .ToDictionary(pair => pair.Item1, pair => (string?)pair.Item2);
        values["RedisMQ:Management:ApiKey"] = ManagementKey;
        builder.Configuration.AddInMemoryCollection(values);
        builder.Services.AddRedisMQBroker(builder.Configuration);
        builder.Services.AddRedisMQManagement(builder.Configuration);
        builder.Services.AddRedisMQManagement(builder.Configuration);

        Assert.Single(
            builder.Services,
            descriptor => descriptor.ServiceType == typeof(BrokerManagementServer));
        Assert.Equal(
            2,
            builder.Services.Count(descriptor => descriptor.ServiceType == typeof(IHostedService)));
    }

    [Fact]
    public async Task AddRedisMQBroker_registers_and_starts_a_memory_broker()
    {
        using var host = BuildHost(MemoryBroker());
        await host.StartAsync(TestContext.Current.CancellationToken);

        var server = host.Services.GetRequiredService<AmqpBrokerServer>();
        Assert.True(server.GetHealth().Live);
        Assert.True(server.GetHealth().Ready);
        Assert.IsType<InMemoryEngine>(host.Services.GetRequiredService<IRouteEngine>());

        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Hosted_service_stops_the_broker_and_releases_its_port()
    {
        var port = FreePort();
        using var host = BuildHost(MemoryBroker(port));
        await host.StartAsync(TestContext.Current.CancellationToken);
        Assert.True(CanConnect(port));

        await host.StopAsync(TestContext.Current.CancellationToken);
        var server = host.Services.GetRequiredService<AmqpBrokerServer>();
        Assert.False(server.GetHealth().Live);
        Assert.False(CanConnect(port));

        // A second stop/dispose must be harmless.
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public void Registering_twice_does_not_duplicate_services()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.Sources.Clear();
        builder.Configuration.AddInMemoryCollection(
            MemoryBroker().ToDictionary(pair => pair.Item1, pair => (string?)pair.Item2));
        builder.Services.AddRedisMQBroker(builder.Configuration);
        builder.Services.AddRedisMQBroker(builder.Configuration);

        Assert.Single(builder.Services, descriptor => descriptor.ServiceType == typeof(AmqpBrokerServer));
        Assert.Single(builder.Services, descriptor => descriptor.ServiceType == typeof(IHostedService));
    }

    [Fact]
    public async Task No_enabled_listener_fails_startup()
    {
        using var host = BuildHost(
            [.. MemoryBroker(), ("RedisMQ:Broker:Port", "-1")]);
        await Assert.ThrowsAsync<BrokerConfigurationException>(
            () => host.StartAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Invalid_broker_user_fails_startup()
    {
        using var host = BuildHost(
            [
                .. MemoryBroker(),
                ("RedisMQ:Broker:Users:1:Name", "guest"),
                ("RedisMQ:Broker:Users:1:Password", "other"),
            ]);
        await Assert.ThrowsAsync<BrokerConfigurationException>(
            () => host.StartAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Empty_users_warns_and_still_starts()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Configuration.Sources.Clear();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["RedisMQ:Broker:Port"] = "0",
            ["RedisMQ:Broker:Vhosts:0"] = "/",
            ["RedisMQ:Redis:ConnectionString"] = "",
        });
        var logProvider = new CapturingLoggerProvider();
        builder.Logging.ClearProviders();
        builder.Logging.AddProvider(logProvider);
        builder.Services.AddRedisMQBroker(builder.Configuration);

        using var host = builder.Build();
        await host.StartAsync(TestContext.Current.CancellationToken);
        Assert.True(host.Services.GetRequiredService<AmqpBrokerServer>().GetHealth().Live);
        Assert.Contains(logProvider.Entries, entry =>
            entry.Level == LogLevel.Warning && entry.Message.Contains("no broker users"));
        await host.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Starting_the_broker_hosted_service_twice_is_a_no_op()
    {
        var options = new RedisMqOptions
        {
            Broker = new BrokerServerOptions
            {
                Port = 0,
                Vhosts = ["/"],
                Users = [BrokerUser.FullAccess("guest", "guest", "/")],
            },
        };
        var server = new AmqpBrokerServer(
            options.Broker, new InMemoryEngine(options.Broker.Vhosts));
        var service = new BrokerServerHostedService(options, server, []);

        await service.StartAsync(TestContext.Current.CancellationToken);
        await service.StartAsync(TestContext.Current.CancellationToken);

        Assert.True(server.GetHealth().Live);
        await service.DisposeAsync();
        Assert.False(server.GetHealth().Live);
    }

    [Fact]
    public async Task Synchronous_dispose_stops_the_broker_and_disposes_an_IDisposable_only_listener()
    {
        var options = new RedisMqOptions
        {
            Broker = new BrokerServerOptions
            {
                Port = 0,
                Vhosts = ["/"],
                Users = [BrokerUser.FullAccess("guest", "guest", "/")],
            },
        };
        var listener = new DisposableListener();
        var server = new AmqpBrokerServer(
            options.Broker, new InMemoryEngine(options.Broker.Vhosts), listener);
        var service = new BrokerServerHostedService(options, server, [listener]);

        await service.StartAsync(TestContext.Current.CancellationToken);
        await service.DisposeAsync();

        Assert.Equal(1, listener.DisposeCount);
        Assert.False(server.GetHealth().Live);
    }

    [Fact]
    public async Task IDisposable_dispose_stops_the_broker_synchronously()
    {
        var options = new RedisMqOptions
        {
            Broker = new BrokerServerOptions
            {
                Port = 0,
                Vhosts = ["/"],
                Users = [BrokerUser.FullAccess("guest", "guest", "/")],
            },
        };
        var listener = new DisposableListener();
        var server = new AmqpBrokerServer(
            options.Broker, new InMemoryEngine(options.Broker.Vhosts), listener);
        var service = new BrokerServerHostedService(options, server, [listener]);

        await service.StartAsync(TestContext.Current.CancellationToken);
        service.Dispose();

        Assert.Equal(1, listener.DisposeCount);
        Assert.False(server.GetHealth().Live);
    }

    private sealed class DisposableListener : IListenerTransport, IDisposable
    {
        public int DisposeCount { get; private set; }

        public async ValueTask<TransportSide?> AcceptAsync(
            CancellationToken cancellationToken = default)
        {
            await Task.Delay(Timeout.Infinite, cancellationToken);
            return null;
        }

        public void Dispose() => DisposeCount++;
    }

    [Fact]
    public async Task Management_hosted_service_starts_once_and_repeats_stop_safely()
    {
        var options = new RedisMqOptions
        {
            Broker = new BrokerServerOptions
            {
                Port = -1,
                Vhosts = ["/"],
                Users = [BrokerUser.FullAccess("guest", "guest", "/")],
            },
        };
        var broker = new AmqpBrokerServer(
            options.Broker, new InMemoryEngine(options.Broker.Vhosts));
        await broker.StartAsync();
        var port = FreePort();
        var management = new BrokerManagementServer(
            broker,
            new BrokerManagementOptions
            {
                Prefix = $"http://127.0.0.1:{port}/",
                ApiKey = ManagementKey,
            });
        var service = new BrokerManagementHostedService(management);
        try
        {
            await service.StartAsync(TestContext.Current.CancellationToken);
            using (var client = new HttpClient { BaseAddress = new Uri(management.Prefix) })
            {
                client.DefaultRequestHeaders.Authorization =
                    new AuthenticationHeaderValue("Bearer", ManagementKey);
                using var response =
                    await client.GetAsync("v1/health", TestContext.Current.CancellationToken);
                Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            }

            await service.StopAsync(TestContext.Current.CancellationToken);
            Assert.False(CanConnect(port));

            await service.StopAsync(TestContext.Current.CancellationToken);
        }
        finally
        {
            await service.DisposeAsync();
            await broker.StopAsync();
        }
    }

    [Fact]
    public async Task Redis_configured_but_unreachable_reports_not_ready()
    {
        var host = BuildHost(
            [
                .. MemoryBroker(),
                ("RedisMQ:Redis:ConnectionString",
                    "127.0.0.1:1,connectTimeout=1000,connectRetry=1,abortConnect=false"),
                ("RedisMQ:Redis:ReplayOnStart", "false"),
                ("RedisMQ:Redis:EnforceEvictionGate", "false"),
            ]);
        try
        {
            await host.StartAsync(TestContext.Current.CancellationToken);
            var server = host.Services.GetRequiredService<AmqpBrokerServer>();
            Assert.IsType<RedisStreamRouteEngine>(host.Services.GetRequiredService<IRouteEngine>());
            Assert.False(server.GetHealth().Ready);
            await host.StopAsync(TestContext.Current.CancellationToken);
        }
        finally
        {
            await DisposeHostAsync(host);
        }
    }

    // RedisStreamRouteEngine is IAsyncDisposable-only, so a synchronous provider
    // dispose throws; the host built by HostApplicationBuilder is IAsyncDisposable.
    private static async ValueTask DisposeHostAsync(IHost host)
    {
        if (host is IAsyncDisposable asyncDisposable)
        {
            await asyncDisposable.DisposeAsync();
        }
        else
        {
            host.Dispose();
        }
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static bool CanConnect(int port)
    {
        try
        {
            using var client = new TcpClient();
            client.Connect("127.0.0.1", port);
            return client.Connected;
        }
        catch (SocketException)
        {
            return false;
        }
    }

    private sealed class CapturingLoggerProvider : ILoggerProvider
    {
        private readonly CapturingLogger _logger = new();

        public List<(LogLevel Level, string Message)> Entries => _logger.Entries;

        public ILogger CreateLogger(string categoryName) => _logger;

        public void Dispose()
        {
        }

        private sealed class CapturingLogger : ILogger
        {
            public List<(LogLevel Level, string Message)> Entries { get; } = [];

            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
                => Entries.Add((logLevel, formatter(state, exception)));
        }
    }
}
