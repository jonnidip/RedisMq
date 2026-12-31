using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Memory;
using RedisMQ.Broker.Server;
using RedisMQ.Broker.Transport;
using RedisMQ.Management;
using RedisMQ.Redis;
using StackExchange.Redis;

namespace RedisMQ.Hosting;

public static class RedisMqServiceCollectionExtensions
{
    public static IServiceCollection AddRedisMQBroker(
        this IServiceCollection services,
        IConfiguration configuration,
        string sectionName = "RedisMQ",
        Action<RedisMqOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);

        var options = BindBrokerOptions(configuration, sectionName, configure);

        services.TryAddSingleton(options);
        services.TryAddSingleton(options.Broker);
        AddRedisConnection(services, options);

        services.TryAddSingleton(CreateDiagnostics);
        services.TryAddSingleton<IReadOnlyList<IListenerTransport>>(provider =>
            BrokerListeners.Create(
                provider.GetRequiredService<BrokerServerOptions>(),
                provider.GetRequiredService<BrokerDiagnostics>()));
        services.TryAddSingleton(CreateEngine);
        services.TryAddSingleton(provider => new AmqpBrokerServer(
            provider.GetRequiredService<BrokerServerOptions>(),
            provider.GetRequiredService<IRouteEngine>(),
            provider.GetRequiredService<IReadOnlyList<IListenerTransport>>(),
            provider.GetRequiredService<BrokerDiagnostics>()));
        // The concrete hosted service is not separately registered: the container creates
        // exactly one instance to satisfy IHostedService, and that instance owns stop/dispose.
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, BrokerServerHostedService>());
        return services;
    }

    private static RedisMqOptions BindBrokerOptions(
        IConfiguration configuration,
        string sectionName,
        Action<RedisMqOptions>? configure)
    {
        var section = configuration.GetSection(sectionName);
        var options = section.Get<RedisMqOptions>() ?? new RedisMqOptions();

        // The binder appends configured elements to the property's initialized
        // default, so a configured vhost list would otherwise come back as
        // ["/", ...configured]. A configured list replaces the default.
        var vhosts = section.GetSection("Broker:Vhosts");
        if (vhosts.Exists())
        {
            options.Broker.Vhosts = vhosts.Get<string[]>() ?? [];
        }

        configure?.Invoke(options);
        return options;
    }

    private static void AddRedisConnection(IServiceCollection services, RedisMqOptions options)
    {
        if (string.IsNullOrWhiteSpace(options.Redis.ConnectionString))
        {
            return;
        }

        var redisConfiguration =
            ConfigurationOptions.Parse(options.Redis.ConnectionString);
        redisConfiguration.AbortOnConnectFail = false;
        services.TryAddSingleton<IConnectionMultiplexer>(
            _ => ConnectionMultiplexer.Connect(redisConfiguration));
    }

    /// <summary>Registers the optional HTTP management API and a hosted service that
    /// starts it after the broker and stops it before the broker.
    /// <see cref="AddRedisMQBroker"/> must also be registered; call it first so the
    /// broker's hosted service starts ahead of the management listener.</summary>
    public static IServiceCollection AddRedisMQManagement(
        this IServiceCollection services,
        IConfiguration configuration,
        string sectionName = "RedisMQ",
        Action<BrokerManagementOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);

        var options =
            configuration.GetSection(sectionName).GetSection("Management")
                .Get<BrokerManagementOptions>()
            ?? new BrokerManagementOptions();
        configure?.Invoke(options);

        services.TryAddSingleton(options);
        services.TryAddSingleton(provider => new BrokerManagementServer(
            provider.GetRequiredService<AmqpBrokerServer>(),
            provider.GetRequiredService<BrokerManagementOptions>()));
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, BrokerManagementHostedService>());
        return services;
    }

    private static BrokerDiagnostics CreateDiagnostics(IServiceProvider provider)
    {
        var options = provider.GetRequiredService<RedisMqOptions>();
        var loggerFactory = provider.GetService<ILoggerFactory>();
        IBrokerLogSink sink = loggerFactory is null
            ? NullBrokerLogSink.Instance
            : new LoggerBrokerLogSink(loggerFactory);
        return new BrokerDiagnostics(options.InstanceId, sink, options.ServiceVersion);
    }

    private static IRouteEngine CreateEngine(IServiceProvider provider)
    {
        var options = provider.GetRequiredService<RedisMqOptions>();
        var diagnostics = provider.GetRequiredService<BrokerDiagnostics>();

        if (string.IsNullOrWhiteSpace(options.Redis.ConnectionString))
        {
            return new InMemoryEngine(options.Broker.Vhosts, diagnostics);
        }

        var multiplexer =
            provider.GetRequiredService<IConnectionMultiplexer>();
        return new RedisStreamRouteEngine(
            multiplexer.GetDatabase(),
            options.Broker.Vhosts,
            options.Redis.ReplayOnStart,
            options.Redis.DrainerCapacity,
            options.Redis.EnforceEvictionGate,
            diagnostics,
            options.Redis.DrainerBatchSize,
            new RedisMirrorPolicy
            {
                FailurePolicy = options.Redis.FailurePolicy,
                RetryCount = options.Redis.MirrorRetryCount,
                RetryDelay = options.Redis.MirrorRetryDelay,
                ResyncTopologyOnReconnect = options.Redis.ResyncTopologyOnReconnect,
                ResyncInterval = options.Redis.TopologyResyncInterval,
            },
            new RedisCapabilityOptions
            {
                Profile = options.Redis.Profile,
                DurabilityPolicy = options.Redis.DurabilityPolicy,
            });
    }
}
