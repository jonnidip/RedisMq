using StackExchange.Redis;

namespace RedisMQ.Redis.Tests;

/// <summary>One Redis multiplexer shared by the live-Redis tests. Production uses a
/// singleton multiplexer; sharing avoids each test leaking its own connection pair
/// and keeps local runs against a forwarded Redis from flaking under connection
/// churn. Tests stay isolated by using unique vhost names.</summary>
internal static class RedisTestConnection
{
    private const string Endpoint = "127.0.0.1:6379";

    private static readonly Lazy<IConnectionMultiplexer> Shared = new(
        Connect,
        LazyThreadSafetyMode.ExecutionAndPublication);

    public static IDatabase GetDatabase() => Shared.Value.GetDatabase();

    private static IConnectionMultiplexer Connect()
    {
        try
        {
            var connectTask = ConnectionMultiplexer.ConnectAsync(Endpoint);
            if (connectTask.Wait(TimeSpan.FromSeconds(2)))
            {
                return connectTask.Result;
            }
        }
        catch
        {
            // Redis unavailable
        }

        throw Xunit.Sdk.SkipException.ForSkip(
            "Redis is unavailable at 127.0.0.1:6379 or did not respond within two seconds.");
    }
}
