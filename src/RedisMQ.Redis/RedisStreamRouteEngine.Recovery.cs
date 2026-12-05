namespace RedisMQ.Redis;

/// <summary>Failure-recovery half of the Redis engine: admission policy, bounded
/// retries, topology dirty tracking and automatic resync.</summary>
public sealed partial class RedisStreamRouteEngine
{
    private readonly RedisMirrorPolicy _mirrorPolicy;

    private Func<bool>? _isConnectedForTest;

    /// <summary>Test seam: overrides the multiplexer's connection state.</summary>
    internal Func<bool>? IsConnectedForTest
    {
        get => Volatile.Read(ref _isConnectedForTest);
        set => Volatile.Write(ref _isConnectedForTest, value);
    }

    private bool IsRedisConnected =>
        IsConnectedForTest?.Invoke() ?? _redis?.Multiplexer.IsConnected ?? false;
}
