namespace RedisMQ.Redis;

/// <summary>Failure-recovery half of the Redis engine: admission policy, bounded
/// retries, topology dirty tracking and automatic resync.</summary>
public sealed partial class RedisStreamRouteEngine
{
    private readonly RedisMirrorPolicy _mirrorPolicy;
}
