using RedisMQ.Redis;

namespace RedisMQ.Hosting;

/// <summary>Settings for the Redis-backed route engine. An empty connection string
/// selects the in-memory engine and starts no drainer.</summary>
public sealed class RedisEngineOptions
{
    public string? ConnectionString { get; set; }
    public bool ReplayOnStart { get; set; } = true;
    public int DrainerCapacity { get; set; } = 1024;
    public int DrainerBatchSize { get; set; } = 256;
    public bool EnforceEvictionGate { get; set; } = true;

    /// <summary>Explicit Redis deployment profile; null auto-detects at startup.</summary>
    public RedisDeploymentProfile? Profile { get; set; }

    /// <summary>How the startup durability gate handles unsafe persistence or
    /// eviction configuration. Ignored when <see cref="EnforceEvictionGate"/> is false.</summary>
    public RedisDurabilityPolicy DurabilityPolicy { get; set; } = RedisDurabilityPolicy.Refuse;

    /// <summary>Publish behaviour while the multiplexer is disconnected. The default,
    /// <c>FailFast</c>, refuses before the message enters memory.</summary>
    public RedisFailurePolicy FailurePolicy { get; set; } = RedisFailurePolicy.FailFast;

    /// <summary>Transient retries after the first mirror attempt, clamped to 0..5.</summary>
    public int MirrorRetryCount { get; set; } = 3;

    /// <summary>Base delay for exponential retry, clamped to 0..1 s.</summary>
    public TimeSpan MirrorRetryDelay { get; set; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Rebuild topology streams after a topology write failure.</summary>
    public bool ResyncTopologyOnReconnect { get; set; } = true;

    /// <summary>How often the recovery scheduler checks for pending work, clamped
    /// to 100 ms..1 min.</summary>
    public TimeSpan TopologyResyncInterval { get; set; } = TimeSpan.FromSeconds(1);
}
