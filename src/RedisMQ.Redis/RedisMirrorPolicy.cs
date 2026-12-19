namespace RedisMQ.Redis;

/// <summary>What a publish does when the Redis backend is not connected.</summary>
public enum RedisFailurePolicy
{
    /// <summary>Refuse before the message enters memory; the confirm is a nack.</summary>
    FailFast,

    /// <summary>Land in memory, attempt the mirror, and nack on failure. The message
    /// may still be delivered.</summary>
    BestEffort,
}

/// <summary>Admission, retry and topology-recovery settings for the Redis mirror.</summary>
public sealed record RedisMirrorPolicy
{
    /// <summary>Publish behaviour while the multiplexer is disconnected.</summary>
    public RedisFailurePolicy FailurePolicy { get; init; } = RedisFailurePolicy.FailFast;

    /// <summary>Transient retries after the first attempt, clamped to 0..5.</summary>
    public int RetryCount { get; init; } = 3;

    /// <summary>Base delay for exponential retry, clamped to 0..1 s.</summary>
    public TimeSpan RetryDelay { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Rebuild topology streams after a topology write failure.</summary>
    public bool ResyncTopologyOnReconnect { get; init; } = true;

    /// <summary>How often the recovery scheduler checks for pending work, clamped
    /// to 100 ms..1 min.</summary>
    public TimeSpan ResyncInterval { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>How often the reclaim scheduler sweeps the PEL for idle entries,
    /// clamped to 10 s..1 h.</summary>
    public TimeSpan ReclaimInterval { get; init; } = TimeSpan.FromSeconds(30);
}
