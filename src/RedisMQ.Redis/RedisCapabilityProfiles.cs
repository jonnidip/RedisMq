namespace RedisMQ.Redis;

/// <summary>The deployment profile inferred for the Redis backend at startup.</summary>
public enum RedisDeploymentProfile
{
    /// <summary>Self-managed standalone Redis or Valkey.</summary>
    Standard,

    /// <summary>Cloud-managed Redis (config commands restricted or a known provider host).</summary>
    Managed,

    /// <summary>Serverless Redis endpoint (for example Upstash).</summary>
    Serverless,

    /// <summary>Cluster-mode Redis deployment.</summary>
    Cluster,
}

/// <summary>What the startup durability gate does when it finds an unsafe configuration.</summary>
public enum RedisDurabilityPolicy
{
    /// <summary>Refuse to start (the default).</summary>
    Refuse,

    /// <summary>Log a warning and start anyway.</summary>
    Warn,

    /// <summary>Skip the durability gate.</summary>
    Off,
}

/// <summary>A category of durability risk found by <see cref="RedisDurabilityGate"/>.</summary>
public enum RedisDurabilityIssueKind
{
    ProbeFailed,
    Eviction,
    MissingAof,
    ClusterNonAof,
}

/// <summary>One startup durability problem with enough detail to explain remediation.</summary>
public sealed record RedisDurabilityIssue(RedisDurabilityIssueKind Kind, string Detail);

/// <summary>Options controlling capability probing and the startup durability gate.</summary>
public sealed record RedisCapabilityOptions
{
    /// <summary>Explicit profile override; null lets the probe classify the deployment.</summary>
    public RedisDeploymentProfile? Profile { get; init; }

    /// <summary>How the startup durability gate reacts to unsafe configurations.</summary>
    public RedisDurabilityPolicy DurabilityPolicy { get; init; } = RedisDurabilityPolicy.Refuse;
}

/// <summary>Facts probed from Redis and the capabilities RedisMQ derives from them.</summary>
public sealed record RedisCapabilities
{
    public required RedisDeploymentProfile Profile { get; init; }
    public required bool Experimental { get; init; }
    public string? Provider { get; init; }
    public string? RedisVersion { get; init; }
    public bool? VersionAtLeast7 { get; init; }
    public bool? ClusterEnabled { get; init; }
    public string? ClusterState { get; init; }
    public bool? ConfigAccessible { get; init; }
    public string? MaxMemoryPolicy { get; init; }
    public bool? AofEnabled { get; init; }
    public string? AofFsync { get; init; }
    public TimeSpan? AofAckWindow { get; init; }
    public bool? BlockingCommandsSupported { get; init; }
    public bool? LuaSupported { get; init; }
    public bool? AutoClaimSupported { get; init; }
    public string? ProbeError { get; init; }

    /// <summary>When this probe snapshot was captured (UTC).</summary>
    public DateTimeOffset? ProbedAtUtc { get; init; }

    /// <summary>The message-reclaim command safest for the probed server: XAUTOCLAIM
    /// only when confirmed by version or COMMAND INFO, otherwise XCLAIM.</summary>
    public string ReclaimCommand => AutoClaimSupported == true ? "XAUTOCLAIM" : "XCLAIM";

    /// <summary>The engine uses a non-blocking background drainer, never blocking pops.</summary>
    public bool UsesBlockingCommands => false;

    /// <summary>The engine never evaluates Lua scripts.</summary>
    public bool UsesLua => false;

    /// <summary>True when the cloud service owns persistence and CONFIG may be restricted.</summary>
    public bool PersistenceGovernedByService =>
        Profile is RedisDeploymentProfile.Managed or RedisDeploymentProfile.Serverless
        || (Profile is RedisDeploymentProfile.Cluster
            && (Provider is not null || ConfigAccessible == false));
}

/// <summary>Raw probe outcomes, kept separate from the pure classification rules.</summary>
internal sealed record RedisProbeFacts
{
    public string? Host { get; set; }
    public string? ProviderHint { get; set; }
    public string? RedisVersion { get; set; }
    public bool? VersionAtLeast7 { get; set; }
    public bool? VersionAtLeast62 { get; set; }
    public bool? ClusterEnabled { get; set; }
    public string? ClusterState { get; set; }
    public bool? ConfigAccessible { get; set; }
    public string? MaxMemoryPolicy { get; set; }
    public bool? AofEnabled { get; set; }
    public string? AofFsync { get; set; }
    public bool? BlockingCommandsSupported { get; set; }
    public bool? LuaSupported { get; set; }
    public bool? AutoClaimSupported { get; set; }
    public string? ProbeError { get; set; }
}

/// <summary>Pure classification rules from probed facts to capabilities and profile.</summary>
internal static class RedisCapabilityClassifier
{
    public static RedisCapabilities Classify(
        RedisProbeFacts facts,
        RedisDeploymentProfile? profileOverride = null)
    {
        ArgumentNullException.ThrowIfNull(facts);

        var provider = facts.ProviderHint ?? DetectProvider(facts.Host);
        var profile = ResolveProfile(facts, provider, profileOverride);
        var experimental = profile is RedisDeploymentProfile.Managed or RedisDeploymentProfile.Serverless
                           || provider is not null;
        var autoClaim = ResolveAutoClaim(facts);

        return new RedisCapabilities
        {
            Profile = profile,
            Experimental = experimental,
            Provider = provider,
            RedisVersion = facts.RedisVersion,
            VersionAtLeast7 = facts.VersionAtLeast7,
            ClusterEnabled = facts.ClusterEnabled,
            ClusterState = facts.ClusterState,
            ConfigAccessible = facts.ConfigAccessible,
            MaxMemoryPolicy = facts.MaxMemoryPolicy,
            AofEnabled = facts.AofEnabled,
            AofFsync = facts.AofFsync,
            AofAckWindow = AofAckWindow(facts.AofEnabled, facts.AofFsync),
            BlockingCommandsSupported = facts.BlockingCommandsSupported,
            LuaSupported = facts.LuaSupported,
            AutoClaimSupported = autoClaim,
            ProbeError = facts.ProbeError,
        };
    }

    private static RedisDeploymentProfile ResolveProfile(
        RedisProbeFacts facts,
        string? provider,
        RedisDeploymentProfile? profileOverride)
    {
        if (profileOverride is not null)
        {
            return profileOverride.Value;
        }

        if (facts.ClusterEnabled == true || !string.IsNullOrWhiteSpace(facts.ClusterState))
        {
            return RedisDeploymentProfile.Cluster;
        }

        if (string.Equals(provider, "Upstash", StringComparison.OrdinalIgnoreCase))
        {
            return RedisDeploymentProfile.Serverless;
        }

        if (provider is not null || facts.ConfigAccessible == false)
        {
            return RedisDeploymentProfile.Managed;
        }

        return RedisDeploymentProfile.Standard;
    }

    private static bool? ResolveAutoClaim(RedisProbeFacts facts)
    {
        if (facts.AutoClaimSupported == true || facts.VersionAtLeast62 == true)
        {
            return true;
        }

        if (facts.AutoClaimSupported == false || facts.VersionAtLeast62 == false)
        {
            return false;
        }

        return null;
    }

    private static TimeSpan? AofAckWindow(bool? aofEnabled, string? aofFsync)
    {
        if (aofEnabled != true || string.IsNullOrWhiteSpace(aofFsync))
        {
            return null;
        }

        if (string.Equals(aofFsync, "always", StringComparison.OrdinalIgnoreCase))
        {
            return TimeSpan.Zero;
        }

        if (string.Equals(aofFsync, "everysec", StringComparison.OrdinalIgnoreCase))
        {
            return TimeSpan.FromSeconds(1);
        }

        return null;
    }

    public static bool IsUnsafeEvictionPolicy(string? policy) =>
        !string.IsNullOrWhiteSpace(policy)
        && !string.Equals(policy.Trim(), "noeviction", StringComparison.OrdinalIgnoreCase);

    public static Version? ParseVersion(string? version)
    {
        if (string.IsNullOrWhiteSpace(version))
        {
            return null;
        }

        var value = version.Trim();
        if (value.StartsWith('v') || value.StartsWith('V'))
        {
            value = value[1..];
        }

        var suffix = value.IndexOfAny(['-', '+', ' ']);
        if (suffix >= 0)
        {
            value = value[..suffix];
        }

        // Accept dotted numeric versions; Version.TryParse requires at least two parts.
        var parts = value.Split('.');
        if (parts.Length == 1 && int.TryParse(parts[0], out var majorOnly))
        {
            return new Version(majorOnly, 0);
        }

        return Version.TryParse(value, out var parsed) ? parsed : null;
    }

    internal static bool? VersionAtLeast(string? version, int major, int minor = 0)
    {
        var parsed = ParseVersion(version);
        if (parsed is null)
        {
            return null;
        }

        return parsed.Major > major || (parsed.Major == major && parsed.Minor >= minor);
    }

    public static string? TryParseInfo(string? info, string key)
    {
        if (string.IsNullOrEmpty(info))
        {
            return null;
        }

        foreach (var rawLine in info.Split(['\r', '\n'], StringSplitOptions.None))
        {
            var line = rawLine.Trim();
            if (line.Length == 0 || line[0] == '#')
            {
                continue;
            }

            var colon = line.IndexOf(':');
            if (colon <= 0)
            {
                continue;
            }

            if (string.Equals(line[..colon].Trim(), key, StringComparison.OrdinalIgnoreCase))
            {
                return line[(colon + 1)..].Trim();
            }
        }

        return null;
    }

    public static string? DetectProvider(string? host)
    {
        if (string.IsNullOrWhiteSpace(host))
        {
            return null;
        }

        var value = host.Trim().TrimEnd('.').ToLowerInvariant();
        return MatchProviderHost(value);
    }

    private static string? MatchProviderHost(string value)
    {
        if (IsUpstashHost(value))
        {
            return "Upstash";
        }

        if (value.EndsWith(".cache.amazonaws.com", StringComparison.Ordinal))
        {
            return "ElastiCache";
        }

        if (value.EndsWith(".memorystore.googleapis.com", StringComparison.Ordinal))
        {
            return "Memorystore";
        }

        if (IsAzureCacheHost(value))
        {
            return "Azure Cache";
        }

        if (IsRedisCloudHost(value))
        {
            return "Redis Cloud";
        }

        return null;
    }

    private static bool IsUpstashHost(string value) =>
        value.EndsWith(".upstash.io", StringComparison.Ordinal) || value == "upstash.io";

    private static bool IsAzureCacheHost(string value) =>
        value.EndsWith(".redis.cache.windows.net", StringComparison.Ordinal)
        || value.EndsWith(".redisenterprise.cache.azure.net", StringComparison.Ordinal);

    private static bool IsRedisCloudHost(string value) =>
        value.EndsWith(".redislabs.com", StringComparison.Ordinal)
        || value.EndsWith(".redislabscloud.com", StringComparison.Ordinal)
        || value.EndsWith(".redis-cloud.com", StringComparison.Ordinal);

    internal static string? DetectProviderFromInfo(string? info)
    {
        if (string.IsNullOrEmpty(info))
        {
            return null;
        }

        var value = info.ToLowerInvariant();
        if (value.Contains("upstash", StringComparison.Ordinal))
        {
            return "Upstash";
        }

        if (value.Contains("elasticache", StringComparison.Ordinal))
        {
            return "ElastiCache";
        }

        if (value.Contains("memorystore", StringComparison.Ordinal))
        {
            return "Memorystore";
        }

        if (value.Contains("redislabs", StringComparison.Ordinal)
            || value.Contains("redis-cloud", StringComparison.Ordinal))
        {
            return "Redis Cloud";
        }

        return null;
    }
}
