using System.Net;
using System.Text.RegularExpressions;
using StackExchange.Redis;

namespace RedisMQ.Redis;

/// <summary>
/// Probes a live Redis connection for deployment profile, persistence and command
/// capabilities. Every probe step is independently fault-tolerant: a denied command or
/// unsupported command leaves that fact unknown instead of failing startup. A
/// connection-level failure is recorded as a sanitized <see cref="RedisCapabilities.ProbeError"/>.
/// </summary>
public static class RedisCapabilityProbe
{
    public static RedisCapabilities Probe(IDatabase redis, RedisDeploymentProfile? profileOverride = null)
    {
        ArgumentNullException.ThrowIfNull(redis);

        RedisProbeFacts facts = new()
        {
            Host = TryGetHost(redis),
        };
        facts.ProviderHint = RedisCapabilityClassifier.DetectProvider(facts.Host);

        if (!IsConnected(redis))
        {
            facts.ProbeError = "RedisConnectionException: Redis endpoint is not connected";
            return RedisCapabilityClassifier.Classify(facts, profileOverride)
                with { ProbedAtUtc = DateTimeOffset.UtcNow };
        }

        try
        {
            redis.Execute("PING");
        }
        catch (Exception ex)
        {
            facts.ProbeError = Sanitize(ex);
            return RedisCapabilityClassifier.Classify(facts, profileOverride)
                with { ProbedAtUtc = DateTimeOffset.UtcNow };
        }

        string? probeError = null;
        ProbeServerInfo(redis, facts, ref probeError);
        ProbeClusterInfo(redis, facts, ref probeError);

        var configAccessible = ProbeConfig(redis, facts, ref probeError);
        facts.ConfigAccessible = configAccessible;
        ProbeInfoFallbacks(redis, facts, ref probeError);
        ProbeCommands(redis, facts, ref probeError);

        if (facts.ProviderHint is null)
        {
            facts.ProviderHint = RedisCapabilityClassifier.DetectProvider(facts.Host);
        }

        facts.ProbeError = probeError;
        return RedisCapabilityClassifier.Classify(facts, profileOverride)
            with { ProbedAtUtc = DateTimeOffset.UtcNow };
    }

    private static bool IsConnected(IDatabase redis)
    {
        try
        {
            return redis.Multiplexer.IsConnected;
        }
        catch
        {
            return false;
        }
    }

    private static string? TryGetHost(IDatabase redis)
    {
        try
        {
            var endpoints = redis.Multiplexer.GetEndPoints(configuredOnly: true);
            foreach (var endpoint in endpoints)
            {
                if (endpoint is DnsEndPoint dns)
                {
                    return dns.Host;
                }

                if (endpoint is IPEndPoint ip)
                {
                    return ip.Address.ToString();
                }
            }
        }
        catch
        {
            // Endpoint enumeration is best-effort; classification degrades to CONFIG access.
        }

        return null;
    }

    private static void ProbeServerInfo(IDatabase redis, RedisProbeFacts facts, ref string? probeError)
    {
        var infoServer = TryInfoSection(redis, "server", ref probeError);
        if (infoServer is null)
        {
            return;
        }

        facts.ProviderHint ??= RedisCapabilityClassifier.DetectProviderFromInfo(infoServer);
        facts.RedisVersion = RedisCapabilityClassifier.TryParseInfo(infoServer, "redis_version")
            ?? RedisCapabilityClassifier.TryParseInfo(infoServer, "valkey_version");
        facts.VersionAtLeast7 = RedisCapabilityClassifier.VersionAtLeast(facts.RedisVersion, 7);
        facts.VersionAtLeast62 = RedisCapabilityClassifier.VersionAtLeast(facts.RedisVersion, 6, 2);

        var mode = RedisCapabilityClassifier.TryParseInfo(infoServer, "redis_mode");
        if (mode is not null && string.Equals(mode, "cluster", StringComparison.OrdinalIgnoreCase))
        {
            facts.ClusterEnabled = true;
        }
    }

    private static void ProbeClusterInfo(IDatabase redis, RedisProbeFacts facts, ref string? probeError)
    {
        var clusterInfo = TryGetClusterInfo(redis, ref probeError);
        clusterInfo ??= TryInfoSection(redis, "cluster", ref probeError);
        if (clusterInfo is null)
        {
            return;
        }

        ApplyClusterInfo(clusterInfo, facts);
    }

    private static string? TryGetClusterInfo(IDatabase redis, ref string? probeError)
    {
        var result = TryExecute(redis, "CLUSTER", out var error, "INFO");
        if (error is not null)
        {
            RecordClusterProbeError(error, ref probeError);
            return null;
        }

        return ReadClusterInfoResult(result);
    }

    private static void RecordClusterProbeError(Exception error, ref string? probeError)
    {
        if (IsConnectionFailure(error))
        {
            probeError ??= Sanitize(error);
        }
    }

    private static string? ReadClusterInfoResult(RedisResult? result) =>
        result is not null && !result.IsNull ? result.ToString() : null;

    private static void ApplyClusterInfo(string clusterInfo, RedisProbeFacts facts)
    {
        var enabled = ParseEnabled(RedisCapabilityClassifier.TryParseInfo(clusterInfo, "cluster_enabled"));
        if (enabled is not null)
        {
            facts.ClusterEnabled = enabled;
        }

        var state = RedisCapabilityClassifier.TryParseInfo(clusterInfo, "cluster_state");
        if (!string.IsNullOrWhiteSpace(state))
        {
            facts.ClusterState = state.Trim().ToLowerInvariant();
        }
    }

    private static bool? ProbeConfig(IDatabase redis, RedisProbeFacts facts, ref string? probeError)
    {
        var policy = TryExecute(redis, "CONFIG", out var error, "GET", "maxmemory-policy");
        if (error is not null)
        {
            return ConfigProbeFailure(error, ref probeError);
        }

        bool? accessible = true;
        facts.MaxMemoryPolicy = ReadConfigValue(policy);
        if (facts.MaxMemoryPolicy is not null)
        {
            facts.MaxMemoryPolicy = facts.MaxMemoryPolicy.Trim().ToLowerInvariant();
        }

        accessible = ProbeAppendOnlyConfig(redis, facts, accessible, ref probeError);
        accessible = ProbeAppendFsyncConfig(redis, facts, accessible, ref probeError);
        return accessible;
    }

    private static bool? ConfigProbeFailure(Exception error, ref string? probeError)
    {
        if (IsConnectionFailure(error))
        {
            // A connection failure says nothing about CONFIG being restricted;
            // leave the fact unknown so the profile is not misclassified.
            probeError ??= Sanitize(error);
            return null;
        }

        return false;
    }

    private static bool? ProbeAppendOnlyConfig(
        IDatabase redis,
        RedisProbeFacts facts,
        bool? accessible,
        ref string? probeError)
    {
        var appendonly = TryExecute(redis, "CONFIG", out var error, "GET", "appendonly");
        if (error is not null)
        {
            return ConfigProbeFailure(error, ref probeError);
        }

        facts.AofEnabled = ParseYesNo(ReadConfigValue(appendonly));
        return accessible;
    }

    private static bool? ProbeAppendFsyncConfig(
        IDatabase redis,
        RedisProbeFacts facts,
        bool? accessible,
        ref string? probeError)
    {
        var appendfsync = TryExecute(redis, "CONFIG", out var error, "GET", "appendfsync");
        if (error is not null)
        {
            return ConfigProbeFailure(error, ref probeError);
        }

        var fsync = ReadConfigValue(appendfsync);
        facts.AofFsync = string.IsNullOrWhiteSpace(fsync) ? null : fsync.Trim().ToLowerInvariant();
        return accessible;
    }

    private static void ProbeInfoFallbacks(
        IDatabase redis,
        RedisProbeFacts facts,
        ref string? probeError)
    {
        if (facts.MaxMemoryPolicy is null)
        {
            var memory = TryInfoSection(redis, "memory", ref probeError);
            var policy = RedisCapabilityClassifier.TryParseInfo(memory, "maxmemory_policy");
            if (!string.IsNullOrWhiteSpace(policy))
            {
                facts.MaxMemoryPolicy = policy.Trim().ToLowerInvariant();
            }
        }

        if (facts.AofEnabled is null)
        {
            var persistence = TryInfoSection(redis, "persistence", ref probeError);
            var enabled = RedisCapabilityClassifier.TryParseInfo(persistence, "aof_enabled");
            facts.AofEnabled = ParseEnabled(enabled);
        }
    }

    private static void ProbeCommands(IDatabase redis, RedisProbeFacts facts, ref string? probeError)
    {
        facts.BlockingCommandsSupported = ProbeCommand(redis, "BLPOP", ref probeError);
        facts.LuaSupported = ProbeCommand(redis, "EVAL", ref probeError);
        var autoClaimCommand = ProbeCommand(redis, "XAUTOCLAIM", ref probeError);
        facts.AutoClaimSupported = autoClaimCommand == true
            || facts.VersionAtLeast62 == true
            ? true
            : autoClaimCommand == false || facts.VersionAtLeast62 == false
                ? false
                : null;
    }

    private static bool? ProbeCommand(IDatabase redis, string command, ref string? probeError)
    {
        var result = TryExecute(redis, "COMMAND", out var error, "INFO", command);
        if (error is not null)
        {
            if (IsConnectionFailure(error))
            {
                probeError ??= Sanitize(error);
            }

            return null;
        }

        if (result is null || result.IsNull)
        {
            return false;
        }

        try
        {
            if (result.Length == 0)
            {
                return false;
            }

            return !result[0].IsNull;
        }
        catch
        {
            return null;
        }
    }

    private static string? TryInfoSection(IDatabase redis, string section, ref string? probeError)
    {
        var result = TryExecute(redis, "INFO", out var error, section);
        if (error is not null)
        {
            if (IsConnectionFailure(error))
            {
                probeError ??= Sanitize(error);
            }

            return null;
        }

        if (result is null || result.IsNull)
        {
            return null;
        }

        return result.ToString();
    }

    private static RedisResult? TryExecute(
        IDatabase redis,
        string command,
        out Exception? error,
        params object[] arguments)
    {
        try
        {
            error = null;
            return redis.Execute(command, arguments);
        }
        catch (Exception ex)
        {
            error = ex;
            return null;
        }
    }

    private static string? ReadConfigValue(RedisResult? result)
    {
        if (result is null || result.IsNull)
        {
            return null;
        }

        try
        {
            if (result.Length >= 2)
            {
                var value = result[1];
                return value.IsNull ? null : value.ToString();
            }
        }
        catch
        {
            // Unexpected reply shape: leave the fact unknown.
        }

        return null;
    }

    private static bool? ParseYesNo(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return null;
        }

        if (string.Equals(value.Trim(), "yes", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        if (string.Equals(value.Trim(), "no", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        return null;
    }

    private static bool? ParseEnabled(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return null;
        }

        var trimmed = value.Trim();
        if (trimmed == "1" || string.Equals(trimmed, "yes", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        if (trimmed == "0" || string.Equals(trimmed, "no", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        return null;
    }

    private static bool IsConnectionFailure(Exception ex) =>
        ex is RedisConnectionException or RedisTimeoutException;

    private static string Sanitize(Exception ex)
    {
        var message = ex.Message;
        message = Regex.Replace(
            message,
            @"(?i)(password|passwd|pwd|secret|token)\s*=\s*[^,;\s]+",
            "$1=***");
        message = Regex.Replace(message, @"(?i)redis(s)?://[^\s""']+", "redis://***");
        message = Regex.Replace(message, @"\s+", " ").Trim();
        if (message.Length > 200)
        {
            message = message[..200] + "...";
        }

        return $"{ex.GetType().Name}: {message}";
    }
}
