using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Server;

namespace RedisMQ.Redis;

/// <summary>
/// Startup durability gate. Evaluates probed capabilities into concrete issues and
/// either refuses startup, logs a warning, or stays silent depending on policy.
/// </summary>
public static class RedisDurabilityGate
{
    public static IReadOnlyList<RedisDurabilityIssue> Evaluate(RedisCapabilities capabilities)
    {
        ArgumentNullException.ThrowIfNull(capabilities);

        List<RedisDurabilityIssue> issues = [];
        AddProbeFailureIssue(capabilities, issues);
        AddEvictionIssue(capabilities, issues);
        AddMissingAofIssue(capabilities, issues);
        AddClusterNonAofIssue(capabilities, issues);
        return issues;
    }

    private static void AddProbeFailureIssue(
        RedisCapabilities capabilities,
        List<RedisDurabilityIssue> issues)
    {
        if (string.IsNullOrWhiteSpace(capabilities.ProbeError))
        {
            return;
        }

        issues.Add(new RedisDurabilityIssue(
            RedisDurabilityIssueKind.ProbeFailed,
            $"Capability probe failed ({capabilities.ProbeError}); ensure Redis is reachable " +
            "before starting or set the durability policy to Warn or Off."));
    }

    private static void AddEvictionIssue(
        RedisCapabilities capabilities,
        List<RedisDurabilityIssue> issues)
    {
        if (!RedisCapabilityClassifier.IsUnsafeEvictionPolicy(capabilities.MaxMemoryPolicy))
        {
            return;
        }

        issues.Add(new RedisDurabilityIssue(
            RedisDurabilityIssueKind.Eviction,
            $"maxmemory-policy '{capabilities.MaxMemoryPolicy}' may evict durable data; " +
            "set maxmemory-policy noeviction."));
    }

    private static bool IsAofUnsafe(RedisCapabilities capabilities) =>
        capabilities.AofEnabled == false
        || string.Equals(capabilities.AofFsync, "no", StringComparison.OrdinalIgnoreCase);

    private static void AddMissingAofIssue(
        RedisCapabilities capabilities,
        List<RedisDurabilityIssue> issues)
    {
        if (!IsAofUnsafe(capabilities)
            || capabilities.Profile != RedisDeploymentProfile.Standard)
        {
            return;
        }

        issues.Add(new RedisDurabilityIssue(
            RedisDurabilityIssueKind.MissingAof,
            "AOF persistence is disabled or appendfsync is 'no', so publisher confirms have " +
            "no bounded acknowledgement window; enable appendonly yes with appendfsync " +
            "everysec or always."));
    }

    private static void AddClusterNonAofIssue(
        RedisCapabilities capabilities,
        List<RedisDurabilityIssue> issues)
    {
        if (!IsAofUnsafe(capabilities)
            || capabilities.Profile != RedisDeploymentProfile.Cluster
            || capabilities.PersistenceGovernedByService)
        {
            return;
        }

        issues.Add(new RedisDurabilityIssue(
            RedisDurabilityIssueKind.ClusterNonAof,
            "This self-managed Redis cluster has no AOF durability, so TTL-limited data can " +
            "be lost on failover; enable appendonly yes with appendfsync everysec or always."));
    }

    internal static void Enforce(
        RedisCapabilities capabilities,
        RedisDurabilityPolicy policy,
        BrokerDiagnostics diagnostics)
    {
        if (policy == RedisDurabilityPolicy.Off)
        {
            return;
        }

        var issues = Evaluate(capabilities);
        if (issues.Count == 0)
        {
            return;
        }

        var profile = capabilities.Profile.ToString().ToLowerInvariant();
        var details = string.Join(" ", issues.Select(issue => issue.Detail));
        var message =
            $"Redis profile '{profile}' failed the durability gate: {details} " +
            "Configure Redis safely or set the durability policy to Warn or Off.";

        if (policy == RedisDurabilityPolicy.Refuse)
        {
            throw new BrokerConfigurationException(message);
        }

        if (diagnostics.IsLogEnabled(BrokerLogLevel.Warning))
        {
            diagnostics.WriteLog(
                BrokerLogLevel.Warning,
                BrokerLogEvent.RedisDurabilityWarning,
                message,
                data:
                [
                    new KeyValuePair<string, object?>("profile", profile),
                    new KeyValuePair<string, object?>(
                        "issues",
                        string.Join(",", issues.Select(issue => issue.Kind.ToString()))),
                ]);
        }
    }
}
