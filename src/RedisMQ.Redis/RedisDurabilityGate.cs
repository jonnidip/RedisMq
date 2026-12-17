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

        if (!string.IsNullOrWhiteSpace(capabilities.ProbeError))
        {
            issues.Add(new RedisDurabilityIssue(
                RedisDurabilityIssueKind.ProbeFailed,
                $"Capability probe failed ({capabilities.ProbeError}); ensure Redis is reachable " +
                "before starting or set the durability policy to Warn or Off."));
        }

        if (RedisCapabilityClassifier.IsUnsafeEvictionPolicy(capabilities.MaxMemoryPolicy))
        {
            issues.Add(new RedisDurabilityIssue(
                RedisDurabilityIssueKind.Eviction,
                $"maxmemory-policy '{capabilities.MaxMemoryPolicy}' may evict durable data; " +
                "set maxmemory-policy noeviction."));
        }

        bool aofUnsafe = capabilities.AofEnabled == false
            || string.Equals(capabilities.AofFsync, "no", StringComparison.OrdinalIgnoreCase);

        if (aofUnsafe && capabilities.Profile == RedisDeploymentProfile.Standard)
        {
            issues.Add(new RedisDurabilityIssue(
                RedisDurabilityIssueKind.MissingAof,
                "AOF persistence is disabled or appendfsync is 'no', so publisher confirms have " +
                "no bounded acknowledgement window; enable appendonly yes with appendfsync " +
                "everysec or always."));
        }

        if (aofUnsafe
            && capabilities.Profile == RedisDeploymentProfile.Cluster
            && !capabilities.PersistenceGovernedByService)
        {
            issues.Add(new RedisDurabilityIssue(
                RedisDurabilityIssueKind.ClusterNonAof,
                "This self-managed Redis cluster has no AOF durability, so TTL-limited data can " +
                "be lost on failover; enable appendonly yes with appendfsync everysec or always."));
        }

        return issues;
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

        IReadOnlyList<RedisDurabilityIssue> issues = Evaluate(capabilities);
        if (issues.Count == 0)
        {
            return;
        }

        string profile = capabilities.Profile.ToString().ToLowerInvariant();
        string details = string.Join(" ", issues.Select(issue => issue.Detail));
        string message =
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
