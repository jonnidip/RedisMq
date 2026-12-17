using System;
using System.Collections.Generic;
using System.Linq;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Server;
using StackExchange.Redis;
using Xunit;

namespace RedisMQ.Redis.Tests;

public sealed class CapabilityProfileTests
{
    private static RedisProbeFacts StandardFacts() => new()
    {
        Host = "localhost",
        RedisVersion = "7.4.12",
        VersionAtLeast7 = true,
        VersionAtLeast62 = true,
        ClusterEnabled = false,
        ConfigAccessible = true,
        MaxMemoryPolicy = "noeviction",
        AofEnabled = true,
        AofFsync = "everysec",
        BlockingCommandsSupported = true,
        LuaSupported = true,
        AutoClaimSupported = true,
    };

    [Fact]
    public void Standard_self_managed_redis_7_classifies_with_ack_window_and_reclaim_command()
    {
        RedisCapabilities capabilities = RedisCapabilityClassifier.Classify(StandardFacts());

        Assert.Equal(RedisDeploymentProfile.Standard, capabilities.Profile);
        Assert.False(capabilities.Experimental);
        Assert.Null(capabilities.Provider);
        Assert.Equal("7.4.12", capabilities.RedisVersion);
        Assert.True(capabilities.VersionAtLeast7);
        Assert.True(capabilities.ClusterEnabled == false);
        Assert.Equal("noeviction", capabilities.MaxMemoryPolicy);
        Assert.True(capabilities.AofEnabled);
        Assert.Equal("everysec", capabilities.AofFsync);
        Assert.Equal(TimeSpan.FromSeconds(1), capabilities.AofAckWindow);
        Assert.Equal("XAUTOCLAIM", capabilities.ReclaimCommand);
        Assert.True(capabilities.BlockingCommandsSupported);
        Assert.True(capabilities.LuaSupported);
        Assert.False(capabilities.UsesLua);
        Assert.False(capabilities.UsesBlockingCommands);
        Assert.False(capabilities.PersistenceGovernedByService);
        Assert.Null(capabilities.ProbeError);
    }

    [Fact]
    public void Aof_ack_window_is_zero_for_always_and_null_when_aof_or_fsync_is_unknown()
    {
        RedisProbeFacts always = StandardFacts() with { AofFsync = "always" };
        Assert.Equal(TimeSpan.Zero, RedisCapabilityClassifier.Classify(always).AofAckWindow);

        RedisProbeFacts disabled = StandardFacts() with { AofEnabled = false };
        Assert.Null(RedisCapabilityClassifier.Classify(disabled).AofAckWindow);

        RedisProbeFacts unknownFsync = StandardFacts() with { AofFsync = null };
        Assert.Null(RedisCapabilityClassifier.Classify(unknownFsync).AofAckWindow);

        RedisProbeFacts noFsync = StandardFacts() with { AofFsync = "no" };
        Assert.Null(RedisCapabilityClassifier.Classify(noFsync).AofAckWindow);
    }

    [Fact]
    public void ElastiCache_host_classifies_managed_experimental_and_service_governed()
    {
        RedisCapabilities capabilities = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                Host = "my.cache.amazonaws.com",
                ProviderHint = "ElastiCache",
                ConfigAccessible = false,
                MaxMemoryPolicy = null,
                AofEnabled = null,
                AofFsync = null,
                BlockingCommandsSupported = null,
                LuaSupported = null,
                AutoClaimSupported = null,
            });

        Assert.Equal(RedisDeploymentProfile.Managed, capabilities.Profile);
        Assert.True(capabilities.Experimental);
        Assert.Equal("ElastiCache", capabilities.Provider);
        Assert.False(capabilities.ConfigAccessible);
        Assert.Null(capabilities.MaxMemoryPolicy);
        Assert.Null(capabilities.AofEnabled);
        Assert.Null(capabilities.AofAckWindow);
        Assert.True(capabilities.PersistenceGovernedByService);
        Assert.Null(capabilities.ProbeError);
    }

    [Fact]
    public void Restricted_config_on_unknown_host_still_classifies_managed()
    {
        RedisCapabilities capabilities = RedisCapabilityClassifier.Classify(
            StandardFacts() with { ConfigAccessible = false, MaxMemoryPolicy = null });

        Assert.Equal(RedisDeploymentProfile.Managed, capabilities.Profile);
        Assert.True(capabilities.Experimental);
        Assert.Null(capabilities.Provider);
        Assert.True(capabilities.PersistenceGovernedByService);
    }

    [Fact]
    public void Upstash_classifies_serverless_and_only_uses_autoclaim_when_confirmed()
    {
        RedisCapabilities confirmed = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                Host = "eu1.upstash.io",
                ProviderHint = "Upstash",
                RedisVersion = "6.2.6",
                VersionAtLeast7 = false,
                VersionAtLeast62 = true,
                AutoClaimSupported = null,
            });
        Assert.Equal(RedisDeploymentProfile.Serverless, confirmed.Profile);
        Assert.True(confirmed.Experimental);
        Assert.Equal("Upstash", confirmed.Provider);
        Assert.Equal("XAUTOCLAIM", confirmed.ReclaimCommand);
        Assert.True(confirmed.PersistenceGovernedByService);

        RedisCapabilities old = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                Host = "eu1.upstash.io",
                ProviderHint = "Upstash",
                RedisVersion = "6.0.20",
                VersionAtLeast7 = false,
                VersionAtLeast62 = false,
                AutoClaimSupported = null,
            });
        Assert.Equal("XCLAIM", old.ReclaimCommand);

        RedisCapabilities unknown = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                Host = "eu1.upstash.io",
                ProviderHint = "Upstash",
                RedisVersion = null,
                VersionAtLeast7 = null,
                VersionAtLeast62 = null,
                AutoClaimSupported = null,
            });
        Assert.Equal("XCLAIM", unknown.ReclaimCommand);
        Assert.Null(unknown.AutoClaimSupported);
    }

    [Fact]
    public void Cluster_precedence_keeps_self_managed_standard_and_provider_managed_experimental()
    {
        RedisCapabilities selfManaged = RedisCapabilityClassifier.Classify(
            StandardFacts() with { ClusterEnabled = true, ClusterState = "ok" });
        Assert.Equal(RedisDeploymentProfile.Cluster, selfManaged.Profile);
        Assert.False(selfManaged.Experimental);
        Assert.False(selfManaged.PersistenceGovernedByService);

        RedisCapabilities hosted = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                ProviderHint = "ElastiCache",
                ConfigAccessible = false,
                ClusterEnabled = true,
                ClusterState = "ok",
            });
        Assert.Equal(RedisDeploymentProfile.Cluster, hosted.Profile);
        Assert.Equal("ElastiCache", hosted.Provider);
        Assert.True(hosted.Experimental);
        Assert.True(hosted.PersistenceGovernedByService);
    }

    [Fact]
    public void Explicit_profile_override_beats_detection()
    {
        RedisCapabilities standard = RedisCapabilityClassifier.Classify(
            StandardFacts() with { ProviderHint = "Upstash" },
            RedisDeploymentProfile.Standard);
        Assert.Equal(RedisDeploymentProfile.Standard, standard.Profile);
        Assert.Equal("Upstash", standard.Provider);
        Assert.True(standard.Experimental);

        RedisCapabilities serverless = RedisCapabilityClassifier.Classify(
            StandardFacts(),
            RedisDeploymentProfile.Serverless);
        Assert.Equal(RedisDeploymentProfile.Serverless, serverless.Profile);
        Assert.True(serverless.Experimental);
        Assert.True(serverless.PersistenceGovernedByService);
    }

    [Fact]
    public void Unsafe_eviction_policies_are_detected_and_noeviction_or_unknown_is_safe()
    {
        Assert.True(RedisCapabilityClassifier.IsUnsafeEvictionPolicy("allkeys-lru"));
        Assert.True(RedisCapabilityClassifier.IsUnsafeEvictionPolicy("volatile-ttl"));
        Assert.True(RedisCapabilityClassifier.IsUnsafeEvictionPolicy("ALLKEYS-RANDOM"));
        Assert.False(RedisCapabilityClassifier.IsUnsafeEvictionPolicy("noeviction"));
        Assert.False(RedisCapabilityClassifier.IsUnsafeEvictionPolicy("NOEVICTION"));
        Assert.False(RedisCapabilityClassifier.IsUnsafeEvictionPolicy(null));
        Assert.False(RedisCapabilityClassifier.IsUnsafeEvictionPolicy(""));
    }

    [Fact]
    public void Version_parser_handles_dotted_versions_and_suffixes()
    {
        Assert.Equal(new Version(7, 4, 12), RedisCapabilityClassifier.ParseVersion("7.4.12"));
        Assert.Equal(new Version(7, 2, 4), RedisCapabilityClassifier.ParseVersion("7.2.4-rc1"));
        Assert.Equal(new Version(6, 2), RedisCapabilityClassifier.ParseVersion("6.2"));
        Assert.Null(RedisCapabilityClassifier.ParseVersion("not-a-version"));
        Assert.Null(RedisCapabilityClassifier.ParseVersion(null));

        string info = "# Server\r\nredis_version:7.4.12\r\nvalkey_version:8.0.1\r\n\r\nredis_mode:standalone\r\n";
        Assert.Equal("7.4.12", RedisCapabilityClassifier.TryParseInfo(info, "redis_version"));
        Assert.Equal("standalone", RedisCapabilityClassifier.TryParseInfo(info, "redis_mode"));
        Assert.Null(RedisCapabilityClassifier.TryParseInfo(info, "missing"));
        Assert.Null(RedisCapabilityClassifier.TryParseInfo(null, "redis_version"));
    }

    [Fact]
    public void Provider_detection_maps_known_cloud_hosts()
    {
        Assert.Equal("Upstash", RedisCapabilityClassifier.DetectProvider("eu1.upstash.io"));
        Assert.Equal("ElastiCache", RedisCapabilityClassifier.DetectProvider("my.cache.amazonaws.com"));
        Assert.Equal("Memorystore", RedisCapabilityClassifier.DetectProvider("10.0.0.1.memorystore.googleapis.com"));
        Assert.Equal("Azure Cache", RedisCapabilityClassifier.DetectProvider("my.redis.cache.windows.net"));
        Assert.Equal("Azure Cache", RedisCapabilityClassifier.DetectProvider("my.redisenterprise.cache.azure.net"));
        Assert.Equal("Redis Cloud", RedisCapabilityClassifier.DetectProvider("my.redislabs.com"));
        Assert.Equal("Redis Cloud", RedisCapabilityClassifier.DetectProvider("my.redislabscloud.com"));
        Assert.Equal("Redis Cloud", RedisCapabilityClassifier.DetectProvider("my.redis-cloud.com"));
        Assert.Null(RedisCapabilityClassifier.DetectProvider("localhost"));
        Assert.Null(RedisCapabilityClassifier.DetectProvider("127.0.0.1"));
        Assert.Null(RedisCapabilityClassifier.DetectProvider(null));
    }

    [Fact]
    public void Probe_returns_profile_and_no_error_against_live_redis()
    {
        IDatabase? db = TryConnectRedis();
        if (db is null)
        {
            return; // Redis unavailable: skip gracefully
        }

        RedisCapabilities capabilities = RedisCapabilityProbe.Probe(db);

        Assert.NotNull(capabilities);
        Assert.Null(capabilities.ProbeError);
        Assert.NotNull(capabilities.ReclaimCommand);
        Assert.False(capabilities.UsesLua);
        Assert.False(capabilities.UsesBlockingCommands);

        bool configWorks;
        try
        {
            db.Execute("CONFIG", "GET", "maxmemory-policy");
            configWorks = true;
        }
        catch (RedisServerException)
        {
            configWorks = false;
        }

        if (configWorks)
        {
            Assert.True(capabilities.ConfigAccessible);
            Assert.NotNull(capabilities.MaxMemoryPolicy);
        }
    }

    [Fact]
    public void Gate_reports_probe_failure()
    {
        RedisCapabilities capabilities = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                ProbeError = "RedisConnectionException: Redis endpoint is not connected",
                ConfigAccessible = null,
                AofEnabled = null,
            });

        RedisDurabilityIssue issue = Assert.Single(RedisDurabilityGate.Evaluate(capabilities));
        Assert.Equal(RedisDurabilityIssueKind.ProbeFailed, issue.Kind);
        Assert.Contains("not connected", issue.Detail);
    }

    [Fact]
    public void Gate_reports_eviction_policy_for_any_profile()
    {
        RedisCapabilities managed = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                ProviderHint = "ElastiCache",
                ConfigAccessible = true,
                MaxMemoryPolicy = "allkeys-lru",
                AofEnabled = null,
                AofFsync = null,
            });

        RedisDurabilityIssue issue = Assert.Single(RedisDurabilityGate.Evaluate(managed));
        Assert.Equal(RedisDurabilityIssueKind.Eviction, issue.Kind);
        Assert.Contains("allkeys-lru", issue.Detail);

        RedisCapabilities safe = RedisCapabilityClassifier.Classify(
            StandardFacts() with { MaxMemoryPolicy = "noeviction" });
        Assert.Empty(RedisDurabilityGate.Evaluate(safe));
    }

    [Fact]
    public void Gate_requires_aof_for_standard_and_self_managed_cluster()
    {
        RedisCapabilities standardDisabled = RedisCapabilityClassifier.Classify(
            StandardFacts() with { AofEnabled = false });
        RedisDurabilityIssue standardIssue = Assert.Single(
            RedisDurabilityGate.Evaluate(standardDisabled));
        Assert.Equal(RedisDurabilityIssueKind.MissingAof, standardIssue.Kind);

        RedisCapabilities standardNoFsync = RedisCapabilityClassifier.Classify(
            StandardFacts() with { AofFsync = "no" });
        Assert.Equal(
            RedisDurabilityIssueKind.MissingAof,
            Assert.Single(RedisDurabilityGate.Evaluate(standardNoFsync)).Kind);

        RedisCapabilities clusterDisabled = RedisCapabilityClassifier.Classify(
            StandardFacts() with { ClusterEnabled = true, ClusterState = "ok", AofEnabled = false });
        RedisDurabilityIssue clusterIssue = Assert.Single(
            RedisDurabilityGate.Evaluate(clusterDisabled));
        Assert.Equal(RedisDurabilityIssueKind.ClusterNonAof, clusterIssue.Kind);

        RedisCapabilities clusterNoFsync = RedisCapabilityClassifier.Classify(
            StandardFacts() with { ClusterEnabled = true, ClusterState = "ok", AofFsync = "no" });
        Assert.Equal(
            RedisDurabilityIssueKind.ClusterNonAof,
            Assert.Single(RedisDurabilityGate.Evaluate(clusterNoFsync)).Kind);
    }

    [Fact]
    public void Gate_skips_aof_checks_when_the_cloud_service_governs_persistence()
    {
        RedisCapabilities managed = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                ProviderHint = "ElastiCache",
                ConfigAccessible = false,
                AofEnabled = false,
                AofFsync = null,
            });
        Assert.Empty(RedisDurabilityGate.Evaluate(managed));

        RedisCapabilities serverless = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                ProviderHint = "Upstash",
                ConfigAccessible = false,
                AofEnabled = false,
                AofFsync = null,
            });
        Assert.Empty(RedisDurabilityGate.Evaluate(serverless));

        RedisCapabilities hostedCluster = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                ProviderHint = "ElastiCache",
                ConfigAccessible = false,
                ClusterEnabled = true,
                ClusterState = "ok",
                AofEnabled = false,
                AofFsync = null,
            });
        Assert.Empty(RedisDurabilityGate.Evaluate(hostedCluster));
    }

    [Fact]
    public void Gate_refuse_throws_with_profile_and_remediation()
    {
        RedisCapabilities capabilities = RedisCapabilityClassifier.Classify(
            StandardFacts() with { AofEnabled = false });

        BrokerConfigurationException ex = Assert.Throws<BrokerConfigurationException>(
            () => RedisDurabilityGate.Enforce(
                capabilities, RedisDurabilityPolicy.Refuse, new BrokerDiagnostics("gate")));

        Assert.Contains("standard", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("appendfsync", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("Warn", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Gate_warn_logs_warning_and_off_is_silent()
    {
        RedisCapabilities capabilities = RedisCapabilityClassifier.Classify(
            StandardFacts() with { AofEnabled = false });

        var sink = new RedisRecordingLogSink();
        using var diag = new BrokerDiagnostics("gate-warn", sink);
        RedisDurabilityGate.Enforce(capabilities, RedisDurabilityPolicy.Warn, diag);

        BrokerLogEntry warning = Assert.Single(sink.Entries);
        Assert.Equal(BrokerLogEvent.RedisDurabilityWarning, warning.Event);
        Assert.Equal(BrokerLogLevel.Warning, warning.Level);
        Assert.NotNull(warning.Data);
        Assert.Contains(warning.Data!, pair => pair.Key == "profile" && pair.Value as string == "standard");
        Assert.Contains(warning.Data!, pair => pair.Key == "issues"
            && (pair.Value as string)!.Contains(nameof(RedisDurabilityIssueKind.MissingAof)));

        var offSink = new RedisRecordingLogSink();
        using var offDiag = new BrokerDiagnostics("gate-off", offSink);
        RedisDurabilityGate.Enforce(capabilities, RedisDurabilityPolicy.Off, offDiag);
        Assert.Empty(offSink.Entries);

        var cleanSink = new RedisRecordingLogSink();
        using var cleanDiag = new BrokerDiagnostics("gate-clean", cleanSink);
        RedisCapabilities safe = RedisCapabilityClassifier.Classify(StandardFacts());
        RedisDurabilityGate.Enforce(safe, RedisDurabilityPolicy.Warn, cleanDiag);
        Assert.Empty(cleanSink.Entries);
    }

    [Fact]
    public async Task Engine_without_database_has_no_capabilities_or_health_profile()
    {
        await using var engine = new RedisStreamRouteEngine(null!, ["/"], replayOnStart: false);
        EngineHealth health = engine.GetEngineHealth();

        Assert.Null(engine.Capabilities);
        Assert.Null(health.Profile);
        Assert.Null(health.ProfileExperimental);
    }

    [Fact]
    public async Task Engine_probes_capabilities_logs_profile_and_surfaces_health()
    {
        IDatabase? db = TryConnectRedis();
        if (db is null)
        {
            return; // Redis unavailable: skip gracefully
        }

        var sink = new RedisRecordingLogSink();
        using var diag = new BrokerDiagnostics("profile-engine", sink);
        string vhost = $"/profile-{Guid.NewGuid():N}";
        await using var engine = new RedisStreamRouteEngine(
            db,
            [vhost],
            replayOnStart: false,
            enforceEvictionGate: false,
            diagnostics: diag);

        RedisCapabilities? capabilities = engine.Capabilities;
        Assert.NotNull(capabilities);
        Assert.Null(capabilities!.ProbeError);
        EngineHealth health = engine.GetEngineHealth();
        Assert.Equal(capabilities.Profile.ToString().ToLowerInvariant(), health.Profile);
        Assert.Equal(capabilities.Experimental, health.ProfileExperimental);

        BrokerLogEntry detected = Assert.Single(
            sink.Entries, entry => entry.Event == BrokerLogEvent.RedisProfileDetected);
        Assert.Equal(BrokerLogLevel.Information, detected.Level);
        Assert.Contains(detected.Data!, pair => pair.Key == "profile"
            && pair.Value as string == health.Profile);
    }

    private static IDatabase? TryConnectRedis()
    {
        try
        {
            var connectTask = ConnectionMultiplexer.ConnectAsync("127.0.0.1:6379");
            if (connectTask.Wait(TimeSpan.FromSeconds(2)))
            {
                return connectTask.Result.GetDatabase();
            }
        }
        catch
        {
            // Redis unavailable
        }

        return null;
    }
}
