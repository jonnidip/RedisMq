using System.Reflection;
using System.Net.Sockets;
using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Memory;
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
        var capabilities = RedisCapabilityClassifier.Classify(StandardFacts());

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
        var always = StandardFacts() with { AofFsync = "always" };
        Assert.Equal(TimeSpan.Zero, RedisCapabilityClassifier.Classify(always).AofAckWindow);

        var disabled = StandardFacts() with { AofEnabled = false };
        Assert.Null(RedisCapabilityClassifier.Classify(disabled).AofAckWindow);

        var unknownFsync = StandardFacts() with { AofFsync = null };
        Assert.Null(RedisCapabilityClassifier.Classify(unknownFsync).AofAckWindow);

        var noFsync = StandardFacts() with { AofFsync = "no" };
        Assert.Null(RedisCapabilityClassifier.Classify(noFsync).AofAckWindow);
    }

    [Fact]
    public void ElastiCache_host_classifies_managed_experimental_and_service_governed()
    {
        var capabilities = RedisCapabilityClassifier.Classify(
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
        var capabilities = RedisCapabilityClassifier.Classify(
            StandardFacts() with { ConfigAccessible = false, MaxMemoryPolicy = null });

        Assert.Equal(RedisDeploymentProfile.Managed, capabilities.Profile);
        Assert.True(capabilities.Experimental);
        Assert.Null(capabilities.Provider);
        Assert.True(capabilities.PersistenceGovernedByService);
    }

    [Fact]
    public void Upstash_classifies_serverless_and_only_uses_autoclaim_when_confirmed()
    {
        var confirmed = RedisCapabilityClassifier.Classify(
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

        var old = RedisCapabilityClassifier.Classify(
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

        var unknown = RedisCapabilityClassifier.Classify(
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
        var selfManaged = RedisCapabilityClassifier.Classify(
            StandardFacts() with { ClusterEnabled = true, ClusterState = "ok" });
        Assert.Equal(RedisDeploymentProfile.Cluster, selfManaged.Profile);
        Assert.False(selfManaged.Experimental);
        Assert.False(selfManaged.PersistenceGovernedByService);

        var hosted = RedisCapabilityClassifier.Classify(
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
        var standard = RedisCapabilityClassifier.Classify(
            StandardFacts() with { ProviderHint = "Upstash" },
            RedisDeploymentProfile.Standard);
        Assert.Equal(RedisDeploymentProfile.Standard, standard.Profile);
        Assert.Equal("Upstash", standard.Provider);
        Assert.True(standard.Experimental);

        var serverless = RedisCapabilityClassifier.Classify(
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

        var info = "# Server\r\nredis_version:7.4.12\r\nvalkey_version:8.0.1\r\n\r\nredis_mode:standalone\r\n";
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
        var db = TryConnectRedis();
        var capabilities = RedisCapabilityProbe.Probe(db);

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
        var capabilities = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                ProbeError = "RedisConnectionException: Redis endpoint is not connected",
                ConfigAccessible = null,
                AofEnabled = null,
            });

        var issue = Assert.Single(RedisDurabilityGate.Evaluate(capabilities));
        Assert.Equal(RedisDurabilityIssueKind.ProbeFailed, issue.Kind);
        Assert.Contains("not connected", issue.Detail);
    }

    [Fact]
    public void Gate_reports_eviction_policy_for_any_profile()
    {
        var managed = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                ProviderHint = "ElastiCache",
                ConfigAccessible = true,
                MaxMemoryPolicy = "allkeys-lru",
                AofEnabled = null,
                AofFsync = null,
            });

        var issue = Assert.Single(RedisDurabilityGate.Evaluate(managed));
        Assert.Equal(RedisDurabilityIssueKind.Eviction, issue.Kind);
        Assert.Contains("allkeys-lru", issue.Detail);

        var safe = RedisCapabilityClassifier.Classify(
            StandardFacts() with { MaxMemoryPolicy = "noeviction" });
        Assert.Empty(RedisDurabilityGate.Evaluate(safe));
    }

    [Fact]
    public void Gate_requires_aof_for_standard_and_self_managed_cluster()
    {
        var standardDisabled = RedisCapabilityClassifier.Classify(
            StandardFacts() with { AofEnabled = false });
        var standardIssue = Assert.Single(
            RedisDurabilityGate.Evaluate(standardDisabled));
        Assert.Equal(RedisDurabilityIssueKind.MissingAof, standardIssue.Kind);

        var standardNoFsync = RedisCapabilityClassifier.Classify(
            StandardFacts() with { AofFsync = "no" });
        Assert.Equal(
            RedisDurabilityIssueKind.MissingAof,
            Assert.Single(RedisDurabilityGate.Evaluate(standardNoFsync)).Kind);

        var clusterDisabled = RedisCapabilityClassifier.Classify(
            StandardFacts() with { ClusterEnabled = true, ClusterState = "ok", AofEnabled = false });
        var clusterIssue = Assert.Single(
            RedisDurabilityGate.Evaluate(clusterDisabled));
        Assert.Equal(RedisDurabilityIssueKind.ClusterNonAof, clusterIssue.Kind);

        var clusterNoFsync = RedisCapabilityClassifier.Classify(
            StandardFacts() with { ClusterEnabled = true, ClusterState = "ok", AofFsync = "no" });
        Assert.Equal(
            RedisDurabilityIssueKind.ClusterNonAof,
            Assert.Single(RedisDurabilityGate.Evaluate(clusterNoFsync)).Kind);
    }

    [Fact]
    public void Gate_skips_aof_checks_when_the_cloud_service_governs_persistence()
    {
        var managed = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                ProviderHint = "ElastiCache",
                ConfigAccessible = false,
                AofEnabled = false,
                AofFsync = null,
            });
        Assert.Empty(RedisDurabilityGate.Evaluate(managed));

        var serverless = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                ProviderHint = "Upstash",
                ConfigAccessible = false,
                AofEnabled = false,
                AofFsync = null,
            });
        Assert.Empty(RedisDurabilityGate.Evaluate(serverless));

        var hostedCluster = RedisCapabilityClassifier.Classify(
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
        var capabilities = RedisCapabilityClassifier.Classify(
            StandardFacts() with { AofEnabled = false });

        var ex = Assert.Throws<BrokerConfigurationException>(
            () => RedisDurabilityGate.Enforce(
                capabilities, RedisDurabilityPolicy.Refuse, new BrokerDiagnostics("gate")));

        Assert.Contains("standard", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("appendfsync", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("Warn", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Gate_warn_logs_warning_and_off_is_silent()
    {
        var capabilities = RedisCapabilityClassifier.Classify(
            StandardFacts() with { AofEnabled = false });

        var sink = new RedisRecordingLogSink();
        using var diag = new BrokerDiagnostics("gate-warn", sink);
        RedisDurabilityGate.Enforce(capabilities, RedisDurabilityPolicy.Warn, diag);

        var warning = Assert.Single(sink.Entries);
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
        var safe = RedisCapabilityClassifier.Classify(StandardFacts());
        RedisDurabilityGate.Enforce(safe, RedisDurabilityPolicy.Warn, cleanDiag);
        Assert.Empty(cleanSink.Entries);
    }

    [Fact]
    public async Task Engine_without_database_has_no_capabilities_or_health_profile()
    {
        await using var engine = new RedisStreamRouteEngine(null!, ["/"], replayOnStart: false);
        var health = engine.GetEngineHealth();

        Assert.Null(engine.Capabilities);
        Assert.Null(health.Profile);
        Assert.Null(health.ProfileExperimental);
    }

    [Fact]
    public async Task Engine_probes_capabilities_logs_profile_and_surfaces_health()
    {
        var db = TryConnectRedis();
        var sink = new RedisRecordingLogSink();
        using var diag = new BrokerDiagnostics("profile-engine", sink);
        var vhost = $"/profile-{Guid.NewGuid():N}";
        await using var engine = new RedisStreamRouteEngine(
            db,
            [vhost],
            replayOnStart: false,
            enforceEvictionGate: false,
            diagnostics: diag);

        var capabilities = engine.Capabilities;
        Assert.NotNull(capabilities);
        Assert.Null(capabilities.ProbeError);
        var health = engine.GetEngineHealth();
        Assert.Equal(capabilities.Profile.ToString().ToLowerInvariant(), health.Profile);
        Assert.Equal(capabilities.Experimental, health.ProfileExperimental);

        var detected = Assert.Single(
            sink.Entries, entry => entry.Event == BrokerLogEvent.RedisProfileDetected);
        Assert.Equal(BrokerLogLevel.Information, detected.Level);
        Assert.Contains(detected.Data!, pair => pair.Key == "profile"
            && pair.Value as string == health.Profile);
    }

    [Fact]
    public void Probe_denied_config_falls_back_to_info_and_classifies_managed()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            switch (command.ToUpperInvariant())
            {
                case "PING":
                    return Text("PONG");
                case "INFO":
                    return InfoReply(args);
                case "CLUSTER":
                    return Text("cluster_enabled:0");
                case "CONFIG":
                    throw new RedisServerException(
                        "NOPERM this user has no permissions to run the 'config' command");
                case "COMMAND":
                    return CommandPresent();
                default:
                    return null;
            }
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(RedisDeploymentProfile.Managed, capabilities.Profile);
        Assert.True(capabilities.Experimental);
        Assert.False(capabilities.ConfigAccessible);
        Assert.Null(capabilities.ProbeError);
        Assert.Equal("noeviction", capabilities.MaxMemoryPolicy);
        Assert.True(capabilities.AofEnabled);
        Assert.Null(capabilities.AofFsync);
        Assert.Null(capabilities.AofAckWindow);
        Assert.True(capabilities.PersistenceGovernedByService);
        Assert.Empty(RedisDurabilityGate.Evaluate(capabilities));
    }

    [Fact]
    public void Probe_denied_cluster_info_falls_back_to_info_cluster()
    {
        var clusterInfoCalls = 0;
        var db = ScriptedRedis.Create((command, args) =>
        {
            switch (command.ToUpperInvariant())
            {
                case "PING":
                    return Text("PONG");
                case "INFO":
                    if (args.Length > 0 && args[0]?.ToString() == "cluster")
                    {
                        clusterInfoCalls++;
                        return Text("cluster_enabled:1\r\ncluster_state:ok\r\n");
                    }

                    return InfoReply(args);
                case "CLUSTER":
                    throw new RedisServerException(
                        "NOPERM this user has no permissions to run the 'cluster' command");
                case "CONFIG":
                    return ConfigReply(args);
                case "COMMAND":
                    return CommandPresent();
                default:
                    return null;
            }
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(1, clusterInfoCalls);
        Assert.Equal(RedisDeploymentProfile.Cluster, capabilities.Profile);
        Assert.True(capabilities.ClusterEnabled);
        Assert.Equal("ok", capabilities.ClusterState);
        Assert.Null(capabilities.ProbeError);
    }

    [Fact]
    public void Probe_config_connection_failure_leaves_config_unknown_and_records_probe_error()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            switch (command.ToUpperInvariant())
            {
                case "PING":
                    return Text("PONG");
                case "INFO":
                    return InfoReply(args);
                case "CLUSTER":
                    return Text("cluster_enabled:0");
                case "CONFIG":
                    throw new RedisConnectionException(
                        ConnectionFailureType.SocketFailure, "socket failure");
                case "COMMAND":
                    return CommandPresent();
                default:
                    return null;
            }
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(RedisDeploymentProfile.Standard, capabilities.Profile);
        Assert.False(capabilities.Experimental);
        Assert.Null(capabilities.ConfigAccessible);
        Assert.NotNull(capabilities.ProbeError);
        Assert.Contains("RedisConnectionException", capabilities.ProbeError);
        Assert.Equal("noeviction", capabilities.MaxMemoryPolicy);
        Assert.True(capabilities.AofEnabled);
        var issue = Assert.Single(RedisDurabilityGate.Evaluate(capabilities));
        Assert.Equal(RedisDurabilityIssueKind.ProbeFailed, issue.Kind);
    }

    [Fact]
    public void Probe_denied_command_info_leaves_command_facts_unknown_and_uses_version_fallback()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            switch (command.ToUpperInvariant())
            {
                case "PING":
                    return Text("PONG");
                case "INFO":
                    return InfoReply(args, version: "6.0.20");
                case "CLUSTER":
                    return Text("cluster_enabled:0");
                case "CONFIG":
                    return ConfigReply(args);
                case "COMMAND":
                    throw new RedisServerException("NOPERM COMMAND is disabled");
                default:
                    return null;
            }
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(RedisDeploymentProfile.Standard, capabilities.Profile);
        Assert.True(capabilities.ConfigAccessible);
        Assert.Null(capabilities.ProbeError);
        Assert.False(capabilities.VersionAtLeast7);
        Assert.Null(capabilities.BlockingCommandsSupported);
        Assert.Null(capabilities.LuaSupported);
        Assert.False(capabilities.AutoClaimSupported);
        Assert.Equal("XCLAIM", capabilities.ReclaimCommand);
        Assert.Equal(TimeSpan.FromSeconds(1), capabilities.AofAckWindow);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Probe_command_info_null_or_empty_entry_marks_unsupported_and_errors_unknown(
        bool emptyEntry)
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            switch (command.ToUpperInvariant())
            {
                case "PING":
                    return Text("PONG");
                case "INFO":
                    if (args.Length > 0 && args[0]?.ToString() == "server")
                    {
                        return Text("redis_mode:standalone\r\n");
                    }

                    return InfoReply(args);
                case "CLUSTER":
                    return Text("cluster_enabled:0");
                case "CONFIG":
                    return ConfigReply(args);
                case "COMMAND":
                    return args[1]?.ToString() switch
                    {
                        "BLPOP" or "XAUTOCLAIM" => CommandAbsent(emptyEntry),
                        "EVAL" => throw new RedisServerException("ERR command lookup unavailable"),
                        _ => CommandPresent(),
                    };
                default:
                    return null;
            }
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Null(capabilities.ProbeError);
        Assert.False(capabilities.BlockingCommandsSupported);
        Assert.Null(capabilities.LuaSupported);
        Assert.False(capabilities.AutoClaimSupported);
        Assert.Equal("XCLAIM", capabilities.ReclaimCommand);
    }

    [Fact]
    public void Probe_treats_unexpected_config_replies_and_endpoint_failures_as_unknown()
    {
        var db = ScriptedRedis.Create((command, args) => command.ToUpperInvariant() switch
        {
            "PING" => Text("PONG"),
            "INFO" => InfoReply(args),
            "CLUSTER" => Text("cluster_enabled:0"),
            "CONFIG" => Text("unexpected-scalar-reply"),
            "COMMAND" => CommandPresent(),
            _ => null,
        });
        ((IScriptedMultiplexer)db.Multiplexer).ThrowOnGetEndPoints = true;

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.True(capabilities.ConfigAccessible);
        Assert.Equal("noeviction", capabilities.MaxMemoryPolicy);
        Assert.True(capabilities.AofEnabled);
        Assert.Null(capabilities.AofFsync);

        var hostless = ScriptedRedis.Create((command, args) => command.ToUpperInvariant() switch
        {
            "PING" => Text("PONG"),
            "INFO" => InfoReply(args),
            "CLUSTER" => Text("cluster_enabled:0"),
            "CONFIG" => ConfigReply(args),
            "COMMAND" => CommandPresent(),
            _ => null,
        }, host: null);
        var hostlessCapabilities = RedisCapabilityProbe.Probe(hostless);

        Assert.True(hostlessCapabilities.ConfigAccessible);
        Assert.Equal("noeviction", hostlessCapabilities.MaxMemoryPolicy);
    }

    [Fact]
    public void Restricted_config_on_self_managed_cluster_skips_aof_gate()
    {
        var capabilities = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                ClusterEnabled = true,
                ClusterState = "ok",
                ProviderHint = null,
                ConfigAccessible = false,
                MaxMemoryPolicy = null,
                AofEnabled = false,
                AofFsync = null,
            });

        Assert.Equal(RedisDeploymentProfile.Cluster, capabilities.Profile);
        Assert.True(capabilities.PersistenceGovernedByService);
        Assert.Empty(RedisDurabilityGate.Evaluate(capabilities));
    }

    [Fact]
    public void Gate_aggregates_eviction_and_missing_aof_issues_in_refusal()
    {
        var capabilities = RedisCapabilityClassifier.Classify(
            StandardFacts() with
            {
                MaxMemoryPolicy = "allkeys-lru",
                AofEnabled = false,
            });

        var issues = RedisDurabilityGate.Evaluate(capabilities);
        Assert.Equal(2, issues.Count);
        Assert.Contains(issues, issue => issue.Kind == RedisDurabilityIssueKind.Eviction);
        Assert.Contains(issues, issue => issue.Kind == RedisDurabilityIssueKind.MissingAof);

        var ex = Assert.Throws<BrokerConfigurationException>(
            () => RedisDurabilityGate.Enforce(
                capabilities, RedisDurabilityPolicy.Refuse, new BrokerDiagnostics("gate-multi")));
        Assert.Contains("allkeys-lru", ex.Message);
        Assert.Contains("appendonly", ex.Message);
    }

    [Fact]
    public async Task Engine_refuses_unsafe_capabilities_by_default_and_warn_logs_all_issues()
    {
        var db = ScriptedRedis.Create(UnsafeHandler);
        var refuseSink = new RedisRecordingLogSink();
        using var refuseDiag = new BrokerDiagnostics("engine-refuse", refuseSink);

        var ex = Assert.Throws<BrokerConfigurationException>(
            () => new RedisStreamRouteEngine(
                db, ["/"], replayOnStart: false, diagnostics: refuseDiag));
        Assert.Contains("allkeys-lru", ex.Message);
        Assert.Contains("appendonly", ex.Message);
        Assert.DoesNotContain(
            refuseSink.Entries, entry => entry.Event == BrokerLogEvent.RedisDurabilityWarning);

        var warnSink = new RedisRecordingLogSink();
        using var warnDiag = new BrokerDiagnostics("engine-warn", warnSink);
        await using var engine = new RedisStreamRouteEngine(
            db,
            ["/"],
            replayOnStart: false,
            diagnostics: warnDiag,
            capabilityOptions: new RedisCapabilityOptions
            {
                DurabilityPolicy = RedisDurabilityPolicy.Warn,
            });

        Assert.NotNull(engine.Capabilities);
        var health = engine.GetEngineHealth();
        Assert.Equal("standard", health.Profile);
        Assert.False(health.ProfileExperimental);
        Assert.Contains(
            warnSink.Entries,
            entry => entry.Event == BrokerLogEvent.RedisProfileDetected
                && entry.Level == BrokerLogLevel.Information);
        var warning = Assert.Single(
            warnSink.Entries, entry => entry.Event == BrokerLogEvent.RedisDurabilityWarning);
        Assert.Equal(BrokerLogLevel.Warning, warning.Level);
        Assert.Contains(
            warning.Data!,
            pair => pair.Key == "issues"
                && (pair.Value as string)!.Contains(nameof(RedisDurabilityIssueKind.Eviction))
                && (pair.Value as string)!.Contains(nameof(RedisDurabilityIssueKind.MissingAof)));
    }

    [Fact]
    public async Task Engine_profile_override_is_exposed_and_controls_durability_gate()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            switch (command.ToUpperInvariant())
            {
                case "PING":
                    return Text("PONG");
                case "INFO":
                    return InfoReply(args);
                case "CLUSTER":
                    return Text("cluster_enabled:0");
                case "CONFIG":
                    return args[1]?.ToString() switch
                    {
                        "maxmemory-policy" => ConfigPair("maxmemory-policy", "noeviction"),
                        "appendonly" => ConfigPair("appendonly", "no"),
                        "appendfsync" => ConfigPair("appendfsync", "no"),
                        _ => null,
                    };
                case "COMMAND":
                    return CommandPresent();
                default:
                    return null;
            }
        });

        var exception = Assert.Throws<BrokerConfigurationException>(
            () => new RedisStreamRouteEngine(db, ["/"], replayOnStart: false));
        Assert.Contains("standard", exception.Message);
        Assert.Contains("AOF persistence is disabled", exception.Message);

        await using var engine = new RedisStreamRouteEngine(
            db,
            ["/"],
            replayOnStart: false,
            capabilityOptions: new RedisCapabilityOptions
            {
                Profile = RedisDeploymentProfile.Managed,
            });

        Assert.NotNull(engine.Capabilities);
        Assert.Equal(RedisDeploymentProfile.Managed, engine.Capabilities!.Profile);
        Assert.False(engine.Capabilities.AofEnabled);
        Assert.True(engine.Capabilities.PersistenceGovernedByService);
        var health = engine.GetEngineHealth();
        Assert.Equal("managed", health.Profile);
        Assert.True(health.ProfileExperimental);
    }

    [Fact]
    public async Task Engine_xack_command_does_not_append_a_null_argument()
    {
        var xackArguments = new TaskCompletionSource<object[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("XACK", StringComparison.OrdinalIgnoreCase))
            {
                xackArguments.TrySetResult(args);
                return null;
            }

            return UnsafeHandler(command, args);
        });
        await using var engine = new RedisStreamRouteEngine(
            db, ["/"], replayOnStart: false, enforceEvictionGate: false);
        engine.DeclareQueue(new QueueInfo("/", "q"));
        var receipt = engine.Enqueue("/", "q", new ContentProperties(), [1], "", "q");
        Assert.True(await receipt.Durable);

        Assert.Equal(
            GetClaimOutcome.Claimed,
            engine.TryClaimForGet("/", "q", out var claimed, out _));
        engine.Acknowledge("/", "q", claimed!);

        var args = await xackArguments.Task.WaitAsync(
            TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Equal(3, args.Length);
        Assert.Equal(RedisKeys.QueueKey("/", "q"), args[0]);
        Assert.Equal("redismq:/:q", args[1]);
        Assert.False(args[2] is null);
    }

    [Fact]
    public async Task Engine_enforceEvictionGate_false_overrides_refuse_policy()
    {
        var db = ScriptedRedis.Create(UnsafeHandler);
        var sink = new RedisRecordingLogSink();
        using var diag = new BrokerDiagnostics("engine-opt-out", sink);

        await using var engine = new RedisStreamRouteEngine(
            db,
            ["/"],
            replayOnStart: false,
            enforceEvictionGate: false,
            diagnostics: diag);

        Assert.NotNull(engine.Capabilities);
        Assert.Equal("allkeys-lru", engine.Capabilities!.MaxMemoryPolicy);
        Assert.Equal("standard", engine.GetEngineHealth().Profile);
        Assert.DoesNotContain(
            sink.Entries, entry => entry.Event == BrokerLogEvent.RedisDurabilityWarning);
    }

    [Fact]
    public async Task Engine_probe_connection_failure_after_partial_detection_omits_profile_from_health_and_detection_log()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            switch (command.ToUpperInvariant())
            {
                case "PING":
                    return Text("PONG");
                case "INFO":
                    return InfoReply(args);
                case "CLUSTER":
                    return Text("cluster_enabled:0");
                case "CONFIG":
                    throw new RedisConnectionException(
                        ConnectionFailureType.SocketFailure, "socket failure");
                case "COMMAND":
                    return CommandPresent();
                default:
                    return null;
            }
        });
        var sink = new RedisRecordingLogSink();
        using var diag = new BrokerDiagnostics("engine-probe-failed", sink);

        await using var engine = new RedisStreamRouteEngine(
            db,
            ["/"],
            replayOnStart: false,
            enforceEvictionGate: false,
            diagnostics: diag);

        Assert.NotNull(engine.Capabilities);
        Assert.NotNull(engine.Capabilities!.ProbeError);
        Assert.Equal(RedisDeploymentProfile.Standard, engine.Capabilities.Profile);
        Assert.Contains("RedisConnectionException", engine.Capabilities.ProbeError);
        var health = engine.GetEngineHealth();
        Assert.Null(health.Profile);
        Assert.Null(health.ProfileExperimental);
        Assert.DoesNotContain(
            sink.Entries, entry => entry.Event == BrokerLogEvent.RedisProfileDetected);
    }

    [Theory]
    [InlineData(false, "Redis endpoint is not connected", 0)]
    [InlineData(true, "RedisConnectionException", 1)]
    public async Task Engine_early_probe_failure_omits_profile_from_health_and_detection_log(
        bool connected,
        string expectedProbeError,
        int expectedPingCalls)
    {
        var pingCalls = 0;
        var db = ScriptedRedis.Create((command, _) =>
        {
            if (command.Equals("PING", StringComparison.OrdinalIgnoreCase))
            {
                pingCalls++;
                throw new RedisConnectionException(
                    ConnectionFailureType.SocketFailure, "ping socket failure");
            }

            return null;
        }, connected: connected);
        var sink = new RedisRecordingLogSink();
        using var diag = new BrokerDiagnostics("engine-early-probe-failed", sink);

        await using var engine = new RedisStreamRouteEngine(
            db,
            ["/"],
            replayOnStart: false,
            enforceEvictionGate: false,
            diagnostics: diag);

        Assert.NotNull(engine.Capabilities);
        Assert.Contains(expectedProbeError, engine.Capabilities!.ProbeError);
        Assert.Equal(expectedPingCalls, pingCalls);
        var health = engine.GetEngineHealth();
        Assert.Null(health.Profile);
        Assert.Null(health.ProfileExperimental);
        Assert.DoesNotContain(
            sink.Entries, entry => entry.Event == BrokerLogEvent.RedisProfileDetected);
    }

    [Fact]
    public void Classifier_parses_v_prefix_and_major_only_versions_and_malformed_info()
    {
        Assert.Equal(new Version(7, 4, 12), RedisCapabilityClassifier.ParseVersion("v7.4.12"));
        Assert.Equal(new Version(8, 0), RedisCapabilityClassifier.ParseVersion("V8"));
        Assert.Equal(new Version(7, 0), RedisCapabilityClassifier.ParseVersion("7"));
        Assert.Equal(new Version(7, 2), RedisCapabilityClassifier.ParseVersion("v7.2"));
        Assert.Equal(
            "7.4.12",
            RedisCapabilityClassifier.TryParseInfo(
                "malformed\r\n:leading\r\nredis_version:7.4.12\r\n",
                "redis_version"));
        Assert.Equal(
            "7.4.12",
            RedisCapabilityClassifier.TryParseInfo("redis_version : 7.4.12 ", "redis_version"));
    }

    [Fact]
    public void Classifier_detects_provider_from_info_text()
    {
        Assert.Equal("Upstash", RedisCapabilityClassifier.DetectProviderFromInfo("server:upstash-7"));
        Assert.Equal("ElastiCache", RedisCapabilityClassifier.DetectProviderFromInfo("# Elasticache"));
        Assert.Equal("Memorystore", RedisCapabilityClassifier.DetectProviderFromInfo("provider:Memorystore"));
        Assert.Equal("Redis Cloud", RedisCapabilityClassifier.DetectProviderFromInfo("provider:RedisLabs"));
        Assert.Equal("Redis Cloud", RedisCapabilityClassifier.DetectProviderFromInfo("provider:redis-cloud"));
        Assert.Null(RedisCapabilityClassifier.DetectProviderFromInfo(""));
        Assert.Null(RedisCapabilityClassifier.DetectProviderFromInfo(null));
        Assert.Null(RedisCapabilityClassifier.DetectProviderFromInfo("redis_version:7.4.12"));
    }

    [Fact]
    public void Probe_resolves_dns_and_missing_endpoints_for_provider_hint()
    {
        var dns = ScriptedRedis.Create(HealthyHandler, host: "eu1.upstash.io");
        var hosted = RedisCapabilityProbe.Probe(dns);
        Assert.Equal("Upstash", hosted.Provider);
        Assert.Equal(RedisDeploymentProfile.Serverless, hosted.Profile);

        var noEndpoint = ScriptedRedis.Create(HealthyHandler, host: null);
        var none = RedisCapabilityProbe.Probe(noEndpoint);
        Assert.Null(none.Provider);
        Assert.Equal(RedisDeploymentProfile.Standard, none.Profile);
    }

    [Fact]
    public void Probe_info_redis_mode_cluster_marks_cluster_even_without_cluster_info()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("INFO", StringComparison.OrdinalIgnoreCase)
                && args.Length > 0 && args[0]?.ToString() == "server")
            {
                return Text("redis_version:7.4.12\r\nredis_mode:cluster\r\n");
            }

            if (command.Equals("INFO", StringComparison.OrdinalIgnoreCase)
                && args.Length > 0 && args[0]?.ToString() == "cluster")
            {
                return Text(string.Empty);
            }

            if (command.Equals("CLUSTER", StringComparison.OrdinalIgnoreCase))
            {
                return null;
            }

            return HealthyHandler(command, args);
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(RedisDeploymentProfile.Cluster, capabilities.Profile);
        Assert.True(capabilities.ClusterEnabled);
        Assert.Null(capabilities.ClusterState);
        Assert.Null(capabilities.ProbeError);
        Assert.False(capabilities.Experimental);
    }

    [Fact]
    public void Probe_cluster_info_connection_failure_records_error_and_falls_back_to_info()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("CLUSTER", StringComparison.OrdinalIgnoreCase))
            {
                throw new RedisConnectionException(
                    ConnectionFailureType.SocketFailure, "cluster socket failure");
            }

            if (command.Equals("INFO", StringComparison.OrdinalIgnoreCase)
                && args.Length > 0 && args[0]?.ToString() == "cluster")
            {
                return Text("cluster_enabled:0\r\n");
            }

            return HealthyHandler(command, args);
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(RedisDeploymentProfile.Standard, capabilities.Profile);
        Assert.False(capabilities.ClusterEnabled);
        Assert.Null(capabilities.ClusterState);
        Assert.NotNull(capabilities.ProbeError);
        Assert.Contains("RedisConnectionException", capabilities.ProbeError);
        var issue = Assert.Single(RedisDurabilityGate.Evaluate(capabilities));
        Assert.Equal(RedisDurabilityIssueKind.ProbeFailed, issue.Kind);
    }

    [Fact]
    public void Probe_config_appendonly_connection_failure_leaves_aof_unknown_and_records_error()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("CONFIG", StringComparison.OrdinalIgnoreCase)
                && args.Length > 1 && args[1]?.ToString() == "appendonly")
            {
                throw new RedisConnectionException(
                    ConnectionFailureType.SocketFailure, "appendonly socket failure");
            }

            if (command.Equals("INFO", StringComparison.OrdinalIgnoreCase)
                && args.Length > 0 && args[0]?.ToString() == "persistence")
            {
                return Text(string.Empty);
            }

            return HealthyHandler(command, args);
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(RedisDeploymentProfile.Standard, capabilities.Profile);
        Assert.Null(capabilities.ConfigAccessible);
        Assert.Null(capabilities.AofEnabled);
        Assert.Equal("everysec", capabilities.AofFsync);
        Assert.Null(capabilities.AofAckWindow);
        Assert.NotNull(capabilities.ProbeError);
        Assert.Contains("RedisConnectionException", capabilities.ProbeError);
    }

    [Fact]
    public void Probe_config_appendfsync_connection_failure_leaves_fsync_unknown_and_records_error()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("CONFIG", StringComparison.OrdinalIgnoreCase)
                && args.Length > 1 && args[1]?.ToString() == "appendfsync")
            {
                throw new RedisConnectionException(
                    ConnectionFailureType.SocketFailure, "appendfsync socket failure");
            }

            return HealthyHandler(command, args);
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(RedisDeploymentProfile.Standard, capabilities.Profile);
        Assert.Null(capabilities.ConfigAccessible);
        Assert.True(capabilities.AofEnabled);
        Assert.Null(capabilities.AofFsync);
        Assert.Null(capabilities.AofAckWindow);
        Assert.NotNull(capabilities.ProbeError);
        Assert.Contains("RedisConnectionException", capabilities.ProbeError);
    }

    [Fact]
    public void Probe_command_connection_failure_leaves_command_facts_unknown_and_records_error()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("COMMAND", StringComparison.OrdinalIgnoreCase))
            {
                throw new RedisConnectionException(
                    ConnectionFailureType.SocketFailure, "command socket failure");
            }

            return HealthyHandler(command, args);
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(RedisDeploymentProfile.Standard, capabilities.Profile);
        Assert.Null(capabilities.BlockingCommandsSupported);
        Assert.Null(capabilities.LuaSupported);
        Assert.True(capabilities.AutoClaimSupported);
        Assert.NotNull(capabilities.ProbeError);
        Assert.Contains("RedisConnectionException", capabilities.ProbeError);
    }

    [Fact]
    public void Probe_info_connection_failure_records_error_and_leaves_version_unknown()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("INFO", StringComparison.OrdinalIgnoreCase)
                && args.Length > 0 && args[0]?.ToString() == "server")
            {
                throw new RedisConnectionException(
                    ConnectionFailureType.SocketFailure, "server info socket failure");
            }

            if (command.Equals("INFO", StringComparison.OrdinalIgnoreCase)
                && args.Length > 0 && args[0]?.ToString() == "cluster")
            {
                return Text("cluster_enabled:0\r\n");
            }

            return HealthyHandler(command, args);
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(RedisDeploymentProfile.Standard, capabilities.Profile);
        Assert.Null(capabilities.RedisVersion);
        Assert.Null(capabilities.VersionAtLeast7);
        Assert.False(capabilities.ClusterEnabled);
        Assert.NotNull(capabilities.ProbeError);
        Assert.Contains("RedisConnectionException", capabilities.ProbeError);
    }

    [Fact]
    public void Probe_sanitizes_and_truncates_a_long_ping_failure()
    {
        var db = ScriptedRedis.Create((command, _) =>
        {
            if (command.Equals("PING", StringComparison.OrdinalIgnoreCase))
            {
                throw new RedisServerException(
                    "password=supersecret redis://user:pass@host/0 " + new string('x', 250));
            }

            return null;
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.NotNull(capabilities.ProbeError);
        Assert.StartsWith("RedisServerException: ", capabilities.ProbeError);
        Assert.Contains("password=***", capabilities.ProbeError);
        Assert.Contains("redis://***", capabilities.ProbeError);
        Assert.DoesNotContain("supersecret", capabilities.ProbeError);
        Assert.DoesNotContain("user:pass", capabilities.ProbeError);
        Assert.EndsWith("...", capabilities.ProbeError);
        Assert.True(capabilities.ProbeError.Length < 240, capabilities.ProbeError);
    }

    [Fact]
    public void Probe_unknown_config_values_leave_persistence_facts_unknown()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("CONFIG", StringComparison.OrdinalIgnoreCase)
                && args.Length > 1 && args[1]?.ToString() == "appendonly")
            {
                return ConfigPair("appendonly", "maybe");
            }

            if (command.Equals("CONFIG", StringComparison.OrdinalIgnoreCase)
                && args.Length > 1 && args[1]?.ToString() == "appendfsync")
            {
                return ConfigPair("appendfsync", "custom");
            }

            if (command.Equals("INFO", StringComparison.OrdinalIgnoreCase)
                && args.Length > 0 && args[0]?.ToString() == "persistence")
            {
                return Text("aof_enabled:maybe\r\n");
            }

            return HealthyHandler(command, args);
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(RedisDeploymentProfile.Standard, capabilities.Profile);
        Assert.True(capabilities.ConfigAccessible);
        Assert.Null(capabilities.AofEnabled);
        Assert.Equal("custom", capabilities.AofFsync);
        Assert.Null(capabilities.AofAckWindow);
        Assert.Null(capabilities.ProbeError);
    }

    [Fact]
    public void Probe_command_info_scalar_or_null_results_leave_that_fact_unknown()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("COMMAND", StringComparison.OrdinalIgnoreCase))
            {
                return args.Length > 1
                    ? args[1]?.ToString() switch
                    {
                        "BLPOP" => Text("scalar-reply"),
                        "EVAL" => null,
                        _ => CommandPresent(),
                    }
                    : null;
            }

            return HealthyHandler(command, args);
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Null(capabilities.BlockingCommandsSupported);
        Assert.False(capabilities.LuaSupported);
        Assert.True(capabilities.AutoClaimSupported);
        Assert.Null(capabilities.ProbeError);
    }

    [Fact]
    public void Probe_config_scalar_reply_leaves_memory_policy_unknown()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("CONFIG", StringComparison.OrdinalIgnoreCase)
                && args.Length > 1 && args[1]?.ToString() == "maxmemory-policy")
            {
                return Text("scalar-reply");
            }

            if (command.Equals("INFO", StringComparison.OrdinalIgnoreCase)
                && args.Length > 0 && args[0]?.ToString() == "memory")
            {
                return Text(string.Empty);
            }

            return HealthyHandler(command, args);
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(RedisDeploymentProfile.Standard, capabilities.Profile);
        Assert.True(capabilities.ConfigAccessible);
        Assert.Null(capabilities.MaxMemoryPolicy);
        Assert.Null(capabilities.ProbeError);
    }

    [Fact]
    public void Probe_treats_a_throwing_multiplexer_connection_state_as_disconnected()
    {
        var db = ScriptedRedis.Create(HealthyHandler);
        ((IScriptedMultiplexer)db.Multiplexer).ThrowOnIsConnected = true;

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(
            "RedisConnectionException: Redis endpoint is not connected",
            capabilities.ProbeError);
        Assert.Null(capabilities.ConfigAccessible);
        Assert.Null(capabilities.MaxMemoryPolicy);
    }

    [Fact]
    public void Probe_tolerates_endpoint_enumeration_failure_and_still_classifies()
    {
        var db = ScriptedRedis.Create(HealthyHandler, host: "eu1.upstash.io");
        ((IScriptedMultiplexer)db.Multiplexer).ThrowOnGetEndPoints = true;

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Null(capabilities.Provider);
        Assert.Equal(RedisDeploymentProfile.Standard, capabilities.Profile);
        Assert.Null(capabilities.ProbeError);
        Assert.Equal("7.4.12", capabilities.RedisVersion);
    }

    [Fact]
    public void Probe_ignores_endpoint_types_without_a_host_name_or_ip_address()
    {
        var db = ScriptedRedis.Create(HealthyHandler);
        ((IScriptedMultiplexer)db.Multiplexer).EndPoints =
            [new UnixDomainSocketEndPoint("redis.sock")];

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(RedisDeploymentProfile.Standard, capabilities.Profile);
        Assert.Null(capabilities.Provider);
        Assert.Equal("7.4.12", capabilities.RedisVersion);
        Assert.Null(capabilities.ProbeError);
    }

    [Fact]
    public void Read_config_value_ignores_scalar_reply_shapes()
    {
        var readConfigValue = typeof(RedisCapabilityProbe).GetMethod(
            "ReadConfigValue", BindingFlags.Static | BindingFlags.NonPublic)!;
        var replies = new[]
        {
            RedisResult.Create((RedisValue)"scalar reply"),
            RedisResult.Create((RedisValue)42),
        };

        foreach (var reply in replies)
        {
            Assert.Null(readConfigValue.Invoke(null, [reply]));
        }
    }

    [Fact]
    public void Probe_partial_config_denial_marks_config_inaccessible_and_keeps_fallbacks()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("CONFIG", StringComparison.OrdinalIgnoreCase)
                && args.Length > 1 && args[1]?.ToString() == "maxmemory-policy")
            {
                return ConfigPair("maxmemory-policy", "noeviction");
            }

            if (command.Equals("CONFIG", StringComparison.OrdinalIgnoreCase))
            {
                throw new RedisServerException("NOPERM this user cannot run CONFIG");
            }

            return HealthyHandler(command, args);
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(RedisDeploymentProfile.Managed, capabilities.Profile);
        Assert.False(capabilities.ConfigAccessible);
        Assert.Equal("noeviction", capabilities.MaxMemoryPolicy);
        Assert.True(capabilities.AofEnabled);
        Assert.Null(capabilities.AofFsync);
        Assert.Null(capabilities.AofAckWindow);
        Assert.Null(capabilities.ProbeError);
    }

    [Fact]
    public void Probe_null_config_pair_value_is_unknown_and_falls_back_to_info_memory()
    {
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("CONFIG", StringComparison.OrdinalIgnoreCase)
                && args.Length > 1 && args[1]?.ToString() == "maxmemory-policy")
            {
                return RedisResult.Create([(RedisValue)"maxmemory-policy", RedisValue.Null]);
            }

            if (command.Equals("INFO", StringComparison.OrdinalIgnoreCase)
                && args.Length > 0 && args[0]?.ToString() == "memory")
            {
                return Text("maxmemory_policy:allkeys-lru\r\n");
            }

            return HealthyHandler(command, args);
        });

        var capabilities = RedisCapabilityProbe.Probe(db);

        Assert.Equal(RedisDeploymentProfile.Standard, capabilities.Profile);
        Assert.True(capabilities.ConfigAccessible);
        Assert.Equal("allkeys-lru", capabilities.MaxMemoryPolicy);
        Assert.Null(capabilities.ProbeError);
    }

    private static RedisResult? HealthyHandler(string command, object[] args) =>
        command.ToUpperInvariant() switch
        {
            "PING" => Text("PONG"),
            "INFO" => InfoReply(args),
            "CLUSTER" => Text("cluster_enabled:0\r\n"),
            "CONFIG" => ConfigReply(args),
            "COMMAND" => CommandPresent(),
            _ => null,
        };

    private static RedisResult? UnsafeHandler(string command, object[] args) =>
        command.ToUpperInvariant() switch
        {
            "PING" => Text("PONG"),
            "INFO" => InfoReply(args),
            "CLUSTER" => Text("cluster_enabled:0"),
            "CONFIG" => args.Length > 1 && args[1]?.ToString() == "maxmemory-policy"
                ? ConfigPair("maxmemory-policy", "allkeys-lru")
                : args.Length > 1 && args[1]?.ToString() == "appendonly"
                    ? ConfigPair("appendonly", "no")
                    : ConfigPair("appendfsync", "no"),
            "COMMAND" => CommandPresent(),
            _ => null,
        };

    private static RedisResult? InfoReply(object[] args, string version = "7.4.12")
    {
        var section = args.Length > 0 ? args[0]?.ToString() ?? string.Empty : string.Empty;
        return section.ToLowerInvariant() switch
        {
            "server" => Text($"redis_version:{version}\r\nredis_mode:standalone\r\n"),
            "memory" => Text("maxmemory_policy:noeviction\r\n"),
            "persistence" => Text("aof_enabled:1\r\n"),
            "cluster" => Text("cluster_enabled:0\r\n"),
            _ => Text(string.Empty),
        };
    }

    private static RedisResult? ConfigReply(object[] args)
    {
        if (args.Length < 2)
        {
            return null;
        }

        var key = args[1]?.ToString() ?? string.Empty;
        return key switch
        {
            "maxmemory-policy" => ConfigPair(key, "noeviction"),
            "appendonly" => ConfigPair(key, "yes"),
            "appendfsync" => ConfigPair(key, "everysec"),
            _ => null,
        };
    }

    private static RedisResult Text(string value) =>
        RedisResult.Create((RedisValue)value);

    private static RedisResult ConfigPair(string key, string value) =>
        RedisResult.Create([key, value]);

    private static RedisResult CommandPresent() =>
        RedisResult.Create(["1"]);

    private static RedisResult CommandAbsent(bool emptyEntry) =>
        emptyEntry
            ? RedisResult.Create(Array.Empty<RedisValue>())
            : RedisResult.Create([RedisValue.Null]);

    private static IDatabase TryConnectRedis() => RedisTestConnection.GetDatabase();
}
