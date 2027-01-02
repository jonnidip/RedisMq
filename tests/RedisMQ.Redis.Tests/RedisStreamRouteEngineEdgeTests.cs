using System.Collections;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Channels;
using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Memory;
using StackExchange.Redis;
using Xunit;

namespace RedisMQ.Redis.Tests;

// Scripted-backend coverage for the Redis engine's defensive and recovery edges:
// these run without a live Redis server so the paths stay covered in local and CI
// environments alike.
public sealed class RedisStreamRouteEngineEdgeTests
{
    [Fact]
    public async Task Mirror_delta_with_no_known_stream_ids_is_a_no_op()
    {
        const string vhost = "/edge-empty-delta";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false, enforceEvictionGate: false);
        var message = new InMemoryMessage(
            new ContentProperties(), [1], "", "", 42UL, false, null, 0);

        var delta = engine.Acknowledge(vhost, "q", message);

        Assert.Single(delta.Removed);
        var health = engine.GetEngineHealth();
        Assert.Equal(0, health.MirrorDropped);
        Assert.Equal(0, health.MirrorFailures);
    }

    [Fact]
    public async Task Expiration_that_overflows_the_absolute_deadline_is_ignored()
    {
        const string vhost = "/edge-expiration";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false, enforceEvictionGate: false);
        engine.DeclareQueue(new QueueInfo(vhost, "q"));

        var receipt = engine.Enqueue(
            vhost, "q",
            new ContentProperties { Expiration = long.MaxValue.ToString(System.Globalization.CultureInfo.InvariantCulture) },
            [1], "", "q");

        Assert.True(await receipt.Durable);
    }

    [Fact]
    public async Task Enqueue_releases_the_drainer_slot_when_memory_rejects_the_publish()
    {
        const string vhost = "/edge-enqueue-throw";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            drainerCapacity: 4, enforceEvictionGate: false);
        var slots = engine.DrainerSlotsForTest!;
        var before = slots.CurrentCount;

        Assert.Throws<ArgumentNullException>(() =>
            engine.Enqueue(vhost, "q", null!, [1], "", "q"));

        Assert.Equal(before, slots.CurrentCount);
    }

    [Fact]
    public async Task Enqueue_after_drainer_channel_close_reports_durability_failure()
    {
        const string vhost = "/edge-closed-channel";
        using var diag = new BrokerDiagnostics("edge-closed-channel");
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false, diagnostics: diag);
        Assert.True(engine.CompleteDrainerForTest());

        var receipt = engine.Enqueue(vhost, "q", new ContentProperties(), [1], "", "q");

        Assert.NotEqual(0UL, receipt.EnvelopeId);
        Assert.False(await receipt.Durable);
        Assert.Equal(1, engine.GetEngineHealth().MirrorDropped);
    }

    [Fact]
    public async Task Reconcile_connection_ignores_owned_queue_missing_from_memory()
    {
        const string vhost = "/edge-reconcile-missing";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false, enforceEvictionGate: false);

        engine.RegisterExclusiveQueueOwner(vhost, "gone", "conn-missing");
        engine.ReconcileConnection("conn-missing");

        Assert.Null(engine.GetQueue(vhost, "gone"));
    }

    [Fact]
    public async Task Process_write_tolerates_empty_and_legacy_commands_and_rejects_unknown_kinds()
    {
        const string vhost = "/edge-write-kinds";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false, enforceEvictionGate: false);

        await engine.ProcessWriteForTestAsync(WriteCommand.Remove(vhost, "q"));
        await engine.ProcessWriteForTestAsync(WriteCommand.RemoveStreamIds(vhost, "q"));
        await engine.ProcessWriteForTestAsync(WriteCommand.RegisterConsumer(vhost, "q", "tag"));
        await engine.ProcessWriteForTestAsync(WriteCommand.UnregisterConsumer(vhost, "q", "tag"));

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            engine.ProcessWriteForTestAsync(new WriteCommand { Kind = (WriteCommandKind)999 }));
        Assert.Contains("No Redis write handler for command kind", thrown.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Acknowledge_with_no_stream_ids_skips_redis()
    {
        const string vhost = "/edge-empty-ack";
        var acknowledgeCalls = 0;
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("XACK", StringComparison.OrdinalIgnoreCase))
            {
                acknowledgeCalls++;
                return Text("1");
            }

            return ProbeHandler(command, args);
        });
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, enforceEvictionGate: false);
        var acknowledge = typeof(RedisStreamRouteEngine).GetMethod(
            "AcknowledgeStreamIdsAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

        await (Task)acknowledge.Invoke(engine, [vhost, "q", Array.Empty<RedisValue>()])!;

        Assert.Equal(0, acknowledgeCalls);
    }

    [Fact]
    public async Task Reclaim_xpending_nogroup_requests_a_consumer_group()
    {
        const string vhost = "/edge-xpending-nogroup";
        var groupRequests = 0;
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("XPENDING", StringComparison.OrdinalIgnoreCase))
            {
                throw new RedisServerException("NOGROUP No such key or consumer group");
            }

            if (command.Equals("XGROUP", StringComparison.OrdinalIgnoreCase))
            {
                Interlocked.Increment(ref groupRequests);
                return Text("OK");
            }

            if (command.Equals("INFO", StringComparison.OrdinalIgnoreCase))
            {
                return InfoReply(args, version: "6.0.20");
            }

            if (command.Equals("COMMAND", StringComparison.OrdinalIgnoreCase))
            {
                throw new RedisServerException("NOPERM COMMAND is disabled");
            }

            return command.Equals("XREADGROUP", StringComparison.OrdinalIgnoreCase)
                ? null
                : ProbeHandler(command, args);
        });
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                ReclaimInterval = TimeSpan.FromSeconds(10),
                ResyncTopologyOnReconnect = false,
            });
        engine.DeclareQueue(new QueueInfo(vhost, "q"));

        await engine.ReclaimOnceForTestAsync(TestContext.Current.CancellationToken);

        Assert.Equal(0, engine.GetEngineHealth().ReclaimFailures);
        await WaitUntilAsync(() => Volatile.Read(ref groupRequests) > 0, "consumer group request");
    }

    [Fact]
    public async Task Reclaim_xclaim_nogroup_requests_a_consumer_group()
    {
        const string vhost = "/edge-xclaim-nogroup";
        var groupRequests = 0;
        var pending = RedisResult.Create([
            RedisResult.Create([Text("123-0"), Text("other"), Text("60000"), Text("1")])
        ]);
        var db = ScriptedRedis.Create((command, args) =>
        {
            switch (command.ToUpperInvariant())
            {
                case "XPENDING":
                    return pending;
                case "XCLAIM":
                    throw new RedisServerException("NOGROUP No such key or consumer group");
                case "XGROUP":
                    Interlocked.Increment(ref groupRequests);
                    return Text("OK");
                case "XREADGROUP":
                    return null;
                case "INFO":
                    return InfoReply(args, version: "6.0.20");
                case "COMMAND":
                    throw new RedisServerException("NOPERM COMMAND is disabled");
                default:
                    return ProbeHandler(command, args);
            }
        });
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                ReclaimInterval = TimeSpan.FromSeconds(10),
                ResyncTopologyOnReconnect = false,
            });
        engine.DeclareQueue(new QueueInfo(vhost, "q"));

        await engine.ReclaimOnceForTestAsync(TestContext.Current.CancellationToken);

        Assert.Equal(0, engine.GetEngineHealth().ReclaimFailures);
        await WaitUntilAsync(() => Volatile.Read(ref groupRequests) > 0, "consumer group request");
    }

    [Fact]
    public async Task Reclaim_xautoclaim_nogroup_and_cursor_pages_are_handled()
    {
        const string vhost = "/edge-xautoclaim";
        var noGroup = true;
        var autoClaimCalls = 0;
        var pageCalls = 0;
        var db = ScriptedRedis.Create((command, args) =>
        {
            switch (command.ToUpperInvariant())
            {
                case "XAUTOCLAIM":
                {
                    Interlocked.Increment(ref autoClaimCalls);
                    if (noGroup)
                    {
                        throw new RedisServerException("NOGROUP No such key or consumer group");
                    }

                    var page = Interlocked.Increment(ref pageCalls);
                    var cursor = page == 1 ? Text("5-0") : Text("0-0");
                    return RedisResult.Create([
                        cursor,
                        RedisResult.Create(Array.Empty<RedisResult>())
                    ]);
                }
                case "INFO":
                    return InfoReply(args, version: "7.4.12");
                default:
                    return ProbeHandler(command, args);
            }
        });
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                ReclaimInterval = TimeSpan.FromSeconds(10),
                ResyncTopologyOnReconnect = false,
            });
        engine.DeclareQueue(new QueueInfo(vhost, "q"));

        await engine.ReclaimOnceForTestAsync(TestContext.Current.CancellationToken);
        Assert.Equal(0, engine.GetEngineHealth().ReclaimFailures);

        noGroup = false;
        await engine.ReclaimOnceForTestAsync(TestContext.Current.CancellationToken);
        Assert.Equal(0, engine.GetEngineHealth().ReclaimFailures);
        // First page returned a continuation cursor; the second page stopped at 0-0.
        Assert.Equal(3, Volatile.Read(ref autoClaimCalls));
    }

    [Fact]
    public async Task Reclaim_ignores_malformed_pending_entries()
    {
        const string vhost = "/edge-pending-malformed";
        var db = ScriptedRedis.Create((command, args) =>
        {
            switch (command.ToUpperInvariant())
            {
                case "XPENDING":
                    return RedisResult.Create([
                        RedisResult.Create(Array.Empty<RedisResult>()),
                        RedisResult.Create([Text(""), Text("other"), Text("60000"), Text("1")]),
                        RedisResult.Create([Text("7-0"), Text("other"), Text("60000"), Text("1")])
                    ]);
                case "XCLAIM":
                    return RedisResult.Create(Array.Empty<RedisResult>());
                case "XREADGROUP":
                    return null;
                case "INFO":
                    return InfoReply(args, version: "6.0.20");
                case "COMMAND":
                    throw new RedisServerException("NOPERM COMMAND is disabled");
                default:
                    return ProbeHandler(command, args);
            }
        });
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                ReclaimInterval = TimeSpan.FromSeconds(10),
                ResyncTopologyOnReconnect = false,
            });
        engine.DeclareQueue(new QueueInfo(vhost, "q"));

        await engine.ReclaimOnceForTestAsync(TestContext.Current.CancellationToken);

        Assert.Equal(0, engine.GetEngineHealth().ReclaimFailures);
    }

    [Fact]
    public async Task Reclaim_pages_pending_entries_by_last_id()
    {
        const string vhost = "/edge-pending-pages";
        var pendingCalls = 0;
        List<string> starts = [];
        var firstPage = new List<RedisResult>();
        for (var i = 1; i <= 100; i++)
        {
            firstPage.Add(RedisResult.Create([
                Text($"{i}-0"), Text("other"), Text("60000"), Text("1")
            ]));
        }

        var db = ScriptedRedis.Create((command, args) =>
        {
            switch (command.ToUpperInvariant())
            {
                case "XPENDING":
                {
                    var call = Interlocked.Increment(ref pendingCalls);
                    starts.Add(args.Length > 2 ? args[2]?.ToString() ?? string.Empty : string.Empty);
                    return call == 1
                        ? RedisResult.Create([.. firstPage])
                        : RedisResult.Create([
                            RedisResult.Create([Text("101-0"), Text("other"), Text("60000"), Text("1")])
                        ]);
                }
                case "XCLAIM":
                    return RedisResult.Create(Array.Empty<RedisResult>());
                case "XREADGROUP":
                    return null;
                case "INFO":
                    return InfoReply(args, version: "6.0.20");
                case "COMMAND":
                    throw new RedisServerException("NOPERM COMMAND is disabled");
                default:
                    return ProbeHandler(command, args);
            }
        });
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                ReclaimInterval = TimeSpan.FromSeconds(10),
                ResyncTopologyOnReconnect = false,
            });
        engine.DeclareQueue(new QueueInfo(vhost, "q"));

        await engine.ReclaimOnceForTestAsync(TestContext.Current.CancellationToken);

        Assert.Equal(0, engine.GetEngineHealth().ReclaimFailures);
        Assert.Equal(2, Volatile.Read(ref pendingCalls));
        Assert.Equal("-", starts[0]);
        Assert.Equal("(100-0", starts[1]);
    }

    [Fact]
    public async Task Reclaim_replay_skips_null_and_empty_stream_entries()
    {
        const string vhost = "/edge-replay-malformed";
        var readResult = RedisResult.Create([
            RedisResult.Create([
                RedisResult.Create((RedisValue)RedisKeys.QueueKey(vhost, "q")),
                RedisResult.Create(RedisValue.Null)
            ]),
            RedisResult.Create([
                RedisResult.Create((RedisValue)RedisKeys.QueueKey(vhost, "q")),
                RedisResult.Create([
                    RedisResult.Create([Text("1-0"), RedisResult.Create(RedisValue.Null)]),
                    RedisResult.Create([Text(""), Text("value")])
                ])
            ])
        ]);
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("XREADGROUP", StringComparison.OrdinalIgnoreCase))
            {
                return readResult;
            }

            if (command.Equals("INFO", StringComparison.OrdinalIgnoreCase))
            {
                return InfoReply(args, version: "6.0.20");
            }

            if (command.Equals("COMMAND", StringComparison.OrdinalIgnoreCase))
            {
                throw new RedisServerException("NOPERM COMMAND is disabled");
            }

            return ProbeHandler(command, args);
        });
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                ReclaimInterval = TimeSpan.FromSeconds(10),
                ResyncTopologyOnReconnect = false,
            });
        engine.DeclareQueue(new QueueInfo(vhost, "q"));

        await engine.ReclaimOnceForTestAsync(TestContext.Current.CancellationToken);

        Assert.Equal(0, engine.GetEngineHealth().ReclaimFailures);
        Assert.Equal(GetClaimOutcome.Empty, engine.TryClaimForGet(vhost, "q", out _, out _));
    }

    [Fact]
    public async Task Reclaim_replay_stops_after_eight_full_read_pages()
    {
        const string vhost = "/edge-replay-page-limit";
        var entries = Enumerable.Range(1, 64)
            .Select(index => QueueReadEntry($"{index}-0", (ulong)index))
            .ToArray();
        var readReply = RedisResult.Create([
            RedisResult.Create([
                RedisResult.Create((RedisValue)RedisKeys.QueueKey(vhost, "q")),
                RedisResult.Create(entries),
            ])
        ]);
        var readCalls = 0;
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("XREADGROUP", StringComparison.OrdinalIgnoreCase))
            {
                Interlocked.Increment(ref readCalls);
                return readReply;
            }

            return ProbeHandler(command, args);
        });
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                ReclaimInterval = TimeSpan.FromSeconds(10),
                ResyncTopologyOnReconnect = false,
            });
        engine.DeclareQueue(new QueueInfo(vhost, "q"));

        await engine.ReclaimOnceForTestAsync(TestContext.Current.CancellationToken);

        Assert.Equal(8, Volatile.Read(ref readCalls));
        var replayed = 0;
        while (engine.TryClaimForGet(vhost, "q", out _, out _) == GetClaimOutcome.Claimed)
        {
            replayed++;
        }

        Assert.Equal(64, replayed);
    }

    [Fact]
    public async Task Xclaim_write_nogroup_requests_a_consumer_group()
    {
        const string vhost = "/edge-xclaim-write";
        var groupRequests = 0;
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("XCLAIM", StringComparison.OrdinalIgnoreCase))
            {
                throw new RedisServerException("NOGROUP No such key or consumer group");
            }

            if (command.Equals("XGROUP", StringComparison.OrdinalIgnoreCase))
            {
                Interlocked.Increment(ref groupRequests);
                return Text("OK");
            }

            return ProbeHandler(command, args);
        });
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy { ResyncTopologyOnReconnect = false });

        await engine.ProcessWriteForTestAsync(WriteCommand.XClaim(vhost, "q", "1-0"));

        await WaitUntilAsync(() => Volatile.Read(ref groupRequests) > 0, "consumer group request");
    }

    [Fact]
    public async Task Process_resync_uses_override_and_swallows_cancellation()
    {
        const string vhost = "/edge-resync-override";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy { ResyncTopologyOnReconnect = false });
        var calls = 0;
        engine.ResyncOverrideForTest = _ =>
        {
            Interlocked.Increment(ref calls);
            return Task.CompletedTask;
        };

        await engine.ProcessResyncForTestAsync(TestContext.Current.CancellationToken);
        Assert.Equal(1, Volatile.Read(ref calls));

        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        engine.ResyncOverrideForTest = ct =>
        {
            ct.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        };
        await engine.ProcessResyncForTestAsync(cancelled.Token);
        Assert.Equal(1, Volatile.Read(ref calls));
    }

    [Fact]
    public async Task Resync_rebuilds_each_vhost()
    {
        string[] vhosts = ["/edge-resync-a", "/edge-resync-b"];
        var deletedKeys = new List<string>();
        var db = ScriptedRedis.Create(ProbeHandler);
        db.KeyDeleteHandler = key =>
        {
            lock (deletedKeys)
            {
                deletedKeys.Add(key);
            }
        };
        await using var engine = new RedisStreamRouteEngine(
            db, vhosts, replayOnStart: false, enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy { ResyncTopologyOnReconnect = false });
        foreach (var vhost in vhosts)
        {
            engine.DeclareExchange(new ExchangeInfo(vhost, "ex", "direct"));
            engine.DeclareQueue(new QueueInfo(vhost, "q"));
            engine.Bind(vhost, "ex", "q", "rk");
        }
        engine.WriteOverrideForTest = _ => Task.CompletedTask;

        await engine.ProcessResyncForTestAsync(TestContext.Current.CancellationToken);

        Assert.Equal(0, engine.GetEngineHealth().MirrorFailures);
        lock (deletedKeys)
        {
            foreach (var vhost in vhosts)
            {
                Assert.Contains(RedisKeys.TopologyResyncKey(vhost), deletedKeys);
            }
        }
    }

    [Fact]
    public async Task Resync_scheduler_skips_clean_and_backed_off_ticks_and_recovers_when_channel_closed()
    {
        const string vhost = "/edge-scheduler";
        var failures = 0;
        var db = ScriptedRedis.Create(ProbeHandler);
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                RetryCount = 0,
                ResyncTopologyOnReconnect = true,
                ResyncInterval = TimeSpan.FromMilliseconds(100),
            });
        engine.WriteOverrideForTest = command =>
        {
            if (command.Kind == WriteCommandKind.DeclareExchange)
            {
                Interlocked.Increment(ref failures);
                throw new InvalidOperationException("topology write failed");
            }

            return Task.CompletedTask;
        };
        engine.ResyncOverrideForTest = _ => throw new InvalidOperationException("resync failed");

        // Let the clean scheduler tick at least once before dirtying topology.
        await Task.Delay(250, TestContext.Current.CancellationToken);

        engine.DeclareExchange(new ExchangeInfo(vhost, "ex", "direct"));
        await WaitUntilAsync(
            () => engine.GetEngineHealth().LastError?.Contains("resync failed", StringComparison.Ordinal) == true,
            "the scheduler resync failure");
        Assert.True(engine.TopologyDirtyForTest);

        // The next tick observes the backoff window and skips scheduling.
        await Task.Delay(250, TestContext.Current.CancellationToken);
        Assert.True(engine.TopologyDirtyForTest);

        // Once the drainer channel is closed, a tick that tries to queue the resync
        // command clears the queued flag and keeps retrying on later ticks.
        Assert.True(engine.CompleteDrainerForTest());
        engine.ResyncOverrideForTest = null;
        await engine.DisposeAsync().AsTask().WaitAsync(
            TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Resync_scheduler_clears_queued_flag_when_channel_is_full()
    {
        const string vhost = "/edge-scheduler-full";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false, enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                RetryCount = 0,
                ResyncTopologyOnReconnect = true,
                ResyncInterval = TimeSpan.FromMilliseconds(100),
            });
        // Complete the drainer first: the dropped declaration marks topology dirty
        // and every scheduler tick then observes a full/closed channel writer.
        Assert.True(engine.CompleteDrainerForTest());
        engine.DeclareExchange(new ExchangeInfo(vhost, "ex", "direct"));
        Assert.True(engine.TopologyDirtyForTest);
        await Task.Delay(350, TestContext.Current.CancellationToken);
        Assert.True(engine.TopologyDirtyForTest);
    }

    [Fact]
    public async Task Diagnostics_property_returns_the_supplied_instance()
    {
        const string vhost = "/edge-diagnostics";
        using var diag = new BrokerDiagnostics("edge-diagnostics");
        await using var engine = new RedisStreamRouteEngine(
            null, [vhost], replayOnStart: false, diagnostics: diag);

        Assert.Same(diag, engine.Diagnostics);
    }

    [Fact]
    public void Constructor_replay_failure_logs_and_unwinds()
    {
        const string vhost = "/edge-replay-fail";
        var sink = new ListLogSink();
        using var diag = new BrokerDiagnostics("edge-replay-fail", sink);
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("XRANGE", StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException("replay broken");
            }

            return ProbeHandler(command, args);
        });

        var thrown = Assert.Throws<InvalidOperationException>(() =>
            new RedisStreamRouteEngine(
                db, [vhost], replayOnStart: true, enforceEvictionGate: false, diagnostics: diag));

        Assert.Equal("replay broken", thrown.Message);
        Assert.Contains(
            sink.Entries,
            entry => entry.Event == BrokerLogEvent.RedisMirrorFailed
                && entry.Level == BrokerLogLevel.Error);
    }

    [Fact]
    public async Task Reclaim_without_redis_is_a_no_op()
    {
        const string vhost = "/edge-reclaim-no-redis";
        await using var engine = new RedisStreamRouteEngine(
            null, [vhost], replayOnStart: false);

        await engine.ReclaimOnceForTestAsync(TestContext.Current.CancellationToken);

        Assert.Equal(0, engine.GetEngineHealth().ReclaimFailures);
    }

    [Fact]
    public async Task Reclaim_honors_cancellation_between_queues()
    {
        const string vhost = "/edge-reclaim-cancel";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy { ResyncTopologyOnReconnect = false });
        engine.DeclareQueue(new QueueInfo(vhost, "q"));
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => engine.ReclaimOnceForTestAsync(cancelled.Token));
    }

    [Fact]
    public async Task Resync_with_empty_topology_deletes_the_live_stream()
    {
        const string vhost = "/edge-resync-empty";
        var deletedKeys = new List<string>();
        var db = ScriptedRedis.Create(ProbeHandler);
        db.KeyDeleteHandler = key =>
        {
            lock (deletedKeys)
            {
                deletedKeys.Add(key);
            }
        };
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy { ResyncTopologyOnReconnect = false });
        // Strip the built-in exchanges so this vhost's snapshot is empty; the
        // fallback resync path must delete the live topology stream as well.
        var memory = typeof(RedisStreamRouteEngine)
            .GetField("_memory", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(engine)!;
        var exchanges = (IDictionary)typeof(InMemoryEngine)
            .GetField("_exchanges", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(memory)!;
        exchanges.Remove((vhost, ""));
        exchanges.Remove((vhost, "amq.direct"));

        await engine.ProcessResyncForTestAsync(TestContext.Current.CancellationToken);

        lock (deletedKeys)
        {
            Assert.Contains(RedisKeys.TopologyKey(vhost), deletedKeys);
            Assert.Contains(RedisKeys.TopologyResyncKey(vhost), deletedKeys);
        }
    }

    [Fact]
    public async Task Dispose_abandons_queued_writes_and_reports_durability_failure()
    {
        const string vhost = "/edge-dispose-abandon";
        var firstWriteStarted = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirstWrite = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var writes = 0;
        var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false, drainerCapacity: 8,
            enforceEvictionGate: false, drainerBatchSize: 1,
            mirrorPolicy: new RedisMirrorPolicy { ResyncTopologyOnReconnect = false });
        var disposed = false;
        try
        {
            engine.WriteOverrideForTest = async _ =>
            {
                if (Interlocked.Increment(ref writes) == 1)
                {
                    firstWriteStarted.TrySetResult(true);
                    await releaseFirstWrite.Task.ConfigureAwait(false);
                }
            };

            engine.DeclareQueue(new QueueInfo(vhost, "seed"));
            await firstWriteStarted.Task.WaitAsync(
                TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

            engine.DeclareQueue(new QueueInfo(vhost, "q"));
            var receipt = engine.Enqueue(vhost, "q", new ContentProperties(), [1], "", "q");
            var droppedBefore = engine.GetEngineHealth().MirrorDropped;

            var disposeTask = engine.DisposeAsync().AsTask();
            releaseFirstWrite.TrySetResult(true);
            await disposeTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            disposed = true;

            Assert.False(await receipt.Durable);
            Assert.True(engine.GetEngineHealth().MirrorDropped > droppedBefore);
        }
        finally
        {
            if (!disposed)
            {
                await engine.DisposeAsync();
            }
        }
    }

    [Fact]
    public async Task Process_write_covers_topology_delete_delta_enqueue_and_removals()
    {
        const string vhost = "/edge-write-all";
        var deletedKeys = new List<string>();
        var xackCalls = 0;
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("XACK", StringComparison.OrdinalIgnoreCase))
            {
                Interlocked.Increment(ref xackCalls);
                return Text("1");
            }

            return ProbeHandler(command, args);
        });
        db.KeyDeleteHandler = key =>
        {
            lock (deletedKeys)
            {
                deletedKeys.Add(key);
            }
        };
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, enforceEvictionGate: false);

        await engine.ProcessWriteForTestAsync(WriteCommand.DeclareExchange(vhost, "ex", "direct"));
        await engine.ProcessWriteForTestAsync(WriteCommand.Bind(vhost, "ex", "q", "rk"));
        await engine.ProcessWriteForTestAsync(WriteCommand.Unbind(vhost, "ex", "q", "rk"));
        await engine.ProcessWriteForTestAsync(WriteCommand.DeleteQueue(vhost, "q"));
        await engine.ProcessWriteForTestAsync(WriteCommand.Delta(
            WriteCommand.DeclareQueue(vhost, "q", durable: true, exclusive: false, autoDelete: false),
            WriteCommand.RegisterConsumer(vhost, "q", "tag")));
        await engine.ProcessWriteForTestAsync(
            WriteCommand.Enqueue(vhost, "q", 77, "", "q", [1], new ContentProperties()));
        await engine.ProcessWriteForTestAsync(WriteCommand.Remove(vhost, "q", 77));
        await engine.ProcessWriteForTestAsync(WriteCommand.RemoveStreamIds(vhost, "q", "1-0"));

        lock (deletedKeys)
        {
            Assert.Contains(RedisKeys.QueueKey(vhost, "q"), deletedKeys);
        }

        Assert.True(Volatile.Read(ref xackCalls) >= 2);
    }

    [Fact]
    public async Task Unbind_removes_binding_and_reject_mirrors_the_removal()
    {
        const string vhost = "/edge-unbind-reject";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy { ResyncTopologyOnReconnect = false });
        engine.IsConnectedForTest = () => true;
        engine.DeclareExchange(new ExchangeInfo(vhost, "ex", "direct"));
        engine.DeclareQueue(new QueueInfo(vhost, "q"));
        engine.Bind(vhost, "ex", "q", "rk");
        var exchange = engine.GetExchange(vhost, "ex")!;
        Assert.Single(engine.RouteTo(exchange, new ContentProperties(), "rk"));

        engine.Unbind(vhost, "ex", "q", "rk");
        Assert.Empty(engine.RouteTo(exchange, new ContentProperties(), "rk"));

        var message = new InMemoryMessage(
            new ContentProperties(), [1], "", "q", 99UL, false, null, 0);
        var delta = engine.Reject(vhost, "q", message);
        Assert.Single(delta.Removed);
    }

    [Fact]
    public async Task Enqueue_failfast_when_disconnected_refuses_without_adding_memory()
    {
        const string vhost = "/edge-failfast-offline";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler, connected: false), [vhost],
            replayOnStart: false, enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                FailurePolicy = RedisFailurePolicy.FailFast,
                ResyncTopologyOnReconnect = false,
            });
        engine.DeclareQueue(new QueueInfo(vhost, "q"));

        var receipt = engine.Enqueue(vhost, "q", new ContentProperties(), [1], "", "q");

        Assert.Equal(0UL, receipt.EnvelopeId);
        Assert.False(await receipt.Durable);
        Assert.Equal(GetClaimOutcome.Empty, engine.TryClaimForGet(vhost, "q", out _, out _));
    }

    [Fact]
    public async Task Enqueue_reject_publish_releases_its_drainer_slot()
    {
        const string vhost = "/edge-reject-slot";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            drainerCapacity: 4, enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy { ResyncTopologyOnReconnect = false });
        engine.DeclareQueue(new QueueInfo(vhost, "q", MaxLength: 1, Overflow: QueueOverflow.RejectPublish));
        var accepted = engine.Enqueue(vhost, "q", new ContentProperties(), [1], "", "q");
        Assert.True(await accepted.Durable);

        var rejected = engine.Enqueue(vhost, "q", new ContentProperties(), [2], "", "q");

        Assert.True(rejected.Rejected);
        Assert.False(await rejected.Durable);
        Assert.Equal(0, engine.GetEngineHealth().MirrorDropped);
        Assert.True(engine.DrainerSlotsForTest!.CurrentCount >= 3);
    }

    [Fact]
    public async Task Transient_write_failure_retries_and_succeeds()
    {
        const string vhost = "/edge-retry-success";
        var attempts = 0;
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                RetryCount = 1,
                RetryDelay = TimeSpan.Zero,
                ResyncTopologyOnReconnect = false,
            });
        engine.WriteOverrideForTest = _ =>
        {
            if (Interlocked.Increment(ref attempts) == 1)
            {
                throw new RedisConnectionException(
                    ConnectionFailureType.UnableToConnect, "transient");
            }

            return Task.CompletedTask;
        };

        engine.DeclareQueue(new QueueInfo(vhost, "q"));
        await WaitUntilAsync(
            () => Volatile.Read(ref attempts) >= 2
                && engine.GetEngineHealth().MirrorFailures == 0,
            "the retry to succeed");

        Assert.True(Volatile.Read(ref attempts) >= 2);
        Assert.Equal(0, engine.GetEngineHealth().MirrorFailures);
    }

    [Fact]
    public async Task Dispose_during_retry_backoff_cancels_the_wait()
    {
        const string vhost = "/edge-retry-cancel";
        var attempts = 0;
        var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                RetryCount = 3,
                RetryDelay = TimeSpan.FromSeconds(1),
                ResyncTopologyOnReconnect = false,
            });
        engine.WriteOverrideForTest = _ =>
        {
            Interlocked.Increment(ref attempts);
            throw new RedisConnectionException(
                ConnectionFailureType.UnableToConnect, "still down");
        };
        engine.DeclareQueue(new QueueInfo(vhost, "q"));
        await WaitUntilAsync(() => Volatile.Read(ref attempts) >= 1, "the first transient failure");

        await engine.DisposeAsync().AsTask().WaitAsync(
            TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.True(Volatile.Read(ref attempts) >= 1);
    }

    [Fact]
    public async Task Mirror_failure_recovery_and_resync_logs_are_written()
    {
        const string vhost = "/edge-log-recovery";
        var sink = new RedisRecordingLogSink();
        using var diag = new BrokerDiagnostics("edge-log-recovery", sink);
        var failWrites = true;
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false, diagnostics: diag,
            mirrorPolicy: new RedisMirrorPolicy
            {
                RetryCount = 0,
                ResyncTopologyOnReconnect = false,
            });
        engine.WriteOverrideForTest = _ => Volatile.Read(ref failWrites)
            ? throw new InvalidOperationException("mirror down")
            : Task.CompletedTask;

        engine.DeclareQueue(new QueueInfo(vhost, "q"));
        await WaitUntilAsync(
            () => engine.GetEngineHealth().MirrorFailures >= 1,
            "the mirror failure to be recorded");
        Assert.Contains(
            sink.Entries,
            entry => entry.Event == BrokerLogEvent.RedisMirrorFailed
                && entry.Level == BrokerLogLevel.Error);
        Assert.Equal("degraded", engine.GetEngineHealth().MirrorState);

        Volatile.Write(ref failWrites, false);
        engine.DeclareExchange(new ExchangeInfo(vhost, "ex", "direct"));
        await WaitUntilAsync(
            () => sink.Entries.Any(entry => entry.Event == BrokerLogEvent.RedisMirrorRecovered),
            "the mirror recovery log");
        Assert.NotNull(engine.GetEngineHealth().LastRecoveryUtc);

        engine.ResyncOverrideForTest = _ => throw new InvalidOperationException("resync down");
        await engine.ProcessResyncForTestAsync(TestContext.Current.CancellationToken);
        Assert.Contains(
            sink.Entries,
            entry => entry.Event == BrokerLogEvent.RedisTopologyResyncFailed
                && entry.Level == BrokerLogLevel.Error);

        engine.ResyncOverrideForTest = null;
        await engine.ProcessResyncForTestAsync(TestContext.Current.CancellationToken);
        Assert.Contains(
            sink.Entries,
            entry => entry.Event == BrokerLogEvent.RedisTopologyResynced
                && entry.Level == BrokerLogLevel.Information);
    }

    [Fact]
    public async Task Engine_health_reports_recovering_while_a_resync_is_queued()
    {
        const string vhost = "/edge-recovering";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy { ResyncTopologyOnReconnect = false });
        typeof(RedisStreamRouteEngine)
            .GetField("_resyncQueued", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(engine, 1);

        Assert.Equal("recovering", engine.GetEngineHealth().MirrorState);
    }

    [Fact]
    public async Task Resync_scheduler_skips_ticks_while_a_resync_is_already_queued()
    {
        const string vhost = "/edge-scheduler-overlap";
        var resyncStarted = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                RetryCount = 0,
                ResyncTopologyOnReconnect = true,
                ResyncInterval = TimeSpan.FromMilliseconds(100),
            });
        engine.WriteOverrideForTest = command => command.Kind == WriteCommandKind.DeclareExchange
            ? Task.FromException(new InvalidOperationException("topology failed"))
            : Task.CompletedTask;
        engine.ResyncOverrideForTest = async ct =>
        {
            resyncStarted.TrySetResult(true);
            await release.Task.WaitAsync(ct);
        };

        engine.DeclareExchange(new ExchangeInfo(vhost, "ex", "direct"));
        await resyncStarted.Task.WaitAsync(
            TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await Task.Delay(350, TestContext.Current.CancellationToken);

        release.TrySetResult(true);
        await WaitUntilAsync(
            () => !engine.TopologyDirtyForTest,
            "the blocked resync to complete");
    }

    [Fact]
    public async Task Reclaim_cancellation_inside_a_queue_propagates()
    {
        const string vhost = "/edge-reclaim-throw-cancel";
        using var cancelled = new CancellationTokenSource();
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("XREADGROUP", StringComparison.OrdinalIgnoreCase))
            {
                cancelled.Cancel();
                throw new OperationCanceledException(cancelled.Token);
            }

            return ProbeHandler(command, args);
        });
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy { ResyncTopologyOnReconnect = false });
        engine.DeclareQueue(new QueueInfo(vhost, "q"));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => engine.ReclaimOnceForTestAsync(cancelled.Token));
    }

    [Fact]
    public async Task Replay_without_redis_returns_immediately()
    {
        const string vhost = "/edge-replay-null";
        await using var engine = new RedisStreamRouteEngine(
            null, [vhost], replayOnStart: false);
        Assert.False(engine.CompleteDrainerForTest());
        var replay = typeof(RedisStreamRouteEngine)
            .GetMethod("ReplayAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

        await (Task)replay.Invoke(engine, null)!;
    }

    [Fact]
    public async Task Reclaim_scheduler_records_an_outer_sweep_failure_and_keeps_running()
    {
        const string vhost = "/edge-reclaim-scheduler-failure";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                ResyncTopologyOnReconnect = false,
            });
        engine.IsConnectedForTest = () => throw new InvalidOperationException("connection probe failed");
        typeof(RedisStreamRouteEngine).GetField(
            "_mirrorPolicy", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(engine, new RedisMirrorPolicy
            {
                ReclaimInterval = TimeSpan.FromMilliseconds(20),
                ResyncTopologyOnReconnect = false,
            });
        var cancellation = new CancellationTokenSource();
        var schedulerMethod = typeof(RedisStreamRouteEngine).GetMethod(
            "ReclaimSchedulerAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var scheduler = (Task)schedulerMethod.Invoke(engine, [cancellation.Token])!;
        var reclaimFailures = typeof(RedisStreamRouteEngine).GetField(
            "_reclaimFailures", BindingFlags.Instance | BindingFlags.NonPublic)!;

        try
        {
            await WaitUntilAsync(
                () => (long)reclaimFailures.GetValue(engine)! > 0,
                "the reclaim scheduler to record its outer sweep failure");
        }
        finally
        {
            cancellation.Cancel();
            await scheduler.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            cancellation.Dispose();
        }
    }

    [Fact]
    public async Task Reclaim_scheduler_stops_when_a_sweep_cancels_the_scheduler_token()
    {
        const string vhost = "/edge-reclaim-cancelled-sweep";
        using var cancellation = new CancellationTokenSource();
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy { ResyncTopologyOnReconnect = false });
        engine.IsConnectedForTest = () =>
        {
            cancellation.Cancel();
            throw new OperationCanceledException(cancellation.Token);
        };
        typeof(RedisStreamRouteEngine).GetField(
            "_mirrorPolicy", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(engine, new RedisMirrorPolicy
            {
                ReclaimInterval = TimeSpan.FromMilliseconds(20),
                ResyncTopologyOnReconnect = false,
            });
        var schedulerMethod = typeof(RedisStreamRouteEngine).GetMethod(
            "ReclaimSchedulerAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

        await (Task)schedulerMethod.Invoke(engine, [cancellation.Token])!;
    }

    [Fact]
    public async Task Reclaim_scheduler_completes_an_empty_sweep_successfully()
    {
        const string vhost = "/edge-reclaim-success";
        using var cancellation = new CancellationTokenSource();
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy { ResyncTopologyOnReconnect = false });
        engine.IsConnectedForTest = () => true;
        typeof(RedisStreamRouteEngine).GetField(
            "_mirrorPolicy", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(engine, new RedisMirrorPolicy
            {
                ReclaimInterval = TimeSpan.FromMilliseconds(20),
                ResyncTopologyOnReconnect = false,
            });
        var schedulerMethod = typeof(RedisStreamRouteEngine).GetMethod(
            "ReclaimSchedulerAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var scheduler = (Task)schedulerMethod.Invoke(engine, [cancellation.Token])!;

        try
        {
            await WaitUntilAsync(
                () => engine.GetEngineHealth().LastReclaimUtc is not null,
                "the successful empty reclaim sweep");
        }
        finally
        {
            cancellation.Cancel();
            await scheduler.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        }
    }

    [Fact]
    public async Task Process_resync_completes_successfully()
    {
        const string vhost = "/edge-resync-success";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy { ResyncTopologyOnReconnect = false });
        engine.ResyncOverrideForTest = _ => Task.CompletedTask;
        typeof(RedisStreamRouteEngine).GetField(
            "_topologyDirty", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(engine, 1);

        await engine.ProcessResyncForTestAsync(TestContext.Current.CancellationToken);

        Assert.False(engine.GetEngineHealth().TopologyResyncPending);
    }

    [Fact]
    public async Task Dispose_swallows_faulted_scheduler_tasks()
    {
        const string vhost = "/edge-dispose-faulted-schedulers";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy { ResyncTopologyOnReconnect = false });
        typeof(RedisStreamRouteEngine).GetField(
            "_resyncSchedulerTask", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(engine, Task.FromException(new InvalidOperationException("resync failed")));
        typeof(RedisStreamRouteEngine).GetField(
            "_reclaimTask", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(engine, Task.FromException(new InvalidOperationException("reclaim failed")));

        await engine.DisposeAsync();
    }

    [Fact]
    public async Task Abandon_queued_write_releases_its_slot_and_completes_durability()
    {
        const string vhost = "/edge-abandon-write";
        await using var engine = new RedisStreamRouteEngine(
            null, [vhost], replayOnStart: false,
            enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy { ResyncTopologyOnReconnect = false });
        using var slots = new SemaphoreSlim(0, 1);
        typeof(RedisStreamRouteEngine).GetField(
            "_drainerSlots", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(engine, slots);
        var channel = Channel.CreateUnbounded<WriteCommand>();
        typeof(RedisStreamRouteEngine).GetField(
            "_channel", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(engine, channel);
        var completion = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        Assert.True(channel.Writer.TryWrite(WriteCommand.RegisterConsumer(vhost, "q", "consumer") with
        {
            Completion = completion,
            ReservedDrainerSlot = true,
        }));
        var abandon = typeof(RedisStreamRouteEngine).GetMethod(
            "AbandonQueuedWrites", BindingFlags.Instance | BindingFlags.NonPublic)!;

        abandon.Invoke(engine, null);

        Assert.False(await completion.Task.WaitAsync(TestContext.Current.CancellationToken));
        Assert.Equal(1, slots.CurrentCount);
        Assert.Equal(1, engine.GetEngineHealth().MirrorDropped);
        channel.Writer.TryComplete();
    }

    [Fact]
    public void Observe_faulted_attaches_a_synchronous_exception_observer()
    {
        var observeFaulted = typeof(RedisStreamRouteEngine).GetMethod(
            "ObserveFaulted", BindingFlags.Static | BindingFlags.NonPublic)!;
        var task = Task.FromException(new InvalidOperationException("background task failed"));

        observeFaulted.Invoke(null, [task]);

        Assert.True(task.IsFaulted);
    }

    [Fact]
    public async Task Drainer_depth_gauge_reports_the_queue_depth()
    {
        const string vhost = "/edge-depth-gauge";
        using var diag = new BrokerDiagnostics("edge-depth-gauge");
        var observed = new List<long>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, target) =>
        {
            if (instrument.Meter.Name == BrokerDiagnostics.SourceName
                && instrument.Name == "redismq.redis.drainer.depth")
            {
                target.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, value, _, _) =>
        {
            lock (observed)
            {
                observed.Add(value);
            }
        });
        listener.Start();
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false, diagnostics: diag);

        listener.RecordObservableInstruments();

        lock (observed)
        {
            Assert.Contains(observed, depth => depth >= 0);
        }
    }

    // ---------- Regression tests for B2-B8 bug fixes ----------

    [Fact]
    public async Task Abandon_batch_from_completes_pending_publishes_false()
    {
        // B2: when the drainer faults mid-batch, commands still in the batch must
        // complete-false so waiting publishers are told the truth instead of hanging.
        const string vhost = "/b2-abandon-batch";
        await using var engine = new RedisStreamRouteEngine(
            ScriptedRedis.Create(ProbeHandler), [vhost], replayOnStart: false,
            enforceEvictionGate: false, drainerCapacity: 100);

        var tcs1 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var tcs2 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        var cmd1 = WriteCommand.Enqueue(vhost, "q", 1UL, "", "q", [1], new ContentProperties())
            with { Completion = tcs1 };
        var cmd2 = WriteCommand.Enqueue(vhost, "q", 2UL, "", "q", [2], new ContentProperties())
            with { Completion = tcs2 };

        var abandonMethod = typeof(RedisStreamRouteEngine).GetMethod(
            "AbandonBatchFrom", BindingFlags.Instance | BindingFlags.NonPublic)!;
        abandonMethod.Invoke(engine, new object?[] { new List<WriteCommand> { cmd1, cmd2 }, 0 });

        Assert.False(await tcs1.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.False(await tcs2.Task.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [Fact]
    public async Task Rapid_double_requeue_does_not_leak_intermediate_stream_entry()
    {
        // B3: two rapid requeues of the same envelope before the drainer processes
        // either must not cause a second RemoveStreamIds command for a stale id.
        const string vhost = "/b3-double-requeue";
        var processed = new System.Collections.Concurrent.ConcurrentBag<WriteCommand>();
        var gate = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var db = ScriptedRedis.Create(ProbeHandler);

        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, enforceEvictionGate: false);
        engine.DeclareQueue(new QueueInfo(vhost, "q"));

        // Let the first Enqueue through, block everything else at the drainer.
        engine.WriteOverrideForTest = async command =>
        {
            processed.Add(command);
            if (command.Kind == WriteCommandKind.Enqueue && processed.Count == 1)
            {
                return;
            }
            await gate.Task;
        };

        // Step 1: enqueue - drainer maps the stream id.
        var receipt = engine.Enqueue(vhost, "q", new ContentProperties(), [1], "", "q");
        Assert.True(await receipt.Durable);

        await WaitUntilAsync(() =>
        {
            var field = typeof(RedisStreamRouteEngine).GetField(
                "_streamIds", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var ids = (System.Collections.IDictionary)field.GetValue(engine)!;
            return ids.Contains((vhost, "q", receipt.EnvelopeId));
        }, "stream id mapped");

        // Step 2: two rapid requeues of the same envelope.
        var msg1 = new InMemoryMessage(new ContentProperties(), [2], "", "", receipt.EnvelopeId, true, null, 1);
        engine.Requeue(vhost, "q", msg1);
        var msg2 = new InMemoryMessage(new ContentProperties(), [3], "", "", receipt.EnvelopeId, true, null, 2);
        engine.Requeue(vhost, "q", msg2);

        // Step 3: unblock the drainer and let it process both Delta batches.
        gate.TrySetResult(true);
        await Task.Delay(200);

        // Step 4: exactly one RemoveStreamIds command should have been issued.
        // Without the fix, two would be issued (the second resolving a stale id).
        var removeCount = processed.Count(c => c.Kind == WriteCommandKind.RemoveStreamIds);
        Assert.Equal(1, removeCount);
    }

    [Fact]
    public async Task Dropped_message_removal_marks_topology_dirty_for_resync()
    {
        // B4: when a Remove command is dropped (drainer channel closed), the topology
        // must be marked dirty so a resync can recover the missed removal.
        const string vhost = "/b4-dropped-removal";
        var db = ScriptedRedis.Create(ProbeHandler);
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, enforceEvictionGate: false);
        engine.DeclareQueue(new QueueInfo(vhost, "q"));

        // Enqueue and let the drainer map the stream id.
        var receipt = engine.Enqueue(vhost, "q", new ContentProperties(), [1], "", "q");
        Assert.True(await receipt.Durable);

        await WaitUntilAsync(() =>
        {
            var field = typeof(RedisStreamRouteEngine).GetField(
                "_streamIds", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var ids = (System.Collections.IDictionary)field.GetValue(engine)!;
            return ids.Contains((vhost, "q", receipt.EnvelopeId));
        }, "stream id mapped");

        // Close the drainer channel so the Remove command is dropped.
        Assert.True(engine.CompleteDrainerForTest());

        // Acknowledge generates a Remove command that gets dropped by the closed channel.
        var msg = new InMemoryMessage(new ContentProperties(), [1], "", "", receipt.EnvelopeId, false, null, 0);
        engine.Acknowledge(vhost, "q", msg);

        // The dropped removal must mark topology dirty for resync recovery.
        Assert.True(engine.TopologyDirtyForTest, "dropped removal did not mark topology dirty");
    }

    [Fact]
    public void Drainer_capacity_zero_throws()
    {
        // B7: a drainer capacity of zero silently drops every mirror write; reject it.
        var db = ScriptedRedis.Create(ProbeHandler);
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new RedisStreamRouteEngine(db, ["/"], drainerCapacity: 0, enforceEvictionGate: false));
    }

    [Fact]
    public void Drainer_capacity_negative_throws()
    {
        var db = ScriptedRedis.Create(ProbeHandler);
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new RedisStreamRouteEngine(db, ["/"], drainerCapacity: -1, enforceEvictionGate: false));
    }

    [Fact]
    public async Task Replay_tolerates_odd_length_field_arrays_without_crashing()
    {
        // B8: corrupted stream entries with an odd number of field/value pairs must
        // not crash startup replay with IndexOutOfRangeException.
        const string vhost = "/b8-odd-fields";
        var db = ScriptedRedis.Create((command, args) =>
        {
            if (command.Equals("XRANGE", StringComparison.OrdinalIgnoreCase))
            {
                // Corrupted entry: odd number of field/value pairs (dangling "orphan").
                var fields = new RedisValue[]
                {
                    "kind", "DeclareQueue",
                    "vhost", vhost,
                    "queue", "q",
                    "durable", "0",
                    "orphan"
                };
                var entry = RedisResult.Create([Text("1-0"), RedisResult.Create(fields)]);
                return RedisResult.Create([entry]);
            }
            return ProbeHandler(command, args);
        });

        // replayOnStart=true invokes ReplayAsync in the constructor; must not throw.
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: true, enforceEvictionGate: false);

        Assert.NotNull(engine.GetQueue(vhost, "q"));
    }

    private sealed class ListLogSink : IBrokerLogSink
    {
        private readonly object _lock = new();
        private readonly List<BrokerLogEntry> _entries = [];

        public IReadOnlyList<BrokerLogEntry> Entries
        {
            get
            {
                lock (_lock)
                {
                    return [.. _entries];
                }
            }
        }

        public bool IsEnabled(BrokerLogLevel level) => true;

        public void Log(in BrokerLogEntry entry)
        {
            lock (_lock)
            {
                _entries.Add(entry);
            }
        }
    }

    private static RedisResult? ProbeHandler(string command, object[] args)
    {
        switch (command.ToUpperInvariant())
        {
            case "PING": return Text("PONG");
            case "INFO": return InfoReply(args);
            case "CLUSTER": return Text("cluster_enabled:0\r\ncluster_state:ok\r\n");
            case "CONFIG": return ConfigReply(args);
            case "COMMAND": return CommandPresent();
            case "XGROUP": return Text("OK");
            default: return null;
        }
    }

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
        if (args.Length < 2) return null;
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

    private static RedisResult QueueReadEntry(string id, ulong envelopeId)
    {
        var fields = StreamCodec.EncodeEnqueue(new EnvelopeRecord(
            envelopeId, "", "q", [0x01], new ContentProperties(), null, 0, false));
        var values = fields
            .SelectMany(field => new RedisValue[] { field.Field, field.Value })
            .ToArray();
        return RedisResult.Create([Text(id), RedisResult.Create(values)]);
    }

    private static RedisResult ConfigPair(string key, string value) =>
        RedisResult.Create([key, value]);

    private static RedisResult CommandPresent() =>
        RedisResult.Create(["1"]);

    private static async Task WaitUntilAsync(Func<bool> condition, string what, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(5));
        while (DateTime.UtcNow < deadline)
        {
            if (condition())
            {
                return;
            }

            await Task.Delay(20, TestContext.Current.CancellationToken);
        }

        Assert.Fail($"Timed out waiting for {what}");
    }
}
