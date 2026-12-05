using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Memory;
using RedisMQ.Redis;
using StackExchange.Redis;
using Xunit;

namespace RedisMQ.Redis.Tests;

// Redis failure recovery: a topology write that fails or is dropped marks the
// topology dirty; a resync rebuilds the per-vhost topology stream from memory
// atomically and removes streams of queues deleted during the outage. Every test
// skips cleanly when Redis is unavailable.
public sealed class RecoveryRedisTests
{
    [Fact]
    public async Task Topology_failure_marks_resync_pending_and_resync_rebuilds_the_stream()
    {
        IDatabase? db = TryConnectRedis();
        if (db is null)
        {
            return;
        }

        var sink = new RedisRecordingLogSink();
        using var diag = new BrokerDiagnostics("resync1", sink);
        using var meter = new RedisMeterCollector();
        string vhost = $"/resync-{Guid.NewGuid():N}";
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, drainerCapacity: 16,
            enforceEvictionGate: false, diagnostics: diag,
            mirrorPolicy: new RedisMirrorPolicy
            {
                RetryCount = 0,
                ResyncTopologyOnReconnect = false,
            });

        engine.WriteOverrideForTest = command => command.Kind == WriteCommandKind.DeclareQueue
            ? throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, "topology down")
            : Task.CompletedTask;
        engine.DeclareExchange(new ExchangeInfo(vhost, "ex", "direct"));
        engine.DeclareQueue(new QueueInfo(vhost, "q"));
        engine.Bind(vhost, "ex", "q", "rk");

        await WaitUntilAsync(() => engine.TopologyDirtyForTest, "topology did not go dirty");
        Assert.True(engine.GetEngineHealth().TopologyResyncPending);
        Assert.Empty(await ReadTopologyAsync(db, vhost));

        engine.WriteOverrideForTest = null;
        await engine.ProcessResyncForTestAsync(TestContext.Current.CancellationToken);

        List<Dictionary<string, string>> entries = await ReadTopologyAsync(db, vhost);
        Assert.Contains(entries, e => e.GetValueOrDefault("kind") == "DeclareExchange"
                                      && e.GetValueOrDefault("exchange") == "ex");
        Assert.Contains(entries, e => e.GetValueOrDefault("kind") == "DeclareQueue"
                                      && e.GetValueOrDefault("queue") == "q");
        Assert.Contains(entries, e => e.GetValueOrDefault("kind") == "Bind"
                                      && e.GetValueOrDefault("exchange") == "ex"
                                      && e.GetValueOrDefault("queue") == "q");
        Assert.False(engine.TopologyDirtyForTest);
        Assert.False(engine.GetEngineHealth().TopologyResyncPending);
        Assert.Equal(1, meter.For("redismq.redis.topology.resyncs")
            .Count(r => r.Tags["broker.instance"] is "resync1"
                        && (string?)r.Tags["outcome"] == "success"));
        Assert.Contains(sink.Entries, e => e.Event == BrokerLogEvent.RedisTopologyResynced);
    }

    [Fact]
    public async Task Resync_deletes_the_stream_of_a_queue_deleted_during_the_outage()
    {
        IDatabase? db = TryConnectRedis();
        if (db is null)
        {
            return;
        }

        string vhost = $"/resync-del-{Guid.NewGuid():N}";
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, drainerCapacity: 16,
            enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                RetryCount = 0,
                ResyncTopologyOnReconnect = false,
            });

        engine.DeclareQueue(new QueueInfo(vhost, "q"));
        engine.RegisterExclusiveQueueOwner(vhost, "q", "conn-1");
        Assert.True(await engine.Enqueue(vhost, "q", new ContentProperties(), [1], "", "q").Durable);
        string queueKey = RedisKeys.QueueKey(vhost, "q");
        await WaitUntilAsync(async () => await db.StreamLengthAsync(queueKey) == 1, "message was not mirrored");

        engine.WriteOverrideForTest = command => command.Kind == WriteCommandKind.DeleteQueue
            ? throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, "delete down")
            : Task.CompletedTask;
        engine.ReconcileConnection("conn-1");
        await WaitUntilAsync(() => engine.TopologyDirtyForTest, "delete did not go dirty");
        Assert.True(await db.KeyExistsAsync(queueKey));

        engine.WriteOverrideForTest = null;
        await engine.ProcessResyncForTestAsync(TestContext.Current.CancellationToken);

        Assert.False(await db.KeyExistsAsync(queueKey));
        List<Dictionary<string, string>> entries = await ReadTopologyAsync(db, vhost);
        Assert.DoesNotContain(entries, e => e.GetValueOrDefault("kind") == "DeclareQueue"
                                            && e.GetValueOrDefault("queue") == "q");
    }

    [Fact]
    public async Task Resync_failure_keeps_topology_dirty_for_the_next_attempt()
    {
        IDatabase? db = TryConnectRedis();
        if (db is null)
        {
            return;
        }

        var sink = new RedisRecordingLogSink();
        using var diag = new BrokerDiagnostics("resync-fail", sink);
        string vhost = $"/resync-fail-{Guid.NewGuid():N}";
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, drainerCapacity: 16,
            enforceEvictionGate: false, diagnostics: diag,
            mirrorPolicy: new RedisMirrorPolicy
            {
                RetryCount = 0,
                ResyncTopologyOnReconnect = false,
            });

        engine.WriteOverrideForTest = _ =>
            throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, "down");
        engine.DeclareQueue(new QueueInfo(vhost, "q"));
        await WaitUntilAsync(() => engine.TopologyDirtyForTest, "topology did not go dirty");

        engine.ResyncOverrideForTest = _ => throw new InvalidOperationException("resync down");
        await engine.ProcessResyncForTestAsync(TestContext.Current.CancellationToken);
        Assert.True(engine.TopologyDirtyForTest);
        Assert.Contains("resync down", engine.GetEngineHealth().LastError);
        Assert.Contains(sink.Entries, e => e.Event == BrokerLogEvent.RedisTopologyResyncFailed);

        engine.ResyncOverrideForTest = null;
        engine.WriteOverrideForTest = null;
        await engine.ProcessResyncForTestAsync(TestContext.Current.CancellationToken);
        Assert.False(engine.TopologyDirtyForTest);
    }

    [Fact]
    public async Task Topology_resync_runs_automatically_after_a_failure()
    {
        IDatabase? db = TryConnectRedis();
        if (db is null)
        {
            return;
        }

        string vhost = $"/resync-auto-{Guid.NewGuid():N}";
        await using var engine = new RedisStreamRouteEngine(
            db, [vhost], replayOnStart: false, drainerCapacity: 16,
            enforceEvictionGate: false,
            mirrorPolicy: new RedisMirrorPolicy
            {
                RetryCount = 0,
                ResyncTopologyOnReconnect = true,
                ResyncInterval = TimeSpan.FromMilliseconds(25),
            });

        engine.WriteOverrideForTest = command => command.Kind == WriteCommandKind.DeclareQueue
            ? throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, "topology down")
            : Task.CompletedTask;
        engine.DeclareExchange(new ExchangeInfo(vhost, "ex", "direct"));
        engine.DeclareQueue(new QueueInfo(vhost, "q"));
        await WaitUntilAsync(() => engine.TopologyDirtyForTest, "topology did not go dirty");

        engine.WriteOverrideForTest = null;
        engine.DeclareExchange(new ExchangeInfo(vhost, "ex2", "direct"));

        await WaitUntilAsync(
            () => !engine.TopologyDirtyForTest,
            "automatic resync did not complete",
            TimeSpan.FromSeconds(5));

        List<Dictionary<string, string>> entries = await ReadTopologyAsync(db, vhost);
        Assert.Contains(entries, e => e.GetValueOrDefault("kind") == "DeclareQueue"
                                      && e.GetValueOrDefault("queue") == "q");
        Assert.Contains(entries, e => e.GetValueOrDefault("kind") == "DeclareExchange"
                                      && e.GetValueOrDefault("exchange") == "ex2");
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

    private static async Task<List<Dictionary<string, string>>> ReadTopologyAsync(IDatabase db, string vhost)
    {
        RedisResult result = await db.ExecuteAsync("XRANGE", RedisKeys.TopologyKey(vhost), "-", "+");
        List<Dictionary<string, string>> entries = [];
        for (int i = 0; i < result.Length; i++)
        {
            var entry = result[i];
            var fields = (string[])entry[1]!;
            Dictionary<string, string> dict = new(StringComparer.Ordinal);
            for (int j = 0; j < fields.Length; j += 2)
            {
                dict[fields[j]!] = fields[j + 1]!;
            }

            entries.Add(dict);
        }

        return entries;
    }

    private static async Task WaitUntilAsync(
        Func<bool> condition,
        string description,
        TimeSpan? timeout = null)
    {
        DateTime deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(5));
        while (DateTime.UtcNow < deadline)
        {
            if (condition())
            {
                return;
            }

            await Task.Delay(25, TestContext.Current.CancellationToken);
        }

        Assert.Fail($"Timed out waiting for {description}");
    }

    private static async Task WaitUntilAsync(
        Func<Task<bool>> condition,
        string description,
        TimeSpan? timeout = null)
    {
        DateTime deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(5));
        while (DateTime.UtcNow < deadline)
        {
            if (await condition())
            {
                return;
            }

            await Task.Delay(25, TestContext.Current.CancellationToken);
        }

        Assert.Fail($"Timed out waiting for {description}");
    }
}
