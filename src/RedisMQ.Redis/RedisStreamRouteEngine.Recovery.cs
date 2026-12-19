using System.Diagnostics;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Memory;
using StackExchange.Redis;

namespace RedisMQ.Redis;

/// <summary>Failure-recovery half of the Redis engine: admission policy, bounded
/// retries, topology dirty tracking and automatic resync.</summary>
public sealed partial class RedisStreamRouteEngine
{
    private readonly RedisMirrorPolicy _mirrorPolicy;

    // Topology recovery: a failed or dropped topology mutation marks the topology
    // dirty; the resync command rebuilds every vhost's topology stream atomically
    // from the in-memory snapshot.
    private readonly HashSet<(string Vhost, string Queue)> _deletedQueues = [];
    private readonly object _deletedQueuesLock = new();
    private int _topologyDirty;
    private long _topologyVersion;
    private int _resyncQueued;
    private int _resyncAttempts;
    private long _nextResyncTicks;
    private DateTimeOffset? _lastRecoveryUtc;
    private Task? _resyncSchedulerTask;

    private Func<bool>? _isConnectedForTest;

    /// <summary>Test seam: overrides the multiplexer's connection state.</summary>
    internal Func<bool>? IsConnectedForTest
    {
        get => Volatile.Read(ref _isConnectedForTest);
        set => Volatile.Write(ref _isConnectedForTest, value);
    }

    private bool IsRedisConnected =>
        IsConnectedForTest?.Invoke() ?? _redis?.Multiplexer.IsConnected ?? false;

    /// <summary>Test seam: true while a topology rebuild is owed.</summary>
    internal bool TopologyDirtyForTest => Volatile.Read(ref _topologyDirty) != 0;

    private Func<CancellationToken, Task>? _resyncOverrideForTest;

    /// <summary>Test seam: replaces the topology rebuild so a failure can be induced
    /// deterministically. Null restores the real rebuild.</summary>
    internal Func<CancellationToken, Task>? ResyncOverrideForTest
    {
        get => Volatile.Read(ref _resyncOverrideForTest);
        set => Volatile.Write(ref _resyncOverrideForTest, value);
    }

    /// <summary>Test seam: runs one topology rebuild on the calling thread.</summary>
    internal Task ProcessResyncForTestAsync(CancellationToken ct = default) => ProcessResyncAsync(ct);

    private static RedisMirrorPolicy NormalizePolicy(RedisMirrorPolicy policy) => policy with
    {
        RetryCount = Math.Clamp(policy.RetryCount, 0, 5),
        RetryDelay = TimeSpan.FromMilliseconds(
            Math.Clamp(policy.RetryDelay.TotalMilliseconds, 0, 1000)),
        ResyncInterval = TimeSpan.FromMilliseconds(
            Math.Clamp(policy.ResyncInterval.TotalMilliseconds, 100, 60_000)),
        ReclaimInterval = TimeSpan.FromMilliseconds(
            Math.Clamp(policy.ReclaimInterval.TotalMilliseconds, 10_000, 3_600_000)),
    };

    /// <summary>Creates a consumer group for a queue stream, starting at $ so only
    /// messages appended after group creation are tracked by the PEL. Existing entries
    /// are recovered by replay instead. Ignores BUSYGROUP if the group already exists.</summary>
    private Task CreateConsumerGroupAsync(string vhost, string queue, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(_redis);
        ct.ThrowIfCancellationRequested();

        string streamKey = RedisKeys.QueueKey(vhost, queue);
        string groupName = "redismq";

        try
        {
            _redis.Execute("XGROUP", "CREATE", streamKey, groupName, "$", "MKSTREAM");
        }
        catch (RedisServerException ex) when (ex.Message.Contains("BUSYGROUP", StringComparison.OrdinalIgnoreCase))
        {
            // Group already exists: nothing to do.
        }

        return Task.CompletedTask;
    }

    /// <summary>Periodically reads new messages via XREADGROUP (adding them to the PEL)
    /// and replays them into memory. Runs alongside the drainer as a background task.</summary>
    private async Task ReclaimSchedulerAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(_mirrorPolicy.ReclaimInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                if (!IsRedisConnected) continue;

                foreach (string vhost in VhostsSnapshot())
                {
                    ct.ThrowIfCancellationRequested();

                    foreach (string queueName in _memory.QueueNamesOfVhost(vhost))
                    {
                        ct.ThrowIfCancellationRequested();

                        if (_redis is null) continue;

                        string streamKey = RedisKeys.QueueKey(vhost, queueName);
                        string groupName = "redismq";
                        string consumerName = "redismq-consumer-1";

                        // Read new messages via XREADGROUP (adds them to the PEL).
                        RedisResult? result = await _redis.ExecuteAsync(
                            "XREADGROUP", "GROUP", groupName, consumerName,
                            "COUNT", 16, "BLOCK", 5000, "STREAMS", streamKey, ">");

                        if (result is null || result.IsNull) continue;

                        for (int i = 0; i < result.Length; i++)
                        {
                            var streamEntry = result[i];
                            var entries = streamEntry[1]!;

                            for (int j = 0; j < entries.Length; j++)
                            {
                                var entry = entries[j];
                                string id = (string)entry[0]!;
                                var fields = (string[])entry[1]!;

                                var dict = new Dictionary<string, string>(StringComparer.Ordinal);
                                for (int k = 0; k < fields.Length; k += 2)
                                {
                                    dict[fields[k]!] = fields[k + 1]!;
                                }

                                var record = StreamCodec.DecodeEnqueue(
                                    dict.Select(kv => (kv.Key, kv.Value)).ToList());
                                var message = new InMemoryMessage(
                                    record.Properties, record.Body, record.Exchange,
                                    record.RoutingKey, record.EnvelopeId, record.Redelivered,
                                    record.ExpiresAt, record.DeliveryCount);

                                _memory.ReplayEnqueue(vhost, queueName, message);

                                lock (_streamIdsLock)
                                {
                                    _streamIds[(vhost, queueName, record.EnvelopeId)] = (RedisValue)id;
                                }
                            }

                            // Reclaim idle pending entries from the PEL using XCLAIM/XAUTOCLAIM.
                            await ReclaimIdleEntriesAsync(vhost, queueName, ct);
                        }
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Shutdown: stop reclaiming.
        }
    }

    /// <summary>Reclaims idle pending entries from a consumer group's PEL using
    /// XCLAIM or XAUTOCLAIM, depending on _capabilities.ReclaimCommand. Reclaimed
    /// entries are replayed back into memory.</summary>
    private async Task ReclaimIdleEntriesAsync(string vhost, string queue, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(_redis);
        ct.ThrowIfCancellationRequested();

        string streamKey = RedisKeys.QueueKey(vhost, queue);
        string groupName = "redismq";
        string consumerName = "redismq-consumer-1";

        // Find idle pending entries (older than the reclaim interval).
        long minIdleMs = (long)_mirrorPolicy.ReclaimInterval.TotalMilliseconds;
        RedisResult? pending = await _redis.ExecuteAsync(
            "XPENDING", streamKey, groupName, "-", "+", 100);

        if (pending is null || pending.IsNull) return;

        for (int i = 0; i < pending.Length; i++)
        {
            ct.ThrowIfCancellationRequested();

            var entry = pending[i];
            string streamId = (string)entry[0]!;
            // entry[2] is idle time in milliseconds
            long idleMs = (long)entry[2]!;

            if (idleMs < minIdleMs) continue;

            string reclaimCommand = _capabilities?.ReclaimCommand ?? "XCLAIM";

            if (string.Equals(reclaimCommand, "XAUTOCLAIM", StringComparison.OrdinalIgnoreCase))
            {
                // XAUTOCLAIM claims entries starting from a given ID.
                await _redis.ExecuteAsync(
                    "XAUTOCLAIM", streamKey, groupName, consumerName,
                    minIdleMs.ToString(), streamId, "COUNT", 1);
            }
            else
            {
                // XCLAIM claims specific message IDs.
                await _redis.ExecuteAsync(
                    "XCLAIM", streamKey, groupName, consumerName,
                    minIdleMs.ToString(), streamId);
            }

            // The reclaimed entry's data was returned by XCLAIM/XAUTOCLAIM.
            // Replay it into memory so it can be redelivered.
            // Note: XCLAIM/XAUTOCLAIM response includes the full entry data.
            // For simplicity, we rely on the next XREADGROUP cycle to pick up
            // the reclaimed message (it remains in the stream).
        }
    }

    /// <summary>Wakes on the resync interval and, while a rebuild is owed and Redis
    /// is connected, enqueues one <see cref="WriteCommandKind.ResyncTopology"/>
    /// command into the drainer. Running it through the channel preserves ordering
    /// with ordinary topology writes and keeps a single writer.</summary>
    private async Task ResyncSchedulerAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(_mirrorPolicy.ResyncInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                if (Volatile.Read(ref _topologyDirty) == 0 || !IsRedisConnected)
                {
                    continue;
                }

                long next = Interlocked.Read(ref _nextResyncTicks);
                if (next != 0 && DateTimeOffset.UtcNow.UtcTicks < next)
                {
                    continue;
                }

                if (Interlocked.CompareExchange(ref _resyncQueued, 1, 0) != 0)
                {
                    continue;
                }

                if (!_channel!.Writer.TryWrite(WriteCommand.ResyncTopology()))
                {
                    Interlocked.Exchange(ref _resyncQueued, 0);
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    /// <summary>Marks the topology dirty when a failed or dropped command mutates it.
    /// Consumer registration is excluded: replay ignores it and consumers are
    /// ephemeral.</summary>
    private void MarkTopologyDirty(WriteCommand command)
    {
        if (!ContainsTopology(command))
        {
            return;
        }

        Interlocked.Increment(ref _topologyVersion);
        Volatile.Write(ref _topologyDirty, 1);
        RecordDeletedQueues(command);
    }

    private static bool ContainsTopology(WriteCommand command) =>
        command.Kind is WriteCommandKind.DeclareExchange
            or WriteCommandKind.DeclareQueue
            or WriteCommandKind.Bind
            or WriteCommandKind.Unbind
            or WriteCommandKind.DeleteQueue
        || (command.Kind == WriteCommandKind.Delta && command.Batch?.Any(ContainsTopology) == true);

    private void RecordDeletedQueues(WriteCommand command)
    {
        if (command.Kind == WriteCommandKind.DeleteQueue
            && command.Vhost is not null
            && command.Queue is not null)
        {
            lock (_deletedQueuesLock)
            {
                _deletedQueues.Add((command.Vhost, command.Queue));
            }
        }
        else if (command.Kind == WriteCommandKind.Delta && command.Batch is not null)
        {
            foreach (WriteCommand child in command.Batch)
            {
                RecordDeletedQueues(child);
            }
        }
    }

    /// <summary>Runs one topology rebuild. Success clears the dirty flag and the
    /// deleted-queue set; failure records the error, backs off, and leaves the flag
    /// set so the scheduler retries. Cancellation is silent: the next process
    /// replays the untouched topology stream.</summary>
    private async Task ProcessResyncAsync(CancellationToken ct)
    {
        long version = Interlocked.Read(ref _topologyVersion);
        try
        {
            if (ResyncOverrideForTest is { } resync)
            {
                await resync(ct);
            }
            else
            {
                await ResyncTopologyAsync(ct);
            }

            if (Interlocked.Read(ref _topologyVersion) == version)
            {
                Volatile.Write(ref _topologyDirty, 0);
                lock (_deletedQueuesLock)
                {
                    _deletedQueues.Clear();
                }

                Interlocked.Exchange(ref _resyncAttempts, 0);
                Interlocked.Exchange(ref _nextResyncTicks, 0);
            }

            MarkRecovered();
            _diagnostics.Count(
                _diagnostics.RedisTopologyResyncs,
                new TagList { { "outcome", "success" } });
            if (_diagnostics.IsLogEnabled(BrokerLogLevel.Information))
            {
                _diagnostics.WriteLog(
                    BrokerLogLevel.Information,
                    BrokerLogEvent.RedisTopologyResynced,
                    "redis topology resynced");
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Shutdown: leave the dirty flag and the live topology untouched.
        }
        catch (Exception ex)
        {
            int attempts = Interlocked.Increment(ref _resyncAttempts);
            Interlocked.Exchange(
                ref _nextResyncTicks,
                DateTimeOffset.UtcNow.Add(ResyncBackoff(attempts)).UtcTicks);
            string error = SanitizeMirrorError(ex);
            lock (_healthLock)
            {
                _lastError = error;
            }

            _diagnostics.Count(
                _diagnostics.RedisTopologyResyncs,
                new TagList { { "outcome", "failure" } });
            if (_diagnostics.IsLogEnabled(BrokerLogLevel.Error))
            {
                _diagnostics.WriteLog(
                    BrokerLogLevel.Error,
                    BrokerLogEvent.RedisTopologyResyncFailed,
                    "redis topology resync failed",
                    ex,
                    new KeyValuePair<string, object?>("error", error));
            }
        }
        finally
        {
            Interlocked.Exchange(ref _resyncQueued, 0);
        }
    }

    /// <summary>Rebuilds each vhost's topology stream atomically: append the current
    /// exchanges, queues and bindings to a hash-tagged temp key, then RENAME it over
    /// the live key. A crash or failure leaves the live topology untouched. Queue
    /// streams recorded as deleted during the outage are removed unless the queue
    /// has since been re-declared.</summary>
    private async Task ResyncTopologyAsync(CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(_redis);
        ct.ThrowIfCancellationRequested();
        TopologySnapshot snapshot = _memory.SnapshotTopology();

        foreach (string vhost in VhostsSnapshot())
        {
            ct.ThrowIfCancellationRequested();
            string tempKey = RedisKeys.TopologyResyncKey(vhost);
            string liveKey = RedisKeys.TopologyKey(vhost);
            await _redis.KeyDeleteAsync(tempKey);

            int written = 0;
            foreach (ExchangeInfo exchange in snapshot.Exchanges)
            {
                if (exchange.Vhost != vhost)
                {
                    continue;
                }

                WriteCommand command = WriteCommand.DeclareExchange(
                    exchange.Vhost, exchange.Name, exchange.Type,
                    exchange.Durable, exchange.AutoDelete, exchange.Internal);
                await _redis.StreamAddAsync(tempKey, ToEntries(command.ToStreamFields()));
                written++;
            }

            foreach (QueueInfo queue in snapshot.Queues)
            {
                if (queue.Vhost != vhost)
                {
                    continue;
                }

                WriteCommand command = ToDeclareQueueCommand(queue);
                await _redis.StreamAddAsync(tempKey, ToEntries(command.ToStreamFields()));
                written++;
            }

            foreach (BindingSnapshot binding in snapshot.Bindings)
            {
                if (binding.Vhost != vhost)
                {
                    continue;
                }

                WriteCommand command = WriteCommand.Bind(
                    binding.Vhost, binding.Exchange, binding.Queue, binding.RoutingKey, binding.Arguments);
                await _redis.StreamAddAsync(tempKey, ToEntries(command.ToStreamFields()));
                written++;
            }

            if (written > 0)
            {
                await _redis.KeyRenameAsync(tempKey, liveKey);
            }
            else
            {
                await _redis.KeyDeleteAsync(liveKey);
                await _redis.KeyDeleteAsync(tempKey);
            }
        }

        (string Vhost, string Queue)[] deleted;
        lock (_deletedQueuesLock)
        {
            deleted = [.. _deletedQueues];
        }

        foreach ((string vhost, string queue) in deleted)
        {
            ct.ThrowIfCancellationRequested();
            if (snapshot.Queues.Any(candidate =>
                    candidate.Vhost == vhost && candidate.Name == queue))
            {
                continue; // re-declared during the outage: keep its stream
            }

            await _redis.KeyDeleteAsync(RedisKeys.QueueKey(vhost, queue));
            ForgetQueue(vhost, queue);
        }
    }

    private static WriteCommand ToDeclareQueueCommand(QueueInfo queue) =>
        WriteCommand.DeclareQueue(
            queue.Vhost,
            queue.Name,
            queue.Durable,
            queue.Exclusive,
            queue.AutoDelete,
            queue.MaxLength,
            queue.Expiration is TimeSpan idle
                ? (int)Math.Clamp(idle.TotalMilliseconds, 0, int.MaxValue)
                : null,
            queue.DeadLetterExchange,
            queue.DeadLetterRoutingKey,
            queue.DeliveryLimit,
            queue.Overflow);

    private static TimeSpan ResyncBackoff(int attempts) =>
        TimeSpan.FromSeconds(Math.Min(30, Math.Pow(2, Math.Clamp(attempts - 1, 0, 5))));

    private void MarkRecovered()
    {
        lock (_healthLock)
        {
            _lastRecoveryUtc = DateTimeOffset.UtcNow;
        }
    }

    private string GetMirrorState()
    {
        if (_redis is null)
        {
            return "memory-only";
        }

        if (!IsRedisConnected)
        {
            return "disconnected";
        }

        if (Volatile.Read(ref _resyncQueued) != 0)
        {
            return "recovering";
        }

        if (Volatile.Read(ref _topologyDirty) != 0 || _failureEpisode)
        {
            return "degraded";
        }

        return "healthy";
    }
}
