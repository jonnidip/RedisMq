using System.Diagnostics;
using System.Globalization;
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

    // Reclaim state: a per-engine consumer name distinguishes this process from a
    // crashed predecessor; failures are counted and surfaced in health/metrics.
    private readonly string _reclaimConsumerName = $"redismq-consumer-{Guid.NewGuid():N}";
    private long _reclaimFailures;
    private DateTimeOffset? _lastReclaimUtc;
    private DateTimeOffset? _lastReclaimFailureUtc;

    private static string ConsumerGroupName(string vhost, string queue) =>
        $"redismq:{vhost}:{queue}";

    private static bool IsBusyGroup(RedisServerException ex) =>
        ex.Message.Contains("BUSYGROUP", StringComparison.OrdinalIgnoreCase);

    private static bool IsNoGroup(RedisServerException ex) =>
        ex.Message.Contains("NOGROUP", StringComparison.OrdinalIgnoreCase);

    private void RequestConsumerGroup(string vhost, string queue) =>
        EnqueueCommand(WriteCommand.EnsureConsumerGroup(vhost, queue));

    /// <summary>Creates the queue stream's consumer group at <c>$</c> so existing
    /// entries are recovered by replay, not reclaim. Runs on the drainer (never the
    /// frame pump); BUSYGROUP is benign.</summary>
    private async Task EnsureConsumerGroupAsync(string vhost, string queue)
    {
        ArgumentNullException.ThrowIfNull(_redis);
        var streamKey = RedisKeys.QueueKey(vhost, queue);
        var groupName = ConsumerGroupName(vhost, queue);
        try
        {
            await _redis.ExecuteAsync(
                "XGROUP", "CREATE", streamKey, groupName, "$", "MKSTREAM");
        }
        catch (RedisServerException ex) when (IsBusyGroup(ex))
        {
            // Group already exists: nothing to do.
        }
    }

    /// <summary>Test seam: runs one reclaim sweep on the calling thread.</summary>
    internal Task ReclaimOnceForTestAsync(CancellationToken ct = default) =>
        SweepReclaimAsync(ct);

    /// <summary>Periodically reads new stream entries into the PEL and reclaims idle
    /// pending entries. Per-queue failures are recorded and contained so the
    /// scheduler keeps running instead of faulting permanently.</summary>
    private async Task ReclaimSchedulerAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(_mirrorPolicy.ReclaimInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                try
                {
                    await SweepReclaimAsync(ct);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    // A failure outside the per-queue guard must not fault the task
                    // permanently; record it and keep sweeping on the next tick.
                    RecordReclaimFailure(string.Empty, string.Empty, ex);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Shutdown: stop reclaiming.
        }
    }

    private async Task SweepReclaimAsync(CancellationToken ct)
    {
        if (_redis is null || !IsRedisConnected)
        {
            return;
        }

        foreach (var vhost in VhostsSnapshot())
        {
            string[] queues = [.. _memory.QueueNamesOfVhost(vhost)];
            foreach (var queueName in queues)
            {
                ct.ThrowIfCancellationRequested();
                try
                {
                    await ReclaimQueueAsync(vhost, queueName, ct);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    RecordReclaimFailure(vhost, queueName, ex);
                }
            }
        }

        lock (_healthLock)
        {
            _lastReclaimUtc = DateTimeOffset.UtcNow;
        }
    }

    private void RecordReclaimFailure(string vhost, string queue, Exception ex)
    {
        Interlocked.Increment(ref _reclaimFailures);
        var error = SanitizeMirrorError(ex);
        lock (_healthLock)
        {
            _lastReclaimFailureUtc = DateTimeOffset.UtcNow;
        }

        _diagnostics.Count(
            _diagnostics.RedisReclaimFailures,
            new TagList { { "vhost", vhost }, { "queue", queue } });
        if (_diagnostics.IsLogEnabled(BrokerLogLevel.Warning))
        {
            _diagnostics.WriteLog(
                BrokerLogLevel.Warning,
                BrokerLogEvent.RedisReclaimFailed,
                "redis reclaim sweep failed",
                ex,
                new KeyValuePair<string, object?>("vhost", vhost),
                new KeyValuePair<string, object?>("queue", queue),
                new KeyValuePair<string, object?>("error", error));
        }
    }

    /// <summary>One non-blocking pass over a queue: XREADGROUP (no BLOCK) to place new
    /// entries in the PEL, then reclaim idle pending entries. Entries are replayed
    /// only when missing from memory.</summary>
    private async Task ReclaimQueueAsync(string vhost, string queue, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(_redis);
        var streamKey = RedisKeys.QueueKey(vhost, queue);
        var groupName = ConsumerGroupName(vhost, queue);

        const int readBatch = 64;
        for (var page = 0; page < 8; page++)
        {
            ct.ThrowIfCancellationRequested();
            RedisResult? read;
            try
            {
                read = await _redis.ExecuteAsync(
                    "XREADGROUP", "GROUP", groupName, _reclaimConsumerName,
                    "COUNT", readBatch, "STREAMS", streamKey, ">");
            }
            catch (RedisServerException ex) when (IsNoGroup(ex))
            {
                RequestConsumerGroup(vhost, queue);
                return;
            }

            if (read is null || read.IsNull)
            {
                break;
            }

            var processed = ReplayReadEntries(vhost, queue, read);
            if (processed < readBatch)
            {
                break;
            }
        }

        await ReclaimIdleEntriesAsync(vhost, queue, groupName, ct);
    }

    private int ReplayReadEntries(string vhost, string queue, RedisResult result)
    {
        var processed = 0;
        for (var i = 0; i < result.Length; i++)
        {
            var streamReply = result[i];
            if (streamReply.IsNull || streamReply.Length < 2)
            {
                continue;
            }

            processed += ReplayEntries(vhost, queue, streamReply[1]);
        }

        return processed;
    }

    /// <summary>Decodes stream entries and replays only those whose envelope id is not
    /// already active in memory. Returns the number of entries examined.</summary>
    private int ReplayEntries(string vhost, string queue, RedisResult? entries)
    {
        if (entries is null || entries.IsNull)
        {
            return 0;
        }

        var processed = 0;
        for (var i = 0; i < entries.Length; i++)
        {
            if (!TryDecodeReplayEntry(entries[i], out var id, out var record))
            {
                continue;
            }

            ReplayDecodedEntry(vhost, queue, id, record);
            processed++;
        }

        return processed;
    }

    private static bool TryDecodeReplayEntry(
        RedisResult entry,
        out string id,
        out EnvelopeRecord record)
    {
        id = string.Empty;
        record = null!;
        if (entry.IsNull || entry.Length < 2)
        {
            return false;
        }

        var candidateId = entry[0].ToString();
        var fieldsResult = entry[1];
        if (string.IsNullOrEmpty(candidateId) || fieldsResult.IsNull)
        {
            return false;
        }

        var dict = DecodeReplayFields(fieldsResult);
        id = candidateId;
        record = StreamCodec.DecodeEnqueue(
            dict.Select(kv => (kv.Key, kv.Value)).ToList());
        return true;
    }

    private static Dictionary<string, string> DecodeReplayFields(RedisResult fieldsResult)
    {
        var fieldCount = fieldsResult.Length;
        var dict = new Dictionary<string, string>(StringComparer.Ordinal);
        for (var k = 0; k + 1 < fieldCount; k += 2)
        {
            dict[fieldsResult[k].ToString() ?? string.Empty] =
                fieldsResult[k + 1].ToString() ?? string.Empty;
        }

        return dict;
    }

    private void ReplayDecodedEntry(
        string vhost,
        string queue,
        string id,
        EnvelopeRecord record)
    {
        if (_memory.ContainsEnvelope(vhost, queue, record.EnvelopeId))
        {
            CountReplayEntryOutcome("duplicate");
            return;
        }

        var message = new InMemoryMessage(
            record.Properties, record.Body, record.Exchange,
            record.RoutingKey, record.EnvelopeId, record.Redelivered,
            record.ExpiresAt, record.DeliveryCount);
        _memory.ReplayEnqueue(vhost, queue, message);
        lock (_streamIdsLock)
        {
            _streamIds[(vhost, queue, record.EnvelopeId)] = (RedisValue)id;
        }

        CountReplayEntryOutcome("replayed");
    }

    private void CountReplayEntryOutcome(string outcome)
    {
        _diagnostics.Count(
            _diagnostics.RedisReclaimEntries,
            new TagList { { "outcome", outcome } });
    }

    /// <summary>Reclaims idle pending entries with XCLAIM or XAUTOCLAIM (per
    /// <see cref="_capabilities"/>) and replays their decoded entries into memory.
    /// XAUTOCLAIM scans from cursor 0-0; XCLAIM pages XPENDING and claims batches of
    /// already-idle ids, so more than one page of pending entries is not starved.</summary>
    private async Task ReclaimIdleEntriesAsync(
        string vhost, string queue, string groupName, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(_redis);
        var redis = _redis;
        var streamKey = RedisKeys.QueueKey(vhost, queue);
        var minIdleMs = Math.Max(1, (long)_mirrorPolicy.ReclaimInterval.TotalMilliseconds);
        var minIdle = minIdleMs.ToString(CultureInfo.InvariantCulture);

        var useAutoClaim = string.Equals(
            _capabilities?.ReclaimCommand, "XAUTOCLAIM", StringComparison.OrdinalIgnoreCase);
        if (useAutoClaim)
        {
            await ReclaimWithAutoClaimAsync(redis, vhost, queue, groupName, ct, streamKey, minIdle);

            return;
        }

        var idleIds = await GetIdlePendingStreamIdsAsync(
            redis, vhost, queue, groupName, minIdleMs, ct);
        if (idleIds is null)
        {
            return;
        }

        const int claimChunkSize = 100;
        await ClaimIdleStreamIdsAsync(
            redis, vhost, queue, groupName, ct, idleIds, claimChunkSize, streamKey, minIdle);
    }

    private async Task<List<RedisValue>?> GetIdlePendingStreamIdsAsync(
        IDatabase redis, string vhost, string queue, string groupName, long minIdleMs, CancellationToken ct)
    {
        List<RedisValue> idleIds = [];
        const int pendingPageSize = 100;
        var pendingCursor = "-";
        for (var page = 0; page < 8; page++)
        {
            ct.ThrowIfCancellationRequested();
            var start = pendingCursor == "-" ? "-" : $"({pendingCursor}";
            RedisResult? pending;
            try
            {
                pending = await redis.ExecuteAsync(
                    "XPENDING", RedisKeys.QueueKey(vhost, queue), groupName, start, "+", pendingPageSize);
            }
            catch (RedisServerException ex) when (IsNoGroup(ex))
            {
                RequestConsumerGroup(vhost, queue);
                return null;
            }

            if (pending is null || pending.IsNull)
            {
                break;
            }

            var entriesOnPage = CollectIdlePendingEntries(minIdleMs, pending, idleIds, out var lastId);

            if (entriesOnPage < pendingPageSize
                || string.IsNullOrEmpty(lastId)
                || string.Equals(lastId, pendingCursor, StringComparison.Ordinal))
            {
                break;
            }

            pendingCursor = lastId;
        }

        return idleIds;
    }

    private static int CollectIdlePendingEntries(long minIdleMs, RedisResult pending, List<RedisValue> idleIds, out string lastId)
    {
        var entriesOnPage = 0;
        lastId = string.Empty;
        for (var i = 0; i < pending.Length; i++)
        {
            var entry = pending[i];
            if (entry.IsNull || entry.Length < 3)
            {
                continue;
            }

            var id = entry[0].ToString();
            if (string.IsNullOrEmpty(id))
            {
                continue;
            }

            entriesOnPage++;
            lastId = id;
            if (long.TryParse(
                    entry[2].ToString(),
                    NumberStyles.Integer,
                    CultureInfo.InvariantCulture,
                    out var idleMs)
                && idleMs >= minIdleMs)
            {
                idleIds.Add((RedisValue)id);
            }
        }

        return entriesOnPage;
    }

    private async Task ClaimIdleStreamIdsAsync(IDatabase redis, string vhost, string queue, string groupName, CancellationToken ct,
        List<RedisValue> idleIds, int claimChunkSize, string streamKey, string minIdle)
    {
        for (var offset = 0; offset < idleIds.Count; offset += claimChunkSize)
        {
            ct.ThrowIfCancellationRequested();
            var count = Math.Min(claimChunkSize, idleIds.Count - offset);
            var args = new object[4 + count];
            args[0] = streamKey;
            args[1] = groupName;
            args[2] = _reclaimConsumerName;
            args[3] = minIdle;
            for (var i = 0; i < count; i++)
            {
                args[4 + i] = idleIds[offset + i].ToString();
            }

            RedisResult? claimed;
            try
            {
                claimed = await redis.ExecuteAsync("XCLAIM", args);
            }
            catch (RedisServerException ex) when (IsNoGroup(ex))
            {
                RequestConsumerGroup(vhost, queue);
                return;
            }

            if (claimed is not null && !claimed.IsNull)
            {
                ReplayEntries(vhost, queue, claimed);
            }
        }
    }

    private async Task ReclaimWithAutoClaimAsync(IDatabase redis, string vhost, string queue, string groupName, CancellationToken ct,
        string streamKey, string minIdle)
    {
        var cursor = "0-0";
        for (var page = 0; page < 10; page++)
        {
            ct.ThrowIfCancellationRequested();
            RedisResult? claimed;
            try
            {
                claimed = await redis.ExecuteAsync(
                    "XAUTOCLAIM", streamKey, groupName, _reclaimConsumerName,
                    minIdle, cursor, "COUNT", 100);
            }
            catch (RedisServerException ex) when (IsNoGroup(ex))
            {
                RequestConsumerGroup(vhost, queue);
                return;
            }

            if (claimed is null || claimed.IsNull || claimed.Length < 2)
            {
                break;
            }

            ReplayEntries(vhost, queue, claimed[1]);
            var next = claimed[0].ToString() ?? string.Empty;
            if (string.IsNullOrEmpty(next) || next == "0-0")
            {
                break;
            }

            cursor = next;
        }
    }

    /// <summary>Issues XCLAIM for the explicit stream ids carried by a
    /// <see cref="WriteCommandKind.XClaim"/> command, transferring them to this
    /// engine's reclaim consumer. NOGROUP re-queues consumer-group creation.</summary>
    private async Task XClaimStreamIdsAsync(WriteCommand command)
    {
        ArgumentNullException.ThrowIfNull(_redis);
        if (command.StreamIds is not { Length: > 0 } streamIds)
        {
            return;
        }

        var vhost = command.Vhost ?? string.Empty;
        var queue = command.Queue ?? string.Empty;
        var streamKey = RedisKeys.QueueKey(vhost, queue);
        var groupName = ConsumerGroupName(vhost, queue);
        var args = new object[4 + streamIds.Length];
        args[0] = streamKey;
        args[1] = groupName;
        args[2] = _reclaimConsumerName;
        args[3] = "0";
        for (var i = 0; i < streamIds.Length; i++)
        {
            args[4 + i] = streamIds[i];
        }

        try
        {
            await _redis.ExecuteAsync("XCLAIM", args);
        }
        catch (RedisServerException ex) when (IsNoGroup(ex))
        {
            RequestConsumerGroup(vhost, queue);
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

                var next = Interlocked.Read(ref _nextResyncTicks);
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
            or WriteCommandKind.Remove
            or WriteCommandKind.RemoveStreamIds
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
            foreach (var child in command.Batch)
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
        var version = Interlocked.Read(ref _topologyVersion);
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
            var attempts = Interlocked.Increment(ref _resyncAttempts);
            Interlocked.Exchange(
                ref _nextResyncTicks,
                DateTimeOffset.UtcNow.Add(ResyncBackoff(attempts)).UtcTicks);
            var error = SanitizeMirrorError(ex);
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
        var snapshot = _memory.SnapshotTopology();

        foreach (var vhost in VhostsSnapshot())
        {
            await ResyncVhostTopologyAsync(vhost, snapshot, ct);
        }

        await DeleteRecordedQueuesAsync(snapshot, ct);
    }

    private async Task ResyncVhostTopologyAsync(
        string vhost,
        TopologySnapshot snapshot,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var tempKey = RedisKeys.TopologyResyncKey(vhost);
        var liveKey = RedisKeys.TopologyKey(vhost);
        await _redis!.KeyDeleteAsync(tempKey);

        var written = 0;
        written += await AppendExchangeEntriesAsync(tempKey, vhost, snapshot.Exchanges);
        written += await AppendQueueEntriesAsync(tempKey, vhost, snapshot.Queues);
        written += await AppendBindingEntriesAsync(tempKey, vhost, snapshot.Bindings);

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

    private async Task<int> AppendExchangeEntriesAsync(
        string tempKey,
        string vhost,
        IReadOnlyList<ExchangeInfo> exchanges)
    {
        var written = 0;
        foreach (var exchange in exchanges)
        {
            if (exchange.Vhost != vhost)
            {
                continue;
            }

            var command = WriteCommand.DeclareExchange(
                exchange.Vhost, exchange.Name, exchange.Type,
                exchange.Durable, exchange.AutoDelete, exchange.Internal);
            await _redis!.StreamAddAsync(tempKey, ToEntries(command.ToStreamFields()));
            written++;
        }

        return written;
    }

    private async Task<int> AppendQueueEntriesAsync(
        string tempKey,
        string vhost,
        IReadOnlyList<QueueInfo> queues)
    {
        var written = 0;
        foreach (var queue in queues)
        {
            if (queue.Vhost != vhost)
            {
                continue;
            }

            var command = ToDeclareQueueCommand(queue);
            await _redis!.StreamAddAsync(tempKey, ToEntries(command.ToStreamFields()));
            written++;
        }

        return written;
    }

    private async Task<int> AppendBindingEntriesAsync(
        string tempKey,
        string vhost,
        IReadOnlyList<BindingSnapshot> bindings)
    {
        var written = 0;
        foreach (var binding in bindings)
        {
            if (binding.Vhost != vhost)
            {
                continue;
            }

            var command = WriteCommand.Bind(
                binding.Vhost, binding.Exchange, binding.Queue, binding.RoutingKey, binding.Arguments);
            await _redis!.StreamAddAsync(tempKey, ToEntries(command.ToStreamFields()));
            written++;
        }

        return written;
    }

    private async Task DeleteRecordedQueuesAsync(
        TopologySnapshot snapshot,
        CancellationToken ct)
    {
        (string Vhost, string Queue)[] deleted;
        lock (_deletedQueuesLock)
        {
            deleted = [.. _deletedQueues];
        }

        foreach (var (vhost, queue) in deleted)
        {
            ct.ThrowIfCancellationRequested();
            if (IsQueueDeclared(snapshot, vhost, queue))
            {
                continue; // re-declared during the outage: keep its stream
            }

            await _redis!.KeyDeleteAsync(RedisKeys.QueueKey(vhost, queue));
            ForgetQueue(vhost, queue);
        }
    }

    private static bool IsQueueDeclared(TopologySnapshot snapshot, string vhost, string queue) =>
        snapshot.Queues.Any(candidate =>
            candidate.Vhost == vhost && candidate.Name == queue);

    private static WriteCommand ToDeclareQueueCommand(QueueInfo queue) =>
        WriteCommand.DeclareQueue(
            queue.Vhost,
            queue.Name,
            queue.Durable,
            queue.Exclusive,
            queue.AutoDelete,
            queue.MaxLength,
            queue.Expiration is { } idle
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
