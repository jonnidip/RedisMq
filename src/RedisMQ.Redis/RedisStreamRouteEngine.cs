using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Threading.Channels;
using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Memory;
using RedisMQ.Broker.Server;
using StackExchange.Redis;

namespace RedisMQ.Redis;

/// <summary>
/// M1 route engine: a Redis Streams write-ahead log behind the synchronous
/// <see cref="IRouteEngine"/> seam. <see cref="InMemoryEngine"/> is the system of
/// record for reads and credit gating; every mutating call is mirrored to Redis
/// Streams asynchronously by a single background drainer so the protocol path
/// never blocks on Redis.
/// </summary>
public sealed partial class RedisStreamRouteEngine : IRouteEngine, IEngineDiagnostics, IVhostLifecycle, IAsyncDisposable
{
    private readonly IDatabase? _redis;
    private readonly object _vhostsLock = new();
    private readonly List<string> _vhosts;
    private readonly InMemoryEngine _memory;
    private readonly BrokerDiagnostics _diagnostics;
    private readonly Channel<WriteCommand>? _channel;
    private readonly Task? _drainerTask;
    private readonly SemaphoreSlim? _drainerSlots;
    private readonly int _drainerBatchSize;
    private readonly CancellationTokenSource _stopCts = new();
    private readonly RedisCapabilities? _capabilities;

    // Reclaim task: reads new messages via XREADGROUP (adding them to the PEL) and
    // periodically sweeps idle pending entries with XCLAIM/XAUTOCLAIM.
    private readonly Task? _reclaimTask;

    // Mirror health: written by the drainer and the protocol path, read under
    // _healthLock by GetEngineHealth.
    private readonly object _healthLock = new();
    private long _mirrorFailures;
    private long _mirrorDropped;
    private long _mirrorRetries;
    private DateTimeOffset? _lastMirrorFailureUtc;
    private DateTimeOffset? _lastMirrorDropUtc;
    private string? _lastError;
    private volatile bool _failureEpisode;
    private IDisposable? _depthGauge;

    // Exclusive queue ownership for connection teardown reconciliation: each
    // exclusive queue maps to the connection that declared it.
    private readonly Dictionary<(string Vhost, string Queue), string> _exclusiveQueues = [];

    // The envelope-id -> stream-id map the settle path resolves against. Written by
    // the drainer after each XADD, read (and stashed) by MirrorDelta before a batch
    // can overwrite an entry for the same envelope id.
    private readonly Dictionary<(string Vhost, string Queue, ulong EnvelopeId), RedisValue> _streamIds = [];
    private readonly object _streamIdsLock = new();

    /// <summary>
    /// Creates the engine. <paramref name="redis"/> may be null (e.g. Redis
    /// unavailable); in that case all writes go to memory only and no drainer
    /// is started. When <paramref name="replayOnStart"/> is true, Redis topology
    /// and ready-queue streams are replayed into memory before the engine serves.
    /// The backend is probed for its deployment profile and capabilities. When
    /// <paramref name="enforceEvictionGate"/> is true, the startup durability gate is
    /// applied using <paramref name="capabilityOptions"/> (Refuse by default); unsafe
    /// eviction, missing AOF, self-managed cluster non-AOF and probe failures either
    /// throw or warn according to its <see cref="RedisCapabilityOptions.DurabilityPolicy"/>.
    /// Passing <c>enforceEvictionGate: false</c> disables the gate entirely.
    /// </summary>
    public RedisStreamRouteEngine(IDatabase? redis, IReadOnlyList<string> vhosts, bool replayOnStart = true, int drainerCapacity = 1024, bool enforceEvictionGate = true, BrokerDiagnostics? diagnostics = null, int drainerBatchSize = 256, RedisMirrorPolicy? mirrorPolicy = null, RedisCapabilityOptions? capabilityOptions = null)
    {
        ArgumentNullException.ThrowIfNull(vhosts);
        if (vhosts.Count == 0)
        {
            throw new ArgumentException("At least one vhost is required", nameof(vhosts));
        }
        if (drainerCapacity <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(drainerCapacity),
                drainerCapacity,
                "Drainer capacity must be positive; a capacity of zero drops every mirror write.");
        }
        _redis = redis;
        _vhosts = [.. vhosts];
        _mirrorPolicy = NormalizePolicy(mirrorPolicy ?? new RedisMirrorPolicy());
        _drainerBatchSize = Math.Clamp(drainerBatchSize, 1, Math.Max(1, drainerCapacity));
        _diagnostics = diagnostics ?? new BrokerDiagnostics();
        _memory = new InMemoryEngine(vhosts, _diagnostics);

        try
        {
            if (redis is not null)
            {
                var capabilities = ProbeRedisCapabilities(redis, capabilityOptions);
                _capabilities = capabilities;
                var durabilityPolicy = ResolveDurabilityPolicy(enforceEvictionGate, capabilityOptions);
                RedisDurabilityGate.Enforce(capabilities, durabilityPolicy, _diagnostics);

                _channel = Channel.CreateBounded<WriteCommand>(
                    new BoundedChannelOptions(drainerCapacity) { FullMode = BoundedChannelFullMode.Wait });
                _drainerSlots = new SemaphoreSlim(drainerCapacity, drainerCapacity);
                _drainerTask = Task.Run(() => DrainAsync(_stopCts.Token));
                RegisterDepthGauge();
                StartResyncSchedulerIfNeeded();
            }

            if (replayOnStart && redis is not null)
            {
                ReplayOnStartup();
            }

            if (redis is not null)
            {
                _reclaimTask = Task.Run(() => ReclaimSchedulerAsync(_stopCts.Token));
            }
        }
        catch
        {
            Task.Run(() => CleanupFailedConstructionAsync()).GetAwaiter().GetResult();
            throw;
        }
    }

    private RedisCapabilities ProbeRedisCapabilities(
        IDatabase redis,
        RedisCapabilityOptions? capabilityOptions)
    {
        var capabilities = RedisCapabilityProbe.Probe(redis, capabilityOptions?.Profile);
        LogDetectedProfile(capabilities);
        return capabilities;
    }

    private static RedisDurabilityPolicy ResolveDurabilityPolicy(
        bool enforceEvictionGate,
        RedisCapabilityOptions? capabilityOptions) =>
        !enforceEvictionGate
            ? RedisDurabilityPolicy.Off
            : capabilityOptions?.DurabilityPolicy ?? RedisDurabilityPolicy.Refuse;

    private void RegisterDepthGauge()
    {
        _depthGauge = _diagnostics.RegisterObservableGauge(
            "redismq.redis.drainer.depth",
            "{command}",
            "Commands queued in the Redis drainer.",
            () => [new Measurement<long>(_channel!.Reader.Count)]);
    }

    private void StartResyncSchedulerIfNeeded()
    {
        if (_mirrorPolicy.ResyncTopologyOnReconnect)
        {
            _resyncSchedulerTask = Task.Run(() => ResyncSchedulerAsync(_stopCts.Token));
        }
    }

    private void ReplayOnStartup()
    {
        try
        {
            // Run on the thread pool to avoid a potential deadlock under a
            // SynchronizationContext (GetResult() blocks the calling thread).
            Task.Run(() => ReplayAsync()).GetAwaiter().GetResult();
        }
        catch
        {
            _diagnostics.Count(_diagnostics.RedisReplayFailures, new TagList());
            if (_diagnostics.IsLogEnabled(BrokerLogLevel.Error))
            {
                _diagnostics.WriteLog(
                    BrokerLogLevel.Error,
                    BrokerLogEvent.RedisMirrorFailed,
                    "redis replay failed");
            }

            throw;
        }
    }

    private async Task CleanupFailedConstructionAsync()
    {
        // Construction failed after the drainer and its gauge were created: the
        // caller has no instance to dispose, so unwind them here rather than let
        // the task and the gauge outlive a half-built engine.
        _stopCts.Cancel();
        _depthGauge?.Dispose();

        // Await each background task with a short timeout so a blocked Redis call
        // that does not observe cancellation cannot leak the task for the process
        // lifetime.
        var timeout = TimeSpan.FromSeconds(5);
        if (_drainerTask is { } t1)
        {
            try { await t1.WaitAsync(timeout); } catch { /* task may not observe cancellation */ }
        }
        if (_resyncSchedulerTask is { } t2)
        {
            try { await t2.WaitAsync(timeout); } catch { }
        }
        if (_reclaimTask is { } t3)
        {
            try { await t3.WaitAsync(timeout); } catch { }
        }

        _memory.Dispose();
    }

    private static void ObserveFaulted(Task? task)
    {
        if (task is null)
        {
            return;
        }

        _ = task.ContinueWith(
            static completed => _ = completed.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    /// <summary>The probed capabilities of the configured Redis backend; null when
    /// the engine was created without a Redis database.</summary>
    public RedisCapabilities? Capabilities => _capabilities;

    // ---------- IRouteEngine reads (delegate to memory, synchronous) ----------

    /// <summary>Test seam: the drainer's slot semaphore, exposed so a test can
    /// exhaust it deterministically. Null when Redis is absent.</summary>
    internal SemaphoreSlim? DrainerSlotsForTest => _drainerSlots;

    /// <summary>Test seam: the effective drainer batch size after clamping to capacity.</summary>
    internal int DrainerBatchSizeForTest => _drainerBatchSize;

    private Func<WriteCommand, Task>? _writeOverrideForTest;

    /// <summary>Test seam: replaces the Redis write so a failure episode can be
    /// induced deterministically. Null restores the real write path.</summary>
    internal Func<WriteCommand, Task>? WriteOverrideForTest
    {
        get => Volatile.Read(ref _writeOverrideForTest);
        set => Volatile.Write(ref _writeOverrideForTest, value);
    }

    /// <summary>Test seam: completes the drainer's writer so subsequent enqueues are
    /// dropped as if the channel were closed. True when a channel exists.</summary>
    internal bool CompleteDrainerForTest() => _channel?.Writer.TryComplete() ?? false;

    /// <summary>Test seam: executes one Redis write command synchronously.</summary>
    internal Task ProcessWriteForTestAsync(WriteCommand command) => WriteCommandToRedisAsync(command);

    /// <summary>The diagnostics instance this engine emits to (never disposed here).</summary>
    public BrokerDiagnostics Diagnostics => _diagnostics;

    /// <summary>Durability and connection state of the Redis backend, plus the
    /// drainer's mirror-failure/drop counters and last sanitized error.</summary>
    public EngineHealth GetEngineHealth()
    {
        DateTimeOffset? lastFailure;
        DateTimeOffset? lastDrop;
        DateTimeOffset? lastReclaim;
        DateTimeOffset? lastReclaimFailure;
        string? lastError;
        DateTimeOffset? lastRecovery;
        lock (_healthLock)
        {
            lastFailure = _lastMirrorFailureUtc;
            lastDrop = _lastMirrorDropUtc;
            lastReclaim = _lastReclaimUtc;
            lastReclaimFailure = _lastReclaimFailureUtc;
            lastError = _lastError;
            lastRecovery = _lastRecoveryUtc;
        }

        var probeSucceeded = _capabilities is not null
                             && string.IsNullOrWhiteSpace(_capabilities.ProbeError);
        var profile = probeSucceeded
            ? _capabilities!.Profile.ToString().ToLowerInvariant()
            : null;
        return new EngineHealth(
            "redis",
            _redis is not null,
            _redis?.Multiplexer.IsConnected,
            _channel?.Reader.Count ?? 0,
            Interlocked.Read(ref _mirrorFailures),
            Interlocked.Read(ref _mirrorDropped),
            lastFailure,
            lastDrop,
            lastError)
        {
            MirrorState = GetMirrorState(),
            TopologyResyncPending = Volatile.Read(ref _topologyDirty) != 0,
            LastRecoveryUtc = lastRecovery,
            Profile = profile,
            ProfileExperimental = probeSucceeded ? _capabilities!.Experimental : null,
            ProbedAtUtc = _capabilities?.ProbedAtUtc,
            ReclaimFailures = Interlocked.Read(ref _reclaimFailures),
            LastReclaimUtc = lastReclaim,
            LastReclaimFailureUtc = lastReclaimFailure,
        };
    }

    private void LogDetectedProfile(RedisCapabilities capabilities)
    {
        if (!_diagnostics.IsLogEnabled(BrokerLogLevel.Information)
            || !string.IsNullOrWhiteSpace(capabilities.ProbeError))
        {
            return;
        }

        var profile = capabilities.Profile.ToString().ToLowerInvariant();
        _diagnostics.WriteLog(
            BrokerLogLevel.Information,
            BrokerLogEvent.RedisProfileDetected,
            $"redis capability profile detected: {profile}"
                + (capabilities.Experimental ? " (experimental)" : string.Empty),
            data:
            [
                new KeyValuePair<string, object?>("profile", profile),
                new KeyValuePair<string, object?>("experimental", capabilities.Experimental),
                new KeyValuePair<string, object?>("provider", capabilities.Provider ?? "unknown"),
            ]);
    }

    /// <summary>Queue depth and consumer counts come from the inner memory store; both
    /// deployments report identical per-queue numbers.</summary>
    public IReadOnlyList<QueueSnapshot> QueueSnapshots() => _memory.QueueSnapshots();

    public ExchangeInfo? GetExchange(string vhost, string name) => _memory.GetExchange(vhost, name);

    public QueueInfo? GetQueue(string vhost, string name) => _memory.GetQueue(vhost, name);

    public IReadOnlyList<string> RouteTo(ExchangeInfo exchange, in ContentProperties properties, string routingKey) =>
        _memory.RouteTo(exchange, properties, routingKey);

    public GetClaimOutcome TryClaimForGet(string vhost, string queue, out InMemoryMessage? message, out int remaining) =>
        _memory.TryClaimForGet(vhost, queue, out message, out remaining);

    public void Nudge(string vhost, string queue) => _memory.Nudge(vhost, queue);

    // ---------- IRouteEngine writes (memory first, then Redis drainer) ----------

    /// <summary>Makes a runtime vhost usable: the memory engine predeclares the
    /// built-in exchanges and this engine records the vhost for replay/resync before
    /// mirroring both declarations into the topology log. An already-known vhost is a
    /// no-op.</summary>
    public void AddVhost(string vhost)
    {
        lock (_vhostsLock)
        {
            if (_vhosts.Contains(vhost, StringComparer.Ordinal))
            {
                return;
            }

            _memory.AddVhost(vhost);
            _vhosts.Add(vhost);
        }

        DeclareExchange(new ExchangeInfo(vhost, "", "direct", Durable: true));
        DeclareExchange(new ExchangeInfo(vhost, "amq.direct", "direct", Durable: true));
    }

    /// <summary>Drops an empty runtime vhost. The memory engine refuses while the vhost
    /// still holds queues, bindings or user-declared exchanges (and has already left the
    /// directory untouched when it does). Removing the vhost from the replay set means a
    /// later process restart no longer replays it; the historical topology stream keeps
    /// only its built-in exchange declarations, which are equivalent if the vhost is
    /// ever re-added.</summary>
    public void RemoveVhost(string vhost)
    {
        lock (_vhostsLock)
        {
            if (!_vhosts.Contains(vhost, StringComparer.Ordinal))
            {
                return;
            }

            _memory.RemoveVhost(vhost);
            _vhosts.Remove(vhost);
        }
    }

    /// <summary>The current vhost set as a copy, so replay and resync never enumerate a
    /// list a management call is mutating.</summary>
    private string[] VhostsSnapshot()
    {
        lock (_vhostsLock)
        {
            return [.. _vhosts];
        }
    }

    public ExchangeInfo? DeclareExchange(ExchangeInfo exchange)
    {
        var prior = _memory.DeclareExchange(exchange);
        EnqueueCommand(WriteCommand.DeclareExchange(
            exchange.Vhost, exchange.Name, exchange.Type,
            exchange.Durable, exchange.AutoDelete, exchange.Internal));
        return prior;
    }

    public QueueInfo? DeclareQueue(QueueInfo queue)
    {
        var prior = _memory.DeclareQueue(queue);

        EnqueueCommand(ToDeclareQueueCommand(queue));

        return prior;
    }

    public void Bind(string vhost, string exchange, string queue, string routingKey, FieldTable? arguments = null)
    {
        _memory.Bind(vhost, exchange, queue, routingKey, arguments);
        EnqueueCommand(WriteCommand.Bind(vhost, exchange, queue, routingKey, arguments));
    }

    public void Unbind(string vhost, string exchange, string queue, string routingKey)
    {
        _memory.Unbind(vhost, exchange, queue, routingKey);
        EnqueueCommand(WriteCommand.Unbind(vhost, exchange, queue, routingKey));
    }

    public EnqueueReceipt Enqueue(string vhost, string queue, ContentProperties properties, byte[] body, string exchange, string routingKey)
    {
        if (_channel is null || _drainerSlots is null)
        {
            return _memory.Enqueue(vhost, queue, properties, body, exchange, routingKey);
        }

        if (IsDisconnectedFailFastPublish())
        {
            return RefuseDisconnectedPublish();
        }

        if (!_drainerSlots.Wait(0))
        {
            return RefuseSaturatedPublish();
        }

        var memoryReceipt = EnqueueMemoryReservingSlot(
            vhost, queue, properties, body, exchange, routingKey);

        if (memoryReceipt.Rejected)
        {
            // x-overflow=reject-publish: the copy never entered memory, so there is
            // nothing to mirror and the reserved drainer slot returns immediately.
            _drainerSlots.Release();
            return memoryReceipt;
        }

        var completion = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var command = CreateEnqueueCommand(
            vhost, queue, properties, body, exchange, routingKey, memoryReceipt.EnvelopeId, completion);

        if (!_channel.Writer.TryWrite(command))
        {
            return RejectQueuedCommand(command, completion, memoryReceipt);
        }

        MirrorDroppedEnvelopes(vhost, queue, memoryReceipt.DroppedEnvelopeIds);

        return new EnqueueReceipt(
            memoryReceipt.EnvelopeId,
            new ValueTask<bool>(completion.Task),
            memoryReceipt.DroppedEnvelopeIds);
    }

    private bool IsDisconnectedFailFastPublish() =>
        _mirrorPolicy.FailurePolicy == RedisFailurePolicy.FailFast && !IsRedisConnected;

    private EnqueueReceipt RefuseDisconnectedPublish()
    {
        // Admission contract: while the backend is disconnected the mirror cannot
        // promise durability, so the publish is refused before it touches memory.
        _diagnostics.Count(
            _diagnostics.RedisPublishRefused,
            new TagList { { "reason", "redis_unavailable" } });
        return new EnqueueReceipt(0, ValueTask.FromResult(false), []);
    }

    private EnqueueReceipt RefuseSaturatedPublish()
    {
        // Backpressure contract: no slot means the mirror cannot promise
        // durability, so the publish is refused before it touches memory.
        _diagnostics.Count(_diagnostics.RedisDrainerSaturated, new TagList());
        if (_diagnostics.IsLogEnabled(BrokerLogLevel.Warning))
        {
            _diagnostics.WriteLog(
                BrokerLogLevel.Warning,
                BrokerLogEvent.DrainerSaturated,
                "publish refused: redis drainer saturated");
        }

        return new EnqueueReceipt(0, ValueTask.FromResult(false), []);
    }

    private EnqueueReceipt EnqueueMemoryReservingSlot(
        string vhost,
        string queue,
        ContentProperties properties,
        byte[] body,
        string exchange,
        string routingKey)
    {
        try
        {
            return _memory.Enqueue(vhost, queue, properties, body, exchange, routingKey);
        }
        catch
        {
            _drainerSlots!.Release();
            throw;
        }
    }

    private static WriteCommand CreateEnqueueCommand(
        string vhost,
        string queue,
        ContentProperties properties,
        byte[] body,
        string exchange,
        string routingKey,
        ulong envelopeId,
        TaskCompletionSource<bool> completion) =>
        WriteCommand.Enqueue(
            vhost, queue, envelopeId, exchange, routingKey, body, properties,
            ExpirationOf(properties))
            with { Completion = completion, ReservedDrainerSlot = true };

    private EnqueueReceipt RejectQueuedCommand(
        WriteCommand command,
        TaskCompletionSource<bool> completion,
        EnqueueReceipt memoryReceipt)
    {
        _drainerSlots!.Release();
        completion.TrySetResult(false);
        CountMirrorDropped(command);
        return new EnqueueReceipt(
            memoryReceipt.EnvelopeId,
            ValueTask.FromResult(false),
            memoryReceipt.DroppedEnvelopeIds);
    }

    private void MirrorDroppedEnvelopes(
        string vhost,
        string queue,
        IReadOnlyList<ulong> droppedEnvelopeIds)
    {
        if (droppedEnvelopeIds.Count == 0)
        {
            return;
        }

        // x-max-length evictions are mirrored best-effort: a missed removal can
        // resurrect a dropped message on replay, but never lose a live one.
        var remove = WriteCommand.Remove(vhost, queue, [.. droppedEnvelopeIds]);
        if (!_channel!.Writer.TryWrite(remove))
        {
            CountMirrorDropped(remove);
        }
    }

    public ConsumeRegisterOutcome RegisterConsumer(string vhost, string queue, IQueueConsumer consumer)
    {
        // Consumer registrations are ephemeral: replay ignores them, and resync
        // snapshots exclude them. Do not mirror them to Redis; doing so on every
        // consumer setup would add a pointless topology write per consumer and
        // flood the bounded drainer during a large fan-out.
        return _memory.RegisterConsumer(vhost, queue, consumer);
    }

    public void UnregisterConsumer(string vhost, string queue, string consumerTag)
    {
        var existed = _memory.GetQueue(vhost, queue) is not null;
        _memory.UnregisterConsumer(vhost, queue, consumerTag);

        // InMemoryEngine removes an auto-delete queue when its last consumer leaves;
        // mirror that deletion so the topology log and stream stay in sync.
        if (existed && _memory.GetQueue(vhost, queue) is null)
        {
            EnqueueCommand(WriteCommand.DeleteQueue(vhost, queue));
        }
    }

    /// <summary>
    /// Records that <paramref name="connectionId"/> owns an exclusive queue.
    /// Called by <see cref="WireConnection"/> when a channel declares an exclusive
    /// queue on its connection.
    /// </summary>
    public void RegisterExclusiveQueueOwner(string vhost, string queue, string connectionId)
    {
        lock (_exclusiveQueues)
        {
            _exclusiveQueues[(vhost, queue)] = connectionId;
        }
    }

    public EngineDelta Requeue(string vhost, string queue, InMemoryMessage message)
    {
        var delta = _memory.Requeue(vhost, queue, message);
        MirrorDelta(delta);
        return delta;
    }

    public EngineDelta Acknowledge(string vhost, string queue, InMemoryMessage message)
    {
        var delta = _memory.Acknowledge(vhost, queue, message);
        MirrorDelta(delta);
        return delta;
    }

    public EngineDelta Reject(string vhost, string queue, InMemoryMessage message)
    {
        var delta = _memory.Reject(vhost, queue, message);
        MirrorDelta(delta);
        return delta;
    }

    public EngineDelta Reap(DateTimeOffset now)
    {
        var delta = _memory.Reap(now);
        MirrorDelta(delta);
        return delta;
    }

    /// <summary>
    /// Translates one engine delta into a single drainer batch. Removed entries are
    /// resolved to stream ids <b>before</b> the batch is queued: a requeue reuses its
    /// envelope id, so the new XADD would otherwise overwrite the map entry and leak
    /// the old stream entry. The batch order is enqueue first, remove second — a
    /// crash between them duplicates on replay but never loses a message.
    /// </summary>
    private void MirrorDelta(EngineDelta delta)
    {
        if (_channel is null || delta == EngineDelta.Empty)
        {
            return;
        }

        List<WriteCommand> batch = [];
        AddEnqueuedCommands(batch, delta.Enqueued);
        AddRemovedCommands(batch, delta.Removed);
        AddDeletedQueueCommands(batch, delta.DeletedQueues);
        WriteDeltaBatch(batch);
    }

    private static void AddEnqueuedCommands(
        List<WriteCommand> batch,
        IReadOnlyList<QueuedMessage> enqueued)
    {
        foreach (var queued in enqueued)
        {
            var message = queued.Message;
            batch.Add(WriteCommand.Enqueue(
                queued.Vhost, queued.Queue, message.EnvelopeId, message.Exchange, message.RoutingKey,
                message.Body, message.Props, message.Expiration, message.DeliveryCount, message.Redelivered));
        }
    }

    private void AddRemovedCommands(
        List<WriteCommand> batch,
        IReadOnlyList<QueuedMessageRef> removed)
    {
        foreach (var group in removed.GroupBy(entry => (entry.Vhost, entry.Queue)))
        {
            AddRemovedCommandForGroup(batch, group.Key.Vhost, group.Key.Queue, group);
        }
    }

    private void AddRemovedCommandForGroup(
        List<WriteCommand> batch,
        string vhost,
        string queue,
        IEnumerable<QueuedMessageRef> group)
    {
        List<RedisValue> streamIds = [];
        lock (_streamIdsLock)
        {
            foreach (var removed in group)
            {
                var key = (vhost, queue, removed.EnvelopeId);
                if (_streamIds.TryGetValue(key, out var streamId))
                {
                    streamIds.Add(streamId);
                    // Remove the map entry now so a later MirrorDelta for the same
                    // envelope (a rapid double-requeue) cannot resolve a stale id
                    // that the drainer has since overwritten with a newer stream id.
                    // The drainer's enqueue processing will set a fresh entry.
                    _streamIds.Remove(key);
                }
            }
        }

        if (streamIds.Count > 0)
        {
            batch.Add(WriteCommand.RemoveStreamIds(
                vhost, queue, [.. streamIds.Select(id => id.ToString())]));
        }
    }

    private void CollectStreamIds(
        List<RedisValue> streamIds,
        string vhost,
        string queue,
        IEnumerable<QueuedMessageRef> group)
    {
        foreach (var removed in group)
        {
            if (_streamIds.TryGetValue((vhost, queue, removed.EnvelopeId), out var streamId))
            {
                streamIds.Add(streamId);
            }
        }
    }

    private static void AddDeletedQueueCommands(
        List<WriteCommand> batch,
        IReadOnlyList<(string Vhost, string Name)> deletedQueues)
    {
        foreach (var (vhost, name) in deletedQueues)
        {
            batch.Add(WriteCommand.DeleteQueue(vhost, name));
        }
    }

    private void WriteDeltaBatch(List<WriteCommand> batch)
    {
        if (batch.Count == 0)
        {
            return;
        }

        var outgoing = batch.Count == 1 ? batch[0] : WriteCommand.Delta([.. batch]);
        if (!_channel!.Writer.TryWrite(outgoing))
        {
            CountMirrorDropped(outgoing);
        }
    }

    /// <summary>The publish path's absolute deadline from the AMQP relative
    /// millisecond <c>expiration</c> property, mirroring the in-memory parse.</summary>
    private static DateTimeOffset? ExpirationOf(ContentProperties properties)
    {
        if (string.IsNullOrEmpty(properties.Expiration)
            || !long.TryParse(properties.Expiration, out var milliseconds)
            || milliseconds < 0)
        {
            return null;
        }

        try
        {
            return DateTimeOffset.UtcNow.AddMilliseconds(milliseconds);
        }
        catch (ArgumentOutOfRangeException)
        {
            return null;
        }
    }

    /// <summary>
    /// Connection teardown reconciliation: deletes exclusive queues owned by this
    /// connection. Auto-delete queues are removed by <see cref="InMemoryEngine"/>
    /// when their last consumer unregisters and mirrored from
    /// <see cref="UnregisterConsumer"/>.
    /// </summary>
    public void ReconcileConnection(string connectionId)
    {
        List<(string Vhost, string Queue)> queuesToDelete = [];
        lock (_exclusiveQueues)
        {
            foreach (var entry in _exclusiveQueues)
            {
                if (!string.Equals(entry.Value, connectionId, StringComparison.Ordinal))
                {
                    continue;
                }

                queuesToDelete.Add(entry.Key);
            }

            foreach (var key in queuesToDelete)
            {
                _exclusiveQueues.Remove(key);
            }
        }

        foreach (var (vhost, queue) in queuesToDelete)
        {
            if (_memory.GetQueue(vhost, queue) is null)
            {
                continue;
            }

            _memory.DeleteQueue(vhost, queue);
            EnqueueCommand(WriteCommand.DeleteQueue(vhost, queue));
        }
    }

    // ---------- drainer ----------

    private void EnqueueCommand(WriteCommand command)
    {
        if (_channel is null)
        {
            return; // no Redis: memory-only
        }

        // Bounded channel with Wait full mode: applies backpressure on the
        // protocol thread when Redis can't keep up, but never blocks on Redis
        // directly.
        if (!_channel.Writer.TryWrite(command))
        {
            CountMirrorDropped(command);
        }
    }

    /// <summary>Records one command the drainer channel would not accept. A dropped
    /// command degrades the mirror but not readiness: memory is still the system of
    /// record. <paramref name="reason"/> distinguishes a full channel during normal
    /// operation from commands abandoned at shutdown.</summary>
    private void CountMirrorDropped(WriteCommand command, string reason = "channel_full")
    {
        if (reason == "channel_full")
        {
            MarkTopologyDirty(command);
        }

        Interlocked.Increment(ref _mirrorDropped);
        lock (_healthLock)
        {
            _lastMirrorDropUtc = DateTimeOffset.UtcNow;
        }

        _diagnostics.Count(
            _diagnostics.RedisMirrorDropped,
            new TagList
            {
                { "kind", command.Kind.ToString() },
                { "reason", reason },
            });
    }

    private async Task DrainAsync(CancellationToken ct)
    {
        List<WriteCommand> batch = new(_drainerBatchSize);
        await foreach (var first in _channel!.Reader.ReadAllAsync(ct))
        {
            FillBatch(batch, first);
            _diagnostics.Measure(
                _diagnostics.RedisMirrorBatchSize,
                batch.Count,
                new TagList());
            try
            {
                await ProcessBatchAsync(batch, ct);
            }
            catch (Exception)
            {
                // Unexpected drainer fault: complete-false every command still in
                // the batch so waiting publishers are told the truth instead of
                // hanging on a completion the faulted drainer will never service.
                AbandonBatchFrom(batch, 0);
                throw;
            }
        }
    }

    private void FillBatch(List<WriteCommand> batch, WriteCommand first)
    {
        batch.Clear();
        batch.Add(first);
        while (batch.Count < _drainerBatchSize
               && _channel!.Reader.TryRead(out var next)
               && next is not null)
        {
            batch.Add(next);
        }
    }

    private async Task ProcessBatchAsync(List<WriteCommand> batch, CancellationToken ct)
    {
        var index = 0;
        while (index < batch.Count)
        {
            // Shutdown stops starting new mirror writes. Commands already issued
            // below still complete; commands still buffered here are abandoned so
            // no publisher waits on a write the disposed drainer will not run.
            if (ct.IsCancellationRequested)
            {
                AbandonBatchFrom(batch, index);
                break;
            }

            if (batch[index].Kind == WriteCommandKind.ResyncTopology)
            {
                await ProcessResyncAsync(ct);
                index++;
                continue;
            }

            if (IsBarrier(batch[index]))
            {
                await ProcessSingleAsync(batch[index], ct);
                index++;
                continue;
            }

            index = await ProcessPipelineAsync(batch, index, ct);
        }
    }

    private void AbandonBatchFrom(List<WriteCommand> batch, int index)
    {
        for (; index < batch.Count; index++)
        {
            AbandonWrite(batch[index]);
        }
    }

    private async Task<int> ProcessPipelineAsync(
        List<WriteCommand> batch,
        int index,
        CancellationToken ct)
    {
        List<(WriteCommand Command, Task Write, long Started)> pending = [];
        while (index < batch.Count && !IsBarrier(batch[index]))
        {
            var command = batch[index++];
            pending.Add((command, WriteCommandToRedisAsync(command), Stopwatch.GetTimestamp()));
        }

        foreach (var (command, write, started) in pending)
        {
            await CompleteAsync(command, write, started, ct);
        }

        return index;
    }

    /// <summary>Commands whose Redis effect depends on the completion of an earlier
    /// write in the same batch. Issued and awaited one at a time. Topology commands
    /// are barriers so a retried declare/bind/unbind cannot overtake a later one and
    /// leave the replayed log in the wrong order; they are rare, so the lost
    /// pipelining is not on a measured path.</summary>
    private static bool IsBarrier(WriteCommand command) =>
        IsMessageBarrierKind(command.Kind) || IsTopologyBarrierKind(command.Kind);

    private static bool IsMessageBarrierKind(WriteCommandKind kind) =>
        kind is WriteCommandKind.Delta
            or WriteCommandKind.Remove
            or WriteCommandKind.XClaim
            or WriteCommandKind.DeleteQueue
            or WriteCommandKind.EnsureConsumerGroup
            or WriteCommandKind.ResyncTopology;

    private static bool IsTopologyBarrierKind(WriteCommandKind kind) =>
        kind is WriteCommandKind.DeclareExchange
            or WriteCommandKind.DeclareQueue
            or WriteCommandKind.Bind
            or WriteCommandKind.Unbind;

    private async Task ProcessSingleAsync(WriteCommand command, CancellationToken ct)
    {
        var started = Stopwatch.GetTimestamp();
        await CompleteAsync(command, WriteCommandToRedisAsync(command), started, ct);
    }

    private static bool IsTransient(Exception ex) =>
        ex is RedisConnectionException or RedisTimeoutException;

    private TimeSpan RetryDelay(int attempt)
    {
        var milliseconds = _mirrorPolicy.RetryDelay.TotalMilliseconds * Math.Pow(2, attempt - 1);
        return TimeSpan.FromMilliseconds(Math.Min(milliseconds, 1000));
    }

    /// <summary>Runs one mirror write, retrying connection and timeout failures with
    /// exponential backoff. Returns true on success and false when the drainer is
    /// stopping; any other final failure is thrown to the caller.</summary>
    private async Task<bool> ExecuteWithRetriesAsync(WriteCommand command, Task write, CancellationToken ct)
    {
        var attempt = 0;
        while (true)
        {
            try
            {
                await write;
                return true;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return false;
            }
            catch (Exception ex) when (IsTransient(ex)
                                       && attempt < _mirrorPolicy.RetryCount
                                       && !ct.IsCancellationRequested)
            {
                attempt++;
                Interlocked.Increment(ref _mirrorRetries);
                _diagnostics.Count(
                    _diagnostics.RedisMirrorRetries,
                    new TagList { { "kind", command.Kind.ToString() } });
                try
                {
                    await Task.Delay(RetryDelay(attempt), ct);
                }
                catch (OperationCanceledException)
                {
                    return false;
                }

                write = WriteCommandToRedisAsync(command);
            }
        }
    }

    private async Task CompleteAsync(WriteCommand command, Task write, long started, CancellationToken ct)
    {
        var succeeded = false;
        try
        {
            var (completed, failure) = await TryExecuteWriteAsync(command, write, ct);
            if (completed)
            {
                succeeded = true;
                HandleMirrorSuccess();
            }
            else if (failure is not null)
            {
                HandleMirrorFailure(command, failure);
            }
        }
        finally
        {
            CompleteWriteTelemetry(command, started, succeeded);
        }
    }

    private async Task<(bool Completed, Exception? Failure)> TryExecuteWriteAsync(
        WriteCommand command,
        Task write,
        CancellationToken ct)
    {
        try
        {
            return (await ExecuteWithRetriesAsync(command, write, ct), null);
        }
        catch (Exception ex)
        {
            return (false, ex);
        }
    }

    private void HandleMirrorSuccess()
    {
        if (!_failureEpisode)
        {
            return;
        }

        _failureEpisode = false;
        MarkRecovered();
        if (_diagnostics.IsLogEnabled(BrokerLogLevel.Information))
        {
            _diagnostics.WriteLog(
                BrokerLogLevel.Information,
                BrokerLogEvent.RedisMirrorRecovered,
                "redis mirror recovered");
        }
    }

    private void HandleMirrorFailure(WriteCommand command, Exception failure)
    {
        // Drainer is best-effort: memory is the system of record. A
        // transient Redis failure drops the mirrored write; the in-memory
        // state is already updated, and a waiting publisher is told the
        // truth (basic.nack) rather than a lie.
        Interlocked.Increment(ref _mirrorFailures);
        MarkTopologyDirty(command);
        var error = SanitizeMirrorError(failure);
        lock (_healthLock)
        {
            _lastMirrorFailureUtc = DateTimeOffset.UtcNow;
            _lastError = error;
        }

        if (_failureEpisode)
        {
            return;
        }

        _failureEpisode = true;
        if (_diagnostics.IsLogEnabled(BrokerLogLevel.Error))
        {
            _diagnostics.WriteLog(
                BrokerLogLevel.Error,
                BrokerLogEvent.RedisMirrorFailed,
                "redis mirror write failed",
                failure,
                new KeyValuePair<string, object?>("kind", command.Kind.ToString()),
                new KeyValuePair<string, object?>("error", error));
        }
    }

    private void CompleteWriteTelemetry(WriteCommand command, long started, bool succeeded)
    {
        if (command.ReservedDrainerSlot)
        {
            _drainerSlots!.Release();
        }

        _diagnostics.Count(
            _diagnostics.RedisMirrorCommands,
            new TagList
            {
                { "kind", command.Kind.ToString() },
                { "outcome", succeeded ? "success" : "failure" },
            });
        _diagnostics.Measure(
            _diagnostics.RedisMirrorDuration,
            Stopwatch.GetElapsedTime(started).TotalSeconds,
            new TagList { { "kind", command.Kind.ToString() } });

        command.Completion?.TrySetResult(succeeded);
    }

    /// <summary>The first line of a failure message, bounded to 200 characters.
    /// Health reports this, never a stack trace or a connection string.</summary>
    private static string SanitizeMirrorError(Exception ex)
    {
        var message = ex.Message.Length > 0 ? ex.Message : ex.GetType().Name;
        var newline = message.IndexOfAny(['\r', '\n']);
        if (newline >= 0)
        {
            message = message[..newline];
        }

        return message.Length <= 200 ? message : message[..200];
    }

    private async Task WriteCommandToRedisAsync(WriteCommand command)
    {
        if (WriteOverrideForTest is { } write)
        {
            await write(command);
            return;
        }

        ArgumentNullException.ThrowIfNull(_redis);
        var fields = ResolveStreamFields(command);
        await DispatchWriteAsync(command, fields);
    }

    private static (string Field, string Value)[] ResolveStreamFields(WriteCommand command) =>
        command.Kind is WriteCommandKind.Delta or WriteCommandKind.EnsureConsumerGroup
            ? []
            : command.ToStreamFields();

    private Task DispatchWriteAsync(
        WriteCommand command,
        (string Field, string Value)[] fields) =>
        TryDispatchTopologyWrite(command, fields)
        ?? TryDispatchMessageWrite(command, fields)
        ?? TryDispatchControlWrite(command)
        ?? throw new InvalidOperationException(
            $"No Redis write handler for command kind {command.Kind}");

    private Task? TryDispatchTopologyWrite(
        WriteCommand command,
        (string Field, string Value)[] fields) =>
        command.Kind switch
        {
            WriteCommandKind.DeclareQueue => WriteDeclareQueueAsync(command, fields),
            WriteCommandKind.DeclareExchange or
                WriteCommandKind.Bind or WriteCommandKind.Unbind =>
                WriteTopologyAsync(command, fields),
            WriteCommandKind.DeleteQueue => WriteDeleteQueueAsync(command, fields),
            _ => null,
        };

    private Task? TryDispatchMessageWrite(
        WriteCommand command,
        (string Field, string Value)[] fields) =>
        command.Kind switch
        {
            WriteCommandKind.Enqueue => WriteEnqueueAsync(command, fields),
            WriteCommandKind.Remove => RemoveEnvelopeIdsAsync(command),
            WriteCommandKind.RemoveStreamIds => RemoveStreamIdsAsync(command),
            WriteCommandKind.XClaim => XClaimStreamIdsAsync(command),
            _ => null,
        };

    private Task? TryDispatchControlWrite(WriteCommand command) =>
        command.Kind switch
        {
            WriteCommandKind.EnsureConsumerGroup => EnsureConsumerGroupAsync(
                command.Vhost ?? string.Empty, command.Queue ?? string.Empty),
            WriteCommandKind.RegisterConsumer or WriteCommandKind.UnregisterConsumer =>
                // Consumer registration is ephemeral and not mirrored; tolerate
                // legacy topology-log entries without writing anything.
                Task.CompletedTask,
            WriteCommandKind.Delta => WriteBatchAsync(command),
            _ => null,
        };

    private async Task WriteDeclareQueueAsync(WriteCommand command, (string Field, string Value)[] fields)
    {
        var vhost = command.Vhost ?? string.Empty;
        await _redis!.StreamAddAsync(RedisKeys.TopologyKey(vhost), ToEntries(fields));
        // Create the queue's consumer group in the same drainer step so a
        // healthy queue declaration does not enqueue a second barrier command
        // (a setup burst of 1000 queues would otherwise overflow the bounded
        // channel). BUSYGROUP is benign and idempotent.
        await EnsureConsumerGroupAsync(vhost, command.Name ?? string.Empty);
    }

    private async Task WriteTopologyAsync(WriteCommand command, (string Field, string Value)[] fields) =>
        await _redis!.StreamAddAsync(RedisKeys.TopologyKey(command.Vhost ?? string.Empty), ToEntries(fields));

    private async Task WriteEnqueueAsync(WriteCommand command, (string Field, string Value)[] fields)
    {
        var vhost = command.Vhost ?? string.Empty;
        var queue = command.Queue ?? string.Empty;
        var streamId = await _redis!.StreamAddAsync(RedisKeys.QueueKey(vhost, queue), ToEntries(fields));
        lock (_streamIdsLock)
        {
            _streamIds[(vhost, queue, command.EnvelopeId)] = streamId;
        }
    }

    private async Task WriteDeleteQueueAsync(WriteCommand command, (string Field, string Value)[] fields)
    {
        var vhost = command.Vhost ?? string.Empty;
        var queue = command.Queue ?? string.Empty;
        await _redis!.StreamAddAsync(RedisKeys.TopologyKey(vhost), ToEntries(fields));
        await _redis.KeyDeleteAsync(RedisKeys.QueueKey(vhost, queue));
        ForgetQueue(vhost, queue);
    }

    private async Task WriteBatchAsync(WriteCommand command)
    {
        foreach (var child in command.Batch ?? [])
        {
            await WriteCommandToRedisAsync(child);
        }
    }

    private static NameValueEntry[] ToEntries((string Field, string Value)[] fields) =>
        fields.Select(field => new NameValueEntry(field.Field, field.Value)).ToArray();

    /// <summary>Resolves envelope ids to stream ids under the map lock, forgets them,
    /// then XDELs the resolved ids.</summary>
    private async Task RemoveEnvelopeIdsAsync(WriteCommand command)
    {
        ArgumentNullException.ThrowIfNull(_redis);
        if (command.EnvelopeIds is not { Length: > 0 } envelopeIds)
        {
            return;
        }

        var vhost = command.Vhost ?? string.Empty;
        var queue = command.Queue ?? string.Empty;
        List<RedisValue> streamIds = [];
        lock (_streamIdsLock)
        {
            foreach (var envelopeId in envelopeIds)
            {
                if (_streamIds.Remove((vhost, queue, envelopeId), out var streamId))
                {
                    streamIds.Add(streamId);
                }
            }
        }

        if (streamIds.Count > 0)
        {
            await _redis.StreamDeleteAsync(RedisKeys.QueueKey(vhost, queue), [.. streamIds]);

            // Acknowledge the messages in the consumer group so they are removed
            // from the PEL. Best-effort: if the group doesn't exist or the entries
            // were already claimed, XACK is a no-op.
            await AcknowledgeStreamIdsAsync(vhost, queue, [.. streamIds]);
        }
    }

    /// <summary>XACKs stream ids in the queue's consumer group in one command.
    /// Best-effort: failures are ignored because memory is the system of record.</summary>
    private async Task AcknowledgeStreamIdsAsync(string vhost, string queue, RedisValue[] streamIds)
    {
        if (_redis is null || streamIds.Length == 0)
        {
            return;
        }

        var groupName = ConsumerGroupName(vhost, queue);
        var args = new object[2 + streamIds.Length];
        args[0] = RedisKeys.QueueKey(vhost, queue);
        args[1] = groupName;
        for (var i = 0; i < streamIds.Length; i++)
        {
            args[2 + i] = streamIds[i];
        }

        try
        {
            await _redis.ExecuteAsync("XACK", args);
        }
        catch (RedisServerException)
        {
            // Ignore XACK failures: memory is the system of record.
        }
    }

    /// <summary>XDELs exact stream ids and drops any map entry that still points at
    /// one of them (a newer entry for the same envelope id is left alone).</summary>
    private async Task RemoveStreamIdsAsync(WriteCommand command)
    {
        ArgumentNullException.ThrowIfNull(_redis);
        if (command.StreamIds is not { Length: > 0 } streamIds)
        {
            return;
        }

        var vhost = command.Vhost ?? string.Empty;
        var queue = command.Queue ?? string.Empty;
        var values = ToRedisStreamIdValues(streamIds);
        await _redis.StreamDeleteAsync(RedisKeys.QueueKey(vhost, queue), values);

        // Acknowledge the old stream IDs in the consumer group so they are removed
        // from the PEL (the message is being re-delivered with a new stream ID).
        await AcknowledgeStreamIdsAsync(vhost, queue, values);
        ForgetRemovedStreamIds(vhost, queue, streamIds);
    }

    private static RedisValue[] ToRedisStreamIdValues(string[] streamIds) =>
        [.. streamIds.Select(id => (RedisValue)id)];

    private void ForgetRemovedStreamIds(string vhost, string queue, string[] streamIds)
    {
        lock (_streamIdsLock)
        {
            List<(string Vhost, string Queue, ulong EnvelopeId)> stale = [];
            foreach (var (key, value) in _streamIds)
            {
                if (IsStaleStreamId(key, value, vhost, queue, streamIds))
                {
                    stale.Add(key);
                }
            }

            foreach (var key in stale)
            {
                _streamIds.Remove(key);
            }
        }
    }

    private static bool IsStaleStreamId(
        (string Vhost, string Queue, ulong EnvelopeId) key,
        RedisValue value,
        string vhost,
        string queue,
        string[] streamIds) =>
        key.Vhost == vhost
        && key.Queue == queue
        && streamIds.Contains(value.ToString());

    private void ForgetQueue(string vhost, string queue)
    {
        lock (_streamIdsLock)
        {
            List<(string, string, ulong)> stale = _streamIds.Keys
                .Where(key => key.Vhost == vhost && key.Queue == queue)
                .ToList();
            foreach (var key in stale)
            {
                _streamIds.Remove(key);
            }
        }
    }

    // ---------- startup replay ----------

    private async Task ReplayAsync()
    {
        if (_redis is null)
        {
            return;
        }

        // Replay topology: exchanges, queues, bindings from {mq:top:<vhost>}.
        // Call _memory directly (not this.DeclareExchange etc.) so the drainer
        // is not fed a second copy of each entry.
        foreach (var vhost in VhostsSnapshot())
        {
            var topologyResult = await _redis.ExecuteAsync("XRANGE", RedisKeys.TopologyKey(vhost), "-", "+");
            ReplayTopologyEntries(topologyResult);
        }

        // Replay ready queues: for each known queue in each vhost, read its stream
        // and rebuild the ready buffer (without touching the drainer).
        foreach (var vhost in VhostsSnapshot())
        {
            foreach (var queueName in _memory.QueueNamesOfVhost(vhost))
            {
                var queueKey = RedisKeys.QueueKey(vhost, queueName);
                var queueResult = await _redis.ExecuteAsync("XRANGE", queueKey, "-", "+");
                await ReplayQueueEntriesAsync(vhost, queueName, queueResult);
            }
        }

        // Create consumer groups for all replayed queues so the reclaim reader can
        // track their pending entries. Groups start at $ so only new messages after
        // group creation are tracked; replayed entries are already in memory. Issued
        // through the drainer so no Redis I/O runs on the constructing thread.
        foreach (var vhost in VhostsSnapshot())
        {
            foreach (var queueName in _memory.QueueNamesOfVhost(vhost))
            {
                RequestConsumerGroup(vhost, queueName);
            }
        }
    }

    private void ReplayTopologyEntries(RedisResult result)
    {
        for (var i = 0; i < result.Length; i++)
        {
            var entry = result[i]; // RedisResult: [id, [field1, value1, field2, value2, ...]]
            _ = (string)entry[0]!;
            var fields = (string[])entry[1]!;
            var dict = new Dictionary<string, string>(StringComparer.Ordinal);
            for (var j = 0; j + 1 < fields.Length; j += 2)
            {
                dict[fields[j]] = fields[j + 1];
            }

            var kind = dict.GetValueOrDefault("kind") ?? string.Empty;
            var vhost = dict.GetValueOrDefault("vhost") ?? string.Empty;

            switch (kind)
            {
                case nameof(WriteCommandKind.DeclareExchange):
                    ReplayDeclareExchange(vhost, dict);
                    break;

                case nameof(WriteCommandKind.DeclareQueue):
                    ReplayDeclareQueue(vhost, dict);
                    break;

                case nameof(WriteCommandKind.Bind):
                    ReplayBind(vhost, dict);
                    break;

                case nameof(WriteCommandKind.Unbind):
                    ReplayUnbind(vhost, dict);
                    break;

                case nameof(WriteCommandKind.DeleteQueue):
                    _memory.DeleteQueue(vhost, dict.GetValueOrDefault("queue") ?? string.Empty);
                    break;
            }
        }
    }

    private void ReplayDeclareExchange(string vhost, Dictionary<string, string> dict) =>
        _memory.DeclareExchange(new ExchangeInfo(
            vhost,
            dict.GetValueOrDefault("exchange") ?? string.Empty,
            dict.GetValueOrDefault("type") ?? string.Empty,
            WriteCommand.ParseFlag(dict.GetValueOrDefault("durable")),
            WriteCommand.ParseFlag(dict.GetValueOrDefault("auto-delete")),
            WriteCommand.ParseFlag(dict.GetValueOrDefault("internal"))));

    private void ReplayDeclareQueue(string vhost, Dictionary<string, string> dict) =>
        _memory.DeclareQueue(new QueueInfo(
            vhost,
            dict.GetValueOrDefault("queue") ?? string.Empty,
            WriteCommand.ParseFlag(dict.GetValueOrDefault("durable")),
            WriteCommand.ParseFlag(dict.GetValueOrDefault("exclusive")),
            WriteCommand.ParseFlag(dict.GetValueOrDefault("auto-delete")),
            ParseOptionalExpiration(dict.GetValueOrDefault("x-expires")),
            ParseOptionalInt(dict.GetValueOrDefault("x-max-length")),
            dict.GetValueOrDefault("x-dead-letter-exchange"),
            dict.GetValueOrDefault("x-dead-letter-routing-key"),
            ParseOptionalInt(dict.GetValueOrDefault("x-delivery-limit")),
            dict.GetValueOrDefault("x-overflow") == "reject-publish"
                ? QueueOverflow.RejectPublish
                : QueueOverflow.DropHead));

    private void ReplayBind(string vhost, Dictionary<string, string> dict) =>
        _memory.Bind(
            vhost,
            dict.GetValueOrDefault("exchange") ?? string.Empty,
            dict.GetValueOrDefault("queue") ?? string.Empty,
            dict.GetValueOrDefault("routing-key") ?? string.Empty,
            WriteCommand.DecodeArguments(dict.GetValueOrDefault("arguments")));

    private void ReplayUnbind(string vhost, Dictionary<string, string> dict) =>
        _memory.Unbind(
            vhost,
            dict.GetValueOrDefault("exchange") ?? string.Empty,
            dict.GetValueOrDefault("queue") ?? string.Empty,
            dict.GetValueOrDefault("routing-key") ?? string.Empty);

    private static int? ParseOptionalInt(string? text) =>
        int.TryParse(text, out var value) ? value : null;

    private static TimeSpan? ParseOptionalExpiration(string? text) =>
        int.TryParse(text, out var value) ? TimeSpan.FromMilliseconds(value) : null;

    /// <summary>
    /// Rebuilds one queue's ready buffer and collapses crash-window duplicates:
    /// entries sharing an envelope id keep the higher delivery count (tie: the later
    /// stream id), the stale copies are XDELed, and every survivor's stream id is
    /// recorded so a later ack can remove it.
    /// </summary>
    private async Task ReplayQueueEntriesAsync(string vhost, string queueName, RedisResult result)
    {
        ArgumentNullException.ThrowIfNull(_redis);
        var entries = DecodeQueueEntries(result);
        var (winners, stale) = CollapseQueueEntries(entries);

        if (stale.Count > 0)
        {
            await _redis.StreamDeleteAsync(RedisKeys.QueueKey(vhost, queueName), [.. stale]);
        }

        ReplayQueueWinners(vhost, queueName, winners);
    }

    private static List<(string Id, EnvelopeRecord Record)> DecodeQueueEntries(RedisResult result)
    {
        List<(string Id, EnvelopeRecord Record)> entries = [];
        for (var i = 0; i < result.Length; i++)
        {
            entries.Add(DecodeQueueEntry(result[i]));
        }

        return entries;
    }

    private static (string Id, EnvelopeRecord Record) DecodeQueueEntry(RedisResult entry)
    {
        // RedisResult: [id, [field1, value1, field2, value2, ...]]
        var id = (string)entry[0]!;
        var fields = (string[])entry[1]!;
        var dict = new Dictionary<string, string>(StringComparer.Ordinal);
        for (var j = 0; j + 1 < fields.Length; j += 2)
        {
            dict[fields[j]] = fields[j + 1];
        }

        return (id, StreamCodec.DecodeEnqueue(dict.Select(kv => (kv.Key, kv.Value)).ToList()));
    }

    private static (
        Dictionary<ulong, (string Id, EnvelopeRecord Record)> Winners,
        List<RedisValue> Stale) CollapseQueueEntries(
        List<(string Id, EnvelopeRecord Record)> entries)
    {
        Dictionary<ulong, (string Id, EnvelopeRecord Record)> winners = [];
        List<RedisValue> stale = [];
        foreach (var (id, record) in entries)
        {
            SelectQueueEntryWinner(winners, stale, id, record);
        }

        return (winners, stale);
    }

    private static void SelectQueueEntryWinner(
        Dictionary<ulong, (string Id, EnvelopeRecord Record)> winners,
        List<RedisValue> stale,
        string id,
        EnvelopeRecord record)
    {
        if (!winners.TryGetValue(record.EnvelopeId, out var current))
        {
            winners[record.EnvelopeId] = (id, record);
            return;
        }

        if (IsNewer((id, record), current))
        {
            stale.Add(current.Id);
            winners[record.EnvelopeId] = (id, record);
        }
        else
        {
            stale.Add(id);
        }
    }

    private void ReplayQueueWinners(
        string vhost,
        string queueName,
        Dictionary<ulong, (string Id, EnvelopeRecord Record)> winners)
    {
        foreach (var winner in winners)
        {
            ReplayQueueWinner(vhost, queueName, winner.Key, winner.Value.Id, winner.Value.Record);
        }
    }

    private void ReplayQueueWinner(
        string vhost,
        string queueName,
        ulong envelopeId,
        string streamId,
        EnvelopeRecord record)
    {
        var message = new InMemoryMessage(
            record.Properties,
            record.Body,
            record.Exchange,
            record.RoutingKey,
            envelopeId,
            record.Redelivered,
            record.ExpiresAt,
            record.DeliveryCount);
        _memory.ReplayEnqueue(vhost, queueName, message);
        _diagnostics.Count(_diagnostics.RedisReplayMessages, new TagList());

        lock (_streamIdsLock)
        {
            _streamIds[(vhost, queueName, envelopeId)] = streamId;
        }
    }

    private static bool IsNewer((string Id, EnvelopeRecord Record) candidate, (string Id, EnvelopeRecord Record) current)
    {
        if (candidate.Record.DeliveryCount != current.Record.DeliveryCount)
        {
            return candidate.Record.DeliveryCount > current.Record.DeliveryCount;
        }

        return CompareStreamId(candidate.Id, current.Id) > 0;
    }

    private static int CompareStreamId(string left, string right)
    {
        var (LeftMs, LeftSeq) = ParseStreamId(left);
        var (RightMs, RightSeq) = ParseStreamId(right);
        var byMillis = LeftMs.CompareTo(RightMs);
        return byMillis != 0 ? byMillis : LeftSeq.CompareTo(RightSeq);
    }

    private static (long Milliseconds, long Sequence) ParseStreamId(string id)
    {
        var dash = id.IndexOf('-');
        return dash < 0
            ? (0, 0)
            : (long.Parse(id[..dash], CultureInfo.InvariantCulture), long.Parse(id[(dash + 1)..], CultureInfo.InvariantCulture));
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        await _stopCts.CancelAsync();
        if (_resyncSchedulerTask is not null)
        {
            try
            {
                await _resyncSchedulerTask;
            }
            catch
            {
                // Scheduler may fault on shutdown; ignore.
            }
        }

        if (_reclaimTask is not null)
        {
            try
            {
                await _reclaimTask;
            }
            catch
            {
                // Reclaim may fault on shutdown; ignore.
            }
        }

        if (_drainerTask is not null)
        {
            try
            {
                await _drainerTask;
            }
            catch
            {
                // Drainer may fault on shutdown; ignore.
            }
        }

        AbandonQueuedWrites();
        _depthGauge?.Dispose();
        _memory.Dispose();
    }

    /// <summary>Counts and refuses the commands still queued when the drainer stopped.
    /// Each reserved slot is released and each waiting publisher is told the truth
    /// (<c>Durable == false</c>) instead of hanging on a completion the disposed
    /// drainer will never service.</summary>
    private void AbandonQueuedWrites()
    {
        if (_channel is null)
        {
            return;
        }

        while (_channel.Reader.TryRead(out var command) && command is not null)
        {
            AbandonWrite(command);
        }
    }

    /// <summary>Accounts for one command the drainer will never write: release its
    /// admission slot, complete the publisher's durability task false, and count the
    /// drop under <c>reason=shutdown</c>. Called for buffered commands noticed after
    /// cancellation and for whatever is still queued once the drainer returned, so
    /// each command is counted exactly once.</summary>
    private void AbandonWrite(WriteCommand command)
    {
        if (command.ReservedDrainerSlot)
        {
            _drainerSlots?.Release();
        }

        command.Completion?.TrySetResult(false);
        CountMirrorDropped(command, "shutdown");
    }
}
