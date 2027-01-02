# RedisMQ Code Review — Bug Findings

Reviewed projects: `RedisMQ.Broker`, `RedisMQ.Redis`, `RedisMQ.Hosting`, `RedisMQ.Management`
Review scope: complete source of all four projects, including codec, server (wire/channel), memory engine, Redis mirror route engine, diagnostics, hosting, and management API.

---

## Summary

The codebase is well-structured, carefully documented, and generally follows sound concurrency patterns (single lock per aggregate, channel-based backpressure, test seams, sanitization of errors). However, I found **5 bugs that can cause message loss or publisher hangs**, plus several medium/low-severity issues.

---

## Critical / High — message loss or publisher hang

### 1. `InMemoryQueue.PumpLoopAsync` — message lost when delivery write throws

**File:** `src/RedisMQ.Broker/Memory/InMemoryQueue.cs`, lines 166–211

The pump claims a message by removing it from the ready buffer (`_ready.RemoveAt(0)` inside `TryClaimOneAlreadyLocked`), then calls `DrainDeliveryWritesAsync()` **outside** the engine gate. If the drain throws (transport dead, connection cancelled mid-write), the catch block only resets `_pumpRunning` / `_pumpWake`. The message is neither re-queued nor delivered — it is silently dropped.

```csharp
lock (_gate)
{
    admitted = TryClaimOneAlreadyLocked();   // <-- removes message from _ready
    ...
}
await admitted!.DrainDeliveryWritesAsync();  // <-- if this throws...
catch (Exception)
{
    lock (_gate)
    {
        _pumpRunning = false;
        _pumpWake = false;
    }
    // message is gone: not in _ready, not delivered
}
```

**Impact:** Message loss under transport failure during pump delivery.

**Fix:** On drain failure, re-append the claimed message to the ready head (or requeue it through the engine) before stopping the pump, mirroring the `OnBasicGet` tear-down path which calls `_engine.Requeue` when the channel is going away.

---

### 2. `RedisStreamRouteEngine.Enqueue` — `ValueTask<bool>` can hang forever if drainer faults mid-batch

**File:** `src/RedisMQ.Redis/RedisStreamRouteEngine.cs`

Publish commands carry a `TaskCompletionSource<bool>` (`command.Completion`). It is completed in three places: `CompleteWriteTelemetry` (drainer success), `RejectQueuedCommand` (channel-full rejection), and `AbandonWrite` (shutdown). If `DrainAsync` / `ProcessBatchAsync` throws unexpectedly while a batch is in flight, commands already taken from the channel (via `FillBatch`) but not yet processed never reach any of those completion sites. The publisher awaiting `EnqueueReceipt.Durable` hangs indefinitely.

`ProcessBatchAsync` is defensive (every write path funnels through `CompleteAsync` → `TryExecuteWriteAsync`, which catches all exceptions), but an unexpected exception type (e.g. `NullReferenceException` from a corrupted state, or an `OutOfMemoryException`) would escape `ProcessBatchAsync`, fault the drainer task, and strand every command in the current batch.

**Impact:** Publisher hang (indefinite block on confirm/durable acknowledgment) after an unexpected drainer fault.

**Fix:** Wrap the per-batch processing in `DrainAsync` with a try/catch that abandons (completes-false) every command remaining in the batch before letting the drainer exit.

---

### 3. `RedisStreamRouteEngine.MirrorDelta` — leaked Redis stream entry after rapid double-requeue of the same envelope

**File:** `src/RedisMQ.Redis/RedisStreamRouteEngine.cs`, `MirrorDelta` / `AddRemovedCommands`

Scenario:
1. Message A enqueued → `_streamIds[A] = stream-id-1`.
2. Requeue A (settle #1): `MirrorDelta` builds batch `[Enqueue(A-new), Remove(stream-id-1)]`. `_streamIds[A]` is still `stream-id-1` because the drainer hasn't run yet.
3. Requeue A again (settle #2): `MirrorDelta` builds batch `[Enqueue(A-newer), Remove(stream-id-1)]`. `_streamIds[A]` is **still** `stream-id-1`.
4. Drainer processes batch #1: `XADD` → `_streamIds[A] = stream-id-2`, then `XDEL stream-id-1` ✓.
5. Drainer processes batch #2: `XADD` → `_streamIds[A] = stream-id-3`, then `XDEL stream-id-1` ✗ (no-op, already deleted). `stream-id-2` is never deleted.

`stream-id-2` leaks in Redis until the next restart replay, where `CollapseQueueEntries` deduplicates by envelope id (keeping the highest delivery count / later stream id). Until then, a message that should have been removed still occupies a Redis stream entry.

**Impact:** Mirror inconsistency (duplicate stream entries for the same logical message) until restart; not data loss, but the durable log grows with stale entries.

**Fix:** In `MirrorDelta`, resolve stream IDs for removals under `_streamIdsLock` **before** adding enqueued commands to the batch, and snapshot them into the `Remove` command so a concurrent requeue can't invalidate the resolution. Alternatively, have `RemoveStreamIdsAsync` resolve against the current map at drain time rather than carrying stale strings.

---

### 4. `RedisStreamRouteEngine.Enqueue` — x-max-length evictions silently dropped when drainer channel is full

**File:** `src/RedisMQ.Redis/RedisStreamRouteEngine.cs`, `MirrorDroppedEnvelopes` / `WriteDeltaBatch`

When a publish evicts old messages (x-max-length drop-head), `MirrorDroppedEnvelopes` enqueues a `Remove` command for the evicted envelope IDs. If `_channel.Writer.TryWrite(remove)` fails (channel full), `CountMirrorDropped(remove)` is called. `MarkTopologyDirty` inside it only acts for topology command kinds; `Remove` is not a topology kind, so the dirty flag is **not** set and the resync never recovers the dropped removal.

On restart replay, the evicted message is still present in the Redis stream (it was never XDEL'd) but absent from memory — the message resurrects.

**Impact:** Mirror inconsistency — evicted messages resurrect on replay after a drainer-saturation event.

**Fix:** Treat dropped `Remove`/`RemoveStreamIds` commands as topology-dirty (or track a separate "mirror message writes dropped" flag that forces a full queue-stream resync on recovery), so evictions are re-applied after an outage.

---

### 5. `RedisStreamRouteEngine` — potential deadlock in `ReplayOnStartup`

**File:** `src/RedisMQ.Redis/RedisStreamRouteEngine.cs`, lines 153–172

```csharp
private void ReplayOnStartup()
{
    try
    {
        ReplayAsync().GetAwaiter().GetResult();   // blocking sync-over-async
    ...
}
```

`ReplayAsync` performs Redis I/O (`_redis.ExecuteAsync`). Blocking on it with `.GetAwaiter().GetResult()` in the constructor can deadlock if a `SynchronizationContext` is present (e.g. certain hosts, test frameworks, or UI contexts). On the .NET thread pool there is no sync context, so it usually works, but it is fragile and not exception-safe (a stack overflow or thread abort leaves the engine half-constructed).

**Impact:** Constructor deadlock in hosted contexts with a sync context; partial construction on failure.

**Fix:** Make the constructor async (e.g. a static `CreateAsync` factory) or use `Task.Run(() => ReplayAsync()).GetAwaiter().GetResult()` to avoid inline blocking.

---

## Medium

### 6. `RedisStreamRouteEngine.CleanupFailedConstruction` — background tasks abandoned, not awaited

**File:** `src/RedisMQ.Redis/RedisStreamRouteEngine.cs`, lines 174–185

When construction fails, `_stopCts` is cancelled and `ObserveFaulted` is called on each task, but the tasks are not awaited. If a task (drainer, reclaim, resync) is blocked in a Redis call that does not observe cancellation, it leaks for the process lifetime.

**Impact:** Task/thread leakage on failed engine construction.

**Fix:** Await each task with a timeout or cancellation in the cleanup path, or document that Redis operations must honor the stop token.

---

### 7. `ChannelContext.FinishPublish` — confirm sequence increment on unreachable path

**File:** `src/RedisMQ.Broker/Server/ChannelContext.cs`, lines 734–744

```csharp
if (!_confirmMode)
{
    return (ChannelOutcome?)returnFirst ?? new ChannelOutcomeSilent();
}
...
var sequence = pendingConfirmSequence ?? ++_confirmSequence;
```

The `?? ++_confirmSequence` fallback is unreachable when `_confirmMode == false` (early return above), but if it were ever reached it would increment `_confirmSequence` without being in confirm mode, corrupting the confirm sequence counter.

**Impact:** Latent sequence corruption if control flow changes.

**Fix:** Remove the fallback or guard it with `Debug.Assert(_confirmMode)`.

---

### 8. `RedisStreamRouteEngine` — `drainerCapacity = 0` silently drops all mirror writes

**File:** `src/RedisMQ.Redis/RedisStreamRouteEngine.cs`, constructor lines 95–97

```csharp
_channel = Channel.CreateBounded<WriteCommand>(
    new BoundedChannelOptions(drainerCapacity) { FullMode = BoundedChannelFullMode.Wait });
_drainerSlots = new SemaphoreSlim(drainerCapacity, drainerCapacity);
```

`drainerBatchSize` is clamped (`Math.Clamp(drainerBatchSize, 1, Math.Max(1, drainerCapacity))`), but `drainerCapacity` itself is not validated. A capacity of 0 creates a synchronous channel where `TryWrite` always fails (no reader slot), so every mirror command is dropped via `CountMirrorDropped`.

**Impact:** Configuration error silently disables the Redis mirror.

**Fix:** Clamp `drainerCapacity` to a minimum of 1, or throw `ArgumentOutOfRangeException` for `<= 0`.

---

### 9. `FrameDecoder.ReadFrames` / replay entry decoders — `IndexOutOfRangeException` on odd-length field arrays

**Files:** `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` (`DecodeQueueEntry`, `ReplayTopologyEntries`)

Both decoders iterate fields with `for (var j = 0; j < fields.Length; j += 2)` and access `fields[j + 1]`. A corrupted Redis stream entry with an odd number of field/value pairs throws `IndexOutOfRangeException`, crashing replay/reclaim.

**Impact:** Crash on corrupted mirror data.

**Fix:** Guard with `j + 1 < fields.Length` or use `TryGetValue`-style lookup.

---

## Low / Code Quality

### 10. `RedisCapabilityProbe.ProbeCommands` — unreadable ternary for `AutoClaimSupported`

**File:** `src/RedisMQ.Redis/RedisCapabilityProbe.cs`, lines 264–270

```csharp
facts.AutoClaimSupported = autoClaimCommand == true
    || facts.VersionAtLeast62 == true
    ? true
    : autoClaimCommand == false || facts.VersionAtLeast62 == false
        ? false
        : null;
```

Functionally correct but nearly impossible to verify by inspection. `RedisCapabilityClassifier.ResolveAutoClaim` (lines 178–191) expresses the same logic clearly as if/return. The probe should delegate to the classifier.

**Impact:** None (logic is correct), but high risk of regressions during maintenance.

---

### 11. `WireConnection.StopConfirmPipelineAsync` — `ReleaseConfirmSlots` may release zero permits

**File:** `src/RedisMQ.Broker/Server/WireConnection.cs`, lines 385–395

```csharp
_confirmSlots?.Release(int.MaxValue / 2);
```

`SemaphoreSlim.Release(int)` throws `SemaphoreFullException` if the release would exceed `maxCount`. The catch swallows it, but **no permits are released** (the operation is atomic). Combined with the per-entry release in `ProcessConfirmEntryAsync` and `DrainConfirmQueue`, if the counts ever diverge (e.g. a confirm entry is processed without its slot being released due to an early return), the semaphore can drift and `EnqueueConfirm` can block indefinitely.

**Impact:** Potential confirm pipeline stall if slot accounting drifts.

**Fix:** Release in a loop one permit at a time until `Release` returns false, or track the exact number of outstanding permits.

---

### 12. `AmqpBrokerServer.StopAsync` — `_connectionTasks` snapshot may miss recently added tasks

**File:** `src/RedisMQ.Broker/Server/AmqpBrokerServer.cs`, lines 233–237

```csharp
_task[] connections;
lock (_gate)
{
    connections = [.. _connectionTasks];
}
```

`_started` is set to `false` before this snapshot, so `TrackConnection` will not add new tasks. However, `TrackConnection` checks `_started` under the same `_gate`, so the snapshot is consistent. No actual bug here, but the pattern relies on the lock ordering being respected everywhere.

---

### 13. `RedisStreamRouteEngine.Enqueue` — `ValueTask<bool>` created from `Task` may complete synchronously in a way that confuses awaiters

**File:** `src/RedisMQ.Redis/RedisStreamRouteEngine.cs`, line 444

```csharp
new ValueTask<bool>(completion.Task)
```

A `ValueTask<bool>` wrapping a `Task<bool>` is well-behaved, but if the task is already completed (e.g. from `RejectQueuedCommand` → `completion.TrySetResult(false)`), the `ValueTask` is still backed by an incomplete-looking task that happens to be done. This is fine, but `ValueTask.FromResult(false)` would be simpler and avoid allocation for the already-rejected paths.

**Impact:** Minor allocation, no functional bug.

---

## Recommendations (priority order)

1. **Fix Bug 1** (message loss in pump drain) — re-queue claimed messages on drain failure.
2. **Fix Bug 2** (publisher hang on drainer fault) — abandon/complete-false batch commands on unexpected drainer exit.
3. **Fix Bug 3** (stale stream IDs on rapid requeue) — snapshot stream IDs before enqueue overwrite in `MirrorDelta`.
4. **Fix Bug 4** (dropped x-max-length evictions) — mark topology dirty for dropped removal commands.
5. **Fix Bug 5** (`GetResult()` deadlock risk) — convert replay to async factory or `Task.Run`.
6. Fix Bug 6 (abandoned tasks on failed construction) and Bug 8 (drainerCapacity = 0).
7. Review code-quality items 7, 10, 11.

---

## Files reviewed

| Project | Key files |
|---|---|
| `RedisMQ.Broker` | `Memory/InMemoryEngine.cs`, `Memory/InMemoryQueue.cs`, `Memory/IQueueConsumer.cs`, `Server/WireConnection.cs`, `Server/ChannelContext.cs`, `Server/AmqpBrokerServer.cs`, `Server/HeartbeatWatchdog.cs`, `Codec/FrameDecoder.cs`, `Codec/ByteReader.cs`, `Codec/ByteWriter.cs`, `Diagnostics/BrokerDiagnostics.cs` |
| `RedisMQ.Redis` | `RedisStreamRouteEngine.cs`, `RedisStreamRouteEngine.Recovery.cs`, `WriteCommand.cs`, `StreamCodec.cs`, `RedisKeys.cs`, `RedisCapabilityProbe.cs`, `RedisCapabilityProfiles.cs`, `RedisDurabilityGate.cs`, `RedisMirrorPolicy.cs` |
| `RedisMQ.Hosting` | `RedisMqServiceCollectionExtensions.cs`, `RedisMqOptions.cs`, `RedisEngineOptions.cs` |
| `RedisMQ.Management` | `BrokerManagementServer.cs`, `BrokerManagementOptions.cs` |
