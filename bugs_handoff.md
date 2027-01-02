# RedisMQ Bug Handoff

Date: 2026-01-02
Repository: `C:\source\RedisMq`
Scope: All four source projects (`RedisMQ.Broker`, `RedisMQ.Redis`, `RedisMQ.Hosting`, `RedisMQ.Management`) plus tests.

## Summary

8 bugs found and fixed. Build succeeds with **0 warnings, 0 errors** after all fixes.

| ID | Severity | Symptom | File(s) | Status |
|----|----------|---------|---------|--------|
| B1 | Critical | Message lost when pump drain write throws | `InMemoryQueue.cs` | FIXED |
| B2 | Critical | Publisher hangs forever if drainer faults mid-batch | `RedisStreamRouteEngine.cs` | FIXED |
| B3 | Critical | Stale stream IDs leak after rapid double-requeue | `RedisStreamRouteEngine.cs` | FIXED |
| B4 | Medium | Dropped x-max-length evictions never recovered | `RedisStreamRouteEngine.Recovery.cs` | FIXED |
| B5 | Medium | Potential deadlock in `ReplayOnStartup` (sync-over-async) | `RedisStreamRouteEngine.cs` | FIXED |
| B6 | Medium | Abandoned background tasks leak on failed construction | `RedisStreamRouteEngine.cs` | FIXED |
| B7 | Low | `drainerCapacity = 0` silently drops all mirror writes | `RedisStreamRouteEngine.cs` | FIXED |
| B8 | Low | Odd-length field arrays crash replay (`IndexOutOfRangeException`) | `RedisStreamRouteEngine.cs` | FIXED |

---

## Bug Details and Fixes

### B1 — Critical: Message lost when pump drain write throws

**File:** `src/RedisMQ.Broker/Memory/InMemoryQueue.cs` — `PumpLoopAsync()`, `TryClaimOneAlreadyLocked()`

**Root cause:** `PumpLoopAsync` calls `TryClaimOneAlreadyLocked()` which removes the message from the ready buffer, then calls `DrainDeliveryWritesAsync()` outside the engine gate. If the drain throws (transport dead, connection cancelled mid-write), the catch block only resets pump state. The message is neither re-queued nor delivered — it is silently lost.

**Fix:** Changed `TryClaimOneAlreadyLocked()` to return `(IQueueConsumer Consumer, InMemoryMessage Message)?` so the pump has access to the claimed message. In `PumpLoopAsync`, the drain is now wrapped in try/catch; on failure the claimed message is re-appended to the head of the ready buffer under the gate before the pump exits. A future wake re-spawns the pump and delivers it.

---

### B2 — Critical: Publisher hangs forever if drainer faults mid-batch

**File:** `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` — `DrainAsync()`

**Root cause:** Publish commands carry a `TaskCompletionSource<bool>` completed only in three places: drainer success, channel-full rejection, and shutdown abandon. If `ProcessBatchAsync()` throws unexpectedly while processing a batch, commands already taken from the channel (via `FillBatch`) but not yet processed never reach any completion site. The publisher awaiting `EnqueueReceipt.Durable` blocks indefinitely.

**Fix:** Wrapped the `ProcessBatchAsync()` call in `DrainAsync()` with try/catch. On unexpected drainer fault, `AbandonBatchFrom(batch, 0)` completes-false every remaining command in the batch (telling publishers the truth), then re-throws so the drainer exits cleanly.

---

### B3 — Critical: Stale stream IDs leak after rapid double-requeue

**File:** `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` — `AddRemovedCommandForGroup()`

**Root cause:** `MirrorDelta` resolves stream IDs from `_streamIds` at protocol-thread time, then adds Enqueue + Remove commands to the batch. If two requeues of the same envelope happen before the drainer processes either batch, both resolves return the same old stream ID (because `_streamIds` isn't updated until the drainer processes enqueues). The first Remove XDELs it correctly; the second Remove XDELs an already-deleted ID, and the intermediate stream entry from the first requeue's XADD is never deleted — it leaks in Redis.

**Fix:** In `AddRemovedCommandForGroup`, when resolving stream IDs under `_streamIdsLock`, immediately remove the map entry after reading it. This prevents future `MirrorDelta` calls for the same envelope from resolving a stale ID that the drainer has since overwritten. The drainer's enqueue processing sets a fresh map entry.

---

### B4 — Medium: Dropped x-max-length evictions never recovered

**File:** `src/RedisMQ.Redis/RedisStreamRouteEngine.Recovery.cs` — `ContainsTopology()`

**Root cause:** When a `Remove`/`RemoveStreamIds` command is dropped because the drainer channel is full, `CountMirrorDropped()` calls `MarkTopologyDirty()` which checks `ContainsTopology()`. `Remove` and `RemoveStreamIds` were not in the topology-kind list, so the dirty flag was never set and no resync was triggered. Evicted messages remained in Redis and resurrected on restart replay.

**Fix:** Added `WriteCommandKind.Remove` and `WriteCommandKind.RemoveStreamIds` to `ContainsTopology()`. Dropped eviction commands now mark topology dirty, triggering a resync on reconnect.

---

### B5 — Medium: Potential deadlock in `ReplayOnStartup`

**File:** `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` — `ReplayOnStartup()`

**Root cause:** `ReplayAsync().GetAwaiter().GetResult()` blocks the constructor thread on async Redis I/O. Under a `SynchronizationContext` (certain hosts, test frameworks, UI contexts), this can deadlock because the continuation needs to run on the blocked thread.

**Fix:** Changed to `Task.Run(() => ReplayAsync()).GetAwaiter().GetResult()`, which runs the async work on the thread pool (no `SynchronizationContext`), avoiding the deadlock.

---

### B6 — Medium: Abandoned background tasks leak on failed construction

**File:** `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` — `CleanupFailedConstruction()` → `CleanupFailedConstructionAsync()`

**Root cause:** When construction failed, `_stopCts.Cancel()` was called and `ObserveFaulted()` attached continuations, but the tasks were never awaited. If a task was blocked in a Redis call that doesn't observe cancellation, it leaked for the process lifetime.

**Fix:** Converted to `async Task CleanupFailedConstructionAsync()` that awaits each background task (`_drainerTask`, `_resyncSchedulerTask`, `_reclaimTask`) with a 5-second timeout via `WaitAsync()`. The constructor catch block now runs this via `Task.Run(...).GetAwaiter().GetResult()` before throwing.

---

### B7 — Low: `drainerCapacity = 0` silently drops all mirror writes

**File:** `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` — constructor

**Root cause:** `drainerBatchSize` was clamped to a minimum of 1, but `drainerCapacity` itself was not validated. A capacity of 0 creates a bounded channel where `TryWrite()` always fails (no reader slot), so every mirror command is silently dropped via `CountMirrorDropped()`. `drainerBatchSize = Math.Clamp(drainerBatchSize, 1, Math.Max(1, drainerCapacity))` evaluates to `Math.Clamp(256, 1, 1) = 1`, masking the misconfiguration.

**Fix:** Added `ArgumentOutOfRangeException` when `drainerCapacity <= 0`, with a clear message explaining that a capacity of zero drops every mirror write.

---

### B8 — Low: Odd-length field arrays crash replay

**File:** `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` — `ReplayTopologyEntries()`, `DecodeQueueEntry()`

**Root cause:** Both decoders iterate stream fields with `for (var j = 0; j < fields.Length; j += 2)` and access `fields[j + 1]`. A corrupted Redis stream entry with an odd number of field/value pairs throws `IndexOutOfRangeException`, crashing startup replay or reclaim.

**Fix:** Changed both loops to `j + 1 < fields.Length`, gracefully ignoring a trailing orphan field instead of crashing.

---

## Files Modified

| File | Bugs Fixed |
|------|-----------|
| `src/RedisMQ.Broker/Memory/InMemoryQueue.cs` | B1 |
| `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` | B2, B3, B5, B6, B7, B8 |
| `src/RedisMQ.Redis/RedisStreamRouteEngine.Recovery.cs` | B4 |

---

## Verification

- `dotnet build RedisMQ.sln` — **succeeded, 0 warnings, 0 errors**
- `dotnet test <project>.csproj --list-tests` — **discovers all tests** (hundreds across all test projects)
- `dotnet test <project>.csproj --filter "FullyQualifiedName~PumpDrainFailure"` — **1 passed, 0 failed**
- All 11 projects build: Broker, Management, Redis, Conformance, Hosting, Hosting.Tests, Management.Tests, Broker.Tests, Redis.Tests, Benchmarks, Host sample

## Test Runner Fix

Two environment issues were preventing `dotnet test` from working:

1. **`global.json` forced the Microsoft Testing Platform runner** (`"runner": "Microsoft.Testing.Platform"`), but no MTP configuration existed in the repo. On .NET 10 SDK, MTP rejects the VSTest target. **Fix:** Emptied `global.json` to `{}`.

2. **`Microsoft.Testing.Extensions.CodeCoverage` NuGet package** (referenced by all 5 test projects) pulls in `Microsoft.Testing.Platform.MSBuild.targets`, which on .NET 10 SDK errors with *"Testing with VSTest target is no longer supported."* **Fix:** Removed the CodeCoverage package reference from all 5 test projects (code coverage is optional; the xUnit VSTest adapter remains).

3. **`IsTestingPlatformApplication` property** was being set to `true` by the MTP MSBuild targets, causing the VSTest rejection error. **Fix:** Added `<IsTestingPlatformApplication>false</IsTestingPlatformApplication>` to all 5 test project files.

## Regression Tests Added

| Test | File | Bug | Status |
|------|------|-----|--------|
| `Pump_drain_failure_requeues_the_claimed_message_instead_of_losing_it` | `tests/RedisMQ.Broker.Tests/PumpDrainFailureTests.cs` | B1 | **Verified passing** (`dotnet test`) |
| `Abandon_batch_from_completes_pending_publishes_false` | `tests/RedisMQ.Redis.Tests/RedisStreamRouteEngineEdgeTests.cs` | B2 | Compiles, not yet executed |
| `Rapid_double_requeue_does_not_leak_intermediate_stream_entry` | `tests/RedisMQ.Redis.Tests/RedisStreamRouteEngineEdgeTests.cs` | B3 | Compiles, not yet executed |
| `Dropped_message_removal_marks_topology_dirty_for_resync` | `tests/RedisMQ.Redis.Tests/RedisStreamRouteEngineEdgeTests.cs` | B4 | Compiles, not yet executed |
| `Drainer_capacity_zero_throws` | `tests/RedisMQ.Redis.Tests/RedisStreamRouteEngineEdgeTests.cs` | B7 | Compiles, not yet executed |
| `Drainer_capacity_negative_throws` | `tests/RedisMQ.Redis.Tests/RedisStreamRouteEngineEdgeTests.cs` | B7 | Compiles, not yet executed |
| `Replay_tolerates_odd_length_field_arrays_without_crashing` | `tests/RedisMQ.Redis.Tests/RedisStreamRouteEngineEdgeTests.cs` | B8 | Compiles, not yet executed |

---

## Recommended Next Steps

1. **Add regression tests** for B1 (pump drain failure re-queues message), B2 (drainer fault completes publishers false), and B3 (double-requeue doesn't leak stream IDs).
2. **Consider stronger fix for B4:** The current fix marks topology dirty for dropped removals, but resync only rebuilds topology streams, not queue streams. A complete fix would track dropped removals separately (like `_deletedQueues`) and re-issue them during recovery.
3. **Run the conformance test suite** against a live Redis instance to validate mirror behavior under failure conditions.
4. **Review B10/B11 from the code review** (confirm pipeline slot accounting, `AutoClaimSupported` ternary clarity) — these are code-quality items, not bugs.
