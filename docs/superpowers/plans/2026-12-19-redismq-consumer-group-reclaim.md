# RedisMQ Consumer Group / PEL Reclaim Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make `RedisCapabilities.ReclaimCommand` (XCLAIM vs XAUTOCLAIM) meaningful by implementing consumer-group-based PEL reclaim in the Redis engine's drainer: new messages read via XREADGROUP, acks XACK them, idle pending entries reclaimed with the probed reclaim command and replayed into memory.

**Architecture:** A new periodic `ReclaimSchedulerAsync` task runs alongside the existing `ResyncSchedulerAsync` in `RedisStreamRouteEngine.Recovery.cs`. On engine start, each known queue stream gets an `XGROUP CREATE ... $ MKSTREAM` consumer group (new messages only; replay handles the backlog). The reclaim task `XREADGROUP`s new messages and replays them into memory, `XACK`s them on settle, and periodically `XPENDING`s + `XCLAIM`/`XAUTOCLAIM`s (using `_capabilities!.ReclaimCommand`) idle pending entries >60s old. A new `WriteCommandKind.XClaim` serializes stream-ids for the reclaim command.

**Tech Stack:** .NET 10, StackExchange.Redis (only in `src/RedisMQ.Redis`), xunit v3, direct test executables (`dotnet test` MTP is unusable on this machine).

**Spec:** `docs/superpowers/specs/2026-12-19-redismq-consumer-group-reclaim-design.md`

## Global Constraints

- `src/RedisMQ.Broker` keeps zero `PackageReference`s; StackExchange.Redis only in `src/RedisMQ.Redis`
- `IRouteEngine` stays synchronous; no Redis I/O on the frame pump
- `InMemoryEngine` is the system of record; Redis is the durable mirror
- Tests must run without Redis (skip gracefully via `TryConnectRedis()`); CI uses a real container
- Reclaim reader starts from `$` (new messages only); replay handles the backlog
- Reclaim idle threshold default 60 seconds

## Review Focus

- **A confirm/ack is never a lie:** a failed XACK/XCLAIM must not resurrect a settled message; the in-memory settle happens first and the Redis mirror is best-effort.
- **Reclaim sweep uses `_capabilities!.ReclaimCommand`:** when `AutoClaimSupported` is null (unknown), falls back to `XCLAIM` per the existing `ReclaimCommand` property.
- **Consumer group created from `$`:** pre-existing stream entries recovered by replay, not reclaim; reclaim reader only sees new messages.
- **XACK removes from PEL:** after an in-memory ack, the stream-id map `(vhost, queue, envelopeId) → streamId` identifies which stream ID to XACK.
- **Engine without Redis (`redis: null`):** no reclaim task, no consumer group, no-op like the rest of the drainer path.

---
### Task 1: XClaim write command + unit tests

**Files:**
- Create: `tests/RedisMQ.Broker.Tests/ReclaimTests.cs` (new shared unit tests)
- Modify: `src/RedisMQ.Redis/WriteCommand.cs`

**Interfaces:**
- Produces `WriteCommandKind.XClaim` enum value
- Produces `WriteCommand.XClaim(string vhost, string queue, params string[] streamIds)` factory
- Produces `WriteCommandKind.Remove` serialization of `stream-ids` field via `ToStreamFields()` / `FromStreamFields()`
- Consumes: nothing (WriteCommand is self-contained)

- [ ] **Step 1: Write failing unit tests** in `ReclaimTests.cs`:
  - `XClaim_command_round_trips_stream_ids`: build `WriteCommand.XClaim("/v", "q", "123-1", "456-2")`, assert `ToStreamFields()` contains `("stream-ids", "123-1,456-2")` and `FromStreamFields(WriteCommandKind.XClaim, ...)` reconstructs equal `StreamIds`.
  - `XClaim_to_stream_fields_throws_for_delta_like_kinds`: assert `WriteCommandKind.XClaim` is not in the "not replayed" set (it IS replayable, so `ToStreamFields` works).

- [ ] **Step 2: Run unit tests → FAIL** (compile error: `XClaim` kind/factory missing).

- [ ] **Step 3: Implement** `WriteCommandKind.XClaim`, `WriteCommand.XClaim()` factory, `ToStreamFields` case adding `("stream-ids", ...)`, `FromStreamFields` case reconstructing via `ParseStreamIds`.

- [ ] **Step 4: Run unit tests → PASS**.

- [ ] **Step 5: Commit** `feat(redis): XClaim write command for PEL reclaim`.

---
### Task 2: Consumer group creation on engine start

**Files:**
- Modify: `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` (constructor drainer start block)
- Modify: `src/RedisMQ.Redis/RedisStreamRouteEngine.Recovery.cs` (new `CreateConsumerGroupsAsync`)

**Interfaces:**
- Consumes `_redis`, `_capabilities`, `_vhosts`, `_diagnostics`, `_stopCts` from `RedisStreamRouteEngine`
- Produces `private async Task CreateConsumerGroupsAsync(CancellationToken ct)` in `RedisStreamRouteEngine.Recovery.cs`

- [ ] **Step 1: Write failing unit test** (no Redis; `WriteCommandToRedisAsync` override or `ScriptedRedis` fake):
  - `Engine_creates_consumer_group_for_each_queue_on_start`: `ScriptedRedis` records `XGROUP` calls; construct engine with 2 queues; assert `XGROUP CREATE <stream> <group> $ MKSTREAM` issued for each.
  - Compile-RED: no `CreateConsumerGroupsAsync` method yet.

- [ ] **Step 2: Run test → FAIL** (missing method).

- [ ] **Step 3: Implement** `CreateConsumerGroupsAsync` in `RedisStreamRouteEngine.Recovery.cs`: for each vhost+queue in `_vhosts` × known queues, `XGROUP CREATE <queueKey> <group> $ MKSTREAM` (ignore `BUSYGROUP` if already exists). Call it from engine constructor after drainer starts.

- [ ] **Step 4: Run test → PASS**.

- [ ] **Step 5: Commit** `feat(redis): create consumer group per queue on engine start`.

---
### Task 3: Reclaim reader (XREADGROUP) + replay into memory

**Files:**
- Modify: `src/RedisMQ.Redis/RedisStreamRouteEngine.Recovery.cs` (new `ReclaimSchedulerAsync`)
- Modify: `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` (start reclaim task in constructor)

**Interfaces:**
- Consumes `_redis`, `_capabilities`, `_vhosts`, `_stopCts`, `_diagnostics`
- Produces `private async Task ReclaimSchedulerAsync(CancellationToken ct)` in `RedisStreamRouteEngine.Recovery.cs`

- [ ] **Step 1: Write failing integration test** (skip without Redis; unique vhost):
  - `Reclaim_reader_reads_new_messages_and_replays_into_memory`: publish a message via engine, wait for reclaim reader to replay it into memory queue, assert `TryClaimForGet` returns it.
  - Compile-RED: `ReclaimSchedulerAsync` doesn't exist yet; no reclaim task started in constructor.

- [ ] **Step 2: Run test → FAIL** (skip without Redis locally; compile passes once method exists).

- [ ] **Step 3: Implement** `ReclaimSchedulerAsync`: `PeriodicTimer` (reclaim interval default 30s, clamped 10s..1h); for each known queue stream `XREADGROUP GROUP <group> <consumer> COUNT 16 BLOCK 5000`; for each entry, `_memory.ReplayEnqueue(vhost, queue, message)`; record stream id in `_streamIds` map so acks can XACK later.

- [ ] **Step 4: Start reclaim task** in engine constructor alongside drainer task (only when `redis is not null` and `_mirrorPolicy.ResyncTopologyOnReconnect`-style flag — actually reclaim is independent; start whenever redis != null).

- [ ] **Step 5: Run test → PASS** (when Redis available).

- [ ] **Step 6: Commit** `feat(redis): reclaim reader XREADGROUPs new messages and replays into memory`.

---
### Task 4: Ack → XACK integration in settle path

**Files:**
- Modify: `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` (`Acknowledge` → `RemoveEnvelopeIdsAsync` path)

**Interfaces:**
- Consumes `_streamIds` map (existing), `_redis`
- Produces `XACK <stream> <group> <streamId>` call in `RemoveEnvelopeIdsAsync` after successful XDEL

- [ ] **Step 1: Write failing unit test** (no Redis; `ScriptedRedis` fake):
  - `Ack_xacks_stream_id_from_consumer_group`: enqueue + reclaim-reader replay (or directly populate `_streamIds`), acknowledge, assert `XACK <stream> <group> <streamId>` issued.
  - Compile-RED: no `XACK` call exists yet.

- [ ] **Step 2: Run test → FAIL**.

- [ ] **Step 3: Implement** in `RemoveEnvelopeIdsAsync` (or a new `AckStreamIdAsync`): after `StreamDeleteAsync` succeeds, `XACK <queueKey> <group> <streamId>` for each resolved stream id. Ignore errors (best-effort; memory is system of record).

- [ ] **Step 4: Run test → PASS**.

- [ ] **Step 5: Commit** `feat(redis): XACK stream id on message ack`.

---
### Task 5: Reclaim sweep (XPENDING + XCLAIM/XAUTOCLAIM using ReclaimCommand)

**Files:**
- Modify: `src/RedisMQ.Redis/RedisStreamRouteEngine.Recovery.cs` (reclaim sweep inside `ReclaimSchedulerAsync`)

**Interfaces:**
- Consumes `_capabilities!.ReclaimCommand`, `_redis`, `_vhosts`, `_diagnostics`
- Produces `XCLAIM` or `XAUTOCLAIM` stream-id commands via existing `WriteCommandKind.XClaim`

- [ ] **Step 1: Write failing integration test** (skip without Redis; unique vhost):
  - `Reclaim_sweep_claims_idle_pending_entries_and_replays_into_memory`: publish, don't ack, wait past idle threshold (shorten for test or mock), run reclaim sweep, assert message replayed into memory and claimable again.
  - `Reclaim_uses_XAUTOCLAIM_when_redis_version_ge_6_2`: with Redis 7+, assert `XAUTOCLAIM` command used (not `XCLAIM`).
  - Compile-RED: no reclaim sweep logic yet.

- [ ] **Step 2: Run test → FAIL** (skip without Redis locally).

- [ ] **Step 3: Implement** reclaim sweep inside `ReclaimSchedulerAsync`: `XPENDING <stream> <group> - + <count>`; for each idle entry (> threshold), issue `XCLAIM` or `XAUTOCLAIM` (per `_capabilities!.ReclaimCommand`) with `MINIDLETIME` threshold; replay reclaimed entries into memory via `_memory.ReplayEnqueue`.

- [ ] **Step 4: Run test → PASS** (when Redis available).

- [ ] **Step 5: Commit** `feat(redis): reclaim sweep claims idle PEL entries using ReclaimCommand`.

---
### Task 6: Integration tests + full verification

**Files:**
- Modify: `tests/RedisMQ.Redis.Tests/RedisStreamRouteEngineTests.cs`

**Interfaces:**
- Consumes: Tasks 1-5 deliverables

- [ ] **Step 1: Add integration tests** (skip without Redis; unique vhost per test):
  - `Consumer_group_created_on_engine_start`: assert `XINFO GROUPS` lists the group for each queue.
  - `Reclaim_crash_window_duplicate_is_collapsed_on_replay`: XADD two entries same envelope id, reclaim engine, assert one message survives.
  - `Xack_removes_from_pel`: ack then `XPENDING` shows entry removed.

- [ ] **Step 2: Full Release build → 0 warnings, 0 errors**.

- [ ] **Step 6: Run all suites → green** (Broker 460, Redis 126, Conformance 22, Hosting 16, Management 39).

- [ ] **Step 4: Commit** `feat(redis): reclaim PEL entries via consumer groups using ReclaimCommand`.

---
Plan complete and saved to `docs/superpowers/plans/2026-12-19-redismq-consumer-group-reclaim.md`. Please review the plan. Does it capture what you want?

**Note on execution method:** This plan has 6 tasks with clear interfaces between them (WriteCommand kind → consumer group → reclaim reader → XACK → reclaim sweep → integration). Tasks depend on each other's interfaces but each is independently testable. I recommend **native execution** (I implement every task myself in this session) because the tasks are small, well-scoped, and the interfaces are pinned — one fresh reviewer at the end is sufficient. Does the plan capture what you want, and should we proceed with native execution?