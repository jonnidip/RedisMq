# RedisMQ Consumer Group / PEL Reclaim — Design (2026-12-19)

## Intent and why

`RedisCapabilities.ReclaimCommand` computes `XAUTOCLAIM` (when Redis ≥ 6.2 or COMMAND
INFO confirms) vs `XCLAIM` (otherwise), but it is **dead code** — nothing consumes it.
The engine mirrors messages to Redis Streams via XADD/XDEL but never uses consumer groups
or the Pending Entries List (PEL). If a consumer claims a message and crashes before
acking, there is no mechanism to reclaim it via XCLAIM/XAUTOCLAIM. This task makes
`ReclaimCommand` meaningful by implementing consumer-group-based PEL reclaim in the Redis
engine's drainer.

## Goals
- Consume `RedisCapabilities.ReclaimCommand` (XCLAIM vs XAUTOCLAIM) in the engine drainer
- Support Redis Streams consumer groups (XGROUP CREATE, XREADGROUP, XACK)
- Reclaim idle pending entries (messages claimed but not acked within a threshold) using
  the probed reclaim command
- Replay reclaimed entries back into the in-memory engine so they are redelivered

## Non-goals
- Changing the publish path (XADD stays the same; memory remains system of record)
- Multi-consumer fan-out within a single queue (single consumer-group consumer)
- Changing the confirm pipeline or durability semantics
- TLS, permissions, or other M4 work

## Constraints
- `RedisMQ.Broker` keeps zero `PackageReference`s; StackExchange.Redis only in
  `src/RedisMQ.Redis`
- `IRouteEngine` stays synchronous; no Redis I/O on the frame pump
- `InMemoryEngine` is the system of record; Redis is the durable mirror
- Tests must run without Redis (skip gracefully); CI uses a real container

## Approaches considered

| Approach | Description | Trade-off |
|----------|-------------|-----------|
| **A1: Background reclaim sweep** (chosen) | Add a periodic reclaim task alongside the drainer that XPENDINGs each queue stream's consumer group and XCLAIM/XAUTOCLAIMs idle pending entries, replaying them into memory. | Minimal change to existing drainer; consumes `ReclaimCommand` directly. |
| A2: Drainer reads via XREADGROUP | Change the drainer to read new messages via consumer group instead of just XADD-ing them. | Large rewrite of the drainer; changes the write-ahead log model. |
| A3: Reclaim only on restart | On engine startup, use XCLAIM/XAUTOCLAIM to claim pending entries from crashed consumers before replay. | Doesn't handle runtime stalls; only helps after restarts. |

**Chosen: A1** — smallest change that actually consumes `ReclaimCommand`, keeps the existing drainer intact, and handles both runtime stalls and post-restart recovery.

## Design

### Background task: `ReclaimSchedulerAsync`

Added alongside `ResyncSchedulerAsync` in `RedisStreamRouteEngine.Recovery.cs`. Runs on a periodic timer (reclaim interval, default 30s, clamped 10s..1h).

### Consumer group creation (on engine start)

In `RedisStreamRouteEngine` constructor, after the drainer starts: for each known queue
stream, `XGROUP CREATE <stream> <group> $ MKSTREAM` — creates a consumer group that only
tracks *new* messages after group creation. Existing stream entries are handled by the
existing `ReplayAsync()`. The `$` ID means the reclaim reader reads new messages only;
pre-existing entries are recovered by replay, not by reclaim.

Group name: fixed per queue (e.g. `redismq:<vhost>:<queue>`). Consumer name: fixed
(e.g. `redismq-consumer-1`). Since memory is the system of record and Redis is the mirror,
a single consumer per queue is sufficient.

### Reclaim reader

Within the reclaim task: `XREADGROUP GROUP <group> <consumer> COUNT <batch> BLOCK <timeout>`
reads new messages as they are XADD'd by the drainer. Each read entry becomes "pending"
in the PEL. The task replays each entry into memory via `_memory.ReplayEnqueue(...)`.

### Ack → XACK

When the in-memory consumer acks a message (via `EngineDelta.Acknowledge` → `Remove` →
`RemoveEnvelopeIdsAsync`), also `XACK <stream> <group> <streamId>` to remove it from the
PEL. The stream-id map already maps `(vhost, queue, envelopeId) → streamId`, so we know
which stream ID to ack.

### Reclaim sweep

Periodically (on each reclaim tick): `XPENDING <stream> <group> - + <count>` finds idle
pending entries (idle time > threshold, default 60s). For each, `XCLAIM` or `XAUTOCLAIM` —
using `_capabilities!.ReclaimCommand` — reclaims the entry. If `AutoClaimSupported` is null
(unknown), falls back to `XCLAIM` (safe default per the existing `ReclaimCommand` property).
Reclaimed entries are replayed into memory.

### New `WriteCommandKind.XClaim`

Serializes `stream-ids` for the reclaim command. Handled in `WriteCommandToRedisAsync`
via `StreamDeleteAsync`-like XCLAIM/XAUTOCLAIM call.

### Using `ReclaimCommand`

The reclaim sweep reads `_capabilities!.ReclaimCommand` to decide which command to issue.

## Files changed
- `src/RedisMQ.Redis/RedisStreamRouteEngine.Recovery.cs` — add `ReclaimSchedulerAsync`,
  reclaim sweep, consumer group creation
- `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` — start reclaim task in constructor,
  `XACK` on ack path, expose reclaim command
- `src/RedisMQ.Redis/WriteCommand.cs` — add `WriteCommandKind.XClaim` + `XClaim` factory
- `src/RedisMQ.Redis/RedisCapabilityProfiles.cs` — no change (already has `ReclaimCommand`)
- `tests/RedisMQ.Redis.Tests/RedisStreamRouteEngineTests.cs` — reclaim sweep tests
  (skip without Redis)

## Test plan
- Unit: `XClaim` WriteCommand round-trips (serialize/deserialize stream-ids)
- Integration (skip without Redis): reclaim sweep claims idle pending entries and replays
  them; XACK removes from PEL; consumer group created on engine start

## Acceptance gates
- Build 0 warnings, 0 errors
- All existing suites green
- Reclaim sweep uses `_capabilities!.ReclaimCommand` (XCLAIM or XAUTOCLAIM) — verifiable
  via test

## What's left to the builder
- Exact reclaim interval default and clamp range
- Whether reclaim sweep runs on a separate task or piggybacks on the drainer loop