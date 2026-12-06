# Redis Failure Recovery Design

**Date:** 2026-12-05
**Status:** accepted by delegation ("go with your plan")
**Scope:** operational hardening of the Redis-backed route engine

## Intent

The broker's durability promise is simple: a `basic.ack` on a confirm channel means
every queue target's `XADD` was accepted by Redis. Today the engine is honest about
that promise at the confirm, but its behaviour around an outage is implicit:

- a publish is enqueued in memory before the mirror is attempted, so a publish that
  is eventually nacked can still be delivered to a consumer;
- a brief Redis blip immediately nacks, even when a retry milliseconds later would
  succeed;
- topology writes that fail or are dropped while the drainer is unavailable are never
  re-sent, so a later restart can lose queues, exchanges or bindings that the running
  broker still believes exist;
- health exposes counters and the last error, but not the recovery state.

This slice makes that behaviour explicit, bounded and observable without changing the
happy-path architecture: memory remains the system of record, one drainer owns every
Redis write, and the protocol thread never awaits Redis.

## Goals

1. **Publish admission policy.** Default to fail-fast while Redis is disconnected:
   refuse before the message enters memory, so it cannot be delivered under a nack.
   Keep the current memory-first behaviour as an explicit opt-out (`BestEffort`).
2. **Bounded transient retries.** Retry connection/timeout failures in the drainer
   with exponential backoff before declaring the mirror write failed.
3. **Topology recovery.** Detect topology writes that failed or were dropped, and
   rebuild each vhost's topology stream from in-memory state after Redis returns.
   Delete queue streams for queues deleted during the outage.
4. **Recovery observability.** Report `MirrorState`, `TopologyResyncPending` and
   `LastRecoveryUtc` in `EngineHealth`, plus retry/refusal/resync metrics and logs.
5. **No happy-path regression.** The v1 envelope and the existing confirm ordering
   stay unchanged.

## Non-goals

- Full message-stream reconciliation after Redis data loss. Acks or removes that
  failed during an outage can resurrect a message on a later restart. The contract
  remains at-least-once.
- Replaying publishes that were nacked. Under `FailFast` they never entered memory;
  under `BestEffort` they may have been delivered but are not promised durable.
- Exactly-once delivery, cross-node coordination, or leader election.
- Certificate hot-reload and runtime user/vhost/permission management.

## Semantics

### Publish admission

`RedisFailurePolicy.FailFast` (default) applies when a Redis database is configured
and `IConnectionMultiplexer.IsConnected` is false. `Enqueue` returns
`EnqueueReceipt(0, false, [])` **before** `InMemoryEngine.Enqueue`; the confirm loop
nacks. No consumer can see the message. `BestEffort` preserves today's behaviour:
memory first, mirror second, nack on failure, message may still be delivered.

The connection check is advisory. Redis can disconnect between the check and the
`XADD`; that race is handled by the mirror path (retry, then nack) and is documented
as at-least-once.

### Transient retries

Only `RedisConnectionException` and `RedisTimeoutException` are retried. A
`RedisServerException` or any other exception is final immediately. Retries run in the
drainer, not the protocol thread, and are bounded by `RetryCount` (default 3) and an
exponential `RetryDelay` (default 100 ms, capped at 1 s). A final failure counts one
mirror failure, nacks the waiting publisher, and starts a failure episode. A later
success clears the episode and records `LastRecoveryUtc`.

Retrying an ambiguous `XADD` timeout can append a duplicate stream entry. Startup
replay already collapses duplicate envelope ids; an ack that removes only the newer
copy before a restart can still leave the older copy. This is accepted at-least-once
behaviour, not a new guarantee.

### Topology recovery

Topology mutations are exchange/queue declares, bind/unbind and queue delete. A final
failure or a channel drop of one of these sets a topology-dirty flag and records any
deleted queue. Consumer registration is excluded: replay ignores it and consumers are
ephemeral.

A scheduler wakes every `ResyncInterval` (default 1 s) while dirty and connected, and
enqueues a `ResyncTopology` command into the drainer channel. Running it through the
channel preserves ordering with ordinary writes and avoids a second writer.

The drainer rebuilds each vhost's topology stream atomically:

1. write the current exchanges, queues and bindings from
   `InMemoryEngine.SnapshotTopology()` to `{mq:top:<vhost>}:resync`;
2. `RENAME` that key over `{mq:top:<vhost>}` (same hash tag, so cluster-safe);
3. delete the queue streams recorded as deleted during the outage.

A failed rebuild leaves the live topology untouched, keeps the dirty flag set, and
backs off 1 s, 2 s, 4 s, up to 30 s. A crash between the temp write and the rename
also leaves the live key untouched; the next attempt deletes the stale temp key.

### Health

`EngineHealth` gains three init-only properties, so existing positional construction
and deconstruction stay source-compatible:

- `MirrorState`: `memory-only`, `disconnected`, `recovering`, `degraded`, `healthy`.
- `TopologyResyncPending`: the dirty flag.
- `LastRecoveryUtc`: last cleared failure episode or successful topology rebuild.

`BrokerHealth.Ready` is unchanged: a disconnected Redis is not ready; a connected but
degraded or resyncing mirror is ready, because new publishes can still be mirrored.

### Metrics and logs

- `redismq.redis.publish.refused` with `reason=redis_unavailable`.
- `redismq.redis.mirror.retries` with `kind`.
- `redismq.redis.topology.resyncs` with `outcome=success|failure`.
- `RedisTopologyResynced` (Information) and `RedisTopologyResyncFailed` (Error).

## Approaches considered

**A. Fail-fast admission only.** Small and closes the nacked-but-delivered gap for a
full outage, but does nothing for brief blips or lost topology.

**B. Fail-fast + bounded retries + topology resync + health (chosen).** Each piece is
bounded, stays on the existing drainer, and addresses a distinct failure mode. The
main cost is a periodic scheduler and an atomic topology rebuild.

**C. Full message reconciliation.** Compare every Redis stream entry with memory
(ready and unacked) after reconnect and repair the difference. Highest correctness,
but the engine does not own unacked state and `XADD` is not idempotent, so this needs
a server-runtime seam and a dedup protocol. Too large and risky for v1.

## Decisions

- `FailFast` is the default; `BestEffort` is the compatibility opt-out.
- Retries are per command in the drainer, so ordering is preserved at the cost of
  head-of-line latency during a blip. The retry budget stays below the default
  `ConfirmTimeout` (5 s).
- Topology recovery rebuilds the whole per-vhost log rather than replaying individual
  failed commands. A full snapshot converges regardless of which commands were lost.
- Messages are never replayed during topology recovery. Nacked publishes were not
  promised; acks that failed remain an accepted at-least-once resurrection risk.
- The scheduler is disabled when `ResyncTopologyOnReconnect=false`; health still
  reports the pending state so an operator can act.

## Accepted limitations

- `BestEffort` keeps the old nacked-but-delivered window.
- A disconnect between the admission check and the `XADD` can still produce a nack
  for a message that entered memory.
- An ambiguous `XADD` retry can duplicate a stream entry; replay collapses most, not
  all, duplicates.
- Orphan queue streams for queues deleted outside the tracked outage path are not
  scanned or removed; Redis key hygiene remains an operational concern.
- Topology rebuild does not restore exchange durable/auto-delete/internal flags
  because the existing topology log never stored them. This matches current replay.
