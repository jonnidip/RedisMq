# Redis Capability Profiles Design (spec §5.5)

Date: 2026-12-17
Status: Approved (inline execution; user asked to proceed without confirmations)
Implements: `2026-10-30-redismq-amqp-broker-design.md` §5.5 (G5/G6)

## Goal

Probe the Redis backend at startup, classify the deployment into one of the
four capability profiles (Standard, Managed, Serverless, Cluster), expose the
probed facts for health/logging, and make the startup durability gate
profile-aware (refuse by default, warn configurable). Keep the existing
cluster-safe key layout, non-blocking single-drainer mirror, and zero
external dependencies in `RedisMQ.Broker`.

## Probed facts

Probed once in the `RedisStreamRouteEngine` constructor, before replay and
before the drainer starts serving commands:

- **Endpoint host** from `IDatabase.Multiplexer.GetEndPoints()` — used for
  provider hints: `*.upstash.io` (Upstash), `*.cache.amazonaws.com`
  (ElastiCache), `*.memorystore.googleapis.com` (Memorystore),
  `*.redis.cache.windows.net` / `*.redisenterprise.cache.azure.net` (Azure
  Cache), `*.redislabs.com` / `*.redislabscloud.com` / `*.redis-cloud.com`
  (Redis Cloud).
- **`INFO server`** — `redis_version` / `valkey_version`, `redis_mode`.
  Version parsing accepts dotted numeric versions (suffix ignored).
- **`CLUSTER INFO`**, falling back to `INFO cluster` / `INFO server`
  `redis_mode` — `cluster_enabled`, `cluster_state`. A cluster deployment is
  identified when cluster support is enabled or mode is `cluster`.
- **`CONFIG GET maxmemory-policy`, `appendonly`, `appendfsync`** — with
  `INFO memory` (`maxmemory_policy`) and `INFO persistence` (`aof_enabled`)
  fallbacks when `CONFIG` is restricted. If both fail, the value stays null.
- **`COMMAND INFO BLPOP`, `EVAL`, `XAUTOCLAIM`** — blocking-command support,
  Lua availability, and XAUTOCLAIM availability. Also derived from version
  (`XAUTOCLAIM` >= 6.2).

Every probe step is individually fault-tolerant: server errors (NOPERM,
unknown command, disabled module) leave that fact unknown instead of failing
startup (a server-side denial of `CONFIG` still marks `CONFIG` restricted). A
connection-level failure (PING fails to reach Redis, or any probe step raises
`RedisConnectionException`/`RedisTimeoutException`) leaves the affected facts
unknown — never falsely marking `CONFIG` restricted — and is recorded as a
sanitized `ProbeError`; the gate refuses it by default and tolerates it when the
gate is `Warn`/`Off` (preserving the existing unreachable-Redis behaviour).

## Profile rules and precedence

An explicit `RedisCapabilityOptions.Profile` override wins. Otherwise:

1. **Cluster** — cluster enabled (or `CLUSTER INFO` cluster state present).
2. **Serverless** — Upstash-class provider hint (endpoint/INFO hint).
3. **Managed** — cloud provider hint, or `CONFIG` is restricted. The
   "value on `CONFIG` restrictions" fallback classifies a CONFIG-denied
   deployment as managed-like even when the hostname is unknown.
4. **Standard** — everything else (self-managed Redis/Valkey).

`Experimental` is true for Managed and Serverless, and for any profile on a
recognized cloud provider. Standard and self-managed Cluster are not
experimental.

`RedisCapabilities` carries the profile, provider, version, version>=7 flag,
cluster state, config accessibility, maxmemory policy, AOF enablement and
fsync mode, blocking/Lua/XAUTOCLAIM support, probe error, and computed:

- `AofAckWindow` — `Zero` for `appendfsync always`, one second for
  `everysec`, null when AOF is missing/`fsync no` or unknown.
- `ReclaimCommand` — `XAUTOCLAIM` only when confirmed (version >= 6.2 or
  command probe), otherwise `XCLAIM`.
- `UsesBlockingCommands` and `UsesLua` — always false: the engine uses a
  non-blocking background drainer and no EVAL/EVALSHA anywhere.

## Fallback behaviour (structural)

- **Managed**: CONFIG restrictions are tolerated; persistence/AOF checks are
  skipped because the service governs durability.
- **Serverless**: already non-blocking and Lua-free by construction; the
  reclaim-command preference is exposed as above (the current engine does
  not use consumer groups/PEL reclaim, so this is capability metadata for
  future paths).
- **Cluster**: `RedisKeys` hash-tags every per-queue key and the topology
  resync temp/live keys share a tag; the drainer issues each command
  independently (no cross-slot transaction, Lua or multi-key pipeline), so
  multi-slot batches are split per slot by construction.

## Startup durability gate

New engine constructor option (at the end, optional):

```csharp
public sealed record RedisCapabilityOptions
{
    public RedisDeploymentProfile? Profile { get; init; }
    public RedisDurabilityPolicy DurabilityPolicy { get; init; } = RedisDurabilityPolicy.Refuse;
}
```

`RedisDurabilityPolicy`: `Refuse` (default), `Warn`, `Off`. Legacy
`enforceEvictionGate: false` maps to `Off` (the existing opt-out used by
tests and benchmarks).

`RedisDurabilityGate.Evaluate(capabilities)` returns issues:

1. **ProbeFailed** — probe error (e.g., Redis unreachable).
2. **Eviction** — known `maxmemory-policy` other than `noeviction`
   (`allkeys-*`, `volatile-*`). Kept unconditional as before (the earlier
   stricter pinned behaviour).
3. **MissingAof** — Standard/self-managed non-cluster with AOF explicitly
   disabled or `appendfsync no`: publisher confirms acknowledge XADD, not
   fsync, so there is no bounded AOF acknowledgement window.
4. **ClusterNonAof** — non-service-governed Cluster without AOF or
   `appendfsync no`: cluster failover/passive replicas without AOF can lose
   TTL-limited data (the concrete reading of the spec's "TTL-limited cluster
   passive non-AOF" rule). Cloud-provider clusters and `CONFIG`-restricted
   clusters are service-governed and skip this.

`Refuse` throws `BrokerConfigurationException` listing every issue with
remediation; `Warn` writes a `BrokerLogEvent.RedisDurabilityWarning` warning;
`Off` does nothing. A successful probe logs `RedisProfileDetected` at
Information level before the gate runs (event ids appended to the enum); a
failed probe emits no detection log. Probing and the gate run before the drainer
task or replay starts, so a refused startup leaves no background tasks behind.

## Exposure

- `RedisStreamRouteEngine.Capabilities` (nullable; null when constructed
  with a null database) exposes the full record.
- `EngineHealth.Profile` (lowercase profile name, or null when memory-only or
  the probe failed) and `EngineHealth.ProfileExperimental` surface it through
  `GetHealth()` and therefore `/v1/health`.
- Hosting: `RedisMQ:Redis:Profile` (nullable enum override) and
  `RedisMQ:Redis:DurabilityPolicy` (`Refuse` default). Setting
  `EnforceEvictionGate=false` still disables the gate.

## Documentation

Add a durability contract table per profile to README/ARCHITECTURE/API and
the new configuration keys/startup behaviour to PACKAGING. Document the
structural cluster/serverless invariants and that Managed/Serverless are
experimental until real cloud probe accounts validate them.
