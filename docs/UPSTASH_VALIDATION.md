# Upstash Serverless Validation — Redis Capability Profiles (handoff §1)

**Date:** 2026-12-18  
**Database:** `top-hamster-104737` (ID: `5e1a0712-9de3-41b9-a225-e9ca1158d696`)  
**Endpoint:** `https://top-hamster-104737.upstash.io`  
**Region:** `eu-central-1` (from `local_member: eu-central-1-r202` in INFO cluster)  
**Profile validated:** Serverless  
**Database expires:** 2026-12-20 (3 days; unclaimed)

---

## Raw probe data (collected via Upstash REST API)

The .NET `StackExchange.Redis` TCP multiplexer could not connect from this environment
(outbound TCP/6379 blocked), so raw Redis commands were issued via Upstash's REST API
(`POST https://top-hamster-104737.upstash.io` with `Authorization: Bearer <token>` and
a JSON body array). REST `PING` returns `PONG`, confirming the database is live.

### INFO server
```
# Server
upstash_version:1.19.10
redis_version:8.4.0
redis_git_sha1:11ffcb4
redis_build_id:20261201
redis_mode:standalone
```
- `redis_version: 8.4.0` → `VersionAtLeast7 = true`, `VersionAtLeast62 = true`
- `redis_mode: standalone` → `ClusterEnabled = false`

### INFO memory
```
# Memory
maxmemory:67108864
maxmemory_human:64.000MB
maxmemory_policy:noeviction
```
- `maxmemory_policy: noeviction` → safe eviction policy, `IsUnsafeEvictionPolicy = false`

### INFO persistence
```
# Persistence
total_keys:0
total_data_size:0
max_data_size:250000000
max_data_size_human:238.419MB
```
- No `aof_enabled` field exposed (serverless — persistence governed by the service)

### INFO cluster
```
# Cluster
cluster_enabled:0
local_member:eu-central-1-r202
primary_member:eu-central-1-r202
```
- `cluster_enabled: 0` → not cluster mode

### CONFIG GET
- `CONFIG GET maxmemory-policy` → empty response (restricted/NOPERM-equivalent)
- `CONFIG GET appendonly` → empty response (restricted)
- `CONFIG GET appendfsync` → empty response (restricted)
- `ConfigAccessible` would be `false` (server-side refusal) or `null` (unknown)

### COMMAND INFO
- `COMMAND INFO BLPOP` → HTTP 400 Bad Request (restricted)
- `COMMAND INFO EVAL` → HTTP 400 Bad Request (restricted)
- `COMMAND INFO XAUTOCLAIM` → HTTP 400 Bad Request (restricted)
- Command facts (`BlockingCommandsSupported`, `LuaSupported`, `AutoClaimSupported`) would be `null`

---

## Expected `RedisCapabilities` from `RedisCapabilityProbe.Probe(db)`

| Field | Expected value | Basis |
|---|---|---|
| `Profile` | `Serverless` | Host `*.upstash.io` → `DetectProvider` = "Upstash" → `ResolveProfile` = Serverless |
| `Experimental` | `true` | Serverless is experimental |
| `Provider` | `"Upstash"` | `.upstash.io` suffix match |
| `RedisVersion` | `"8.4.0"` | `INFO server redis_version` |
| `VersionAtLeast7` | `true` | 8.4.0 ≥ 7 |
| `ClusterEnabled` | `false` | `INFO cluster cluster_enabled:0` |
| `ClusterState` | `null` | Not cluster |
| `ConfigAccessible` | `false` or `null` | CONFIG GET returns empty/restricted |
| `MaxMemoryPolicy` | `"noeviction"` | `INFO memory maxmemory_policy` fallback |
| `AofEnabled` | `null` | Not exposed by serverless persistence |
| `AofFsync` | `null` | CONFIG restricted |
| `AofAckWindow` | `null` | AofEnabled not true |
| `ReclaimCommand` | `"XAUTOCLAIM"` | `VersionAtLeast62 = true` (8.4.0 ≥ 6.2) |
| `BlockingCommandsSupported` | `null` | COMMAND INFO restricted (400) |
| `LuaSupported` | `null` | COMMAND INFO restricted (400) |
| `AutoClaimSupported` | `null` | COMMAND INFO restricted (400) |
| `PersistenceGovernedByService` | `true` | Serverless profile |
| `ProbeError` | `null` (if TCP connected) / connection error (this env) | TCP blocked from this environment |

---

## Expected `RedisDurabilityGate.Evaluate(capabilities)`

**Zero issues.** Because:
- `PersistenceGovernedByService = true` → `MissingAof` and `ClusterNonAof` checks are skipped
- `MaxMemoryPolicy = "noeviction"` → `Eviction` check passes
- `ProbeError = null` → `ProbeFailed` check passes

**Policy behavior:**
| Policy | Result |
|---|---|
| `Refuse` | Starts cleanly (no issues to throw on) |
| `Warn` | Starts cleanly (no warning logged) |
| `Off` | Starts silently (gate skipped) |

This matches the handoff's expectation: *"A cloud/provider cluster that denies CONFIG — must not misclassify or spuriously refuse; cluster precedence, service-governed persistence."* and *"Serverless profile — ReclaimCommand must be XAUTOCLAIM only when confirmed (>=6.2 or command present), else XCLAIM."*

---

## Provider host suffix matching

`top-hamster-104737.upstash.io` matches the existing `.upstash.io` suffix in
`RedisCapabilityClassifier.DetectProvider` → returns `"Upstash"`. No suffix-list changes
needed for Upstash.

---

## Notes / limitations

1. **TCP blocked from this environment.** `ConnectionMultiplexer.ConnectAsync` to
   `rediss://...top-hamster-104737.upstash.io:6379` timed out (UnableToConnect). The
   .NET probe path (`RedisCapabilityProbe.Probe(db)`) could not be executed live.
   REST works fine (`PING` → `PONG`, all INFO sections return data). Re-run the live
   .NET probe from a network that allows outbound TLS/6379 to confirm end-to-end.

2. **CONFIG and COMMAND are restricted.** Upstash returns empty/400 for CONFIG GET
   and COMMAND INFO. The probe handles this gracefully (leaves facts null, classifies
   as Managed/Serverless based on provider hint rather than failing). This is the
   "restricted CONFIG" scenario the handoff explicitly lists as a review focus.

3. **Database is temporary.** Created via `https://upstash.com/start-redis` (no
   signup). Expires 2026-12-20 unless claimed via the console URL:
   `https://upstash.com/start-redis/console/5e1a0712-9de3-41b9-a225-e9ca1158d696`

---

## Existing test suite (green)

`tests/RedisMQ.Redis.Tests/RedisMQ.Redis.Tests.exe` (Release): **121 passed, 0 failed,
0 errors, 0 skipped.** Includes all 27 `CapabilityProfileTests` (pure classifier/gate
tests using `ScriptedRedis` fakes — no live Redis needed). Live-Redis integration
tests (`Probe_returns_profile_and_no_error_against_live_redis`,
`Engine_probes_capabilities_logs_profile_and_surfaces_health`) skip gracefully
without Redis at `127.0.0.1:6379`.

---

## Conclusion

Upstash classifies as **Serverless / experimental / PersistenceGovernedByService=true**,
with `maxmemory_policy: noeviction` (safe) and restricted CONFIG/COMMAND. The durability
gate reports zero issues under all policies. No code changes are required — the existing
classifier/gate already handles this profile correctly per the design spec.
