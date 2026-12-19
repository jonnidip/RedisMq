# Upstash Serverless Validation — Redis Capability Profiles (handoff §1)

**Date:** 2026-12-19  
**Database:** `top-hamster-104737` (ID: `5e1a0712-9de3-41b9-a225-e9ca1158d696`)  
**Endpoint:** `https://top-hamster-104737.upstash.io`  
**TCP endpoint:** `top-hamster-104737.upstash.io:6379` (TLS required)  
**Region:** `eu-central-1` (from `local_member: eu-central-1-r202` / `eu-central-1-r208` in INFO cluster)  
**Profile validated:** Serverless  
**Database expires:** 2026-12-20 (3 days; unclaimed)

---

## Raw probe data (collected via live .NET probe using StackExchange.Redis 2.8.16)

The live `RedisCapabilityProbe.Probe(db)` runs successfully against Upstash over TLS/6379.
TCP/6379 is **not blocked** from this environment.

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
used_memory:0
used_memory_human:0.000B
maxmemory:67108864
maxmemory_human:64.000MB
maxmemory_policy:noeviction
```
- `maxmemory_policy: noeviction` → safe eviction policy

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
local_member:eu-central-1-r208
primary_member:eu-central-1-r202
primary_candidates:eu-central-1-r202,eu-central-1-r208
all_members:eu-central-1-r202,eu-central-1-r208
```
- `cluster_enabled: 0` → not cluster mode

### CONFIG GET
- `CONFIG GET maxmemory-policy` → empty result (0 elements) — restricted but not an error
- `CONFIG GET appendonly` → empty result — restricted but not an error
- `CONFIG GET appendfsync` → empty result — restricted but not an error
- `ConfigAccessible = true` (no server error), but facts are null from CONFIG; probe falls
  back to `INFO memory` for `maxmemory_policy`

### COMMAND INFO
- `COMMAND INFO BLPOP` → `ERR wrong number of arguments for 'command' command` — restricted
- `COMMAND INFO EVAL` → `ERR wrong number of arguments for 'command' command` — restricted
- `COMMAND INFO XAUTOCLAIM` → `ERR wrong number of arguments for 'command' command` — restricted
- Command facts (`BlockingCommandsSupported`, `LuaSupported`) = null (restricted)
- `AutoClaimSupported` = true via version fallback (8.4.0 ≥ 6.2)

### Certificate
```
Subject: CN=*.upstash.io
Issuer: CN=YE1, O=Let's Encrypt, C=US
NotBefore: 13/10/2026
NotAfter: 11/01/2027
```

---

## `RedisCapabilities` from `RedisCapabilityProbe.Probe(db)` (live)

| Field | Value | Basis |
|---|---|---|
| `Profile` | `Serverless` | Host `*.upstash.io` → `DetectProvider` = "Upstash" |
| `Experimental` | `true` | Serverless is experimental |
| `Provider` | `"Upstash"` | `.upstash.io` suffix match |
| `RedisVersion` | `"8.4.0"` | `INFO server redis_version` |
| `VersionAtLeast7` | `true` | 8.4.0 ≥ 7 |
| `ClusterEnabled` | `false` | `INFO cluster cluster_enabled:0` |
| `ClusterState` | `null` | Not cluster |
| `ConfigAccessible` | `true` | CONFIG GET returns empty (not an error) |
| `MaxMemoryPolicy` | `"noeviction"` | `INFO memory` fallback (CONFIG returned empty) |
| `AofEnabled` | `null` | Not exposed by serverless persistence |
| `AofFsync` | `null` | CONFIG restricted |
| `AofAckWindow` | `null` | AofEnabled not true |
| `ReclaimCommand` | `"XAUTOCLAIM"` | `VersionAtLeast62 = true` (8.4.0 ≥ 6.2) |
| `BlockingCommandsSupported` | `null` | COMMAND INFO restricted |
| `LuaSupported` | `null` | COMMAND INFO restricted |
| `AutoClaimSupported` | `true` | Version fallback (8.4.0 ≥ 6.2) |
| `PersistenceGovernedByService` | `true` | Serverless profile |
| `ProbeError` | `null` | Probe succeeded |

---

## `RedisDurabilityGate.Evaluate(capabilities)`

**Zero issues.** Because:
- `PersistenceGovernedByService = true` → `MissingAof` and `ClusterNonAof` checks skipped
- `MaxMemoryPolicy = "noeviction"` → `Eviction` check passes
- `ProbeError = null` → `ProbeFailed` check passes

**Policy behavior:**
| Policy | Result |
|---|---|
| `Refuse` | Starts cleanly (no issues to throw on) |
| `Warn` | Starts cleanly (no warning logged) |
| `Off` | Starts silently (gate skipped) |

---

## Critical finding: StackExchange.Redis 2.8.16 `ConfigurationOptions.Parse("rediss://...")` is broken

The initial live probe attempt failed because the validation app used
`ConfigurationOptions.Parse("rediss://default:token@host:6379")`. In SE.Redis 2.8.16,
`Parse()` with a `rediss://` URL is **broken**:

| Property | After `Parse("rediss://...")` | Correct |
|---|---|---|
| `Ssl` | `False` | `True` |
| `SslHost` | Full URL string | Hostname only |
| `EndPoints` | `Unspecified/rediss://...:0` (malformed) | `host:port` |
| `User` | `null` | Username from URL |
| `Password` | Not set | Password from URL |
| `AbortOnConnectFail` | `True` | User's value |

Direct `new ConfigurationOptions { EndPoints = { host:port }, Ssl = true, User, Password }`
connects perfectly and the probe succeeds.

**Impact:** Anyone creating a StackExchange.Redis multiplexer from a `rediss://`
connection string via `ConfigurationOptions.Parse(url)` or
`ConnectionMultiplexer.ConnectAsync(url)` will hit this bug. The fix is to parse the
URL manually and construct `ConfigurationOptions` directly, or use `redis://` (non-TLS)
if the server supports it (Upstash requires TLS).

The RedisMQ engine code (`RedisStreamRouteEngine`) takes `IDatabase? redis` — not a
connection string — so it is not affected by this bug. Users pass in their own
`IDatabase` from a multiplexer they configure themselves.

---

## Provider host suffix matching

`top-hamster-104737.upstash.io` matches the existing `.upstash.io` suffix in
`RedisCapabilityClassifier.DetectProvider` → returns `"Upstash"`. No suffix-list changes
needed for Upstash.

---

## Existing test suite (green)

`tests/RedisMQ.Redis.Tests/RedisMQ.Redis.Tests.exe` (Release): **121 passed, 0 failed,
0 errors, 0 skipped.** Includes all 27 `CapabilityProfileTests` (pure classifier/gate
tests using `ScriptedRedis` fakes — no live Redis needed). Live-Redis integration
tests (`Probe_returns_profile_and_no_error_against_live_redis`,
`Engine_probes_capabilities_logs_profile_and_surfaces_health`) now run against the
local Docker `redis:7` container.

`tests/RedisMQ.Broker.Tests.exe`: 460 passed  
`tests/RedisMQ.Hosting.Tests.exe`: 16 passed  
`tests/RedisMQ.Management.Tests.exe`: 39 passed  
Build (Release): 0 warnings, 0 errors

---

## Perf canary (local Docker `redis:7`, 3 runs)

| Scenario | Run 1 | Run 2 | Run 3 | Threshold | Min margin |
|---|---|---|---|---|---|
| `combined` | 34,550/s, p99 1.07 ms | 34,386/s, p99 1.05 ms | 34,368/s, p99 1.03 ms | ≥5,000/s, ≤100 ms | ~6.9x rate |
| `throughput` (canary) | 16,741/s, p99 0.35 ms | 16,297/s, p99 0.34 ms | 16,227/s, p99 0.36 ms | ≥3,000/s, ≤25 ms | ~5.4x rate |
| `large` (1 MB) | p99 86.4 ms | p99 95.2 ms | p99 76.8 ms | ≤100 ms | within |

Reports: `artifacts/perf.json`, `artifacts/perf-run2.json`, `artifacts/perf-run3.json`

---

## Conclusion

Upstash classifies as **Serverless / experimental / PersistenceGovernedByService=true**,
with `maxmemory_policy: noeviction` (safe) and restricted CONFIG/COMMAND. The durability
gate reports zero issues under all policies. The live .NET probe works against Upstash
when `ConfigurationOptions` is constructed manually (not via `Parse("rediss://...")`).
No code changes are required — the existing classifier/gate already handles this profile
correctly per the design spec.
