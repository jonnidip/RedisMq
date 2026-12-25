# RedisMQ Handoff — Redis Capability Profiles (2026-12-17)

## Current state

- **Branch:** `main`, synced with `origin/main`.
- **Code state:** `4d2d645` (`fix: harden Redis capability probe edge cases`).
- **CI:** all jobs green on `main`; the `perf` job's `throughput` canary needed a
  rerun on `4d2d645` and again on the docs-only `113df38` (other 7 jobs passed; see
  Next steps §2).
- **Spec §5.5 Redis capability profiles are implemented** and considered complete for
  self-managed Standard / Cluster. Managed and Serverless profiles are intentionally
  **experimental** pending validation against real cloud-provider accounts.

Commits added for this work:

| Commit | Summary |
|---|---|
| `12f6524` | Probe capability profiles (`RedisCapabilityProfiles`, `RedisCapabilityProbe`) |
| `2e2f7a5` | Profile-aware durability gate and engine health wiring |
| `95dd13d` | Hosting binding for `Profile` and `DurabilityPolicy` |
| `60e6c6f` | README/API/architecture/packaging/performance documentation |
| `4d2d645` | Review fixes: probe/config edge cases, startup ordering, scripted-Redis tests |

## What was implemented

### Probe and classification

- Startup probe in `RedisStreamRouteEngine` before replay and before the drainer task
  starts. Uses endpoint host, `INFO server/memory/persistence/cluster`, `CLUSTER INFO`,
  `CONFIG GET` (`maxmemory-policy`, `appendonly`, `appendfsync`), and `COMMAND INFO`
  (`BLPOP`, `EVAL`, `XAUTOCLAIM`).
- Provider hints: Upstash, ElastiCache, Memorystore, Azure Cache, Redis Cloud.
- Precedence: explicit `RedisCapabilityOptions.Profile` override → Cluster → Serverless
  (Upstash) → Managed (cloud provider or `CONFIG` restricted) → Standard.
- Managed and Serverless (and any profile on a recognized cloud provider) are marked
  experimental.
- `ConfigAccessible` is `true` only when `CONFIG` succeeds, `false` on a server-side
  refusal, and `null` when a connection failure makes it unknown. A connection failure
  is recorded as a sanitized `ProbeError` and never treated as `CONFIG` restricted.
- `RedisCapabilities` exposes version, cluster state, AOF facts, `AofAckWindow` (`0` for
  `always`, `1s` for `everysec`, `null` otherwise), `ReclaimCommand` (`XAUTOCLAIM` only
  when confirmed by version ≥ 6.2 or `COMMAND INFO`, otherwise `XCLAIM`),
  `UsesBlockingCommands=false`, `UsesLua=false`, and `PersistenceGovernedByService`.

### Durability gate and exposure

- `RedisDurabilityGate.Evaluate` reports: `ProbeFailed`, `Eviction` (any non-
  `noeviction` policy), `MissingAof` (Standard without AOF or `appendfsync no`), and
  `ClusterNonAof` (non-service-governed Cluster without AOF). Service-governed includes
  cloud-provider clusters and `CONFIG`-restricted clusters.
- `RedisCapabilityOptions.DurabilityPolicy`: `Refuse` (default, throws
  `BrokerConfigurationException` listing all issues and remediation), `Warn` (logs
  `BrokerLogEvent.RedisDurabilityWarning` and starts), `Off` (silent). Legacy
  `enforceEvictionGate: false` maps to `Off` and remains a full opt-out.
- `RedisStreamRouteEngine.Capabilities` exposes the full probe record.
  `EngineHealth.Profile` / `ProfileExperimental` expose the lowercase profile and flag
  through `/v1/health`; both are null for memory-only engines or failed probes.
- A successful probe logs `RedisProfileDetected` at Information; a failed probe emits no
  detection log.
- Hosting binds `RedisMQ:Redis:Profile` and `RedisMQ:Redis:DurabilityPolicy` and passes
  them into the engine.

### Tests and docs

- `tests/RedisMQ.Redis.Tests/CapabilityProfileTests.cs`: 27 profile/gate/engine tests,
  including deterministic probe fallbacks using `ScriptedRedis.cs` (`DispatchProxy`
  fake `IDatabase` / `IConnectionMultiplexer`), so probe behavior is tested without a
  live Redis.
- Live-Redis engine tests opt out of the gate or use Managed override where they are
  exercising unrelated behavior; CI's `redis:7` service runs them for real.
- Benchmarks use `DurabilityPolicy = Warn` so the stock CI Redis (AOF disabled) does
  not fail the perf host startup.
- Docs updated: `README.md`, `docs/ARCHITECTURE.md`, `docs/API.md`,
  `docs/PACKAGING.md`, `docs/DEVELOPMENT.md`, `docs/PERFORMANCE.md`,
  `docs/CONFORMANCE.md`, `docs/index.md`, plus `docs/superpowers/specs/` and
  `docs/superpowers/plans/2026-12-17-redis-capability-profiles*.md`.

## Verification baseline

Run from the repository root on Windows PowerShell:

```powershell
dotnet build RedisMQ.sln -c Release --nologo
.\tests\RedisMQ.Broker.Tests\bin\Release\net10.0\RedisMQ.Broker.Tests.exe
.\tests\RedisMQ.Conformance\bin\Release\net10.0\RedisMQ.Conformance.exe
.\tests\RedisMQ.Redis.Tests\bin\Release\net10.0\RedisMQ.Redis.Tests.exe
.\tests\RedisMQ.Hosting.Tests\bin\Release\net10.0\RedisMQ.Hosting.Tests.exe
.\tests\RedisMQ.Management.Tests\bin\Release\net10.0\RedisMQ.Management.Tests.exe
```

Expected results as of 2026-12-25:

| Suite | Result |
|---|---|
| Build (Debug/Release) | 0 warnings, 0 errors |
| `RedisMQ.Broker.Tests` | 485 passed |
| `RedisMQ.Conformance` | 22 passed |
| `RedisMQ.Redis.Tests` | 150 (100 passed + 50 skipped without Redis on `127.0.0.1:6379`; CI runs all 150 against `redis:7` and fails if any skip) |
| `RedisMQ.Hosting.Tests` | 16 passed |
| `RedisMQ.Management.Tests` | 39 passed |

Useful filtered run:

```powershell
.\tests\RedisMQ.Redis.Tests\bin\Release\net10.0\RedisMQ.Redis.Tests.exe -class RedisMQ.Redis.Tests.CapabilityProfileTests
```

## Next steps

### 1. Validate Managed and Serverless profiles against real providers

This is the only known product-validation gap. Do not mark them stable without real probe
evidence.

**Upstash (Serverless) — validated 2026-12-19.** See `docs/UPSTASH_VALIDATION.md` for the
full capture. Summary:

- Database `top-hamster-104737` (region `eu-central-1`), Redis 8.4.0 standalone.
- Live .NET probe (`RedisCapabilityProbe.Probe(db)`) runs successfully against Upstash
  over TLS/6379 — TCP/6379 is **not blocked** from this environment.
- `INFO server/memory/persistence/cluster`: `redis_version:8.4.0`, `redis_mode:standalone`,
  `maxmemory_policy:noeviction`, `cluster_enabled:0`.
- `CONFIG GET` returns empty arrays (server-restricted but not an error); probe falls back
  to `INFO memory` for `maxmemory_policy`. `COMMAND INFO` returns errors (restricted);
  probe leaves command facts null and uses version fallback (`8.4.0 ≥ 6.2` → XAUTOCLAIM).
- Host `*.upstash.io` → `DetectProvider` = "Upstash" → `Profile=Serverless`,
  `Experimental=true`, `Provider="Upstash"`, `PersistenceGovernedByService=true`,
  `ReclaimCommand="XAUTOCLAIM"`.
- `RedisDurabilityGate.Evaluate` reports **zero issues** under all policies
  (service-governed persistence skips AOF checks; `noeviction` skips eviction).

**Root cause of earlier probe failure:** `ConfigurationOptions.Parse("rediss://...")` is
broken in StackExchange.Redis 2.8.16 — it does not set `Ssl = true` for `rediss://` URLs,
mangles `SslHost` (stores the full URL string), and creates malformed `EndPoints`
(`...:0`). Direct `new ConfigurationOptions { EndPoints = { host:port }, Ssl = true, ... }`
connects perfectly. This affects anyone creating a multiplexer from a `rediss://`
connection string via `Parse(url)` or `ConnectAsync(url)`.

- Still to exercise: ElastiCache / ElastiCache Serverless (Managed / Cluster), Google
  Cloud Memorystore (Managed), Azure Cache for Redis / Azure Managed Redis (Managed),
  Redis Cloud (Managed / Cluster).
- For each, capture:
  - Actual `INFO server/memory/persistence/cluster`, `CLUSTER INFO`, `CONFIG GET`, and
    `COMMAND INFO` behavior (especially `NOPERM` / restricted admin commands).
  - Resulting `Capabilities.Profile`, `Experimental`, `ConfigAccessible`,
    `PersistenceGovernedByService`, `AofAckWindow`, `ReclaimCommand`, and `ProbeError`.
  - `RedisProfileDetected` log output, `/v1/health` profile fields, and gate behavior for
    observable unsafe eviction vs. restricted `CONFIG`.
- Add or adjust provider host suffix matching if real endpoints use additional domains
  (current suffix list is in `RedisCapabilityClassifier.DetectProvider`).
- Only after validation: update the experimental status in `README.md`, `docs/API.md`,
  `docs/ARCHITECTURE.md`, `docs/PACKAGING.md`, and the design spec; add regression tests
  for any provider-specific discovery.

### 2. Stabilize the shared-runner perf canary (recurring)

The `throughput` canary failed at 2,941/s against the 3,000/s threshold on the first
CI attempt for `4d2d645`, passed on its rerun, then failed again at 2,990/s on the
docs-only commit `113df38` (everything else green, including `combined` at 8,168/s and
the large 1 MB scenario). No hot-path code changed in this work (only startup probing
and benchmark options).

**Local validation with Docker `redis:7` (2026-12-18):** all three scenarios PASS with
wide margins across three consecutive runs against a local `redis:7` container
(RDB snapshots disabled):

| Scenario | Run 1 | Run 2 | Run 3 | Threshold | Min margin |
|---|---|---|---|---|---|
| `combined` | 34,550/s, p99 1.07 ms | 34,386/s, p99 1.05 ms | 34,368/s, p99 1.03 ms | ≥5,000/s, ≤100 ms | ~6.9x rate |
| `throughput` (canary) | 16,741/s, p99 0.35 ms | 16,297/s, p99 0.34 ms | 16,227/s, p99 0.36 ms | ≥3,000/s, ≤25 ms | ~5.4x rate |
| `large` (1 MB) | p99 86.4 ms | p99 95.2 ms | p99 76.8 ms | ≤100 ms | within |

Reports: `artifacts/perf.json`, `artifacts/perf-run2.json`, `artifacts/perf-run3.json`.
The canary is stable locally at ~16,200-16,700/s (~5.4x the 3,000/s threshold) — the
shared-runner flakiness is attributable to four-vCPU scheduling noise, not broker code.

- Treat the shared-runner 3,000/s canary as noisy; rerun the `perf` job to confirm
  sign-off, and collect several `artifacts/perf.json` reports before changing code.
- The documented shared-runner ceiling is around 4,000/s with scheduling noise. A
  threshold recalibration (or a dedicated runner) is warranted if this keeps blocking
  otherwise-green runs.

### 3. Follow-up capability work (when product scope requires it)

- `ReclaimCommand` (`XAUTOCLAIM` vs `XCLAIM`) is now consumed by the consumer-group
  reclaim sweep, which runs at startup and every `ReclaimInterval`. Probing still
  happens once at engine construction: if Redis fails over or the deployment changes
  shape at runtime, the engine does not re-probe; a restart is required to update
  `Capabilities` / health profile (`ProbedAtUtc` records when the snapshot was taken).
  A live re-probe remains a follow-up if dynamic topology changes become a requirement.
- The plan file checkboxes were not updated after execution; update them if maintaining
  the SDD plan as a tracking artifact.

## Files a follow-up agent should read first

- `src/RedisMQ.Redis/RedisCapabilityProfiles.cs`
- `src/RedisMQ.Redis/RedisCapabilityProbe.cs`
- `src/RedisMQ.Redis/RedisDurabilityGate.cs`
- `src/RedisMQ.Redis/RedisStreamRouteEngine.cs`
- `src/RedisMQ.Hosting/RedisEngineOptions.cs`
- `src/RedisMQ.Hosting/RedisMqServiceCollectionExtensions.cs`
- `src/RedisMQ.Broker/Diagnostics/BrokerHealth.cs`
- `src/RedisMQ.Broker/Diagnostics/BrokerLog.cs`
- `tests/RedisMQ.Redis.Tests/CapabilityProfileTests.cs`
- `tests/RedisMQ.Redis.Tests/ScriptedRedis.cs`
- `docs/superpowers/specs/2026-12-17-redis-capability-profiles-design.md`

## Constraints to preserve

- No new `PackageReference` in `src/RedisMQ.Broker`; `RedisMQ.Broker` must stay free of
  StackExchange/Redis types.
- `StackExchange.Redis` belongs only in `src/RedisMQ.Redis`.
- `src/RedisMQ.Management` references only `RedisMQ.Broker` + BCL.
- `enforceEvictionGate: false` must remain a complete durability-gate opt-out.
- Keep `RedisMQ:Redis:Profile` / `DurabilityPolicy` binding behavior and existing config
  defaults intact.
- Locally, `dotnet test` can hit MTP runner quirks; direct test executables are the
  reliable fallback. Without Redis at `127.0.0.1:6379`, live-Redis tests report as
  skipped via `SkipException` (not silent passes); CI runs them against `redis:7` and
  fails if the Redis suite reports skips. Use a Redis container for full local coverage.
- Update documented test counts from actual runs whenever tests are added or removed.
