# Redis Capability Profiles Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement spec §5.5 Redis capability profiles: probe and classify Redis at startup, expose capabilities in engine/health, apply a profile-aware durability gate (Refuse/Warn/Off), wire options through Hosting, and document the per-profile durability contract.

**Architecture:** New probe/classifier/gate types live in `RedisMQ.Redis` (which already owns StackExchange.Redis); the core Broker gains only two appended log event ids and two optional `EngineHealth` init properties. `RedisStreamRouteEngine` probes once in its constructor, logs the detected profile, enforces the gate before replay, and surfaces capabilities. No wire behavior, key layout, or Broker dependencies change.

**Tech Stack:** C# / .NET 10, StackExchange.Redis 2.8.16, xUnit v3 on Microsoft.Testing.Platform, no new package references.

**Spec:** `docs/superpowers/specs/2026-12-17-redis-capability-profiles-design.md` (itself implements `docs/superpowers/specs/2026-10-30-redismq-amqp-broker-design.md` §5.5).

## Global Constraints

- No new `PackageReference` in `src/RedisMQ.Broker`; no wire protocol changes.
- `RedisMQ.Broker` stays free of Redis types; `EngineHealth` additions are primitive init properties.
- New `BrokerLogEvent` values are appended after `ConnectionRefused`.
- Existing defaults remain: `enforceEvictionGate = true` now enforces the full gate (`DurabilityPolicy=Refuse`); `enforceEvictionGate = false` remains a full opt-out (`Off`).
- Mandatory Redis integration tests skip gracefully when 127.0.0.1:6379 is unavailable; pure classifier/gate tests never need Redis.
- Run shell commands in PowerShell; update test counts in README/DEVELOPMENT/index from real runs in Task 4.

## Review Focus

- A cloud-managed Redis that denies `CONFIG` — must classify as Managed (experimental), leave config-dependent facts null, and not fail startup for the missing CONFIG.
- A self-managed Standard Redis with AOF disabled — must refuse by default with a clear message, warn under `Warn`, and stay silent under `Off`.
- A cloud/provider cluster that denies CONFIG — must not misclassify or spuriously refuse; cluster precedence, service-governed persistence.
- `enforceEvictionGate:false` on unreachable Redis — must still start (existing Hosting test) with no connection-error refusal.
- Serverless profile — `ReclaimCommand` must be `XAUTOCLAIM` only when confirmed (>=6.2 or command present), else `XCLAIM`; engine invariants `UsesLua=false`, `UsesBlockingCommands=false`.

---

### Task 1: Capability model, classifier, and probe

**Files:**
- Create: `src/RedisMQ.Redis/RedisCapabilityProfiles.cs`
- Create: `src/RedisMQ.Redis/RedisCapabilityProbe.cs`
- Test: `tests/RedisMQ.Redis.Tests/CapabilityProfileTests.cs`

**Interfaces:**
- Consumes: nothing.
- Produces:
  - `public enum RedisDeploymentProfile { Standard, Managed, Serverless, Cluster }`
  - `public enum RedisDurabilityPolicy { Refuse, Warn, Off }`
  - `public enum RedisDurabilityIssueKind { ProbeFailed, Eviction, MissingAof, ClusterNonAof }`
  - `public sealed record RedisDurabilityIssue(RedisDurabilityIssueKind Kind, string Detail)`
  - `public sealed record RedisCapabilityOptions { RedisDeploymentProfile? Profile; RedisDurabilityPolicy DurabilityPolicy = Refuse }`
  - `public sealed record RedisCapabilities` exposing `Profile`, `Experimental`, `Provider`, `RedisVersion`, `VersionAtLeast7` (bool?), `ClusterEnabled`, `ClusterState`, `ConfigAccessible`, `MaxMemoryPolicy`, `AofEnabled` (bool?), `AofFsync`, `AofAckWindow` (TimeSpan?), `BlockingCommandsSupported` (bool?), `LuaSupported` (bool?), `AutoClaimSupported` (bool?), `ProbeError`, computed `ReclaimCommand`, `UsesBlockingCommands`, `UsesLua`, `PersistenceGovernedByService`.
  - `public static class RedisCapabilityProbe { public static RedisCapabilities Probe(IDatabase redis, RedisDeploymentProfile? profileOverride = null); }`
  - `internal sealed record RedisProbeFacts` and `internal static class RedisCapabilityClassifier` with `Classify(RedisProbeFacts facts, RedisDeploymentProfile? profileOverride = null)`, `IsUnsafeEvictionPolicy(string? policy)`, `ParseVersion(string? version)` + `TryParseInfo`.

- [ ] **Step 1: Write failing tests** in `CapabilityProfileTests.cs`
  - Standard self-managed Redis 7.4.12, standalone, config accessible, noeviction, AOF enabled (`everysec`), blocking supported: `Profile=Standard`, `Experimental=false`, `VersionAtLeast7=true`, `AofAckWindow=1s`, `ReclaimCommand="XAUTOCLAIM"`, `UsesLua=false`, `UsesBlockingCommands=false`, `PersistenceGovernedByService=false`.
  - ElastiCache host `my.cache.amazonaws.com`: `Profile=Managed`, `Experimental=true`, `Provider="ElastiCache"`, `PersistenceGovernedByService=true`; CONFIG inaccessible still Managed and null facts do not throw.
  - Upstash host `eu1.upstash.io` with version 6.2: `Profile=Serverless`, `Experimental=true`, `Provider="Upstash"`, `ReclaimCommand="XAUTOCLAIM"`; version 6.0 or command unknown -> `XCLAIM`.
  - Cluster facts (`ClusterEnabled=true`, state `ok`) with self-managed host: `Profile=Cluster`, `Experimental=false`, `PersistenceGovernedByService=false`; cluster on managed host keeps `Provider` and experimental.
  - CONFIG inaccessible on unknown host: `Profile=Managed`, `Experimental=true`.
  - Explicit override beats detection.
  - `IsUnsafeEvictionPolicy`: `allkeys-lru`/`volatile-ttl` true; `noeviction`/null false.
  - `ParseVersion` handles `7.4.12`, `7.2.4-rc1`, invalid null; `TryParseInfo` reads `# Server\r\nredis_version:7.4.12\r\n` and ignores comments/blank lines.
  - Integration (skip if no Redis): `RedisCapabilityProbe.Probe(db)` returns non-null profile, `ProbeError == null`, and `ConfigAccessible` true when `CONFIG GET` works.

- [ ] **Step 2: Run tests and watch fail** (`CapabilityProfileTests` direct runner or filtered exe) — compile failure/not defined is expected.

- [ ] **Step 3: Implement the model, classifier, and probe**
  - `Probe` reads endpoint host from `redis.Multiplexer.GetEndPoints()` (DnsEndPoint/IPEndPoint); PING for reachability; runs INFO server/cluster/memory/persistence, CLUSTER INFO, CONFIG GETs, COMMAND INFO BLPOP/EVAL/XAUTOCLAIM; catches server errors per step and connection errors into `ProbeError` (sanitized, no credentials).
  - Provider/domain map and precedence exactly per design spec.
  - `AofAckWindow`: enabled+always => Zero; enabled+everysec => 1s; otherwise null. `AofFsync` from CONFIG appendfsync; `AofEnabled` from INFO persistence or CONFIG appendonly.
  - `RedisCapabilityClassifier.Classify` is pure and used by `Probe`.

- [ ] **Step 4: Build and run Redis suite**; all pure tests pass (integration skips locally if Redis absent).

- [ ] **Step 5: Commit** `feat: probe Redis capability profiles`

---

### Task 2: Profile-aware durability gate, engine wiring, and health

**Files:**
- Create: `src/RedisMQ.Redis/RedisDurabilityGate.cs`
- Modify: `src/RedisMQ.Broker/Diagnostics/BrokerLog.cs` (append `RedisProfileDetected`, `RedisDurabilityWarning`)
- Modify: `src/RedisMQ.Broker/Diagnostics/BrokerHealth.cs` (`EngineHealth.Profile`, `EngineHealth.ProfileExperimental` init props)
- Modify: `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` (constructor optional `RedisCapabilityOptions? capabilityOptions = null`, probe, log, gate, `Capabilities` property, health fields, remove old `CheckEvictionPolicy`)
- Test: `tests/RedisMQ.Redis.Tests/CapabilityProfileTests.cs` (gate/enforcement tests), existing Redis tests where default gate now checks AOF.

**Interfaces:**
- Consumes: Task 1 types/probe.
- Produces:
  - `public static class RedisDurabilityGate { public static IReadOnlyList<RedisDurabilityIssue> Evaluate(RedisCapabilities capabilities); internal static void Enforce(RedisCapabilities capabilities, RedisDurabilityPolicy policy, BrokerDiagnostics diagnostics); }`
  - `RedisStreamRouteEngine.Capabilities` (`RedisCapabilities?`)
  - `RedisStreamRouteEngine(..., RedisMirrorPolicy? mirrorPolicy = null, RedisCapabilityOptions? capabilityOptions = null)`
  - `EngineHealth.Profile` / `ProfileExperimental`.

- [ ] **Step 1: Write failing tests**
  - Pure `RedisDurabilityGate.Evaluate`: ProbeError -> `ProbeFailed`; allkeys-lru/volatile-ttl -> `Eviction`; noeviction -> none; Standard AOF false or fsync `no` -> `MissingAof`; Managed/Serverless/hosted provider with AOF false -> no AOF issue; self-managed Cluster AOF false/fsync no -> `ClusterNonAof`; hosted Cluster AOF false -> none.
  - `Enforce` with Refuse throws `BrokerConfigurationException` whose message mentions profile and fixes; Warn writes a `RedisDurabilityWarning` log entry (capture via `IBrokerLogSink`); Off writes nothing and does not throw; clean capabilities log nothing.
  - Engine integration (skip if no Redis): `Capabilities` non-null, `GetEngineHealth().Profile` matches `Capabilities.Profile` lowercase and `ProfileExperimental` matches; memory-only engine (null db) has `Capabilities == null` and null health profile.
  - Existing Redis integration tests that used the default `enforceEvictionGate:true` against local AOF-off Redis get explicit `enforceEvictionGate:false` (or `Managed` profile only in the eviction-gate test so it exercises eviction without needing AOF); add `Capabilities` assertions where helpful.

- [ ] **Step 2: Run tests and watch new gate/engine tests fail.**

- [ ] **Step 3: Implement**
  - `RedisDurabilityGate.Enforce`: Off success; Refuse throws `BrokerConfigurationException` listing issue details; Warn logs `BrokerLogEvent.RedisDurabilityWarning` at Warning with `profile`, `issues` data.
  - Engine ctor: probe when redis != null; log `RedisProfileDetected` (Information) with `profile`, `experimental`, `provider`; effective policy = `!enforceEvictionGate ? Off : (capabilityOptions?.DurabilityPolicy ?? Refuse)`; `Enforce` before replay inside existing try/catch cleanup; keep drainer/cleanup order.
  - `GetEngineHealth` sets `Profile`/`ProfileExperimental`.
  - Update `Eviction_gate_refuses_unsafe_policy` to pass `capabilityOptions: new() { Profile = RedisDeploymentProfile.Managed }` for its noeviction success path (keeps testing eviction while skipping AOF on local CI Redis), and opt out remaining default-true tests with `enforceEvictionGate: false`.
  - Update any benchmark Host? BenchmarkHost already passes `enforceEvictionGate: true`; switch its engine to `capabilityOptions: new() { DurabilityPolicy = RedisDurabilityPolicy.Warn }` to avoid failing perf CI with AOF off (unless we confirm Redis AOF; keep Warn).

- [ ] **Step 4: Build + run Broker/Redis/Hosting/Benchmark compile; run Redis suite green.**

- [ ] **Step 5: Commit** `feat: gate Redis startup on capability and durability checks`

---

### Task 3: Hosting binding and management health exposure

**Files:**
- Modify: `src/RedisMQ.Hosting/RedisEngineOptions.cs` (`Profile` nullable enum default null, `DurabilityPolicy` default Refuse)
- Modify: `src/RedisMQ.Hosting/RedisMqServiceCollectionExtensions.cs` (pass `RedisCapabilityOptions`; existing `EnforceEvictionGate=false` maps to Off)
- Test: `tests/RedisMQ.Hosting.Tests/ConfigurationBindingTests.cs`
- Check: `tests/RedisMQ.Management.Tests` (health JSON still passes; new fields serialize automatically)

**Interfaces:**
- Consumes: Task 1 `RedisCapabilityOptions`, `RedisDurabilityPolicy`, `RedisDeploymentProfile`; Task 2 engine ctor.
- Produces: Hosting options keys `Redis:Profile`, `Redis:DurabilityPolicy`.

- [ ] **Step 1: Add failing binding assertions**: `RedisMQ:Redis:Profile=Serverless`, `RedisMQ:Redis:DurabilityPolicy=Warn` bind; defaults `Profile==null`, `DurabilityPolicy==Refuse`; config with `EnforceEvictionGate=false` still binds false (engine mapping covered in Task 2 by inspecting/creating? add a DI test asserting `IRouteEngine` created with unreachable Redis and EnforceEvictionGate=false starts, already existing HostingLifecycle test).
- [ ] **Step 2: Run Hosting suite, watch fail.**
- [ ] **Step 3: Implement options + CreateEngine mapping.**
- [ ] **Step 4: Run Hosting + Management tests green.**
- [ ] **Step 5: Commit** `feat: bind Redis profile and durability policy in hosting`

---

### Task 4: Docs and counts

**Files:**
- Modify: `README.md` (durability contract table per profile, engine snippet note on gate/profile, roadmap closes profiles)
- Modify: `docs/ARCHITECTURE.md` (capability profile section + gate + health)
- Modify: `docs/API.md` (new Redis types, ctor option, EngineHealth fields, gate behavior)
- Modify: `docs/PACKAGING.md` (Redis keys table incl. Profile/DurabilityPolicy, startup behavior updated to AOF gate with default refuse + opt-outs)
- Modify: `docs/DEVELOPMENT.md`, `docs/index.md` (milestone status, test counts from real run)
- Ensure: no stale "profiles remaining" text.

- [ ] **Step 1: Write docs**
- [ ] **Step 2: Full Release build + all suites + client matrix (or at least dotnet test) and update counts from actual output**
- [ ] **Step 3: Commit** `docs: document Redis capability profiles and durability contract`

---

### Task 5: Final verification and push

- [ ] Release build 0 warnings/errors; run Broker, Conformance, Redis, Hosting, Management suites; run client matrix if feasible.
- [ ] Fresh-context review against design spec; fix any real blocker/major with RED->GREEN tests.
- [ ] Update ledger, push to `origin/main` (user requested no confirmations), watch CI all jobs, report.
