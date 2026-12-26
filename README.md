# RedisMQ

[![Coverage](https://jonnidip.github.io/RedisMq/badge_linecoverage.svg)](https://jonnidip.github.io/RedisMq/)

RedisMQ is an AMQP 0-9-1 (RabbitMQ dialect) wire server whose message store is a
**Redis Streams write-ahead log** behind a synchronous, in-memory system of record.
Real RabbitMQ client libraries connect over TCP (optionally TLS), authenticate with
PLAIN, declare exchanges and queues, publish, consume with prefetch credits, settle
with ack/nack/reject, batch work in **AMQP transactions** (`tx.select`/`tx.commit`/
`tx.rollback`), and receive **honest publisher confirms** that only acknowledge
durability once every fan-out `XADD` has been accepted by Redis.

The core library (`RedisMQ.Broker`) has **zero external dependencies**; Redis and
StackExchange.Redis live only in the optional `RedisMQ.Redis` project. With no Redis
connection the broker still runs, memory-only, but makes no durability promise.

This is the **M4 part-1 / v1-completeness** milestone: durable message identity,
honest confirms, ack/requeue mirroring, dead-lettering, TTL and queue expiry,
per-vhost permissions with PBKDF2 password hashes, TLS with optional mutual TLS, and
AMQP transactions (`tx.select`/`tx.commit`/`tx.rollback`). Packaging
(`RedisMQ.Hosting`, container image) and the multi-client conformance gate have since
landed. What remains for a production v1 is listed in
[What's next](#whats-next).

---

## Table of Contents

1. [Quick Start](#quick-start)
2. [Durability Contract](#durability-contract)
3. [Observability](#observability)
4. [What RedisMQ Is (and Isn't)](#what-redismq-is-and-isnt)
5. [Architecture](#architecture)
6. [Project Layout](#project-layout)
7. [Running the Tests](#running-the-tests)
8. [Conformance Suite](#conformance-suite)
9. [API Reference](#api-reference)
10. [Protocol Implementation Notes](#protocol-implementation-notes)
11. [Accepted Limitations](#accepted-limitations)
12. [Performance](#performance)
13. [What's Next](#whats-next)
14. [CI](#ci)

---

## Quick Start

```bash
# Build everything
dotnet build RedisMQ.sln

# Run the .NET test suite (unit + conformance + Redis)
dotnet test RedisMQ.sln

# Run with Microsoft.Testing.Platform code coverage (Cobertura XML in TestResults/)
dotnet test RedisMQ.sln -- --coverage --coverage-output-format cobertura

# Generate the merged HTML report and coverage badges with ReportGenerator
dotnet tool restore
dotnet reportgenerator "-reports:TestResults/**/*.cobertura.xml" "-targetdir:coveragereport" "-reporttypes:Html;Badges;MarkdownSummaryGithub" "-title:RedisMQ Coverage" "-assemblyfilters:+RedisMQ.Broker;+RedisMQ.Hosting;+RedisMQ.Management;+RedisMQ.Redis" "-sourcedirs:src"
```

Code coverage is provided by `Microsoft.Testing.Extensions.CodeCoverage` (18.12.0,
compatible with the bundled Microsoft.Testing.Platform 2.5.x). Because the package is
referenced by each test project and MTP auto-registers its extensions, `--coverage`
works through the standard `dotnet test` command. Omitting `--coverage-output` produces
one GUID-named `.cobertura.xml` per test application under `TestResults/` (the folder
is gitignored), so the five suites do not overwrite each other. Use
`--results-directory-layout per-module` with a fixed `--coverage-output` filename if
you prefer a stable per-module path.

`dotnet-reportgenerator-globaltool` (5.6.4) is pinned in the local tool manifest
`dotnet-tools.json`; run `dotnet tool restore` once after checkout. ReportGenerator
merges the per-project Cobertura files, filters to the four production assemblies, and
writes `coveragereport/index.html` plus `badge_linecoverage.svg` (gitignored). CI
publishes that report to GitHub Pages on every push to `main`, and the badge above
links to the live report at <https://jonnidip.github.io/RedisMq/>.

> **Test runner note:** `dotnet test` uses the .NET 10 Microsoft.Testing.Platform (MTP)
> runner and works normally. A run that reports `Zero tests ran` with `Exit code: 5`
> means the test app rejected a command-line option (MTP exit 5 = invalid arguments).
> In particular, use `--diagnostic-file-prefix`, not `--diagnostic-file`. The direct
> xunit runner is available as a fallback:
>
> ```bash
> dotnet exec tests\RedisMQ.Broker.Tests\bin\Debug\net10.0\RedisMQ.Broker.Tests.dll
> dotnet exec tests\RedisMQ.Conformance\bin\Debug\net10.0\RedisMQ.Conformance.dll
> dotnet exec tests\RedisMQ.Redis.Tests\bin\Debug\net10.0\RedisMQ.Redis.Tests.dll
> dotnet exec tests\RedisMQ.Hosting.Tests\bin\Debug\net10.0\RedisMQ.Hosting.Tests.dll
> dotnet exec tests\RedisMQ.Management.Tests\bin\Debug\net10.0\RedisMQ.Management.Tests.dll
> ```

Expected results:

| Suite | Total | Failed | Warnings |
|-------|-------|--------|----------|
| `RedisMQ.Broker.Tests` | 518 | 0 | 0 |
| `RedisMQ.Conformance` | 22 | 0 | 0 |
| `RedisMQ.Redis.Tests` | 171 | 0 | 0 |
| `RedisMQ.Hosting.Tests` | 16 | 0 | 0 |
| `RedisMQ.Management.Tests` | 52 | 0 | 0 |
| `dotnet build RedisMQ.sln` | — | 0 | 0 |

Without a local Redis at `127.0.0.1:6379`, `RedisMQ.Redis.Tests` reports the 50
live-Redis tests as skipped (121 pass); CI requires all 171 to pass with zero skips.

### Run in Docker

```bash
# Build the image and run the memory-only broker
docker build -t redismq:dev .
docker run --rm -p 5672:5672 -p 8080:8080 redismq:dev

# Or run the broker plus Redis with durable confirms
docker compose up --build
```

See [docs/PACKAGING.md](docs/PACKAGING.md) for configuration, TLS and the container
details.

### Packages

RedisMQ ships as four packages:

- `RedisMQ.Broker` — the core broker with zero external dependencies
- `RedisMQ.Redis` — the Redis Streams write-ahead log
- `RedisMQ.Hosting` — `IConfiguration` binding, DI and hosted lifecycle (including the optional management listener)
- `RedisMQ.Management` — the optional, API-key-protected HTTP JSON management API

```bash
# The packages are built locally; nothing is published to nuget.org yet.
dotnet pack RedisMQ.sln -c Release -o artifacts
dotnet add package RedisMQ.Hosting --prerelease --source ./artifacts
```

### HTTP management API

`RedisMQ.Management` puts a small JSON surface in front of the live
`AmqpBrokerServer.Accounts` directory and `GetHealth()`. It is a separate package,
so the core broker gains no web dependency. Every request needs a bearer API key of
at least 16 characters; the default prefix binds loopback only.

```csharp
using RedisMQ.Management;

var managementOptions = new BrokerManagementOptions
{
    ApiKey = Environment.GetEnvironmentVariable("REDISMQ_MANAGEMENT_KEY")!,
    // Prefix = "http://127.0.0.1:15672/",   // root http(s) prefix; path must be /
    // MaxRequestBodyBytes = 65536,          // 1 .. 1_048_576
};
var management = new BrokerManagementServer(server, managementOptions);
await management.StartAsync();

// ... serve traffic and manage accounts ...

await management.DisposeAsync();
```

In a generic host, register it instead of wiring the lifecycle by hand. `RedisMQ.Hosting`
references the management package, and the listener starts only when this call is made:

```csharp
builder.Services.AddRedisMQBroker(builder.Configuration);
builder.Services.AddRedisMQManagement(builder.Configuration);
```

```json
{
  "RedisMQ": {
    "Management": {
      "Prefix": "http://127.0.0.1:15672/",
      "ApiKey": "replace-with-a-16+-character-key",
      "MaxRequestBodyBytes": 65536
    }
  }
}
```

```bash
export KEY=0123456789abcdef

# Health snapshot (live, ready, connection/channel counts, queues, engine)
curl -H "Authorization: Bearer $KEY" http://127.0.0.1:15672/v1/health

# Vhosts: list, add, remove (names travel in the body or query, never a path segment)
curl -H "Authorization: Bearer $KEY" http://127.0.0.1:15672/v1/vhosts
curl -X PUT -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
     -d '{"name":"team"}' http://127.0.0.1:15672/v1/vhosts
curl -X DELETE -H "Authorization: Bearer $KEY" \
     "http://127.0.0.1:15672/v1/vhosts?name=team"

# Users and permissions (responses never echo a password or hash)
curl -X PUT -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
     -d '{"name":"alice","password":"s3cret","permissions":[{"vhost":"team","configure":".*","write":".*","read":".*"}]}' \
     http://127.0.0.1:15672/v1/users
curl -H "Authorization: Bearer $KEY" http://127.0.0.1:15672/v1/users
```

| Method | Path | Result |
|--------|------|--------|
| `GET` | `/v1/health` | `200` health snapshot |
| `GET` | `/v1/vhosts` | `200` `{"vhosts":[...]}` |
| `PUT` | `/v1/vhosts` `{"name"}` | `201` added, `200` already present |
| `DELETE` | `/v1/vhosts?name=` | `204` removed, `404` absent, `409` not empty |
| `GET` | `/v1/users[?name=]` | `200` list or one user, `404` unknown |
| `PUT` | `/v1/users` `{"name","password"\|"passwordHash"?,"permissions"}` | `201` created, `200` replaced |
| `DELETE` | `/v1/users?name=` | `204` removed, `404` unknown |

Missing or wrong credentials get `401` with `WWW-Authenticate: Bearer`; invalid input
gets `400`, an oversized body `413`, and an unknown route `404`. Every `GET` route also
answers `HEAD` without a body. **Terminate TLS upstream** (a reverse proxy or an
`https://` prefix with an OS-bound certificate) and add network controls before
exposing the endpoint beyond loopback: the API key is the only application-level
guard. The prefix path must be `/`; a proxy may still present the API under a subpath
if it rewrites that subpath away.

### Minimal in-memory host

```csharp
using RedisMQ.Broker.Memory;
using RedisMQ.Broker.Server;
using RedisMQ.Broker.Transport;

var options = new BrokerServerOptions
{
    Port = 5672,                        // 0 = OS-assigned; -1 = no plaintext listener
    Vhosts = ["/"],
    // Permissions are default-deny. FullAccess is the explicit test/sample helper.
    Users = [BrokerUser.FullAccess("guest", "guest", "/")],
};

IReadOnlyList<IListenerTransport> listeners = BrokerListeners.Create(options);
var engine = new InMemoryEngine(options.Vhosts);
var server = new AmqpBrokerServer(options, engine, listeners);
await server.StartAsync();

// ... clients connect to localhost:5672 ...

await server.StopAsync();
foreach (var listener in listeners)
{
    if (listener is IAsyncDisposable disposable)
    {
        await disposable.DisposeAsync();
    }
}
```

Clients then connect exactly as they would to RabbitMQ:

```csharp
var factory = new ConnectionFactory { UserName = "guest", Password = "guest", VirtualHost = "/" };
await using var connection = await factory.CreateConnectionAsync(
    [new AmqpTcpEndpoint("localhost", 5672)]);
```

### Redis-backed host

`RedisStreamRouteEngine` wraps an `InMemoryEngine` and mirrors every mutation into
Redis Streams on a single background drainer, so the protocol thread never blocks on
Redis. Reads and credit gating stay in memory.

```csharp
using StackExchange.Redis;
using RedisMQ.Redis;

ConnectionMultiplexer redis = await ConnectionMultiplexer.ConnectAsync("localhost:6379");
var engine = new RedisStreamRouteEngine(
    redis.GetDatabase(), options.Vhosts,
    mirrorPolicy: new RedisMirrorPolicy
    {
        // Default: refuse a publish before it enters memory while disconnected.
        FailurePolicy = RedisFailurePolicy.FailFast,
    },
    capabilityOptions: new RedisCapabilityOptions
    {
        // Null auto-detects Standard/Managed/Serverless/Cluster at startup.
        Profile = null,
        // Refuse (default) throws on unsafe persistence/eviction; Warn logs; Off skips.
        DurabilityPolicy = RedisDurabilityPolicy.Refuse,
    });

// Startup probes Redis and fails fast on unsafe eviction, missing AOF, a
// self-managed cluster without AOF, or an unreachable backend. Pass
// enforceEvictionGate: false to opt out of the gate entirely.
var server = new AmqpBrokerServer(options, engine, BrokerListeners.Create(options));
```

The policy also bounds transient retries (`RetryCount`, `RetryDelay`) and controls
automatic topology recovery (`ResyncTopologyOnReconnect`, `ResyncInterval`). A
separate background reclaim sweep (`ReclaimInterval`, default 30 s, clamped
10 s–1 h) creates a per-queue consumer group (`redismq:<vhost>:<queue>`) and drains
idle pending entries
through `XREADGROUP` plus `XAUTOCLAIM` (or `XCLAIM` when the probe did not confirm
`XAUTOCLAIM`). Reclaimed entries are replayed only when their envelope id is missing
from memory's ready or in-flight state, so a sweep never duplicates live work.
Exclusive queues are removed when their owning connection tears down, and an
auto-delete queue is removed when its last consumer cancels; both deletions are
mirrored. The hosting package binds the same settings from `RedisMQ:Redis:*`; see
[PACKAGING.md](docs/PACKAGING.md#redis).

**Use a fresh Redis store.** There is no M1–M3 migration path: the current stream
and topology formats are the v1 format. See
[Resetting the Redis store](#resetting-the-redis-store).

### TLS host

TLS runs on its own listener beside plaintext, so a deployment can serve 5672 + 5671.
Certificate material is either a PFX or a PEM certificate plus a PEM key.

```csharp
options.Tls = new BrokerTlsOptions
{
    Enabled = true,
    Port = 5671,
    CertificatePath = "/etc/redismq/server.pfx",
    CertificatePassword = Environment.GetEnvironmentVariable("REDISMQ_TLS_PASSWORD"),
    MinTlsVersion = System.Security.Authentication.SslProtocols.Tls12,
    HandshakeTimeout = TimeSpan.FromSeconds(10),
    CertificateReloadInterval = TimeSpan.FromSeconds(10), // <= 0 disables polling
    // Mutual TLS:
    // ClientCertificateRequired = true,
    // ClientCertificateAuthorityPath = "/etc/redismq/client-ca.pem",
};
```

Certificate **file contents** rotate without a restart. The listener checks the
configured paths every `CertificateReloadInterval` (10 s by default; zero or negative
disables polling) and swaps the new material in atomically for new handshakes; in-flight
handshakes finish on the certificate they started with. Replace the PFX, or both PEM
files, atomically (write a temporary file and rename it over the live path) so a poller
never sees a half-written pair. An invalid replacement fails the reload and the previous
certificate keeps serving. For an immediate rotation, call the listener directly:

```csharp
listeners.OfType<TlsSocketListener>().Single().ReloadCertificate();
```

Paths, the PFX password, mTLS mode/CA path and `MinTlsVersion` are startup
configuration; changing any of them still needs a restart.

Clients must give the endpoint its own `SslOption` — `ConnectionFactory.Ssl` alone
does not upgrade explicit endpoints:

```csharp
var ssl = new SslOption { Enabled = true, ServerName = "broker.example" };
await using var connection = await factory.CreateConnectionAsync(
    [new AmqpTcpEndpoint("broker.example", 5671, ssl)]);
```

---

## Durability Contract

RedisMQ is deliberately explicit about what a confirm means.

| Engine | `basic.ack` means |
|--------|---------------------|
| `RedisStreamRouteEngine` (Redis reachable) | Every queue target of the publish accepted its `XADD`. For a fan-out to N queues, **all N** writes must succeed. |
| `RedisStreamRouteEngine`, Redis disconnected, `FailFast` (default) | The publish is refused **before it touches memory**; the confirm is `nack`. No consumer can see it. |
| `RedisStreamRouteEngine`, Redis disconnected, `BestEffort` | The message lands in memory and may be delivered, but the mirror write fails and the confirm is `nack`. |
| `RedisStreamRouteEngine`, transient Redis failure | Connection and timeout failures are retried (default 3 retries, exponential backoff capped at 1 s) before the publish is nacked. |
| `RedisStreamRouteEngine` with a full drainer queue | The publish is refused **before it touches memory**; the confirm is `nack`. |
| `InMemoryEngine`, or a Redis engine constructed with a null `IDatabase` | Nothing durable happened. Confirms are immediate acks because the engine makes no durability promise. |
| Any engine, receipt slower than `ConfirmTimeout` | `basic.nack`; the timed-out `XADD` may still land later. |

### Capability profiles and durability contract

At startup the Redis engine probes the backend (endpoint host, `INFO` server /
persistence / memory, `CLUSTER INFO`, `CONFIG GET`, `COMMAND INFO`) and classifies
it into one of four profiles. Every probe step is fault-tolerant: restricted
`CONFIG` leaves facts unknown instead of aborting startup, and a connection failure
leaves the affected facts unknown and becomes a sanitized `ProbeError` (it never
counts as `CONFIG` restricted).

| Profile | Detection | Durability contract | Status |
|---------|-----------|---------------------|--------|
| **Standard** | Self-managed standalone Redis/Valkey | Requires `maxmemory-policy noeviction` and AOF enabled (`appendonly yes`); `appendfsync everysec` gives a 1 s AOF acknowledgement window, `always` gives 0. Refuses by default if AOF is disabled or `appendfsync no`, because publisher confirms only prove `XADD` acceptance, not persistence. | Stable |
| **Managed** | ElastiCache, Memorystore, Azure Cache, Redis Cloud endpoint host, or `CONFIG` restricted | The cloud service owns persistence; `CONFIG` restrictions are tolerated and AOF checks are skipped. Eviction is still refused when `maxmemory-policy` is observable and unsafe. | Experimental (no vendor test account yet) |
| **Serverless** | Upstash-class endpoint | Service-governed persistence; the engine is non-blocking and Lua-free by construction. `ReclaimCommand` is `XAUTOCLAIM` only when confirmed by version ≥ 6.2 or `COMMAND INFO`, otherwise `XCLAIM`. | Experimental (no vendor test account yet) |
| **Cluster** | Cluster mode enabled / `CLUSTER INFO` state present | Every per-queue key is hash-tagged (`{mq:q:<vhost>:<queue>}`) and topology resync keys share `{mq:top:<vhost>}`, so commands stay in one slot; no Lua or cross-slot statements are used. Self-managed clusters refuse without AOF; cloud-provider or `CONFIG`-restricted clusters are service-governed. | Stable (self-managed and hosted) |

The startup durability gate evaluates probe failure, unsafe eviction
(`allkeys-*`/`volatile-*`), missing AOF in Standard, and non-AOF self-managed
Cluster. `DurabilityPolicy` defaults to `Refuse` (throws
`BrokerConfigurationException` listing each issue and remediation), `Warn` logs
`BrokerLogEvent.RedisDurabilityWarning` and starts, and `Off` (or
`enforceEvictionGate: false`) skips the gate. A successful probe logs
`BrokerLogEvent.RedisProfileDetected`; the detected profile and experimental flag
are exposed as `EngineHealth.Profile` / `ProfileExperimental` (both null when the
probe failed) and `RedisStreamRouteEngine.Capabilities`.

- Confirms are ordered per publish sequence and sent on the connection's single
  confirm loop. A mandatory-unroutable publish emits `basic.return` **before** its
  confirm.
- Confirmation mode is off by default. `confirm.select` enables it per channel;
  `confirm.select-ok` is the reply.
- `tx.commit-ok` means the engine accepted every buffered copy, matching the
  non-confirm publish contract: the Redis mirror's durability receipt is not awaited.
  Use publisher confirms when the client needs a durability answer. A channel is
  transactional or in confirm mode, never both.
- Acknowledgments, rejects and requeues are mirrored to Redis. The mirror applies
  **enqueue/mutate first, remove second**, so a crash between the two can duplicate
  a message on replay but never lose a live one.
- Replay collapses duplicate envelope ids (crash-window duplicates): the copy with
  the higher delivery count wins, and the stale stream entry is `XDEL`ed.
- Topology writes (declare, bind, unbind, delete) that fail or are dropped are
  rebuilt from memory after Redis returns. The engine snapshots exchanges, queues
  and bindings into a hash-tagged temp key and `RENAME`s it over the live topology
  stream, so a failed rebuild leaves the previous topology intact. Queue streams
  deleted during the outage are removed unless the queue was re-declared. Consumer
  registrations are ephemeral and are not mirrored to Redis.

What is **not** promised: exactly-once delivery. RedisMQ is at-least-once, and a
message replayed after a crash can arrive with `Redelivered=false` (see
[Accepted Limitations](#accepted-limitations)).

---

## Observability

The library publishes BCL diagnostics and leaves the HTTP surface and exporters to the
host. `BrokerDiagnostics` owns one `Meter` and one `ActivitySource`, both named
`RedisMQ.Broker`. Share one instance between the engine and the server so every
measurement carries the same `broker.instance` tag:

```csharp
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Memory;
using RedisMQ.Broker.Server;

var diagnostics = new BrokerDiagnostics();
var engine = new InMemoryEngine(["/"], diagnostics);
var server = new AmqpBrokerServer(options, engine, diagnostics: diagnostics);
await server.StartAsync();

BrokerHealth health = server.GetHealth();   // live, ready, detail, queues, engine
```

`GetHealth()` is synchronous and cheap enough for a scrape interval. It reports
connections/channels, per-queue ready/consumer/unacked counts, and (for Redis) mirror
depth, failures, drops, recovery state (`MirrorState`), whether a topology rebuild is
pending (`TopologyResyncPending`) and the last recovery time (`LastRecoveryUtc`), the
detected Redis profile (`Profile`, `ProfileExperimental`; null if probing failed), plus the last sanitized
error. `MirrorState` is one of `memory-only`, `disconnected`, `recovering`, `degraded`
or `healthy`. A Redis disconnect makes the broker **not ready** because new publishes
cannot honour the durability promise; a connected but degraded or resyncing mirror
stays ready because new publishes can still be mirrored.

Redis recovery emits `redismq.redis.publish.refused` (`reason=redis_unavailable`),
`redismq.redis.mirror.retries` (`kind`), `redismq.redis.topology.resyncs`
(`outcome=success|failure`), `redismq.redis.reclaim.entries` (`outcome=replayed|duplicate`)
and `redismq.redis.reclaim.failures` (`vhost`, `queue`), plus
`RedisTopologyResynced`, `RedisTopologyResyncFailed` and `RedisReclaimFailed` log
events. Startup emits `RedisProfileDetected` and, under `DurabilityPolicy=Warn`,
`RedisDurabilityWarning`.

The host owns `/metrics`, OTLP and log-shipping endpoints: subscribe a `MeterListener`
or OpenTelemetry exporter to `RedisMQ.Broker`, attach an `IBrokerLogSink`, and map
`GetHealth()` onto liveness/readiness probes. Prometheus requires dot-to-underscore
name conversion and careful label-cardinality limits, so RedisMQ ships no exporter;
the only HTTP surface is the optional management package's `/v1/*` JSON, not a metrics
or probe endpoint. Metric names use the `redismq.` prefix; never add a tag whose value
is unbounded (message ids, routing keys or error text belong in logs, not metrics).

See the [API reference](docs/API.md#diagnostics-and-observability) and the
[architecture notes](docs/ARCHITECTURE.md#diagnostics-and-observability) for the full
metric catalog, event ids and tracing rules.

---

## What RedisMQ Is (and Isn't)

### Is

- An **AMQP 0-9-1 wire server** that real RabbitMQ client libraries can connect to.
- A **connection + channel state machine** following RabbitMQ's
  `rabbit_channel`/`rabbit_reader` conventions, including per-channel flow pause.
- **Four exchange types**: `direct`, `fanout`, `topic` (`*` and `#` wildcards) and
  `headers` (`x-match` all/any), plus the default exchange.
- **Publisher confirms** with a bounded, ordered pipeline and honest nack on
  refusal, fault or timeout.
- **AMQP transactions** (`tx.select`/`tx.commit`/`tx.rollback`): buffered publishes
  and settlements, ordered commit, rollback restore and a 10,000-publish cap.
- **Redis Streams write-ahead log** with startup replay and topology persistence.
- **Dead-lettering** via `x-dead-letter-exchange` / `x-dead-letter-routing-key`,
  `x-death` headers, and `x-delivery-limit` overflow.
- **TTL**: per-message `expiration` and queue idle expiry (`x-expires`) driven by a
  shared reaper; `x-max-length` with `x-overflow` drop-oldest or reject-publish.
- **Per-vhost permissions** (configure/write/read regexes) that are **default-deny**,
  with plaintext or PBKDF2-SHA256 credentials.
- **Runtime account management**: a thread-safe `BrokerAccountStore` behind
  `AmqpBrokerServer.Accounts` adds, replaces and removes users, permissions and empty
  vhosts while the broker serves.
- **TLS** (`SslStream`) with PFX/PEM certificates and optional mutual TLS.
- **Redis capability profiles** (Standard, Managed, Serverless, Cluster): startup
  probing, health/log exposure, profile-aware durability gate, and a documented
  per-profile durability contract.
- **Operational limits and tuning**: validated `frame-max`/`channel-max` offers, a
  pre-AMQP handshake deadline, a connection cap with logged refusals, listen backlog
  and TCP `NoDelay`/`KeepAlive`, a configurable `MaxMessageSize`, and a
  `ConsumerTimeout` that closes a stalled consumer's channel with RabbitMQ's 406.
- Zero external runtime dependencies in the core library (`net10.0`).

### Isn't

- **Not a RabbitMQ replacement for clusters.** No quorum queues, no federation, no
  shovel, no management UI.
- **No exactly-once delivery.** Transactions batch publishes and settlements over a
  single channel; they do not add cross-channel or cross-connection atomicity.
- **No `basic.recover` with `requeue=false`** (hard `not_implemented`), no
  `channel.flow` hard-close behavior (flow pauses a channel in this version).
- **No management UI and no management methods on the AMQP wire.** Users, vhosts and
  permissions are managed in-process through `AmqpBrokerServer.Accounts`, or over the
  optional `RedisMQ.Management` HTTP JSON package; the AMQP wire carries no management
  methods.
- **No message persistence for `InMemoryEngine`** — durability requires
  `RedisStreamRouteEngine` and a Redis reachable at publish time.
- **Certificate paths and passwords are startup configuration.** Certificate file
  *contents* rotate without a restart, but changing the path, password, mTLS mode or
  protocol floor still needs one.

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│  RabbitMQ.Client 7.x (real client)  ──TCP/TLS──►  BrokerListeners        │
│  (or in-proc TransportPair in unit tests)          (plain + TLS)         │
└──────────────────────────────────────────────────────────────────────────┘
                                        │
                                        ▼
┌──────────────────────────────────────────────────────────────────────────┐
│  AmqpBrokerServer: one accept loop per listener + one shared reaper      │
│  ┌────────────────────────────────────────────────────────────────────┐  │
│  │  WireConnection (per connection)                                   │  │
│  │  • connection FSM + PLAIN auth + vhost-open permission check       │  │
│  │  • HeartbeatWatchdog, connection-wide write gate                   │  │
│  │  • single ordered confirm loop (bounded queue = pump backpressure) │  │
│  │                                                                    │  │
│  │  ChannelContext (per channel)                                      │  │
│  │  • channel FSM, flow pause, content assembler                      │  │
│  │  • prefetch credits, unacked ledger, settlements                   │  │
│  │  • configure/write/read permission checks                          │  │
│  │  • serialized writer chain                                         │  │
│  └──────────────────────────────┬─────────────────────────────────────┘  │
│                                 │ IRouteEngine (synchronous)              │
│                    ┌────────────┴─────────────┐                          │
│                    ▼                          ▼                          │
│          InMemoryEngine               RedisStreamRouteEngine             │
│          (system of record)           (wraps InMemoryEngine)             │
│          • topology + routing         • one background drainer           │
│          • ready buffers + pumps      • XADD / XDEL / topology log       │
│          • DLX / TTL / LastUsed       • startup replay + dedupe          │
│          • EnqueueReceipt             • returns honest receipts          │
│          • EngineDelta                • mirrors enqueue-first/remove-2nd │
└──────────────────────────────────────────────────────────────────────────┘
                                        │
                                        ▼
                               Redis Streams (optional)
                        {mq:top:<vhost>}  {mq:q:<vhost>:<queue>}
```

### Layers

| Layer | Namespace | Responsibility |
|-------|-----------|----------------|
| **Codec** | `RedisMQ.Broker.Codec` | BE primitives, field tables, frames, content headers, method codecs |
| **Protocol** | `RedisMQ.Broker.Protocol` | Method registry, content properties, wire types, error codes |
| **Transport** | `RedisMQ.Broker.Transport` | `TransportSide`/`TransportPair`, `SocketListener`, `TlsSocketListener`, `BrokerSocketOptions`, `BrokerListeners`, `BrokerCertificate` |
| **Server** | `RedisMQ.Broker.Server` | `AmqpBrokerServer`, `WireConnection`, `ChannelContext`, `PendingConfirm`, heartbeat, options, permissions, TLS options |
| **Management** | `RedisMQ.Management` | Optional API-key-protected HTTP JSON over the account store and health snapshot (BCL `HttpListener`, no web dependency) |
| **Memory** | `RedisMQ.Broker.Memory` | `InMemoryEngine`, queues/messages, `IRouteEngine`, receipts and deltas |
| **Redis** | `RedisMQ.Redis` | `RedisStreamRouteEngine`, `RedisKeys`, `WriteCommand`, stream codec (StackExchange.Redis) |

---

## Project Layout

```
RedisMQ.sln
├── src/
│   ├── RedisMQ.Broker/                     # core engine, zero external deps
│   │   ├── Codec/                          # frames, field tables, properties, methods
│   │   ├── Memory/
│   │   │   ├── InMemoryEngine.cs           # topology, routing, DLX/TTL, reaper, receipts
│   │   │   ├── InMemoryMessage.cs          # stored message + Expiration + DeliveryCount
│   │   │   ├── InMemoryQueue.cs            # ready buffer + pump + round-robin
│   │   │   ├── IQueueConsumer.cs
│   │   │   └── IRouteEngine.cs             # seam + EnqueueReceipt + EngineDelta
│   │   ├── Protocol/                       # method registry + AMQP constants
│   │   ├── Server/
│   │   │   ├── AmqpBrokerServer.cs         # multi-listener lifecycle + shared reaper
│   │   │   ├── BrokerServerOptions.cs      # options + BrokerUser/BrokerPermission
│   │   │   ├── BrokerPassword.cs           # PBKDF2-SHA256 hashing/verification
│   │   │   ├── BrokerPrincipal.cs          # compiled permission regexes
│   │   │   ├── BrokerTlsOptions.cs
│   │   │   ├── BrokerConfigurationException.cs
│   │   │   ├── ChannelContext.cs           # channel FSM, consume, confirms, permissions
│   │   │   ├── PendingConfirm.cs
│   │   │   ├── HeartbeatWatchdog.cs
│   │   │   ├── IChannelDeliveryHost.cs
│   │   │   └── WireConnection.cs           # connection FSM, auth, confirm loop
│   │   └── Transport/
│   │       ├── SocketListener.cs           # TCP listener + SocketBinder
│   │       ├── TlsSocketListener.cs        # SslStream listener
│   │       ├── BrokerCertificate.cs        # PFX/PEM loading + mTLS chain validation
│   │       ├── BrokerListeners.cs          # plaintext + TLS factory
│   │       └── TransportPair.cs
│   ├── RedisMQ.Hosting/                    # configuration binding + DI lifecycle
│   │   ├── RedisMqOptions.cs               # root RedisMQ section
│   │   ├── RedisEngineOptions.cs           # Redis engine settings
│   │   ├── RedisMqServiceCollectionExtensions.cs  # AddRedisMQBroker, AddRedisMQManagement
│   │   ├── BrokerServerHostedService.cs    # startup validation + stop/dispose
│   │   ├── BrokerManagementHostedService.cs # management listener start/stop
│   │   └── LoggerBrokerLogSink.cs          # broker logs -> ILogger
│   ├── RedisMQ.Management/                 # optional HTTP JSON management API
│   │   ├── BrokerManagementOptions.cs      # prefix, API key, body cap + validation
│   │   └── BrokerManagementServer.cs       # HttpListener lifecycle, auth, routes
│   └── RedisMQ.Redis/                      # StackExchange.Redis only here
│       ├── RedisStreamRouteEngine.cs       # write-ahead mirror + replay
│       ├── RedisKeys.cs                    # cluster-safe key layout
│       ├── StreamCodec.cs                  # AMQP-wire properties in stream fields
│       └── WriteCommand.cs
├── samples/
│   └── RedisMQ.Host/                       # container-ready host + /livez + /healthz
├── tests/
│   ├── RedisMQ.Broker.Tests/               # codec/FSM/engine/server/permissions/TLS
│   ├── RedisMQ.Conformance/                # RabbitMQ.Client 7.x over real sockets
│   ├── RedisMQ.Hosting.Tests/              # binding, DI lifecycle, log sink, Dockerfile
│   ├── RedisMQ.Management.Tests/           # options + real loopback HTTP endpoints
│   ├── RedisMQ.Redis.Tests/                # Redis mirror, replay, profiles, durability gate
│   └── clients/                            # Pika/Node/Java/Go suites + run.ps1
├── docs/                                   # architecture, protocol, API, packaging
├── .github/workflows/ci.yml
├── Dockerfile
├── docker-compose.yml
├── global.json
└── README.md
```

---

## Running the Tests

### Preferred (CI path)

```bash
dotnet build RedisMQ.sln
dotnet test RedisMQ.sln
```

`dotnet test` uses the .NET 10 MTP runner configured in `global.json`. If it reports
`Zero tests ran` / `Exit code: 5`, see the note in [Quick Start](#quick-start): the
test app rejected an option (exit 5 = invalid arguments), not a runner failure.

### Direct runner (fallback)

The test projects are xunit v3 executables. You can run a built DLL directly to bypass
the MTP client/server handshake - useful for fast, filtered runs or for isolating a
runner problem. Build first (`dotnet build RedisMQ.sln`), then:

```bash
# Unit tests (518 expected)
dotnet exec tests\RedisMQ.Broker.Tests\bin\Debug\net10.0\RedisMQ.Broker.Tests.dll

# Conformance suite (22 expected)
dotnet exec tests\RedisMQ.Conformance\bin\Debug\net10.0\RedisMQ.Conformance.dll

# Redis mirror/replay/profile tests (171 expected; needs Redis on localhost:6379)
dotnet exec tests\RedisMQ.Redis.Tests\bin\Debug\net10.0\RedisMQ.Redis.Tests.dll

# Hosting/configuration tests (16 expected)
dotnet exec tests\RedisMQ.Hosting.Tests\bin\Debug\net10.0\RedisMQ.Hosting.Tests.dll

# HTTP management tests (52 expected; real loopback HTTP)
dotnet exec tests\RedisMQ.Management.Tests\bin\Debug\net10.0\RedisMQ.Management.Tests.dll
```

### Multi-client conformance

The external-client gate starts its own memory-only broker and runs Pika, amqplib,
the RabbitMQ Java client and amqp091-go in turn:

```bash
# CI (pwsh); Windows PowerShell 5.1 works too
pwsh -File tests/clients/run.ps1 -Client all
```

### Filtered runs

```bash
dotnet exec tests\RedisMQ.Broker.Tests\bin\Debug\net10.0\RedisMQ.Broker.Tests.dll -class "RedisMQ.Broker.Tests.ConfirmPipelineTests"
dotnet exec tests\RedisMQ.Broker.Tests\bin\Debug\net10.0\RedisMQ.Broker.Tests.dll -method "Full.Qualified.Test.Name"
```

### Resetting the Redis store

Tests use unique vhosts per test, but local exploration benefits from a clean store.
Delete every RedisMQ key (`{mq:top:*}`, `{mq:q:*:*}`):

```bash
redis-cli --scan --pattern '{mq:*}' | xargs -r redis-cli DEL
```

Redis tests return early (skip) when Redis is unreachable; the broker and conformance
suites never need Redis.

---

## Conformance Suite

The conformance project (`tests/RedisMQ.Conformance`) uses **RabbitMQ.Client 7.2.2**
against a real socket to the in-process broker. It validates that RedisMQ speaks the
same dialect a real RabbitMQ broker does.

| File | What it covers |
|------|----------------|
| `TestBrokerHost.cs` | Harness: builds listeners through `BrokerListeners`, exposes `Port` and `TlsPort`, guest/guest with `BrokerUser.FullAccess` on `/` |
| `FlowTests.cs` | Connect/auth, declare/bind/publish/consume, content properties, QoS gating, nack redelivery, basic.get, round-robin, no-ack, queue expiry (9 tests) |
| `ErrorTests.cs` | Unknown exchange (404), redeclare mismatch (406), exclusive conflict (405), unknown queue (404), clean close (5 tests) |
| `WireFlowTests.cs` | `channel.flow` over raw `TcpClient`: pause/resume, no connection close (2 tests) |
| `TlsFlowTests.cs` | Server-auth TLS publish/consume, mutual TLS accept, mutual TLS refusal, certificate rotation without restart (4 tests) |

**Known client quirk:** RabbitMQ.Client 7.x decodes field-table longstr (`'S'`) header
values as `byte[]`, not `string`. RedisMQ emits `'S'` + longstr correctly; tests
round-trip the bytes back.

See [docs/CONFORMANCE.md](docs/CONFORMANCE.md) for scenario-level detail and the
broker/Redis suite coverage that complements conformance.

A second gate runs Pika, amqplib, the RabbitMQ Java client and amqp091-go over real
sockets; see [docs/CONFORMANCE.md](docs/CONFORMANCE.md#multi-client-conformance).

---

## API Reference

Full signatures live in [docs/API.md](docs/API.md). The essentials:

### Server configuration

```csharp
public sealed class BrokerServerOptions
{
    public int Port { get; set; }                       // 0 = ephemeral, -1 = no plaintext
    public string[] Vhosts { get; set; } = ["/"];
    public IReadOnlyList<BrokerUser> Users { get; set; } = [];
    public uint FrameMax { get; set; } = 131072;   // 4096..int.MaxValue
    public ushort ChannelMax { get; set; } = 2047; // 0 = no limit, <= 32767
    public ushort Heartbeat { get; set; } = 60;
    public TimeSpan HandshakeTimeout { get; set; } = TimeSpan.FromSeconds(10); // <= 0 disables
    public int MaxConnections { get; set; }        // 0 = unlimited
    public long MaxMessageSize { get; set; } = 134_217_728; // 1..512 MiB
    public TimeSpan ConsumerTimeout { get; set; } = TimeSpan.FromMinutes(30); // <= 0 disables
    public BrokerSocketOptions Socket { get; set; } = new();  // backlog, nodelay, keepalive
    public int ConfirmQueueCapacity { get; set; } = 4096;
    public TimeSpan ConfirmTimeout { get; set; } = TimeSpan.FromSeconds(5);
    public TimeSpan ReaperInterval { get; set; } = TimeSpan.FromSeconds(5); // <= 0 disables
    public BrokerTlsOptions? Tls { get; set; }
    public void Validate();
}
```

### Accounts and permissions

```csharp
public sealed record BrokerPermission(string Vhost, string Configure, string Write, string Read);

public sealed record BrokerUser(
    string Name,
    string? Password = null,
    string? PasswordHash = null,
    IReadOnlyList<BrokerPermission>? Permissions = null)
{
    public static BrokerUser FullAccess(string name, string password, params string[] vhosts);
}

public static class BrokerPassword
{
    public static string Hash(string password);          // pbkdf2-sha256 encoding
    public static bool Verify(string password, BrokerUser user);
}

public sealed class BrokerPrincipal
{
    public bool IsKnownVhost(string vhost);
    public bool CanConfigure(string vhost, string name);
    public bool CanWrite(string vhost, string name);
    public bool CanRead(string vhost, string name);
}
```

Permissions are **default-deny**: an empty/missing user permission list denies every
vhost, and a vhost the list does not mention cannot be opened at all. Empty regex
patterns match only the empty name (effectively deny); `.*` grants everything.

#### Runtime account management

`AmqpBrokerServer.Accounts` exposes the live directory, so users, vhosts and
permissions can change while the broker serves:

```csharp
public sealed class BrokerAccountStore
{
    public IReadOnlyList<string> Vhosts { get; }
    public IReadOnlyList<BrokerUser> Users { get; }

    public bool HasVhost(string vhost);
    public BrokerUser? FindUser(string name);

    public void SetUser(BrokerUser user);      // add or replace by name
    public bool RemoveUser(string name);

    public bool AddVhost(string vhost);        // false when already openable
    public bool RemoveVhost(string vhost);     // false when not openable
}

public sealed class AmqpBrokerServer
{
    public BrokerAccountStore Accounts { get; }
}
```

- Mutations apply to the **next authentication and `connection.open`**. A connection
  that already authenticated keeps the principal and vhost captured at login; remove
  or replace the account and the existing connection is not torn down.
- Every `SetUser` validates the startup rules (exactly one credential form,
  well-formed PBKDF2 hash, compilable permission regexes), and every vhost name —
  configured or added at runtime — must be non-empty, at most 249 UTF-8 bytes, and
  free of control characters and `{`/`}` (the Redis hash-tag delimiters). Invalid
  input throws `BrokerConfigurationException` and leaves the prior state untouched.
- `AddVhost` predeclares the default exchange and `amq.direct`; `RemoveVhost` is
  **empty-only**. It throws `InvalidOperationException` while the vhost still holds
  queues, bindings or user-declared exchanges, so a management call cannot silently
  discard data.
- `Users`, `Vhosts` and `FindUser` return defensive copies; the store is thread-safe
  and consulted by every `WireConnection`.
- This is a programmatic surface. There is no management UI and no AMQP management
  extension; an embedder can project the store through its own endpoint, or use the
  optional `RedisMQ.Management` package below.

### HTTP management API

`RedisMQ.Management` (optional package, BCL `HttpListener`, no web dependency) fronts
the account store and `GetHealth()`:

```csharp
public sealed class BrokerManagementOptions
{
    public const int MinApiKeyLength = 16;
    public const int MaxBodyLimit = 1_048_576;

    public string Prefix { get; set; } = "http://127.0.0.1:15672/";
    public string ApiKey { get; set; } = string.Empty;
    public int MaxRequestBodyBytes { get; set; } = 65536;
    public void Validate();
}

public sealed class BrokerManagementServer : IAsyncDisposable
{
    public BrokerManagementServer(AmqpBrokerServer broker, BrokerManagementOptions options);
    public string Prefix { get; }                     // normalized, trailing slash
    public Task StartAsync(CancellationToken cancellationToken = default);
    public Task StopAsync(CancellationToken cancellationToken = default);
}
```

| Method | Path | Body / query | Result |
|--------|------|--------------|--------|
| `GET` | `/v1/health` | — | `200` `BrokerHealth` JSON (camelCase) |
| `GET` | `/v1/vhosts` | — | `200` `{"vhosts":[...]}` |
| `PUT` | `/v1/vhosts` | `{"name"}` | `201` `{"name","added":true}`, `200` when already present |
| `DELETE` | `/v1/vhosts` | `?name=` | `204`; `404` absent; `409` vhost not empty |
| `GET` | `/v1/users` | optional `?name=` | `200` `{"users":[...]}` or one user; `404` unknown |
| `PUT` | `/v1/users` | `{"name","password"\|"passwordHash"?,"permissions"}` | `201` created, `200` replaced |
| `DELETE` | `/v1/users` | `?name=` | `204`; `404` unknown |

- Every request requires `Authorization: Bearer <api-key>`; the key must be at least
  16 characters and is compared as a SHA-256 digest in fixed time. A missing or wrong
  key is `401` with `WWW-Authenticate: Bearer` and touches no state.
- The default prefix is loopback-only. The listener does not terminate TLS: put an
  HTTPS reverse proxy in front of it before exposing it beyond loopback.
- Vhost names travel in the JSON body or the `name` query value, never a path segment,
  so a name containing `/` round-trips. Invalid input is `400`, an oversized body is
  `413` before parsing, and an unknown route is `404`; all errors are JSON without
  stack traces.
- User responses contain only `name` and `permissions`; `Password` and `PasswordHash`
  are never serialized. `PUT` uses the same validation as startup, so an invalid
  credential pair or permission regex is `400` and leaves the prior record untouched.
- `PUT /v1/users` is a full replace. Replacing an existing user may omit both credential
  forms to keep the stored credential, so changing permissions does not rotate the
  password; creating a user still requires exactly one credential form.
- Collections and mutations delegate to the thread-safe `BrokerAccountStore`: changes
  govern the next authentication and `connection.open`, not connections already in
  flight.

### TLS

```csharp
public sealed class BrokerTlsOptions
{
    public bool Enabled { get; set; }
    public int Port { get; set; } = 5671;
    public string? CertificatePath { get; set; }         // PFX, or PEM certificate
    public string? CertificateKeyPath { get; set; }      // PEM private key
    public string? CertificatePassword { get; set; }     // PFX password
    public bool ClientCertificateRequired { get; set; }
    public string? ClientCertificateAuthorityPath { get; set; }
    public SslProtocols MinTlsVersion { get; set; } = SslProtocols.Tls12;
    public TimeSpan HandshakeTimeout { get; set; } = TimeSpan.FromSeconds(10);
    public TimeSpan CertificateReloadInterval { get; set; } = TimeSpan.FromSeconds(10);
}
```

`BrokerListeners.Create(options)` returns the plaintext listener (when `Port >= 0`)
and the TLS listener (when `Tls.Enabled`); the caller disposes them. The TLS listener
reloads changed certificate files on its own; `ReloadCertificate()` forces it.

### Socket options

```csharp
public sealed class BrokerSocketOptions
{
    public int Backlog { get; set; } = 128;   // pending connects; must be >= 1
    public bool NoDelay { get; set; } = true; // Nagle off on accepted sockets
    public bool KeepAlive { get; set; }       // SO_KEEPALIVE; AMQP heartbeats usually suffice
}
```

Set them through `BrokerServerOptions.Socket`. Both listeners apply `NoDelay` and
`KeepAlive` to every accepted socket and pass `Backlog` to `Socket.Listen`.

### Engines

```csharp
public interface IRouteEngine
{
    ExchangeInfo? GetExchange(string vhost, string name);
    ExchangeInfo? DeclareExchange(ExchangeInfo exchange);
    QueueInfo?    GetQueue(string vhost, string name);
    QueueInfo?    DeclareQueue(QueueInfo queue);
    void          Bind(string vhost, string exchange, string queue, string routingKey,
                       FieldTable? arguments = null);
    void          Unbind(string vhost, string exchange, string queue, string routingKey);
    IReadOnlyList<string> RouteTo(ExchangeInfo exchange, in ContentProperties properties,
                                  string routingKey);
    EnqueueReceipt Enqueue(string vhost, string queue, ContentProperties properties,
                           byte[] body, string exchange, string routingKey);
    ConsumeRegisterOutcome RegisterConsumer(string vhost, string queue, IQueueConsumer consumer);
    void          UnregisterConsumer(string vhost, string queue, string consumerTag);
    EngineDelta   Requeue(string vhost, string queue, InMemoryMessage message);
    EngineDelta   Acknowledge(string vhost, string queue, InMemoryMessage message);
    EngineDelta   Reject(string vhost, string queue, InMemoryMessage message);
    EngineDelta   Reap(DateTimeOffset now);
    GetClaimOutcome TryClaimForGet(string vhost, string queue,
                                   out InMemoryMessage? message, out int remaining);
    void          Nudge(string vhost, string queue);
    void          ReconcileConnection(string connectionId);
    void          RegisterExclusiveQueueOwner(string vhost, string queue, string connectionId);
}
```

```csharp
public readonly record struct EnqueueReceipt(
    ulong EnvelopeId,
    ValueTask<bool> Durable,
    IReadOnlyList<ulong> DroppedEnvelopeIds);

public sealed record EngineDelta(
    IReadOnlyList<QueuedMessage> Enqueued,
    IReadOnlyList<QueuedMessageRef> Removed,
    IReadOnlyList<(string Vhost, string Name)> DeletedQueues);
```

### Queue arguments

`queue.declare` accepts:

| Argument | Meaning |
|----------|---------|
| `x-expires` | Queue idle expiry in milliseconds (deleted without dead-lettering) |
| `x-max-length` | Ready-message cap; the `x-overflow` strategy applies when it is reached |
| `x-overflow` | `drop-head` (default) evicts the oldest ready message; `reject-publish` refuses the new copy |
| `x-delivery-limit` | After N deliveries, the next requeue dead-letters the message |
| `x-dead-letter-exchange` | Dead-letter target (explicit `""` = default exchange) |
| `x-dead-letter-routing-key` | Overrides the routing key for dead-letter copies |

Unknown arguments keep the `not_implemented` verdict; invalid values are a soft
`precondition-failed` naming the argument.

---

## Protocol Implementation Notes

Full detail lives in [docs/PROTOCOL.md](docs/PROTOCOL.md).

- Protocol header `"AMQP\0\0\9\1"`, frame-end `0xCE`, minimum frame-max 4096.
- PLAIN only. Authentication verifies a plaintext password or PBKDF2-SHA256 hash in
  fixed time.
- `connection.open` on a vhost with no permission entry → **403 access-refused**
  (default-deny). A listed but deny-all vhost still opens.
- `channel.flow(active=false)` **pauses** the channel and answers
  `channel.flow-ok(active=false)`; the connection stays open. Flow resumes with
  `active=true`.
- Exchange types: `direct`, `fanout`, `topic`, `headers`.
- `basic.publish` assembles content, routes, enqueues, and — on a confirm-mode
  channel — emits exactly one ordered confirm outcome per publish.
- `tx.select` buffers publishes and settlements on the channel; `tx.commit` applies
  them in order and answers `tx.commit-ok`, while `tx.rollback` discards them. The
  buffer is capped at 10,000 publishes, and a failing commit copy is a soft 406
  `partial tx completion` after the remaining copies are attempted.
- A relative `expiration` property is converted to an absolute deadline at publish
  time and preserved across requeue; dead-letter copies clear it.
- Dead-letter copies reset `DeliveryCount` to 0 and carry `x-death`
  (`queue`, `reason`, `count`, `time`, `exchange`) plus `x-first-death-*`.

---

## Accepted Limitations

Documented and pinned by tests rather than hidden:

- **At-least-once, not exactly-once.** A crash between enqueue and remove may
  duplicate a message on replay; replay dedupes known crash-window duplicates but
  delivery can still repeat.
- **A disconnect can race the admission check.** `FailFast` tests the multiplexer's
  connection state before touching memory; Redis can drop between that check and the
  `XADD`, so the publish is nacked after it entered memory and may still be delivered.
- **A retried `XADD` can duplicate.** Retrying an ambiguous timeout can append the
  same message twice; replay collapses duplicates sharing an envelope id, but an ack
  that removes only the newer copy before a restart can leave the older one.
- **Outage-time acks and removes are not reconciled.** If an `XDEL` fails during an
  outage, the message can reappear on the next restart. Topology recovery rebuilds
  topology, not message streams.
- **Unacked replay is `Redelivered=false`.** Messages restored from Redis never had
  a delivery stamped in the stream, so a crash-recovered delivery looks new.
- **Confirm timeout may still land.** A `basic.nack` after `ConfirmTimeout` can be
  followed by the timed-out `XADD` reaching Redis, so a nacked publish may persist.
- **Settle/confirm mirroring can duplicate under pressure.** The mirror is
  best-effort by design; memory remains the system of record.
- **Partial fan-out on failure.** A publish to N queues can persist on some and
  fail on others; the confirm is `nack` when any receipt fails.
- **`x-death` copies that are unroutable are dropped silently.** There is no logging
  surface in v1.
- **The `x-death` loop guard is unconditional** for a matching (queue, reason): a
  message already dead-lettered from the same queue for the same reason is dropped
  rather than re-counted.
- **TLS certificate files rotate in place.** The listener polls the configured paths
  (10 s by default) and swaps new material atomically for new handshakes; a failed
  reload keeps the previous certificate serving. Changing paths, the password, mTLS
  mode/CA path or `MinTlsVersion` requires a restart.
- **No guest-loopback restriction.** RabbitMQ's implicit "guest may only connect
  from localhost" rule is not enforced; configure permissions instead.
- **Runtime account changes do not affect live connections.** An existing
  connection keeps the principal and vhost it authenticated with; removing a user or
  revoking a permission governs the next login, not traffic already in flight.
- **Vhost removal never cascades.** It is refused while queues, bindings or custom
  exchanges remain; there is no `if-empty` bypass or forced delete.
- **Durable/auto-delete/exclusive flags** are stored and replayed. Auto-delete queues
  are removed when their last consumer cancels and exclusive queues when their owning
  connection drops; neither is fsynced, and Redis persistence settings govern survival
  of the stream data. Reclaim sweeps recover entries whose envelope id is absent from
  memory; the in-memory ready/in-flight check is per process, so a second live engine
  sharing the same Redis streams must not consume the same queue.

---

## Performance

The Redis mirror is pipelined: the single drainer reads a bounded batch, issues the
Redis writes back-to-back without awaiting each one, then resolves confirms, health and
metrics in publish order. Deltas, removals and queue deletion stay barriers, so per-queue
ordering and failure isolation are unchanged.

The v1 envelope is gated by a real-client benchmark against a real Redis: 500 concurrent
connections, 1,000 consumers and 1,000 queues live while at least 5,000 confirmed
publishes/s (1 KB bodies) are sustained, with p99 first delivery under 20 ms, zero publish
failures and zero mirror drop/failure deltas. On the shared four-vCPU CI runner the
combined envelope keeps its 5,000/s and zero-failure contract but gates p99 at 100 ms,
the single-queue canary at 3,000/s and p99 25 ms, and the 1 MB scenario at p99 100 ms;
the dedicated-host target remains p99 20 ms. The benchmark project uses server GC so
the tail measures the broker, not the collector.

```bash
docker run --rm -p 6379:6379 redis:7
dotnet run -c Release --project benchmarks/RedisMQ.Benchmarks -- --scenario all --out artifacts/perf.json
```

CI runs the same command against a Redis 7 service. See
[docs/PERFORMANCE.md](docs/PERFORMANCE.md) for the scenarios, JSON report and the
recorded baseline.

---

## What's Next

M4 part 1 completes the functional v1 surface, and packaging plus the multi-client
conformance gate have since landed. AMQP transactions followed as the v1.1 protocol
addition, the connection/channel tuning set (handshake timeout, connection cap, socket
options, message-size and consumer-timeout limits) closed the operational limits, and
spec §5.5 Redis capability profiles now probe the backend, expose capabilities through
health, and enforce the per-profile durability contract above. The v1 surface is
complete.

Managed and Serverless profiles ship **experimental** pending validation against real
cloud-provider accounts; the remaining work is that validation rather than protocol
coverage.

---

## CI

`.github/workflows/ci.yml` runs on `ubuntu-latest` with the .NET 10.0.x SDK: the
`dotnet test` job, then a four-client conformance matrix (Pika, amqplib, RabbitMQ Java
client, amqp091-go), then the pack/container job. Both `test` and `perf` run against a
`redis:7` service, so Redis-dependent tests do not skip in CI; the test job also
reruns `RedisMQ.Redis.Tests` and fails if any test reports skipped. The test run also
collects MTP code coverage (Cobertura XML), generates a merged ReportGenerator HTML
report with badges, and uploads both as artifacts; on `main`, a follow-up
`coverage-pages` job publishes the report to GitHub Pages. The `perf` job runs the
envelope gate and uploads `artifacts/perf.json`. See
[docs/DEVELOPMENT.md](docs/DEVELOPMENT.md) for local setup and reset commands.
