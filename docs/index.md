# RedisMQ Documentation

| Document | Description |
|----------|-------------|
| [`README.md`](../README.md) | Project overview, quick start, durability contract, architecture summary |
| [`ARCHITECTURE.md`](ARCHITECTURE.md) | Internal architecture, layers, lifecycle, confirms, transactions, durability mirroring, DLX/TTL, permissions, TLS |
| [`PROTOCOL.md`](PROTOCOL.md) | AMQP 0-9-1 wire dialect, method set, queue arguments, confirms, transactions, error codes, deviations |
| [`CONFORMANCE.md`](CONFORMANCE.md) | C# and multi-client (Pika, amqplib, Java, Go) conformance guide and complementary coverage |
| [`API.md`](API.md) | API reference for `RedisMQ.Broker`, `RedisMQ.Redis` and `RedisMQ.Management` |
| [`PERFORMANCE.md`](PERFORMANCE.md) | Benchmark scenarios, the v1 envelope gate, JSON report and measured baseline |
| [`DEVELOPMENT.md`](DEVELOPMENT.md) | Build/test workflow, Redis reset, SDD task flow, conventions, remaining work |
| [`HANDOFF.md`](HANDOFF.md) | Current Redis capability-profile handoff, verification baseline, and next steps |

## Repository layout

```
RedisMQ.sln
src/RedisMQ.Broker/          # core engine (zero external deps, net10.0)
src/RedisMQ.Redis/           # Redis Streams write-ahead engine (StackExchange.Redis)
src/RedisMQ.Hosting/         # IConfiguration binding, DI and hosted lifecycle
src/RedisMQ.Management/      # optional API-key-protected HTTP JSON management API
tests/RedisMQ.Broker.Tests/  # codec/FSM/engine/server/permission/TLS tests (518)
tests/RedisMQ.Conformance/   # RabbitMQ.Client 7.x conformance over sockets (22)
tests/RedisMQ.Redis.Tests/   # Redis mirror/replay/profile/dedupe/reclaim tests (171)
tests/RedisMQ.Hosting.Tests/ # configuration binding, DI lifecycle, Dockerfile sync (16)
tests/RedisMQ.Management.Tests/ # options + real loopback HTTP endpoints (52)
benchmarks/RedisMQ.Benchmarks/ # real-client performance gate and JSON report
.github/workflows/ci.yml     # ubuntu-latest, dotnet 10.0.x
```

## Test status (committed state)

| Suite | Total | Failed | Warnings | Runner |
|-------|-------|--------|----------|--------|
| `RedisMQ.Broker.Tests` | 518 | 0 | 0 | `dotnet test` |
| `RedisMQ.Conformance` | 22 | 0 | 0 | `dotnet test` |
| `RedisMQ.Redis.Tests` | 171 | 0 | 0 | `dotnet test` (50 skipped without Redis; CI requires none) |
| `RedisMQ.Hosting.Tests` | 16 | 0 | 0 | `dotnet test` |
| `RedisMQ.Management.Tests` | 52 | 0 | 0 | `dotnet test` |
| `dotnet build RedisMQ.sln` | — | — | 0 | — |

> `dotnet test` uses the .NET 10 MTP runner. `Exit code: 5` / `Zero tests ran` means an
> unrecognized command-line option (MTP exit 5 = invalid arguments), not a broken
> runner; see `docs/DEVELOPMENT.md`. The direct xunit runner remains a fallback.

## Milestone status

| Milestone | Scope | Status |
|-----------|-------|--------|
| M0 | AMQP wire shell, in-memory engine, connection/channel FSMs, publish/consume/get/recover | Complete |
| M1 | Redis Streams write-ahead engine, startup replay | Complete |
| M2 | Durable topology, publisher confirms, ordered pipeline | Complete |
| M3 | Direct/fanout/topic/headers exchanges, flow pause, `x-max-length`, connection reconcile | Complete |
| M4 | Durable identity/receipts, ack/requeue mirroring, DLX/TTL/queue expiry, permissions + PBKDF2, TLS | **Part 1 complete (v1 functional surface)** |
| v1.1 | AMQP transactions: buffered publishes and settlements, ordered commit, rollback, 10,000-publish cap | Complete |
| post-v1.1 | Channel-max negotiation/enforcement; runtime `BrokerAccountStore` for users, vhosts and permissions; optional HTTP management package | Complete |

### What M4 part 1 delivered

- `EnqueueReceipt` per publish target: confirms only ack after every fan-out `XADD`
  is accepted.
- One ordered confirm loop per connection with bounded backpressure.
- `EngineDelta` mirroring for ack/reject/requeue/DLX/expiry, enqueue-first remove-second,
  crash-window dedupe on replay.
- `x-expires`, `x-max-length`, `x-overflow`, `x-delivery-limit`, `x-dead-letter-exchange`,
  `x-dead-letter-routing-key`, `x-death` headers.
- Relative `expiration` converted to absolute deadlines; shared reaper.
- Default-deny configure/write/read permissions, PBKDF2-SHA256 accounts,
  `BrokerUser.FullAccess` for tests/samples.
- TLS listener (PFX/PEM) with optional mutual TLS, multi-listener server, listener
  factory.

## What remains for production v1

- Connection/channel tuning has landed: handshake deadline, connection cap, socket
  options, configurable message-size and consumer-acknowledgement limits.
- Redis capability profiles (spec §5.5) have landed: startup probing classifies
  Standard/Managed/Serverless/Cluster, capabilities surface through engine health and
  logs, and the profile-aware durability gate enforces eviction and AOF rules.
  Managed and Serverless remain **experimental** pending validation against real
  cloud-provider accounts.
- Performance: the pipelined Redis mirror and the v1 envelope gate have landed; see
  [`PERFORMANCE.md`](PERFORMANCE.md).

## SDD artifacts

The Superpowers SDD process artifacts live under `.superpowers/sdd/` (gitignored;
written for reviewer packs). The current milestone is
`.superpowers/sdd/2026-11-02-redismq-m4-v1-completeness/`:

- `progress.md` — rulings + task log (source of truth for decisions)
- `task-{N}-brief.md` — per-task requirements
- `task-{N}-report.md` — per-task completion report
- `task-{N}-tests.log` — test execution logs

Design and plan documents are committed under `docs/superpowers/specs/` and
`docs/superpowers/plans/`:

- `2026-11-02-redismq-m4-v1-completeness-design.md`
- `2026-11-02-redismq-m4-v1-completeness.md`
- `2026-12-17-redis-capability-profiles-design.md`
- `2026-12-17-redis-capability-profiles.md`
- plus the M0–M3 design/plan pairs.
