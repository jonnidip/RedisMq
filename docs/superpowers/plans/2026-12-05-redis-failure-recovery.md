# Redis Failure Recovery Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make Redis outages explicit and recoverable: fail-fast publish admission, bounded transient retries, automatic topology resync, and recovery state in health.

**Architecture:** The existing single drainer gains a bounded retry loop and an ordered `ResyncTopology` command. A lightweight scheduler enqueues that command when a topology mutation has failed and Redis is connected. The drainer rebuilds each vhost's topology stream atomically from an in-memory snapshot. The protocol path only gains one advisory connection check.

**Tech Stack:** C# / .NET 10, StackExchange.Redis 2.8, Redis Streams, xUnit v3, Microsoft.Testing.Platform.

**Spec:** `docs/superpowers/specs/2026-12-05-redis-failure-recovery-design.md`

## Global Constraints

- `RedisMQ.Broker` must stay free of external package references.
- Keep the v1 envelope: 500 connections, 1,000 consumers/queues, >=5,000 confirmed publishes/s at 1 KB, zero failures/drops/unconsumed.
- p99 <=20 ms remains the dedicated-host target; do not change the calibrated shared-runner CI thresholds.
- Every Redis write stays on the single drainer; the protocol thread never awaits Redis.
- `FailFast` is the default; `BestEffort` must preserve today's memory-first behaviour exactly.
- At-least-once only: no exactly-once, no full message reconciliation.
- Redis keys stay cluster-safe: hash-tagged, no cross-slot commands.
- Public types and members get XML docs; follow the existing `sealed record` / `init` option style.
- Tests that need Redis skip cleanly when `127.0.0.1:6379` is unavailable, matching existing tests.

## Review Focus

1. A Redis disconnect between the admission check and `XADD` can nack a message that entered memory; the best-effort test in Task 2 pins that window.
2. A queue deleted while a resync snapshot is being built must not reappear; Task 5's deleted-queue-stream test pins convergence.
3. A failed or crashed topology rebuild must leave the live topology intact and retry; Task 5's resync-failure test pins the dirty flag and error.
4. Retrying an ambiguous `XADD` timeout can duplicate a stream entry; Task 3 documents the at-least-once outcome and the existing replay dedupe is the mitigation.
5. `IsConnected` can flap or be stale; Task 2's gate test plus Task 3's retry tests pin the fallback path.

---

### Task 1: Mirror policy and hosting options

**Files:**
- Create: `src/RedisMQ.Redis/RedisMirrorPolicy.cs`
- Modify: `src/RedisMQ.Hosting/RedisEngineOptions.cs`
- Modify: `src/RedisMQ.Hosting/RedisMqServiceCollectionExtensions.cs:80-100`
- Test: `tests/RedisMQ.Hosting.Tests/ConfigurationBindingTests.cs`

**Interfaces:**
- Produces: `public enum RedisFailurePolicy { FailFast, BestEffort }`
- Produces: `public sealed record RedisMirrorPolicy` with `FailurePolicy`, `RetryCount`, `RetryDelay`, `ResyncTopologyOnReconnect`, `ResyncInterval`.
- Produces: matching `RedisEngineOptions` properties so configuration binds.

- [ ] **Step 1: Write the failing binding test**

Add these keys to `Build()` in `ConfigurationBindingTests`:

```csharp
["RedisMQ:Redis:FailurePolicy"] = "BestEffort",
["RedisMQ:Redis:MirrorRetryCount"] = "2",
["RedisMQ:Redis:MirrorRetryDelay"] = "00:00:00.250",
["RedisMQ:Redis:ResyncTopologyOnReconnect"] = "false",
["RedisMQ:Redis:TopologyResyncInterval"] = "00:00:05",
```

Add to `Configuration_binds_redis_engine_options` (and `using RedisMQ.Redis;`):

```csharp
Assert.Equal(RedisFailurePolicy.BestEffort, redis.FailurePolicy);
Assert.Equal(2, redis.MirrorRetryCount);
Assert.Equal(TimeSpan.FromMilliseconds(250), redis.MirrorRetryDelay);
Assert.False(redis.ResyncTopologyOnReconnect);
Assert.Equal(TimeSpan.FromSeconds(5), redis.TopologyResyncInterval);
```

- [ ] **Step 2: Run the test to verify it fails**

Run:

```powershell
dotnet build tests\RedisMQ.Hosting.Tests\RedisMQ.Hosting.Tests.csproj -c Release
dotnet exec tests\RedisMQ.Hosting.Tests\bin\Release\net10.0\RedisMQ.Hosting.Tests.dll -method "RedisMQ.Hosting.Tests.ConfigurationBindingTests.Configuration_binds_redis_engine_options"
```

Expected: build fails with `CS0117` because `RedisFailurePolicy` and the new properties do not exist.

- [ ] **Step 3: Implement the policy and options**

Create `RedisMirrorPolicy.cs` with exactly:

```csharp
namespace RedisMQ.Redis;

/// <summary>What a publish does when the Redis backend is not connected.</summary>
public enum RedisFailurePolicy
{
    /// <summary>Refuse before the message enters memory; the confirm is a nack.</summary>
    FailFast,

    /// <summary>Land in memory, attempt the mirror, and nack on failure. The message
    /// may still be delivered.</summary>
    BestEffort,
}

/// <summary>Admission, retry and topology-recovery settings for the Redis mirror.</summary>
public sealed record RedisMirrorPolicy
{
    /// <summary>Publish behaviour while the multiplexer is disconnected.</summary>
    public RedisFailurePolicy FailurePolicy { get; init; } = RedisFailurePolicy.FailFast;

    /// <summary>Transient retries after the first attempt, clamped to 0..5.</summary>
    public int RetryCount { get; init; } = 3;

    /// <summary>Base delay for exponential retry, clamped to 0..1 s.</summary>
    public TimeSpan RetryDelay { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Rebuild topology streams after a topology write failure.</summary>
    public bool ResyncTopologyOnReconnect { get; init; } = true;

    /// <summary>How often the recovery scheduler checks for pending work, clamped
    /// to 100 ms..1 min.</summary>
    public TimeSpan ResyncInterval { get; init; } = TimeSpan.FromSeconds(1);
}
```

Add the same five properties to `RedisEngineOptions` with the same defaults and XML summaries.

In `CreateEngine`, pass a policy as the new last constructor argument:

```csharp
new RedisMirrorPolicy
{
    FailurePolicy = options.Redis.FailurePolicy,
    RetryCount = options.Redis.MirrorRetryCount,
    RetryDelay = options.Redis.MirrorRetryDelay,
    ResyncTopologyOnReconnect = options.Redis.ResyncTopologyOnReconnect,
    ResyncInterval = options.Redis.TopologyResyncInterval,
}
```

The engine constructor parameter is added in Task 2; to keep this task compiling, add the optional `RedisMirrorPolicy? mirrorPolicy = null` parameter to `RedisStreamRouteEngine` now and store it in a `private readonly RedisMirrorPolicy _mirrorPolicy;` field in the new partial file from Task 5. For this task, just assign `_mirrorPolicy = mirrorPolicy ?? new RedisMirrorPolicy();` in the constructor; Task 5 adds normalization.

- [ ] **Step 4: Run the tests to verify they pass**

Run:

```powershell
dotnet build tests\RedisMQ.Hosting.Tests\RedisMQ.Hosting.Tests.csproj -c Release
dotnet exec tests\RedisMQ.Hosting.Tests\bin\Release\net10.0\RedisMQ.Hosting.Tests.dll
```

Expected: 12 passed, 0 failed.

- [ ] **Step 5: Commit**

```powershell
git add src\RedisMQ.Redis\RedisMirrorPolicy.cs src\RedisMQ.Hosting\RedisEngineOptions.cs src\RedisMQ.Hosting\RedisMqServiceCollectionExtensions.cs src\RedisMQ.Redis\RedisStreamRouteEngine.cs tests\RedisMQ.Hosting.Tests\ConfigurationBindingTests.cs
git commit -m "feat(redis): add mirror failure policy options"
```

---

### Task 2: Fail-fast publish admission

**Files:**
- Modify: `src/RedisMQ.Broker/Diagnostics/BrokerDiagnostics.cs:88-97`
- Modify: `src/RedisMQ.Redis/RedisStreamRouteEngine.cs:258-280`
- Test: `tests/RedisMQ.Redis.Tests/ObservabilityRedisTests.cs`

**Interfaces:**
- Consumes: `RedisMirrorPolicy.FailurePolicy` from Task 1.
- Produces: `internal Func<bool>? IsConnectedForTest { get; set; }` on the engine.
- Produces: `redismq.redis.publish.refused` counter tagged `reason`.

- [ ] **Step 1: Write the failing tests**

Add to `ObservabilityRedisTests`:

```csharp
[Fact]
public async Task FailFast_refuses_publish_before_memory_when_redis_is_disconnected()
{
    IDatabase? db = TryConnectRedis();
    if (db is null) return;

    using var diag = new BrokerDiagnostics("gate1");
    using var meter = new RedisMeterCollector();
    string vhost = $"/gate-{Guid.NewGuid():N}";
    await using var engine = new RedisStreamRouteEngine(
        db, [vhost], replayOnStart: false, drainerCapacity: 16,
        enforceEvictionGate: false, diagnostics: diag);
    engine.DeclareQueue(new QueueInfo(vhost, "q"));
    engine.IsConnectedForTest = () => false;

    EnqueueReceipt refused = engine.Enqueue(vhost, "q", new ContentProperties(), [1], "", "q");

    Assert.Equal(0UL, refused.EnvelopeId);
    Assert.False(await refused.Durable);
    Assert.Equal(GetClaimOutcome.Empty, engine.TryClaimForGet(vhost, "q", out _, out _));
    Assert.Equal(1, meter.For("redismq.redis.publish.refused").Count(
        r => r.Tags["broker.instance"] is "gate1"
             && (string?)r.Tags["reason"] == "redis_unavailable"));
}

[Fact]
public async Task BestEffort_lands_the_message_in_memory_when_redis_is_disconnected()
{
    IDatabase? db = TryConnectRedis();
    if (db is null) return;

    string vhost = $"/gate-best-{Guid.NewGuid():N}";
    await using var engine = new RedisStreamRouteEngine(
        db, [vhost], replayOnStart: false, drainerCapacity: 16,
        enforceEvictionGate: false,
        mirrorPolicy: new RedisMirrorPolicy
        {
            FailurePolicy = RedisFailurePolicy.BestEffort,
            RetryCount = 0,
        });
    engine.DeclareQueue(new QueueInfo(vhost, "q"));
    engine.IsConnectedForTest = () => false;
    engine.WriteOverrideForTest = _ => throw new InvalidOperationException("redis down");

    EnqueueReceipt receipt = engine.Enqueue(vhost, "q", new ContentProperties(), [1], "", "q");

    Assert.NotEqual(0UL, receipt.EnvelopeId);
    Assert.False(await receipt.Durable);
    Assert.Equal(GetClaimOutcome.Claimed, engine.TryClaimForGet(vhost, "q", out InMemoryMessage? claimed, out _));
    Assert.Equal([1], claimed!.Body);
}

[Fact]
public async Task Memory_only_engine_does_not_apply_the_gate()
{
    await using var engine = new RedisStreamRouteEngine(null!, ["/"], replayOnStart: false);

    EnqueueReceipt receipt = engine.Enqueue("/", "q", new ContentProperties(), [1], "", "q");

    Assert.NotEqual(0UL, receipt.EnvelopeId);
    Assert.True(await receipt.Durable);
}
```

- [ ] **Step 2: Run the tests to verify they fail**

```powershell
dotnet build tests\RedisMQ.Redis.Tests\RedisMQ.Redis.Tests.csproj -c Release
dotnet exec tests\RedisMQ.Redis.Tests\bin\Release\net10.0\RedisMQ.Redis.Tests.dll -class "RedisMQ.Redis.Tests.ObservabilityRedisTests"
```

Expected: build fails because `IsConnectedForTest` does not exist.

- [ ] **Step 3: Implement the gate**

In `BrokerDiagnostics`, add next to `RedisDrainerSaturated`:

```csharp
RedisPublishRefused = CreateCounter(
    "redismq.redis.publish.refused", "{publish}",
    "Publishes refused because the Redis backend is unavailable.");
```

and the internal property:

```csharp
internal Counter<long> RedisPublishRefused { get; }
```

In `RedisStreamRouteEngine`, add:

```csharp
private Func<bool>? _isConnectedForTest;

/// <summary>Test seam: overrides the multiplexer's connection state.</summary>
internal Func<bool>? IsConnectedForTest
{
    get => Volatile.Read(ref _isConnectedForTest);
    set => Volatile.Write(ref _isConnectedForTest, value);
}

private bool IsRedisConnected =>
    IsConnectedForTest?.Invoke() ?? _redis?.Multiplexer.IsConnected ?? false;
```

In `Enqueue`, after the `_channel is null` memory-only return and before the drainer-slot wait:

```csharp
if (_mirrorPolicy.FailurePolicy == RedisFailurePolicy.FailFast && !IsRedisConnected)
{
    _diagnostics.Count(
        _diagnostics.RedisPublishRefused,
        new TagList { { "reason", "redis_unavailable" } });
    return new EnqueueReceipt(0, ValueTask.FromResult(false), []);
}
```

Do not wait for a drainer slot before this check; the publish must not touch memory.

- [ ] **Step 4: Run the tests to verify they pass**

```powershell
dotnet build tests\RedisMQ.Redis.Tests\RedisMQ.Redis.Tests.csproj -c Release
dotnet exec tests\RedisMQ.Redis.Tests\bin\Release\net10.0\RedisMQ.Redis.Tests.dll -class "RedisMQ.Redis.Tests.ObservabilityRedisTests"
```

Expected: all tests in the class pass (Redis required for the first two; they return early when unavailable).

- [ ] **Step 5: Commit**

```powershell
git add src\RedisMQ.Broker\Diagnostics\BrokerDiagnostics.cs src\RedisMQ.Redis\RedisStreamRouteEngine.cs tests\RedisMQ.Redis.Tests\ObservabilityRedisTests.cs
git commit -m "feat(redis): fail fast when the backend is disconnected"
```

---

### Task 3: Bounded transient retries

**Files:**
- Modify: `src/RedisMQ.Broker/Diagnostics/BrokerDiagnostics.cs`
- Modify: `src/RedisMQ.Redis/RedisStreamRouteEngine.cs:534-673`
- Test: `tests/RedisMQ.Redis.Tests/ObservabilityRedisTests.cs`

**Interfaces:**
- Consumes: `RedisMirrorPolicy.RetryCount`, `RetryDelay` from Task 1.
- Produces: `redismq.redis.mirror.retries` counter tagged `kind`.
- Produces: retry of `RedisConnectionException` and `RedisTimeoutException` only.

- [ ] **Step 1: Write the failing tests**

Add to `ObservabilityRedisTests`:

```csharp
[Fact]
public async Task Transient_mirror_failure_is_retried_until_success()
{
    IDatabase? db = TryConnectRedis();
    if (db is null) return;

    using var diag = new BrokerDiagnostics("retry1");
    using var meter = new RedisMeterCollector();
    string vhost = $"/retry-{Guid.NewGuid():N}";
    await using var engine = new RedisStreamRouteEngine(
        db, [vhost], replayOnStart: false, drainerCapacity: 16,
        enforceEvictionGate: false, diagnostics: diag,
        mirrorPolicy: new RedisMirrorPolicy
        {
            RetryCount = 2,
            RetryDelay = TimeSpan.FromMilliseconds(1),
        });
    int attempts = 0;
    engine.WriteOverrideForTest = _ =>
    {
        if (Interlocked.Increment(ref attempts) <= 2)
        {
            throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, "transient");
        }

        return Task.CompletedTask;
    };

    EnqueueReceipt receipt = engine.Enqueue(vhost, "q", new ContentProperties(), [1], "", "q");

    Assert.True(await receipt.Durable);
    Assert.Equal(3, Volatile.Read(ref attempts));
    Assert.Equal(2, meter.For("redismq.redis.mirror.retries")
        .Count(r => r.Tags["broker.instance"] is "retry1"));
    Assert.Equal(0, engine.GetEngineHealth().MirrorFailures);
}

[Fact]
public async Task Permanent_transient_failure_nacks_after_the_retry_budget()
{
    IDatabase? db = TryConnectRedis();
    if (db is null) return;

    using var diag = new BrokerDiagnostics("retry2");
    using var meter = new RedisMeterCollector();
    string vhost = $"/retry-perm-{Guid.NewGuid():N}";
    await using var engine = new RedisStreamRouteEngine(
        db, [vhost], replayOnStart: false, drainerCapacity: 16,
        enforceEvictionGate: false, diagnostics: diag,
        mirrorPolicy: new RedisMirrorPolicy
        {
            RetryCount = 2,
            RetryDelay = TimeSpan.FromMilliseconds(1),
        });
    int attempts = 0;
    engine.WriteOverrideForTest = _ =>
    {
        Interlocked.Increment(ref attempts);
        throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, "still down");
    };

    EnqueueReceipt receipt = engine.Enqueue(vhost, "q", new ContentProperties(), [1], "", "q");

    Assert.False(await receipt.Durable);
    Assert.Equal(3, Volatile.Read(ref attempts));
    Assert.Equal(2, meter.For("redismq.redis.mirror.retries")
        .Count(r => r.Tags["broker.instance"] is "retry2"));
    Assert.Equal(1, engine.GetEngineHealth().MirrorFailures);
}

[Fact]
public async Task Non_transient_mirror_failure_is_not_retried()
{
    IDatabase? db = TryConnectRedis();
    if (db is null) return;

    using var diag = new BrokerDiagnostics("retry3");
    using var meter = new RedisMeterCollector();
    string vhost = $"/retry-perm2-{Guid.NewGuid():N}";
    await using var engine = new RedisStreamRouteEngine(
        db, [vhost], replayOnStart: false, drainerCapacity: 16,
        enforceEvictionGate: false, diagnostics: diag,
        mirrorPolicy: new RedisMirrorPolicy
        {
            RetryCount = 2,
            RetryDelay = TimeSpan.FromMilliseconds(1),
        });
    int attempts = 0;
    engine.WriteOverrideForTest = _ =>
    {
        Interlocked.Increment(ref attempts);
        throw new RedisServerException("wrong type");
    };

    EnqueueReceipt receipt = engine.Enqueue(vhost, "q", new ContentProperties(), [1], "", "q");

    Assert.False(await receipt.Durable);
    Assert.Equal(1, Volatile.Read(ref attempts));
    Assert.Equal(0, meter.For("redismq.redis.mirror.retries")
        .Count(r => r.Tags["broker.instance"] is "retry3"));
}
```

- [ ] **Step 2: Run the tests to verify they fail**

```powershell
dotnet build tests\RedisMQ.Redis.Tests\RedisMQ.Redis.Tests.csproj -c Release
dotnet exec tests\RedisMQ.Redis.Tests\bin\Release\net10.0\RedisMQ.Redis.Tests.dll -method "RedisMQ.Redis.Tests.ObservabilityRedisTests.Transient_mirror_failure_is_retried_until_success"
```

Expected: fails because the first attempt is not retried (`attempts == 1`).

- [ ] **Step 3: Implement retries**

Add to `BrokerDiagnostics`:

```csharp
RedisMirrorRetries = CreateCounter(
    "redismq.redis.mirror.retries", "{retry}",
    "Transient mirror writes retried by the drainer.");
```

and `internal Counter<long> RedisMirrorRetries { get; }`.

In `RedisStreamRouteEngine`, add the retry helper and change `CompleteAsync`:

```csharp
private static bool IsTransient(Exception ex) =>
    ex is RedisConnectionException or RedisTimeoutException;

private TimeSpan RetryDelay(int attempt)
{
    double milliseconds = _mirrorPolicy.RetryDelay.TotalMilliseconds * Math.Pow(2, attempt - 1);
    return TimeSpan.FromMilliseconds(Math.Min(milliseconds, 1000));
}

private async Task<(bool Succeeded, Exception? Failure)> ExecuteWithRetriesAsync(
    WriteCommand command, Task write, CancellationToken ct)
{
    int attempt = 0;
    while (true)
    {
        try
        {
            await write;
            return (true, null);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return (false, null);
        }
        catch (Exception ex) when (IsTransient(ex)
                                   && attempt < _mirrorPolicy.RetryCount
                                   && !ct.IsCancellationRequested)
        {
            attempt++;
            Interlocked.Increment(ref _mirrorRetries);
            _diagnostics.Count(
                _diagnostics.RedisMirrorRetries,
                new TagList { { "kind", command.Kind.ToString() } });
            try
            {
                await Task.Delay(RetryDelay(attempt), ct);
            }
            catch (OperationCanceledException)
            {
                return (false, null);
            }

            write = WriteCommandToRedisAsync(command);
        }
        catch (Exception ex)
        {
            return (false, ex);
        }
    }
}
```

Add `private long _mirrorRetries;` near the other mirror counters. Change `CompleteAsync` to take `CancellationToken ct` and use the helper:

```csharp
(bool succeeded, Exception? failure) = await ExecuteWithRetriesAsync(command, write, ct);
```

Keep the existing success/recovery block, the failure block (increment `_mirrorFailures`, sanitize, set `_failureEpisode`, log once), and the `finally` block. Only run the failure block when `failure is not null`; cancellation should complete the receipt false without counting a mirror failure. Pass `ct` from `DrainAsync` and `ProcessSingleAsync`.

- [ ] **Step 4: Run the tests to verify they pass**

```powershell
dotnet build tests\RedisMQ.Redis.Tests\RedisMQ.Redis.Tests.csproj -c Release
dotnet exec tests\RedisMQ.Redis.Tests\bin\Release\net10.0\RedisMQ.Redis.Tests.dll -class "RedisMQ.Redis.Tests.ObservabilityRedisTests"
```

Expected: all class tests pass; the existing failure/recovery test still sees one failure and one recovery log because `InvalidOperationException` is not transient.

- [ ] **Step 5: Commit**

```powershell
git add src\RedisMQ.Broker\Diagnostics\BrokerDiagnostics.cs src\RedisMQ.Redis\RedisStreamRouteEngine.cs tests\RedisMQ.Redis.Tests\ObservabilityRedisTests.cs
git commit -m "feat(redis): retry transient mirror failures with backoff"
```

---

### Task 4: In-memory topology snapshot

**Files:**
- Modify: `src/RedisMQ.Broker/Memory/IRouteEngine.cs` (after `QueueInfo`)
- Modify: `src/RedisMQ.Broker/Memory/InMemoryEngine.cs` (near `QueueSnapshots`)
- Test: `tests/RedisMQ.Broker.Tests/TopologySnapshotTests.cs` (create)

**Interfaces:**
- Produces: `public sealed record BindingSnapshot(string Vhost, string Exchange, string Queue, string RoutingKey, FieldTable? Arguments)`
- Produces: `public sealed record TopologySnapshot(IReadOnlyList<ExchangeInfo> Exchanges, IReadOnlyList<QueueInfo> Queues, IReadOnlyList<BindingSnapshot> Bindings)`
- Produces: `public TopologySnapshot InMemoryEngine.SnapshotTopology()`

- [ ] **Step 1: Write the failing test**

Create `TopologySnapshotTests.cs`:

```csharp
using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Memory;
using Xunit;

namespace RedisMQ.Broker.Tests;

public sealed class TopologySnapshotTests
{
    [Fact]
    public void SnapshotTopology_returns_a_stable_copy_of_the_current_topology()
    {
        using var engine = new InMemoryEngine(["/"]);
        engine.DeclareExchange(new ExchangeInfo("/", "ex", "direct"));
        engine.DeclareQueue(new QueueInfo("/", "q", MaxLength: 7));
        var arguments = new FieldTable([new("color", FieldValue.From("red"))]);
        engine.Bind("/", "ex", "q", "rk", arguments);

        TopologySnapshot snapshot = engine.SnapshotTopology();

        Assert.Contains(snapshot.Exchanges, e => e.Vhost == "/" && e.Name == "ex" && e.Type == "direct");
        QueueInfo queue = Assert.Single(snapshot.Queues, q => q.Name == "q");
        Assert.Equal(7, queue.MaxLength);
        BindingSnapshot binding = Assert.Single(snapshot.Bindings);
        Assert.Equal(("ex", "q", "rk"), (binding.Exchange, binding.Queue, binding.RoutingKey));
        Assert.Same(arguments, binding.Arguments);

        engine.DeclareQueue(new QueueInfo("/", "later"));
        engine.Unbind("/", "ex", "q", "rk");

        Assert.DoesNotContain(snapshot.Queues, q => q.Name == "later");
        Assert.Single(snapshot.Bindings);
    }
}
```

- [ ] **Step 2: Run the test to verify it fails**

```powershell
dotnet build tests\RedisMQ.Broker.Tests\RedisMQ.Broker.Tests.csproj -c Release
dotnet exec tests\RedisMQ.Broker.Tests\bin\Release\net10.0\RedisMQ.Broker.Tests.dll -method "RedisMQ.Broker.Tests.TopologySnapshotTests.SnapshotTopology_returns_a_stable_copy_of_the_current_topology"
```

Expected: build fails because `TopologySnapshot` and `SnapshotTopology` do not exist.

- [ ] **Step 3: Implement the snapshot**

Add the two public records to `IRouteEngine.cs` after `QueueInfo`, with XML docs. Add to `InMemoryEngine`:

```csharp
/// <summary>A copy of the current topology, used by the Redis engine to rebuild
/// its per-vhost topology stream after an outage.</summary>
public TopologySnapshot SnapshotTopology()
{
    lock (_lock)
    {
        return new TopologySnapshot(
            [.. _exchanges.Values],
            [.. _queues.Values],
            [.. _bindings.Select(binding => new BindingSnapshot(
                binding.Vhost,
                binding.Exchange,
                binding.Queue,
                binding.RoutingKey,
                binding.Arguments))]);
    }
}
```

- [ ] **Step 4: Run the test to verify it passes**

```powershell
dotnet build tests\RedisMQ.Broker.Tests\RedisMQ.Broker.Tests.csproj -c Release
dotnet exec tests\RedisMQ.Broker.Tests\bin\Release\net10.0\RedisMQ.Broker.Tests.dll -method "RedisMQ.Broker.Tests.TopologySnapshotTests.SnapshotTopology_returns_a_stable_copy_of_the_current_topology"
```

Expected: 1 passed.

- [ ] **Step 5: Commit**

```powershell
git add src\RedisMQ.Broker\Memory\IRouteEngine.cs src\RedisMQ.Broker\Memory\InMemoryEngine.cs tests\RedisMQ.Broker.Tests\TopologySnapshotTests.cs
git commit -m "feat(memory): expose a topology snapshot for recovery"
```

---

### Task 5: Topology dirty tracking and atomic rebuild

**Files:**
- Modify: `src/RedisMQ.Redis/WriteCommand.cs`
- Modify: `src/RedisMQ.Redis/RedisKeys.cs`
- Create: `src/RedisMQ.Redis/RedisStreamRouteEngine.Recovery.cs`
- Modify: `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` (partial declaration, failure hooks, drainer dispatch)
- Modify: `src/RedisMQ.Broker/Diagnostics/BrokerDiagnostics.cs`
- Modify: `src/RedisMQ.Broker/Diagnostics/BrokerLog.cs`
- Test: `tests/RedisMQ.Redis.Tests/RecoveryRedisTests.cs` (create)

**Interfaces:**
- Consumes: `TopologySnapshot` and `InMemoryEngine.SnapshotTopology()` from Task 4.
- Produces: `WriteCommandKind.ResyncTopology`, `WriteCommand.ResyncTopology()`.
- Produces: `RedisKeys.TopologyResyncKey(string vhost)`.
- Produces: `internal bool TopologyDirtyForTest`, `internal Func<CancellationToken, Task>? ResyncOverrideForTest`, `internal Task ProcessResyncForTestAsync(CancellationToken)`.
- Produces: `redismq.redis.topology.resyncs` counter and `RedisTopologyResynced` / `RedisTopologyResyncFailed` log events.

- [ ] **Step 1: Write the failing tests**

Create `RecoveryRedisTests.cs` with private `TryConnectRedis`, `WaitUntilAsync`, and `ReadTopologyAsync` helpers matching `ObservabilityRedisTests`, then:

```csharp
[Fact]
public async Task Topology_failure_marks_resync_pending_and_resync_rebuilds_the_stream()
{
    IDatabase? db = TryConnectRedis();
    if (db is null) return;

    using var diag = new BrokerDiagnostics("resync1");
    using var meter = new RedisMeterCollector();
    var sink = new RedisRecordingLogSink();
    // Recreate diag with the sink if RedisRecordingLogSink is not accepted by the
    // existing constructor; otherwise attach through the constructor used by
    // ObservabilityRedisTests.
    string vhost = $"/resync-{Guid.NewGuid():N}";
    await using var engine = new RedisStreamRouteEngine(
        db, [vhost], replayOnStart: false, drainerCapacity: 16,
        enforceEvictionGate: false, diagnostics: diag,
        mirrorPolicy: new RedisMirrorPolicy
        {
            RetryCount = 0,
            ResyncTopologyOnReconnect = false,
        });

    engine.WriteOverrideForTest = command => command.Kind == WriteCommandKind.DeclareQueue
        ? throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, "topology down")
        : Task.CompletedTask;
    engine.DeclareExchange(new ExchangeInfo(vhost, "ex", "direct"));
    engine.DeclareQueue(new QueueInfo(vhost, "q"));
    engine.Bind(vhost, "ex", "q", "rk");

    await WaitUntilAsync(() => engine.TopologyDirtyForTest, "topology did not go dirty");
    Assert.Empty(await ReadTopologyAsync(db, vhost));

    engine.WriteOverrideForTest = null;
    await engine.ProcessResyncForTestAsync();

    List<Dictionary<string, string>> entries = await ReadTopologyAsync(db, vhost);
    Assert.Contains(entries, e => e.GetValueOrDefault("kind") == "DeclareExchange"
                                  && e.GetValueOrDefault("exchange") == "ex");
    Assert.Contains(entries, e => e.GetValueOrDefault("kind") == "DeclareQueue"
                                  && e.GetValueOrDefault("queue") == "q");
    Assert.Contains(entries, e => e.GetValueOrDefault("kind") == "Bind"
                                  && e.GetValueOrDefault("exchange") == "ex"
                                  && e.GetValueOrDefault("queue") == "q");
    Assert.False(engine.TopologyDirtyForTest);
    Assert.Equal(1, meter.For("redismq.redis.topology.resyncs")
        .Count(r => r.Tags["broker.instance"] is "resync1"
                    && (string?)r.Tags["outcome"] == "success"));
}

[Fact]
public async Task Resync_deletes_the_stream_of_a_queue_deleted_during_the_outage()
{
    IDatabase? db = TryConnectRedis();
    if (db is null) return;

    string vhost = $"/resync-del-{Guid.NewGuid():N}";
    await using var engine = new RedisStreamRouteEngine(
        db, [vhost], replayOnStart: false, drainerCapacity: 16,
        enforceEvictionGate: false,
        mirrorPolicy: new RedisMirrorPolicy
        {
            RetryCount = 0,
            ResyncTopologyOnReconnect = false,
        });

    engine.DeclareQueue(new QueueInfo(vhost, "q"));
    engine.RegisterExclusiveQueueOwner(vhost, "q", "conn-1");
    Assert.True(await engine.Enqueue(vhost, "q", new ContentProperties(), [1], "", "q").Durable);
    string queueKey = RedisKeys.QueueKey(vhost, "q");
    await WaitUntilAsync(async () => await db.StreamLengthAsync(queueKey) == 1, "message was not mirrored");

    engine.WriteOverrideForTest = command => command.Kind == WriteCommandKind.DeleteQueue
        ? throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, "delete down")
        : Task.CompletedTask;
    engine.ReconcileConnection("conn-1");
    await WaitUntilAsync(() => engine.TopologyDirtyForTest, "delete did not go dirty");
    Assert.True(await db.KeyExistsAsync(queueKey));

    engine.WriteOverrideForTest = null;
    await engine.ProcessResyncForTestAsync();

    Assert.False(await db.KeyExistsAsync(queueKey));
    List<Dictionary<string, string>> entries = await ReadTopologyAsync(db, vhost);
    Assert.DoesNotContain(entries, e => e.GetValueOrDefault("kind") == "DeclareQueue"
                                        && e.GetValueOrDefault("queue") == "q");
}

[Fact]
public async Task Resync_failure_keeps_topology_dirty_for_the_next_attempt()
{
    IDatabase? db = TryConnectRedis();
    if (db is null) return;

    string vhost = $"/resync-fail-{Guid.NewGuid():N}";
    await using var engine = new RedisStreamRouteEngine(
        db, [vhost], replayOnStart: false, drainerCapacity: 16,
        enforceEvictionGate: false,
        mirrorPolicy: new RedisMirrorPolicy
        {
            RetryCount = 0,
            ResyncTopologyOnReconnect = false,
        });

    engine.WriteOverrideForTest = _ =>
        throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, "down");
    engine.DeclareQueue(new QueueInfo(vhost, "q"));
    await WaitUntilAsync(() => engine.TopologyDirtyForTest, "topology did not go dirty");

    engine.ResyncOverrideForTest = _ => throw new InvalidOperationException("resync down");
    await engine.ProcessResyncForTestAsync();
    Assert.True(engine.TopologyDirtyForTest);
    Assert.Contains("resync down", engine.GetEngineHealth().LastError);

    engine.ResyncOverrideForTest = null;
    engine.WriteOverrideForTest = null;
    await engine.ProcessResyncForTestAsync();
    Assert.False(engine.TopologyDirtyForTest);
}
```

The log sink construction depends on the existing `BrokerDiagnostics` overload; follow the pattern in `ObservabilityRedisTests.Mirror_failure_is_counted_logged_once_and_recovery_is_logged`. Add an assertion that a success or failure resync emits the matching `BrokerLogEvent`.

- [ ] **Step 2: Run the tests to verify they fail**

```powershell
dotnet build tests\RedisMQ.Redis.Tests\RedisMQ.Redis.Tests.csproj -c Release
dotnet exec tests\RedisMQ.Redis.Tests\bin\Release\net10.0\RedisMQ.Redis.Tests.dll -method "RedisMQ.Redis.Tests.RecoveryRedisTests.Topology_failure_marks_resync_pending_and_resync_rebuilds_the_stream"
```

Expected: build fails because `WriteCommandKind.ResyncTopology`, the test seams, and `TopologyResyncKey` do not exist.

- [ ] **Step 3: Implement the resync command, dirty tracking and rebuild**

Add to `WriteCommandKind` at the end: `ResyncTopology`.

Add the factory:

```csharp
/// <summary>Asks the drainer to rebuild the topology streams from memory. Never
/// serialized or replayed.</summary>
public static WriteCommand ResyncTopology() => new() { Kind = WriteCommandKind.ResyncTopology };
```

Change the serialization guard to:

```csharp
if (Kind is WriteCommandKind.Delta or WriteCommandKind.ResyncTopology)
{
    throw new InvalidOperationException($"{Kind} commands are not replayed");
}
```

Add `WriteCommandKind.ResyncTopology => throw new InvalidOperationException("resync commands are not replayed"),` to `FromStreamFields`.

Add to `RedisKeys`:

```csharp
/// <summary>Temporary key for an atomic topology rebuild. Shares the vhost hash tag
/// with <see cref="TopologyKey(string)"/> so RENAME stays in one cluster slot.</summary>
public static string TopologyResyncKey(string vhost) => $"{{mq:top:{vhost}}}:resync";
```

Change the engine declaration to `public sealed partial class RedisStreamRouteEngine`.

Create `RedisStreamRouteEngine.Recovery.cs` with the fields, test seams and methods:

```csharp
private readonly HashSet<(string Vhost, string Queue)> _deletedQueues = [];
private readonly object _deletedQueuesLock = new();
private int _topologyDirty;
private int _resyncQueued;
private int _resyncAttempts;
private long _nextResyncTicks;
private Task? _resyncSchedulerTask;
private DateTimeOffset? _lastRecoveryUtc;

internal bool TopologyDirtyForTest => Volatile.Read(ref _topologyDirty) != 0;
internal Func<CancellationToken, Task>? ResyncOverrideForTest { get; set; }
internal Task ProcessResyncForTestAsync(CancellationToken ct = default) => ProcessResyncAsync(ct);
```

`MarkTopologyDirty(WriteCommand command)` sets `_topologyDirty` when `ContainsTopology` is true and records every `DeleteQueue` child. `ContainsTopology` returns true for `DeclareExchange`, `DeclareQueue`, `Bind`, `Unbind`, `DeleteQueue`, and recursively for `Delta`; consumers are excluded.

`ProcessResyncAsync(CancellationToken ct)` calls `ResyncOverrideForTest` when set, otherwise `ResyncTopologyAsync`. On success: clear `_topologyDirty`, clear `_deletedQueues`, reset attempts and next-attempt ticks, call `MarkRecovered()`, count `RedisTopologyResyncs{outcome=success}`, log `RedisTopologyResynced` at Information. On failure: increment attempts, set `_nextResyncTicks` to `UtcNow + ResyncBackoff(attempts)`, sanitize the error into `_lastError`, count `{outcome=failure}`, log `RedisTopologyResyncFailed` at Error with the sanitized error. Cancellation is silent. Always reset `_resyncQueued` in `finally`.

`ResyncTopologyAsync(CancellationToken ct)`:

1. `TopologySnapshot snapshot = _memory.SnapshotTopology();`
2. For each vhost in `_vhosts`:
   - delete `RedisKeys.TopologyResyncKey(vhost)`;
   - write every exchange, queue and binding for that vhost as `WriteCommand` stream fields to the temp key (exchanges first, then queues, then bindings; skip nothing);
   - `RENAME` the temp key over `RedisKeys.TopologyKey(vhost)` when at least one entry was written, otherwise delete the live key.
3. Snapshot `_deletedQueues` under its lock and `KeyDeleteAsync(RedisKeys.QueueKey(vhost, queue))` for each.

`ResyncBackoff(int attempts)` returns `TimeSpan.FromSeconds(Math.Min(30, Math.Pow(2, Math.Clamp(attempts - 1, 0, 5))))`.

`MarkRecovered()` sets `_lastRecoveryUtc` under `_healthLock`.

In the core engine:
- Add `MarkTopologyDirty(command)` in `CompleteAsync` only when the final failure is non-null.
- In `CountMirrorDropped`, call `MarkTopologyDirty(command)` only when `reason == "channel_full"`.
- In `DrainAsync`, after the cancellation check and before `IsBarrier`:

```csharp
if (command.Kind == WriteCommandKind.ResyncTopology)
{
    await ProcessResyncAsync(ct);
    index++;
    continue;
}
```

- In the constructor, store the normalized policy (Task 1) and start the scheduler in Task 6; for this task, the scheduler can remain absent.
- In `DisposeAsync`, leave the scheduler await for Task 6.

Add to `BrokerDiagnostics`:

```csharp
RedisTopologyResyncs = CreateCounter(
    "redismq.redis.topology.resyncs", "{resync}",
    "Topology resync attempts, by outcome.");
```

and `internal Counter<long> RedisTopologyResyncs { get; }`.

Add to `BrokerLogEvent` at the end: `RedisTopologyResynced`, `RedisTopologyResyncFailed`.

- [ ] **Step 4: Run the tests to verify they pass**

```powershell
dotnet build tests\RedisMQ.Redis.Tests\RedisMQ.Redis.Tests.csproj -c Release
dotnet exec tests\RedisMQ.Redis.Tests\bin\Release\net10.0\RedisMQ.Redis.Tests.dll -class "RedisMQ.Redis.Tests.RecoveryRedisTests"
```

Expected: all three recovery tests pass (Redis required; they return early when unavailable).

- [ ] **Step 5: Commit**

```powershell
git add src\RedisMQ.Redis\WriteCommand.cs src\RedisMQ.Redis\RedisKeys.cs src\RedisMQ.Redis\RedisStreamRouteEngine.Recovery.cs src\RedisMQ.Redis\RedisStreamRouteEngine.cs src\RedisMQ.Broker\Diagnostics\BrokerDiagnostics.cs src\RedisMQ.Broker\Diagnostics\BrokerLog.cs tests\RedisMQ.Redis.Tests\RecoveryRedisTests.cs
git commit -m "feat(redis): rebuild topology after a write outage"
```

---

### Task 6: Automatic resync scheduler

**Files:**
- Modify: `src/RedisMQ.Redis/RedisStreamRouteEngine.Recovery.cs`
- Modify: `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` (constructor and `DisposeAsync`)
- Test: `tests/RedisMQ.Redis.Tests/RecoveryRedisTests.cs`

**Interfaces:**
- Consumes: `RedisMirrorPolicy.ResyncTopologyOnReconnect`, `ResyncInterval` from Task 1.
- Consumes: `WriteCommand.ResyncTopology()` and `ProcessResyncAsync` from Task 5.
- Produces: one background scheduler task owned by the engine.

- [ ] **Step 1: Write the failing test**

Add to `RecoveryRedisTests`:

```csharp
[Fact]
public async Task Topology_resync_runs_automatically_after_a_failure()
{
    IDatabase? db = TryConnectRedis();
    if (db is null) return;

    string vhost = $"/resync-auto-{Guid.NewGuid():N}";
    await using var engine = new RedisStreamRouteEngine(
        db, [vhost], replayOnStart: false, drainerCapacity: 16,
        enforceEvictionGate: false,
        mirrorPolicy: new RedisMirrorPolicy
        {
            RetryCount = 0,
            ResyncTopologyOnReconnect = true,
            ResyncInterval = TimeSpan.FromMilliseconds(25),
        });

    engine.WriteOverrideForTest = command => command.Kind == WriteCommandKind.DeclareQueue
        ? throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, "topology down")
        : Task.CompletedTask;
    engine.DeclareExchange(new ExchangeInfo(vhost, "ex", "direct"));
    engine.DeclareQueue(new QueueInfo(vhost, "q"));
    await WaitUntilAsync(() => engine.TopologyDirtyForTest, "topology did not go dirty");

    engine.WriteOverrideForTest = null;
    engine.DeclareExchange(new ExchangeInfo(vhost, "ex2", "direct"));

    await WaitUntilAsync(
        () => !engine.TopologyDirtyForTest,
        "automatic resync did not complete",
        TimeSpan.FromSeconds(5));

    List<Dictionary<string, string>> entries = await ReadTopologyAsync(db, vhost);
    Assert.Contains(entries, e => e.GetValueOrDefault("kind") == "DeclareQueue"
                                  && e.GetValueOrDefault("queue") == "q");
}
```

- [ ] **Step 2: Run the test to verify it fails**

```powershell
dotnet build tests\RedisMQ.Redis.Tests\RedisMQ.Redis.Tests.csproj -c Release
dotnet exec tests\RedisMQ.Redis.Tests\bin\Release\net10.0\RedisMQ.Redis.Tests.dll -method "RedisMQ.Redis.Tests.RecoveryRedisTests.Topology_resync_runs_automatically_after_a_failure"
```

Expected: times out because nothing enqueues the resync command.

- [ ] **Step 3: Implement the scheduler**

Add `ResyncSchedulerAsync(CancellationToken ct)` to the recovery partial:

```csharp
using var timer = new PeriodicTimer(_mirrorPolicy.ResyncInterval);
try
{
    while (await timer.WaitForNextTickAsync(ct))
    {
        if (Volatile.Read(ref _topologyDirty) == 0 || !IsRedisConnected)
        {
            continue;
        }

        long next = Interlocked.Read(ref _nextResyncTicks);
        if (next != 0 && DateTimeOffset.UtcNow.UtcTicks < next)
        {
            continue;
        }

        if (Interlocked.CompareExchange(ref _resyncQueued, 1, 0) != 0)
        {
            continue;
        }

        if (!_channel!.Writer.TryWrite(WriteCommand.ResyncTopology()))
        {
            Interlocked.Exchange(ref _resyncQueued, 0);
        }
    }
}
catch (OperationCanceledException)
{
}
```

In the constructor, after the drainer task is started:

```csharp
if (_mirrorPolicy.ResyncTopologyOnReconnect)
{
    _resyncSchedulerTask = Task.Run(() => ResyncSchedulerAsync(_stopCts.Token));
}
```

In the constructor's failure catch, observe the scheduler fault like the drainer fault. In `DisposeAsync`, cancel `_stopCts` and await `_resyncSchedulerTask` (swallowing cancellation/faults) before awaiting the drainer.

- [ ] **Step 4: Run the test to verify it passes**

```powershell
dotnet build tests\RedisMQ.Redis.Tests\RedisMQ.Redis.Tests.csproj -c Release
dotnet exec tests\RedisMQ.Redis.Tests\bin\Release\net10.0\RedisMQ.Redis.Tests.dll -class "RedisMQ.Redis.Tests.RecoveryRedisTests"
```

Expected: all recovery tests pass.

- [ ] **Step 5: Commit**

```powershell
git add src\RedisMQ.Redis\RedisStreamRouteEngine.Recovery.cs src\RedisMQ.Redis\RedisStreamRouteEngine.cs tests\RedisMQ.Redis.Tests\RecoveryRedisTests.cs
git commit -m "feat(redis): schedule topology recovery automatically"
```

---

### Task 7: Recovery state in health

**Files:**
- Modify: `src/RedisMQ.Broker/Diagnostics/BrokerHealth.cs`
- Modify: `src/RedisMQ.Redis/RedisStreamRouteEngine.cs` (`GetEngineHealth`, `_failureEpisode` visibility)
- Modify: `src/RedisMQ.Redis/RedisStreamRouteEngine.Recovery.cs` (`GetMirrorState`, `MarkRecovered` call on failure-episode clear)
- Test: `tests/RedisMQ.Redis.Tests/EngineDiagnosticsRedisTests.cs`
- Test: `tests/RedisMQ.Redis.Tests/ObservabilityRedisTests.cs`

**Interfaces:**
- Produces: `EngineHealth.MirrorState` (`memory-only`, `disconnected`, `recovering`, `degraded`, `healthy`).
- Produces: `EngineHealth.TopologyResyncPending`.
- Produces: `EngineHealth.LastRecoveryUtc`.

- [ ] **Step 1: Write the failing tests**

In `EngineDiagnosticsRedisTests`, extend the memory-only test:

```csharp
Assert.Equal("memory-only", health.MirrorState);
Assert.False(health.TopologyResyncPending);
Assert.Null(health.LastRecoveryUtc);
```

In `ObservabilityRedisTests`, extend `Redis_health_reports_connected_and_depth`:

```csharp
Assert.Equal("healthy", health.MirrorState);
```

Add:

```csharp
[Fact]
public async Task Mirror_state_reports_disconnected_degraded_and_recovered()
{
    IDatabase? db = TryConnectRedis();
    if (db is null) return;

    string vhost = $"/health-state-{Guid.NewGuid():N}";
    await using var engine = new RedisStreamRouteEngine(
        db, [vhost], replayOnStart: false, drainerCapacity: 16,
        enforceEvictionGate: false,
        mirrorPolicy: new RedisMirrorPolicy { RetryCount = 0 });

    engine.IsConnectedForTest = () => false;
    Assert.Equal("disconnected", engine.GetEngineHealth().MirrorState);

    engine.IsConnectedForTest = () => true;
    engine.WriteOverrideForTest = _ => throw new InvalidOperationException("mirror down");
    Assert.False(await engine.Enqueue(vhost, "q", new ContentProperties(), [1], "", "q").Durable);
    Assert.Equal("degraded", engine.GetEngineHealth().MirrorState);

    engine.WriteOverrideForTest = null;
    Assert.True(await engine.Enqueue(vhost, "q", new ContentProperties(), [2], "", "q").Durable);
    EngineHealth recovered = engine.GetEngineHealth();
    Assert.Equal("healthy", recovered.MirrorState);
    Assert.NotNull(recovered.LastRecoveryUtc);
}
```

Add a pending assertion to the Task 5 dirty test:

```csharp
Assert.True(engine.GetEngineHealth().TopologyResyncPending);
```

after the dirty wait, and `Assert.False(...)` after a successful resync.

- [ ] **Step 2: Run the tests to verify they fail**

```powershell
dotnet build tests\RedisMQ.Redis.Tests\RedisMQ.Redis.Tests.csproj -c Release
dotnet exec tests\RedisMQ.Redis.Tests\bin\Release\net10.0\RedisMQ.Redis.Tests.dll -method "RedisMQ.Redis.Tests.ObservabilityRedisTests.Mirror_state_reports_disconnected_degraded_and_recovered"
```

Expected: build fails because the health properties do not exist.

- [ ] **Step 3: Implement the state**

Add init-only properties to `EngineHealth`:

```csharp
/// <summary>memory-only | disconnected | recovering | degraded | healthy.</summary>
public string MirrorState { get; init; } = "healthy";

/// <summary>True when a topology rebuild is owed after a write failure or drop.</summary>
public bool TopologyResyncPending { get; init; }

/// <summary>When the last failure episode cleared or the last topology rebuild
/// succeeded.</summary>
public DateTimeOffset? LastRecoveryUtc { get; init; }
```

In the recovery partial:

```csharp
private string GetMirrorState()
{
    if (_redis is null) return "memory-only";
    if (!IsRedisConnected) return "disconnected";
    if (Volatile.Read(ref _resyncQueued) != 0) return "recovering";
    if (Volatile.Read(ref _topologyDirty) != 0 || _failureEpisode) return "degraded";
    return "healthy";
}
```

Make `_failureEpisode` `volatile` in the core engine.

In `GetEngineHealth`, after the lock that reads the last error:

```csharp
DateTimeOffset? lastRecovery;
lock (_healthLock)
{
    lastRecovery = _lastRecoveryUtc;
}

return new EngineHealth(...)
{
    MirrorState = GetMirrorState(),
    TopologyResyncPending = Volatile.Read(ref _topologyDirty) != 0,
    LastRecoveryUtc = lastRecovery,
};
```

Call `MarkRecovered()` in `CompleteAsync` when `_failureEpisode` clears. Task 5's `ProcessResyncAsync` already calls it on success.

- [ ] **Step 4: Run the tests to verify they pass**

```powershell
dotnet build tests\RedisMQ.Redis.Tests\RedisMQ.Redis.Tests.csproj -c Release
dotnet exec tests\RedisMQ.Redis.Tests\bin\Release\net10.0\RedisMQ.Redis.Tests.dll
```

Expected: all Redis tests pass (the count grows; Redis required for the Redis-backed tests).

- [ ] **Step 5: Commit**

```powershell
git add src\RedisMQ.Broker\Diagnostics\BrokerHealth.cs src\RedisMQ.Redis\RedisStreamRouteEngine.cs src\RedisMQ.Redis\RedisStreamRouteEngine.Recovery.cs tests\RedisMQ.Redis.Tests\EngineDiagnosticsRedisTests.cs tests\RedisMQ.Redis.Tests\ObservabilityRedisTests.cs tests\RedisMQ.Redis.Tests\RecoveryRedisTests.cs
git commit -m "feat(health): expose redis mirror recovery state"
```

---

### Task 8: Documentation and end-to-end verification

**Files:**
- Modify: `README.md`
- Modify: `docs/PACKAGING.md`
- Modify: `docs/ARCHITECTURE.md`
- Modify: `docs/DEVELOPMENT.md`
- Modify: `docs/index.md`

**Interfaces:**
- Consumes: every behaviour and name from Tasks 1-7.
- Produces: operator-facing documentation and recorded verification evidence.

- [ ] **Step 1: Update the documentation**

README:
- In **Durability Contract**, add rows/lines for `FailFast` refusal before memory, `BestEffort`, transient retries, and topology rebuild.
- In **Observability**, document `MirrorState`, `TopologyResyncPending`, `LastRecoveryUtc`, and the three new metrics.
- In **Accepted Limitations**, add the disconnect race, ambiguous `XADD` retry duplicate, and the at-least-once resurrection risk for acks/removes that failed during an outage.
- In **What's next**, remove "Redis failure recovery policy" from operational hardening, leaving certificate hot-reload and runtime management.
- In the Redis engine code sample, show `new RedisMirrorPolicy { FailurePolicy = RedisFailurePolicy.FailFast }` and mention the options.

`docs/PACKAGING.md`:
- Add rows for `Redis:FailurePolicy` (default `FailFast`), `Redis:MirrorRetryCount` (3), `Redis:MirrorRetryDelay` (`00:00:00.100`), `Redis:ResyncTopologyOnReconnect` (true), `Redis:TopologyResyncInterval` (`00:00:01`).
- Explain that `BestEffort` restores the pre-recovery memory-first behaviour.

`docs/ARCHITECTURE.md`:
- In the Redis engine section, describe the admission gate, drainer retry, topology-dirty flag, atomic temp-key + `RENAME` rebuild, and the scheduler.

`docs/DEVELOPMENT.md` and `docs/index.md`:
- Remove Redis failure recovery from the remaining v1 work list.
- Update the expected Redis test count after the new tests land.

- [ ] **Step 2: Build and run every suite**

Start a local Redis if one is not already running:

```powershell
docker run -d --name redismq-recovery-redis -p 6379:6379 redis:7-alpine
```

Then:

```powershell
dotnet build RedisMQ.sln -c Release
dotnet exec tests\RedisMQ.Broker.Tests\bin\Release\net10.0\RedisMQ.Broker.Tests.dll
dotnet exec tests\RedisMQ.Conformance\bin\Release\net10.0\RedisMQ.Conformance.dll
dotnet exec tests\RedisMQ.Redis.Tests\bin\Release\net10.0\RedisMQ.Redis.Tests.dll
dotnet exec tests\RedisMQ.Hosting.Tests\bin\Release\net10.0\RedisMQ.Hosting.Tests.dll
```

Expected: 0 failed in every suite. Record the exact counts in the commit message or the task report.

- [ ] **Step 3: Run the combined benchmark**

```powershell
dotnet run --project benchmarks\RedisMQ.Benchmarks\RedisMQ.Benchmarks.csproj -c Release -- --scenario combined
```

Expected: PASS against the calibrated shared-runner thresholds (>=5,000/s, p99 <=100 ms) with zero failures, drops or unconsumed messages. Record throughput and p99 in the commit message.

- [ ] **Step 4: Remove the temporary Redis container**

```powershell
docker rm -f redismq-recovery-redis
```

- [ ] **Step 5: Commit**

```powershell
git add README.md docs\PACKAGING.md docs\ARCHITECTURE.md docs\DEVELOPMENT.md docs\index.md docs\superpowers\specs\2026-12-05-redis-failure-recovery-design.md docs\superpowers\plans\2026-12-05-redis-failure-recovery.md
git commit -m "docs: document redis failure recovery policy"
```

---

## Self-Review

- **Spec coverage:** Fail-fast admission (Task 2), transient retries (Task 3), topology snapshot (Task 4), dirty tracking/rebuild (Task 5), automatic scheduling (Task 6), health/metrics/logs (Tasks 2, 3, 5, 7), docs/verification (Task 8). All goals and non-goals are represented.
- **Type consistency:** `RedisFailurePolicy`, `RedisMirrorPolicy`, `TopologySnapshot`, `BindingSnapshot`, `ResyncTopology`, `TopologyResyncKey`, `MirrorState`, `TopologyResyncPending`, `LastRecoveryUtc` are named once and reused verbatim.
- **Step scan:** Each step names a test or a signature; no "handle edge cases" placeholders. The resync algorithm is spelled out because the ordering is the design.
- **Review Focus:** The five risk lines map to Task 2 (admission race and flapping), Task 3 (ambiguous retry), Task 5 (concurrent delete and failed rebuild), and the existing replay dedupe (duplicate mitigation).
- **Proportion:** The plan is longer than the spec because it sequences eight independently reviewable changes, but code bodies are limited to the algorithms and exact signatures that the implementer cannot infer.
