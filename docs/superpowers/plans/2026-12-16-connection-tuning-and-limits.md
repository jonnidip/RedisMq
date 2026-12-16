# Connection Tuning and Limits Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [x]`) syntax for tracking.

**Goal:** Replace the undefined "connection/channel profiles and tuning" roadmap item with the concrete operational knobs RabbitMQ exposes, so a RedisMQ broker can bound pre-auth resource use and misconfiguration.

**Architecture:** All knobs are properties on `BrokerServerOptions`, validated at startup, and consumed either by `WireConnection` (handshake timeout, consumer timeout, max message size) or by the listeners (socket options) and the accept loop (connection cap). Wire behavior stays AMQP 0-9-1; the only new client-visible frame is RabbitMQ's 406 channel close on acknowledgement timeout.

**Tech Stack:** C# / .NET 10, xUnit v3 on Microsoft.Testing.Platform, no new package references.

**Spec:** This plan implements the seven items in the "Not done" analysis of `README.md:999` (commit `1714792` placeholder). It deliberately does **not** implement spec §5.5 capability profiles.

## Global Constraints

- No new `PackageReference` in `src/RedisMQ.Broker`; no AMQP wire changes beyond the 406 channel close in Task 6.
- Existing defaults stay: `FrameMax` 131072, `ChannelMax` 2047, `Heartbeat` 60, max body 134 217 728.
- New `BrokerLogEvent` values are appended at the end of the enum (stable numeric ids).
- Every knob is bound through `BrokerServerOptions`, so `RedisMQ.Hosting` exposes it without new code.
- Test counts in `README.md`, `docs/DEVELOPMENT.md`, `docs/index.md` are updated in Task 7 from actual runs.
- `ChannelContext.MaxBodySize` stays public and keeps its default value (existing tests and docs reference it).

## Review Focus

- A TLS connection that completes the TLS handshake then stalls before the AMQP header — must be closed by `HandshakeTimeout`, not held open.
- A consumer that holds an unacked delivery past `ConsumerTimeout` — must get a 406 channel close and a requeue, while the connection survives.
- `ChannelMax` set above 32767 — must fail startup, never reach the `(short)` tune cast and go negative.
- A publish declaring exactly `MaxMessageSize` versus one byte above — boundary must stay deterministic (allowed / 501).
- A burst of connects at `MaxConnections` — each refusal must free its accept slot so the next client can connect.

---

### Task 1: Validate FrameMax and ChannelMax at startup

**Files:**
- Modify: `src/RedisMQ.Broker/Server/BrokerServerOptions.cs:83-105`
- Create: `tests/RedisMQ.Broker.Tests/BrokerOptionsValidationTests.cs`

**Interfaces:**
- Consumes: nothing.
- Produces: `BrokerServerOptions.Validate()` throws `BrokerConfigurationException` for invalid tune values. Later tasks add their own checks to the same method.

- [x] **Step 1: Write the failing tests**

```csharp
[Theory]
[InlineData(0u)]
[InlineData(4095u)]
public void FrameMax_below_the_protocol_minimum_is_rejected(uint frameMax)
{
    var options = new BrokerServerOptions { FrameMax = frameMax };
    Assert.Throws<BrokerConfigurationException>(() => options.Validate());
}

[Fact]
public void FrameMax_above_int_max_is_rejected()
{
    var options = new BrokerServerOptions { FrameMax = (uint)int.MaxValue + 1 };
    Assert.Throws<BrokerConfigurationException>(() => options.Validate());
}

[Fact]
public void ChannelMax_above_the_signed_short_range_is_rejected()
{
    var options = new BrokerServerOptions { ChannelMax = 32768 };
    Assert.Throws<BrokerConfigurationException>(() => options.Validate());
}

[Fact]
public void Valid_tune_values_pass()
{
    var options = new BrokerServerOptions { FrameMax = 4096, ChannelMax = 32767 };
    options.Validate();
    new BrokerServerOptions { FrameMax = 131072, ChannelMax = 0 }.Validate();
}
```

- [x] **Step 2: Run the suite and watch it fail**

Run: `dotnet build tests\RedisMQ.Broker.Tests\RedisMQ.Broker.Tests.csproj -c Debug; & ".\tests\RedisMQ.Broker.Tests\bin\Debug\net10.0\RedisMQ.Broker.Tests.exe"`
Expected: 3 new failures (`Validate` returns normally).

- [x] **Step 3: Implement the checks in `Validate()`**

After the user loop and before the TLS check:

```csharp
if (FrameMax < AmqpFrame.FrameMinSize || FrameMax > int.MaxValue)
{
    throw new BrokerConfigurationException(
        $"Broker:FrameMax must be {AmqpFrame.FrameMinSize}..{int.MaxValue} (offered frame-max is a u32 on the wire)");
}

if (ChannelMax > short.MaxValue)
{
    throw new BrokerConfigurationException(
        "Broker:ChannelMax must be 0..32767 (the tune codec carries channel-max as a signed short)");
}
```

- [x] **Step 4: Run the suite; all green**

Expected: Broker suite totals increase by 6 (Theory counts each case).

- [x] **Step 5: Commit**

```bash
git add src/RedisMQ.Broker/Server/BrokerServerOptions.cs tests/RedisMQ.Broker.Tests/BrokerOptionsValidationTests.cs
git commit -m "feat: validate frame-max and channel-max before they reach the wire"
```

---

### Task 2: Plaintext and AMQP handshake timeout

**Files:**
- Modify: `src/RedisMQ.Broker/Server/BrokerServerOptions.cs` (new property + validation)
- Modify: `src/RedisMQ.Broker/Server/WireConnection.cs:173-215`
- Test: `tests/RedisMQ.Broker.Tests/ConnectionFsmTests.cs`

**Interfaces:**
- Produces: `public TimeSpan HandshakeTimeout { get; set; } = TimeSpan.FromSeconds(10);` — `<= 0` disables. `WireConnection` sets `_closeReason = "handshake"` on expiry.

- [x] **Step 1: Failing test — a silent client is dropped**

```csharp
[Fact]
public async Task A_client_that_never_sends_the_header_is_closed_by_the_handshake_timeout()
{
    BrokerServerOptions options = NewOptions();
    options.HandshakeTimeout = TimeSpan.FromMilliseconds(100);
    (AmqpBrokerServer server, WireClient client) = SpawnServer(options);
    try
    {
        Assert.True(await client.WaitForEofAsync(TimeSpan.FromSeconds(3)));
    }
    finally
    {
        await ShakeDownAsync(server, client);
    }
}
```

- [x] **Step 2: Run and watch the test fail** (EOF never arrives; the await times out).

- [x] **Step 3: Implement**

In `RunAsync`, wrap the handshake:

```csharp
bool handshakeCompleted = false;
if (_options.HandshakeTimeout > TimeSpan.Zero)
{
    using var handshake = CancellationTokenSource.CreateLinkedTokenSource(ct);
    handshake.CancelAfter(_options.HandshakeTimeout);
    try
    {
        handshakeCompleted = await RunHandshakeAsync(handshake.Token);
    }
    catch (OperationCanceledException) when (!ct.IsCancellationRequested)
    {
        _closeReason = "handshake"; // the watchdog-style silent drop: no close frame
    }
}
else
{
    handshakeCompleted = await RunHandshakeAsync(ct);
}
```

Add to `Validate()`: nothing (0 disables; negative also disables and is documented).

- [x] **Step 4: Run the full Broker suite; all green, no existing handshake test slowed.**

- [x] **Step 5: Commit** — `feat: time out connections that stall before the AMQP handshake completes`

---

### Task 3: Connection cap with a logged refusal

**Files:**
- Modify: `src/RedisMQ.Broker/Server/BrokerServerOptions.cs`
- Modify: `src/RedisMQ.Broker/Server/AmqpBrokerServer.cs:249-290,367-380`
- Modify: `src/RedisMQ.Broker/Diagnostics/BrokerLog.cs` (append `ConnectionRefused`)
- Test: `tests/RedisMQ.Broker.Tests/ConnectionFsmTests.cs`

**Interfaces:**
- Produces: `public int MaxConnections { get; set; } = 0;` (0 = unlimited; must be `>= 0`). `BrokerLogEvent.ConnectionRefused` appended last.

- [x] **Step 1: Failing tests**

```csharp
[Fact]
public async Task A_connection_above_max_connections_is_refused_and_does_not_leak_the_slot()
{
    // options.MaxConnections = 1; two TransportPairs; first handshakes, second sees EOF;
    // dispose the first, then a third pair connects successfully.
}
```

Assert the second client's `WaitForEofAsync` is true, the first client still completes a `channel.open`, and after disposing the first connection a new pair handshakes.

- [x] **Step 2: Run and watch it fail** (second connection handshakes).

- [x] **Step 3: Implement**

In `BrokerServerOptions.Validate()`:

```csharp
if (MaxConnections < 0)
{
    throw new BrokerConfigurationException("Broker:MaxConnections must be 0 (unlimited) or greater");
}
```

In `AmqpBrokerServer`: create `SemaphoreSlim? _connectionSlots` in `StartAsync` (`MaxConnections > 0 ? new(MaxConnections, MaxConnections) : null`); in the accept loop, before starting the connection:

```csharp
if (_connectionSlots is { } slots && !slots.Wait(0))
{
    if (_diagnostics.IsLogEnabled(BrokerLogLevel.Warning))
    {
        _diagnostics.WriteLog(BrokerLogLevel.Warning, BrokerLogEvent.ConnectionRefused,
            $"refused connection: {MaxConnections} already open", new TagList { { "listener", listenerKind } });
    }

    await side.CompleteAsync();
    continue;
}
```

Pass the semaphore into `RunConnectionAsync` and release it in a `finally` that also covers exceptions.

- [x] **Step 4: Full suite green.**

- [x] **Step 5: Commit** — `feat: cap concurrent connections and log refusals`

---

### Task 4: Listen backlog and accepted-socket options

**Files:**
- Create: `src/RedisMQ.Broker/Transport/BrokerSocketOptions.cs`
- Modify: `src/RedisMQ.Broker/Transport/SocketListener.cs:23-25,92-126`
- Modify: `src/RedisMQ.Broker/Transport/TlsSocketListener.cs:55-80,236-290`
- Modify: `src/RedisMQ.Broker/Transport/BrokerListeners.cs`
- Modify: `src/RedisMQ.Broker/Server/BrokerServerOptions.cs`
- Test: `tests/RedisMQ.Broker.Tests/BrokerSocketOptionsTests.cs`

**Interfaces:**
- Produces: `public sealed class BrokerSocketOptions { public int Backlog { get; set; } = 128; public bool NoDelay { get; set; } = true; public bool KeepAlive { get; set; } }`; `BrokerServerOptions.Socket` (never null); `SocketListener(int, BrokerSocketOptions?)`; internal `BrokerSocketTuner.Apply(Socket, BrokerSocketOptions)`.

- [x] **Step 1: Failing tests** — `BrokerSocketTuner.Apply` sets `NoDelay`/`KeepAlive` on a real accepted socket; `Backlog = 0` is rejected by `Validate()`; a `SocketListener` built with options still accepts one connection.

- [x] **Step 2: Run; the tuner type does not exist yet.**

- [x] **Step 3: Implement**

```csharp
internal static class BrokerSocketTuner
{
    internal static void Apply(Socket socket, BrokerSocketOptions options)
    {
        socket.NoDelay = options.NoDelay;
        socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, options.KeepAlive);
    }
}
```

`SocketBinder.Bind(int port, int backlog)` calls `socket.Listen(backlog)`; both listeners apply the tuner to every accepted socket before wrapping it. `SocketListener` keeps a one-argument constructor forwarding to the new one with `null` so `BrokerListenersTests` keeps compiling; `BrokerListeners.Create` passes `options.Socket`. Validate `Backlog >= 1`.

- [x] **Step 4: Full suite green.**

- [x] **Step 5: Commit** — `feat: expose listen backlog and TCP options`

---

### Task 5: Configurable maximum message size

**Files:**
- Modify: `src/RedisMQ.Broker/Server/BrokerServerOptions.cs`
- Modify: `src/RedisMQ.Broker/Server/ChannelContext.cs:160,465-475` and its constructor
- Modify: `src/RedisMQ.Broker/Server/WireConnection.cs:772-785`
- Test: `tests/RedisMQ.Broker.Tests/PublishTests.cs`

**Interfaces:**
- Produces: `public long MaxMessageSize { get; set; } = ChannelContext.MaxBodySize;` valid range `1..536_870_912`. `ChannelContext.MaxBodySize` remains the 128 MiB default constant; instances carry the configured limit.

**Decision (record in the code comment and docs):** the configured limit keeps the existing hard 501 connection close. RabbitMQ 4.4's soft 406 at the configured max remains a documented deviation; changing it would alter wire semantics that `PublishTests` pins.

- [x] **Step 1: Failing test — configured limit is enforced at the boundary**

```csharp
[Fact]
public async Task Declared_body_one_byte_over_the_configured_max_message_size_closes_the_connection()
{
    // options.MaxMessageSize = 16; send a header declaring 17; expect 501 with
    // "exceeds maximum allowed size 16"; a header declaring exactly 16 is accepted.
}
```

- [x] **Step 2: Run; fails because the default 128 MiB is still used.**

- [x] **Step 3: Implement** — pass `_options.MaxMessageSize` into `ChannelContext`; use the field in `OnContentHeader`; add `Validate()` bounds.

- [x] **Step 4: Full suite green** (the existing 128 MiB tests still pass because the default equals the constant).

- [x] **Step 5: Commit** — `feat: make the maximum message size configurable`

---

### Task 6: Consumer acknowledgement timeout (406)

**Files:**
- Modify: `src/RedisMQ.Broker/Server/BrokerServerOptions.cs`
- Modify: `src/RedisMQ.Broker/Server/ChannelContext.cs` (`Unacked`, ctor, claim API)
- Modify: `src/RedisMQ.Broker/Server/WireConnection.cs` (`_channels` type, timer, close path)
- Test: `tests/RedisMQ.Broker.Tests/ConsumeTests.cs`

**Interfaces:**
- Produces: `public TimeSpan ConsumerTimeout { get; set; } = TimeSpan.FromMinutes(30);` (0 disables). `ChannelContext.TryClaimConsumerTimeout(TimeSpan timeout, out TimeSpan age)` returns true exactly once per channel when the oldest unacked delivery exceeded the timeout. `WireConnection` sends `channel.close` 406 with text `PRECONDITION_FAILED - delivery acknowledgement on channel {n} timed out. Timeout value used: {ms} ms`, class 0, method 0, then the client's close-ok retires the channel normally.

- [x] **Step 1: Failing tests**

```csharp
[Fact]
public async Task An_unacked_delivery_past_the_consumer_timeout_closes_the_channel_with_406()
{
    // options.ConsumerTimeout = 150ms; consume one message; never ack;
    // expect channel.close 406, class 0, method 0, within 3s; the connection stays up
    // (a fresh channel 2 opens and gets basic.get-ok), and the message is requeued.
}

[Fact]
public async Task Acking_before_the_timeout_keeps_the_channel_open()
// consume, ack, wait 600ms, assert no channel.close arrived (PeekUnexpectedFrameAsync).

[Fact]
public async Task Consumer_timeout_zero_disables_the_check()
// ConsumerTimeout = 0; consume, never ack; wait 600ms; no close.
```

- [x] **Step 2: Run; first test hangs waiting for a close that never comes (fails at the read timeout).**

- [x] **Step 3: Implement**

- `Unacked` gains `long DeliveredAt`, set with `Stopwatch.GetTimestamp()` at both creation sites.
- `TryClaimConsumerTimeout` locks `_deliveryLock`, checks `IsOpen && !_consumersTornDown`, compares `Stopwatch.GetElapsedTime` of the oldest entry, and claims once via `Interlocked.CompareExchange`.
- `_channels` becomes `ConcurrentDictionary<ushort, ChannelContext>` so the timer can enumerate while the pump mutates.
- A `Timer` armed where the heartbeat watchdog is armed runs every `clamp(timeout / 4, 50 ms, 30 s)` behind a reentrancy flag; on a claim it calls `Mourn()`, `TearDownActiveConsumers()`, `SendChannelCloseAsync(406, ...)`. Disposed with the watchdog timer.

- [x] **Step 4: Full suite green, including the 436 pre-existing tests.**

- [x] **Step 5: Commit** — `feat: close channels whose consumers stop acknowledging`

---

### Task 7: Documentation and counts

**Files:**
- Modify: `README.md` (options block, config notes, test table, "what's next")
- Modify: `docs/API.md` (`BrokerServerOptions`, `BrokerLogEvent`, `ChannelContext` limit, consumer-timeout behavior)
- Modify: `docs/PACKAGING.md` (config table: ChannelMax and all new keys)
- Modify: `docs/ARCHITECTURE.md`, `docs/PROTOCOL.md` (handshake timeout, connection cap, 406 timeout row)
- Modify: `docs/DEVELOPMENT.md`, `docs/index.md` (counts, remaining work)

**Interfaces:** none.

- [x] **Step 1: Remove the placeholder roadmap line** in all three copies and state the concrete behavior instead.
- [x] **Step 2: Add every new key** (`Broker:ChannelMax`, `Broker:HandshakeTimeout`, `Broker:MaxConnections`, `Broker:MaxMessageSize`, `Broker:ConsumerTimeout`, `Broker:Socket:Backlog`, `Broker:Socket:NoDelay`, `Broker:Socket:KeepAlive`) to `PACKAGING.md` with defaults and env forms.
- [x] **Step 3: Update `docs/API.md`** with the new properties, `ConnectionRefused`, and the 406 text.
- [x] **Step 4: Run every suite, copy the real totals** into README / DEVELOPMENT / index tables.
- [x] **Step 5: Full verification and commit** — `docs: document connection limits and tuning`

---

## Execution Notes

- Run the Broker suite after each task: `dotnet build tests\RedisMQ.Broker.Tests\RedisMQ.Broker.Tests.csproj -c Debug` then the exe.
- Tasks 2, 3, 5, 6 each change `WireConnection`; keep commits task-scoped so a review can reject one knob without the others.
- Task 6 is the largest; if `ConcurrentDictionary` conversion ripples into `_channels` consumers, stop and report rather than duplicating the registry.
