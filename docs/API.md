# RedisMQ API Reference

Reference for the core library `RedisMQ.Broker` (`net10.0`, zero external
dependencies), the optional `RedisMQ.Redis` engine (StackExchange.Redis only there),
and the optional `RedisMQ.Management` HTTP surface (BCL only).

## Namespaces

| Namespace | Contents |
|-----------|----------|
| `RedisMQ.Broker.Server` | `AmqpBrokerServer`, `WireConnection`, `ChannelContext`, `PendingConfirm`, `BrokerServerOptions`, `BrokerAccountStore`, `BrokerUser`, `BrokerPermission`, `BrokerPassword`, `BrokerPrincipal`, `BrokerTlsOptions`, `BrokerConfigurationException`, `HeartbeatWatchdog`, `IChannelDeliveryHost`, `ChannelOutcome*` |
| `RedisMQ.Broker.Memory` | `InMemoryEngine`, `InMemoryQueue`, `InMemoryMessage`, `ExchangeInfo`, `QueueInfo`, `IRouteEngine`, `IVhostLifecycle`, `IQueueConsumer`, `ConsumeRegisterOutcome`, `GetClaimOutcome`, `EnqueueReceipt`, `EngineDelta`, `QueuedMessage`, `QueuedMessageRef` |
| `RedisMQ.Broker.Codec` | `ByteReader`, `ByteWriter`, `FieldTable`, `FieldValue`, `AmqpFrame`, `FrameDecoder`, `FrameWriter`, `ContentHeaderCodec`, `ContentProperties`, `ContentHeader`, `MethodCodec`, `AmqpMethod`, `AmqpDecodeException`, `AmqpEncodeException`, `AmqpProtocolException` |
| `RedisMQ.Broker.Protocol` | `MethodRegistry`, `MethodSchema`, `AmqpField`, `ContentProperty`, `AmqpConstants`, `WireType`, `Direction` |
| `RedisMQ.Broker.Transport` | `TransportSide`, `TransportPair`, `IListenerTransport`, `SocketListener`, `TlsSocketListener`, `BrokerSocketOptions`, `BrokerCertificate`, `BrokerListeners` |
| `RedisMQ.Broker.Diagnostics` | `BrokerDiagnostics`, `IBrokerLogSink`, `NullBrokerLogSink`, `BrokerLogLevel`, `BrokerLogEvent`, `BrokerLogEntry`, `BrokerHealth`, `EngineHealth`, `QueueSnapshot`, `IEngineDiagnostics` |
| `RedisMQ.Redis` | `RedisStreamRouteEngine`, `RedisKeys`, `RedisMirrorPolicy`, `RedisFailurePolicy`, `WriteCommand`, `WriteCommandKind`, `StreamCodec`, `RedisCapabilityProbe`, `RedisCapabilities`, `RedisCapabilityOptions`, `RedisDeploymentProfile`, `RedisDurabilityGate`, `RedisDurabilityPolicy`, `RedisDurabilityIssue`, `RedisDurabilityIssueKind` |
| `RedisMQ.Hosting` | `AddRedisMQBroker`, `AddRedisMQManagement`, `RedisMqOptions`, `RedisEngineOptions`, `BrokerServerHostedService`, `BrokerManagementHostedService`, `LoggerBrokerLogSink` |
| `RedisMQ.Management` | `BrokerManagementOptions`, `BrokerManagementServer` |

---

## Server layer

### `AmqpBrokerServer`

The broker's connection lifecycle. One accept loop runs per listener; one reaper loop
is shared by all listeners.

```csharp
public sealed class AmqpBrokerServer
{
    // Single-listener form (tests, simple hosts):
    public AmqpBrokerServer(BrokerServerOptions options, IRouteEngine engine,
                            IListenerTransport? listener = null,
                            BrokerDiagnostics? diagnostics = null);

    // Multi-listener form (plaintext + TLS):
    public AmqpBrokerServer(BrokerServerOptions options, IRouteEngine engine,
                            IReadOnlyList<IListenerTransport> listeners,
                            BrokerDiagnostics? diagnostics = null);

    public BrokerDiagnostics Diagnostics { get; }
    public BrokerAccountStore Accounts { get; }
    public Task StartAsync();
    public Task StopAsync();
    public BrokerHealth GetHealth();
}
```

- `StartAsync()` calls `options.Validate()`, arms every accept loop in the background,
  and starts the reaper when `ReaperInterval > 0`. Returns a completed task once
  accepting is armed. Throws `InvalidOperationException` if already started.
- `StopAsync()` cancels and awaits every accept loop, the reaper, then all tracked
  connection tasks. Server shutdown cancels the per-connection token, ending the run
  without a close frame (client sees EOF).
- The server **does not dispose the listeners**; the caller owns them.
- A null `diagnostics` creates a private `BrokerDiagnostics` for this server. See
  [Diagnostics and observability](#diagnostics-and-observability).
- `GetHealth()` returns a synchronous [health snapshot](#diagnostics-and-observability)
  covering liveness, readiness, active connections/channels, per-queue depth/unacked
  counts, and engine durability.

### `BrokerServerOptions`

```csharp
public sealed class BrokerServerOptions
{
    public int Port { get; set; }                        // 0 = OS-assigned; -1 = no plaintext
    public string[] Vhosts { get; set; } = ["/"];
    public IReadOnlyList<BrokerUser> Users { get; set; } = [];
    public uint FrameMax { get; set; } = 131072;         // 4096..int.MaxValue
    public ushort ChannelMax { get; set; } = 2047;       // 0 = no limit, <= 32767
    public ushort Heartbeat { get; set; } = 60;
    public TimeSpan HandshakeTimeout { get; set; } = TimeSpan.FromSeconds(10);
    public int MaxConnections { get; set; }              // 0 = unlimited
    public long MaxMessageSize { get; set; } = 134_217_728;
    public TimeSpan ConsumerTimeout { get; set; } = TimeSpan.FromMinutes(30);
    public BrokerSocketOptions Socket { get; set; } = new();
    public int ConfirmQueueCapacity { get; set; } = 4096;
    public TimeSpan ConfirmTimeout { get; set; } = TimeSpan.FromSeconds(5);
    public TimeSpan ReaperInterval { get; set; } = TimeSpan.FromSeconds(5);
    public BrokerTlsOptions? Tls { get; set; }

    public void Validate();
}
```

| Property | Meaning |
|----------|---------|
| `Port` | Plaintext listener port. `0` asks the OS for an ephemeral port; a negative value disables the plaintext listener (TLS-only deployments). |
| `Vhosts` | Virtual hosts the broker can open. Names must be non-empty, at most 249 UTF-8 bytes, and free of control characters and `{`/`}`. Opening is still permission-gated per user; `Accounts.AddVhost` extends the set at runtime. |
| `Users` | PLAIN accounts. Empty by default: nobody can authenticate until a user is configured. |
| `FrameMax` / `ChannelMax` / `Heartbeat` | Values offered at `connection.tune`. `ChannelMax` caps simultaneously open channels; 0 means no limit. `FrameMax` must stay in `4096..int.MaxValue` and `ChannelMax` in `0..32767`: below the protocol minimum the offer is invalid, and above the signed-short range a client could never open a channel within the advertised limit. |
| `HandshakeTimeout` | How long a fresh connection may stay silent before it reaches `connection.open-ok`. On expiry the transport closes with no AMQP close frame (the heartbeat-silence shape), so a peer that never authenticates cannot hold an accepted socket. `<= 0` disables the deadline. |
| `MaxConnections` | Simultaneously accepted connections per server; `0` means unlimited. A connection above the cap is accepted and closed before the AMQP handshake, its slot freed the moment an existing connection ends, and the refusal is logged as `BrokerLogEvent.ConnectionRefused` at `Warning`. |
| `MaxMessageSize` | Largest content body a publish, return or delivery may carry, in bytes (`1..536_870_912`). A declared body above it closes the connection with 501 `CONTENT_TOO_LARGE`. The single hard close is a documented deviation from RabbitMQ 4.4's soft 406 at the configured limit. |
| `ConsumerTimeout` | How long a consumer may hold an unacknowledged delivery before its channel is closed with 406 `PRECONDITION_FAILED - delivery acknowledgement on channel N timed out`. The delivery requeues and the connection survives. Default 30 minutes; `<= 0` disables. |
| `Socket` | TCP listener settings: `Backlog` (pending connects, default 128), `NoDelay` (default `true`, Nagle off) and `KeepAlive` (default `false`). Applied by both the plaintext and TLS listeners. |
| `ConfirmQueueCapacity` | Admitted-but-unflushed confirms per connection. A full pipeline blocks the frame pump (backpressure), never drops or invents a confirm. |
| `ConfirmTimeout` | How long the confirm loop waits for a publish's receipts before `basic.nack`. |
| `ReaperInterval` | Sweep interval for message TTL, `x-expires` and `x-delivery-limit` work. `<= 0` disables the reaper. |
| `Tls` | TLS listener settings; `null` or disabled means no TLS listener. |

`Validate()` throws `BrokerConfigurationException` for: two users with the same name;
a user with both or neither of `Password`/`PasswordHash`; a malformed PBKDF2 hash; an
invalid permission regex; `FrameMax` outside `4096..int.MaxValue`; `ChannelMax` above
`32767`; a negative `MaxConnections`; `MaxMessageSize` outside `1..536_870_912`; a
`Socket` that is null or has a `Backlog` below 1; or a TLS `HandshakeTimeout` that is
not positive. `StartAsync` calls it automatically. The runtime
`BrokerAccountStore` applies the same per-account rules to each mutation.

### `BrokerUser` / `BrokerPermission`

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
```

- A user sets **exactly one** credential form: a plaintext `Password` (development
  only) or a `PasswordHash` produced by `BrokerPassword.Hash`.
- Permissions are **default-deny**. `Permissions` null/empty denies every vhost; a
  vhost absent from the list cannot be opened at all. A listed vhost with deny-all
  patterns opens but permits nothing.
- Each permission field is a .NET regex matched against the resource name:
  - `Configure`: queue/exchange declare and bind/unbind.
  - `Write`: publish (the exchange name, or the routing key on the default exchange).
  - `Read`: consume and basic.get.
- `FullAccess` is the explicit test/sample helper: `.*` for all three fields on each
  named vhost. Production deployments should use narrower patterns.

### `BrokerPassword`

```csharp
public static class BrokerPassword
{
    public static string Hash(string password);
    public static bool Verify(string password, BrokerUser user);
}
```

Hash encoding: `pbkdf2-sha256$<iterations>$<base64 salt>$<base64 hash>` with 210,000
iterations, a 16-byte salt and a 32-byte hash. Verification is fixed-time and refuses
malformed or unsupported hashes, fewer than 210,000 or more than 1,000,000 iterations,
and gates concurrent PBKDF2 derivation to the processor count. Plaintext comparison
also digests both sides before `FixedTimeEquals` so length differences do not leak.
`IsWellFormed` is used by `BrokerServerOptions.Validate` and the runtime account store.

### `BrokerPrincipal`

An authenticated account's resolved permission set. Created by `WireConnection` after
a successful PLAIN handshake; passed to every `ChannelContext`.

```csharp
public sealed class BrokerPrincipal
{
    public BrokerPrincipal(string name, IReadOnlyList<BrokerPermission> permissions);

    public string Name { get; }
    public bool IsKnownVhost(string vhost);
    public bool CanConfigure(string vhost, string name);
    public bool CanWrite(string vhost, string name);
    public bool CanRead(string vhost, string name);
}
```

- Regexes compile once at construction with `RegexOptions.CultureInvariant` and a
  one-second match timeout. An invalid pattern throws `BrokerConfigurationException`;
  a match timeout denies instead of hanging the channel.
- An empty pattern compiles as `\A\z`, so it matches only the empty name
  (effectively deny), not every name.
- The first matching vhost entry wins.

### `BrokerAccountStore` / `IVhostLifecycle`

The live directory behind `AmqpBrokerServer.Accounts`. Every `WireConnection` reads it
for authentication and `connection.open`, so changes apply without a restart.

```csharp
public sealed class BrokerAccountStore
{
    public BrokerAccountStore(IReadOnlyList<string> vhosts,
                              IReadOnlyList<BrokerUser> users,
                              IVhostLifecycle? lifecycle = null);

    public IReadOnlyList<string> Vhosts { get; }
    public IReadOnlyList<BrokerUser> Users { get; }

    public bool HasVhost(string vhost);
    public BrokerUser? FindUser(string name);
    public void SetUser(BrokerUser user);
    public bool RemoveUser(string name);
    public bool AddVhost(string vhost);
    public bool RemoveVhost(string vhost);
}

public interface IVhostLifecycle
{
    void AddVhost(string vhost);
    void RemoveVhost(string vhost);
}
```

- `SetUser` is add-or-replace by name and applies the `BrokerUser` validation above.
  `RemoveUser`, `AddVhost` and `RemoveVhost` return whether state changed.
- `FindUser`, `Users` and `Vhosts` return defensive copies; mutating a snapshot does
  not affect the directory.
- `AddVhost` predeclares the default exchange and `amq.direct` through the engine.
  Names must be non-empty, at most 249 UTF-8 bytes, and free of control characters
  and `{`/`}` (the Redis hash-tag delimiters). Invalid names throw
  `BrokerConfigurationException`.
- `RemoveVhost` is empty-only: the engine throws `InvalidOperationException` while the
  vhost still holds queues, bindings or user-declared exchanges, and the directory is
  left unchanged. `InMemoryEngine` and `RedisStreamRouteEngine` implement
  `IVhostLifecycle`; the Redis engine also mirrors added built-in exchanges into the
  topology stream.
- Runtime changes govern new connections. A connection already authenticated keeps
  the principal it captured.

### `BrokerSocketOptions`

```csharp
public sealed class BrokerSocketOptions
{
    public int Backlog { get; set; } = 128;   // pending connects; must be >= 1
    public bool NoDelay { get; set; } = true; // Nagle off on accepted sockets
    public bool KeepAlive { get; set; }       // SO_KEEPALIVE on accepted sockets
}
```

Reached through `BrokerServerOptions.Socket`. Both listeners apply `NoDelay` and
`KeepAlive` to every accepted socket and pass `Backlog` to `Socket.Listen`.

### `BrokerTlsOptions`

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

- A PFX is loaded with `X509CertificateLoader.LoadPkcs12FromFile`; a PEM certificate
  requires `CertificateKeyPath` and is re-imported through PKCS#12 so the private key
  lives in a platform-usable key set. Windows uses `UserKeySet | Exportable` because
  Schannel rejects ephemeral keys for server authentication; Unix uses
  `EphemeralKeySet`.
- `MinTlsVersion = Tls12` enables TLS 1.2 and 1.3; `Tls13` enables only 1.3.
- `HandshakeTimeout` bounds one handshake and must be greater than zero;
  `BrokerServerOptions.Validate` rejects a non-positive value when TLS is enabled.
- With `ClientCertificateRequired`, client certificates must chain to the PEM bundle
  at `ClientCertificateAuthorityPath` (custom root trust, revocation disabled).
- TLS runs **beside** plaintext: the plaintext listener is unaffected when TLS is
  enabled.
- `CertificateReloadInterval` is how often the listener checks the configured
  certificate files for a replacement. The default is 10 s; zero or negative disables
  automatic polling (manual reloads still work); values below 10 ms are clamped to
  10 ms, and values above the platform timer maximum (about 49.7 days) are clamped to
  that maximum. The interval governs when a poll starts; it does not bound how long a
  handshake may take (that is `HandshakeTimeout`).

Certificate **contents** reload without a restart:

- The listener captures a file stamp (existence, length, last-write time) for the
  certificate, PEM key and mTLS CA bundle. A background poller reloads when the stamp
  differs from the last successful stamp, and a successful reload records the new
  stamp so one replacement is not loaded twice. A persistently invalid stamp is
  retried each interval: the reload counter counts every attempt, while the failure
  log is deduplicated per distinct failed stamp.
- Reloads are atomic for new handshakes: the listener swaps a whole
  `CertificateState` (certificate, private key and client-CA validation options)
  with `Interlocked.Exchange`. Each handshake takes a lease on the state it started
  with, so an in-flight handshake finishes on the old certificate while new
  handshakes see the replacement; the retired state is disposed after its last lease
  is released.
- `ReloadCertificate()` forces an immediate reload. A load failure (missing or
  malformed file, missing private key, unreadable CA bundle) throws
  `BrokerConfigurationException` and keeps the previous certificate serving. When a
  loader exception (for example `CryptographicException`, `IOException` or
  `UnauthorizedAccessException`) caused the failure it is preserved as
  `InnerException`; validation-only failures such as a missing file have a null
  `InnerException`. After disposal the method throws `ObjectDisposedException`. The
  poller logs a failure once per distinct file stamp and continues.
- Trigger a manual reload through the listener the host created:
  `listeners.OfType<TlsSocketListener>().Single().ReloadCertificate()`.
- Paths, the PFX password, mTLS mode/CA path and `MinTlsVersion` are startup
  configuration. Changing them still requires a restart; only file contents rotate.
- The handshake path never reads the filesystem, awaits a reload or takes the reload
  lock.

### `BrokerConfigurationException`

Thrown when the broker cannot safely start: invalid accounts, malformed hashes,
invalid permission regexes, unreadable/missing certificate material, a PEM without a
key, or (from `RedisStreamRouteEngine`) an unsafe Redis durability configuration:
probe failure, a non-`noeviction` eviction policy, missing AOF in Standard profile, or
a self-managed cluster without AOF.

### `WireConnection`

One AMQP connection over a transport. Implements `IChannelDeliveryHost`. Not
constructed directly by users — created by `AmqpBrokerServer` for each accepted
transport side.

Key internals (documented for maintainers):

- Connection FSM: `AwaitStartOk` → `AwaitTuneOk` → `AwaitOpen` → `Serving` →
  `ClosingByServer`.
- PLAIN authentication resolves a `BrokerUser` from the server's live
  `BrokerAccountStore` with `BrokerPassword.Verify`, then builds a
  `BrokerPrincipal`.
- `connection.open` checks the account store's vhost set (unknown → 402), then
  `BrokerPrincipal.IsKnownVhost`; an unlisted vhost is a **hard 403 access-refused**
  close (default-deny).
- `_writeGate` (`SemaphoreSlim(1,1)`) serializes every wire write across the frame
  pump and queue pumps.
- One ordered confirm loop per connection. `EnqueueConfirm` blocks the frame pump
  when the bounded pipeline is full; the loop waits on every receipt, then emits
  `basic.return` (mandatory unroutable) before `basic.ack`/`basic.nack`.
- `HeartbeatWatchdog` kills at 2× negotiated heartbeat; reset on every inbound frame.
- Connection teardown calls `IRouteEngine.ReconcileConnection(connectionId)`.

### `ChannelContext`

One AMQP channel's finite state machine. States: `Starting` → `Running` → `Mourning`.

```csharp
public sealed class ChannelContext
{
    public bool IsMourning { get; }
    public ChannelOutcome OnMethod(AmqpMethod method);
    public ChannelOutcome OnContent(AmqpFrame frame);
    internal void TearDownActiveConsumers();
    internal bool TryClaimConsumerTimeout(TimeSpan timeout, out TimeSpan age);
    internal ContentPhase PendingContentPhase { get; }
    internal ChannelContext(ushort channel, string vhost, IRouteEngine engine,
                            IChannelDeliveryHost host, string? connectionId = null,
                            BrokerPrincipal? principal = null,
                            long maxMessageSize = MaxBodySize);
}
```

Created lazily by `WireConnection.GetOrCreateChannel(channel)`. Owns:

- Permission enforcement (`BrokerPrincipal`; a null principal means full access for
  internal test channels only).
- Prefetch credits (`_prefetchCount`, `_prefetchSize`, `_outstandingBytes`).
- Unacked ledger (`_unacked`: tag → queue + message).
- Consumer registries (`_consumerQueues`, `_consumerEntries`).
- Publisher-confirm state (`_confirmMode`, `_confirmSequence`).
- Transaction state (`_tx`): buffered publishes, buffered settlement batches and
  claimed delivery tags; `null` unless `tx.select` ran on this channel.
- Flow state (`_flowActive`); `channel.flow(false)` pauses admissions.
- Serialized writer chain (`_writerGate` + job queue, drained by
  `RunWriterChainAsync`).
- Content assembler phase (`_pendingContentPhase`).
- The declared-body cap (`maxMessageSize`, from `BrokerServerOptions.MaxMessageSize`):
  a `content-header` above it returns a 501 hard error before any body byte arrives.
- The acknowledgement deadline: `TryClaimConsumerTimeout` claims the 406 close once per
  channel when the oldest unacked delivery has aged past
  `BrokerServerOptions.ConsumerTimeout`; `WireConnection`'s monitor then mourns the
  channel, sweeps its consumers (requeueing the unacked deliveries) and sends the
  channel close.

### `PendingConfirm`

```csharp
public sealed record PendingConfirm(
    ChannelContext Channel,
    ushort ChannelNumber,
    long Sequence,
    IReadOnlyList<EnqueueReceipt> Receipts,
    ChannelOutcomeBasicReturn? ReturnFirst);
```

One publish outcome waiting on the connection's confirm loop. `Receipts` is empty for
an unroutable publish; `ReturnFirst` carries the mandatory `basic.return` that must
precede the confirm.

#### Transactions

`tx.select` puts a channel in transactional mode (`tx.select-ok`; idempotent). The
transaction buffer holds completed publishes and settlement batches until
`tx.commit`; `tx.rollback` discards both. A channel cannot be transactional and
confirm-mode at once (both switches answer the pinned 406), and buffered work is capped
at 10,000 publishes per transaction.

At commit the publishes are delivered in publish order, then settlements are applied in
call order, then `tx.commit-ok` is written. Mandatory-unroutable returns precede the
commit-ok. A failing copy makes the commit a soft 406 `partial tx completion`; the
remaining copies are still attempted. A buffered settlement stays in the unacked ledger
until commit, so rollback, `basic.recover` and channel teardown keep their usual
semantics (rollback makes the tag settleable again; recover and teardown requeue it).

Diagnostics follow the commit, not the buffer: `redismq.publishes`,
`redismq.publish.size` and the `amqp.publish` span belong to the commit (a rolled-back
batch produces no publish metric and its spans end `abandoned`), and
`redismq.settlements` is counted only when a settlement is applied. A transactional
publish refused before it can be buffered (`immediate=true`, write permission, unknown
exchange) is counted at publish time, like any other immediate refusal. See
[PROTOCOL.md](PROTOCOL.md#transactions) for the wire-level rules and deviations.

### `IChannelDeliveryHost`

Write surface for guest callers (queue pumps). Implemented by `WireConnection`.

```csharp
public interface IChannelDeliveryHost
{
    ValueTask WriteMethodToWireAsync(ushort channel, AmqpMethod method, CancellationToken ct);
    ValueTask WriteContentToWireAsync(ushort channel, ContentProperties properties, byte[] body, CancellationToken ct);
    ValueTask WriteDeliveryToWireAsync(ushort channel, AmqpMethod deliver, ContentProperties properties, byte[] body, CancellationToken ct);
    void EnqueueConfirm(PendingConfirm confirm);
    ValueTask WriteReturnToWireAsync(ushort channel, ChannelOutcomeBasicReturn returned, CancellationToken ct);
}
```

- `WriteMethodToWireAsync` — single gated method frame.
- `WriteContentToWireAsync` — header + body re-chunked per frame-max, one atomic write.
- `WriteDeliveryToWireAsync` — deliver + header + body, one atomic write.
- `EnqueueConfirm` — hands a publish outcome to the ordered confirm loop; blocks
  under deliberate backpressure when full.
- `WriteReturnToWireAsync` — mandatory-unroutable `basic.return`, one atomic write.

### `HeartbeatWatchdog`

Silence policing. Not a timer itself — checked by the connection's timer.

```csharp
public class HeartbeatWatchdog
{
    public HeartbeatWatchdog(TimeSpan heartbeatInterval, Action<HeartbeatWatchdog>? onTimeout = null);
    public bool TimedOut { get; private set; }
    protected virtual DateTimeOffset Now => DateTimeOffset.UtcNow;
    public void OnFrameReceived();
    public void Check();
}
```

- `heartbeatInterval` must be positive; 0 means no watchdog is started.
- Kill fires at `2 × heartbeatInterval` of silence.
- `Now` is virtual for fake-clock tests.

### `ChannelOutcome` family

Abstract record returned by `ChannelContext.OnMethod` / `OnContent`:

| Record | Meaning |
|--------|---------|
| `ChannelOutcomeReply(Reply, RetireAfter)` | Send the method reply; optionally retire after close-ok. |
| `ChannelOutcomeSilent(RetireChannel)` | No wire bytes; optionally free the channel number. |
| `ChannelOutcomeSoftError(Code, Text, ClassId, MethodId)` | Soft channel close (403/404/405/406/505); channel mourns. |
| `ChannelOutcomeHardError(Code, Text, ClassId, MethodId)` | Hard connection close on channel 0. |
| `ChannelOutcomeBasicReturn(ReturnMethod, Properties, Body)` | `basic.return` (312) + full content. |
| `ChannelOutcomeChain` | Consumer-path writes scheduled on the channel's writer chain. |

---

## Management layer

`RedisMQ.Management` is an optional package that exposes the live account directory and
health snapshot over HTTP JSON. It references `RedisMQ.Broker` and BCL assemblies only;
the core broker gains no web dependency.

### `BrokerManagementOptions`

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
```

- `Validate()` throws `BrokerConfigurationException` for an API key shorter than 16
  characters, a prefix that is not an absolute `http://`/`https://` URI with the root
  path `/`, or a body limit outside `1..1_048_576`. It normalizes `Prefix` to a
  trailing slash. A prefix with a non-root path is rejected because routes are matched
  against `/v1/...` directly; present the API under a subpath only through a proxy that
  rewrites it.
- The default prefix binds **loopback only**. The package loads no certificate: an
  `https://` prefix works only when the OS HTTP stack already has one bound. Prefer
  terminating TLS upstream before exposing it.

### `BrokerManagementServer`

```csharp
public sealed class BrokerManagementServer : IAsyncDisposable
{
    public BrokerManagementServer(AmqpBrokerServer broker, BrokerManagementOptions options);
    public string Prefix { get; }                     // normalized, trailing slash
    public Task StartAsync(CancellationToken cancellationToken = default);
    public Task StopAsync(CancellationToken cancellationToken = default);
}
```

- The constructor validates the options; `StartAsync` binds the `HttpListener`, a
  second start throws `InvalidOperationException`, and `StopAsync` cancels accepting,
  stops the listener (which aborts accepted requests) and waits for their handlers to
  unwind. Lifecycle transitions are serialized, so a start racing a stop is safe and a
  concurrent `StopAsync` waits for the in-progress stop. `DisposeAsync` stops and
  closes.
- Every request requires `Authorization: Bearer <api-key>`. The key is hashed with
  SHA-256 and compared with `CryptographicOperations.FixedTimeEquals`; a missing or
  wrong key is `401` with `WWW-Authenticate: Bearer` and changes no state.
- Routing uses the request path with a trailing slash trimmed. Known paths with the
  wrong method return `405` with `Allow`; unknown paths return `404`. Errors are JSON
  and never contain stack traces. `HEAD` is accepted wherever `GET` is and writes no
  body.
- Request bodies are capped by `MaxRequestBodyBytes`: `Content-Length` is checked
  before reading, and the same limit is enforced during the read (including a chunked
  body with no `Content-Length`); an oversized body is `413` before JSON parsing.

| Method | Path | Body / query | Result |
|--------|------|--------------|--------|
| `GET`/`HEAD` | `/v1/health` | — | `200` `BrokerHealth` JSON (camelCase: `live`, `ready`, `detail`, `timestamp`, `activeConnections`, `activeChannels`, `queues`, `engine`) |
| `GET`/`HEAD` | `/v1/vhosts` | — | `200` `{"vhosts":[...]}` |
| `PUT` | `/v1/vhosts` | `{"name"}` | `201` `{"name","added":true}`; `200` with `added:false` when present |
| `DELETE` | `/v1/vhosts` | `?name=` | `204`; `404` absent; `409` vhost still holds topology |
| `GET`/`HEAD` | `/v1/users` | optional `?name=` | `200` `{"users":[...]}` or one user; `404` unknown |
| `PUT` | `/v1/users` | `{"name","password"\|"passwordHash"?,"permissions"}` | `201` created, `200` replaced |
| `DELETE` | `/v1/users` | `?name=` | `204`; `404` unknown |

- Vhost names travel in the JSON body or the `name` query value, never a path segment,
  so a name containing `/` round-trips through both.
- Vhost mutations delegate to `BrokerAccountStore.AddVhost`/`RemoveVhost`;
  `BrokerConfigurationException` maps to `400` and a non-empty removal
  `InvalidOperationException` maps to `409`.
- User `PUT` deserializes `name`, at most one of `password`/`passwordHash`, and the
  permission triples, then calls `BrokerAccountStore.SetUser`. It reports `201` when
  `FindUser` saw no prior account and `200` when it replaced one. Validation failures
  (`400`) leave the prior account untouched; a permission element that is null or has a
  null/empty `vhost` or a missing pattern is also `400`.
- Replacing an existing user may omit both credential forms: the stored credential is
  carried over, so a permission change does not rotate the password. Creating a user
  still requires exactly one credential form.
- User responses project a private view containing only `name` and `permissions`, so
  `Password`, `PasswordHash` and the PBKDF2 string never appear in a response body.
- An unexpected failure returns `500` and writes one `BrokerLogEvent.ManagementRequestFailed`
  entry at `Error` through `AmqpBrokerServer.Diagnostics.Log`; the request body, path
  and `Authorization` header are never included.

### Host registration

`RedisMQ.Hosting` references this package and registers the listener with a hosted
service that starts it after the broker and stops it before the broker:

```csharp
builder.Services.AddRedisMQBroker(builder.Configuration);
builder.Services.AddRedisMQManagement(builder.Configuration);   // RedisMQ:Management
```

`AddRedisMQManagement` binds a `BrokerManagementOptions` from the `Management`
subsection, applies the optional configure callback, and registers the server as a
singleton. Registration is idempotent (`TryAdd`), and an invalid key, prefix or body
limit fails host startup through `BrokerConfigurationException`. The management hosted
service is `BrokerManagementHostedService`; the listener starts only when the extension
is called, so installing `RedisMQ.Hosting` does not open a port by itself.

## Memory layer

### `IRouteEngine`

The synchronous seam between wire server and storage. `InMemoryEngine` is the system
of record; `RedisStreamRouteEngine` wraps it and mirrors mutations.

```csharp
public interface IRouteEngine
{
    ExchangeInfo?   GetExchange(string vhost, string name);
    ExchangeInfo?   DeclareExchange(ExchangeInfo exchange);
    QueueInfo?      GetQueue(string vhost, string name);
    QueueInfo?      DeclareQueue(QueueInfo queue);
    void            Bind(string vhost, string exchange, string queue, string routingKey,
                         FieldTable? arguments = null);
    void            Unbind(string vhost, string exchange, string queue, string routingKey);
    IReadOnlyList<string> RouteTo(ExchangeInfo exchange, in ContentProperties properties,
                                  string routingKey);
    EnqueueReceipt  Enqueue(string vhost, string queue, ContentProperties properties,
                            byte[] body, string exchange, string routingKey);
    ConsumeRegisterOutcome RegisterConsumer(string vhost, string queue, IQueueConsumer consumer);
    void            UnregisterConsumer(string vhost, string queue, string consumerTag);
    EngineDelta     Requeue(string vhost, string queue, InMemoryMessage message);
    EngineDelta     Acknowledge(string vhost, string queue, InMemoryMessage message);
    EngineDelta     Reject(string vhost, string queue, InMemoryMessage message);
    EngineDelta     Reap(DateTimeOffset now);
    GetClaimOutcome TryClaimForGet(string vhost, string queue,
                                   out InMemoryMessage? message, out int remaining);
    void            Nudge(string vhost, string queue);
    void            ReconcileConnection(string connectionId);
    void            RegisterExclusiveQueueOwner(string vhost, string queue, string connectionId);
}
```

**Declare contract** (`DeclareExchange` / `DeclareQueue`): creation-only
compare-and-set. On miss, store and return `null`. On hit, return the existing record
unchanged — never replaced. Concurrent first-declares are deterministic: exactly one
caller observes `null`.

**Bind contract**: `arguments` carries the binding arguments for a headers exchange
(`x-match` and header key/value pairs). Duplicate binds are a no-op preserving
insertion order. Routing is binding-insertion order, with `direct` exact match,
`fanout` all bindings, `topic` `*`/`#` wildcards, and `headers` `x-match=all|any`.

**Enqueue contract**: returns an `EnqueueReceipt`; the engine assigns the 1-based
monotonic envelope id and stores a defensive body copy per target. `Durable` completes
only after the durable store accepted the message.

**Requeue/Acknowledge/Reject/Reap** return an `EngineDelta` describing what the mirror
must do. Deltas order enqueues/mutations before removals.

### `EnqueueReceipt`

```csharp
public readonly record struct EnqueueReceipt(
    ulong EnvelopeId,
    ValueTask<bool> Durable,
    IReadOnlyList<ulong> DroppedEnvelopeIds,
    bool Rejected = false)
{
    public static EnqueueReceipt Immediate(ulong envelopeId,
                                           IReadOnlyList<ulong>? dropped = null);
    public static EnqueueReceipt OverflowRejected();
}
```

- `Durable` completes `true` only after the durable store accepted the message
  (Redis `XADD` returned). A memory-only engine returns an already-completed `true`
  because it makes no durability promise. It completes `false` when the store refused
  or could not write it. Await it at most once.
- `DroppedEnvelopeIds` lists messages evicted by `x-max-length` while landing this
  one.
- `Rejected` is the `x-overflow=reject-publish` verdict: no copy was stored,
  `EnvelopeId` is 0 and `Durable` is already `false`. Confirm mode nacks the publish;
  a non-confirm channel drops the copy silently.

### `EngineDelta` / `QueuedMessage` / `QueuedMessageRef`

```csharp
public sealed record QueuedMessage(string Vhost, string Queue, InMemoryMessage Message);
public sealed record QueuedMessageRef(string Vhost, string Queue, ulong EnvelopeId);

public sealed record EngineDelta(
    IReadOnlyList<QueuedMessage> Enqueued,
    IReadOnlyList<QueuedMessageRef> Removed,
    IReadOnlyList<(string Vhost, string Name)> DeletedQueues)
{
    public static EngineDelta Empty { get; }
}
```

One mutation expressed as durable-mirror operations. **Ordering contract:** enqueue /
mutate first, remove second — a crash between the two can duplicate a message but never
lose one.

### `InMemoryEngine`

```csharp
public sealed class InMemoryEngine : IRouteEngine, IEngineDiagnostics, IDisposable
{
    public InMemoryEngine(IReadOnlyList<string> vhosts, BrokerDiagnostics? diagnostics = null);
    // predeclares "" (default) and "amq.direct" exchanges per vhost
    public IEnumerable<string> QueueNamesOfVhost(string vhost);     // test introspection
    public IReadOnlyList<InMemoryMessage> PeekQueue(string queue);  // ready-only introspection
}
```

Also implements all `IRouteEngine` members. Thread-safe via a single `_lock`. Owns:

- Ready buffers, consumer registries and round-robin cursors (`InMemoryQueue`).
- Dead-lettering (`Reject` / `Requeue` overflow / expired messages) with `x-death`.
- The `LastUsed` map for `x-expires` idle accounting (in-memory only; restarts reset
  the clock).
- The `Reap(now)` sweep: idle queues first (deleted without dead-lettering), then
  ready-message expiry.
- `x-max-length` drop-oldest on enqueue and dead-letter copies, or `reject-publish`
  overflow refusal (counted as `redismq.messages.dropped{reason=reject_publish}`).

### `ExchangeInfo` / `QueueInfo`

```csharp
public sealed record ExchangeInfo(
    string Vhost, string Name, string Type,
    bool Durable = false, bool AutoDelete = false, bool Internal = false);

public sealed record QueueInfo(
    string Vhost, string Name,
    bool Durable = false, bool Exclusive = false, bool AutoDelete = false,
    TimeSpan? Expiration = null,
    int? MaxLength = null,
    string? DeadLetterExchange = null,
    string? DeadLetterRoutingKey = null,
    int? DeliveryLimit = null,
    QueueOverflow Overflow = QueueOverflow.DropHead);
```

- `Expiration` is the `x-expires` **idle duration**, not a deadline.
- `DeadLetterExchange` preserves the absent (`null`, no dead-lettering) versus
  explicitly empty (`""`, the default exchange) distinction.
- `DeliveryLimit` is `x-delivery-limit`.
- `Overflow` is the normalized `x-overflow` strategy (`DropHead` default or
  `RejectPublish`); absent and explicit `drop-head` compare equal on redeclare.

### `InMemoryMessage`

```csharp
public sealed record InMemoryMessage(
    ContentProperties Props,
    byte[] Body,
    string Exchange,
    string RoutingKey,
    ulong EnvelopeId,
    bool Redelivered = false,
    DateTimeOffset? Expiration = null,
    int DeliveryCount = 0);
```

- `EnvelopeId`: engine-global, monotonic, 1-based. Fan-out to N queues creates N
  messages with N ids.
- `Redelivered`: false on first delivery; set to `true` by `Requeue`.
- `Expiration`: absolute deadline derived from the AMQP relative `expiration`
  property at publish time. Preserved across requeue; cleared on dead-letter copies.
- `DeliveryCount`: incremented at claim time (delivery pump **and** basic.get), so a
  `basic.get` consumes one delivery-limit attempt. Requeue preserves the count and
  dead-letters when the count has reached the queue's limit.
- Body is a defensive copy — no aliasing.

### `InMemoryQueue`

Per-queue delivery state (internal). Ready buffer (FIFO), consumer registry
(registration order), round-robin cursor, wake-driven pump task, and expired-message
collection.

### `IQueueConsumer`

```csharp
public interface IQueueConsumer
{
    string ConsumerTag { get; }
    bool IsExclusive { get; }
    bool TryAdmitForDelivery(InMemoryMessage message);
    Task DrainDeliveryWritesAsync();
}
```

`TryAdmitForDelivery` performs the credit check, ledger registration and writer-job
scheduling synchronously under the engine gate. Returns `true` when admitted; `false`
when the channel has no credit (the message stays queued).

### `ConsumeRegisterOutcome`

| Value | Meaning |
|-------|---------|
| `Registered` | Consumer joined; pump armed. |
| `QueueNotFound` | Queue does not exist in vhost. |
| `ExclusiveHeld` | Exclusive consumer holds queue, or new consumer demands exclusivity on an occupied queue. |

### `GetClaimOutcome`

| Value | Meaning |
|-------|---------|
| `Claimed` | Head message popped; `message` and `remaining` are meaningful. |
| `QueueNotFound` | Queue does not exist. |
| `ExclusiveHeld` | Exclusive consumer holds the queue; basic.get refused. |
| `Empty` | No ready message → get-empty path. |

---

## Redis layer

### `RedisStreamRouteEngine`

```csharp
public sealed class RedisStreamRouteEngine : IRouteEngine, IEngineDiagnostics, IAsyncDisposable
{
    public RedisStreamRouteEngine(
        IDatabase? redis,
        IReadOnlyList<string> vhosts,
        bool replayOnStart = true,
        int drainerCapacity = 1024,
        bool enforceEvictionGate = true,
        BrokerDiagnostics? diagnostics = null,
        int drainerBatchSize = 256,
        RedisMirrorPolicy? mirrorPolicy = null,
        RedisCapabilityOptions? capabilityOptions = null);

    public RedisCapabilities? Capabilities { get; }

    public ValueTask DisposeAsync();
}
```

- `redis == null` → memory-only; no drainer starts, every write stays local, and
  `Capabilities` is null.
- `replayOnStart` rebuilds topology and ready queues from Redis before serving.
- `drainerCapacity` bounds the write-behind queue; a full queue means
  `Enqueue` refuses the publish **before** touching memory.
- `drainerBatchSize` bounds one pipelined drainer batch (clamped to capacity).
- `enforceEvictionGate: true` (default) applies the profile-aware startup durability
  gate using `capabilityOptions`; `false` disables the gate entirely. Unsafe
  eviction, missing AOF in Standard, self-managed cluster non-AOF and probe failures
  are refused by default and throw `BrokerConfigurationException`.
- `capabilityOptions` carries an optional explicit `Profile` override and the
  `DurabilityPolicy` (`Refuse` default, `Warn` logs `RedisDurabilityWarning`, `Off`
  skips the gate). See [Capability profiles](#capability-profiles).
- `mirrorPolicy` sets publish admission (`FailFast` by default), bounded transient
  retries and automatic topology recovery. See `RedisMirrorPolicy` below.
- One background drainer serializes every Redis write. `Enqueue` returns a receipt
  whose `Durable` completes when its `XADD` returns.
- `MirrorDelta` converts `EngineDelta`s into one drainer batch, resolving removed
  envelope ids to stream ids **before** enqueuing so a requeue cannot overwrite the
  old id's map entry.
- Replay collapses crash-window duplicates by envelope id (higher delivery count wins;
  tie → later stream id) and `XDEL`s the stale copies.
- The drainer ensures one consumer group per queue (`redismq:<vhost>:<queue>`, created
  at `$` with `MKSTREAM`; `BUSYGROUP` is benign), folded into the queue declaration's
  drainer step and re-ensured after replay. `NOGROUP` during a sweep re-requests
  creation instead of counting a failure. Consumer registration/unregistration is
  memory-only and not mirrored; auto-delete queue deletion is mirrored.
- A reclaim scheduler runs every `ReclaimInterval` (default 30 s, clamped 10 s–1 h) and
  is awaited on dispose. Each queue is swept independently: `XREADGROUP` with a
  per-engine unique consumer name and no `BLOCK` places new entries in the PEL, then
  idle pending entries are claimed with `XAUTOCLAIM` (cursor `0-0` paginated) or
  `XCLAIM` (paged `XPENDING`, chunked claims) according to
  `Capabilities.ReclaimCommand`. Claimed entries are replayed only when their envelope
  id is absent from the queue's ready/in-flight set; per-queue failures increment
  `ReclaimFailures`, update `LastReclaimFailureUtc`, emit
  `RedisReclaimFailed`/`redismq.redis.reclaim.failures`, and do not fault the scheduler.
- Auto-delete queues are removed from memory by `InMemoryEngine.UnregisterConsumer`
  when their last consumer cancels, and the Redis engine mirrors a `DeleteQueue` for
  them. `ReconcileConnection` deletes only exclusive queues owned by that connection id
  (`RegisterExclusiveQueueOwner`); a requeue for a deleted queue settles as a removal
  instead of resurrecting an orphan delivery.

### Capability profiles

```csharp
public enum RedisDeploymentProfile { Standard, Managed, Serverless, Cluster }

public enum RedisDurabilityPolicy { Refuse, Warn, Off }

public enum RedisDurabilityIssueKind
{
    ProbeFailed,
    Eviction,
    MissingAof,
    ClusterNonAof,
}

public sealed record RedisDurabilityIssue(RedisDurabilityIssueKind Kind, string Detail);

public sealed record RedisCapabilityOptions
{
    public RedisDeploymentProfile? Profile { get; init; }
    public RedisDurabilityPolicy DurabilityPolicy { get; init; } = RedisDurabilityPolicy.Refuse;
}

public sealed record RedisCapabilities
{
    public RedisDeploymentProfile Profile { get; init; }
    public bool Experimental { get; init; }
    public string? Provider { get; init; }
    public string? RedisVersion { get; init; }
    public bool? VersionAtLeast7 { get; init; }
    public bool? ClusterEnabled { get; init; }
    public string? ClusterState { get; init; }
    public bool? ConfigAccessible { get; init; }
    public string? MaxMemoryPolicy { get; init; }
    public bool? AofEnabled { get; init; }
    public string? AofFsync { get; init; }
    public TimeSpan? AofAckWindow { get; init; }
    public bool? BlockingCommandsSupported { get; init; }
    public bool? LuaSupported { get; init; }
    public bool? AutoClaimSupported { get; init; }
    public string? ProbeError { get; init; }
    public DateTimeOffset? ProbedAtUtc { get; init; } // when the probe ran
    public string ReclaimCommand { get; }          // XAUTOCLAIM only when confirmed, else XCLAIM
    public bool UsesBlockingCommands { get; }     // always false
    public bool UsesLua { get; }                  // always false
    public bool PersistenceGovernedByService { get; }
}

public static class RedisCapabilityProbe
{
    public static RedisCapabilities Probe(
        IDatabase redis,
        RedisDeploymentProfile? profileOverride = null);
}

public static class RedisDurabilityGate
{
    public static IReadOnlyList<RedisDurabilityIssue> Evaluate(RedisCapabilities capabilities);
}
```

`RedisCapabilityProbe.Probe` reads endpoint host, `INFO` server/persistence/memory,
`CLUSTER INFO`, `CONFIG GET` (`maxmemory-policy`, `appendonly`, `appendfsync`) and
`COMMAND INFO` (`BLPOP`, `EVAL`, `XAUTOCLAIM`). Each step tolerates server errors;
connection failures leave the affected facts unknown (including `ConfigAccessible`)
and become a sanitized `ProbeError`. Profile precedence is explicit override, Cluster,
Serverless (Upstash), Managed (cloud provider or restricted `CONFIG`), Standard.
Managed/Serverless and cloud-provider deployments are experimental.
`RedisDurabilityGate.Evaluate` reports `ProbeFailed`, `Eviction` (non-`noeviction`),
`MissingAof` (Standard without AOF or `appendfsync no`), and `ClusterNonAof`
(non-service-governed cluster without AOF); `Enforce` applies `Refuse`/`Warn`/`Off`.

| Profile | Triggers | Durability contract |
|---------|----------|---------------------|
| **Standard** | Self-managed standalone Redis/Valkey | Requires `noeviction` and AOF (`everysec` = 1 s ack window, `always` = 0); refuses missing AOF/`fsync no`. |
| **Managed** | ElastiCache, Memorystore, Azure Cache, Redis Cloud or restricted `CONFIG` | Service governs persistence; `CONFIG` restrictions tolerated and AOF checks skipped; unsafe visible eviction is still refused. Experimental. |
| **Serverless** | Upstash-class endpoint | Non-blocking, Lua-free; service-governed persistence; `XAUTOCLAIM` only when confirmed (`>= 6.2` or `COMMAND INFO`), else `XCLAIM`. Experimental. |
| **Cluster** | Cluster mode enabled / `CLUSTER INFO` state | Hash-tagged per-queue and topology keys; no Lua or cross-slot statements. Self-managed clusters require AOF; cloud-provider or `CONFIG`-restricted clusters are service-governed. |

### `RedisMirrorPolicy`

```csharp
public enum RedisFailurePolicy { FailFast, BestEffort }

public sealed record RedisMirrorPolicy
{
    public RedisFailurePolicy FailurePolicy { get; init; } = RedisFailurePolicy.FailFast;
    public int RetryCount { get; init; } = 3;
    public TimeSpan RetryDelay { get; init; } = TimeSpan.FromMilliseconds(100);
    public bool ResyncTopologyOnReconnect { get; init; } = true;
    public TimeSpan ResyncInterval { get; init; } = TimeSpan.FromSeconds(1);
    public TimeSpan ReclaimInterval { get; init; } = TimeSpan.FromSeconds(30);
}
```

- `FailFast` refuses a publish before it enters memory while the multiplexer is
  disconnected. `BestEffort` keeps the memory-first path and nacks on mirror failure.
- `RetryCount` (clamped 0..5) and `RetryDelay` (clamped 0..1 s) bound exponential
  retries for `RedisConnectionException` and `RedisTimeoutException`.
- `ResyncTopologyOnReconnect` and `ResyncInterval` (clamped 100 ms..1 min) control the
  scheduler that rebuilds each vhost's topology stream after a failed or dropped
  topology write.

### `RedisKeys`

Cluster-safe key layout. Every queue key is hash-tagged so a queue's keys share a
cluster slot; no cross-slot commands are used.

| Member | Key / value |
|--------|-------------|
| `RedisKeys.TopologyKey(vhost)` | `{mq:top:<vhost>}` — declare/bind/unbind/delete log |
| `RedisKeys.TopologyResyncKey(vhost)` | `{mq:top:<vhost>}:resync` — temp key for an atomic rebuild |
| `RedisKeys.QueueKey(vhost, queue)` | `{mq:q:<vhost>:<queue>}` — ready-message stream |
| `RedisKeys.QueueField.*` | `env`, `ex`, `rk`, `body`, `props`, `expires-at`, `delivery-count`, `redelivered` |
| `RedisKeys.TopologyField.*` | `op`, `entity`, `kind`, `vhost`, `name` |

`props` stores the AMQP **wire-form** content properties, not JSON.

---

## Codec layer

### `ByteReader`

`ref struct` big-endian reader over `ReadOnlySpan<byte>`.

```csharp
public readonly struct ByteReader
{
    public ByteReader(ReadOnlySpan<byte> buffer);
    public int Offset { get; }
    public int Remaining { get; }
    public byte ReadOctet();
    public ushort ReadUShort();
    public short ReadShort();
    public int ReadLong();
    public long ReadLongLong();
    public string ReadShortstr();
    public byte[] ReadLongstr();
    public bool ReadBit();
    public DateTimeOffset ReadTimestamp();
    public bool TryReadFieldTable(out FieldTable table);
    internal bool TryReadFieldArray(int depth, out FieldValue[] items);
}
```

All reads throw `AmqpDecodeException` on truncation. Non-bit reads resynchronize the
bit cursor.

### `ByteWriter`

```csharp
public sealed class ByteWriter
{
    public ByteWriter();
    public int Length { get; }
    public byte[] ToArray();
    public void WriteOctet(byte value);
    public void WriteUShort(ushort value);
    public void WriteShort(short value);
    public void WriteLong(int value);
    public void WriteLongLong(long value);
    public void WriteShortstr(string value);
    public void WriteLongstr(ReadOnlySpan<byte> value);
    public void WriteRaw(ReadOnlySpan<byte> value);
    public void WriteBits(params bool[] bits);
    public void WriteFieldTable(FieldTable table);
    public void WriteTimestamp(DateTimeOffset value);
}
```

### `FieldTable` / `FieldValue`

Ordered map of shortstr keys to typed field values. Wire letters:

| Letter | Type | CLR type | Factory |
|--------|------|----------|---------|
| `t` | boolean | `bool` | `FieldValue.From(bool)` |
| `b` | signed-8 | `sbyte` | `FieldValue.From(sbyte)` |
| `B` | unsigned-8 | `byte` | `FieldValue.From(byte)` |
| `s` | signed-16 | `short` | `FieldValue.From(short)` |
| `u` | unsigned-16 | `ushort` | `FieldValue.From(ushort)` |
| `I` | signed-32 | `int` | `FieldValue.From(int)` |
| `l` | signed-64 | `long` | `FieldValue.From(long)` |
| `L` | unsigned-64 | `ulong` | `FieldValue.From(ulong)` |
| `f` | float | `float` | `FieldValue.From(float)` |
| `d` | double | `double` | `FieldValue.From(double)` |
| `D` | decimal | `decimal` | `FieldValue.From(decimal)` |
| `S` | long string | `string` | `FieldValue.From(string)` |
| `x` | long binary | `byte[]` | `FieldValue.From(byte[])` |
| `T` | timestamp | `DateTimeOffset` | `FieldValue.From(DateTimeOffset)` |
| `F` | nested table | `FieldTable` | `FieldValue.From(FieldTable)` |
| `A` | array | `FieldValue[]` | `FieldValue.List(...)` |
| `V` | null | `null` | `FieldValue.Null` |

`FieldTable : IReadOnlyDictionary<string, FieldValue>`. Insertion order preserved on
the wire; duplicate key replaces value in place.

### `AmqpFrame` / `FrameDecoder` / `FrameWriter`

```csharp
public sealed record AmqpFrame(byte Type, ushort Channel, ReadOnlyMemory<byte> Payload);

public static class FrameDecoder
{
    public static DecodeMode ReadFrames(ref ReadOnlySequence<byte> buffer,
                                        List<AmqpFrame> frames, uint negotiatedFrameMax);
}

public static class FrameWriter
{
    public static void WriteMethod(ref ByteWriter writer, ushort channel,
                                   ushort classId, ushort methodId, ReadOnlySpan<byte> args);
    public static void WriteContentHeader(ref ByteWriter writer, ushort channel,
                                          ushort classId, long bodySize, ContentProperties properties);
    public static void WriteBody(ref ByteWriter writer, ushort channel,
                                 ReadOnlySpan<byte> body, uint frameMax);
}
```

Constants: `FrameMethod=1`, `FrameHeader=2`, `FrameBody=3`, `FrameHeartbeat=8`,
`FrameEnd=0xCE`, `FrameOverhead=8`, `FrameMinSize=4096`.

### `ContentHeaderCodec` / `ContentProperties`

```csharp
public sealed record ContentProperties(
    string? ContentType = null, string? ContentEncoding = null, FieldTable? Headers = null,
    byte? DeliveryMode = null, byte? Priority = null, string? CorrelationId = null,
    string? ReplyTo = null, string? Expiration = null, string? MessageId = null,
    DateTimeOffset? Timestamp = null, string? Type = null, string? UserId = null,
    string? AppId = null, string? ClusterId = null);

public static class ContentHeaderCodec
{
    public static ContentHeader Read(ref ByteReader reader);
    public static void Write(ByteWriter writer, ushort classId, long bodySize,
                             ContentProperties properties);
}

public sealed record ContentHeader(ushort ClassId, ushort Weight, long BodySize,
                                  ContentProperties Properties);
```

### `MethodCodec` / `AmqpMethod` / `MethodRegistry`

```csharp
public sealed class AmqpMethod
{
    public AmqpMethod(MethodSchema schema);
    public MethodSchema Schema { get; }
    public ushort ClassId => Schema.ClassId;
    public ushort MethodId => Schema.MethodId;
    public object? Get(string name);
    public void Set(string name, object? value);
}

public static class MethodCodec
{
    public static AmqpMethod ReadMethod(ref ByteReader reader, MethodSchema schema);
    public static void WriteMethod(ref ByteWriter writer, in AmqpMethod method);
}

public static class MethodRegistry
{
    public static IReadOnlyList<MethodSchema> All { get; }
    public static MethodSchema? Schema(int classId, ushort methodId);
    public static bool TryGetByName(string fullName, out MethodSchema? schema);
    public static IReadOnlyList<ContentProperty>? ContentProperties(int classId);
}
```

`MethodSchema(classId, methodId, name, direction, fields)` with `HasContent` init-only
property. `AmqpField(name, wireType)`.

### `AmqpConstants`

```csharp
public static class AmqpConstants
{
    public const ushort ContentTooLarge = 311;
    public const ushort NoRoute = 312;
    public const ushort AccessRefused = 403;
    public const ushort NotFound = 404;
    public const ushort ResourceLocked = 405;
    public const ushort PreconditionFailed = 406;
    public const ushort ConnectionForced = 320;
    public const ushort InvalidPath = 402;
    public const ushort FrameError = 501;
    public const ushort SyntaxError = 502;
    public const ushort ChannelError = 504;
    public const ushort UnexpectedFrame = 505;
    public const ushort NotAllowed = 530;
    public const ushort NotImplemented = 540;
    public const ushort InternalError = 541;
}
```

### Exceptions

| Exception | When |
|-----------|------|
| `AmqpDecodeException` | Wire data truncated or unparseable |
| `AmqpEncodeException` | CLR value not expressible in AMQP wire form |
| `AmqpProtocolException` | Hard protocol error (bad 0xCE, oversize frame, unknown type) |
| `BrokerConfigurationException` | Invalid broker/engine configuration at startup |

---

## Transport layer

### `IListenerTransport`

```csharp
public interface IListenerTransport
{
    int? AnnouncedPort => null;
    ValueTask<TransportSide?> AcceptAsync(CancellationToken cancellationToken = default);
}
```

Null return = listener closed (accept stream ends). `AnnouncedPort` is the concrete
bound port (`null` for portless in-proc transports).

### `TransportSide`

```csharp
public sealed class TransportSide
{
    public PipeReader Reader { get; }
    public PipeWriter Writer { get; }
    public async ValueTask CompleteAsync(); // idempotent
}
```

### `TransportPair`

In-proc duplex pair for unit tests:

```csharp
public static class TransportPair
{
    public static TransportPair Create(); // { TransportClient, TransportServer }
}
```

### `SocketListener`

Real TCP `IListenerTransport`:

```csharp
public sealed class SocketListener : IListenerTransport, IAsyncDisposable
{
    public SocketListener(int announcedPort); // 0 → OS-assigned
    public int AnnouncedPort { get; }
    public ValueTask<TransportSide?> AcceptAsync(CancellationToken ct = default);
    public ValueTask DisposeAsync();
}
```

- Dual-mode IPv6 bind (`::1` + `127.0.0.1`) with IPv4 fallback (`SocketBinder`).
- Wraps accepted `Socket` in `NetworkStream` → `PipeReader`/`PipeWriter`.

### `TlsSocketListener`

```csharp
public sealed class TlsSocketListener : IListenerTransport, IAsyncDisposable
{
    public TlsSocketListener(BrokerTlsOptions options, BrokerDiagnostics? diagnostics = null);
    public int AnnouncedPort { get; }
    public void ReloadCertificate();
    public ValueTask<TransportSide?> AcceptAsync(CancellationToken ct = default);
    public ValueTask DisposeAsync();
}
```

- Loads and owns its `BrokerCertificate`; `DisposeAsync` releases both socket and
  certificate. After disposal a manual reload throws `ObjectDisposedException`.
- A failed, timed-out or mTLS-rejected handshake disposes only that socket; the
  accept stream continues. Only cancellation/listener disposal ends the stream.
- Each handshake records `redismq.tls.handshakes` and
  `redismq.tls.handshake.duration` (tagged `result=success|failure`); a failure logs
  `TlsHandshakeFailed` at **Debug** with only the exception type.
- `ReloadCertificate()` loads a complete replacement from the configured paths and
  swaps it in for new handshakes without stopping the listener. A failed load throws
  `BrokerConfigurationException` and leaves the current certificate serving. Reloads
  are serialized by an internal lock that the handshake path never takes.

### `BrokerCertificate`

```csharp
public sealed class BrokerCertificate : IDisposable
{
    public X509Certificate2 Certificate { get; }
    public static BrokerCertificate Load(BrokerTlsOptions options);
    public SslServerAuthenticationOptions CreateAuthenticationOptions();
    public void Dispose();
}
```

Loads PFX or PEM material, validates that a private key is present, and (for mutual
TLS) imports the CA bundle used to chain client certificates. The TLS listener calls it
at startup and on every reload; it is the only PFX/PEM/CA loader.

### `BrokerListeners`

```csharp
public static class BrokerListeners
{
    public static IReadOnlyList<IListenerTransport> Create(
        BrokerServerOptions options,
        BrokerDiagnostics? diagnostics = null);
}
```

- Adds `SocketListener(options.Port)` when `options.Port >= 0`.
- Adds `TlsSocketListener(options.Tls, diagnostics)` when
  `options.Tls is { Enabled: true }`.
- If a later listener fails to bind (for example a bad certificate), already-bound
  listeners are disposed before the exception propagates. The caller owns the
  returned listeners.

---

## Diagnostics and observability

The library emits BCL diagnostics; the host owns HTTP endpoints, exporters and
dashboard wiring. No HTTP server, Prometheus writer or new package dependency is
added. The supported production shape is **one shared `BrokerDiagnostics` per
process**, passed to both the engine and the server, so every measurement carries the
same `broker.instance` tag.

### `BrokerDiagnostics`

```csharp
public sealed class BrokerDiagnostics : IDisposable
{
    public const string SourceName = "RedisMQ.Broker";

    public BrokerDiagnostics(
        string? instanceId = null,
        IBrokerLogSink? logSink = null,
        string? serviceVersion = null);

    public string InstanceId { get; }
    public Meter Meter { get; }
    public ActivitySource ActivitySource { get; }
    public IBrokerLogSink Log { get; }
    public void Dispose();
}
```

`Meter` and `ActivitySource` are both named `RedisMQ.Broker`; subscribe a
`MeterListener` or an OpenTelemetry exporter to that name. A null `instanceId` gets a
random 8-hex value; a null `logSink` uses `NullBrokerLogSink.Instance`.

### Logging seam

```csharp
public enum BrokerLogLevel { Trace, Debug, Information, Warning, Error, Critical }

public enum BrokerLogEvent
{
    ServerStarted, ServerStopped, ListenerFailed, ReaperFailed,
    ConnectionOpened, ConnectionClosed, AuthenticationFailed, VhostAccessDenied,
    ChannelOpened, ChannelClosed, PermissionDenied, PublishRefused,
    PublishUnroutable, ConfirmNack, ConfirmTimeout, DeliveryFailed,
    DeadLetterDropped, QueueExpired, MessageExpired, RedisMirrorFailed,
    RedisMirrorRecovered, DrainerSaturated, TlsHandshakeFailed,
    RedisTopologyResynced, RedisTopologyResyncFailed,
    TlsCertificateReloaded, TlsCertificateReloadFailed,
    ManagementRequestFailed, ConnectionRefused,
    RedisProfileDetected, RedisDurabilityWarning,
}

public readonly record struct BrokerLogEntry(
    BrokerLogLevel Level,
    BrokerLogEvent Event,
    string Message,
    Exception? Exception = null,
    IReadOnlyList<KeyValuePair<string, object?>>? Data = null);

public interface IBrokerLogSink
{
    bool IsEnabled(BrokerLogLevel level);
    void Log(in BrokerLogEntry entry);
}

public sealed class NullBrokerLogSink : IBrokerLogSink
{
    public static readonly NullBrokerLogSink Instance;
}
```

Call sites test `IsEnabled` before building a message, and `BrokerDiagnostics`
swallows sink exceptions. The event id is the stable contract; message text is not.
Secrets and message contents never appear in an entry.

### Health snapshot

```csharp
public sealed record QueueSnapshot(
    string Vhost, string Name, int Ready, int Consumers, int Unacked = 0);

public sealed record EngineHealth(
    string Kind,
    bool Durable,
    bool? RedisConnected,
    long DrainerDepth,
    long MirrorFailures,
    long MirrorDropped,
    DateTimeOffset? LastMirrorFailureUtc,
    DateTimeOffset? LastMirrorDropUtc,
    string? LastError)
{
    public string MirrorState { get; init; } = "healthy";
    public bool TopologyResyncPending { get; init; }
    public DateTimeOffset? LastRecoveryUtc { get; init; }
    public string? Profile { get; init; }
    public bool? ProfileExperimental { get; init; }
    public DateTimeOffset? ProbedAtUtc { get; init; }
    public long ReclaimFailures { get; init; }
    public DateTimeOffset? LastReclaimUtc { get; init; }
    public DateTimeOffset? LastReclaimFailureUtc { get; init; }
}

public sealed record BrokerHealth(
    bool Live,
    bool Ready,
    string? Detail,
    DateTimeOffset Timestamp,
    int ActiveConnections,
    int ActiveChannels,
    IReadOnlyList<QueueSnapshot> Queues,
    EngineHealth Engine);

public interface IEngineDiagnostics
{
    EngineHealth GetEngineHealth();
    IReadOnlyList<QueueSnapshot> QueueSnapshots();
}
```

- `Live`: started and every accept loop healthy. A server with no listeners is live.
- `Ready`: live **and** the engine ready. The memory engine is always ready with
  `Durable=false`; a Redis engine with a null `IDatabase` is ready and memory-only; a
  Redis engine with a database is ready only while `IDatabase.Multiplexer.IsConnected`
  is true. A disconnected Redis makes the broker not ready and sets `Detail` to the
  last sanitized mirror error (or `"redis disconnected"`).
- `Queues` comes from `IEngineDiagnostics.QueueSnapshots()`; `GetHealth()` overlays the
  server runtime's per-queue unacked count and prunes entries for deleted queues.
- `Engine.MirrorState` is `memory-only`, `disconnected`, `recovering`, `degraded` or
  `healthy`; `TopologyResyncPending` says a rebuild is owed, and `LastRecoveryUtc` is
  the last cleared failure episode or successful rebuild.
- `Engine.Profile` is the lowercase probed profile (`standard`, `managed`,
  `serverless` or `cluster`; null for memory-only or a failed probe) and
  `ProfileExperimental` is the matching experimental flag (also null when no
  profile was successfully probed). `ProbedAtUtc` is when the probe ran (null for
  memory-only), `ReclaimFailures` counts failed reclaim sweeps, and
  `LastReclaimUtc`/`LastReclaimFailureUtc` timestamp the last completed sweep and the
  last failure. `Capabilities.ProbedAtUtc` exposes the same probe timestamp on the
  Redis layer.
- A third-party engine that does not implement `IEngineDiagnostics` reports
  `Kind="custom"`, `Durable=false` and an empty queue list.

### Metric catalog

Every instrument also carries `broker.instance`. Durations are seconds.

| Instrument | Type | Unit | Tags |
|---|---|---|---|
| `redismq.connections.opened` | Counter | `{connection}` | `listener` |
| `redismq.connections.closed` | Counter | `{connection}` | `reason` |
| `redismq.connections.active` | ObservableGauge | `{connection}` | — |
| `redismq.connections.authenticated` | Counter | `{connection}` | — |
| `redismq.channels.opened` | Counter | `{channel}` | `vhost` |
| `redismq.channels.closed` | Counter | `{channel}` | `vhost`, `reason` |
| `redismq.channels.active` | ObservableGauge | `{channel}` | — |
| `redismq.auth.failures` | Counter | `{failure}` | `reason` |
| `redismq.vhost.refusals` | Counter | `{refusal}` | `reason` |
| `redismq.permission.denials` | Counter | `{denial}` | `operation` |
| `redismq.tls.handshakes` | Counter | `{handshake}` | `result` |
| `redismq.tls.handshake.duration` | Histogram | `s` | `result` |
| `redismq.tls.certificate.reloads` | Counter | `{attempt}` | `result` |
| `redismq.publishes` | Counter | `{message}` | `vhost`, `exchange`, `exchange_type`, `outcome` |
| `redismq.publish.size` | Histogram | `By` | `vhost` |
| `redismq.confirms` | Counter | `{confirm}` | `outcome` |
| `redismq.confirm.duration` | Histogram | `s` | `outcome` |
| `redismq.deliveries` | Counter | `{message}` | `vhost`, `queue`, `auto_ack` |
| `redismq.settlements` | Counter | `{settlement}` | `vhost`, `queue`, `kind`, `method` |
| `redismq.messages.ready` | ObservableGauge | `{message}` | `vhost`, `queue` |
| `redismq.consumers` | ObservableGauge | `{consumer}` | `vhost`, `queue` |
| `redismq.messages.unacked` | ObservableGauge | `{message}` | `vhost`, `queue` |
| `redismq.messages.dropped` | Counter | `{message}` | `vhost`, `queue`, `reason` |
| `redismq.messages.expired` | Counter | `{message}` | `vhost`, `queue` |
| `redismq.queues.expired` | Counter | `{queue}` | `vhost` |
| `redismq.messages.deadlettered` | Counter | `{message}` | `vhost`, `queue`, `reason` |
| `redismq.deadletters.dropped` | Counter | `{message}` | `vhost`, `queue`, `reason` |
| `redismq.reaper.sweeps` | Counter | `{sweep}` | — |
| `redismq.reaper.duration` | Histogram | `s` | — |
| `redismq.reaper.failures` | Counter | `{failure}` | — |
| `redismq.redis.mirror.commands` | Counter | `{command}` | `kind`, `outcome` |
| `redismq.redis.mirror.duration` | Histogram | `s` | `kind` |
| `redismq.redis.mirror.batch.size` | Histogram | `{command}` | — |
| `redismq.redis.mirror.dropped` | Counter | `{command}` | `kind`, `reason` |
| `redismq.redis.drainer.depth` | ObservableGauge | `{command}` | — |
| `redismq.redis.drainer.saturated` | Counter | `{publish}` | — |
| `redismq.redis.publish.refused` | Counter | `{publish}` | `reason` |
| `redismq.redis.mirror.retries` | Counter | `{retry}` | `kind` |
| `redismq.redis.topology.resyncs` | Counter | `{resync}` | `outcome` |
| `redismq.redis.replay.messages` | Counter | `{message}` | — |
| `redismq.redis.replay.failures` | Counter | `{failure}` | — |
| `redismq.redis.reclaim.entries` | Counter | `{entry}` | `outcome` (`replayed`/`duplicate`) |
| `redismq.redis.reclaim.failures` | Counter | `{failure}` | `vhost`, `queue` |

Publish outcomes are `routed`, `unroutable`, `mandatory_return`, `rejected`, `refused`
and `error`; confirm outcomes are `ack`, `nack` and `timeout`; settlement `kind` is
`ack`/`requeue`/`reject` and `method` is `ack`/`nack`/`reject`. `redismq.messages.dropped`
uses `reason=max_length` for drop-head evictions and `reason=reject_publish` for an
`x-overflow=reject-publish` refusal. The Redis wrapper emits mirror/replay metrics only;
the inner memory engine emits the message-level counters.

### Tracing

Only two in-process spans are produced, both from the `RedisMQ.Broker` activity
source: `amqp.publish` (producer) and `amqp.deliver` (consumer). Neither propagates
`traceparent` across the wire. A publish span carries both the dispatch outcome
(`redismq.publish.outcome`) and the final confirm outcome (`redismq.outcome`).

---

## Conformance test dependencies

`tests/RedisMQ.Conformance` uses:
- `RabbitMQ.Client` 7.2.2 (real client over TCP/TLS)
- `xunit.v3` 4.0.2, `Microsoft.NET.Test.Sdk` 18.11.0

`tests/RedisMQ.Broker.Tests` uses:
- `xunit.v3` 4.0.2, `Microsoft.NET.Test.Sdk` 18.11.0
- `fixtures/rabbitmq-codegen.json` (canonical AMQP 0-9-1 codegen, committed for offline CI)

`tests/RedisMQ.Redis.Tests` uses:
- `StackExchange.Redis` (via the `RedisMQ.Redis` project)
- A Redis server on `localhost:6379`; tests skip when it is unreachable

## Build requirements

- .NET 10 SDK (`net10.0` target)
- `Nullable=enable`, `LangVersion=latest`, `ImplicitUsings=enable`
- Core project: zero `PackageReference`s
- Test projects: xunit v3 + Test SDK
- Redis project: StackExchange.Redis only
