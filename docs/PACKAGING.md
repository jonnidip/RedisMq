# Packaging and Hosting

How to consume RedisMQ as NuGet packages, configure a host from `IConfiguration`, and
run the container image. The runnable reference is
[`samples/RedisMQ.Host`](../samples/RedisMQ.Host).

## Packages

| Package | Contents | Dependencies |
|---------|----------|--------------|
| `RedisMQ.Broker` | Core broker: codec, protocol, transport, server, in-memory engine, diagnostics. | None. |
| `RedisMQ.Redis` | `RedisStreamRouteEngine`: the Redis Streams write-ahead log and startup replay. | `RedisMQ.Broker`, StackExchange.Redis. |
| `RedisMQ.Hosting` | `IConfiguration` binding, DI registration and the hosted-service lifecycle. | `RedisMQ.Broker`, `RedisMQ.Redis`, `RedisMQ.Management`, Microsoft.Extensions.*. |
| `RedisMQ.Management` | Optional API-key-protected HTTP JSON management API over `AmqpBrokerServer.Accounts` and `GetHealth()`. | `RedisMQ.Broker` (BCL `HttpListener`/`System.Text.Json` only). |

```bash
# The packages are built locally; nothing is published to nuget.org yet.
dotnet pack RedisMQ.sln -c Release -o artifacts
dotnet add package RedisMQ.Hosting --prerelease --source ./artifacts
```

Add `RedisMQ.Broker` alone for an embedded in-memory broker, or `RedisMQ.Redis` when the
host constructs the engine directly. `RedisMQ.Hosting` is the batteries-included entry
point for a generic host or ASP.NET Core app.

## Minimal host

```csharp
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Server;
using RedisMQ.Hosting;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);
builder.Services.AddRedisMQBroker(builder.Configuration);

WebApplication app = builder.Build();

app.MapGet("/livez", (AmqpBrokerServer server) =>
{
    BrokerHealth health = server.GetHealth();
    return health.Live ? Results.Ok() : Results.StatusCode(503);
});

app.MapGet("/healthz", (AmqpBrokerServer server) =>
{
    BrokerHealth health = server.GetHealth();
    return Results.Json(health, statusCode: health.Ready ? 200 : 503);
});

// RunAsync, not Run: RedisStreamRouteEngine is IAsyncDisposable-only.
await app.RunAsync();
```

`AddRedisMQBroker(services, configuration, sectionName = "RedisMQ", configure = null)`
binds the section, applies the optional delegate, and registers:

- `RedisMqOptions` and `BrokerServerOptions`
- `BrokerDiagnostics`, forwarded to `ILoggerFactory` when the host provides one
- `IRouteEngine` — `InMemoryEngine` when `Redis:ConnectionString` is empty, otherwise
  `RedisStreamRouteEngine`
- `IReadOnlyList<IListenerTransport>` from `BrokerListeners.Create`
- `AmqpBrokerServer`
- exactly one `IHostedService`, which validates configuration, starts the server, and
  owns stop/dispose

Calling it twice is safe: every registration is `TryAdd`/`TryAddEnumerable`, so services
are not duplicated. The host owns the HTTP surface; RedisMQ ships no `/healthz`,
`/metrics` or exporter. Map `GetHealth()` yourself, as above. The optional
`RedisMQ.Management` package is separate and exposes only its own `/v1/*` admin JSON.

### Lifecycle

`RedisStreamRouteEngine` implements `IAsyncDisposable` only. A host must dispose its
service provider asynchronously, which means `await host.RunAsync()` or
`await app.RunAsync()` rather than the synchronous `Run()`. Disposing the provider
synchronously throws because the engine has no synchronous dispose path.

The hosted service is idempotent: a second `StopAsync` (including the stop performed by
`DisposeAsync`) is harmless, and it also stops cleanly when startup never ran.

## HTTP management API

Add the optional package when the host wants an HTTP JSON surface over the live account
store instead of writing endpoints itself:

```bash
dotnet add package RedisMQ.Management --prerelease --source ./artifacts
```

Inside a generic host, register the broker and then the management listener; the
hosted service starts it after the broker and stops it before the broker:

```csharp
builder.Services.AddRedisMQBroker(builder.Configuration);
builder.Services.AddRedisMQManagement(builder.Configuration);   // binds RedisMQ:Management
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

Without the host, construct it directly. The key is required and must be at least 16
characters; the default prefix binds loopback only. `Validate()` runs in the constructor.

```csharp
using RedisMQ.Management;

// The key is required and must be at least 16 characters; the default prefix
// binds loopback only. Validate() runs in the constructor.
var managementOptions = new BrokerManagementOptions
{
    ApiKey = builder.Configuration["RedisMQ:Management:ApiKey"]!,
    // Prefix = "http://127.0.0.1:15672/",
    // MaxRequestBodyBytes = 65536,
};

var management = new BrokerManagementServer(app.Services.GetRequiredService<AmqpBrokerServer>(), managementOptions);
await management.StartAsync();

// ... run the host ...

await management.DisposeAsync();
```

The surface requires `Authorization: Bearer <api-key>` on every request:

| Method | Path | Result |
|--------|------|--------|
| `GET`/`HEAD` | `/v1/health` | `200` health snapshot JSON |
| `GET` | `/v1/vhosts` | `200` `{"vhosts":[...]}` |
| `PUT` | `/v1/vhosts` `{"name"}` | `201` added, `200` already present |
| `DELETE` | `/v1/vhosts?name=` | `204`; `404` absent; `409` not empty |
| `GET` | `/v1/users[?name=]` | `200` list or one user; `404` unknown |
| `PUT` | `/v1/users` | `201` created, `200` replaced |
| `DELETE` | `/v1/users?name=` | `204`; `404` unknown |

`PUT /v1/users` is a full replace. Replacing an existing user may omit both credential
forms to keep the stored credential, so changing permissions does not rotate the
password; creating a user still requires a credential.

User responses never contain `Password` or `PasswordHash`. `HEAD` is accepted wherever
`GET` is and writes no body. The listener does not load a certificate: put an HTTPS
reverse proxy in front of it, and keep the default loopback prefix unless network
controls protect the endpoint. The prefix path must be `/`.

## Configuration

Settings live under the `RedisMQ` section. In JSON use `:`, in environment variables use
`__` (double underscore). Arrays use numeric indexes (`Users:0:Name`,
`RedisMQ__Broker__Users__0__Name`).

```json
{
  "RedisMQ": {
    "InstanceId": "redismq-host",
    "Broker": {
      "Port": 5672,
      "Vhosts": ["/"],
      "Users": [
        {
          "Name": "guest",
          "Password": "guest",
          "Permissions": [
            { "Vhost": "/", "Configure": ".*", "Write": ".*", "Read": ".*" }
          ]
        }
      ],
      "Tls": { "Enabled": false }
    },
    "Redis": { "ConnectionString": "" }
  }
}
```

| Key | Default | Environment form |
|-----|---------|------------------|
| `RedisMQ:InstanceId` | random 8-character id | `RedisMQ__InstanceId` |
| `RedisMQ:ServiceVersion` | assembly informational version | `RedisMQ__ServiceVersion` |
| `Broker:Port` | `0` (ephemeral); `-1` disables plaintext | `RedisMQ__Broker__Port` |
| `Broker:Vhosts` | `["/"]` | `RedisMQ__Broker__Vhosts__0`, `...__1`, ... |
| `Broker:Users` | `[]` (default-deny; startup logs a warning) | `RedisMQ__Broker__Users__0__Name`, `...__Password`, `...__PasswordHash`, `...__Permissions__0__Vhost`, ... |
| `Broker:FrameMax` | `131072`; must be `4096`..`2147483647` | `RedisMQ__Broker__FrameMax` |
| `Broker:ChannelMax` | `2047`; `0` = no limit, must be `<= 32767` | `RedisMQ__Broker__ChannelMax` |
| `Broker:Heartbeat` | `60` seconds; `0` offers no heartbeat | `RedisMQ__Broker__Heartbeat` |
| `Broker:HandshakeTimeout` | `00:00:10`; `<= 0` disables the pre-AMQP handshake deadline | `RedisMQ__Broker__HandshakeTimeout` |
| `Broker:MaxConnections` | `0` = unlimited | `RedisMQ__Broker__MaxConnections` |
| `Broker:MaxMessageSize` | `134217728` (128 MiB); must be `1`..`536870912` | `RedisMQ__Broker__MaxMessageSize` |
| `Broker:ConsumerTimeout` | `00:30:00`; `<= 0` disables the acknowledgement deadline | `RedisMQ__Broker__ConsumerTimeout` |
| `Broker:Socket:Backlog` | `128`; must be `>= 1` | `RedisMQ__Broker__Socket__Backlog` |
| `Broker:Socket:NoDelay` | `true` (Nagle off) | `RedisMQ__Broker__Socket__NoDelay` |
| `Broker:Socket:KeepAlive` | `false` | `RedisMQ__Broker__Socket__KeepAlive` |
| `Broker:ConfirmQueueCapacity` | `4096` | `RedisMQ__Broker__ConfirmQueueCapacity` |
| `Broker:ConfirmTimeout` | `00:00:05` | `RedisMQ__Broker__ConfirmTimeout` |
| `Broker:ReaperInterval` | `00:00:05`; `<= 0` disables the reaper | `RedisMQ__Broker__ReaperInterval` |
| `Broker:Tls:Enabled` | `false` | `RedisMQ__Broker__Tls__Enabled` |
| `Broker:Tls:Port` | `5671` | `RedisMQ__Broker__Tls__Port` |
| `Broker:Tls:CertificatePath` | none (PFX or PEM certificate) | `RedisMQ__Broker__Tls__CertificatePath` |
| `Broker:Tls:CertificateKeyPath` | none (PEM private key) | `RedisMQ__Broker__Tls__CertificateKeyPath` |
| `Broker:Tls:CertificatePassword` | none | `RedisMQ__Broker__Tls__CertificatePassword` |
| `Broker:Tls:ClientCertificateRequired` | `false` | `RedisMQ__Broker__Tls__ClientCertificateRequired` |
| `Broker:Tls:ClientCertificateAuthorityPath` | none | `RedisMQ__Broker__Tls__ClientCertificateAuthorityPath` |
| `Broker:Tls:MinTlsVersion` | `Tls12` | `RedisMQ__Broker__Tls__MinTlsVersion` |
| `Broker:Tls:HandshakeTimeout` | `00:00:10`; must be `> 0` | `RedisMQ__Broker__Tls__HandshakeTimeout` |
| `Broker:Tls:CertificateReloadInterval` | `00:00:10`; `<= 0` disables polling, otherwise clamped to 10 ms..~49.7 days | `RedisMQ__Broker__Tls__CertificateReloadInterval` |
| `Redis:ConnectionString` | empty = in-memory engine | `RedisMQ__Redis__ConnectionString` |
| `Redis:ReplayOnStart` | `true` | `RedisMQ__Redis__ReplayOnStart` |
| `Redis:DrainerCapacity` | `1024` | `RedisMQ__Redis__DrainerCapacity` |
| `Redis:DrainerBatchSize` | `256` (clamped to `Redis:DrainerCapacity`) | `RedisMQ__Redis__DrainerBatchSize` |
| `Redis:EnforceEvictionGate` | `true` | `RedisMQ__Redis__EnforceEvictionGate` |
| `Redis:Profile` | auto-detect (`null`); accepts `Standard`, `Managed`, `Serverless`, `Cluster` | `RedisMQ__Redis__Profile` |
| `Redis:DurabilityPolicy` | `Refuse` (`Warn` logs, `Off` skips) | `RedisMQ__Redis__DurabilityPolicy` |
| `Redis:FailurePolicy` | `FailFast` (`BestEffort` opt-out) | `RedisMQ__Redis__FailurePolicy` |
| `Redis:MirrorRetryCount` | `3` (clamped to 0..5) | `RedisMQ__Redis__MirrorRetryCount` |
| `Redis:MirrorRetryDelay` | `00:00:00.100` (clamped to 0..1 s) | `RedisMQ__Redis__MirrorRetryDelay` |
| `Redis:ResyncTopologyOnReconnect` | `true` | `RedisMQ__Redis__ResyncTopologyOnReconnect` |
| `Redis:TopologyResyncInterval` | `00:00:01` (clamped to 100 ms..1 min) | `RedisMQ__Redis__TopologyResyncInterval` |

`TimeSpan` values use the invariant `hh:mm:ss` form. `MinTlsVersion` accepts the
`SslProtocols` names (`Tls12`, `Tls13`, ...). A `Broker:Users` entry sets exactly one of
`Password` (development plaintext) or `PasswordHash` (PBKDF2-SHA256, produced by
`BrokerPassword.Hash`). Permissions are default-deny: an account with no permissions
cannot open any vhost, and a vhost absent from an account's permission list is refused.

Startup validation runs before the server starts:

- at least one listener must be enabled (`Broker:Port >= 0` or `Broker:Tls:Enabled=true`)
  or startup fails with `BrokerConfigurationException`
- duplicate usernames, malformed hashes, both/neither credential forms, and invalid
  permission regexes fail startup
- an empty user list is legal but logs a warning: default-deny means every client is
  refused

## Redis

An empty `Redis:ConnectionString` selects `InMemoryEngine`: no Redis connection is made,
no drainer starts, and confirms promise nothing durable. The bare container therefore
starts without Redis.

A configured connection string selects `RedisStreamRouteEngine` and registers an
`IConnectionMultiplexer` with `AbortOnConnectFail=false`:

- With the defaults (`ReplayOnStart=true`, `EnforceEvictionGate=true`,
  `DurabilityPolicy=Refuse`), startup probes the backend and classifies it as
  Standard, Managed, Serverless or Cluster. It fails fast when Redis is unreachable,
  when `maxmemory-policy` is not `noeviction`, when a Standard backend has AOF
  disabled or `appendfsync no`, or when a self-managed Cluster has no AOF. The error
  lists every issue with remediation. Set `DurabilityPolicy=Warn` to log
  `RedisDurabilityWarning` and start anyway, or `DurabilityPolicy=Off` (or
  `EnforceEvictionGate=false`) to skip the gate. `Redis:Profile` overrides
  auto-detection when set.
- Managed (ElastiCache, Memorystore, Azure Cache, Redis Cloud or restricted `CONFIG`)
  and Serverless (Upstash) profiles are experimental: `CONFIG` restrictions are
  tolerated and AOF checks are skipped because the service governs persistence.
- With `ReplayOnStart=false` and `EnforceEvictionGate=false`, an unreachable Redis does
  not abort startup. The broker starts, `/healthz` reports `ready: false`, and the
  default `FailFast` policy refuses publishes with `basic.nack` until the connection
  returns. `/healthz` also reports the detected `engine.profile` and
  `engine.profileExperimental`.
- While connected, `RedisConnectionException` and `RedisTimeoutException` are retried
  with exponential backoff (`MirrorRetryCount`, `MirrorRetryDelay`). A final failure
  nacks the publish and marks the mirror degraded.
- Topology writes that fail or are dropped are rebuilt from memory once Redis is back:
  the engine snapshots exchanges, queues and bindings into a hash-tagged temp key and
  `RENAME`s it over the live topology stream. Queue streams deleted during the outage
  are removed unless the queue was re-declared.
- `FailurePolicy=BestEffort` restores the pre-recovery memory-first behaviour: the
  publish enters memory before the mirror and may be delivered even when the confirm is
  a nack.
- The write-ahead log is mirrored by one background drainer, so the protocol thread
  never blocks on Redis. A full drainer refuses the publish with `basic.nack` rather
  than dropping it.

Use a fresh Redis store: there is no migration path from earlier milestone formats.

## TLS

Mount certificate material read-only and point the options at it:

```yaml
volumes:
  - ./certs:/certs:ro
environment:
  RedisMQ__Broker__Tls__Enabled: "true"
  RedisMQ__Broker__Tls__Port: "5671"
  RedisMQ__Broker__Tls__CertificatePath: "/certs/server.pfx"
  RedisMQ__Broker__Tls__CertificatePassword: "${TLS_PASSWORD}"
  RedisMQ__Broker__Tls__ClientCertificateRequired: "true"
  RedisMQ__Broker__Tls__ClientCertificateAuthorityPath: "/certs/client-ca.pem"
```

TLS runs beside plaintext on its own port. Certificate **file contents** rotate
without a restart:

1. Replace the PFX, or the PEM certificate and key pair, **atomically** — write the new
   file beside the live one and rename/move it over the configured path, so a poller
   never sees a half-written file. A PEM pair needs both files replaced before the
   next check.
2. Wait up to `Broker:Tls:CertificateReloadInterval` (10 s by default). The listener
   notices the changed file stamp, loads the new material and swaps it in for new
   handshakes; in-flight handshakes finish on the old certificate.
3. For an immediate rotation, call the listener directly:

   ```csharp
   listeners.OfType<TlsSocketListener>().Single().ReloadCertificate();
   ```

An invalid replacement logs `TlsCertificateReloadFailed`, increments
`redismq.tls.certificate.reloads{result="failure"}` and keeps the previous certificate
serving. Changing the paths, the PFX password, mTLS mode/CA path or `MinTlsVersion`
still requires a restart.

## Container

```bash
docker build -t redismq:dev .
docker run --rm -p 5672:5672 -p 8080:8080 redismq:dev
docker compose up --build
```

The image is a multi-stage build (`sdk:10.0` → `aspnet:10.0`) running as the non-root
`APP_UID`. It exposes AMQP 5672 (plaintext), 5671 (TLS, when enabled) and HTTP 8080.
`docker run` uses the sample configuration: in-memory engine, `guest`/`guest` on `/`.
The build restores before it copies the tree, so each project file needs its own `COPY`
line; `RedisMQ.Hosting.Tests` asserts that list matches the sample host's references.

`docker-compose.yml` adds Redis 7 with AOF and a named `redis-data` volume, waits for its
health check, and points the broker at `redis:6379`. That stack reports
`engine.kind: "redis"` and durable confirms.

To override configuration in either form, use the environment form:

```bash
docker run --rm -e RedisMQ__Broker__Port=5672 -p 5672:5672 -p 8080:8080 redismq:dev
```

> **Security:** the bundled `guest`/`guest` account is a local demo only. Replace it with
> a hashed password and explicit per-vhost permissions before exposing a broker.

## Not published

The packages are built locally and by CI; nothing is pushed to nuget.org. `dotnet pack`
produces `RedisMQ.Broker`, `RedisMQ.Redis`, `RedisMQ.Hosting` and `RedisMQ.Management`
`.nupkg` files plus `.snupkg` symbol packages under `artifacts/`.
