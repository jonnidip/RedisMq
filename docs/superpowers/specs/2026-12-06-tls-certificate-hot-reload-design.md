# TLS Certificate Hot-Reload Design

**Date:** 2026-12-06
**Status:** accepted
**Scope:** rotate the TLS server certificate and mTLS CA bundle without restarting the broker

## Intent

The TLS listener loads its certificate once, in `BrokerCertificate.Load`, and reuses one
`SslServerAuthenticationOptions` for every handshake. Rotating a certificate therefore
requires a broker restart, and a restart drops every AMQP connection. That is one of the
last documented operational limitations of the v1 surface.

This slice makes certificate rotation an ordinary file operation: replace the PFX, or
the PEM certificate plus key, at the configured path; the listener notices, validates
the new material, and uses it for subsequent handshakes. Existing connections keep
their negotiated TLS session. A replacement that fails load validation never replaces
the certificate that is currently serving traffic.

The scope is deliberately narrow: **the file contents at the startup-configured paths**.
Changing the paths, PFX password, mTLS mode, CA path or minimum protocol remains a
restart-only configuration change.

## Goals

1. **Automatic rotation.** Detect changed certificate material within a bounded,
   configurable interval and install it without rebinding the listener.
2. **No connection disruption.** Existing TLS connections and in-flight handshakes
   continue on the old certificate until they finish naturally.
3. **Fail safe.** Missing, malformed, mismatched or password-wrong replacement material
   leaves the previous certificate serving and is retried on the next interval.
4. **mTLS parity.** A changed client CA bundle is picked up by new handshakes together
   with the server certificate; mutual-TLS behaviour is otherwise unchanged.
5. **Manual trigger.** Expose a thread-safe `ReloadCertificate()` for tests, direct
   embedders and hosts that can reach the TLS listener through the registered listener
   list, so they can rotate on their own schedule instead of waiting for a poll.
6. **No new dependencies or wire changes.** The implementation stays inside
   `RedisMQ.Broker` and uses only the BCL.

## Non-goals

- Changing `CertificatePath`, `CertificateKeyPath`, `CertificatePassword`,
  `ClientCertificateRequired`, `ClientCertificateAuthorityPath` or `MinTlsVersion` at
  runtime. Those are startup configuration.
- Renegotiating or rekeying existing TLS sessions. TLS 1.3 key updates are internal to
  the session; the broker does not initiate renegotiation.
- ACME, OCSP/CRL fetching, SIGHUP handling, a management endpoint or a file watcher.
- A health-check field for certificate reload state. Metrics and logs cover it.
- Hot-reloading the plaintext listener or any non-TLS transport.
- Supporting certificate chains whose intermediate certificates live outside the PFX
  or PEM input. `BrokerCertificate.Load` remains the single loader and its behaviour is
  unchanged.

## Constraints

- `RedisMQ.Broker` keeps zero `PackageReference`s.
- The handshake path must never read certificate files, await a reload, or block on the
  reload lock. `AcceptAsync` may only acquire a short lease on an already-loaded state.
- `BrokerCertificate.Load` stays the only path that validates PFX/PEM/CA material, so a
  reload cannot install material that startup would have rejected.
- The existing public constructor and listener factory keep working unchanged.
- The new `BrokerLogEvent` values are appended to the enum, preserving every existing
  numeric event id.
- Tests must not require a real external certificate or network access.

## Current State

- `BrokerTlsOptions` (`src/RedisMQ.Broker/Server/BrokerTlsOptions.cs`) holds the paths,
  password, mTLS flag, CA path, minimum protocol and handshake timeout.
- `BrokerCertificate.Load(options)` loads the PFX or PEM pair, validates the private key,
  loads the CA bundle when mTLS is required, and throws `BrokerConfigurationException`
  on any invalid input.
- `BrokerCertificate.CreateAuthenticationOptions()` builds one
  `SslServerAuthenticationOptions` whose `ServerCertificate` is the loaded certificate
  and whose `RemoteCertificateValidationCallback` captures the CA bundle.
- `TlsSocketListener` loads one `BrokerCertificate` in its constructor, stores one
  `SslServerAuthenticationOptions` field and passes that field to every
  `SslStream.AuthenticateAsServerAsync` call.
- `TlsSocketListener.DisposeAsync` disposes the bound socket and then the certificate.
- `BrokerListeners.Create` creates the TLS listener when `BrokerTlsOptions.Enabled` is
  true. There is exactly one TLS listener per broker today.
- The hosting package binds `BrokerTlsOptions` once from `RedisMQ:Broker:Tls` and does
  not use `IOptionsMonitor`.
- Tests use `TestCertificates` to generate a self-signed server certificate, a test CA
  and a CA-signed client certificate under a throwaway temp directory.

## Approaches Considered

| Approach | Decision |
|---|---|
| **Polling with atomic swap (chosen)** | A small background loop samples the configured files; a changed stamp triggers `BrokerCertificate.Load` and a reference swap. Works in containers, on bind mounts and with atomic rename; no host integration; failure is naturally retried. |
| `FileSystemWatcher` with debounce | Rejected as the primary mechanism. Watch events are unreliable on container and network volumes, can overflow, and need polling as a fallback. It would add failure modes without removing the need for a stamp check. |
| Explicit trigger only | Rejected as the primary mechanism. It gives no automatic rotation and pushes operational work to every deployment. The manual API remains as a companion so a host can force a reload. |
| Restart the TLS listener and rebind the port | Rejected. It drops the listen socket, can race with `TIME_WAIT` or another process, and briefly refuses connections. |

Within polling, the stamp is `(exists, last-write UTC ticks, length)` for each configured
file. Reading three file metadata entries on an interval is negligible. Content hashing
was rejected because it reads the files twice and adds no protection over atomic
replacement plus the manual API.

## Design

### Configuration

Add one property to `BrokerTlsOptions`:

```csharp
/// <summary>How often the listener checks the configured certificate files for a
/// replacement. Zero or negative disables automatic reloads; manual reloads still work.
/// Values below 10 ms are clamped to 10 ms.</summary>
public TimeSpan CertificateReloadInterval { get; set; } = TimeSpan.FromSeconds(10);
```

The value is binding-friendly (`00:00:10`, `00:05:00`, and so on). It is read once at
listener construction; changing the interval itself requires a restart, like every other
TLS option. The listener also treats the paths, password and mTLS settings it was
constructed with as immutable; mutating `BrokerTlsOptions` after construction is
unsupported. The default is enabled: a rotation is picked up in at most ten seconds.

### Material stamp

`TlsSocketListener` captures a `MaterialStamp` containing one `FileStamp` for:

- `CertificatePath`;
- `CertificateKeyPath`, when set;
- `ClientCertificateAuthorityPath`, only when `ClientCertificateRequired` is true.

```csharp
private readonly record struct FileStamp(bool Exists, long Length, long LastWriteTicks);
private readonly record struct MaterialStamp(FileStamp Certificate, FileStamp Key, FileStamp Authority);
```

A stat failure is represented as a non-matching stamp, so the next reload attempt reports
the real failure. The stamp is captured **before** the material is loaded. On a successful
load the pre-load stamp is stored. If the files change during the load, the next tick sees
a different stamp and loads again; an update is never missed. A change that preserves both
mtime and length is not detected by polling; `ReloadCertificate()` covers that case.

### Reload and atomic swap

`TlsSocketListener` owns an immutable `CertificateState`:

```csharp
private sealed class CertificateState : IDisposable
{
    public BrokerCertificate Certificate { get; }
    public SslServerAuthenticationOptions Authentication { get; }
    // lease/retire bookkeeping, see below
}
```

`CertificateState` keeps the loaded certificate and the authentication options together
because the mTLS validation callback closes over the CA bundle. A reload builds a complete
new state before publishing it:

1. Capture the current `MaterialStamp`.
2. Call `BrokerCertificate.Load(_options)`; this is the same validation path startup uses.
3. Call `CreateAuthenticationOptions()` on the new certificate.
4. Atomically exchange the listener's current state reference.
5. Retire the previous state. It disposes when its last in-flight handshake lease ends.

`BrokerCertificate.Load` runs under the listener's reload lock. The lock is never taken by
the handshake path, so a slow disk cannot stall accepts or handshakes.

If any step throws, the new certificate (if any) is disposed, the current state is left
untouched, and the exception propagates to the poller or to the manual caller. The stamp
is not updated, so the poller retries on its next tick.

### Handshake leases

`AcceptAsync` acquires the current state before calling `AuthenticateAsServerAsync`:

```csharp
CertificateState state;
do
{
    state = Volatile.Read(ref _state);
} while (!state.TryAcquire());

try
{
    await ssl.AuthenticateAsServerAsync(state.Authentication, timeout.Token);
    // existing success/failure metrics and return
}
finally
{
    state.Release();
}
```

`CertificateState` synchronizes acquire/retire with a private lock:

- `TryAcquire` fails once the state is retired; the caller re-reads the current state.
- `Release` disposes the state when it is retired and its last lease ends.
- `Retire` marks the state retired and disposes it immediately if no lease is held.

A reload can therefore run while a handshake is in progress: the handshake holds a lease,
the old certificate stays alive, and the new state serves the next handshake. A handshake
that is between `Volatile.Read` and `TryAcquire` simply retries against the new state.
If disposal wins that race, `AcceptAsync` checks the disposed flag, closes the accepted
socket and ends the accept loop instead of spinning on a retired state.

This is the only synchronization added to the handshake path: two uncontended lock
operations per connection, not per frame.

### Poller lifecycle

The listener starts a background loop at the end of a successful construction, after the
socket is bound, when `CertificateReloadInterval > TimeSpan.Zero`:

```csharp
private async Task PollAsync(CancellationToken ct)
{
    using var timer = new PeriodicTimer(_reloadInterval);
    while (await timer.WaitForNextTickAsync(ct))
    {
        TryReloadIfChanged();
    }
}
```

`TryReloadIfChanged` compares the captured stamp with the stored stamp and calls the same
reload path as the manual API when they differ. It catches every reload exception so one
bad file cannot kill the loop, and reports the failure through diagnostics. The loop uses
a dedicated `CancellationTokenSource`; `DisposeAsync` cancels it and awaits the task before
retiring the current state. Exceptions from the task are observed and never escape.

`PeriodicTimer` is the existing pattern in `AmqpBrokerServer`'s reaper, so the listener
has the same shutdown and timing behaviour without a new scheduling abstraction.

### Manual API

Add one public method to `TlsSocketListener`:

```csharp
/// <summary>Loads the configured certificate material again and makes it current for
/// subsequent handshakes. Existing connections keep their session. Every load failure,
/// including an I/O or permission error, surfaces as BrokerConfigurationException with
/// the original exception as InnerException; the previous certificate then keeps
/// serving. Throws ObjectDisposedException after disposal.</summary>
public void ReloadCertificate();
```

The method is synchronous because loading PFX/PEM files and building authentication
options are synchronous. It always reloads, even when the stamp is unchanged, which is
what makes it useful for mtime-preserving updates. It is serialized with the poller by
the reload lock, so concurrent manual calls are safe.

The method lives on the concrete listener. `BrokerListeners.Create` returns
`IReadOnlyList<IListenerTransport>`, so a hosting user that wants an explicit rotation
can inject that list and select the TLS listener:

```csharp
TlsSocketListener tls = listeners.OfType<TlsSocketListener>().Single();
tls.ReloadCertificate();
```

This slice adds no new hosting abstraction for that lookup; the pattern is documented in
`docs/API.md` and `docs/PACKAGING.md`. Direct embedders and tests already hold the
listener.

The poller uses the same method after its stamp check. A manual reload updates the stored
stamp, so it does not cause a duplicate poller reload on the next tick.

### Failure and retry semantics

- **Invalid replacement** means "`BrokerCertificate.Load` rejects it": a missing file,
  malformed PFX or PEM, wrong password, mismatched key, missing private key or unreadable
  CA bundle. The old state serves and the poller retries every interval.
- **Load-valid is the bar.** Reload does not probe expiry, platform key usability or a
  live handshake before swapping. Startup has the same bar, and a probe handshake would
  add a loopback TLS client/server and new failure modes for a check the deployment's
  rotation controller and the existing handshake-failure metric already cover. A
  load-valid but expired certificate is therefore installed, exactly as it would be at
  startup.
- **Exception contract.** `ReloadCertificate()` normalizes every load failure to
  `BrokerConfigurationException`, preserving the original exception (including
  `IOException` or `UnauthorizedAccessException` that `BrokerCertificate.Load` does not
  wrap) as `InnerException`. The poller catches the same exception.
- **Repeated failure with unchanged files:** the metric counts the attempt, but the
  failure is logged only once per distinct failed stamp. A log line every ten seconds
  would be noise, not observability.
- **Success:** the new state is swapped and the success is logged and counted.
- **File changes while the load is in progress:** the pre-load stamp is stored only on
  success; the next tick sees the newer stamp and reloads again. A mixed read is never
  silently accepted as the final state.
- **Dispose while a reload is in progress:** disposal sets the disposed flag under the
  reload lock, cancels the poller and retires the current state. A manual reload after
  disposal throws `ObjectDisposedException`.

### Observability

Add two append-only log events to `BrokerLogEvent`:

- `TlsCertificateReloaded` (Information) — data includes the new certificate thumbprint
  and `notAfter` in ISO 8601. Paths and passwords are never logged.
- `TlsCertificateReloadFailed` (Warning) — data includes the exception type only. The
  message states that the previous certificate is still serving.

Add one counter to `BrokerDiagnostics`:

```text
redismq.tls.certificate.reloads   { attempt }   TLS certificate reload attempts, by result.
```

The `result` tag is `success` or `failure`. It increments for each attempted load, not for
the stamp comparison. Failure logs are deduplicated per failed stamp; metrics are not.

No health field is added. `BrokerHealth` describes the engine and server; a certificate
reload failure is an operational event, and the existing TLS handshake failure metric
already shows the consequence if the old certificate later becomes invalid.

### Ownership and disposal

The listener owns its current state and every retired state that still has leases. The
internal `(options, certificate, diagnostics)` constructor is an initial-state injection
point only: the supplied certificate becomes the initial state and is owned by the
listener, but every later reload calls `BrokerCertificate.Load(_options)`. It is not a
certificate-sharing API, and callers must not share the instance with another listener.
When that constructor is used, `_options` must still describe the certificate material;
otherwise an automatic reload replaces the supplied certificate with the configured
files. Tests that only need an injected initial certificate set
`CertificateReloadInterval = TimeSpan.Zero`. The constructor's stale "share one
certificate between listeners" comment is removed with this slice. The public
constructor is the supported route.

`DisposeAsync` now:

1. cancels and awaits the poller;
2. disposes the listening socket so accepts end;
3. marks the listener disposed under the reload lock;
4. retires the current state instead of disposing it directly.

It does not wait for in-flight handshakes. Each handshake is bounded by
`HandshakeTimeout` (default 10 s), so a retired state's certificate is released within
that window. This avoids a shutdown hang on a stalled peer while guaranteeing the
certificate is not disposed while a handshake still holds it.

### Concurrency summary

| Path | Synchronization |
|---|---|
| Handshake | `TryAcquire` / `Release` on the current state; no reload lock, no file I/O |
| Poller | One task; reload lock around load+swap |
| Manual reload | Reload lock; safe concurrently with the poller |
| Dispose | Cancels poller, takes reload lock to mark disposed, retires state |
| Retired state | Private lock; disposes at the last lease release |

## Tests

Unit tests in `RedisMQ.Broker.Tests`:

1. `ReloadCertificate_swaps_in_new_material_for_new_handshakes` — start with certificate
   A, replace the PFX with a certificate B signed for a different subject, call
   `ReloadCertificate`, connect and assert the client sees B. Existing connection from A
   still echoes bytes.
2. `ReloadCertificate_keeps_old_certificate_when_replacement_is_invalid` — overwrite the
   PFX with garbage (or the wrong password), assert `BrokerConfigurationException`, then
   assert a new handshake still sees A. A second case points at an unreadable or
   disappearing file and asserts the same exception type and unchanged serving
   certificate.
3. `Poller_reloads_after_file_replacement` — set `CertificateReloadInterval` to ~50 ms,
   replace the file, wait until a new handshake sees B. This proves the poller, not the
   manual API.
4. `Poller_does_not_reload_twice_for_one_stamp` — replace a file, wait for one successful
   poll, and assert the reload counter increments once for that stamp while the manual
   API still reloads on demand.
5. `Reload_failure_is_counted_and_logged_once_per_stamp` — a recording sink and a meter
   collector; a corrupt file produces one warning for repeated ticks with the same file.
6. `Reload_success_is_counted_and_logged` — success counter and information event with
   thumbprint/`notAfter`, no path or password in the event.
7. `Mutual_tls_ca_bundle_is_reloaded` — replace the CA bundle and use a client signed by
   the new CA on a new handshake; the old client connection stays usable.
8. `ConfigurationBindingTests` binds `CertificateReloadInterval` from configuration.

Conformance/broker-level test in `RedisMQ.Conformance`:

9. `Tls_rotation_serves_the_new_certificate_without_restarting` — start `TestBrokerHost`
   with TLS and a short reload interval, connect once, replace the PFX, connect again and
   observe the new certificate; the host and port are unchanged.

`TestBrokerHost` will expose its TLS listener (or a typed accessor) to make the rotation
deterministic in the conformance test; that is test-harness code, not product API.

The existing `TlsTransportTests`, `TlsDiagnosticsTests`, `BrokerListenersTests` and
`TlsFlowTests` must stay green unchanged except for any helper additions.

## Documentation

- `README.md`: replace the "No certificate hot-reload" limitation with the rotation
  procedure and the manual API; remove certificate hot-reload from "What's Next".
- `docs/API.md`: document `CertificateReloadInterval`, `ReloadCertificate()`, the new log
  events and the new counter.
- `docs/ARCHITECTURE.md`: describe the state/lease swap and why the handshake path never
  touches the filesystem.
- `docs/PACKAGING.md`: add a configuration example and a rotation recipe (replace the PFX
  or PEM pair atomically, wait up to the interval, or call the manual API), including the
  `listeners.OfType<TlsSocketListener>().Single()` pattern for hosted applications.
- `docs/DEVELOPMENT.md` and `docs/index.md`: remove certificate hot-reload from the
  remaining v1 work; leave runtime user/vhost/permission management.
- Update test counts in `README.md` and `docs/DEVELOPMENT.md` after the new tests land.

## Risks and Limitations

- **Stamp granularity.** A replacement that preserves both mtime and length is not
  detected by polling. Use atomic replacement (new file + rename), which updates mtime,
  or call `ReloadCertificate()` explicitly.
- **Rotation latency.** Up to one interval (default 10 s). A shorter interval costs one
  metadata probe per file per tick.
- **Windows key containers.** Each reload creates a new persisted user key container for
  the PFX lifetime. It is disposed when the state's last lease ends, but a long-lived
  handshake can delay that until `HandshakeTimeout`.
- **Kubernetes projected volumes.** Polling follows the file path, so kubelet's symlink
  swap is observed as a changed mtime/length. If a volume driver reports unchanged
  metadata, use the manual API or a shorter interval.
- **PFX password rotation** still needs a restart; the password is configuration, not
  file content.
- **Load-valid, not handshake-valid.** A certificate that parses but is expired or whose
  key the platform cannot use is installed, and the old state is retired. Startup has the
  same limitation. A deployment-side rotation check and the handshake-failure metric are
  the backstop; probing a real handshake before the swap is out of scope.
- **No chain reload beyond the configured files.** Intermediate certificates must be in
  the PFX or PEM input, as at startup.

## Acceptance Criteria

- Rotating the configured certificate file is picked up within the configured interval
  and serves new handshakes without a restart or a rebind.
- Existing connections and in-flight handshakes are not dropped or failed by a reload.
- An invalid replacement (anything `BrokerCertificate.Load` rejects, including I/O and
  permission errors) leaves the previous certificate serving and is retried.
- `ReloadCertificate()` works manually and is safe alongside the poller.
- mTLS CA rotation applies to new handshakes.
- No new package references, no wire changes, and no handshake-path file I/O.
- Release build has zero warnings; Broker, Conformance, Redis and Hosting suites pass;
  CI is green.
- The README, API, architecture, packaging, development and index docs describe the
  committed behaviour and no longer list certificate hot-reload as missing.

## What Is Left to the Builder

- Exact task and commit split for the listener state machine, poller, diagnostics, tests
  and docs.
- Whether the poller helper lives as a private method on `TlsSocketListener` or a small
  internal `TlsCertificateReloader` type; either is acceptable if the public surface above
  stays the same.
- Test helper shape for generating a second, distinguishable server certificate and for
  exposing the TLS listener from `TestBrokerHost`.
- Exact wording of the new log messages and metric description, following the existing
  diagnostics conventions.
