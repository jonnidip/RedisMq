# TLS Certificate Hot-Reload Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Rotate the TLS server certificate and mTLS CA bundle by replacing files, without restarting the listener or dropping connections.

**Architecture:** `TlsSocketListener` keeps an immutable `CertificateState` (loaded `BrokerCertificate` plus `SslServerAuthenticationOptions`) behind an atomic reference. Each handshake leases the current state; a reload loads and validates a complete replacement, swaps the reference, and retires the old state when its last lease ends. A background `PeriodicTimer` compares file stamps and reloads on change; a public `ReloadCertificate()` does the same on demand.

**Tech Stack:** C# / .NET 10, `System.Net.Security.SslStream`, `System.Threading.PeriodicTimer`, `System.Diagnostics.Metrics`, xUnit v3.

**Spec:** `docs/superpowers/specs/2026-12-06-tls-certificate-hot-reload-design.md`

## Global Constraints

- `RedisMQ.Broker` keeps zero `PackageReference`s; only BCL APIs.
- The handshake path must never read certificate files, await a reload, or take the reload lock. It may only acquire a short lease on an already-loaded state.
- `BrokerCertificate.Load` remains the only PFX/PEM/CA loader, so a reload cannot install material startup would reject.
- The existing public `TlsSocketListener(BrokerTlsOptions, BrokerDiagnostics?)` constructor and `BrokerListeners.Create` signature stay unchanged.
- New `BrokerLogEvent` values are appended to the enum; existing numeric ids must not move.
- Scope is file contents at the startup paths only. Changing paths, PFX password, mTLS mode, CA path or `MinTlsVersion` still needs a restart.
- `CertificateReloadInterval` default is 10 s; zero or negative disables polling; values below 10 ms clamp to 10 ms.
- A reload failure surfaces as `BrokerConfigurationException` with the original exception as `InnerException`; the previous certificate keeps serving.
- Failure logs are emitted once per distinct failed stamp; the failure counter increments on every attempt.
- Tests use only generated local certificates and loopback sockets.

## Review Focus

1. **Corrupt, missing or locked replacement file:** the old certificate must keep serving, the poller must survive, and the manual API must throw `BrokerConfigurationException`. Pinned by `ReloadCertificate_keeps_old_certificate_when_replacement_is_invalid` (still serving) and `Reload_failure_is_counted_and_logged_once_per_stamp` (counted every attempt, logged once).
2. **Handshake in flight during reload:** the handshake must finish on the certificate it started with; the reload must not dispose that certificate. Pinned by `Reload_during_an_in_flight_handshake_keeps_that_handshake_on_the_old_certificate`.
3. **Disposal racing reload or polling:** `DisposeAsync` must stop the poller, not wait for a handshake, and `ReloadCertificate()` after disposal must throw `ObjectDisposedException`. Pinned by `Dispose_stops_the_poller` and `ReloadCertificate_after_dispose_throws_ObjectDisposedException`.
4. **mTLS CA rotation:** new handshakes must trust only the new CA while an existing connection stays usable. Pinned by `Mutual_tls_ca_bundle_is_reloaded`.
5. **Unchanged or mtime-preserving material:** the poller must not reload or log every tick, but the manual API must still reload on demand. Pinned by `Poller_does_not_reload_twice_for_one_stamp` and `Manual_reload_always_reloads_even_when_the_stamp_is_unchanged`.

---

## File Structure

**Production**

- `src/RedisMQ.Broker/Server/BrokerTlsOptions.cs` — add `CertificateReloadInterval`.
- `src/RedisMQ.Broker/Transport/TlsSocketListener.cs` — state/lease swap, manual reload, stamp polling.
- `src/RedisMQ.Broker/Transport/BrokerCertificate.cs` — doc comment only; loading behaviour is unchanged.
- `src/RedisMQ.Broker/Diagnostics/BrokerDiagnostics.cs` — add `TlsCertificateReloads` counter.
- `src/RedisMQ.Broker/Diagnostics/BrokerLog.cs` — append two reload log events.

**Tests**

- `tests/RedisMQ.Broker.Tests/TlsTestClient.cs` — shared TLS client, subject read, exact read, wait helper.
- `tests/RedisMQ.Broker.Tests/TestCertificates.cs` — replacement PFX/PEM/CA material and corruption helper.
- `tests/RedisMQ.Broker.Tests/TlsCertificateReloadTests.cs` — swap, failure, in-flight, polling, PEM, mTLS, disposal.
- `tests/RedisMQ.Broker.Tests/TlsCertificateReloadDiagnosticsTests.cs` — counters, logs, dedupe, manual reload.
- `tests/RedisMQ.Hosting.Tests/ConfigurationBindingTests.cs` — bind the new interval.
- `tests/RedisMQ.Conformance/TestBrokerHost.cs` — expose the TLS listener.
- `tests/RedisMQ.Conformance/TlsFlowTests.cs` — rotation over a real socket without restart.

**Docs**

- `README.md`, `docs/API.md`, `docs/ARCHITECTURE.md`, `docs/PACKAGING.md`, `docs/DEVELOPMENT.md`, `docs/index.md`, `docs/CONFORMANCE.md`.

---

### Task 1: Add the certificate reload interval option

**Files:**
- Modify: `src/RedisMQ.Broker/Server/BrokerTlsOptions.cs`
- Modify: `tests/RedisMQ.Hosting.Tests/ConfigurationBindingTests.cs`

**Interfaces:**
- Produces: `BrokerTlsOptions.CertificateReloadInterval` (`TimeSpan`, default `TimeSpan.FromSeconds(10)`).

- [ ] **Step 1: Write the failing binding test**

In `ConfigurationBindingTests.Build()` add:

```csharp
["RedisMQ:Broker:Tls:CertificateReloadInterval"] = "00:00:03",
```

In `Configuration_binds_broker_users_and_tls` add after the `CertificatePath` assertion:

```csharp
Assert.Equal(TimeSpan.FromSeconds(3), options.Broker.Tls.CertificateReloadInterval);
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `dotnet build RedisMQ.sln -c Release`, then `dotnet exec tests\RedisMQ.Hosting.Tests\bin\Release\net10.0\RedisMQ.Hosting.Tests.dll -method "RedisMQ.Hosting.Tests.ConfigurationBindingTests.Configuration_binds_broker_users_and_tls"`

Expected: build failure because `CertificateReloadInterval` is not defined.

- [ ] **Step 3: Add the property**

In `BrokerTlsOptions`:

```csharp
/// <summary>How often the listener checks the configured certificate files for a
/// replacement. Zero or negative disables automatic reloads; manual reloads still work.
/// Values below 10 ms are clamped to 10 ms.</summary>
public TimeSpan CertificateReloadInterval { get; set; } = TimeSpan.FromSeconds(10);
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `dotnet build RedisMQ.sln -c Release` then the command from Step 2.

Expected: build succeeds and the test passes.

- [ ] **Step 5: Commit**

```bash
git add src/RedisMQ.Broker/Server/BrokerTlsOptions.cs tests/RedisMQ.Hosting.Tests/ConfigurationBindingTests.cs
git commit -m "feat(tls): add certificate reload interval option"
```

---

### Task 2: Lease the certificate state and add manual reload

**Files:**
- Modify: `src/RedisMQ.Broker/Transport/TlsSocketListener.cs`
- Modify: `src/RedisMQ.Broker/Transport/BrokerCertificate.cs` (doc comment only)
- Create: `tests/RedisMQ.Broker.Tests/TlsTestClient.cs`
- Modify: `tests/RedisMQ.Broker.Tests/TestCertificates.cs`
- Create: `tests/RedisMQ.Broker.Tests/TlsCertificateReloadTests.cs`

**Interfaces:**
- Consumes: `BrokerTlsOptions`, `BrokerCertificate.Load`, `BrokerCertificate.CreateAuthenticationOptions`, `BrokerConfigurationException`.
- Produces: `public void TlsSocketListener.ReloadCertificate()`; private `CertificateState` with `TryAcquire`, `Release`, `Retire`; `AcceptAsync` leases the current state; `DisposeAsync` retires it.

- [ ] **Step 1: Write the failing tests**

Create `TlsTestClient`:

```csharp
using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using Xunit;

namespace RedisMQ.Broker.Tests;

internal static class TlsTestClient
{
    public static async Task<(TcpClient Tcp, SslStream Ssl)> ConnectAsync(
        int port,
        X509Certificate2? clientCertificate = null,
        CancellationToken cancellationToken = default)
    {
        CancellationToken ct = cancellationToken == default
            ? TestContext.Current.CancellationToken
            : cancellationToken;

        var tcp = new TcpClient();
        try
        {
            await tcp.ConnectAsync(IPAddress.Loopback, port, ct);
            var network = new NetworkStream(tcp.Client, ownsSocket: true);
            var ssl = new SslStream(network, leaveInnerStreamOpen: false, (_, _, _, _) => true);
            var options = new SslClientAuthenticationOptions { TargetHost = "localhost" };
            if (clientCertificate is not null)
            {
                options.ClientCertificates = new X509CertificateCollection { clientCertificate };
            }

            await ssl.AuthenticateAsClientAsync(options, ct);
            return (tcp, ssl);
        }
        catch
        {
            tcp.Dispose();
            throw;
        }
    }

    public static string Subject(SslStream ssl) => ssl.RemoteCertificate!.Subject;

    public static async Task<byte[]> ReadExactlyAsync(PipeReader reader, int count)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        byte[] buffer = new byte[count];
        int total = 0;
        while (total < count)
        {
            ReadResult result = await reader.ReadAsync(cts.Token);
            ReadOnlySequence<byte> sequence = result.Buffer;
            if (sequence.Length > 0)
            {
                int take = (int)Math.Min(sequence.Length, count - total);
                sequence.Slice(0, take).CopyTo(buffer.AsSpan(total));
                total += take;
                reader.AdvanceTo(sequence.GetPosition(take));
            }
            else
            {
                reader.AdvanceTo(sequence.Start, sequence.End);
                if (result.IsCompleted)
                {
                    throw new IOException("The TLS transport closed before all bytes arrived");
                }
            }
        }

        return buffer;
    }

    public static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        DateTime deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            if (condition())
            {
                return;
            }

            await Task.Delay(25, TestContext.Current.CancellationToken);
        }

        Assert.Fail("The condition was not met before the timeout.");
    }
}
```

Add helpers to `TestCertificates`. Change `ServerRequest(RSA key)` to `ServerRequest(RSA key, string commonName = "CN=localhost")` and use `commonName` in the `CertificateRequest`. Add:

```csharp
public string WriteReplacementServerPfx(string commonName = "CN=localhost-rotated")
{
    using RSA key = RSA.Create(2048);
    CertificateRequest request = ServerRequest(key, commonName);
    using X509Certificate2 certificate = request.CreateSelfSigned(NotBefore, NotAfter);
    return Write($"server-{Guid.NewGuid():N}.pfx",
        certificate.Export(X509ContentType.Pkcs12, Password));
}

public void ReplaceServerPfx(string commonName = "CN=localhost-rotated")
{
    string replacement = WriteReplacementServerPfx(commonName);
    // Stamp before publishing: a poller that sees the moved file must see the final
    // stamp, otherwise it can reload once for the move and again for the timestamp.
    File.SetLastWriteTimeUtc(replacement, DateTime.UtcNow.AddSeconds(1));
    File.Move(replacement, ServerPfxPath, overwrite: true);
}

public void CorruptServerPfx()
{
    File.WriteAllBytes(ServerPfxPath, [0x00, 0x01, 0x02, 0x03]);
    File.SetLastWriteTimeUtc(ServerPfxPath, DateTime.UtcNow.AddSeconds(1));
}

public void ReplaceServerPem(string commonName = "CN=localhost-rotated")
{
    using RSA key = RSA.Create(2048);
    CertificateRequest request = ServerRequest(key, commonName);
    using X509Certificate2 certificate = request.CreateSelfSigned(NotBefore, NotAfter);
    File.WriteAllText(ServerCertPemPath, certificate.ExportCertificatePem());
    File.WriteAllText(ServerKeyPemPath, key.ExportPkcs8PrivateKeyPem());
    DateTime stamp = DateTime.UtcNow.AddSeconds(1);
    File.SetLastWriteTimeUtc(ServerCertPemPath, stamp);
    File.SetLastWriteTimeUtc(ServerKeyPemPath, stamp);
}

public X509Certificate2 ReplaceClientAuthority()
{
    using RSA caKey = RSA.Create(2048);
    var caRequest = new CertificateRequest(
        "CN=RedisMQ Rotated Test CA", caKey, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
    caRequest.CertificateExtensions.Add(
        new X509BasicConstraintsExtension(true, true, 0, critical: true));
    caRequest.CertificateExtensions.Add(
        new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, critical: true));
    using X509Certificate2 ca = caRequest.CreateSelfSigned(NotBefore, NotAfter);
    File.WriteAllText(CaPemPath, ca.ExportCertificatePem());
    File.SetLastWriteTimeUtc(CaPemPath, DateTime.UtcNow.AddSeconds(1));

    using RSA clientKey = RSA.Create(2048);
    CertificateRequest clientRequest = ClientRequest(clientKey);
    using X509Certificate2 issued = clientRequest.Create(
        ca, NotBefore, NotAfter, RandomNumberGenerator.GetBytes(16));
    using X509Certificate2 client = issued.CopyWithPrivateKey(clientKey);
    byte[] pfx = client.Export(X509ContentType.Pkcs12, Password);
    return X509CertificateLoader.LoadPkcs12(pfx, Password);
}
```

Create `TlsCertificateReloadTests` with these tests and helpers. Start the file with `using System.Net.Security;`, `using System.Net.Sockets;`, `using RedisMQ.Broker.Diagnostics;`, `using RedisMQ.Broker.Server;`, `using RedisMQ.Broker.Transport;` and `using Xunit;`:

```csharp
private static BrokerTlsOptions ServerOptions(TestCertificates certs) => new()
{
    Enabled = true,
    Port = 0,
    CertificatePath = certs.ServerPfxPath,
    CertificatePassword = TestCertificates.Password,
    HandshakeTimeout = TimeSpan.FromSeconds(5),
    CertificateReloadInterval = TimeSpan.Zero,
};
```

```csharp
[Fact]
public async Task ReloadCertificate_swaps_in_new_material_for_new_handshakes()
{
    using var certs = new TestCertificates();
    await using var listener = new TlsSocketListener(ServerOptions(certs));

    ValueTask<TransportSide?> firstAccept = listener.AcceptAsync(TestContext.Current.CancellationToken);
    (TcpClient oldTcp, SslStream oldSsl) = await TlsTestClient.ConnectAsync(listener.AnnouncedPort);
    using (oldTcp)
    using (oldSsl)
    {
        Assert.Equal("CN=localhost", TlsTestClient.Subject(oldSsl));
        TransportSide first = Assert.IsType<TransportSide>(await firstAccept);

        certs.ReplaceServerPfx();
        listener.ReloadCertificate();

        ValueTask<TransportSide?> secondAccept = listener.AcceptAsync(TestContext.Current.CancellationToken);
        (TcpClient newTcp, SslStream newSsl) = await TlsTestClient.ConnectAsync(listener.AnnouncedPort);
        using (newTcp)
        using (newSsl)
        {
            Assert.Equal("CN=localhost-rotated", TlsTestClient.Subject(newSsl));
            _ = Assert.IsType<TransportSide>(await secondAccept);

            byte[] payload = [1, 2, 3];
            await oldSsl.WriteAsync(payload, TestContext.Current.CancellationToken);
            Assert.Equal(payload, await TlsTestClient.ReadExactlyAsync(first.Reader, payload.Length));
        }
    }
}
```

```csharp
[Fact]
public async Task ReloadCertificate_keeps_old_certificate_when_replacement_is_invalid()
{
    using var certs = new TestCertificates();
    await using var listener = new TlsSocketListener(ServerOptions(certs));

    certs.CorruptServerPfx();
    Assert.Throws<BrokerConfigurationException>(() => listener.ReloadCertificate());

    ValueTask<TransportSide?> accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);
    (TcpClient tcp, SslStream ssl) = await TlsTestClient.ConnectAsync(listener.AnnouncedPort);
    using (tcp)
    using (ssl)
    {
        Assert.Equal("CN=localhost", TlsTestClient.Subject(ssl));
        _ = Assert.IsType<TransportSide>(await accepted);
    }
}
```

```csharp
[Fact]
public async Task ReloadCertificate_wraps_a_disappearing_file_and_keeps_serving()
{
    using var certs = new TestCertificates();
    await using var listener = new TlsSocketListener(ServerOptions(certs));

    File.Delete(certs.ServerPfxPath);
    BrokerConfigurationException failure = Assert.Throws<BrokerConfigurationException>(
        () => listener.ReloadCertificate());
    Assert.Contains("does not exist", failure.Message, StringComparison.Ordinal);

    ValueTask<TransportSide?> accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);
    (TcpClient tcp, SslStream ssl) = await TlsTestClient.ConnectAsync(listener.AnnouncedPort);
    using (tcp)
    using (ssl)
    {
        Assert.Equal("CN=localhost", TlsTestClient.Subject(ssl));
        _ = Assert.IsType<TransportSide>(await accepted);
    }
}
```

```csharp
[Fact]
public async Task Reload_during_an_in_flight_handshake_keeps_that_handshake_on_the_old_certificate()
{
    using var certs = new TestCertificates();
    BrokerTlsOptions options = ServerOptions(certs);
    options.HandshakeTimeout = TimeSpan.FromSeconds(10);
    await using var listener = new TlsSocketListener(options);

    ValueTask<TransportSide?> accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);

    using var tcp = new TcpClient();
    await tcp.ConnectAsync(IPAddress.Loopback, listener.AnnouncedPort,
        TestContext.Current.CancellationToken);
    await Task.Delay(250, TestContext.Current.CancellationToken); // accept loop is in the handshake

    certs.ReplaceServerPfx();
    listener.ReloadCertificate();

    using var ssl = new SslStream(tcp.GetStream(), leaveInnerStreamOpen: false, (_, _, _, _) => true);
    await ssl.AuthenticateAsClientAsync(
        new SslClientAuthenticationOptions { TargetHost = "localhost" },
        TestContext.Current.CancellationToken);
    Assert.Equal("CN=localhost", TlsTestClient.Subject(ssl));

    TransportSide side = Assert.IsType<TransportSide>(await accepted);
    byte[] payload = [4, 5];
    await ssl.WriteAsync(payload, TestContext.Current.CancellationToken);
    Assert.Equal(payload, await TlsTestClient.ReadExactlyAsync(side.Reader, payload.Length));
}
```

```csharp
[Fact]
public async Task ReloadCertificate_after_dispose_throws_ObjectDisposedException()
{
    using var certs = new TestCertificates();
    var listener = new TlsSocketListener(ServerOptions(certs));
    await listener.DisposeAsync();

    Assert.Throws<ObjectDisposedException>(() => listener.ReloadCertificate());
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `dotnet build RedisMQ.sln -c Release`, then `dotnet exec tests\RedisMQ.Broker.Tests\bin\Release\net10.0\RedisMQ.Broker.Tests.dll -class "RedisMQ.Broker.Tests.TlsCertificateReloadTests"`

Expected: build failure because `ReloadCertificate` and the `TestCertificates` helpers are not defined.

- [ ] **Step 3: Implement the state and manual reload**

In `TlsSocketListener`, replace the `_certificate` and `_authentication` fields with:

```csharp
private CertificateState? _state;
private readonly object _reloadGate = new();
private bool _disposed;
```

Add the private state class:

```csharp
private sealed class CertificateState
{
    private readonly object _gate = new();
    private int _leases;
    private bool _retired;
    private bool _disposed;

    public CertificateState(BrokerCertificate certificate)
    {
        Certificate = certificate;
        try
        {
            Authentication = certificate.CreateAuthenticationOptions();
        }
        catch
        {
            certificate.Dispose();
            throw;
        }
    }

    public BrokerCertificate Certificate { get; }

    public SslServerAuthenticationOptions Authentication { get; }

    public bool TryAcquire()
    {
        lock (_gate)
        {
            if (_retired || _disposed)
            {
                return false;
            }

            _leases++;
            return true;
        }
    }

    public void Release()
    {
        lock (_gate)
        {
            _leases--;
            if (_retired && _leases == 0)
            {
                DisposeLocked();
            }
        }
    }

    public void Retire()
    {
        lock (_gate)
        {
            _retired = true;
            if (_leases == 0)
            {
                DisposeLocked();
            }
        }
    }

    private void DisposeLocked()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        Certificate.Dispose();
    }
}
```

Keep the public constructor but route it through a private core:

```csharp
public TlsSocketListener(BrokerTlsOptions options, BrokerDiagnostics? diagnostics = null)
    : this(options, diagnostics, initial: null)
{
}

internal TlsSocketListener(
    BrokerTlsOptions options,
    BrokerCertificate certificate,
    BrokerDiagnostics? diagnostics = null)
    : this(options, diagnostics, certificate)
{
    ArgumentNullException.ThrowIfNull(certificate);
}

private TlsSocketListener(
    BrokerTlsOptions options,
    BrokerDiagnostics? diagnostics,
    BrokerCertificate? initial)
{
    ArgumentNullException.ThrowIfNull(options);
    _options = options;
    _diagnostics = diagnostics ?? new BrokerDiagnostics();
    _state = new CertificateState(initial ?? BrokerCertificate.Load(options));
    (_socket, _announcedPort) = SocketBinder.Bind(options.Port);
}
```

Add `ReloadCertificate` and its loader. `BrokerCertificate.Load` already wraps crypto failures; normalize raw I/O and permission failures too:

```csharp
public void ReloadCertificate()
{
    lock (_reloadGate)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ReloadCore();
    }
}

private void ReloadCore()
{
    CertificateState next = LoadState();
    CertificateState? previous = Interlocked.Exchange(ref _state, next);
    previous?.Retire();
}

private CertificateState LoadState()
{
    BrokerCertificate certificate;
    try
    {
        certificate = BrokerCertificate.Load(_options);
    }
    catch (BrokerConfigurationException)
    {
        throw;
    }
    catch (Exception exception) when (
        exception is IOException or UnauthorizedAccessException
            or System.Security.Cryptography.CryptographicException
            or System.Security.SecurityException
            or ArgumentException or NotSupportedException)
    {
        throw new BrokerConfigurationException(
            $"Could not reload the TLS certificate material: {exception.Message}", exception);
    }

    return new CertificateState(certificate);
}
```

In `AcceptAsync`, replace the `_authentication` use with a lease:

```csharp
CertificateState? state = AcquireState();
if (state is null)
{
    ssl.Dispose();
    return null;
}

try
{
    // existing AuthenticateAsServerAsync, metrics, return and catch/continue
}
finally
{
    state.Release();
}

private CertificateState? AcquireState()
{
    while (true)
    {
        CertificateState? state = Volatile.Read(ref _state);
        if (state is null)
        {
            return null;
        }

        if (state.TryAcquire())
        {
            return state;
        }
    }
}
```

Replace `DisposeAsync` with:

```csharp
public ValueTask DisposeAsync()
{
    Socket? socket = Interlocked.Exchange(ref _socket, null);
    if (socket is not null)
    {
        try
        {
            socket.Dispose();
        }
        catch
        {
            // A disposed socket is disposed; concurrent accept holders unwind.
        }
    }

    CertificateState? state;
    lock (_reloadGate)
    {
        _disposed = true;
        state = Interlocked.Exchange(ref _state, null);
    }

    state?.Retire();
    return ValueTask.CompletedTask;
}
```

Update the `BrokerCertificate` class summary from "Loading happens once at startup" to "Loaded at startup and whenever the listener reloads".

- [ ] **Step 4: Run the tests to verify they pass**

Run: `dotnet build RedisMQ.sln -c Release` then the command from Step 2.

Expected: all `TlsCertificateReloadTests` pass. Run the existing `TlsTransportTests`, `TlsDiagnosticsTests` and `BrokerListenersTests` too; they must stay green.

- [ ] **Step 5: Commit**

```bash
git add src/RedisMQ.Broker/Transport/TlsSocketListener.cs src/RedisMQ.Broker/Transport/BrokerCertificate.cs tests/RedisMQ.Broker.Tests/TlsTestClient.cs tests/RedisMQ.Broker.Tests/TestCertificates.cs tests/RedisMQ.Broker.Tests/TlsCertificateReloadTests.cs
git commit -m "feat(tls): swap certificate state on manual reload"
```

---

### Task 3: Report reload outcomes through diagnostics

**Files:**
- Modify: `src/RedisMQ.Broker/Diagnostics/BrokerLog.cs`
- Modify: `src/RedisMQ.Broker/Diagnostics/BrokerDiagnostics.cs`
- Modify: `src/RedisMQ.Broker/Transport/TlsSocketListener.cs`
- Create: `tests/RedisMQ.Broker.Tests/TlsCertificateReloadDiagnosticsTests.cs`

**Interfaces:**
- Produces: `BrokerLogEvent.TlsCertificateReloaded` and `BrokerLogEvent.TlsCertificateReloadFailed`; `internal Counter<long> BrokerDiagnostics.TlsCertificateReloads`; instrument `redismq.tls.certificate.reloads` with tag `result=success|failure`; private `FileStamp`, `MaterialStamp`, `CaptureStamp`, `_failedStamp`.
- Consumes: `ReloadCore`, `LoadState`, `_state` from Task 2.

- [ ] **Step 1: Write the failing tests**

Create `TlsCertificateReloadDiagnosticsTests` with `ServerOptions` (same shape as Task 2, interval zero) and the same file usings as `TlsCertificateReloadTests` plus `using System.Globalization;`:

```csharp
[Fact]
public async Task Reload_success_is_counted_and_logged()
{
    using var certs = new TestCertificates();
    var sink = new RecordingLogSink();
    using var diag = new BrokerDiagnostics("reload-ok", sink);
    using var meter = new MeterCollector();
    await using var listener = new TlsSocketListener(ServerOptions(certs), diag);

    certs.ReplaceServerPfx();
    listener.ReloadCertificate();

    MeasurementRecord reload = Assert.Single(
        meter.For("redismq.tls.certificate.reloads"),
        r => r.Tags["broker.instance"] is "reload-ok" && (string?)r.Tags["result"] == "success");
    Assert.Equal(1, reload.LongValue);

    BrokerLogEntry entry = Assert.Single(
        sink.Entries, e => e.Event == BrokerLogEvent.TlsCertificateReloaded);
    Assert.Equal(BrokerLogLevel.Information, entry.Level);
    string thumbprint = Assert.IsType<string>(
        entry.Data!.Single(d => d.Key == "thumbprint").Value);
    string notAfter = Assert.IsType<string>(
        entry.Data!.Single(d => d.Key == "notAfter").Value);
    Assert.False(string.IsNullOrWhiteSpace(thumbprint));
    Assert.True(DateTime.TryParse(
        notAfter, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out _));
    Assert.DoesNotContain(entry.Data!, d =>
        d.Value?.ToString()?.Contains(certs.ServerPfxPath, StringComparison.Ordinal) == true);
    Assert.DoesNotContain(entry.Data!, d =>
        d.Value?.ToString()?.Contains(TestCertificates.Password, StringComparison.Ordinal) == true);
}
```

```csharp
[Fact]
public async Task Reload_failure_is_counted_and_logged_once_per_stamp()
{
    using var certs = new TestCertificates();
    var sink = new RecordingLogSink();
    using var diag = new BrokerDiagnostics("reload-fail", sink);
    using var meter = new MeterCollector();
    await using var listener = new TlsSocketListener(ServerOptions(certs), diag);

    certs.CorruptServerPfx();
    Assert.Throws<BrokerConfigurationException>(() => listener.ReloadCertificate());
    Assert.Throws<BrokerConfigurationException>(() => listener.ReloadCertificate());

    int failures = meter.For("redismq.tls.certificate.reloads").Count(
        r => r.Tags["broker.instance"] is "reload-fail"
            && (string?)r.Tags["result"] == "failure");
    Assert.Equal(2, failures);

    BrokerLogEntry entry = Assert.Single(
        sink.Entries, e => e.Event == BrokerLogEvent.TlsCertificateReloadFailed);
    Assert.Equal(BrokerLogLevel.Warning, entry.Level);
    Assert.Equal("BrokerConfigurationException",
        entry.Data!.Single(d => d.Key == "exception").Value);
}
```

```csharp
[Fact]
public async Task Manual_reload_always_reloads_even_when_the_stamp_is_unchanged()
{
    using var certs = new TestCertificates();
    using var diag = new BrokerDiagnostics("reload-manual");
    using var meter = new MeterCollector();
    await using var listener = new TlsSocketListener(ServerOptions(certs), diag);

    listener.ReloadCertificate();
    listener.ReloadCertificate();

    Assert.Equal(2, meter.For("redismq.tls.certificate.reloads").Count(
        r => r.Tags["broker.instance"] is "reload-manual"
            && (string?)r.Tags["result"] == "success"));
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `dotnet build RedisMQ.sln -c Release`, then `dotnet exec tests\RedisMQ.Broker.Tests\bin\Release\net10.0\RedisMQ.Broker.Tests.dll -class "RedisMQ.Broker.Tests.TlsCertificateReloadDiagnosticsTests"`

Expected: build failure because the log events and counter are not defined.

- [ ] **Step 3: Add the events, counter and reporting**

Append to `BrokerLogEvent`:

```csharp
TlsCertificateReloaded,
TlsCertificateReloadFailed,
```

In `BrokerDiagnostics`, create after `TlsHandshakes`:

```csharp
TlsCertificateReloads = CreateCounter(
    "redismq.tls.certificate.reloads", "{attempt}",
    "TLS certificate reload attempts, by result.");
```

Add the property after `TlsHandshakes`:

```csharp
internal Counter<long> TlsCertificateReloads { get; }
```

Add the stamp types:

```csharp
private readonly record struct FileStamp(bool Exists, long Length, long LastWriteUtcTicks);

private readonly record struct MaterialStamp(
    FileStamp Certificate, FileStamp Key, FileStamp Authority);

private static MaterialStamp CaptureStamp(BrokerTlsOptions options) => new(
    CaptureFile(options.CertificatePath),
    CaptureFile(options.CertificateKeyPath),
    options.ClientCertificateRequired
        ? CaptureFile(options.ClientCertificateAuthorityPath)
        : default);

private static FileStamp CaptureFile(string? path)
{
    if (string.IsNullOrWhiteSpace(path))
    {
        return default;
    }

    try
    {
        var info = new FileInfo(path);
        return info.Exists
            ? new FileStamp(true, info.Length, info.LastWriteTimeUtc.Ticks)
            : default;
    }
    catch (Exception exception) when (
        exception is IOException or UnauthorizedAccessException
            or ArgumentException or NotSupportedException)
    {
        return default;
    }
}
```

Change `ReloadCertificate` to pass the pre-load stamp:

```csharp
public void ReloadCertificate()
{
    lock (_reloadGate)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ReloadCore(CaptureStamp(_options));
    }
}
```

Add the per-stamp dedupe field:

```csharp
private MaterialStamp? _failedStamp;
```

In `ReloadCore`, wrap the load:

```csharp
private void ReloadCore(MaterialStamp stamp)
{
    CertificateState next;
    try
    {
        next = LoadState();
    }
    catch (BrokerConfigurationException exception)
    {
        _diagnostics.Count(
            _diagnostics.TlsCertificateReloads,
            new TagList { { "result", "failure" } });
        if (_failedStamp != stamp)
        {
            _failedStamp = stamp;
            if (_diagnostics.IsLogEnabled(BrokerLogLevel.Warning))
            {
                _diagnostics.WriteLog(
                    BrokerLogLevel.Warning,
                    BrokerLogEvent.TlsCertificateReloadFailed,
                    "TLS certificate reload failed; the previous certificate is still serving",
                    data:
                    [
                        new KeyValuePair<string, object?>(
                            "exception", exception.GetType().Name),
                    ]);
            }
        }

        throw;
    }

    CertificateState? previous = Interlocked.Exchange(ref _state, next);
    previous?.Retire();
    _failedStamp = null;

    _diagnostics.Count(
        _diagnostics.TlsCertificateReloads,
        new TagList { { "result", "success" } });
    if (_diagnostics.IsLogEnabled(BrokerLogLevel.Information))
    {
        X509Certificate2 certificate = next.Certificate.Certificate;
        _diagnostics.WriteLog(
            BrokerLogLevel.Information,
            BrokerLogEvent.TlsCertificateReloaded,
            "TLS certificate reloaded",
            data:
            [
                new KeyValuePair<string, object?>("thumbprint", certificate.Thumbprint),
                new KeyValuePair<string, object?>(
                    "notAfter",
                    certificate.NotAfter.ToUniversalTime().ToString(
                        "O", CultureInfo.InvariantCulture)),
            ]);
    }
}
```

Add `using System.Globalization;` and `using System.Security.Cryptography.X509Certificates;` to `TlsSocketListener`.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `dotnet build RedisMQ.sln -c Release` then the command from Step 2.

Expected: all diagnostics reload tests pass. `BrokerDiagnosticsTests` and `TlsDiagnosticsTests` stay green.

- [ ] **Step 5: Commit**

```bash
git add src/RedisMQ.Broker/Diagnostics/BrokerLog.cs src/RedisMQ.Broker/Diagnostics/BrokerDiagnostics.cs src/RedisMQ.Broker/Transport/TlsSocketListener.cs tests/RedisMQ.Broker.Tests/TlsCertificateReloadDiagnosticsTests.cs
git commit -m "feat(tls): report certificate reload outcomes"
```

---

### Task 4: Poll the configured files and reload on change

**Files:**
- Modify: `src/RedisMQ.Broker/Transport/TlsSocketListener.cs`
- Modify: `tests/RedisMQ.Broker.Tests/TlsCertificateReloadTests.cs`

**Interfaces:**
- Produces: private `_stamp`, `StartPoller`, `PollAsync`, `TryReloadIfChanged`.
- Consumes: `FileStamp`, `MaterialStamp`, `CaptureStamp`, `ReloadCore` from Task 3.

- [ ] **Step 1: Write the failing tests**

Add to `TlsCertificateReloadTests`:

```csharp
[Fact]
public async Task Poller_reloads_after_file_replacement()
{
    using var certs = new TestCertificates();
    using var diag = new BrokerDiagnostics("reload-poller");
    using var meter = new MeterCollector();
    BrokerTlsOptions options = ServerOptions(certs);
    options.CertificateReloadInterval = TimeSpan.FromMilliseconds(50);
    await using var listener = new TlsSocketListener(options, diag);

    certs.ReplaceServerPfx();
    await TlsTestClient.WaitUntilAsync(
        () => meter.For("redismq.tls.certificate.reloads").Any(
            r => r.Tags["broker.instance"] is "reload-poller"
                && (string?)r.Tags["result"] == "success"),
        TimeSpan.FromSeconds(5));

    ValueTask<TransportSide?> accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);
    (TcpClient tcp, SslStream ssl) = await TlsTestClient.ConnectAsync(listener.AnnouncedPort);
    using (tcp)
    using (ssl)
    {
        Assert.Equal("CN=localhost-rotated", TlsTestClient.Subject(ssl));
        _ = Assert.IsType<TransportSide>(await accepted);
    }
}
```

```csharp
[Fact]
public async Task Poller_does_not_reload_twice_for_one_stamp()
{
    using var certs = new TestCertificates();
    using var diag = new BrokerDiagnostics("reload-once");
    using var meter = new MeterCollector();
    BrokerTlsOptions options = ServerOptions(certs);
    options.CertificateReloadInterval = TimeSpan.FromMilliseconds(50);
    await using var listener = new TlsSocketListener(options, diag);

    certs.ReplaceServerPfx();
    await TlsTestClient.WaitUntilAsync(
        () => meter.For("redismq.tls.certificate.reloads").Any(
            r => r.Tags["broker.instance"] is "reload-once"
                && (string?)r.Tags["result"] == "success"),
        TimeSpan.FromSeconds(5));
    await Task.Delay(250, TestContext.Current.CancellationToken);

    Assert.Single(meter.For("redismq.tls.certificate.reloads")
        .Where(r => r.Tags["broker.instance"] is "reload-once"
            && (string?)r.Tags["result"] == "success"));
}
```

```csharp
[Fact]
public async Task Dispose_stops_the_poller()
{
    using var certs = new TestCertificates();
    using var diag = new BrokerDiagnostics("reload-dispose");
    using var meter = new MeterCollector();
    BrokerTlsOptions options = ServerOptions(certs);
    options.CertificateReloadInterval = TimeSpan.FromMilliseconds(50);
    var listener = new TlsSocketListener(options, diag);

    await listener.DisposeAsync();
    certs.ReplaceServerPfx();
    await Task.Delay(250, TestContext.Current.CancellationToken);

    Assert.Empty(meter.For("redismq.tls.certificate.reloads")
        .Where(r => r.Tags["broker.instance"] is "reload-dispose"));
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `dotnet build RedisMQ.sln -c Release`, then `dotnet exec tests\RedisMQ.Broker.Tests\bin\Release\net10.0\RedisMQ.Broker.Tests.dll -class "RedisMQ.Broker.Tests.TlsCertificateReloadTests"`

Expected: `Poller_reloads_after_file_replacement` and `Poller_does_not_reload_twice_for_one_stamp` fail because the interval is still ignored. `Dispose_stops_the_poller` passes trivially until the poller exists and then guards against a poller that outlives disposal.

- [ ] **Step 3: Implement the stamp and poller**

Add the current-stamp field, poller fields and poller constant to `TlsSocketListener`. `FileStamp`, `MaterialStamp`, `CaptureStamp` and `CaptureFile` were added in Task 3.

```csharp
private MaterialStamp _stamp;
private CancellationTokenSource? _reloadCts;
private Task? _reloadTask;

private static readonly TimeSpan MinimumReloadInterval = TimeSpan.FromMilliseconds(10);
```

Replace `DisposeAsync` with the poller-aware version. It cancels and awaits the poller first, then ends the accept stream and retires the current state:

```csharp
public async ValueTask DisposeAsync()
{
    CancellationTokenSource? cts = Interlocked.Exchange(ref _reloadCts, null);
    Task? poller = _reloadTask;
    if (cts is not null)
    {
        cts.Cancel();
    }

    if (poller is not null)
    {
        try
        {
            await poller.ConfigureAwait(false);
        }
        catch
        {
            // The poller observes its own cancellation and reload failures.
        }
    }

    cts?.Dispose();

    Socket? socket = Interlocked.Exchange(ref _socket, null);
    if (socket is not null)
    {
        try
        {
            socket.Dispose();
        }
        catch
        {
            // A disposed socket is disposed; concurrent accept holders unwind.
        }
    }

    CertificateState? state;
    lock (_reloadGate)
    {
        _disposed = true;
        state = Interlocked.Exchange(ref _state, null);
    }

    state?.Retire();
}
```

Seed `_stamp` in the private constructor before loading:

```csharp
_stamp = CaptureStamp(options);
_state = new CertificateState(initial ?? BrokerCertificate.Load(options));
```

In `ReloadCore`, store the successful stamp next to `_failedStamp = null;`:

```csharp
_stamp = stamp;
_failedStamp = null;
```

At the end of the private constructor, after `SocketBinder.Bind`, call `StartPoller()`.

```csharp
private void StartPoller()
{
    TimeSpan interval = _options.CertificateReloadInterval;
    if (interval <= TimeSpan.Zero)
    {
        return;
    }

    if (interval < MinimumReloadInterval)
    {
        interval = MinimumReloadInterval;
    }

    _reloadCts = new CancellationTokenSource();
    _reloadTask = PollAsync(interval, _reloadCts.Token);
}

private async Task PollAsync(TimeSpan interval, CancellationToken cancellationToken)
{
    using var timer = new PeriodicTimer(interval);
    try
    {
        while (await timer.WaitForNextTickAsync(cancellationToken))
        {
            try
            {
                TryReloadIfChanged();
            }
            catch (ObjectDisposedException)
            {
                return;
            }
            catch
            {
                // A reload failure is logged and counted by ReloadCore; one bad file
                // must never stop the loop.
            }
        }
    }
    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
    {
    }
}

private void TryReloadIfChanged()
{
    lock (_reloadGate)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        MaterialStamp stamp = CaptureStamp(_options);
        if (stamp == _stamp)
        {
            return;
        }

        ReloadCore(stamp);
    }
}
```

`ReloadCertificate` already uses `_reloadGate`, so manual and polled reloads serialize.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `dotnet build RedisMQ.sln -c Release` then the command from Step 2.

Expected: all reload tests pass. Run the class twice to catch timing flakes.

- [ ] **Step 5: Commit**

```bash
git add src/RedisMQ.Broker/Transport/TlsSocketListener.cs tests/RedisMQ.Broker.Tests/TlsCertificateReloadTests.cs
git commit -m "feat(tls): poll certificate files for rotation"
```

---

### Task 5: Cover PEM and mTLS CA rotation

**Files:**
- Modify: `tests/RedisMQ.Broker.Tests/TlsCertificateReloadTests.cs`

**Interfaces:**
- Consumes: `TestCertificates.ReplaceServerPem`, `TestCertificates.ReplaceClientAuthority`, `TlsTestClient`.

- [ ] **Step 1: Write the failing tests**

Add to `TlsCertificateReloadTests`:

```csharp
[Fact]
public async Task Pem_pair_reload_swaps_in_new_material()
{
    using var certs = new TestCertificates();
    BrokerTlsOptions options = new()
    {
        Enabled = true,
        Port = 0,
        CertificatePath = certs.ServerCertPemPath,
        CertificateKeyPath = certs.ServerKeyPemPath,
        HandshakeTimeout = TimeSpan.FromSeconds(5),
        CertificateReloadInterval = TimeSpan.Zero,
    };
    await using var listener = new TlsSocketListener(options);

    certs.ReplaceServerPem();
    listener.ReloadCertificate();

    ValueTask<TransportSide?> accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);
    (TcpClient tcp, SslStream ssl) = await TlsTestClient.ConnectAsync(listener.AnnouncedPort);
    using (tcp)
    using (ssl)
    {
        Assert.Equal("CN=localhost-rotated", TlsTestClient.Subject(ssl));
        _ = Assert.IsType<TransportSide>(await accepted);
    }
}
```

```csharp
[Fact]
public async Task Mutual_tls_ca_bundle_is_reloaded()
{
    using var certs = new TestCertificates();
    BrokerTlsOptions options = ServerOptions(certs);
    options.ClientCertificateRequired = true;
    options.ClientCertificateAuthorityPath = certs.CaPemPath;
    await using var listener = new TlsSocketListener(options);

    ValueTask<TransportSide?> oldAccept = listener.AcceptAsync(TestContext.Current.CancellationToken);
    (TcpClient oldTcp, SslStream oldSsl) = await TlsTestClient.ConnectAsync(
        listener.AnnouncedPort, certs.ClientCertificate);
    using (oldTcp)
    using (oldSsl)
    {
        TransportSide oldSide = Assert.IsType<TransportSide>(await oldAccept);

        using X509Certificate2 newClient = certs.ReplaceClientAuthority();
        listener.ReloadCertificate();

        ValueTask<TransportSide?> newAccept = listener.AcceptAsync(TestContext.Current.CancellationToken);
        (TcpClient newTcp, SslStream newSsl) = await TlsTestClient.ConnectAsync(
            listener.AnnouncedPort, newClient);
        using (newTcp)
        using (newSsl)
        {
            _ = Assert.IsType<TransportSide>(await newAccept);
        }

        byte[] payload = [7, 7];
        await oldSsl.WriteAsync(payload, TestContext.Current.CancellationToken);
        Assert.Equal(payload, await TlsTestClient.ReadExactlyAsync(oldSide.Reader, payload.Length));

        using var refusal = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        ValueTask<TransportSide?> staleAccept = listener.AcceptAsync(refusal.Token);
        try
        {
            (TcpClient staleTcp, SslStream staleSsl) = await TlsTestClient.ConnectAsync(
                listener.AnnouncedPort, certs.ClientCertificate, refusal.Token);
            using (staleTcp)
            using (staleSsl)
            {
                await staleSsl.WriteAsync(new byte[] { 0 }, refusal.Token);
                await staleSsl.ReadExactlyAsync(new byte[1], refusal.Token);
            }

            Assert.Fail("the old CA-signed client was accepted after the CA bundle changed");
        }
        catch (Exception exception) when (
            exception is AuthenticationException or IOException
                or OperationCanceledException or SocketException)
        {
            // expected: the old client no longer chains to the configured CA
        }
        finally
        {
            refusal.Cancel();
            _ = await staleAccept;
        }
    }
}
```

Add `using System.Net.Security;`, `using System.Net.Sockets;`, `using System.Security.Authentication;` and `using System.Security.Cryptography.X509Certificates;` to the test file.

- [ ] **Step 2: Run the new coverage tests**

Run: `dotnet build RedisMQ.sln -c Release`, then `dotnet exec tests\RedisMQ.Broker.Tests\bin\Release\net10.0\RedisMQ.Broker.Tests.dll -class "RedisMQ.Broker.Tests.TlsCertificateReloadTests"`

Expected: both new tests pass. Task 2 already routes every reload through `BrokerCertificate.Load`, so PEM and mTLS CA material need no production change; if either test fails, fix the loader path before continuing.

- [ ] **Step 3: Run the class twice**

Run the command from Step 2 a second time.

Expected: both passes are green; this catches certificate-file timing flakes.

- [ ] **Step 4: Commit**

```bash
git add tests/RedisMQ.Broker.Tests/TlsCertificateReloadTests.cs
git commit -m "test(tls): cover PEM and mTLS CA rotation"
```

---

### Task 6: Prove rotation without restart and update the docs

**Files:**
- Modify: `tests/RedisMQ.Conformance/TestBrokerHost.cs`
- Modify: `tests/RedisMQ.Conformance/TlsFlowTests.cs`
- Modify: `README.md`
- Modify: `docs/API.md`
- Modify: `docs/ARCHITECTURE.md`
- Modify: `docs/PACKAGING.md`
- Modify: `docs/DEVELOPMENT.md`
- Modify: `docs/index.md`
- Modify: `docs/CONFORMANCE.md`

**Interfaces:**
- Produces: `TestBrokerHost.TlsListener` (`TlsSocketListener?`).
- Consumes: `CertificateReloadInterval`, `ReloadCertificate`, the new counter and log events.

- [ ] **Step 1: Write the failing conformance test**

Add to `TestBrokerHost`:

```csharp
/// <summary>The TLS listener when TLS is enabled; null otherwise. Lets a test or host
/// trigger a manual certificate reload.</summary>
public TlsSocketListener? TlsListener =>
    _listeners.OfType<TlsSocketListener>().SingleOrDefault();
```

Add to `TlsFlowTests`:

```csharp
[Fact]
public async Task Tls_rotation_serves_the_new_certificate_without_restarting()
{
    using var certs = new TestCertificates();
    await using TestBrokerHost host = TestBrokerHost.Start(options =>
    {
        options.Tls = new BrokerTlsOptions
        {
            Enabled = true,
            Port = 0,
            CertificatePath = certs.ServerPfxPath,
            CertificatePassword = TestCertificates.Password,
            CertificateReloadInterval = TimeSpan.FromMilliseconds(50),
            HandshakeTimeout = TimeSpan.FromSeconds(5),
        };
    });

    Assert.NotNull(host.TlsListener);
    Assert.Equal("CN=localhost", await ReadRemoteSubjectAsync(host.TlsPort!.Value));

    certs.ReplaceServerPfx();

    await WaitUntilAsync(async () =>
    {
        try
        {
            return (await ReadRemoteSubjectAsync(host.TlsPort.Value))
                == "CN=localhost-rotated";
        }
        catch
        {
            return false;
        }
    }, TimeSpan.FromSeconds(10));

    await using IConnection connection = await ConnectAsync(host, clientCertificatePath: null);
    await using IChannel channel = await connection.CreateChannelAsync(
        cancellationToken: TestContext.Current.CancellationToken);
    await PublishAndGetAsync(channel, "tls-rotation-q", "rotated"u8.ToArray());
}

private static async Task<string> ReadRemoteSubjectAsync(int port)
{
    using var tcp = new TcpClient();
    await tcp.ConnectAsync("localhost", port, TestContext.Current.CancellationToken);
    using var ssl = new SslStream(tcp.GetStream(), leaveInnerStreamOpen: false, (_, _, _, _) => true);
    await ssl.AuthenticateAsClientAsync(
        new SslClientAuthenticationOptions { TargetHost = "localhost" },
        TestContext.Current.CancellationToken);
    return ssl.RemoteCertificate!.Subject;
}

private static async Task WaitUntilAsync(Func<Task<bool>> condition, TimeSpan timeout)
{
    DateTime deadline = DateTime.UtcNow + timeout;
    while (DateTime.UtcNow < deadline)
    {
        if (await condition())
        {
            return;
        }

        await Task.Delay(25, TestContext.Current.CancellationToken);
    }

    Assert.Fail("The rotated certificate was not served before the timeout.");
}
```

Add `using System.Net.Sockets;` to `TlsFlowTests`.

- [ ] **Step 2: Run the test to verify it fails**

Run: `dotnet build RedisMQ.sln -c Release`, then `dotnet exec tests\RedisMQ.Conformance\bin\Release\net10.0\RedisMQ.Conformance.dll -method "RedisMQ.Conformance.TlsFlowTests.Tls_rotation_serves_the_new_certificate_without_restarting"`

Expected: build failure because `TlsListener` is not defined.

- [ ] **Step 3: Run the test to verify it passes**

Run: `dotnet build RedisMQ.sln -c Release` then the command from Step 2.

Expected: PASS, and the follow-up RabbitMQ.Client connection publishes and consumes over the rotated certificate.

- [ ] **Step 4: Update the documentation**

- `README.md`
  - Add `CertificateReloadInterval` to the `BrokerTlsOptions` snippet.
  - Under "TLS host", add a short rotation paragraph: automatic check every 10 s by default, zero disables it, atomic file replacement, invalid replacements keep serving, and `listeners.OfType<TlsSocketListener>().Single().ReloadCertificate()` for an immediate rotation.
  - Remove the "No certificate hot-reload" bullet from "Isn't"; replace it with "**Certificate paths and passwords are startup configuration**" (file contents rotate, but path/password/mTLS/protocol changes restart).
  - Replace the "TLS certificates are loaded at startup" limitation with the rotation behaviour.
  - Remove certificate hot-reload from "What's Next".
  - Update the `TlsFlowTests.cs` row to 4 tests and mention rotation.
  - Update all suite totals and direct-runner comments to the observed counts.
- `docs/API.md`
  - Add `CertificateReloadInterval` to the `BrokerTlsOptions` snippet and describe its semantics.
  - Add reload bullets: automatic polling, manual API, state/lease behaviour, `BrokerConfigurationException`, listener lookup pattern.
  - Add `ReloadCertificate()` to the `TlsSocketListener` snippet and describe it.
  - Update the `BrokerCertificate` description to "loaded at startup and on reload".
  - Append `TlsCertificateReloaded, TlsCertificateReloadFailed` to the `BrokerLogEvent` snippet.
  - Add `redismq.tls.certificate.reloads` to the metrics table.
- `docs/ARCHITECTURE.md`
  - In the TLS section, describe `CertificateState`, the lease, the atomic swap, the poller, and why the handshake path never touches the filesystem.
  - Replace "Certificate rotation requires a restart" with the new behaviour and the startup-only limits.
- `docs/PACKAGING.md`
  - Add `Broker:Tls:CertificateReloadInterval` to the configuration table.
  - Replace the "no hot reload" paragraph with a rotation recipe: replace the PFX or PEM pair atomically, wait up to the interval, or call the listener's `ReloadCertificate()`.
- `docs/DEVELOPMENT.md`
  - Remove certificate hot-reload from "Remaining work toward production v1".
  - Update the test-target table to the observed totals.
- `docs/index.md`
  - Update the test counts and remove certificate hot-reload from "What remains for production v1".
- `docs/CONFORMANCE.md`
  - Update the `TlsFlowTests.cs` row to 4 tests and remove the "TLS certificate rotation requires a restart" limitation.

- [ ] **Step 5: Run the full verification**

```powershell
dotnet build RedisMQ.sln -c Release
dotnet exec tests\RedisMQ.Broker.Tests\bin\Release\net10.0\RedisMQ.Broker.Tests.dll
dotnet exec tests\RedisMQ.Broker.Tests\bin\Release\net10.0\RedisMQ.Broker.Tests.dll
dotnet exec tests\RedisMQ.Conformance\bin\Release\net10.0\RedisMQ.Conformance.dll
dotnet exec tests\RedisMQ.Conformance\bin\Release\net10.0\RedisMQ.Conformance.dll
dotnet exec tests\RedisMQ.Hosting.Tests\bin\Release\net10.0\RedisMQ.Hosting.Tests.dll
```

Expected: build has no new warnings; Broker, Conformance and Hosting suites have zero failures. The second Broker and Conformance runs catch TLS timing flakes. Redis tests are unaffected and may skip without Redis.

- [ ] **Step 6: Commit**

```bash
git add tests/RedisMQ.Conformance/TestBrokerHost.cs tests/RedisMQ.Conformance/TlsFlowTests.cs README.md docs/API.md docs/ARCHITECTURE.md docs/PACKAGING.md docs/DEVELOPMENT.md docs/index.md docs/CONFORMANCE.md
git commit -m "test(tls): prove rotation without restart and document it"
```

---

## Self-Review

**Spec coverage:** The plan covers the interval option (Task 1), atomic state/lease swap and manual API (Task 2), success/failure diagnostics and per-stamp log dedupe (Task 3), polling and stamp detection (Task 4), mTLS CA and PEM rotation (Task 5), and the end-to-end no-restart proof plus documentation (Task 6). The non-goals (path/password/mTLS/protocol changes, renegotiation, watchers, health fields) are explicitly left out of every task.

**Step scan:** Tasks 1–4 and 6 start with a failing test, implement only what the test needs, re-run the test, and commit. Task 5 adds coverage for PEM and mTLS CA material that Task 2's loader already supports; it is test-only. The state-machine and poller steps include code because the lease and stamp algorithms are not determined by the signatures alone; the rest are signatures, assertions and exact values.

**Type consistency:** `ReloadCertificate`, `CertificateState`, `MaterialStamp`, `FileStamp`, `CaptureStamp`, `TlsCertificateReloads`, `TlsCertificateReloaded`, `TlsCertificateReloadFailed`, `TestCertificates.ReplaceServerPfx`, `ReplaceServerPem`, `ReplaceClientAuthority`, `TlsTestClient`, and `TestBrokerHost.TlsListener` are defined once and used with the same names and types in later tasks.

**Review Focus coverage:** The five review-focus failure modes each have a named test in the task that owns the code.

**Proportion:** The plan names the files, signatures, assertions and the two non-obvious algorithms. It transcribes the tests that pin the review-focus behaviour and the state/lease and stamp/poller algorithms; it does not transcribe the full listener or the existing tests.
