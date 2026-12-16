using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.IO.Pipelines;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Server;

namespace RedisMQ.Broker.Transport;

/// <summary>
/// The TLS <see cref="IListenerTransport"/>: binds a socket exactly like
/// <see cref="SocketListener"/>, then wraps each accepted socket in an
/// <see cref="SslStream"/>. A failed, timed-out or client-certificate-rejected
/// handshake closes only that socket — the accept stream continues — so a bad peer
/// can never stop the listener. A successful handshake becomes a
/// <see cref="TransportSide"/> over the encrypted stream.
/// </summary>
public sealed class TlsSocketListener : IListenerTransport, IAsyncDisposable
{
    private Socket? _socket;
    private readonly int _announcedPort;
    private readonly BrokerTlsOptions _options;
    private readonly BrokerSocketOptions? _socketOptions;
    private readonly BrokerDiagnostics _diagnostics;
    private CertificateState? _state;
    private readonly object _reloadGate = new();
    private MaterialStamp _stamp;
    private MaterialStamp? _failedStamp;
    private CancellationTokenSource? _reloadCts;
    private Task? _reloadTask;
    private bool _disposed;

    private static readonly TimeSpan MinimumReloadInterval = TimeSpan.FromMilliseconds(10);

    // PeriodicTimer rejects periods above (uint.MaxValue - 1) milliseconds.
    private static readonly TimeSpan MaximumReloadInterval =
        TimeSpan.FromTicks((uint.MaxValue - 1L) * TimeSpan.TicksPerMillisecond);

    /// <summary>Loads the configured certificate and binds the TLS port.</summary>
    public TlsSocketListener(
        BrokerTlsOptions options,
        BrokerDiagnostics? diagnostics = null,
        BrokerSocketOptions? socketOptions = null)
        : this(options, diagnostics, initial: null, socketOptions)
    {
    }

    /// <summary>A listener over an already-loaded certificate: it becomes the initial
    /// state and is owned by the listener. Every later reload loads the configured
    /// material through <see cref="BrokerCertificate.Load"/>.</summary>
    internal TlsSocketListener(
        BrokerTlsOptions options,
        BrokerCertificate certificate,
        BrokerDiagnostics? diagnostics = null,
        BrokerSocketOptions? socketOptions = null)
        : this(
            options,
            diagnostics,
            certificate ?? throw new ArgumentNullException(nameof(certificate)),
            socketOptions)
    {
    }

    private TlsSocketListener(
        BrokerTlsOptions options,
        BrokerDiagnostics? diagnostics,
        BrokerCertificate? initial,
        BrokerSocketOptions? socketOptions = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;
        _socketOptions = socketOptions;
        _diagnostics = diagnostics ?? new BrokerDiagnostics();
        try
        {
            _stamp = CaptureStamp(options);
            _state = new CertificateState(initial ?? BrokerCertificate.Load(options));
            (_socket, _announcedPort) = SocketBinder.Bind(
                options.Port,
                (socketOptions ?? BrokerSocketTuner.Default).Backlog);
            StartPoller();
        }
        catch
        {
            CancellationTokenSource? cts = Interlocked.Exchange(ref _reloadCts, null);
            if (cts is not null)
            {
                cts.Cancel();
                cts.Dispose();
            }

            Socket? socket = Interlocked.Exchange(ref _socket, null);
            if (socket is not null)
            {
                socket.Dispose();
            }

            CertificateState? state = Interlocked.Exchange(ref _state, null);
            state?.Retire();
            throw;
        }
    }

    /// <summary>The port the bound TLS listener is reachable on (0 requested →
    /// OS-assigned).</summary>
    public int AnnouncedPort => _announcedPort;

    /// <inheritdoc/>
    int? IListenerTransport.AnnouncedPort => _announcedPort;

    /// <summary>Loads a complete replacement from the configured material and swaps it
    /// in for new handshakes. The previous state retires once its last in-flight
    /// handshake releases it. A load failure throws
    /// <see cref="BrokerConfigurationException"/> and keeps the current certificate
    /// serving.</summary>
    /// <exception cref="BrokerConfigurationException">The configured certificate
    /// material cannot be loaded. When a loader exception is the cause it is preserved
    /// as <see cref="Exception.InnerException"/>; validation failures such as a missing
    /// file, absent private key or empty CA bundle have no underlying exception.</exception>
    /// <exception cref="ObjectDisposedException">The listener has been disposed.</exception>
    public void ReloadCertificate()
    {
        lock (_reloadGate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            ReloadCore(CaptureStamp(_options));
        }
    }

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
            if (_failedStamp != stamp && _diagnostics.IsLogEnabled(BrokerLogLevel.Warning))
            {
                _failedStamp = stamp;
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

            throw;
        }

        CertificateState? previous = Interlocked.Exchange(ref _state, next);
        previous?.Retire();
        _stamp = stamp;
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
                or System.Security.SecurityException
                or ArgumentException or NotSupportedException)
        {
            return default;
        }
    }

    private readonly record struct FileStamp(bool Exists, long Length, long LastWriteUtcTicks);

    private readonly record struct MaterialStamp(
        FileStamp Certificate, FileStamp Key, FileStamp Authority);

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

    /// <inheritdoc/>
    public async ValueTask<TransportSide?> AcceptAsync(CancellationToken cancellationToken = default)
    {
        while (true)
        {
            Socket? socket = _socket;
            if (socket is null)
            {
                return null;
            }

            Socket accepted;
            try
            {
                accepted = await socket.AcceptAsync(cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return null; // stopping
            }
            catch (ObjectDisposedException)
            {
                return null; // the listener was discarded: accept stream ends
            }
            catch (SocketException)
            {
                return null; // listener closed underneath: treated the same way
            }

            // The SslStream owns the NetworkStream, which owns the accepted socket, so
            // disposing the SslStream on failure closes the peer.
            BrokerSocketTuner.Apply(accepted, _socketOptions ?? BrokerSocketTuner.Default);
            var ssl = new SslStream(new NetworkStream(accepted, ownsSocket: true), leaveInnerStreamOpen: false);
            CertificateState? state = AcquireState();
            if (state is null)
            {
                ssl.Dispose();
                return null;
            }

            try
            {
                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                timeout.CancelAfter(_options.HandshakeTimeout);
                long started = Stopwatch.GetTimestamp();
                try
                {
                    await ssl.AuthenticateAsServerAsync(state.Authentication, timeout.Token);
                    _diagnostics.Count(
                        _diagnostics.TlsHandshakes,
                        new TagList { { "result", "success" } });
                    _diagnostics.Measure(
                        _diagnostics.TlsHandshakeDuration,
                        Stopwatch.GetElapsedTime(started).TotalSeconds,
                        new TagList { { "result", "success" } });
                    return new TransportSide(PipeReader.Create(ssl), PipeWriter.Create(ssl));
                }
                catch (Exception exception) when (
                    exception is AuthenticationException or IOException or SocketException or OperationCanceledException)
                {
                    ssl.Dispose();
                    if (cancellationToken.IsCancellationRequested)
                    {
                        return null;
                    }

                    // A failure is one peer's attempt: count it, but log only the exception
                    // type at Debug so hostile traffic cannot flood the host's log.
                    _diagnostics.Count(
                        _diagnostics.TlsHandshakes,
                        new TagList { { "result", "failure" } });
                    _diagnostics.Measure(
                        _diagnostics.TlsHandshakeDuration,
                        Stopwatch.GetElapsedTime(started).TotalSeconds,
                        new TagList { { "result", "failure" } });
                    if (_diagnostics.IsLogEnabled(BrokerLogLevel.Debug))
                    {
                        _diagnostics.WriteLog(
                            BrokerLogLevel.Debug,
                            BrokerLogEvent.TlsHandshakeFailed,
                            "TLS handshake failed",
                            data:
                            [
                                new KeyValuePair<string, object?>(
                                    "exception", exception.GetType().Name),
                            ]);
                    }

                    // A bad, timed-out or mTLS-rejected handshake belongs to that one peer;
                    // keep accepting so the listener survives hostile traffic.
                    continue;
                }
            }
            catch
            {
                ssl.Dispose();
                throw;
            }
            finally
            {
                state.Release();
            }
        }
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

    /// <summary>Ends the accept stream and releases the certificate. The reload poller
    /// stops and is awaited first; in-flight accepts return null (listener closed) and
    /// the current state is retired after its last handshake lease is released.</summary>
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
        else if (interval > MaximumReloadInterval)
        {
            interval = MaximumReloadInterval;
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
}
