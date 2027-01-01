using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Security.Cryptography;
using RedisMQ.Broker.Server;
using RedisMQ.Broker.Transport;
using RedisMQ.Broker.Tests.TestHelpers;
using Xunit;

namespace RedisMQ.Broker.Tests;

/// <summary>Direct regression tests for the ownership rules behind hot reload: a
/// certificate handed to the listener is disposed when the listener goes away, a failed
/// construction rolls the same way, and an unexpected handshake-path exception still
/// releases its lease. The observable is the supplied certificate handle itself, so the
/// test fails if any of those paths leaks.</summary>
public sealed class TlsCertificateReloadLifecycleTests
{
    [Fact]
    public async Task Dispose_disposes_the_supplied_certificate_once_idle()
    {
        using var certs = new TestCertificates();
        var options = ServerOptions(certs);
        var certificate = BrokerCertificate.Load(options);
        var listener = new TlsSocketListener(options, certificate);

        await listener.DisposeAsync();

        AssertDisposed(certificate);
    }

    [Fact]
    public void Bind_failure_disposes_the_supplied_certificate()
    {
        using var certs = new TestCertificates();
        var (blocker, port) = SocketBinder.Bind(0);
        using (blocker)
        {
            var options = ServerOptions(certs);
            options.Port = port;
            var certificate = BrokerCertificate.Load(options);

            Assert.Throws<SocketException>(() => new TlsSocketListener(options, certificate));

            AssertDisposed(certificate);
        }
    }

    [Fact]
    public async Task Unfiltered_handshake_exception_still_releases_the_lease()
    {
        using var certs = new TestCertificates();
        var options = ServerOptions(certs);

        // CancelAfter rejects a delay below -1 ms. That throw is outside the filtered
        // handshake catch, so only the outer finally can release the lease.
        options.HandshakeTimeout = TimeSpan.FromMilliseconds(-2);
        var certificate = BrokerCertificate.Load(options);
        var listener = new TlsSocketListener(options, certificate);

        var accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);
        using (var peer = new TcpClient())
        {
            await peer.ConnectAsync(
                IPAddress.Loopback, listener.AnnouncedPort, TestContext.Current.CancellationToken);
            await Assert.ThrowsAnyAsync<ArgumentOutOfRangeException>(
                async () => await accepted);
        }

        await listener.DisposeAsync();
        AssertDisposed(certificate);
    }

    [Fact]
    public async Task A_retired_certificate_state_refuses_new_leases_and_retire_is_idempotent()
    {
        using var certs = new TestCertificates();
        var options = ServerOptions(certs);
        var listener = new TlsSocketListener(options);
        var stateField = typeof(TlsSocketListener).GetField(
            "_state", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var state = stateField.GetValue(listener)!;

        await listener.DisposeAsync();

        var tryAcquire = state.GetType().GetMethod("TryAcquire")!;
        Assert.False((bool)tryAcquire.Invoke(state, null)!);
        var retire = state.GetType().GetMethod("Retire")!;
        retire.Invoke(state, null); // already retired and disposed: no second dispose
    }

    [Fact]
    public async Task Accept_returns_null_when_certificate_state_is_unavailable()
    {
        using var certs = new TestCertificates();
        var listener = new TlsSocketListener(ServerOptions(certs));
        typeof(TlsSocketListener).GetField("_state", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(listener, null);
        var accepting = listener.AcceptAsync(TestContext.Current.CancellationToken);

        using (var peer = new TcpClient())
        {
            await peer.ConnectAsync(
                IPAddress.Loopback, listener.AnnouncedPort, TestContext.Current.CancellationToken);
            Assert.Null(await accepting);
        }

        await listener.DisposeAsync();
    }

    [Fact]
    public async Task Accept_returns_null_when_its_socket_snapshot_is_disposed()
    {
        using var certs = new TestCertificates();
        var listener = new TlsSocketListener(ServerOptions(certs));
        var socketField = typeof(TlsSocketListener).GetField(
            "_socket", BindingFlags.Instance | BindingFlags.NonPublic)!;
        Assert.IsType<Socket>(socketField.GetValue(listener)).Dispose();
        var disposed = new Socket(AddressFamily.InterNetworkV6, SocketType.Stream, ProtocolType.Tcp);
        disposed.Dispose();
        socketField.SetValue(listener, disposed);

        Assert.Null(await listener.AcceptAsync(TestContext.Current.CancellationToken));

        await listener.DisposeAsync();
    }

    [Fact]
    public async Task Acquire_state_retries_until_the_retired_state_is_removed()
    {
        using var certs = new TestCertificates();
        var listener = new TlsSocketListener(ServerOptions(certs));
        var stateField = typeof(TlsSocketListener).GetField(
            "_state", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var state = stateField.GetValue(listener)!;
        state.GetType().GetMethod("Retire")!.Invoke(state, null);
        var acquireState = typeof(TlsSocketListener).GetMethod(
            "AcquireState", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var acquiring = Task.Run(() => acquireState.Invoke(listener, null));

        await Task.Delay(TimeSpan.FromMilliseconds(20), TestContext.Current.CancellationToken);
        stateField.SetValue(listener, null);

        Assert.Null(await acquiring.WaitAsync(
            TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));
        await listener.DisposeAsync();
    }

    [Fact]
    public async Task Dispose_swallows_socket_disposal_errors()
    {
        using var certs = new TestCertificates();
        var listener = new TlsSocketListener(ServerOptions(certs));
        var socketField = typeof(TlsSocketListener).GetField(
            "_socket", BindingFlags.Instance | BindingFlags.NonPublic)!;
        Assert.IsType<Socket>(socketField.GetValue(listener)).Dispose();
        socketField.SetValue(listener, new ThrowingDisposeSocket());

        await listener.DisposeAsync();
    }

    [Fact]
    public async Task Poller_exits_when_reload_detects_a_disposed_listener()
    {
        using var certs = new TestCertificates();
        var listener = new TlsSocketListener(ServerOptions(certs));
        await listener.DisposeAsync();
        var poll = typeof(TlsSocketListener).GetMethod(
            "PollAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

        await (Task)poll.Invoke(
            listener, [TimeSpan.FromMilliseconds(1), CancellationToken.None])!;
        await listener.DisposeAsync();
    }

    [Fact]
    public async Task Dispose_swallows_a_faulted_reload_poller()
    {
        using var certs = new TestCertificates();
        var listener = new TlsSocketListener(ServerOptions(certs));
        typeof(TlsSocketListener).GetField("_reloadTask", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(listener, Task.FromException(new InvalidOperationException("poller failed")));

        await listener.DisposeAsync();
    }

    [Fact]
    public async Task Reload_poller_keeps_running_after_an_unexpected_reload_failure()
    {
        using var certs = new TestCertificates();
        var listener = new TlsSocketListener(ServerOptions(certs));
        typeof(TlsSocketListener).GetField("_options", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(listener, null);
        using var cancellation = new CancellationTokenSource();
        var poll = typeof(TlsSocketListener).GetMethod(
            "PollAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var polling = (Task)poll.Invoke(
            listener, [TimeSpan.FromMilliseconds(5), cancellation.Token])!;

        await Task.Delay(TimeSpan.FromMilliseconds(50), TestContext.Current.CancellationToken);
        cancellation.Cancel();
        await polling;
        await listener.DisposeAsync();
    }

    [Fact]
    public async Task Load_state_wraps_unexpected_certificate_loader_failures()
    {
        using var certs = new TestCertificates();
        var listener = new TlsSocketListener(ServerOptions(certs));
        typeof(TlsSocketListener).GetField("_options", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(listener, null);
        var loadState = typeof(TlsSocketListener).GetMethod(
            "LoadState", BindingFlags.Instance | BindingFlags.NonPublic)!;

        var failure = Assert.Throws<TargetInvocationException>(() => loadState.Invoke(listener, null));

        Assert.IsType<BrokerConfigurationException>(failure.InnerException);
        Assert.IsType<ArgumentNullException>(failure.InnerException.InnerException);
        await listener.DisposeAsync();
    }

    [Fact]
    public void Certificate_state_disposes_certificate_when_authentication_options_fail()
    {
        using var certs = new TestCertificates();
        var certificate = BrokerCertificate.Load(ServerOptions(certs));
        typeof(BrokerCertificate).GetField("_options", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(certificate, null);
        var stateType = typeof(TlsSocketListener).GetNestedType(
            "CertificateState", BindingFlags.NonPublic)!;
        var constructor = stateType.GetConstructor(
            BindingFlags.Instance | BindingFlags.Public,
            binder: null, [typeof(BrokerCertificate)], modifiers: null)!;

        var failure = Assert.Throws<TargetInvocationException>(() => constructor.Invoke([certificate]));

        Assert.IsType<NullReferenceException>(failure.InnerException);
        AssertDisposed(certificate);
    }


    private static void AssertDisposed(BrokerCertificate certificate) =>
        Assert.ThrowsAny<CryptographicException>(() => _ = certificate.Certificate.Thumbprint);

    private static BrokerTlsOptions ServerOptions(TestCertificates certs) => new()
    {
        Enabled = true,
        Port = 0,
        CertificatePath = certs.ServerPfxPath,
        CertificatePassword = TestCertificates.Password,
        HandshakeTimeout = TimeSpan.FromSeconds(5),
        CertificateReloadInterval = TimeSpan.Zero,
    };
}
