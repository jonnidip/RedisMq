using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Security.Cryptography;
using RedisMQ.Broker.Server;
using RedisMQ.Broker.Transport;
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
