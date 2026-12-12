using System.Net;
using System.Net.Sockets;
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
        BrokerTlsOptions options = ServerOptions(certs);
        BrokerCertificate certificate = BrokerCertificate.Load(options);
        var listener = new TlsSocketListener(options, certificate);

        await listener.DisposeAsync();

        AssertDisposed(certificate);
    }

    [Fact]
    public void Bind_failure_disposes_the_supplied_certificate()
    {
        using var certs = new TestCertificates();
        (Socket blocker, int port) = SocketBinder.Bind(0);
        using (blocker)
        {
            BrokerTlsOptions options = ServerOptions(certs);
            options.Port = port;
            BrokerCertificate certificate = BrokerCertificate.Load(options);

            Assert.Throws<SocketException>(() => new TlsSocketListener(options, certificate));

            AssertDisposed(certificate);
        }
    }

    [Fact]
    public async Task Unfiltered_handshake_exception_still_releases_the_lease()
    {
        using var certs = new TestCertificates();
        BrokerTlsOptions options = ServerOptions(certs);

        // CancelAfter rejects a delay below -1 ms. That throw is outside the filtered
        // handshake catch, so only the outer finally can release the lease.
        options.HandshakeTimeout = TimeSpan.FromMilliseconds(-2);
        BrokerCertificate certificate = BrokerCertificate.Load(options);
        var listener = new TlsSocketListener(options, certificate);

        ValueTask<TransportSide?> accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);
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
