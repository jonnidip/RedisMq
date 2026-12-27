using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Server;
using RedisMQ.Broker.Transport;
using Xunit;

namespace RedisMQ.Broker.Tests;

// M4 Task 12: certificate loading (PFX and PEM) and the SslStream listener, including
// hostile-handshake survival, mutual TLS and the per-connection handshake timeout.
public sealed class TlsTransportTests
{
    [Fact]
    public void Pfx_certificate_loads_and_reports_a_private_key()
    {
        using var certs = new TestCertificates();
        using BrokerCertificate certificate = BrokerCertificate.Load(new BrokerTlsOptions
        {
            Enabled = true,
            CertificatePath = certs.ServerPfxPath,
            CertificatePassword = TestCertificates.Password,
        });

        Assert.True(certificate.Certificate.HasPrivateKey);
        Assert.Contains("CN=localhost", certificate.Certificate.Subject, StringComparison.Ordinal);
    }

    [Fact]
    public void Pem_certificate_with_key_loads()
    {
        using var certs = new TestCertificates();
        using BrokerCertificate certificate = BrokerCertificate.Load(new BrokerTlsOptions
        {
            Enabled = true,
            CertificatePath = certs.ServerCertPemPath,
            CertificateKeyPath = certs.ServerKeyPemPath,
        });

        Assert.True(certificate.Certificate.HasPrivateKey);
        Assert.Contains("CN=localhost", certificate.Certificate.Subject, StringComparison.Ordinal);
    }

    [Fact]
    public void Missing_certificate_file_throws_BrokerConfigurationException()
    {
        using var certs = new TestCertificates();
        string missing = Path.Combine(Path.GetTempPath(), $"missing-{Guid.NewGuid():N}.pfx");

        Assert.Throws<BrokerConfigurationException>(() => BrokerCertificate.Load(new BrokerTlsOptions
        {
            Enabled = true,
            CertificatePath = missing,
        }));

        Assert.Throws<BrokerConfigurationException>(() => BrokerCertificate.Load(new BrokerTlsOptions
        {
            Enabled = true,
            CertificatePath = certs.ServerCertPemPath,
            CertificateKeyPath = missing,
        }));
    }

    [Fact]
    public void Invalid_certificate_path_is_reported_as_configuration_error()
    {
        using var certs = new TestCertificates();
        BrokerTlsOptions options = ServerOptions(certs);
        options.CertificateReloadInterval = TimeSpan.Zero;
        options.CertificatePath = "C:\\bad\0path";

        BrokerConfigurationException failure = Assert.Throws<BrokerConfigurationException>(
            () => new TlsSocketListener(options));

        Assert.Contains("does not exist", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Tls_listener_bind_failure_throws_SocketException()
    {
        using var certs = new TestCertificates();

        // Occupy a port through the same binder the listener uses, so the test does not
        // require IPv6: SocketBinder falls back to IPv4 where IPv6 is unavailable.
        (Socket blocker, int port) = SocketBinder.Bind(0);
        using (blocker)
        {
            BrokerTlsOptions options = ServerOptions(certs);
            options.Port = port;
            options.CertificateReloadInterval = TimeSpan.Zero;

            Assert.Throws<SocketException>(() => new TlsSocketListener(options));
        }
    }

    [Fact]
    public async Task Tls_listener_accepts_an_ssl_client_and_relays_bytes()
    {
        using var certs = new TestCertificates();
        await using var listener = new TlsSocketListener(ServerOptions(certs));

        ValueTask<TransportSide?> accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);
        (TcpClient tcp, SslStream ssl) = await TlsTestClient.ConnectAsync(listener.AnnouncedPort, cancellationToken: TestContext.Current.CancellationToken);
        using (tcp)
        using (ssl)
        {
            TransportSide side = Assert.IsType<TransportSide>(await accepted);

            byte[] payload = [1, 2, 3, 4];
            await ssl.WriteAsync(payload, TestContext.Current.CancellationToken);
            Assert.Equal(payload, await TlsTestClient.ReadExactlyAsync(side.Reader, payload.Length));

            byte[] reply = [9, 8, 7];
            await side.Writer.WriteAsync(reply, TestContext.Current.CancellationToken);
            await side.Writer.FlushAsync(TestContext.Current.CancellationToken);
            byte[] received = new byte[reply.Length];
            await ssl.ReadExactlyAsync(received, TestContext.Current.CancellationToken);
            Assert.Equal(reply, received);
        }
    }

    [Fact]
    public async Task Bad_handshake_does_not_end_the_accept_stream()
    {
        using var certs = new TestCertificates();
        await using var listener = new TlsSocketListener(ServerOptions(certs));

        // A raw TCP peer that speaks anything but TLS must be discarded, not fatal.
        using (var garbage = new TcpClient())
        {
            await garbage.ConnectAsync(
                IPAddress.Loopback, listener.AnnouncedPort, TestContext.Current.CancellationToken);
            await garbage.GetStream().WriteAsync(
                "this is definitely not a TLS record"u8.ToArray(),
                TestContext.Current.CancellationToken);
        }

        ValueTask<TransportSide?> accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);
        (TcpClient tcp, SslStream ssl) = await TlsTestClient.ConnectAsync(listener.AnnouncedPort, cancellationToken: TestContext.Current.CancellationToken);
        using (tcp)
        using (ssl)
        {
            TransportSide side = Assert.IsType<TransportSide>(await accepted);
            byte[] payload = [4, 5, 6];
            await ssl.WriteAsync(payload, TestContext.Current.CancellationToken);
            Assert.Equal(payload, await TlsTestClient.ReadExactlyAsync(side.Reader, payload.Length));
        }
    }

    [Fact]
    public async Task Mutual_tls_rejects_a_client_without_a_certificate()
    {
        using var certs = new TestCertificates();
        await using var listener = new TlsSocketListener(MutualTlsOptions(certs));

        ValueTask<TransportSide?> accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);

        // The certificate-less client must never reach a usable transport. In TLS 1.3
        // the rejection can surface on the first write/read rather than in the
        // handshake, so exercise both and swallow whichever refusal arrives.
        using (var refusal = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
        {
            try
            {
                (TcpClient tcp, SslStream ssl) = await TlsTestClient.ConnectAsync(
                    listener.AnnouncedPort, cancellationToken: refusal.Token);
                using (tcp)
                using (ssl)
                {
                    await ssl.WriteAsync(new byte[] { 0 }, refusal.Token);
                    await ssl.ReadExactlyAsync(new byte[1], refusal.Token);
                }
            }
            catch (Exception exception) when (
                exception is AuthenticationException or IOException
                    or OperationCanceledException or SocketException)
            {
                // expected: mutual TLS refused the certificate-less peer
            }
        }

        (TcpClient goodTcp, SslStream goodSsl) = await TlsTestClient.ConnectAsync(
            listener.AnnouncedPort, certs.ClientCertificate, TestContext.Current.CancellationToken);
        using (goodTcp)
        using (goodSsl)
        {
            TransportSide side = Assert.IsType<TransportSide>(await accepted);
            byte[] payload = [7, 8, 9];
            await goodSsl.WriteAsync(payload, TestContext.Current.CancellationToken);
            Assert.Equal(payload, await TlsTestClient.ReadExactlyAsync(side.Reader, payload.Length));
        }
    }

    [Fact]
    public async Task Mutual_tls_accepts_a_ca_signed_client_certificate()
    {
        using var certs = new TestCertificates();
        await using var listener = new TlsSocketListener(MutualTlsOptions(certs));

        ValueTask<TransportSide?> accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);
        (TcpClient tcp, SslStream ssl) = await TlsTestClient.ConnectAsync(
            listener.AnnouncedPort, certs.ClientCertificate, TestContext.Current.CancellationToken);
        using (tcp)
        using (ssl)
        {
            TransportSide side = Assert.IsType<TransportSide>(await accepted);
            byte[] payload = [10, 11, 12];
            await ssl.WriteAsync(payload, TestContext.Current.CancellationToken);
            Assert.Equal(payload, await TlsTestClient.ReadExactlyAsync(side.Reader, payload.Length));
        }
    }

    [Fact]
    public async Task Handshake_timeout_closes_that_socket_and_keeps_accepting()
    {
        using var certs = new TestCertificates();
        BrokerTlsOptions options = ServerOptions(certs);
        options.HandshakeTimeout = TimeSpan.FromMilliseconds(200);
        await using var listener = new TlsSocketListener(options);

        ValueTask<TransportSide?> accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);

        // A peer that connects and then says nothing must not hold the accept loop.
        using var silent = new TcpClient();
        await silent.ConnectAsync(
            IPAddress.Loopback, listener.AnnouncedPort, TestContext.Current.CancellationToken);
        await Task.Delay(50, TestContext.Current.CancellationToken);

        (TcpClient tcp, SslStream ssl) = await TlsTestClient.ConnectAsync(listener.AnnouncedPort, cancellationToken: TestContext.Current.CancellationToken);
        using (tcp)
        using (ssl)
        {
            TransportSide side = Assert.IsType<TransportSide>(await accepted);
            byte[] payload = [13, 14];
            await ssl.WriteAsync(payload, TestContext.Current.CancellationToken);
            Assert.Equal(payload, await TlsTestClient.ReadExactlyAsync(side.Reader, payload.Length));
        }
    }

    [Fact]
    public async Task Disposing_the_listener_ends_a_pending_accept_with_null()
    {
        using var certs = new TestCertificates();
        BrokerTlsOptions options = ServerOptions(certs);
        options.CertificateReloadInterval = TimeSpan.Zero;
        var listener = new TlsSocketListener(options);

        ValueTask<TransportSide?> pending = listener.AcceptAsync(TestContext.Current.CancellationToken);
        await listener.DisposeAsync();

        Assert.Null(await pending.AsTask().WaitAsync(
            TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));
        Assert.Null(await listener.AcceptAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Poller_recovers_after_a_failed_reload()
    {
        using var certs = new TestCertificates();
        using var diag = new BrokerDiagnostics("reload-poller-recover");
        using var meter = new MeterCollector();
        BrokerTlsOptions options = ServerOptions(certs);
        options.CertificateReloadInterval = TimeSpan.FromMilliseconds(50);
        await using var listener = new TlsSocketListener(options, diag);

        certs.CorruptServerPfx();
        await TlsTestClient.WaitUntilAsync(
            () => meter.For("redismq.tls.certificate.reloads").Any(
                r => r.Tags["broker.instance"] is "reload-poller-recover"
                    && (string?)r.Tags["result"] == "failure"),
            TimeSpan.FromSeconds(5));

        certs.ReplaceServerPfx();
        await TlsTestClient.WaitUntilAsync(
            () => meter.For("redismq.tls.certificate.reloads").Any(
                r => r.Tags["broker.instance"] is "reload-poller-recover"
                    && (string?)r.Tags["result"] == "success"),
            TimeSpan.FromSeconds(5));

        ValueTask<TransportSide?> accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);
        (TcpClient tcp, SslStream ssl) = await TlsTestClient.ConnectAsync(
            listener.AnnouncedPort, cancellationToken: TestContext.Current.CancellationToken);
        using (tcp)
        using (ssl)
        {
            Assert.Equal("CN=localhost-rotated", TlsTestClient.Subject(ssl));
            _ = Assert.IsType<TransportSide>(await accepted);
        }
    }

    // ---------- harness ----------

    private static BrokerTlsOptions ServerOptions(TestCertificates certs) => new()
    {
        Enabled = true,
        Port = 0,
        CertificatePath = certs.ServerPfxPath,
        CertificatePassword = TestCertificates.Password,
        HandshakeTimeout = TimeSpan.FromSeconds(5),
    };

    private static BrokerTlsOptions MutualTlsOptions(TestCertificates certs)
    {
        BrokerTlsOptions options = ServerOptions(certs);
        options.ClientCertificateRequired = true;
        options.ClientCertificateAuthorityPath = certs.CaPemPath;
        return options;
    }
}
