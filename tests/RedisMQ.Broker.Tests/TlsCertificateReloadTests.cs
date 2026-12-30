using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Reflection;
using System.Security.Authentication;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Server;
using RedisMQ.Broker.Transport;
using Xunit;

namespace RedisMQ.Broker.Tests;

public sealed class TlsCertificateReloadTests
{
    [Fact]
    public async Task ReloadCertificate_swaps_in_new_material_for_new_handshakes()
    {
        using var certs = new TestCertificates();
        await using var listener = new TlsSocketListener(ServerOptions(certs));

        var firstAccept = listener.AcceptAsync(TestContext.Current.CancellationToken);
        var (oldTcp, oldSsl) = await TlsTestClient.ConnectAsync(listener.AnnouncedPort, cancellationToken: TestContext.Current.CancellationToken);
        using (oldTcp)
        await using (oldSsl)
        {
            Assert.Equal("CN=localhost", TlsTestClient.Subject(oldSsl));
            var first = Assert.IsType<TransportSide>(await firstAccept);

            certs.ReplaceServerPfx();
            listener.ReloadCertificate();

            var secondAccept = listener.AcceptAsync(TestContext.Current.CancellationToken);
            var (newTcp, newSsl) = await TlsTestClient.ConnectAsync(listener.AnnouncedPort, cancellationToken: TestContext.Current.CancellationToken);
            using (newTcp)
            await using (newSsl)
            {
                Assert.Equal("CN=localhost-rotated", TlsTestClient.Subject(newSsl));
                _ = Assert.IsType<TransportSide>(await secondAccept);

                byte[] payload = [1, 2, 3];
                await oldSsl.WriteAsync(payload, TestContext.Current.CancellationToken);
                Assert.Equal(payload, await TlsTestClient.ReadExactlyAsync(first.Reader, payload.Length));
            }
        }
    }

    [Fact]
    public async Task ReloadCertificate_keeps_old_certificate_when_replacement_is_invalid()
    {
        using var certs = new TestCertificates();
        await using var listener = new TlsSocketListener(ServerOptions(certs));

        certs.CorruptServerPfx();
        var failure = Assert.Throws<BrokerConfigurationException>(
            () => listener.ReloadCertificate());
        Assert.IsType<System.Security.Cryptography.CryptographicException>(
            failure.InnerException);

        var accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);
        var (tcp, ssl) = await TlsTestClient.ConnectAsync(listener.AnnouncedPort, cancellationToken: TestContext.Current.CancellationToken);
        using (tcp)
        await using (ssl)
        {
            Assert.Equal("CN=localhost", TlsTestClient.Subject(ssl));
            _ = Assert.IsType<TransportSide>(await accepted);
        }
    }

    [Fact]
    public async Task Repeated_mtls_ca_reload_failure_keeps_the_previous_certificate_serving()
    {
        using var certs = new TestCertificates();
        var options = ServerOptions(certs);
        options.ClientCertificateRequired = true;
        options.ClientCertificateAuthorityPath = certs.CaPemPath;
        await using var listener = new TlsSocketListener(options);

        File.Delete(certs.CaPemPath);
        Assert.Throws<BrokerConfigurationException>(() => listener.ReloadCertificate());
        Assert.Throws<BrokerConfigurationException>(() => listener.ReloadCertificate());

        using var handshake = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var accepted = listener.AcceptAsync(handshake.Token);
        var (tcp, ssl) = await TlsTestClient.ConnectAsync(
            listener.AnnouncedPort, certs.ClientCertificate, TestContext.Current.CancellationToken);
        using (tcp)
        await using (ssl)
        {
            _ = Assert.IsType<TransportSide>(await accepted);
        }
    }

    [Fact]
    public async Task Oversized_reload_interval_does_not_fault_the_poller()
    {
        using var certs = new TestCertificates();
        var options = ServerOptions(certs);
        options.CertificateReloadInterval = TimeSpan.MaxValue;
        await using var listener = new TlsSocketListener(options);

        var field = typeof(TlsSocketListener).GetField(
            "_reloadTask", BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(field);
        var poller = Assert.IsAssignableFrom<Task>(field.GetValue(listener));
        Assert.False(poller.IsFaulted);
        Assert.False(poller.IsCompleted);
    }

    [Fact]
    public async Task ReloadCertificate_wraps_a_disappearing_file_and_keeps_serving()
    {
        using var certs = new TestCertificates();
        await using var listener = new TlsSocketListener(ServerOptions(certs));

        File.Delete(certs.ServerPfxPath);
        var failure = Assert.Throws<BrokerConfigurationException>(
            () => listener.ReloadCertificate());
        Assert.Contains("does not exist", failure.Message, StringComparison.Ordinal);

        var accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);
        var (tcp, ssl) = await TlsTestClient.ConnectAsync(listener.AnnouncedPort, cancellationToken: TestContext.Current.CancellationToken);
        using (tcp)
        await using (ssl)
        {
            Assert.Equal("CN=localhost", TlsTestClient.Subject(ssl));
            _ = Assert.IsType<TransportSide>(await accepted);
        }
    }

    [Fact]
    public async Task Reload_during_an_in_flight_handshake_keeps_that_handshake_on_the_old_certificate()
    {
        using var certs = new TestCertificates();
        var options = ServerOptions(certs);
        options.HandshakeTimeout = TimeSpan.FromSeconds(10);
        await using var listener = new TlsSocketListener(options);

        var accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);

        using var tcp = new TcpClient();
        await tcp.ConnectAsync(IPAddress.Loopback, listener.AnnouncedPort,
            TestContext.Current.CancellationToken);
        await Task.Delay(250, TestContext.Current.CancellationToken); // accept loop is in the handshake

        certs.ReplaceServerPfx();
        listener.ReloadCertificate();

        await using var ssl = new SslStream(tcp.GetStream(), leaveInnerStreamOpen: false, (_, _, _, _) => true);
        await ssl.AuthenticateAsClientAsync(
            new SslClientAuthenticationOptions { TargetHost = "localhost" },
            TestContext.Current.CancellationToken);
        Assert.Equal("CN=localhost", TlsTestClient.Subject(ssl));

        var side = Assert.IsType<TransportSide>(await accepted);
        byte[] payload = [4, 5];
        await ssl.WriteAsync(payload, TestContext.Current.CancellationToken);
        Assert.Equal(payload, await TlsTestClient.ReadExactlyAsync(side.Reader, payload.Length));
    }

    [Fact]
    public async Task Undersized_reload_interval_is_clamped_to_the_minimum()
    {
        using var certs = new TestCertificates();
        var options = ServerOptions(certs);
        options.CertificateReloadInterval = TimeSpan.FromTicks(1);
        await using var listener = new TlsSocketListener(options);

        var field = typeof(TlsSocketListener).GetField(
            "_reloadTask", BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(field);
        var poller = Assert.IsAssignableFrom<Task>(field.GetValue(listener));
        Assert.False(poller.IsFaulted);
        Assert.False(poller.IsCompleted);
    }

    [Fact]
    public async Task ReloadCertificate_after_dispose_throws_ObjectDisposedException()
    {
        using var certs = new TestCertificates();
        var listener = new TlsSocketListener(ServerOptions(certs));
        await listener.DisposeAsync();

        Assert.Throws<ObjectDisposedException>(() => listener.ReloadCertificate());
    }

    [Fact]
    public async Task Poller_reloads_after_file_replacement()
    {
        using var certs = new TestCertificates();
        using var diag = new BrokerDiagnostics("reload-poller");
        using var meter = new MeterCollector();
        var options = ServerOptions(certs);
        options.CertificateReloadInterval = TimeSpan.FromMilliseconds(50);
        await using var listener = new TlsSocketListener(options, diag);

        certs.ReplaceServerPfx();
        await TlsTestClient.WaitUntilAsync(
            () => meter.For("redismq.tls.certificate.reloads").Any(
                r => r.Tags["broker.instance"] is "reload-poller"
                    && (string?)r.Tags["result"] == "success"),
            TimeSpan.FromSeconds(5));

        var accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);
        var (tcp, ssl) = await TlsTestClient.ConnectAsync(
            listener.AnnouncedPort, cancellationToken: TestContext.Current.CancellationToken);
        using (tcp)
        await using (ssl)
        {
            Assert.Equal("CN=localhost-rotated", TlsTestClient.Subject(ssl));
            _ = Assert.IsType<TransportSide>(await accepted);
        }
    }

    [Fact]
    public async Task Poller_does_not_reload_twice_for_one_stamp()
    {
        using var certs = new TestCertificates();
        using var diag = new BrokerDiagnostics("reload-once");
        using var meter = new MeterCollector();
        var options = ServerOptions(certs);
        options.CertificateReloadInterval = TimeSpan.FromMilliseconds(50);
        await using var listener = new TlsSocketListener(options, diag);

        certs.ReplaceServerPfx();
        await TlsTestClient.WaitUntilAsync(
            () => meter.For("redismq.tls.certificate.reloads").Any(
                r => r.Tags["broker.instance"] is "reload-once"
                    && (string?)r.Tags["result"] == "success"),
            TimeSpan.FromSeconds(5));
        await Task.Delay(250, TestContext.Current.CancellationToken);

        Assert.Single(
            meter.For("redismq.tls.certificate.reloads"),
            r => r.Tags["broker.instance"] is "reload-once"
                && (string?)r.Tags["result"] == "success");
    }

    [Fact]
    public async Task Dispose_stops_the_poller()
    {
        using var certs = new TestCertificates();
        using var diag = new BrokerDiagnostics("reload-dispose");
        using var meter = new MeterCollector();
        var options = ServerOptions(certs);
        options.CertificateReloadInterval = TimeSpan.FromMilliseconds(50);
        var listener = new TlsSocketListener(options, diag);

        await listener.DisposeAsync();
        certs.ReplaceServerPfx();
        await Task.Delay(250, TestContext.Current.CancellationToken);

        Assert.DoesNotContain(
            meter.For("redismq.tls.certificate.reloads"),
            r => r.Tags["broker.instance"] is "reload-dispose");
    }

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

        var accepted = listener.AcceptAsync(TestContext.Current.CancellationToken);
        var (tcp, ssl) = await TlsTestClient.ConnectAsync(
            listener.AnnouncedPort, cancellationToken: TestContext.Current.CancellationToken);
        using (tcp)
        await using (ssl)
        {
            Assert.Equal("CN=localhost-rotated", TlsTestClient.Subject(ssl));
            _ = Assert.IsType<TransportSide>(await accepted);
        }
    }

    [Fact]
    public async Task Mutual_tls_ca_bundle_is_reloaded()
    {
        using var certs = new TestCertificates();
        var options = ServerOptions(certs);
        options.ClientCertificateRequired = true;
        options.ClientCertificateAuthorityPath = certs.CaPemPath;
        await using var listener = new TlsSocketListener(options);

        using var handshake = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var oldAccept = listener.AcceptAsync(handshake.Token);
        var (oldTcp, oldSsl) = await TlsTestClient.ConnectAsync(
            listener.AnnouncedPort, certs.ClientCertificate, TestContext.Current.CancellationToken);
        using (oldTcp)
        await using (oldSsl)
        {
            var oldSide = Assert.IsType<TransportSide>(await oldAccept);

            using var newClient = certs.ReplaceClientAuthority();
            listener.ReloadCertificate();

            var newAccept = listener.AcceptAsync(handshake.Token);
            var (newTcp, newSsl) = await TlsTestClient.ConnectAsync(
                listener.AnnouncedPort, newClient, TestContext.Current.CancellationToken);
            using (newTcp)
            await using (newSsl)
            {
                _ = Assert.IsType<TransportSide>(await newAccept);
            }

            byte[] payload = [7, 7];
            await oldSsl.WriteAsync(payload, TestContext.Current.CancellationToken);
            Assert.Equal(payload, await TlsTestClient.ReadExactlyAsync(oldSide.Reader, payload.Length));

            using var refusal = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var staleAccept = listener.AcceptAsync(refusal.Token);
            try
            {
                var (staleTcp, staleSsl) = await TlsTestClient.ConnectAsync(
                    listener.AnnouncedPort, certs.ClientCertificate, refusal.Token);
                using (staleTcp)
                await using (staleSsl)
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
                await refusal.CancelAsync();
                _ = await staleAccept;
            }
        }
    }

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
