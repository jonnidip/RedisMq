using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using RedisMQ.Broker.Memory;
using RedisMQ.Broker.Server;
using RedisMQ.Broker.Transport;
using Xunit;

namespace RedisMQ.Broker.Tests;

// M4 Task 13: the listener factory and the multi-listener server. The factory owns
// nothing after it returns; the server consumes the listeners without disposing them.
public sealed class BrokerListenersTests
{
    [Fact]
    public async Task Factory_returns_plain_only_when_tls_is_disabled()
    {
        var listeners = BrokerListeners.Create(PlainOptions());
        try
        {
            var listener = Assert.Single(listeners);
            Assert.IsType<SocketListener>(listener);
            Assert.True(listener.AnnouncedPort > 0);
        }
        finally
        {
            await DisposeAsync(listeners);
        }
    }

    [Fact]
    public async Task Factory_returns_both_when_tls_is_enabled()
    {
        using var certs = new TestCertificates();
        var options = PlainOptions();
        options.Tls = TlsOptions(certs);

        var listeners = BrokerListeners.Create(options);
        try
        {
            Assert.Equal(2, listeners.Count);
            Assert.IsType<SocketListener>(listeners[0]);
            Assert.IsType<TlsSocketListener>(listeners[1]);
            Assert.True(listeners[0].AnnouncedPort > 0);
            Assert.True(listeners[1].AnnouncedPort > 0);
            Assert.NotEqual(listeners[0].AnnouncedPort, listeners[1].AnnouncedPort);
        }
        finally
        {
            await DisposeAsync(listeners);
        }
    }

    [Fact]
    public async Task Factory_returns_no_plaintext_when_port_is_minus_one()
    {
        var options = PlainOptions();
        options.Port = -1;

        var listeners = BrokerListeners.Create(options);
        try
        {
            Assert.Empty(listeners);
        }
        finally
        {
            await DisposeAsync(listeners);
        }
    }

    [Fact]
    public async Task Factory_releases_plain_listener_when_tls_listener_cannot_bind()
    {
        using var certs = new TestCertificates();
        int port;
        using (var probe = new TcpListener(IPAddress.Loopback, 0))
        {
            probe.Start();
            port = ((IPEndPoint)probe.LocalEndpoint).Port;
        }

        var options = PlainOptions();
        options.Port = port;
        options.Tls = TlsOptions(certs);
        options.Tls.Port = port;

        Assert.Throws<SocketException>(() => BrokerListeners.Create(options));

        options.Tls.Enabled = false;
        var listeners = BrokerListeners.Create(options);
        try
        {
            Assert.Equal(port, Assert.Single(listeners).AnnouncedPort);
        }
        finally
        {
            await DisposeAsync(listeners);
        }
    }

    [Fact]
    public async Task Multi_listener_server_accepts_on_both_ports()
    {
        using var certs = new TestCertificates();
        var options = PlainOptions();
        options.Tls = TlsOptions(certs);

        var listeners = BrokerListeners.Create(options);
        var server = new AmqpBrokerServer(options, new InMemoryEngine(options.Vhosts), listeners);
        await server.StartAsync();
        try
        {
            var plainPort = listeners.OfType<SocketListener>().Single().AnnouncedPort;
            var tlsPort = listeners.OfType<TlsSocketListener>().Single().AnnouncedPort;

            using (var plain = new TcpClient())
            {
                await plain.ConnectAsync(
                    IPAddress.Loopback, plainPort, TestContext.Current.CancellationToken);
                await SendProtocolHeaderAsync(plain.GetStream());
                var (type, payload) = await ReadFrameAsync(plain.GetStream());
                AssertConnectionStart(type, payload);
            }

            using (var tcp = new TcpClient())
            {
                await tcp.ConnectAsync(
                    IPAddress.Loopback, tlsPort, TestContext.Current.CancellationToken);
                await using var ssl = new SslStream(tcp.GetStream(), leaveInnerStreamOpen: false, (_, _, _, _) => true);
                await ssl.AuthenticateAsClientAsync(
                    new SslClientAuthenticationOptions { TargetHost = "localhost" },
                    TestContext.Current.CancellationToken);
                await SendProtocolHeaderAsync(ssl);
                var (type, payload) = await ReadFrameAsync(ssl);
                AssertConnectionStart(type, payload);
            }
        }
        finally
        {
            await server.StopAsync();
            await DisposeAsync(listeners);
        }
    }

    [Fact]
    public async Task Starting_the_server_twice_is_refused()
    {
        var options = PlainOptions();
        var server = new AmqpBrokerServer(options, new InMemoryEngine(options.Vhosts));
        await server.StartAsync();
        try
        {
            var error = await Assert.ThrowsAsync<InvalidOperationException>(
                () => server.StartAsync());
            Assert.Equal("The server is already started", error.Message);
            Assert.True(server.GetHealth().Live);
        }
        finally
        {
            await server.StopAsync();
        }
    }

    [Fact]
    public async Task Stopping_before_start_and_after_stop_is_safe()
    {
        var options = PlainOptions();
        using var engine = new InMemoryEngine(options.Vhosts);
        var server = new AmqpBrokerServer(options, engine);

        await server.StopAsync();
        await server.StartAsync();
        await server.StopAsync();
        await server.StopAsync();

        Assert.False(server.GetHealth().Live);
    }

    [Fact]
    public async Task Single_listener_constructor_still_starts_one_loop()
    {
        var options = PlainOptions();
        var listener = new SocketListener(options.Port);
        var server = new AmqpBrokerServer(options, new InMemoryEngine(options.Vhosts), listener);
        await server.StartAsync();
        try
        {
            using var tcp = new TcpClient();
            await tcp.ConnectAsync(
                IPAddress.Loopback, listener.AnnouncedPort, TestContext.Current.CancellationToken);
            await SendProtocolHeaderAsync(tcp.GetStream());
            var (type, payload) = await ReadFrameAsync(tcp.GetStream());
            AssertConnectionStart(type, payload);
        }
        finally
        {
            await server.StopAsync();
            await listener.DisposeAsync();
        }
    }

    [Fact]
    public async Task Disposed_listener_ends_pending_and_future_accepts_with_null()
    {
        await using var listener = new SocketListener(0);
        var pending = listener.AcceptAsync(TestContext.Current.CancellationToken).AsTask();

        await listener.DisposeAsync();

        Assert.Null(await pending.WaitAsync(
            TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));
        await listener.DisposeAsync(); // idempotent
        Assert.Null(await listener.AcceptAsync(TestContext.Current.CancellationToken));
    }

    // ---------- harness ----------

    private static BrokerServerOptions PlainOptions() => new()
    {
        Port = 0,
        Vhosts = ["/"],
        Users = [BrokerUser.FullAccess("guest", "guest", "/")],
    };

    private static BrokerTlsOptions TlsOptions(TestCertificates certs) => new()
    {
        Enabled = true,
        Port = 0,
        CertificatePath = certs.ServerPfxPath,
        CertificatePassword = TestCertificates.Password,
        HandshakeTimeout = TimeSpan.FromSeconds(5),
    };

    private static async Task DisposeAsync(IEnumerable<IListenerTransport> listeners)
    {
        foreach (var listener in listeners)
        {
            if (listener is IAsyncDisposable disposable)
            {
                await disposable.DisposeAsync();
            }
        }
    }

    private static async Task SendProtocolHeaderAsync(Stream stream) =>
        await stream.WriteAsync(
            "AMQP\x00\x00\x09\x01"u8.ToArray(), TestContext.Current.CancellationToken);

    private static async Task<(byte Type, byte[] Payload)> ReadFrameAsync(Stream stream)
    {
        var header = new byte[7];
        await stream.ReadExactlyAsync(header, TestContext.Current.CancellationToken);
        var size = (header[3] << 24) | (header[4] << 16) | (header[5] << 8) | header[6];
        var payload = new byte[size + 1]; // payload plus the frame-end octet
        await stream.ReadExactlyAsync(payload, TestContext.Current.CancellationToken);
        Assert.Equal(0xCE, payload[^1]);
        return (header[0], payload[..size]);
    }

    private static void AssertConnectionStart(byte type, byte[] payload)
    {
        Assert.Equal(1, type); // method frame
        Assert.True(payload.Length >= 4);
        Assert.Equal(10, (payload[0] << 8) | payload[1]); // connection
        Assert.Equal(10, (payload[2] << 8) | payload[3]); // start
    }
}
