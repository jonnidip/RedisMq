using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Reflection;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Memory;
using RedisMQ.Broker.Server;
using RedisMQ.Broker.Transport;
using RedisMQ.Broker.Tests.TestHelpers;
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
    public void Socket_binder_falls_back_to_ipv4_when_ipv6_is_unavailable()
    {
        var (socket, port) = SocketBinder.Bind(
            0,
            128,
            () => new Socket(AddressFamily.InterNetworkV6, SocketType.Stream, ProtocolType.Tcp),
            (candidate, endpoint) =>
            {
                if (candidate.AddressFamily == AddressFamily.InterNetworkV6)
                {
                    throw new SocketException((int)SocketError.AddressFamilyNotSupported);
                }

                candidate.Bind(endpoint);
            });
        using (socket)
        {
            Assert.Equal(AddressFamily.InterNetwork, socket.AddressFamily);
            Assert.Equal(port, ((IPEndPoint)socket.LocalEndPoint!).Port);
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
    public async Task Stop_observes_faulted_accept_reaper_and_connection_tasks()
    {
        var options = PlainOptions();
        options.ReaperInterval = TimeSpan.Zero;
        using var engine = new InMemoryEngine(options.Vhosts);
        using var diagnostics = new BrokerDiagnostics("stop-faulted-tasks");
        var server = new AmqpBrokerServer(options, engine, diagnostics: diagnostics);
        Assert.Same(diagnostics, server.Diagnostics);
        await server.StartAsync();

        typeof(AmqpBrokerServer).GetField("_acceptTasks", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(server, new[] { Task.FromException(new InvalidOperationException("accept failed")) });
        typeof(AmqpBrokerServer).GetField("_reaperTask", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(server, Task.FromException(new InvalidOperationException("reaper failed")));
        var connections = Assert.IsType<List<Task>>(
            typeof(AmqpBrokerServer).GetField("_connectionTasks", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(server));
        connections.Add(Task.FromException(new InvalidOperationException("connection failed")));

        await server.StopAsync();

        Assert.False(server.GetHealth().Live);
    }

    [Fact]
    public async Task Track_connection_after_stop_closes_the_accepted_transport()
    {
        var options = PlainOptions();
        using var engine = new InMemoryEngine(options.Vhosts);
        var server = new AmqpBrokerServer(options, engine, Array.Empty<IListenerTransport>());
        await server.StartAsync();
        await server.StopAsync();
        var pair = TransportPair.Create();
        var trackConnection = typeof(AmqpBrokerServer).GetMethod(
            "TrackConnection", BindingFlags.Instance | BindingFlags.NonPublic)!;

        trackConnection.Invoke(server, [pair.TransportServer, "test", CancellationToken.None, null]);

        var result = await pair.TransportClient.Reader.ReadAsync(TestContext.Current.CancellationToken)
            .AsTask().WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.True(result.IsCompleted);
        await pair.TransportClient.CompleteAsync();
    }

    [Fact]
    public async Task Reaper_returns_when_the_engine_cancels_an_active_sweep()
    {
        using var cancellation = new CancellationTokenSource();
        var engine = DispatchProxy.Create<IRouteEngine, BlockingReaperDispatchProxy>();
        var reaperEngine = (BlockingReaperDispatchProxy)(object)engine;
        reaperEngine.Cancellation = cancellation.Token;
        var options = PlainOptions();
        using var diagnostics = new BrokerDiagnostics("reaper-cancelled-sweep");
        var server = new AmqpBrokerServer(
            options, engine, Array.Empty<IListenerTransport>(), diagnostics);
        var runReaper = typeof(AmqpBrokerServer).GetMethod(
            "RunReaperAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var reaper = (Task)runReaper.Invoke(
            server, [TimeSpan.FromMilliseconds(10), cancellation.Token])!;

        await reaperEngine.ReapStarted.Task.WaitAsync(
            TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        cancellation.Cancel();
        await reaper.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Run_connection_swallows_connection_construction_failures()
    {
        var options = PlainOptions();
        using var engine = new InMemoryEngine(options.Vhosts);
        var server = new AmqpBrokerServer(options, engine, Array.Empty<IListenerTransport>());
        typeof(AmqpBrokerServer).GetField("_options", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(server, null);
        var pair = TransportPair.Create();
        var runConnection = typeof(AmqpBrokerServer).GetMethod(
            "RunConnectionAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

        await (Task)runConnection.Invoke(
            server, [pair.TransportServer, "test", CancellationToken.None, null])!;

        await pair.TransportClient.CompleteAsync();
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

    [Fact]
    public async Task Accept_returns_null_when_its_socket_snapshot_was_disposed()
    {
        var listener = new SocketListener(0);
        var socketField = typeof(SocketListener).GetField(
            "_socket", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var original = Assert.IsType<Socket>(socketField.GetValue(listener));
        original.Dispose();
        var disposed = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        disposed.Dispose();
        socketField.SetValue(listener, disposed);

        Assert.Null(await listener.AcceptAsync(TestContext.Current.CancellationToken));

        await listener.DisposeAsync();
    }

    [Fact]
    public void Dispose_swallows_listener_disposal_errors_and_interface_port_defaults_to_null()
    {
        var listener = new ThrowingAsyncListener();
        Assert.Null(((IListenerTransport)listener).AnnouncedPort);
        var listeners = new List<IListenerTransport> { listener };
        var disposeAll = typeof(BrokerListeners).GetMethod(
            "DisposeAll", BindingFlags.Static | BindingFlags.NonPublic)!;

        disposeAll.Invoke(null, [listeners]);

        Assert.True(listener.DisposeAttempted);
    }

    [Fact]
    public async Task Close_quietly_swallows_transport_completion_errors()
    {
        var closeQuietly = typeof(AmqpBrokerServer).GetMethod(
            "CloseQuietlyAsync", BindingFlags.Static | BindingFlags.NonPublic)!;

        await (Task)closeQuietly.Invoke(null, [null])!;
    }

    [Fact]
    public async Task Socket_listener_swallows_socket_disposal_errors()
    {
        var listener = new SocketListener(0);
        var socketField = typeof(SocketListener).GetField(
            "_socket", BindingFlags.Instance | BindingFlags.NonPublic)!;
        Assert.IsType<Socket>(socketField.GetValue(listener)).Dispose();
        socketField.SetValue(listener, new ThrowingDisposeSocket());

        await listener.DisposeAsync();
    }

    // ---------- harness ----------

    private sealed class ThrowingAsyncListener : IListenerTransport, IAsyncDisposable
    {
        public bool DisposeAttempted { get; private set; }

        public ValueTask<TransportSide?> AcceptAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<TransportSide?>(null);

        public ValueTask DisposeAsync()
        {
            DisposeAttempted = true;
            return ValueTask.FromException(new InvalidOperationException("dispose failed"));
        }
    }

    private class BlockingReaperDispatchProxy : DispatchProxy
    {
        public CancellationToken Cancellation { get; set; }
        public TaskCompletionSource ReapStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            if (targetMethod?.Name == nameof(IRouteEngine.Reap))
            {
                ReapStarted.TrySetResult();
                Cancellation.WaitHandle.WaitOne();
                throw new OperationCanceledException(Cancellation);
            }

            throw new NotSupportedException($"Unexpected engine call {targetMethod?.Name}");
        }
    }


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
