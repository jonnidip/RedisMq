using System.Net;
using System.Net.Sockets;
using RedisMQ.Broker.Server;
using RedisMQ.Broker.Transport;
using Xunit;

namespace RedisMQ.Broker.Tests;

// The listen backlog and the accepted-socket options are the knobs a RabbitMQ
// deployment sets under tcp_listen_options; the defaults here are RabbitMQ's
// (backlog 128, nodelay on, keepalive off).
public sealed class BrokerSocketOptionsTests
{
    [Fact]
    public void Defaults_match_rabbitmq()
    {
        var options = new BrokerSocketOptions();
        Assert.Equal(128, options.Backlog);
        Assert.True(options.NoDelay);
        Assert.False(options.KeepAlive);
    }

    [Fact]
    public void Apply_turns_on_nodelay_and_keepalive()
    {
        (Socket accepted, Socket peer) = SocketPair();
        try
        {
            BrokerSocketTuner.Apply(
                accepted,
                new BrokerSocketOptions { NoDelay = true, KeepAlive = true });

            Assert.True(accepted.NoDelay);
            Assert.NotEqual(
                0,
                (int)accepted.GetSocketOption(
                    SocketOptionLevel.Socket,
                    SocketOptionName.KeepAlive)!);
        }
        finally
        {
            accepted.Dispose();
            peer.Dispose();
        }
    }

    [Fact]
    public void Apply_turns_nodelay_off_when_configured()
    {
        (Socket accepted, Socket peer) = SocketPair();
        try
        {
            accepted.NoDelay = true;
            BrokerSocketTuner.Apply(accepted, new BrokerSocketOptions { NoDelay = false });

            Assert.False(accepted.NoDelay);
        }
        finally
        {
            accepted.Dispose();
            peer.Dispose();
        }
    }

    [Fact]
    public async Task A_listener_built_with_socket_options_still_accepts_a_connection()
    {
        var listener = new SocketListener(0, new BrokerSocketOptions { Backlog = 1 });
        try
        {
            using var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await client.ConnectAsync(
                IPAddress.Loopback,
                listener.AnnouncedPort,
                TestContext.Current.CancellationToken);
            TransportSide? side = await listener.AcceptAsync(TestContext.Current.CancellationToken);
            Assert.NotNull(side);
        }
        finally
        {
            await listener.DisposeAsync();
        }
    }

    [Fact]
    public void Zero_backlog_is_rejected()
    {
        var options = new BrokerServerOptions { Socket = new BrokerSocketOptions { Backlog = 0 } };

        BrokerConfigurationException failure = Assert.Throws<BrokerConfigurationException>(
            () => options.Validate());
        Assert.Contains("Backlog", failure.Message, System.StringComparison.Ordinal);
    }

    private static (Socket Accepted, Socket Peer) SocketPair()
    {
        using var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        listener.Listen(1);

        var peer = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        peer.Connect(listener.LocalEndPoint!);
        Socket accepted = listener.Accept();
        return (accepted, peer);
    }
}
