using System.Net.Sockets;

namespace RedisMQ.Broker.Transport;

/// <summary>
/// The TCP knobs RabbitMQ exposes under <c>tcp_listen_options</c>: how many pending
/// connects the OS may queue, whether Nagle is disabled on accepted sockets, and whether
/// keepalive probes run on idle ones. The defaults match RabbitMQ: backlog 128, nodelay
/// on, keepalive off.
/// </summary>
public sealed class BrokerSocketOptions
{
    /// <summary>Pending-connection queue length passed to <see cref="Socket.Listen(int)"/>.</summary>
    public int Backlog { get; set; } = 128;

    /// <summary>Disable Nagle on accepted sockets (low latency for AMQP's small frames).</summary>
    public bool NoDelay { get; set; } = true;

    /// <summary>Enable SO_KEEPALIVE on accepted sockets. Off by default, as RabbitMQ does:
    /// AMQP heartbeats already police liveness.</summary>
    public bool KeepAlive { get; set; }
}

/// <summary>Applies <see cref="BrokerSocketOptions"/> to accepted sockets.</summary>
internal static class BrokerSocketTuner
{
    internal static readonly BrokerSocketOptions Default = new();

    internal static void Apply(Socket socket, BrokerSocketOptions options)
    {
        socket.NoDelay = options.NoDelay;
        socket.SetSocketOption(
            SocketOptionLevel.Socket,
            SocketOptionName.KeepAlive,
            options.KeepAlive);
    }
}
