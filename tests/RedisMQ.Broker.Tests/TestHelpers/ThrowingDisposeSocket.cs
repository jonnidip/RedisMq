using System.IO;
using System.Net.Sockets;

namespace RedisMQ.Broker.Tests.TestHelpers;

/// <summary>A <see cref="Socket"/> that throws <see cref="IOException"/> from <see cref="Socket.Dispose(bool)"/>
/// when disposing, used to verify that listeners swallow socket disposal errors.</summary>
internal sealed class ThrowingDisposeSocket : Socket
{
    public ThrowingDisposeSocket()
        : base(AddressFamily.InterNetworkV6, SocketType.Stream, ProtocolType.Tcp)
    {
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            throw new IOException("socket dispose failed");
        }

        base.Dispose(disposing);
    }
}
