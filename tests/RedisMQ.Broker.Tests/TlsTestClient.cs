using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using Xunit;

namespace RedisMQ.Broker.Tests;

internal static class TlsTestClient
{
    public static async Task<(TcpClient Tcp, SslStream Ssl)> ConnectAsync(
        int port,
        X509Certificate2? clientCertificate = null,
        CancellationToken cancellationToken = default)
    {
        CancellationToken ct = cancellationToken == default
            ? TestContext.Current.CancellationToken
            : cancellationToken;

        var tcp = new TcpClient();
        try
        {
            await tcp.ConnectAsync(IPAddress.Loopback, port, ct);
            var network = new NetworkStream(tcp.Client, ownsSocket: true);
            var ssl = new SslStream(network, leaveInnerStreamOpen: false, (_, _, _, _) => true);
            var options = new SslClientAuthenticationOptions { TargetHost = "localhost" };
            if (clientCertificate is not null)
            {
                options.ClientCertificates = new X509CertificateCollection { clientCertificate };
            }

            await ssl.AuthenticateAsClientAsync(options, ct);
            return (tcp, ssl);
        }
        catch
        {
            tcp.Dispose();
            throw;
        }
    }

    public static string Subject(SslStream ssl) => ssl.RemoteCertificate!.Subject;

    public static async Task<byte[]> ReadExactlyAsync(PipeReader reader, int count)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        byte[] buffer = new byte[count];
        int total = 0;
        while (total < count)
        {
            ReadResult result = await reader.ReadAsync(cts.Token);
            ReadOnlySequence<byte> sequence = result.Buffer;
            if (sequence.Length > 0)
            {
                int take = (int)Math.Min(sequence.Length, count - total);
                sequence.Slice(0, take).CopyTo(buffer.AsSpan(total));
                total += take;
                reader.AdvanceTo(sequence.GetPosition(take));
            }
            else
            {
                reader.AdvanceTo(sequence.Start, sequence.End);
                if (result.IsCompleted)
                {
                    throw new IOException("The TLS transport closed before all bytes arrived");
                }
            }
        }

        return buffer;
    }

    public static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        DateTime deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            if (condition())
            {
                return;
            }

            await Task.Delay(25, TestContext.Current.CancellationToken);
        }

        Assert.Fail("The condition was not met before the timeout.");
    }
}
