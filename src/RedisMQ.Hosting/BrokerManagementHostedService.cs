using Microsoft.Extensions.Hosting;
using RedisMQ.Management;

namespace RedisMQ.Hosting;

/// <summary>Starts the optional management listener with the host and stops it before
/// the broker. Registering it is idempotent; a host that never started disposes it
/// cleanly.</summary>
public sealed class BrokerManagementHostedService : IHostedService, IAsyncDisposable
{
    private readonly BrokerManagementServer _server;
    private int _stopped;

    public BrokerManagementHostedService(BrokerManagementServer server)
    {
        ArgumentNullException.ThrowIfNull(server);
        _server = server;
    }

    public Task StartAsync(CancellationToken cancellationToken) =>
        _server.StartAsync(cancellationToken);

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (Interlocked.Exchange(ref _stopped, 1) != 0)
        {
            return;
        }

        await _server.StopAsync(cancellationToken).ConfigureAwait(false);
    }

    public ValueTask DisposeAsync() => _server.DisposeAsync();
}
