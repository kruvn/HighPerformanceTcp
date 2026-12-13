using Microsoft.Extensions.Hosting;

namespace HighPerformanceTcp;

/// <summary>
/// Integrates the TCP server lifecycle with the Generic Host.
/// </summary>
internal sealed class TcpServerHostedService : IHostedService
{
    private readonly TcpServer _tcpServer;

    public TcpServerHostedService(TcpServer tcpServer)
    {
        ArgumentNullException.ThrowIfNull(tcpServer);

        _tcpServer = tcpServer;
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _tcpServer.Start(cancellationToken);

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        return _tcpServer.StopAsync(cancellationToken);
    }
}