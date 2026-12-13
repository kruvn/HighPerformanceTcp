using Microsoft.Extensions.Hosting;

namespace HighPerformanceTcp;

/// <summary>
/// Integrates the TCP server with the .NET application lifecycle.
/// </summary>
internal sealed class TcpServerHostedService : IHostedService
{
    private readonly TcpServer _tcpServer;

    public TcpServerHostedService(TcpServer tcpServer)
    {
        ArgumentNullException.ThrowIfNull(tcpServer);

        _tcpServer = tcpServer;
    }

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken)
    {
        _tcpServer.Start(cancellationToken);

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task StopAsync(CancellationToken cancellationToken)
    {
        _tcpServer.Stop();

        return Task.CompletedTask;
    }
}