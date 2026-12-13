using Microsoft.Extensions.Logging.Abstractions;
using System.Net;
using System.Net.Sockets;

namespace HighPerformanceTcp.IntegrationTests.Connections;

public sealed class TcpEndpointShutdownTests
{
    [Fact]
    public async Task StopAsync_WaitsForActiveConnectionsToComplete()
    {
        // Arrange
        int port = GetAvailablePort();
        var handler = new BlockingConnectionHandler();

        using var endpoint = CreateEndpoint(port, handler);

        endpoint.Start(CancellationToken.None);

        using var client = new TcpClient();

        await client.ConnectAsync(IPAddress.Loopback, port);

        await handler.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Act
        Task stopTask = endpoint.StopAsync(CancellationToken.None);

        await Task.Delay(100);

        // Assert: shutdown must wait while the handler is still running.
        Assert.False(stopTask.IsCompleted);

        // Allow the handler to finish.
        handler.Release.TrySetResult();

        await stopTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(0, endpoint.Connections.ActiveCount);
    }

    [Fact]
    public async Task StopAsync_AbortsActiveConnectionsWhenTokenIsCancelled()
    {
        // Arrange
        int port = GetAvailablePort();
        var handler = new BlockingConnectionHandler();

        using var endpoint = CreateEndpoint(port, handler);

        endpoint.Start(CancellationToken.None);

        using var client = new TcpClient();

        await client.ConnectAsync(IPAddress.Loopback, port);

        await handler.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

        using var shutdownCts = new CancellationTokenSource(
            TimeSpan.FromMilliseconds(100));

        // Act
        await endpoint.StopAsync(shutdownCts.Token)
            .WaitAsync(TimeSpan.FromSeconds(5));

        // Assert
        Assert.True(shutdownCts.IsCancellationRequested);
        Assert.Equal(0, endpoint.Connections.ActiveCount);
    }

    private static TcpEndpoint CreateEndpoint(
        int port,
        ITcpConnectionHandler handler)
    {
        var options = new TcpEndpointOptions
        {
            ListenAddress = IPAddress.Loopback.ToString(),
            Port = port,
            ListenBacklog = 16,
            MaxConcurrentConnections = 10
        };

        return new TcpEndpoint(
            "test-endpoint",
            options,
            handler,
            NullLogger<TcpEndpoint>.Instance);
    }

    private static int GetAvailablePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);

        listener.Start();

        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class BlockingConnectionHandler : ITcpConnectionHandler
    {
        public TaskCompletionSource Started { get; } = new(
            TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } = new(
            TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask HandleAsync(
            TcpConnectionContext context,
            CancellationToken cancellationToken)
        {
            Started.TrySetResult();

            await Release.Task.WaitAsync(cancellationToken);
        }
    }
}