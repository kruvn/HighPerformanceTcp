using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using System.Net;
using System.Net.Sockets;

namespace HighPerformanceTcp.IntegrationTests.Hosting;

public sealed class TcpServerGracefulShutdownTests
{
    [Fact]
    public async Task StopAsync_WaitsForActiveConnectionToComplete()
    {
        // Arrange
        int port = GetAvailablePort();
        var state = new HandlerState();

        using IHost host = CreateHost(port, state);

        await host.StartAsync();

        using var client = new TcpClient();

        await client.ConnectAsync(IPAddress.Loopback, port);

        await state.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Act
        Task stopTask = host.StopAsync();

        await Task.Delay(100);

        // Assert: host must wait for the active handler.
        Assert.False(stopTask.IsCompleted);

        state.Release.TrySetResult();

        await stopTask.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task StopAsync_CancelsActiveConnectionsWhenTokenIsCancelled()
    {
        // Arrange
        int port = GetAvailablePort();
        var state = new HandlerState();

        using IHost host = CreateHost(port, state);

        await host.StartAsync();

        using var client = new TcpClient();

        await client.ConnectAsync(IPAddress.Loopback, port);

        await state.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

        IHostedService hostedService = host.Services
            .GetServices<IHostedService>()
            .Single();

        using var shutdownCts = new CancellationTokenSource(
            TimeSpan.FromMilliseconds(100));

        // Act
        await hostedService.StopAsync(shutdownCts.Token)
            .WaitAsync(TimeSpan.FromSeconds(5));

        // Assert
        Assert.True(shutdownCts.IsCancellationRequested);

        await state.CancellationObserved.Task.WaitAsync(
            TimeSpan.FromSeconds(5));
    }

    private static IHost CreateHost(int port, HandlerState state)
    {
        return new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(state);

                services
                    .AddTcpServer()
                    .AddEndpoint<BlockingConnectionHandler>(
                        "test-endpoint",
                        options =>
                        {
                            options.ListenAddress = IPAddress.Loopback.ToString();
                            options.Port = port;
                            options.MaxConcurrentConnections = 10;
                        });
            })
            .Build();
    }

    private static int GetAvailablePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);

        listener.Start();

        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class HandlerState
    {
        public TaskCompletionSource Started { get; } = new(
            TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } = new(
            TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource CancellationObserved { get; } = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class BlockingConnectionHandler : ITcpConnectionHandler
    {
        private readonly HandlerState _state;

        public BlockingConnectionHandler(HandlerState state)
        {
            _state = state;
        }

        public async ValueTask HandleAsync(
            TcpConnectionContext context,
            CancellationToken cancellationToken)
        {
            _state.Started.TrySetResult();

            try
            {
                await _state.Release.Task.WaitAsync(cancellationToken);
            }
            catch (OperationCanceledException)
            {
                _state.CancellationObserved.TrySetResult();
                throw;
            }
        }
    }
}