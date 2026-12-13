using Microsoft.Extensions.Hosting;
using System.Net;
using System.Net.Sockets;

namespace HighPerformanceTcp.IntegrationTests.Hosting;

public sealed class TcpServerHostingTests
{
    [Fact]
    public async Task Host_StartsAndStopsAllRegisteredEndpoints()
    {
        // Arrange
        var (firstPort, secondPort) = GetAvailablePorts();

        using var host = new HostBuilder()
            .ConfigureServices(services =>
            {
                services
                    .AddTcpServer()
                    .AddEndpoint<TestHandler>("endpoint-a", options =>
                    {
                        options.ListenAddress = "127.0.0.1";
                        options.Port = firstPort;
                    })
                    .AddEndpoint<TestHandler>("endpoint-b", options =>
                    {
                        options.ListenAddress = "127.0.0.1";
                        options.Port = secondPort;
                    });
            })
            .Build();

        // Act: Start host
        await host.StartAsync();

        try
        {
            // Assert: Both endpoints accept TCP connections.
            await AssertCanConnectAsync(firstPort);
            await AssertCanConnectAsync(secondPort);
        }
        finally
        {
            // Act: Stop host
            await host.StopAsync();
        }

        // Assert: Both listening ports are released.
        AssertCanBind(firstPort);
        AssertCanBind(secondPort);
    }

    private static (int First, int Second) GetAvailablePorts()
    {
        using var firstSocket = new Socket(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp);

        using var secondSocket = new Socket(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp);

        firstSocket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        secondSocket.Bind(new IPEndPoint(IPAddress.Loopback, 0));

        var firstPort = ((IPEndPoint)firstSocket.LocalEndPoint!).Port;
        var secondPort = ((IPEndPoint)secondSocket.LocalEndPoint!).Port;

        return (firstPort, secondPort);
    }

    private static async Task AssertCanConnectAsync(int port)
    {
        using var client = new TcpClient();

        using var cancellationTokenSource =
            new CancellationTokenSource(TimeSpan.FromSeconds(5));

        await client.ConnectAsync(
            IPAddress.Loopback,
            port,
            cancellationTokenSource.Token);

        Assert.True(client.Connected);
    }

    private static void AssertCanBind(int port)
    {
        using var socket = new Socket(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp);

        socket.Bind(new IPEndPoint(IPAddress.Loopback, port));
    }

    public sealed class TestHandler : ITcpConnectionHandler
    {
        public ValueTask HandleAsync(
            TcpConnectionContext context,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }
    }
}