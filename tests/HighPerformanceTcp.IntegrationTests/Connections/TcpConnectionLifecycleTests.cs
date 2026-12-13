using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;

namespace HighPerformanceTcp.IntegrationTests.Connections;

public sealed class TcpConnectionLifecycleTests
{
    [Fact]
    public async Task RunAsync_SendsResponseAfterRemoteHalfClose()
    {
        // Arrange
        var (serverSocket, clientSocket) = await CreateConnectedSocketsAsync();

        using (clientSocket)
        using (var connection = new TcpConnection(serverSocket))
        {
            var handler = new EchoConnectionHandler();
            byte[] expected = "Request from client"u8.ToArray();

            // Act
            Task runTask = connection.RunAsync(
                "test-endpoint",
                handler,
                CancellationToken.None);

            await SendAllAsync(clientSocket, expected);
            clientSocket.Shutdown(SocketShutdown.Send);

            await runTask.WaitAsync(TimeSpan.FromSeconds(5));

            byte[] actual = await ReceiveExactlyAsync(
                clientSocket,
                expected.Length);

            // Assert
            Assert.Equal(expected, actual);
        }
    }

    [Fact]
    public async Task RunAsync_CancelsReceiveWhenHandlerCompletes()
    {
        // Arrange
        var (serverSocket, clientSocket) = await CreateConnectedSocketsAsync();

        using (clientSocket)
        using (var connection = new TcpConnection(serverSocket))
        {
            // Act
            await connection.RunAsync(
                "test-endpoint",
                new CompletingConnectionHandler(),
                CancellationToken.None
            ).WaitAsync(TimeSpan.FromSeconds(5));

            // Assert
            Assert.False(connection.IsDisposed);
        }
    }

    [Fact]
    public async Task RunAsync_PropagatesHandlerException()
    {
        // Arrange
        var (serverSocket, clientSocket) = await CreateConnectedSocketsAsync();

        using (clientSocket)
        using (var connection = new TcpConnection(serverSocket))
        {
            // Act
            Task runTask = connection.RunAsync(
                "test-endpoint",
                new FailingConnectionHandler(),
                CancellationToken.None);

            // Assert
            await Assert.ThrowsAsync<InvalidOperationException>(
                () => runTask.WaitAsync(TimeSpan.FromSeconds(5)));
        }
    }

    private static async Task<(Socket Server, Socket Client)> CreateConnectedSocketsAsync()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();

        var endpoint = (IPEndPoint)listener.LocalEndpoint;

        var clientSocket = new Socket(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp);

        try
        {
            Task<Socket> acceptTask = listener.AcceptSocketAsync();

            await clientSocket.ConnectAsync(endpoint);

            Socket serverSocket = await acceptTask;

            return (serverSocket, clientSocket);
        }
        catch
        {
            clientSocket.Dispose();
            throw;
        }
    }

    private static async Task SendAllAsync(Socket socket, byte[] data)
    {
        ReadOnlyMemory<byte> remaining = data;

        while (!remaining.IsEmpty)
        {
            int bytesSent = await socket.SendAsync(
                remaining,
                SocketFlags.None);

            if (bytesSent == 0)
                throw new IOException("The socket connection was closed while sending data.");

            remaining = remaining[bytesSent..];
        }
    }

    private static async Task<byte[]> ReceiveExactlyAsync(
        Socket socket,
        int expectedLength)
    {
        byte[] buffer = new byte[expectedLength];
        int totalReceived = 0;

        while (totalReceived < expectedLength)
        {
            int bytesReceived = await socket.ReceiveAsync(
                buffer.AsMemory(totalReceived),
                SocketFlags.None);

            if (bytesReceived == 0)
                throw new IOException("The remote socket closed before all data was received.");

            totalReceived += bytesReceived;
        }

        return buffer;
    }

    private sealed class EchoConnectionHandler : ITcpConnectionHandler
    {
        public async ValueTask HandleAsync(
            TcpConnectionContext context,
            CancellationToken cancellationToken)
        {
            while (true)
            {
                ReadResult result = await context.Transport.Input.ReadAsync(
                    cancellationToken);

                ReadOnlySequence<byte> buffer = result.Buffer;

                try
                {
                    foreach (ReadOnlyMemory<byte> segment in buffer)
                    {
                        await context.Transport.Output.WriteAsync(
                            segment,
                            cancellationToken);
                    }
                }
                finally
                {
                    context.Transport.Input.AdvanceTo(buffer.End);
                }

                if (result.IsCompleted)
                    break;
            }
        }
    }

    private sealed class CompletingConnectionHandler : ITcpConnectionHandler
    {
        public ValueTask HandleAsync(
            TcpConnectionContext context,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }
    }

    private sealed class FailingConnectionHandler : ITcpConnectionHandler
    {
        public ValueTask HandleAsync(
            TcpConnectionContext context,
            CancellationToken cancellationToken)
        {
            throw new InvalidOperationException("Test handler failure.");
        }
    }
}