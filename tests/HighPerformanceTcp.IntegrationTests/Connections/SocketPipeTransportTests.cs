using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;

namespace HighPerformanceTcp.IntegrationTests.Connections;

public sealed class SocketPipeTransportTests
{
    [Fact]
    public async Task ReceiveAsync_ReceivesDataUntilRemoteShutdown()
    {
        // Arrange
        var (serverSocket, clientSocket) = await CreateConnectedSocketsAsync();

        using (serverSocket)
        using (clientSocket)
        {
            var transport = new SocketPipeTransport(serverSocket);
            byte[] expected = "Hello from client"u8.ToArray();

            // Act
            Task receiveTask = transport.RunReceiveAsync(CancellationToken.None);

            await clientSocket.SendAsync(expected, SocketFlags.None);
            clientSocket.Shutdown(SocketShutdown.Send);

            byte[] actual = await ReadAllAsync(transport.Input);

            await receiveTask;

            // Assert
            Assert.Equal(expected, actual);
        }
    }

    [Fact]
    public async Task SendAsync_SendsAllDataToRemoteSocket()
    {
        // Arrange
        var (serverSocket, clientSocket) = await CreateConnectedSocketsAsync();

        using (serverSocket)
        using (clientSocket)
        {
            var transport = new SocketPipeTransport(serverSocket);
            byte[] expected = new byte[128 * 1024];
            Random.Shared.NextBytes(expected);

            // Act
            Task sendTask = transport.RunSendAsync(CancellationToken.None);
            Task<byte[]> receiveTask = ReceiveExactlyAsync(
                clientSocket,
                expected.Length);

            await transport.Output.WriteAsync(expected);
            await transport.Output.CompleteAsync();

            await sendTask;
            byte[] actual = await receiveTask;

            // Assert
            Assert.Equal(expected, actual);
        }
    }

    [Fact]
    public async Task ReceiveAsync_ResumesReadingAfterBackpressure()
    {
        // Arrange
        var (serverSocket, clientSocket) = await CreateConnectedSocketsAsync();

        using (serverSocket)
        using (clientSocket)
        {
            var transport = new SocketPipeTransport(serverSocket);

            byte[] expected = new byte[1024 * 1024];
            Random.Shared.NextBytes(expected);

            // Act
            Task receiveTask = transport.RunReceiveAsync(CancellationToken.None);

            await SendAllAsync(clientSocket, expected);
            clientSocket.Shutdown(SocketShutdown.Send);

            byte[] actual = await ReadAllAsync(transport.Input);

            await receiveTask;

            // Assert
            Assert.Equal(expected, actual);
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

    private static async Task<byte[]> ReadAllAsync(PipeReader reader)
    {
        using var memoryStream = new MemoryStream();

        while (true)
        {
            ReadResult result = await reader.ReadAsync();
            ReadOnlySequence<byte> buffer = result.Buffer;

            foreach (ReadOnlyMemory<byte> segment in buffer)
                memoryStream.Write(segment.Span);

            reader.AdvanceTo(buffer.End);

            if (result.IsCompleted)
                break;
        }

        return memoryStream.ToArray();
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
}