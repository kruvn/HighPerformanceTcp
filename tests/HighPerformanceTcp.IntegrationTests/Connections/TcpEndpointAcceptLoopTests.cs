using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;

namespace HighPerformanceTcp.IntegrationTests.Connections;

public sealed class TcpEndpointAcceptLoopTests
{
    [Fact]
    public async Task Start_AcceptsConnectionAndRunsHandler()
    {
        // Arrange
        int port = GetAvailablePort();

        using var endpoint = CreateEndpoint(
            port,
            maxConcurrentConnections: 10,
            new FixedLengthEchoHandler(4));

        endpoint.Start(CancellationToken.None);

        try
        {
            using var client = new TcpClient();

            await client.ConnectAsync(IPAddress.Loopback, port);

            NetworkStream stream = client.GetStream();

            byte[] request = "ping"u8.ToArray();

            // Act
            await stream.WriteAsync(request);

            byte[] response = new byte[request.Length];

            using var timeout = new CancellationTokenSource(
                TimeSpan.FromSeconds(5));

            await stream.ReadExactlyAsync(response, timeout.Token);

            // Assert
            Assert.Equal(request, response);
        }
        finally
        {
            endpoint.Stop();
        }
    }

    [Fact]
    public async Task Start_RejectsConnectionWhenLimitIsReached()
    {
        // Arrange
        int port = GetAvailablePort();
        var handler = new BlockingConnectionHandler();

        using var endpoint = CreateEndpoint(
            port,
            maxConcurrentConnections: 1,
            handler);

        endpoint.Start(CancellationToken.None);

        try
        {
            using var firstClient = new TcpClient();

            await firstClient.ConnectAsync(IPAddress.Loopback, port);

            await handler.Started.Task.WaitAsync(
                TimeSpan.FromSeconds(5));

            using var secondClient = new TcpClient();

            // Act
            await secondClient.ConnectAsync(IPAddress.Loopback, port);

            using var timeout = new CancellationTokenSource(
                TimeSpan.FromSeconds(5));

            var buffer = new byte[1];

            int bytesRead = await secondClient.GetStream().ReadAsync(
                buffer,
                timeout.Token);

            // Assert
            Assert.Equal(0, bytesRead);
            Assert.Equal(1, handler.InvocationCount);
        }
        finally
        {
            handler.Release.TrySetResult();
            endpoint.Stop();
        }
    }

    private static TcpEndpoint CreateEndpoint(
        int port,
        int maxConcurrentConnections,
        ITcpConnectionHandler handler)
    {
        var options = new TcpEndpointOptions
        {
            ListenAddress = IPAddress.Loopback.ToString(),
            Port = port,
            ListenBacklog = 16,
            MaxConcurrentConnections = maxConcurrentConnections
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

    private sealed class FixedLengthEchoHandler(int messageLength)
        : ITcpConnectionHandler
    {
        public async ValueTask HandleAsync(
            TcpConnectionContext context,
            CancellationToken cancellationToken)
        {
            byte[] request = await ReadExactlyAsync(
                context.Transport.Input,
                messageLength,
                cancellationToken);

            await context.Transport.Output.WriteAsync(
                request,
                cancellationToken);
        }
    }

    private sealed class BlockingConnectionHandler : ITcpConnectionHandler
    {
        private int _invocationCount;

        public TaskCompletionSource Started { get; } = new(
            TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } = new(
            TaskCreationOptions.RunContinuationsAsynchronously);

        public int InvocationCount => Volatile.Read(ref _invocationCount);

        public async ValueTask HandleAsync(
            TcpConnectionContext context,
            CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _invocationCount);

            Started.TrySetResult();

            await Release.Task.WaitAsync(cancellationToken);
        }
    }

    private static async Task<byte[]> ReadExactlyAsync(
        PipeReader reader,
        int length,
        CancellationToken cancellationToken)
    {
        byte[] result = new byte[length];
        int totalRead = 0;

        while (totalRead < length)
        {
            ReadResult readResult = await reader.ReadAsync(
                cancellationToken);

            ReadOnlySequence<byte> buffer = readResult.Buffer;

            int bytesToCopy = (int)Math.Min(
                buffer.Length,
                length - totalRead);

            if (bytesToCopy > 0)
            {
                buffer
                    .Slice(0, bytesToCopy)
                    .CopyTo(result.AsSpan(totalRead, bytesToCopy));

                totalRead += bytesToCopy;
            }

            SequencePosition consumed = buffer.GetPosition(bytesToCopy);

            reader.AdvanceTo(consumed, buffer.End);

            if (readResult.IsCompleted && totalRead < length)
            {
                throw new EndOfStreamException(
                    "The connection closed before the complete message was received.");
            }
        }

        return result;
    }
}