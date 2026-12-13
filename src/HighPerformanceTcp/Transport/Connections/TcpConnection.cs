using System.Net;
using System.Net.Sockets;

namespace HighPerformanceTcp;

/// <summary>
/// Represents an established TCP connection and coordinates its data processing lifecycle.
/// </summary>
internal sealed class TcpConnection : IDisposable
{
    private readonly Socket _socket;
    private readonly SocketPipeTransport _transport;

    private int _isDisposed;
    private int _isRunning;

    public TcpConnection(Socket socket)
    {
        ArgumentNullException.ThrowIfNull(socket);

        _socket = socket;

        RemoteEndPoint = socket.RemoteEndPoint
            ?? throw new InvalidOperationException("The socket is not connected.");

        Id = Guid.NewGuid();
        ConnectedAt = DateTimeOffset.UtcNow;

        _transport = new SocketPipeTransport(socket);
    }

    public Guid Id { get; }

    public EndPoint RemoteEndPoint { get; }

    public DateTimeOffset ConnectedAt { get; }

    public bool IsDisposed => Volatile.Read(ref _isDisposed) != 0;

    /// <summary>
    /// Runs the receive, send and protocol handler tasks for this connection.
    /// </summary>
    internal async Task RunAsync(
        string endpointName,
        ITcpConnectionHandler connectionHandler,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(connectionHandler);

        ObjectDisposedException.ThrowIf(IsDisposed, this);

        if (Interlocked.CompareExchange(ref _isRunning, 1, 0) != 0)
        {
            throw new InvalidOperationException(
                "The TCP connection is already running.");
        }

        var context = new TcpConnectionContext(
            Id,
            endpointName,
            RemoteEndPoint,
            ConnectedAt,
            _transport);

        using var connectionCts =
            CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        Task receiveTask = _transport.RunReceiveAsync(connectionCts.Token);
        Task sendTask = _transport.RunSendAsync(connectionCts.Token);
        Task handlerTask = RunHandlerAsync(
            connectionHandler,
            context,
            connectionCts.Token);

        try
        {
            Task completedTask = await Task.WhenAny(
                receiveTask,
                sendTask,
                handlerTask);

            if (completedTask == receiveTask)
            {
                // The remote peer has finished sending.
                // The handler can still process received data and send a response.
                await receiveTask;
                await handlerTask;
                await sendTask;
            }
            else if (completedTask == handlerTask)
            {
                // The handler has finished.
                // Wait until all pending outgoing data has been sent.
                await handlerTask;
                await sendTask;

                // No further incoming data is required.
                connectionCts.Cancel();

                await AwaitReceiveCompletionAsync(
                    receiveTask,
                    connectionCts.Token);
            }
            else
            {
                // The send task completed first.
                // Observe the handler result before stopping the receive task.
                await sendTask;
                await handlerTask;

                connectionCts.Cancel();

                await AwaitReceiveCompletionAsync(
                    receiveTask,
                    connectionCts.Token);
            }
        }
        catch
        {
            // An error in any task stops the remaining connection operations.
            connectionCts.Cancel();

            await ObserveTaskAsync(receiveTask);
            await ObserveTaskAsync(sendTask);
            await ObserveTaskAsync(handlerTask);

            throw;
        }
    }

    private async Task RunHandlerAsync(
        ITcpConnectionHandler connectionHandler,
        TcpConnectionContext context,
        CancellationToken cancellationToken)
    {
        Exception? completionError = null;

        try
        {
            await connectionHandler.HandleAsync(context, cancellationToken);
        }
        catch (Exception exception)
        {
            completionError = exception;
            throw;
        }
        finally
        {
            // Complete the output writer so the send task can drain
            // all remaining data and terminate.
            try
            {
                await _transport.CompleteOutputWriterAsync(completionError);
            }
            finally
            {
                // Complete the input reader so the receive task can stop
                // if it is currently blocked by pipe backpressure.
                await _transport.CompleteInputReaderAsync(completionError);
            }
        }
    }

    private static async Task AwaitReceiveCompletionAsync(
        Task receiveTask,
        CancellationToken cancellationToken)
    {
        try
        {
            await receiveTask;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Cancellation is expected when the handler finishes before the receive task.
        }
    }

    private static async Task ObserveTaskAsync(Task task)
    {
        try
        {
            await task;
        }
        catch
        {
            // The primary exception is propagated by RunAsync.
            // Observe secondary exceptions to avoid unobserved task failures.
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _isDisposed, 1) != 0)
            return;

        _socket.Dispose();
    }
}