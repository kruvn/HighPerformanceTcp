using System.Buffers;
using System.IO.Pipelines;
using System.Net.Sockets;

namespace HighPerformanceTcp;

/// <summary>
/// Bridges a TCP socket and a bidirectional pipe.
/// </summary>
internal sealed class SocketPipeTransport : IDuplexPipe
{
    private const int InitialReadSize = 1024;
    private const int PauseWriterThreshold = 16 * 1024;
    private const int ResumeWriterThreshold = 8 * 1024;
    private const int MinimumSegmentSize = 1024;

    private static readonly PipeOptions PipeOptions = new(
        pauseWriterThreshold: PauseWriterThreshold,
        resumeWriterThreshold: ResumeWriterThreshold,
        minimumSegmentSize: MinimumSegmentSize);

    private readonly Socket _socket;
    private readonly Pipe _inputPipe;
    private readonly Pipe _outputPipe;

    private int _inputReaderCompleted;
    private int _outputWriterCompleted;

    public SocketPipeTransport(Socket socket)
    {
        ArgumentNullException.ThrowIfNull(socket);

        _socket = socket;
        _inputPipe = new Pipe(PipeOptions);
        _outputPipe = new Pipe(PipeOptions);
    }

    /// <summary>
    /// Receives data from the socket and exposes it to the protocol handler.
    /// </summary>
    public PipeReader Input => _inputPipe.Reader;

    /// <summary>
    /// Accepts data from the protocol handler for transmission through the socket.
    /// </summary>
    public PipeWriter Output => _outputPipe.Writer;

    /// <summary>
    /// Completes the input reader owned by the protocol handler.
    /// </summary>
    internal ValueTask CompleteInputReaderAsync(Exception? exception = null)
    {
        if (Interlocked.Exchange(ref _inputReaderCompleted, 1) != 0)
            return ValueTask.CompletedTask;

        return _inputPipe.Reader.CompleteAsync(exception);
    }

    /// <summary>
    /// Completes the output writer owned by the protocol handler.
    /// </summary>
    internal ValueTask CompleteOutputWriterAsync(Exception? exception = null)
    {
        if (Interlocked.Exchange(ref _outputWriterCompleted, 1) != 0)
            return ValueTask.CompletedTask;

        return _outputPipe.Writer.CompleteAsync(exception);
    }

    /// <summary>
    /// Reads incoming socket data and writes it to the input pipe.
    /// </summary>
    public async Task RunReceiveAsync(CancellationToken cancellationToken)
    {
        Exception? completionError = null;

        try
        {
            while (true)
            {
                Memory<byte> memory = _inputPipe.Writer.GetMemory(InitialReadSize);

                int bytesReceived = await _socket.ReceiveAsync(
                    memory,
                    SocketFlags.None,
                    cancellationToken);

                if (bytesReceived == 0)
                    break;

                _inputPipe.Writer.Advance(bytesReceived);

                FlushResult flushResult = await _inputPipe.Writer.FlushAsync(
                    cancellationToken);

                if (flushResult.IsCanceled)
                    throw new OperationCanceledException(cancellationToken);

                if (flushResult.IsCompleted)
                    break;
            }
        }
        catch (Exception exception)
        {
            completionError = exception;
            throw;
        }
        finally
        {
            await _inputPipe.Writer.CompleteAsync(completionError);
        }
    }

    /// <summary>
    /// Reads outgoing pipe data and sends it through the socket.
    /// </summary>
    public async Task RunSendAsync(CancellationToken cancellationToken)
    {
        Exception? completionError = null;

        try
        {
            while (true)
            {
                ReadResult readResult = await _outputPipe.Reader.ReadAsync(
                    cancellationToken);

                ReadOnlySequence<byte> buffer = readResult.Buffer;

                if (readResult.IsCanceled)
                {
                    _outputPipe.Reader.AdvanceTo(buffer.Start, buffer.End);
                    throw new OperationCanceledException(cancellationToken);
                }

                try
                {
                    foreach (ReadOnlyMemory<byte> segment in buffer)
                    {
                        await SendAllAsync(segment, cancellationToken);
                    }
                }
                catch
                {
                    _outputPipe.Reader.AdvanceTo(buffer.Start, buffer.End);
                    throw;
                }

                _outputPipe.Reader.AdvanceTo(buffer.End);

                if (readResult.IsCompleted)
                    break;
            }
        }
        catch (Exception exception)
        {
            completionError = exception;
            throw;
        }
        finally
        {
            await _outputPipe.Reader.CompleteAsync(completionError);
        }
    }

    private async ValueTask SendAllAsync(
        ReadOnlyMemory<byte> buffer,
        CancellationToken cancellationToken)
    {
        while (!buffer.IsEmpty)
        {
            int bytesSent = await _socket.SendAsync(
                buffer,
                SocketFlags.None,
                cancellationToken);

            if (bytesSent == 0)
            {
                throw new IOException(
                    "The socket connection was closed while sending data.");
            }

            buffer = buffer[bytesSent..];
        }
    }
}