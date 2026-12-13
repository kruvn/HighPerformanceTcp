using System.Net;
using System.Net.Sockets;

namespace HighPerformanceTcp;

/// <summary>
/// Represents an accepted TCP connection.
/// </summary>
internal sealed class TcpConnection : IDisposable
{
    private int _isDisposed;

    public TcpConnection(Socket socket)
    {
        ArgumentNullException.ThrowIfNull(socket);

        Socket = socket;

        RemoteEndPoint = socket.RemoteEndPoint ?? throw new InvalidOperationException("The socket is not connected.");

        Id = Guid.NewGuid();
        ConnectedAt = DateTimeOffset.UtcNow;
    }

    /// <summary>
    /// Gets the unique connection identifier.
    /// </summary>
    public Guid Id { get; }

    /// <summary>
    /// Gets the remote client's endpoint.
    /// </summary>
    public EndPoint RemoteEndPoint { get; }

    /// <summary>
    /// Gets the connection establishment time.
    /// </summary>
    public DateTimeOffset ConnectedAt { get; }

    /// <summary>
    /// Gets the underlying socket.
    /// </summary>
    internal Socket Socket { get; }

    /// <summary>
    /// Gets whether the connection has been disposed.
    /// </summary>
    public bool IsDisposed => Volatile.Read(ref _isDisposed) != 0;

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _isDisposed, 1) != 0)
            return;

        Socket.Dispose();
    }
}