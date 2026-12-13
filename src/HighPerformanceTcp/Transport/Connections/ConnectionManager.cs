namespace HighPerformanceTcp;

/// <summary>
/// Tracks active TCP connections and enforces connection limits.
/// </summary>
internal sealed class ConnectionManager
{
    private readonly object _sync = new();
    private readonly Dictionary<Guid, TcpConnection> _connections = new();
    private readonly int _maxConcurrentConnections;

    public ConnectionManager(int maxConcurrentConnections)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxConcurrentConnections);

        _maxConcurrentConnections = maxConcurrentConnections;
    }

    /// <summary>
    /// Gets the current number of active connections.
    /// </summary>
    public int ActiveCount
    {
        get
        {
            lock (_sync)
            {
                return _connections.Count;
            }
        }
    }

    /// <summary>
    /// Gets the maximum number of allowed connections.
    /// </summary>
    public int MaxConcurrentConnections => _maxConcurrentConnections;

    /// <summary>
    /// Attempts to register a connection.
    /// Returns false when the connection limit has been reached.
    /// </summary>
    public bool TryAdd(TcpConnection connection)
    {
        ArgumentNullException.ThrowIfNull(connection);

        ObjectDisposedException.ThrowIf(connection.IsDisposed, connection);

        lock (_sync)
        {
            if (_connections.Count >= _maxConcurrentConnections)
                return false;

            return _connections.TryAdd(connection.Id, connection);
        }
    }

    /// <summary>
    /// Attempts to remove a connection by its identifier.
    /// Does not dispose the connection.
    /// </summary>
    public bool TryRemove(Guid connectionId, out TcpConnection? connection)
    {
        lock (_sync)
        {
            return _connections.Remove(connectionId, out connection);
        }
    }

    /// <summary>
    /// Returns a snapshot of currently tracked connections.
    /// </summary>
    public TcpConnection[] GetSnapshot()
    {
        lock (_sync)
        {
            return _connections.Values.ToArray();
        }
    }
}