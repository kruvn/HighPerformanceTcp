using System.Net;
using System.Net.Sockets;

namespace HighPerformanceTcp;

/// <summary>
/// Manages the listening socket and active connections for a TCP endpoint.
/// </summary>
internal sealed class TcpEndpoint : IDisposable
{
    private readonly object _sync = new();
    private readonly string _name;
    private readonly IPAddress _listenAddress;
    private readonly int _port;
    private readonly int _listenBacklog;
    private readonly ITcpConnectionHandler _connectionHandler;
    private readonly ConnectionManager _connectionManager;

    private Socket? _listenerSocket;

    public TcpEndpoint(
        string name,
        TcpEndpointOptions options,
        ITcpConnectionHandler connectionHandler)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(connectionHandler);

        _name = name;
        _listenAddress = IPAddress.Parse(options.ListenAddress);
        _port = options.Port;
        _listenBacklog = options.ListenBacklog;

        _connectionHandler = connectionHandler;

        _connectionManager = new ConnectionManager(
            options.MaxConcurrentConnections);
    }

    /// <summary>
    /// Gets the protocol handler associated with this endpoint.
    /// </summary>
    internal ITcpConnectionHandler ConnectionHandler =>
        _connectionHandler;

    /// <summary>
    /// Gets the connection manager for this endpoint.
    /// </summary>
    internal ConnectionManager Connections =>
        _connectionManager;

    /// <summary>
    /// Starts listening for incoming TCP connections.
    /// </summary>
    public void Start(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        lock (_sync)
        {
            if (_listenerSocket is not null)
            {
                throw new InvalidOperationException(
                    $"TCP endpoint '{_name}' is already started.");
            }

            var socket = new Socket(
                _listenAddress.AddressFamily,
                SocketType.Stream,
                ProtocolType.Tcp);

            try
            {
                socket.Bind(new IPEndPoint(_listenAddress, _port));
                socket.Listen(_listenBacklog);

                _listenerSocket = socket;
            }
            catch
            {
                socket.Dispose();
                throw;
            }
        }
    }

    /// <summary>
    /// Stops listening and releases the underlying socket.
    /// </summary>
    public void Stop()
    {
        lock (_sync)
        {
            _listenerSocket?.Dispose();
            _listenerSocket = null;
        }
    }

    public void Dispose()
    {
        Stop();
    }
}