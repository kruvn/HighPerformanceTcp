using System.Net;
using System.Net.Sockets;

namespace HighPerformanceTcp;

/// <summary>
/// Manages the listening socket for a single TCP endpoint.
/// </summary>
internal sealed class TcpEndpoint : IDisposable
{
    private readonly object _sync = new();
    private readonly string _name;
    private readonly IPAddress _listenAddress;
    private readonly int _port;
    private readonly int _listenBacklog;

    private Socket? _listenerSocket;

    public TcpEndpoint(string name, TcpEndpointOptions options)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(options);

        _name = name;
        _listenAddress = IPAddress.Parse(options.ListenAddress);
        _port = options.Port;
        _listenBacklog = options.ListenBacklog;
    }

    /// <summary>
    /// Starts listening for incoming TCP connections.
    /// </summary>
    public void Start(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        lock (_sync)
        {
            if (_listenerSocket is not null)
                throw new InvalidOperationException($"TCP endpoint '{_name}' is already started.");

            var socket = new Socket(_listenAddress.AddressFamily, SocketType.Stream, ProtocolType.Tcp);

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