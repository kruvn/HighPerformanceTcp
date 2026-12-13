using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;

namespace HighPerformanceTcp;

internal sealed class TcpEndpoint : IDisposable
{
    private readonly object _sync = new();
    private readonly SemaphoreSlim _lifecycleSemaphore = new(1, 1);

    private readonly string _name;
    private readonly IPAddress _listenAddress;
    private readonly int _port;
    private readonly int _listenBacklog;
    private readonly ITcpConnectionHandler _connectionHandler;
    private readonly ConnectionManager _connectionManager;
    private readonly ILogger<TcpEndpoint> _logger;

    private readonly ConcurrentDictionary<Guid, TaskCompletionSource>
        _connectionCompletions = new();

    private Socket? _listenerSocket;
    private CancellationTokenSource? _acceptCts;
    private CancellationTokenSource? _connectionsCts;
    private Task? _acceptTask;

    private bool _isDisposed;

    public TcpEndpoint(
        string name,
        TcpEndpointOptions options,
        ITcpConnectionHandler connectionHandler,
        ILogger<TcpEndpoint> logger)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(connectionHandler);
        ArgumentNullException.ThrowIfNull(logger);

        _name = name;
        _listenAddress = IPAddress.Parse(options.ListenAddress);
        _port = options.Port;
        _listenBacklog = options.ListenBacklog;
        _connectionHandler = connectionHandler;
        _connectionManager = new ConnectionManager(
            options.MaxConcurrentConnections);
        _logger = logger;
    }

    internal ITcpConnectionHandler ConnectionHandler => _connectionHandler;

    internal ConnectionManager Connections => _connectionManager;

    internal Task? AcceptTask
    {
        get
        {
            lock (_sync)
                return _acceptTask;
        }
    }

    internal Task[] GetConnectionTasksSnapshot()
    {
        return _connectionCompletions.Values
            .Select(completion => completion.Task)
            .ToArray();
    }

    internal TcpConnection[] GetActiveConnectionsSnapshot()
    {
        return _connectionManager.GetSnapshot();
    }

    public void Start(CancellationToken cancellationToken)
    {
        _lifecycleSemaphore.Wait();

        try
        {
            cancellationToken.ThrowIfCancellationRequested();

            lock (_sync)
            {
                ObjectDisposedException.ThrowIf(_isDisposed, this);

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

                    _acceptCts = new CancellationTokenSource();
                    _connectionsCts = new CancellationTokenSource();

                    _listenerSocket = socket;

                    _acceptTask = AcceptConnectionsAsync(
                        socket,
                        _acceptCts.Token,
                        _connectionsCts.Token);
                }
                catch
                {
                    socket.Dispose();

                    _acceptCts?.Dispose();
                    _acceptCts = null;

                    _connectionsCts?.Dispose();
                    _connectionsCts = null;

                    _listenerSocket = null;

                    throw;
                }
            }
        }
        finally
        {
            _lifecycleSemaphore.Release();
        }
    }

    private async Task AcceptConnectionsAsync(
        Socket listenerSocket,
        CancellationToken acceptToken,
        CancellationToken connectionToken)
    {
        try
        {
            while (!acceptToken.IsCancellationRequested)
            {
                Socket acceptedSocket;

                try
                {
                    acceptedSocket = await listenerSocket.AcceptAsync(
                        acceptToken);
                }
                catch (OperationCanceledException) when (
                    acceptToken.IsCancellationRequested)
                {
                    break;
                }
                catch (ObjectDisposedException) when (
                    acceptToken.IsCancellationRequested)
                {
                    break;
                }
                catch (SocketException) when (
                    acceptToken.IsCancellationRequested)
                {
                    break;
                }

                RegisterAcceptedSocket(acceptedSocket, connectionToken);
            }
        }
        catch (Exception exception)
        {
            _logger.LogError(
                exception,
                "The accept loop for TCP endpoint {EndpointName} failed.",
                _name);

            // Do not call Stop() here: StopAsync may currently be waiting
            // for this accept task while holding the lifecycle semaphore.
            Abort();
        }
    }

    private void RegisterAcceptedSocket(
        Socket acceptedSocket,
        CancellationToken connectionToken)
    {
        lock (_sync)
        {
            // Stop may have been called after AcceptAsync returned.
            if (_listenerSocket is null ||
                _acceptCts is null ||
                _acceptCts.IsCancellationRequested)
            {
                acceptedSocket.Dispose();
                return;
            }

            TcpConnection connection;

            try
            {
                connection = new TcpConnection(acceptedSocket);
            }
            catch (Exception exception)
            {
                acceptedSocket.Dispose();

                _logger.LogWarning(
                    exception,
                    "Could not initialize an accepted connection for endpoint {EndpointName}.",
                    _name);

                return;
            }

            if (!_connectionManager.TryAdd(connection))
            {
                _logger.LogWarning(
                    "Connection from {RemoteEndPoint} was rejected by endpoint {EndpointName}: connection limit reached.",
                    connection.RemoteEndPoint,
                    _name);

                connection.Dispose();
                return;
            }

            var completion = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously);

            if (!_connectionCompletions.TryAdd(connection.Id, completion))
            {
                _connectionManager.TryRemove(connection.Id, out _);
                connection.Dispose();

                _logger.LogError(
                    "Could not register connection {ConnectionId} for endpoint {EndpointName}.",
                    connection.Id,
                    _name);

                return;
            }

            _ = RunConnectionAsync(
                connection,
                completion,
                connectionToken);
        }
    }

    private async Task RunConnectionAsync(
        TcpConnection connection,
        TaskCompletionSource completion,
        CancellationToken cancellationToken)
    {
        try
        {
            await connection.RunAsync(
                _name,
                _connectionHandler,
                cancellationToken);
        }
        catch (OperationCanceledException) when (
            cancellationToken.IsCancellationRequested)
        {
            // Expected during endpoint shutdown.
        }
        catch (Exception exception)
        {
            _logger.LogError(
                exception,
                "Connection {ConnectionId} on endpoint {EndpointName} failed.",
                connection.Id,
                _name);
        }
        finally
        {
            _connectionManager.TryRemove(connection.Id, out _);

            connection.Dispose();

            completion.TrySetResult();

            _connectionCompletions.TryRemove(
                connection.Id,
                out _);
        }
    }

    /// <summary>
    /// Gracefully stops the endpoint.
    /// Active connections are allowed to finish until the shutdown token is cancelled.
    /// </summary>
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        await _lifecycleSemaphore.WaitAsync();

        try
        {
            Socket? listenerSocket;
            CancellationTokenSource? acceptCts;
            CancellationTokenSource? connectionsCts;
            Task? acceptTask;

            lock (_sync)
            {
                listenerSocket = _listenerSocket;
                _listenerSocket = null;

                acceptCts = _acceptCts;
                _acceptCts = null;

                connectionsCts = _connectionsCts;
                _connectionsCts = null;

                acceptTask = _acceptTask;
            }

            // First stop accepting new connections.
            acceptCts?.Cancel();
            listenerSocket?.Dispose();

            try
            {
                if (acceptTask is not null)
                    await acceptTask;
            }
            finally
            {
                acceptCts?.Dispose();
            }

            try
            {
                Task[] connectionTasks = GetConnectionTasksSnapshot();

                if (connectionTasks.Length > 0)
                {
                    try
                    {
                        // Give active connections an opportunity to finish.
                        await Task.WhenAll(connectionTasks).WaitAsync(
                            cancellationToken);
                    }
                    catch (OperationCanceledException) when (
                        cancellationToken.IsCancellationRequested)
                    {
                        // Graceful shutdown deadline has expired.
                        // Abort all connections that are still active.
                        connectionsCts?.Cancel();

                        foreach (TcpConnection connection
                            in GetActiveConnectionsSnapshot())
                        {
                            connection.Dispose();
                        }

                        // Socket disposal and cancellation unblock the connection
                        // operations. Wait until their cleanup has completed.
                        Task[] remainingTasks = GetConnectionTasksSnapshot();

                        if (remainingTasks.Length > 0)
                            await Task.WhenAll(remainingTasks);
                    }
                }
            }
            finally
            {
                connectionsCts?.Dispose();
            }

            lock (_sync)
            {
                if (ReferenceEquals(_acceptTask, acceptTask))
                    _acceptTask = null;
            }

            _logger.LogInformation(
                "TCP endpoint {EndpointName} has stopped.",
                _name);
        }
        finally
        {
            _lifecycleSemaphore.Release();
        }
    }

    /// <summary>
    /// Immediately stops accepting connections and aborts active connections.
    /// </summary>
    public void Stop()
    {
        _lifecycleSemaphore.Wait();

        try
        {
            Abort();
        }
        finally
        {
            _lifecycleSemaphore.Release();
        }
    }

    /// <summary>
    /// Immediately aborts the listener and all active connections.
    /// </summary>
    private void Abort()
    {
        Socket? listenerSocket;
        CancellationTokenSource? acceptCts;
        CancellationTokenSource? connectionsCts;
        TcpConnection[] activeConnections;

        lock (_sync)
        {
            listenerSocket = _listenerSocket;
            _listenerSocket = null;

            acceptCts = _acceptCts;
            _acceptCts = null;

            connectionsCts = _connectionsCts;
            _connectionsCts = null;

            activeConnections = _connectionManager.GetSnapshot();
        }

        acceptCts?.Cancel();
        listenerSocket?.Dispose();

        connectionsCts?.Cancel();

        foreach (TcpConnection connection in activeConnections)
            connection.Dispose();

        acceptCts?.Dispose();
        connectionsCts?.Dispose();
    }

    public void Dispose()
    {
        _lifecycleSemaphore.Wait();

        try
        {
            lock (_sync)
            {
                if (_isDisposed)
                    return;

                _isDisposed = true;
            }

            Abort();
        }
        finally
        {
            _lifecycleSemaphore.Release();
        }
    }
}