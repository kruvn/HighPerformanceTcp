using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace HighPerformanceTcp;

/// <summary>
/// Coordinates the lifecycle of multiple TCP endpoints.
/// </summary>
internal sealed class TcpServer : IDisposable
{
    private readonly SemaphoreSlim _lifecycleSemaphore = new(1, 1);
    private readonly IReadOnlyList<TcpEndpoint> _endpoints;

    private bool _isStarted;
    private bool _isDisposed;

    public TcpServer(
        IEnumerable<TcpEndpointRegistration> registrations,
        IOptionsMonitor<TcpEndpointOptions> optionsMonitor,
        IServiceProvider serviceProvider)
    {
        ArgumentNullException.ThrowIfNull(registrations);
        ArgumentNullException.ThrowIfNull(optionsMonitor);
        ArgumentNullException.ThrowIfNull(serviceProvider);

        var endpointRegistrations = registrations.ToArray();

        if (endpointRegistrations.Length == 0)
        {
            throw new InvalidOperationException(
                "At least one TCP endpoint must be registered.");
        }

        ILogger<TcpEndpoint> logger =
            serviceProvider.GetService<ILogger<TcpEndpoint>>()
            ?? NullLogger<TcpEndpoint>.Instance;

        _endpoints = endpointRegistrations
            .Select(registration =>
            {
                var options = optionsMonitor.Get(registration.Name);

                var handler =
                    serviceProvider.GetRequiredKeyedService<ITcpConnectionHandler>(
                        registration.Name);

                return new TcpEndpoint(
                    registration.Name,
                    options,
                    handler,
                    logger);
            })
            .ToArray();
    }

    public void Start(CancellationToken cancellationToken)
    {
        _lifecycleSemaphore.Wait();

        try
        {
            ObjectDisposedException.ThrowIf(_isDisposed, this);

            if (_isStarted)
            {
                throw new InvalidOperationException(
                    "The TCP server is already started.");
            }

            var startedCount = 0;

            try
            {
                foreach (var endpoint in _endpoints)
                {
                    cancellationToken.ThrowIfCancellationRequested();

                    endpoint.Start(cancellationToken);
                    startedCount++;
                }

                _isStarted = true;
            }
            catch
            {
                StopStartedEndpoints(startedCount);
                throw;
            }
        }
        finally
        {
            _lifecycleSemaphore.Release();
        }
    }

    /// <summary>
    /// Gracefully stops all endpoints.
    /// </summary>
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        await _lifecycleSemaphore.WaitAsync();

        try
        {
            if (_isDisposed || !_isStarted)
                return;

            try
            {
                // Start stopping every endpoint before waiting for any
                // individual endpoint to finish its active connections.
                Task[] stopTasks = _endpoints
                    .Reverse()
                    .Select(endpoint => endpoint.StopAsync(cancellationToken))
                    .ToArray();

                await Task.WhenAll(stopTasks);
            }
            catch
            {
                // If graceful shutdown fails unexpectedly, make a best
                // effort to abort every endpoint.
                StopStartedEndpoints(_endpoints.Count);
                throw;
            }
            finally
            {
                _isStarted = false;
            }
        }
        finally
        {
            _lifecycleSemaphore.Release();
        }
    }

    /// <summary>
    /// Immediately aborts all endpoints.
    /// </summary>
    public void Stop()
    {
        _lifecycleSemaphore.Wait();

        try
        {
            if (_isDisposed || !_isStarted)
                return;

            StopStartedEndpoints(_endpoints.Count);
            _isStarted = false;
        }
        finally
        {
            _lifecycleSemaphore.Release();
        }
    }

    private void StopStartedEndpoints(int count)
    {
        for (var i = count - 1; i >= 0; i--)
            _endpoints[i].Stop();
    }

    public void Dispose()
    {
        _lifecycleSemaphore.Wait();

        try
        {
            if (_isDisposed)
                return;

            _isDisposed = true;

            for (var i = _endpoints.Count - 1; i >= 0; i--)
                _endpoints[i].Dispose();

            _isStarted = false;
        }
        finally
        {
            _lifecycleSemaphore.Release();
        }
    }
}