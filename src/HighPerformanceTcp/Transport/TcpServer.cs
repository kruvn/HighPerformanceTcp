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
    private readonly object _sync = new();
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
        lock (_sync)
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
    }

    public void Stop()
    {
        lock (_sync)
        {
            if (_isDisposed || !_isStarted)
                return;

            StopStartedEndpoints(_endpoints.Count);
            _isStarted = false;
        }
    }

    private void StopStartedEndpoints(int count)
    {
        for (var i = count - 1; i >= 0; i--)
            _endpoints[i].Stop();
    }

    public void Dispose()
    {
        lock (_sync)
        {
            if (_isDisposed)
                return;

            for (var i = _endpoints.Count - 1; i >= 0; i--)
                _endpoints[i].Dispose();

            _isStarted = false;
            _isDisposed = true;
        }
    }
}