using Microsoft.Extensions.DependencyInjection;
using System.Net;

namespace HighPerformanceTcp;

/// <summary>
/// Provides methods for configuring TCP server endpoints.
/// </summary>
public sealed class TcpServerBuilder
{
    private readonly IServiceCollection _services;
    private readonly HashSet<string> _endpointNames;

    internal TcpServerBuilder(IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        _services = services;

        _endpointNames = services
            .Where(descriptor => descriptor.ServiceType == typeof(TcpEndpointRegistration))
            .Select(descriptor => descriptor.ImplementationInstance)
            .OfType<TcpEndpointRegistration>()
            .Select(registration => registration.Name)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Registers a TCP endpoint with its own configuration
    /// and protocol handler.
    /// </summary>
    /// <typeparam name="THandler">
    /// The protocol handler type.
    /// </typeparam>
    /// <param name="name">
    /// Unique endpoint name.
    /// </param>
    /// <param name="configure">
    /// Endpoint configuration action.
    /// </param>
    /// <returns>The current builder instance.</returns>
    public TcpServerBuilder AddEndpoint<THandler>(string name, Action<TcpEndpointOptions> configure) where THandler : class, ITcpConnectionHandler
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(configure);

        if (!_endpointNames.Add(name))
            throw new InvalidOperationException($"A TCP endpoint with the name '{name}' is already registered.");

        _services
            .AddOptions<TcpEndpointOptions>(name)
            .Configure(configure)
            .Validate(
                options => IPAddress.TryParse(options.ListenAddress, out _),
                $"Endpoint '{name}' must have a valid listen address.")
            .Validate(
                options => options.Port is >= 1 and <= 65535,
                $"Endpoint '{name}' must have a port between 1 and 65535.")
            .Validate(
                options => options.ListenBacklog > 0,
                $"Endpoint '{name}' must have a positive listen backlog.")
            .Validate(
                options => options.MaxConcurrentConnections > 0,
                $"Endpoint '{name}' must allow at least one concurrent connection.")
            .Validate(
                options => options.IdleTimeout > TimeSpan.Zero,
                $"Endpoint '{name}' must have a positive idle timeout.")
            .ValidateOnStart();

        _services.AddKeyedSingleton<ITcpConnectionHandler, THandler>(name);
        _services.AddSingleton(new TcpEndpointRegistration(name, typeof(THandler)));

        return this;
    }
}