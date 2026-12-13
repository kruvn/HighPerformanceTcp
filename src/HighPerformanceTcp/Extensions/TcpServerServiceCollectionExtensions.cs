using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace HighPerformanceTcp;

/// <summary>
/// Provides extension methods for registering the TCP server.
/// </summary>
public static class TcpServerServiceCollectionExtensions
{
    /// <summary>
    /// Adds TCP server configuration and hosting services.
    /// </summary>
    public static TcpServerBuilder AddTcpServer(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.TryAddSingleton<TcpServer>();

        services.AddHostedService<TcpServerHostedService>();

        return new TcpServerBuilder(services);
    }
}