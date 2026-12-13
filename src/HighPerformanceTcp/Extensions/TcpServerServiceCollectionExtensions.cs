using Microsoft.Extensions.DependencyInjection;

namespace HighPerformanceTcp;

/// <summary>
/// Provides extension methods for registering the TCP server.
/// </summary>
public static class TcpServerServiceCollectionExtensions
{
    /// <summary>
    /// Adds TCP server configuration to the service collection.
    /// </summary>
    public static TcpServerBuilder AddTcpServer(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        return new TcpServerBuilder(services);
    }
}