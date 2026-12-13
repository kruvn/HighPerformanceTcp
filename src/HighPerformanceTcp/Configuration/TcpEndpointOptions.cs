using System.Net;

namespace HighPerformanceTcp;

/// <summary>
/// Defines configuration settings for a TCP endpoint.
/// </summary>
public sealed class TcpEndpointOptions
{
    /// <summary>
    /// Gets or sets the local IP address to listen on.
    /// Defaults to all available IPv4 network interfaces.
    /// </summary>
    public string ListenAddress { get; set; } = IPAddress.Any.ToString();

    /// <summary>
    /// Gets or sets the TCP port.
    /// Valid values are between 1 and 65535.
    /// </summary>
    public int Port { get; set; }

    /// <summary>
    /// Gets or sets the maximum number of pending connections
    /// in the listening socket queue.
    /// </summary>
    public int ListenBacklog { get; set; } = 512;

    /// <summary>
    /// Gets or sets the maximum number of active connections
    /// allowed for this endpoint.
    /// </summary>
    public int MaxConcurrentConnections { get; set; } = 10_000;

    /// <summary>
    /// Gets or sets the maximum period of inactivity
    /// before a connection is terminated.
    /// </summary>
    public TimeSpan IdleTimeout { get; set; } = TimeSpan.FromMinutes(5);
}