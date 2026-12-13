using System.IO.Pipelines;
using System.Net;

namespace HighPerformanceTcp;

/// Provides access to connection information and bidirectional data streams.
/// </summary>
public sealed class TcpConnectionContext
{
    internal TcpConnectionContext(
        Guid connectionId,
        string endpointName,
        EndPoint remoteEndPoint,
        DateTimeOffset connectedAt,
        IDuplexPipe transport)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(remoteEndPoint);
        ArgumentNullException.ThrowIfNull(transport);

        ConnectionId = connectionId;
        EndpointName = endpointName;
        RemoteEndPoint = remoteEndPoint;
        ConnectedAt = connectedAt;
        Transport = transport;
    }

    /// <summary>
    /// Gets the unique connection identifier.
    /// </summary>
    public Guid ConnectionId { get; }

    /// <summary>
    /// Gets the name of the TCP endpoint.
    /// </summary>
    public string EndpointName { get; }

    /// <summary>
    /// Gets the remote client's endpoint.
    /// </summary>
    public EndPoint RemoteEndPoint { get; }

    /// <summary>
    /// Gets the connection establishment time.
    /// </summary>
    public DateTimeOffset ConnectedAt { get; }

    /// <summary>
    /// Gets the bidirectional transport.
    /// Input reads data received from the client.
    /// Output writes data to the client.
    /// </summary>
    public IDuplexPipe Transport { get; }
}