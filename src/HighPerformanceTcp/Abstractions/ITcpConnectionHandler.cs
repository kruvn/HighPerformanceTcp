namespace HighPerformanceTcp;

/// <summary>
/// Handles incoming data for a specific TCP connection.
/// </summary>
/// <remarks>
/// A handler instance is shared across connections belonging to the same endpoint.
/// Implementations must be thread-safe because HandleAsync can be invoked concurrently.
/// Connection-specific state should be stored in local variables or the connection context.
/// </remarks>
public interface ITcpConnectionHandler
{
    ValueTask HandleAsync(TcpConnectionContext context, CancellationToken cancellationToken);
}