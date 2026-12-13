namespace HighPerformanceTcp;

/// <summary>
/// Describes a registered TCP endpoint.
/// </summary>
internal sealed record TcpEndpointRegistration(
    string Name,
    Type HandlerType);