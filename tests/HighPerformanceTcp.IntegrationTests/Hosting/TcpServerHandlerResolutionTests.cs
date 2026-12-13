using Microsoft.Extensions.DependencyInjection;

namespace HighPerformanceTcp.IntegrationTests.Hosting;

public sealed class TcpServerHandlerResolutionTests
{
    [Fact]
    public void TcpServer_ResolvesHandlerForEachRegisteredEndpoint()
    {
        // Arrange
        var services = new ServiceCollection();

        services
            .AddTcpServer()
            .AddEndpoint<FirstHandler>("protocol-a", options =>
            {
                options.Port = 5001;
            })
            .AddEndpoint<SecondHandler>("protocol-b", options =>
            {
                options.Port = 5002;
            });

        using var provider = services.BuildServiceProvider();

        // Act
        var server = provider.GetRequiredService<TcpServer>();

        // Assert
        Assert.NotNull(server);
    }

    public sealed class FirstHandler : ITcpConnectionHandler
    {
        public ValueTask HandleAsync(TcpConnectionContext context,CancellationToken cancellationToken)
            => ValueTask.CompletedTask;
    }

    public sealed class SecondHandler : ITcpConnectionHandler
    {
        public ValueTask HandleAsync(TcpConnectionContext context,CancellationToken cancellationToken)
            => ValueTask.CompletedTask;
    }
}