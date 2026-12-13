using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace HighPerformanceTcp.IntegrationTests.Registration;

public sealed class TcpServerRegistrationTests
{
    [Fact]
    public void AddEndpoint_RegistersNamedOptions()
    {
        // Arrange
        var services = new ServiceCollection();

        services
            .AddTcpServer()
            .AddEndpoint<TestHandler>("orders", options =>
            {
                options.ListenAddress = "127.0.0.1";
                options.Port = 5001;
                options.ListenBacklog = 256;
                options.MaxConcurrentConnections = 5000;
                options.IdleTimeout = TimeSpan.FromMinutes(2);
            });

        // Act
        using var provider = services.BuildServiceProvider();

        var options = provider
            .GetRequiredService<IOptionsMonitor<TcpEndpointOptions>>()
            .Get("orders");

        // Assert
        Assert.Equal("127.0.0.1", options.ListenAddress);
        Assert.Equal(5001, options.Port);
        Assert.Equal(256, options.ListenBacklog);
        Assert.Equal(5000, options.MaxConcurrentConnections);
        Assert.Equal(TimeSpan.FromMinutes(2), options.IdleTimeout);
    }

    [Fact]
    public void AddEndpoint_UsesDefaultOptions()
    {
        // Arrange
        var services = new ServiceCollection();

        services
            .AddTcpServer()
            .AddEndpoint<TestHandler>("orders", options =>
            {
                options.Port = 5001;
            });

        // Act
        using var provider = services.BuildServiceProvider();

        var options = provider
            .GetRequiredService<IOptionsMonitor<TcpEndpointOptions>>()
            .Get("orders");

        // Assert
        Assert.Equal("0.0.0.0", options.ListenAddress);
        Assert.Equal(512, options.ListenBacklog);
        Assert.Equal(10_000, options.MaxConcurrentConnections);
        Assert.Equal(TimeSpan.FromMinutes(5), options.IdleTimeout);
    }

    [Fact]
    public void AddEndpoint_RegistersMultipleIndependentEndpoints()
    {
        // Arrange
        var services = new ServiceCollection();

        services
            .AddTcpServer()
            .AddEndpoint<TestHandler>("orders", options =>
            {
                options.Port = 5001;
            })
            .AddEndpoint<AlternateTestHandler>("telemetry", options =>
            {
                options.Port = 5002;
                options.MaxConcurrentConnections = 20_000;
            });

        // Act
        using var provider = services.BuildServiceProvider();

        var optionsMonitor =
            provider.GetRequiredService<IOptionsMonitor<TcpEndpointOptions>>();

        var ordersOptions = optionsMonitor.Get("orders");
        var telemetryOptions = optionsMonitor.Get("telemetry");

        var ordersHandler =
            provider.GetRequiredKeyedService<ITcpConnectionHandler>("orders");

        var telemetryHandler =
            provider.GetRequiredKeyedService<ITcpConnectionHandler>("telemetry");

        // Assert
        Assert.Equal(5001, ordersOptions.Port);
        Assert.Equal(5002, telemetryOptions.Port);

        Assert.Equal(10_000, ordersOptions.MaxConcurrentConnections);
        Assert.Equal(20_000, telemetryOptions.MaxConcurrentConnections);

        Assert.IsType<TestHandler>(ordersHandler);
        Assert.IsType<AlternateTestHandler>(telemetryHandler);
    }

    [Fact]
    public void AddEndpoint_RegistersSeparateSingletonInstancesPerEndpoint()
    {
        // Arrange
        var services = new ServiceCollection();

        services
            .AddTcpServer()
            .AddEndpoint<TestHandler>("endpoint-a", options =>
            {
                options.Port = 5001;
            })
            .AddEndpoint<TestHandler>("endpoint-b", options =>
            {
                options.Port = 5002;
            });

        // Act
        using var provider = services.BuildServiceProvider();

        var firstInstance = provider
            .GetRequiredKeyedService<ITcpConnectionHandler>("endpoint-a");

        var secondInstance = provider
            .GetRequiredKeyedService<ITcpConnectionHandler>("endpoint-b");

        var firstInstanceAgain = provider
            .GetRequiredKeyedService<ITcpConnectionHandler>("endpoint-a");

        // Assert
        Assert.Same(firstInstance, firstInstanceAgain);
        Assert.NotSame(firstInstance, secondInstance);
    }

    [Fact]
    public void AddEndpoint_ThrowsWhenNameAlreadyRegistered()
    {
        // Arrange
        var services = new ServiceCollection();

        var builder = services.AddTcpServer();

        builder.AddEndpoint<TestHandler>("orders", options =>
        {
            options.Port = 5001;
        });

        // Act & Assert
        Assert.Throws<InvalidOperationException>(() =>
            builder.AddEndpoint<TestHandler>("ORDERS", options =>
            {
                options.Port = 5002;
            }));
    }

    [Fact]
    public void AddEndpoint_ThrowsWhenNameRegisteredByAnotherBuilder()
    {
        // Arrange
        var services = new ServiceCollection();

        services
            .AddTcpServer()
            .AddEndpoint<TestHandler>("orders", options =>
            {
                options.Port = 5001;
            });

        // Act & Assert
        Assert.Throws<InvalidOperationException>(() =>
            services
                .AddTcpServer()
                .AddEndpoint<TestHandler>("ORDERS", options =>
                {
                    options.Port = 5002;
                }));
    }

    [Fact]
    public void AddEndpoint_ValidatesOptions()
    {
        AssertInvalidOptions(options =>
            options.ListenAddress = "invalid-address");

        AssertInvalidOptions(options =>
            options.Port = 0);

        AssertInvalidOptions(options =>
            options.Port = 65536);

        AssertInvalidOptions(options =>
            options.ListenBacklog = 0);

        AssertInvalidOptions(options =>
            options.MaxConcurrentConnections = 0);

        AssertInvalidOptions(options =>
            options.IdleTimeout = TimeSpan.Zero);

        AssertInvalidOptions(options =>
            options.IdleTimeout = TimeSpan.FromSeconds(-1));
    }

    private static void AssertInvalidOptions(
        Action<TcpEndpointOptions> configure)
    {
        var services = new ServiceCollection();

        services
            .AddTcpServer()
            .AddEndpoint<TestHandler>("invalid", configure);

        using var provider = services.BuildServiceProvider();

        var optionsMonitor =
            provider.GetRequiredService<IOptionsMonitor<TcpEndpointOptions>>();

        Assert.Throws<OptionsValidationException>(() =>
            optionsMonitor.Get("invalid"));
    }

    public sealed class TestHandler : ITcpConnectionHandler
    {
        public ValueTask HandleAsync(
            TcpConnectionContext context,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }
    }

    public sealed class AlternateTestHandler : ITcpConnectionHandler
    {
        public ValueTask HandleAsync(
            TcpConnectionContext context,
            CancellationToken cancellationToken)
        {
            return ValueTask.CompletedTask;
        }
    }
}