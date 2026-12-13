using System.Net;
using System.Net.Sockets;

namespace HighPerformanceTcp.IntegrationTests.Connections;

public sealed class ConnectionManagerTests
{
    [Fact]
    public async Task TryAdd_AddsConnection_WhenCapacityAvailable()
    {
        // Arrange
        var manager = new ConnectionManager(10);
        var (client, connection) = await CreateConnectionAsync();

        using (client)
        using (connection)
        {
            // Act
            var result = manager.TryAdd(connection);

            // Assert
            Assert.True(result);
            Assert.Equal(1, manager.ActiveCount);
            Assert.Single(manager.GetSnapshot());
        }
    }

    [Fact]
    public async Task TryAdd_ReturnsFalse_WhenCapacityReached()
    {
        // Arrange
        var manager = new ConnectionManager(1);

        var (firstClient, firstConnection) =
            await CreateConnectionAsync();

        var (secondClient, secondConnection) =
            await CreateConnectionAsync();

        using (firstClient)
        using (secondClient)
        using (firstConnection)
        using (secondConnection)
        {
            // Act
            var firstResult = manager.TryAdd(firstConnection);
            var secondResult = manager.TryAdd(secondConnection);

            // Assert
            Assert.True(firstResult);
            Assert.False(secondResult);
            Assert.Equal(1, manager.ActiveCount);
        }
    }

    [Fact]
    public async Task TryRemove_ReleasesConnectionSlot()
    {
        // Arrange
        var manager = new ConnectionManager(1);

        var (firstClient, firstConnection) =
            await CreateConnectionAsync();

        var (secondClient, secondConnection) =
            await CreateConnectionAsync();

        using (firstClient)
        using (secondClient)
        using (firstConnection)
        using (secondConnection)
        {
            manager.TryAdd(firstConnection);

            // Act
            var removed = manager.TryRemove(
                firstConnection.Id,
                out var removedConnection);

            var secondAdded = manager.TryAdd(secondConnection);

            // Assert
            Assert.True(removed);
            Assert.Same(firstConnection, removedConnection);
            Assert.True(secondAdded);
            Assert.Equal(1, manager.ActiveCount);
        }
    }

    [Fact]
    public void TryRemove_ReturnsFalse_WhenConnectionDoesNotExist()
    {
        // Arrange
        var manager = new ConnectionManager(10);

        // Act
        var result = manager.TryRemove(
            Guid.NewGuid(),
            out var connection);

        // Assert
        Assert.False(result);
        Assert.Null(connection);
        Assert.Equal(0, manager.ActiveCount);
    }

    [Fact]
    public async Task GetSnapshot_ReturnsIndependentSnapshot()
    {
        // Arrange
        var manager = new ConnectionManager(10);

        var (client, connection) = await CreateConnectionAsync();

        using (client)
        using (connection)
        {
            manager.TryAdd(connection);

            // Act
            var snapshot = manager.GetSnapshot();

            manager.TryRemove(connection.Id, out _);

            // Assert
            Assert.Single(snapshot);
            Assert.Equal(0, manager.ActiveCount);
        }
    }

    [Fact]
    public void Constructor_Throws_WhenLimitIsInvalid()
    {
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new ConnectionManager(0));

        Assert.Throws<ArgumentOutOfRangeException>(
            () => new ConnectionManager(-1));
    }

    private static async Task<(Socket Client, TcpConnection Connection)>
        CreateConnectionAsync()
    {
        using var listener = new Socket(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp);

        listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        listener.Listen(1);

        var client = new Socket(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp);

        try
        {
            await client.ConnectAsync(listener.LocalEndPoint!);

            var acceptedSocket = await listener.AcceptAsync();

            return (client, new TcpConnection(acceptedSocket));
        }
        catch
        {
            client.Dispose();
            throw;
        }
    }
}