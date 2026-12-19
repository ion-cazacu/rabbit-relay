using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using RabbitMQ.Client;
using RabbitRelay.RabbitMQ.Internal;

namespace RabbitRelay.UnitTests.Infrastructure;

public sealed class ConnectionProviderTests
{
    [Fact]
    public async Task GetConnectionAsync_CreatesConnectionOnceAndReusesWhenOpen()
    {
        var mockConnection = new Mock<IConnection>();
        mockConnection.SetupGet(c => c.IsOpen).Returns(true);
        var calls = 0;

        await using var sut = new ConnectionProvider(
            NullLogger<ConnectionProvider>.Instance,
            _ =>
            {
                calls++;
                return Task.FromResult(mockConnection.Object);
            });

        var first = await sut.GetConnectionAsync();
        var second = await sut.GetConnectionAsync();

        Assert.Same(mockConnection.Object, first);
        Assert.Same(first, second);
        Assert.Equal(1, calls);
    }

    [Fact]
    public async Task GetConnectionAsync_RecreatesConnectionWhenClosed()
    {
        var closedConnection = new Mock<IConnection>();
        closedConnection.SetupGet(c => c.IsOpen).Returns(false);

        var openConnection = new Mock<IConnection>();
        openConnection.SetupGet(c => c.IsOpen).Returns(true);

        var queue = new Queue<IConnection>([closedConnection.Object, openConnection.Object]);

        await using var sut = new ConnectionProvider(
            NullLogger<ConnectionProvider>.Instance,
            _ => Task.FromResult(queue.Dequeue()));

        var first = await sut.GetConnectionAsync();
        var second = await sut.GetConnectionAsync();

        Assert.Same(closedConnection.Object, first);
        Assert.Same(openConnection.Object, second);
    }

    [Fact]
    public async Task DisposeAsync_ClosesAndDisposesOpenConnection()
    {
        var mockConnection = new Mock<IConnection>();
        mockConnection.SetupGet(c => c.IsOpen).Returns(true);
        mockConnection.Setup(c => c.CloseAsync(
                It.IsAny<ushort>(),
                It.IsAny<string>(),
                It.IsAny<TimeSpan>(),
                It.IsAny<bool>(),
                It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        mockConnection.Setup(c => c.DisposeAsync()).Returns(ValueTask.CompletedTask);

        var sut = new ConnectionProvider(
            NullLogger<ConnectionProvider>.Instance,
            _ => Task.FromResult(mockConnection.Object));

        _ = await sut.GetConnectionAsync();
        await sut.DisposeAsync();

        mockConnection.Verify(c => c.CloseAsync(
            It.IsAny<ushort>(),
            It.IsAny<string>(),
            It.IsAny<TimeSpan>(),
            It.IsAny<bool>(),
            It.IsAny<CancellationToken>()), Times.Once);
        mockConnection.Verify(c => c.DisposeAsync(), Times.Once);
    }

    [Fact]
    public async Task DisposeAsync_SwallowsCloseExceptions()
    {
        var mockConnection = new Mock<IConnection>();
        mockConnection.SetupGet(c => c.IsOpen).Returns(true);
        mockConnection.Setup(c => c.CloseAsync(
                It.IsAny<ushort>(),
                It.IsAny<string>(),
                It.IsAny<TimeSpan>(),
                It.IsAny<bool>(),
                It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("close failed"));

        var sut = new ConnectionProvider(
            NullLogger<ConnectionProvider>.Instance,
            _ => Task.FromResult(mockConnection.Object));

        _ = await sut.GetConnectionAsync();
        var exception = await Record.ExceptionAsync(async () => await sut.DisposeAsync());

        Assert.Null(exception);
    }

    [Fact]
    public async Task GetConnectionAsync_AfterDispose_ThrowsObjectDisposedException()
    {
        var sut = new ConnectionProvider(
            NullLogger<ConnectionProvider>.Instance,
            _ => Task.FromResult(Mock.Of<IConnection>()));

        await sut.DisposeAsync();

        await Assert.ThrowsAsync<ObjectDisposedException>(() => sut.GetConnectionAsync());
    }
}
