using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using RabbitMQ.Client;
using RabbitRelay.RabbitMQ.Internal;

namespace RabbitRelay.UnitTests.Infrastructure;

public sealed class ChannelProviderTests
{
    [Fact]
    public async Task GetChannelAsync_CreatesChannelOnceAndReusesWhenOpen()
    {
        var mockChannel = new Mock<IChannel>();
        mockChannel.SetupGet(c => c.IsOpen).Returns(true);

        var mockConnection = new Mock<IConnection>();
        mockConnection.Setup(c => c.CreateChannelAsync(
                It.IsAny<CreateChannelOptions?>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(mockChannel.Object);

        var mockConnectionProvider = new Mock<IConnectionProvider>();
        mockConnectionProvider.Setup(p => p.GetConnectionAsync(It.IsAny<CancellationToken>()))
            .ReturnsAsync(mockConnection.Object);

        await using var sut = new ChannelProvider(NullLogger<ChannelProvider>.Instance, mockConnectionProvider.Object);

        var first = await sut.GetChannelAsync();
        var second = await sut.GetChannelAsync();

        Assert.Same(mockChannel.Object, first);
        Assert.Same(first, second);
        mockConnection.Verify(
            c => c.CreateChannelAsync(It.IsAny<CreateChannelOptions?>(), It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task GetChannelAsync_RecreatesChannelWhenClosed()
    {
        var closedChannel = new Mock<IChannel>();
        closedChannel.SetupGet(c => c.IsOpen).Returns(false);

        var openChannel = new Mock<IChannel>();
        openChannel.SetupGet(c => c.IsOpen).Returns(true);

        var mockConnection = new Mock<IConnection>();
        mockConnection.SetupSequence(c => c.CreateChannelAsync(
                It.IsAny<CreateChannelOptions?>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(closedChannel.Object)
            .ReturnsAsync(openChannel.Object);

        var mockConnectionProvider = new Mock<IConnectionProvider>();
        mockConnectionProvider.Setup(p => p.GetConnectionAsync(It.IsAny<CancellationToken>()))
            .ReturnsAsync(mockConnection.Object);

        await using var sut = new ChannelProvider(NullLogger<ChannelProvider>.Instance, mockConnectionProvider.Object);

        var first = await sut.GetChannelAsync();
        var second = await sut.GetChannelAsync();

        Assert.Same(closedChannel.Object, first);
        Assert.Same(openChannel.Object, second);
    }

    [Fact]
    public async Task DisposeAsync_ClosesAndDisposesOpenChannel()
    {
        var mockChannel = new Mock<IChannel>();
        mockChannel.SetupGet(c => c.IsOpen).Returns(true);
        mockChannel.Setup(c => c.CloseAsync(
                It.IsAny<ushort>(),
                It.IsAny<string>(),
                It.IsAny<bool>(),
                It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        mockChannel.Setup(c => c.DisposeAsync()).Returns(ValueTask.CompletedTask);

        var mockConnection = new Mock<IConnection>();
        mockConnection.Setup(c => c.CreateChannelAsync(
                It.IsAny<CreateChannelOptions?>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(mockChannel.Object);

        var mockConnectionProvider = new Mock<IConnectionProvider>();
        mockConnectionProvider.Setup(p => p.GetConnectionAsync(It.IsAny<CancellationToken>()))
            .ReturnsAsync(mockConnection.Object);

        var sut = new ChannelProvider(NullLogger<ChannelProvider>.Instance, mockConnectionProvider.Object);

        _ = await sut.GetChannelAsync();
        await sut.DisposeAsync();

        mockChannel.Verify(c => c.CloseAsync(
            It.IsAny<ushort>(),
            It.IsAny<string>(),
            It.IsAny<bool>(),
            It.IsAny<CancellationToken>()), Times.Once);
        mockChannel.Verify(c => c.DisposeAsync(), Times.Once);
    }

    [Fact]
    public async Task GetChannelAsync_AfterDispose_ThrowsObjectDisposedException()
    {
        var sut = new ChannelProvider(NullLogger<ChannelProvider>.Instance, Mock.Of<IConnectionProvider>());
        await sut.DisposeAsync();

        await Assert.ThrowsAsync<ObjectDisposedException>(() => sut.GetChannelAsync());
    }
}
