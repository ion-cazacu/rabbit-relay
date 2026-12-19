using Microsoft.Extensions.Diagnostics.HealthChecks;
using Moq;
using RabbitMQ.Client;
using RabbitRelay.RabbitMQ.HealthChecks;
using RabbitRelay.RabbitMQ.Internal;

namespace RabbitRelay.UnitTests.Infrastructure;

public sealed class RabbitRelayHealthCheckTests
{
    [Fact]
    public async Task CheckHealthAsync_WhenConnectionIsOpen_ReturnsHealthy()
    {
        var connection = new Mock<IConnection>();
        connection.SetupGet(c => c.IsOpen).Returns(true);

        var connectionProvider = new Mock<IConnectionProvider>();
        connectionProvider.Setup(p => p.GetConnectionAsync(It.IsAny<CancellationToken>()))
            .ReturnsAsync(connection.Object);

        var sut = new RabbitRelayHealthCheck(connectionProvider.Object);

        var result = await sut.CheckHealthAsync(new HealthCheckContext());

        Assert.Equal(HealthStatus.Healthy, result.Status);
    }

    [Fact]
    public async Task CheckHealthAsync_WhenConnectionIsClosed_ReturnsUnhealthy()
    {
        var connection = new Mock<IConnection>();
        connection.SetupGet(c => c.IsOpen).Returns(false);

        var connectionProvider = new Mock<IConnectionProvider>();
        connectionProvider.Setup(p => p.GetConnectionAsync(It.IsAny<CancellationToken>()))
            .ReturnsAsync(connection.Object);

        var sut = new RabbitRelayHealthCheck(connectionProvider.Object);

        var result = await sut.CheckHealthAsync(new HealthCheckContext());

        Assert.Equal(HealthStatus.Unhealthy, result.Status);
    }

    [Fact]
    public async Task CheckHealthAsync_WhenConnectionThrows_ReturnsUnhealthyWithException()
    {
        var failure = new IOException("broker down");
        var connectionProvider = new Mock<IConnectionProvider>();
        connectionProvider.Setup(p => p.GetConnectionAsync(It.IsAny<CancellationToken>()))
            .ThrowsAsync(failure);

        var sut = new RabbitRelayHealthCheck(connectionProvider.Object);

        var result = await sut.CheckHealthAsync(new HealthCheckContext());

        Assert.Equal(HealthStatus.Unhealthy, result.Status);
        Assert.Same(failure, result.Exception);
    }
}
