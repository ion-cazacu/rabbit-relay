using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using RabbitRelay.RabbitMQ.Internal;
using RabbitRelay.UnitTests.TestDoubles;

namespace RabbitRelay.UnitTests.Infrastructure;

public sealed class QueueConsumerRegistrationServiceTests
{
    [Fact]
    public async Task StartAsyncAndStopAsync_AwaitsHandlerLifecycle()
    {
        var handlerMock = new Mock<IQueueConsumerHandler<SampleConsumer, SampleMessage>>();
        handlerMock.Setup(h => h.RegisterQueueConsumerAsync(It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        handlerMock.Setup(h => h.CancelQueueConsumerAsync(It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        var services = new ServiceCollection();
        services.AddScoped(_ => handlerMock.Object);
        var provider = services.BuildServiceProvider();
        var scopeFactory = provider.GetRequiredService<IServiceScopeFactory>();

        await using var sut = new QueueConsumerRegistrationService<SampleConsumer, SampleMessage>(
            NullLogger<QueueConsumerRegistrationService<SampleConsumer, SampleMessage>>.Instance,
            scopeFactory);

        await sut.StartAsync(CancellationToken.None);
        handlerMock.Verify(h => h.RegisterQueueConsumerAsync(It.IsAny<CancellationToken>()), Times.Once);

        await sut.StopAsync(CancellationToken.None);
        handlerMock.Verify(h => h.CancelQueueConsumerAsync(It.IsAny<CancellationToken>()), Times.Once);
    }
}
