using Microsoft.Extensions.Logging.Abstractions;
using RabbitRelay.Abstractions;
using RabbitRelay.SampleApi.Consumers;
using RabbitRelay.SampleApi.Models;

namespace RabbitRelay.UnitTests.SampleApi;

public sealed class NotificationMessageConsumerTests
{
    [Fact]
    public async Task ConsumeAsync_WithValidMessage_CompletesSuccessfully()
    {
        var sut = new NotificationMessageConsumer(NullLogger<NotificationMessageConsumer>.Instance);
        var message = new NotificationMessage("Welcome aboard");
        var context = new MessageContext { MessageId = Guid.NewGuid() };

        var exception = await Record.ExceptionAsync(() => sut.ConsumeAsync(message, context));

        Assert.Null(exception);
    }

    [Fact]
    public async Task ConsumeAsync_WithNullMessage_ThrowsArgumentNullException()
    {
        var sut = new NotificationMessageConsumer(NullLogger<NotificationMessageConsumer>.Instance);

        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            sut.ConsumeAsync(null!, new MessageContext()));
    }

    [Fact]
    public async Task ConsumeAsync_WithNullContext_ThrowsArgumentNullException()
    {
        var sut = new NotificationMessageConsumer(NullLogger<NotificationMessageConsumer>.Instance);

        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            sut.ConsumeAsync(new NotificationMessage("hi"), null!));
    }
}
