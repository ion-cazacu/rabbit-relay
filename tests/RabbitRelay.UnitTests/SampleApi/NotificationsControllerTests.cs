using Microsoft.AspNetCore.Mvc;
using Moq;
using RabbitRelay.Abstractions;
using RabbitRelay.SampleApi.Controllers;
using RabbitRelay.SampleApi.Models;

namespace RabbitRelay.UnitTests.SampleApi;

public sealed class NotificationsControllerTests
{
    [Fact]
    public async Task EnqueueAsync_PublishesNotificationWithOptionsAndReturnsAccepted()
    {
        var producer = new Mock<IQueueProducer<NotificationMessage>>();
        NotificationMessage? published = null;
        PublishOptions? capturedOptions = null;

        producer.Setup(p => p.PublishAsync(
                It.IsAny<NotificationMessage>(),
                It.IsAny<PublishOptions?>(),
                It.IsAny<CancellationToken>()))
            .Callback<NotificationMessage, PublishOptions?, CancellationToken>((msg, opts, _) =>
            {
                published = msg;
                capturedOptions = opts;
            })
            .Returns(Task.CompletedTask);

        var sut = new NotificationsController(producer.Object);
        var request = new SendNotificationRequest { Content = "Test alert" };

        var result = await sut.EnqueueAsync(request, CancellationToken.None);

        var accepted = Assert.IsType<AcceptedResult>(result);
        Assert.NotNull(published);
        Assert.Equal("Test alert", published.Content);
        Assert.NotNull(capturedOptions);
        Assert.Equal(TimeSpan.FromMinutes(1), capturedOptions.TimeToLive);
        Assert.NotNull(capturedOptions.MessageId);
        Assert.NotNull(accepted.Value);
    }
}
