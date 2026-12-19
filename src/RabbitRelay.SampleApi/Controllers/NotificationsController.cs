using Microsoft.AspNetCore.Mvc;
using RabbitRelay.Abstractions;
using RabbitRelay.SampleApi.Models;

namespace RabbitRelay.SampleApi.Controllers;

[ApiController]
[Route("api/[controller]")]
public sealed class NotificationsController : ControllerBase
{
    private readonly IQueueProducer<NotificationMessage> _producer;

    public NotificationsController(IQueueProducer<NotificationMessage> producer)
    {
        _producer = producer ?? throw new ArgumentNullException(nameof(producer));
    }

    [HttpPost]
    [ProducesResponseType(StatusCodes.Status202Accepted)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    public async Task<IActionResult> EnqueueAsync(
        [FromBody] SendNotificationRequest request,
        CancellationToken cancellationToken)
    {
        var messageId = Guid.NewGuid();
        var message = new NotificationMessage(request.Content);

        await _producer.PublishAsync(
            message,
            new PublishOptions
            {
                MessageId = messageId,
                TimeToLive = TimeSpan.FromMinutes(1),
                CorrelationId = HttpContext?.TraceIdentifier
            },
            cancellationToken);

        return Accepted(new
        {
            messageId,
            status = "Enqueued"
        });
    }
}
