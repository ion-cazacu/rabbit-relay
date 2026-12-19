using RabbitRelay.Abstractions;
using RabbitRelay.SampleApi.Models;

namespace RabbitRelay.SampleApi.Consumers;

public sealed partial class NotificationMessageConsumer : IQueueConsumer<NotificationMessage>
{
    private readonly ILogger<NotificationMessageConsumer> _logger;

    public NotificationMessageConsumer(ILogger<NotificationMessageConsumer> logger)
    {
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public Task ConsumeAsync(
        NotificationMessage message,
        MessageContext context,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(context);

        LogConsumed(_logger, context.MessageId, message.Content, context.RetryAttempt);

        return Task.CompletedTask;
    }

    [LoggerMessage(
        EventId = 2001,
        Level = LogLevel.Information,
        Message = "Consumed notification {MessageId} (attempt {RetryAttempt}): {Content}")]
    private static partial void LogConsumed(ILogger logger, Guid messageId, string content, int retryAttempt);
}
