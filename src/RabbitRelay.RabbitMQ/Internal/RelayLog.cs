using Microsoft.Extensions.Logging;

namespace RabbitRelay.RabbitMQ.Internal;

internal static partial class RelayLog
{
    [LoggerMessage(EventId = 1001, Level = LogLevel.Debug, Message = "Creating a new RabbitMQ connection")]
    public static partial void CreatingConnection(ILogger logger);

    [LoggerMessage(EventId = 1002, Level = LogLevel.Debug, Message = "Closing and disposing RabbitMQ connection")]
    public static partial void DisposingConnection(ILogger logger);

    [LoggerMessage(EventId = 1003, Level = LogLevel.Critical, Message = "Error while disposing the RabbitMQ connection")]
    public static partial void ConnectionDisposeError(ILogger logger, Exception exception);

    [LoggerMessage(EventId = 1011, Level = LogLevel.Debug, Message = "Creating a new RabbitMQ channel")]
    public static partial void CreatingChannel(ILogger logger);

    [LoggerMessage(EventId = 1012, Level = LogLevel.Debug, Message = "Closing and disposing RabbitMQ channel")]
    public static partial void DisposingChannel(ILogger logger);

    [LoggerMessage(EventId = 1013, Level = LogLevel.Critical, Message = "Error while disposing the RabbitMQ channel")]
    public static partial void ChannelDisposeError(ILogger logger, Exception exception);

    [LoggerMessage(EventId = 1021, Level = LogLevel.Debug, Message = "Published message {MessageId} to exchange {ExchangeName} (routing key: {RoutingKey})")]
    public static partial void MessagePublished(ILogger logger, Guid messageId, string exchangeName, string routingKey);

    [LoggerMessage(EventId = 1022, Level = LogLevel.Error, Message = "Could not publish message {MessageId} to exchange {ExchangeName}")]
    public static partial void MessagePublishFailed(ILogger logger, Exception exception, Guid messageId, string exchangeName);

    [LoggerMessage(EventId = 1031, Level = LogLevel.Information, Message = "Starting consumer registration for {ConsumerName} on message type {MessageType}")]
    public static partial void StartingConsumerRegistration(ILogger logger, string consumerName, string messageType);

    [LoggerMessage(EventId = 1032, Level = LogLevel.Information, Message = "Stopping consumer {ConsumerName} for message type {MessageType}")]
    public static partial void StoppingConsumer(ILogger logger, string consumerName, string messageType);

    [LoggerMessage(EventId = 1041, Level = LogLevel.Information, Message = "Registered consumer {ConsumerName} for queue {QueueName} (tag: {ConsumerTag}, prefetch: {PrefetchCount})")]
    public static partial void ConsumerRegistered(ILogger logger, string consumerName, string queueName, string consumerTag, ushort prefetchCount);

    [LoggerMessage(EventId = 1042, Level = LogLevel.Error, Message = "Failed to register consumer {ConsumerName} for queue {QueueName}")]
    public static partial void ConsumerRegistrationFailed(ILogger logger, Exception exception, string consumerName, string queueName);

    [LoggerMessage(EventId = 1043, Level = LogLevel.Information, Message = "Cancelling consumer {ConsumerName} for queue {QueueName}")]
    public static partial void CancellingConsumer(ILogger logger, string consumerName, string queueName);

    [LoggerMessage(EventId = 1044, Level = LogLevel.Error, Message = "Error while cancelling consumer {ConsumerName} for queue {QueueName}")]
    public static partial void ConsumerCancelFailed(ILogger logger, Exception exception, string consumerName, string queueName);

    [LoggerMessage(EventId = 1051, Level = LogLevel.Information, Message = "Received message from queue {QueueName} with delivery tag {DeliveryTag}")]
    public static partial void MessageReceived(ILogger logger, string queueName, ulong deliveryTag);

    [LoggerMessage(EventId = 1052, Level = LogLevel.Information, Message = "Processing message {MessageId} with consumer {ConsumerName} (attempt {Attempt})")]
    public static partial void ProcessingMessage(ILogger logger, Guid messageId, string consumerName, int attempt);

    [LoggerMessage(EventId = 1053, Level = LogLevel.Information, Message = "Processed and acknowledged message {MessageId} on queue {QueueName}")]
    public static partial void MessageProcessed(ILogger logger, Guid messageId, string queueName);

    [LoggerMessage(EventId = 1054, Level = LogLevel.Warning, Message = "Attempt {Attempt} failed for delivery tag {DeliveryTag} on consumer {ConsumerName}; retrying in {DelayMs}ms")]
    public static partial void MessageProcessingRetrying(ILogger logger, Exception exception, int attempt, ulong deliveryTag, string consumerName, double delayMs);

    [LoggerMessage(EventId = 1055, Level = LogLevel.Error, Message = "Failed to process message with delivery tag {DeliveryTag} for consumer {ConsumerName} after {Attempts} attempt(s)")]
    public static partial void MessageProcessingFailed(ILogger logger, Exception exception, ulong deliveryTag, string consumerName, int attempts);

    [LoggerMessage(EventId = 1056, Level = LogLevel.Information, Message = "Rolled back transaction for delivery tag {DeliveryTag}")]
    public static partial void TransactionRolledBack(ILogger logger, ulong deliveryTag);

    [LoggerMessage(EventId = 1057, Level = LogLevel.Warning, Message = "Rejected message with delivery tag {DeliveryTag} on queue {QueueName}")]
    public static partial void MessageRejected(ILogger logger, ulong deliveryTag, string queueName);

    [LoggerMessage(EventId = 1058, Level = LogLevel.Error, Message = "Failed to reject message with delivery tag {DeliveryTag}")]
    public static partial void MessageRejectFailed(ILogger logger, Exception exception, ulong deliveryTag);
}
