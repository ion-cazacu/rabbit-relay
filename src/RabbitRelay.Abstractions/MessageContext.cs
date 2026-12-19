namespace RabbitRelay.Abstractions;

/// <summary>
/// Transport metadata supplied alongside a delivered message when invoking a consumer.
/// </summary>
public sealed class MessageContext
{
    /// <summary>
    /// Unique identifier of the message.
    /// </summary>
    public Guid MessageId { get; init; }

    /// <summary>
    /// Optional correlation identifier propagated from the publisher.
    /// </summary>
    public string? CorrelationId { get; init; }

    /// <summary>
    /// Name of the queue from which the message was delivered.
    /// </summary>
    public string QueueName { get; init; } = string.Empty;

    /// <summary>
    /// Exchange to which the message was originally published.
    /// </summary>
    public string Exchange { get; init; } = string.Empty;

    /// <summary>
    /// Routing key used when publishing the message.
    /// </summary>
    public string RoutingKey { get; init; } = string.Empty;

    /// <summary>
    /// Broker-assigned delivery tag for this message delivery.
    /// </summary>
    public ulong DeliveryTag { get; init; }

    /// <summary>
    /// Indicates whether the broker marked this message as redelivered.
    /// </summary>
    public bool Redelivered { get; init; }

    /// <summary>
    /// Zero-based retry attempt counter for in-process retries (<c>0</c> on first attempt).
    /// </summary>
    public int RetryAttempt { get; init; }

    /// <summary>
    /// String headers extracted from the message transport properties.
    /// </summary>
    public IReadOnlyDictionary<string, string> Headers { get; init; } =
        new Dictionary<string, string>();
}
