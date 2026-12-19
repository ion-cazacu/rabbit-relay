namespace RabbitRelay.RabbitMQ.Configuration;

/// <summary>
/// Per-queue or per-consumer topology, delivery, and retry options.
/// </summary>
public sealed class QueueOptions
{
    /// <summary>
    /// Optional explicit exchange name. When <see langword="null"/> or empty,
    /// the resolved queue/message name is used.
    /// </summary>
    public string? ExchangeName { get; set; }

    /// <summary>
    /// Optional exchange pattern override. When <see langword="null"/>,
    /// <see cref="RabbitRelayOptions.DefaultExchangeType"/> is used.
    /// </summary>
    public ExchangeTypeMode? ExchangeType { get; set; }

    /// <summary>
    /// Optional explicit queue name. When <see langword="null"/> or empty,
    /// the resolved message name is used.
    /// </summary>
    public string? QueueName { get; set; }

    /// <summary>
    /// Optional routing key / topic binding pattern. Defaults to the queue name
    /// for <see cref="ExchangeTypeMode.Direct"/> and <c>"#"</c> for <see cref="ExchangeTypeMode.Topic"/>.
    /// Ignored for <see cref="ExchangeTypeMode.Fanout"/>.
    /// </summary>
    public string? RoutingKey { get; set; }

    /// <summary>
    /// Optional queue type override. When <see langword="null"/>,
    /// <see cref="RabbitRelayOptions.DefaultQueueType"/> is used.
    /// </summary>
    public QueueType? QueueType { get; set; }

    /// <summary>
    /// Whether the exchange and queue survive broker restarts. Defaults to <see langword="true"/>.
    /// </summary>
    public bool Durable { get; set; } = true;

    /// <summary>
    /// Optional override controlling whether a dead-letter exchange and queue are declared.
    /// </summary>
    public bool? EnableDeadLetter { get; set; }

    /// <summary>
    /// Optional override for the dead-letter exchange/queue suffix.
    /// </summary>
    public string? DeadLetterSuffix { get; set; }

    /// <summary>
    /// Optional overflow behavior argument (for example <c>"reject-publish"</c>).
    /// Defaults to <c>"reject-publish"</c> for quorum queues.
    /// </summary>
    public string? OverflowBehavior { get; set; } = "reject-publish";

    /// <summary>
    /// Dead-letter strategy for quorum queues. Defaults to <c>"at-least-once"</c>.
    /// </summary>
    public string? DeadLetterStrategy { get; set; } = "at-least-once";

    /// <summary>
    /// Optional AMQP QoS prefetch count override for this consumer.
    /// </summary>
    public ushort? PrefetchCount { get; set; }

    /// <summary>
    /// Optional override for maximum in-process retry attempts.
    /// </summary>
    public int? MaxRetryAttempts { get; set; }

    /// <summary>
    /// Optional override for initial retry delay before exponential backoff.
    /// </summary>
    public TimeSpan? RetryDelay { get; set; }

    /// <summary>
    /// Optional default TTL override for messages published to this queue.
    /// </summary>
    public TimeSpan? DefaultTimeToLive { get; set; }
}
