namespace RabbitRelay.Abstractions;

/// <summary>
/// Optional transport metadata supplied when publishing a message.
/// Keeping this separate from the message payload lets domain contracts stay pure and immutable.
/// </summary>
public sealed class PublishOptions
{
    /// <summary>
    /// Optional message identifier. When <see langword="null"/>, a new <see cref="Guid"/> is generated.
    /// </summary>
    public Guid? MessageId { get; init; }

    /// <summary>
    /// Optional correlation identifier for request/workflow tracking across services.
    /// </summary>
    public string? CorrelationId { get; init; }

    /// <summary>
    /// Optional time-to-live (TTL) for the message. When <see langword="null"/>,
    /// the queue or global default TTL is used (if configured).
    /// </summary>
    public TimeSpan? TimeToLive { get; init; }

    /// <summary>
    /// Optional routing key override (useful for <c>Topic</c> exchanges).
    /// </summary>
    public string? RoutingKey { get; init; }

    /// <summary>
    /// Whether the message is persisted to disk by the broker. Defaults to <see langword="true"/>.
    /// </summary>
    public bool Persistent { get; init; } = true;

    /// <summary>
    /// Optional custom string headers attached to the published message.
    /// </summary>
    public IReadOnlyDictionary<string, string>? Headers { get; init; }
}
