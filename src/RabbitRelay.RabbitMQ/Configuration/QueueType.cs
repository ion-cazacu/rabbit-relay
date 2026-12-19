namespace RabbitRelay.RabbitMQ.Configuration;

/// <summary>
/// Supported RabbitMQ queue types.
/// </summary>
public enum QueueType
{
    /// <summary>
    /// Quorum queue (recommended for high availability and data safety).
    /// </summary>
    Quorum,

    /// <summary>
    /// Classic durable queue (compatible with all RabbitMQ topologies).
    /// </summary>
    Classic
}
