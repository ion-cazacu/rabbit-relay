namespace RabbitRelay.RabbitMQ.Configuration;

/// <summary>
/// Supported RabbitMQ exchange patterns.
/// </summary>
public enum ExchangeTypeMode
{
    /// <summary>
    /// Point-to-point direct exchange routing by exact routing key (default).
    /// </summary>
    Direct,

    /// <summary>
    /// Pattern-based topic exchange routing (supports <c>*</c> and <c>#</c> wildcards).
    /// </summary>
    Topic,

    /// <summary>
    /// Broadcast fanout exchange delivering a copy of every message to each bound queue.
    /// </summary>
    Fanout
}
