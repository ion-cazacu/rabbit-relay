namespace RabbitRelay.RabbitMQ.Topology;

/// <summary>
/// Resolves RabbitMQ exchange and queue names for message and consumer types.
/// </summary>
public interface IQueueNameResolver
{
    /// <summary>
    /// Resolves the queue name for <typeparamref name="TMessage"/>.
    /// </summary>
    string ResolveQueueName<TMessage>() where TMessage : class;

    /// <summary>
    /// Resolves the exchange name for <typeparamref name="TMessage"/>.
    /// </summary>
    string ResolveExchangeName<TMessage>() where TMessage : class;
}
