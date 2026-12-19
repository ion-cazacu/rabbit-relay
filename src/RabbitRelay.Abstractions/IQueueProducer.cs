namespace RabbitRelay.Abstractions;

/// <summary>
/// Publishes messages of type <typeparamref name="TMessage"/> to their configured exchange or queue.
/// </summary>
/// <typeparam name="TMessage">Any reference type representing the message payload.</typeparam>
public interface IQueueProducer<in TMessage> where TMessage : class
{
    /// <summary>
    /// Asynchronously publishes a message to the queue.
    /// </summary>
    /// <param name="message">The message payload to publish.</param>
    /// <param name="options">Optional transport metadata (TTL, correlation ID, headers, routing key).</param>
    /// <param name="cancellationToken">A token to cancel the publish operation.</param>
    Task PublishAsync(
        TMessage message,
        PublishOptions? options = null,
        CancellationToken cancellationToken = default);
}
