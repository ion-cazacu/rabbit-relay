namespace RabbitRelay.Abstractions;

/// <summary>
/// Handles incoming messages of type <typeparamref name="TMessage"/> from their configured queue.
/// </summary>
/// <typeparam name="TMessage">Any reference type representing the message payload.</typeparam>
public interface IQueueConsumer<in TMessage> where TMessage : class
{
    /// <summary>
    /// Asynchronously processes a received queue message.
    /// </summary>
    /// <param name="message">The deserialized message payload.</param>
    /// <param name="context">Delivery metadata (message ID, correlation ID, retry attempt, headers).</param>
    /// <param name="cancellationToken">A token signaled when the host or consumer is shutting down.</param>
    Task ConsumeAsync(
        TMessage message,
        MessageContext context,
        CancellationToken cancellationToken = default);
}
