using RabbitRelay.Abstractions;

namespace RabbitRelay.RabbitMQ.Internal;

internal interface IQueueConsumerHandler<TConsumer, TMessage>
    where TConsumer : class, IQueueConsumer<TMessage>
    where TMessage : class
{
    Task RegisterQueueConsumerAsync(CancellationToken cancellationToken = default);
    Task CancelQueueConsumerAsync(CancellationToken cancellationToken = default);
}
