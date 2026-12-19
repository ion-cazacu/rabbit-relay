using RabbitRelay.RabbitMQ.Configuration;

namespace RabbitRelay.RabbitMQ.Internal;

internal sealed class TypedQueueOptions<TMessage> where TMessage : class
{
    public TypedQueueOptions(QueueOptions options)
    {
        Options = options ?? throw new ArgumentNullException(nameof(options));
    }

    public QueueOptions Options { get; }
}

internal sealed class ConsumerQueueOptions<TConsumer, TMessage>
    where TConsumer : class
    where TMessage : class
{
    public ConsumerQueueOptions(QueueOptions options)
    {
        Options = options ?? throw new ArgumentNullException(nameof(options));
    }

    public QueueOptions Options { get; }
}
