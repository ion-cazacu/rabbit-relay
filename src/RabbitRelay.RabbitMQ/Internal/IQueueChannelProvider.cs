using RabbitMQ.Client;
using RabbitRelay.RabbitMQ.Configuration;

namespace RabbitRelay.RabbitMQ.Internal;

internal interface IQueueChannelProvider<in TMessage> : IChannelProvider
    where TMessage : class
{
    Task<IChannel> GetChannelForOptionsAsync(
        string exchangeName,
        string? queueName,
        QueueOptions options,
        CancellationToken cancellationToken = default);
}
