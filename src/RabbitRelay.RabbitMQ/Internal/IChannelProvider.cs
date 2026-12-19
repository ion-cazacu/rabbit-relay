using RabbitMQ.Client;

namespace RabbitRelay.RabbitMQ.Internal;

internal interface IChannelProvider
{
    Task<IChannel> GetChannelAsync(CancellationToken cancellationToken = default);
}
