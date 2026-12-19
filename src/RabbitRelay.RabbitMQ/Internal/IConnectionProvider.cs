using RabbitMQ.Client;

namespace RabbitRelay.RabbitMQ.Internal;

internal interface IConnectionProvider
{
    Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken = default);
}
