using RabbitMQ.Client;

namespace RabbitRelay.RabbitMQ.Internal;

/// <summary>
/// Tracks lazy AMQP transaction state for a single DI scope so transactions are started
/// only when a producer actually publishes inside a consumer scope.
/// </summary>
internal interface ITransactionalChannelContext
{
    bool IsEnabled { get; }
    bool IsTransactionStarted { get; }
    IChannel? Channel { get; }

    void Enable();
    Task EnsureTransactionStartedAsync(IChannel channel, CancellationToken cancellationToken);
    Task CommitAsync(CancellationToken cancellationToken);
    Task RollbackAsync(CancellationToken cancellationToken);
}
