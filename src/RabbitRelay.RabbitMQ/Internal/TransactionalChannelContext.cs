using RabbitMQ.Client;

namespace RabbitRelay.RabbitMQ.Internal;

internal sealed class TransactionalChannelContext : ITransactionalChannelContext
{
    public bool IsEnabled { get; private set; }
    public bool IsTransactionStarted { get; private set; }
    public IChannel? Channel { get; private set; }

    public void Enable()
    {
        IsEnabled = true;
    }

    public async Task EnsureTransactionStartedAsync(IChannel channel, CancellationToken cancellationToken)
    {
        if (!IsEnabled || IsTransactionStarted)
        {
            return;
        }

        ArgumentNullException.ThrowIfNull(channel);
        await channel.TxSelectAsync(cancellationToken).ConfigureAwait(false);
        Channel = channel;
        IsTransactionStarted = true;
    }

    public async Task CommitAsync(CancellationToken cancellationToken)
    {
        if (!IsTransactionStarted || Channel is null)
        {
            return;
        }

        if (Channel.IsClosed)
        {
            throw new InvalidOperationException("The transactional RabbitMQ channel closed before commit.");
        }

        await Channel.TxCommitAsync(cancellationToken).ConfigureAwait(false);
        IsTransactionStarted = false;
        Channel = null;
    }

    public async Task RollbackAsync(CancellationToken cancellationToken)
    {
        if (!IsTransactionStarted || Channel is null)
        {
            return;
        }

        var channel = Channel;
        IsTransactionStarted = false;
        Channel = null;

        if (channel.IsOpen)
        {
            await channel.TxRollbackAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
