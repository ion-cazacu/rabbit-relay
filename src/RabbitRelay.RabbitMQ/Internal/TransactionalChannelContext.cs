using RabbitMQ.Client;

namespace RabbitRelay.RabbitMQ.Internal;

internal sealed class TransactionalChannelContext : ITransactionalChannelContext
{
    private bool _isEnabled;
    private IChannel? _channel;

    public bool IsTransactionStarted { get; private set; }

    public void Enable()
    {
        _isEnabled = true;
    }

    public async Task EnsureTransactionStartedAsync(IChannel channel, CancellationToken cancellationToken)
    {
        if (!_isEnabled || IsTransactionStarted)
        {
            return;
        }

        ArgumentNullException.ThrowIfNull(channel);
        await channel.TxSelectAsync(cancellationToken).ConfigureAwait(false);
        _channel = channel;
        IsTransactionStarted = true;
    }

    public async Task CommitAsync(CancellationToken cancellationToken)
    {
        if (!IsTransactionStarted || _channel is null)
        {
            return;
        }

        if (_channel.IsClosed)
        {
            throw new InvalidOperationException("The transactional RabbitMQ channel closed before commit.");
        }

        await _channel.TxCommitAsync(cancellationToken).ConfigureAwait(false);
        IsTransactionStarted = false;
        _channel = null;
    }

    public async Task RollbackAsync(CancellationToken cancellationToken)
    {
        if (!IsTransactionStarted || _channel is null)
        {
            return;
        }

        var channel = _channel;
        IsTransactionStarted = false;
        _channel = null;

        if (channel.IsOpen)
        {
            await channel.TxRollbackAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
