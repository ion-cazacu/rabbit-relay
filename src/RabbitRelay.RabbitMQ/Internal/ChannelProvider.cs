using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace RabbitRelay.RabbitMQ.Internal;

internal sealed class ChannelProvider : IChannelProvider, IAsyncDisposable
{
    private readonly ILogger<ChannelProvider> _logger;
    private readonly IConnectionProvider _connectionProvider;
    private readonly SemaphoreSlim _lock = new(1, 1);
    private IChannel? _channel;
    private bool _disposed;

    public ChannelProvider(ILogger<ChannelProvider> logger, IConnectionProvider connectionProvider)
    {
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _connectionProvider = connectionProvider ?? throw new ArgumentNullException(nameof(connectionProvider));
    }

    public async Task<IChannel> GetChannelAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        if (_channel is { IsOpen: true })
        {
            return _channel;
        }

        await _lock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            if (_channel is null || !_channel.IsOpen)
            {
                RelayLog.CreatingChannel(_logger);
                var connection = await _connectionProvider.GetConnectionAsync(cancellationToken).ConfigureAwait(false);
                _channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
            }

            return _channel;
        }
        finally
        {
            _lock.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        await _lock.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;

            if (_channel is not null)
            {
                try
                {
                    if (_channel.IsOpen)
                    {
                        RelayLog.DisposingChannel(_logger);
                        await _channel.CloseAsync().ConfigureAwait(false);
                    }

                    await _channel.DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    RelayLog.ChannelDisposeError(_logger, ex);
                }
                finally
                {
                    _channel = null;
                }
            }
        }
        finally
        {
            _lock.Release();
            _lock.Dispose();
        }
    }
}
