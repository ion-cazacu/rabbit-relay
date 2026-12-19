using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace RabbitRelay.RabbitMQ.Internal;

internal sealed class ConnectionProvider : IConnectionProvider, IAsyncDisposable
{
    private readonly ILogger<ConnectionProvider> _logger;
    private readonly Func<CancellationToken, Task<IConnection>> _connectionFactory;
    private readonly SemaphoreSlim _lock = new(1, 1);
    private IConnection? _connection;
    private bool _disposed;

    public ConnectionProvider(ILogger<ConnectionProvider> logger, ConnectionFactory connectionFactory)
        : this(
            logger,
            ct => (connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory)))
                .CreateConnectionAsync(ct))
    {
    }

    internal ConnectionProvider(
        ILogger<ConnectionProvider> logger,
        Func<CancellationToken, Task<IConnection>> connectionFactory)
    {
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _connectionFactory = connectionFactory ?? throw new ArgumentNullException(nameof(connectionFactory));
    }

    public async Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        if (_connection is { IsOpen: true })
        {
            return _connection;
        }

        await _lock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            if (_connection is null || !_connection.IsOpen)
            {
                RelayLog.CreatingConnection(_logger);
                _connection = await _connectionFactory(cancellationToken).ConfigureAwait(false);
            }

            return _connection;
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

            if (_connection is not null)
            {
                try
                {
                    if (_connection.IsOpen)
                    {
                        RelayLog.DisposingConnection(_logger);
                        await _connection.CloseAsync().ConfigureAwait(false);
                    }

                    await _connection.DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    RelayLog.ConnectionDisposeError(_logger, ex);
                }
                finally
                {
                    _connection = null;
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
