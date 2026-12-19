using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitRelay.Abstractions;

namespace RabbitRelay.RabbitMQ.Internal;

internal sealed class QueueConsumerRegistrationService<TConsumer, TMessage> : IHostedService, IAsyncDisposable
    where TConsumer : class, IQueueConsumer<TMessage>
    where TMessage : class
{
    private readonly ILogger<QueueConsumerRegistrationService<TConsumer, TMessage>> _logger;
    private readonly IServiceScopeFactory _scopeFactory;
    private AsyncServiceScope? _scope;
    private IQueueConsumerHandler<TConsumer, TMessage>? _consumerHandler;

    public QueueConsumerRegistrationService(
        ILogger<QueueConsumerRegistrationService<TConsumer, TMessage>> logger,
        IServiceScopeFactory scopeFactory)
    {
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _scopeFactory = scopeFactory ?? throw new ArgumentNullException(nameof(scopeFactory));
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        RelayLog.StartingConsumerRegistration(_logger, typeof(TConsumer).Name, typeof(TMessage).Name);

        _scope = _scopeFactory.CreateAsyncScope();
        _consumerHandler = _scope.Value.ServiceProvider
            .GetRequiredService<IQueueConsumerHandler<TConsumer, TMessage>>();

        await _consumerHandler.RegisterQueueConsumerAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        RelayLog.StoppingConsumer(_logger, typeof(TConsumer).Name, typeof(TMessage).Name);

        try
        {
            if (_consumerHandler is not null)
            {
                await _consumerHandler.CancelQueueConsumerAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            _consumerHandler = null;
            await DisposeAsync().ConfigureAwait(false);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_scope.HasValue)
        {
            var scope = _scope.Value;
            _scope = null;
            await scope.DisposeAsync().ConfigureAwait(false);
        }
    }
}
