using System.Diagnostics;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitRelay.Abstractions;
using RabbitRelay.RabbitMQ.Configuration;
using RabbitRelay.RabbitMQ.Constants;
using RabbitRelay.RabbitMQ.Diagnostics;
using RabbitRelay.RabbitMQ.Serialization;
using RabbitRelay.RabbitMQ.Topology;

namespace RabbitRelay.RabbitMQ.Internal;

internal sealed class QueueConsumerHandler<TConsumer, TMessage>
    : IQueueConsumerHandler<TConsumer, TMessage>, IAsyncDisposable
    where TConsumer : class, IQueueConsumer<TMessage>
    where TMessage : class
{
    private readonly ILogger<QueueConsumerHandler<TConsumer, TMessage>> _logger;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IMessageSerializer _serializer;
    private readonly RabbitRelayOptions _relayOptions;
    private readonly QueueOptions _queueOptions;
    private readonly string _exchangeName;
    private readonly string _queueName;
    private readonly string _consumerName;

    private AsyncServiceScope? _registrationScope;
    private IChannel? _consumerChannel;
    private string? _consumerTag;

    public QueueConsumerHandler(
        ILogger<QueueConsumerHandler<TConsumer, TMessage>> logger,
        IServiceScopeFactory scopeFactory,
        IMessageSerializer serializer,
        IQueueNameResolver queueNameResolver,
        IOptions<RabbitRelayOptions> relayOptions,
        ConsumerQueueOptions<TConsumer, TMessage>? consumerQueueOptions = null,
        TypedQueueOptions<TMessage>? messageQueueOptions = null)
    {
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _scopeFactory = scopeFactory ?? throw new ArgumentNullException(nameof(scopeFactory));
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        ArgumentNullException.ThrowIfNull(queueNameResolver);
        ArgumentNullException.ThrowIfNull(relayOptions);

        _relayOptions = relayOptions.Value;
        _queueOptions = consumerQueueOptions?.Options
            ?? messageQueueOptions?.Options
            ?? new QueueOptions();

        _exchangeName = !string.IsNullOrWhiteSpace(_queueOptions.ExchangeName)
            ? _queueOptions.ExchangeName
            : queueNameResolver.ResolveExchangeName<TMessage>();

        _queueName = !string.IsNullOrWhiteSpace(_queueOptions.QueueName)
            ? _queueOptions.QueueName
            : queueNameResolver.ResolveQueueName<TMessage>();

        _consumerName = typeof(TConsumer).Name;
    }

    public async Task RegisterQueueConsumerAsync(CancellationToken cancellationToken = default)
    {
        _registrationScope = _scopeFactory.CreateAsyncScope();

        try
        {
            _consumerChannel = await _registrationScope.Value.ServiceProvider
                .GetRequiredService<IQueueChannelProvider<TMessage>>()
                .GetChannelForOptionsAsync(_exchangeName, _queueName, _queueOptions, cancellationToken)
                .ConfigureAwait(false);

            var prefetchCount = _queueOptions.PrefetchCount ?? _relayOptions.PrefetchCount;
            if (prefetchCount > 0)
            {
                await _consumerChannel.BasicQosAsync(
                    prefetchSize: 0,
                    prefetchCount: prefetchCount,
                    global: false,
                    cancellationToken: cancellationToken).ConfigureAwait(false);
            }

            var consumer = new AsyncEventingBasicConsumer(_consumerChannel);
            consumer.ReceivedAsync += HandleMessageAsync;

            _consumerTag = await _consumerChannel.BasicConsumeAsync(
                queue: _queueName,
                autoAck: false,
                consumer: consumer,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            RelayLog.ConsumerRegistered(_logger, _consumerName, _queueName, _consumerTag, prefetchCount);
        }
        catch (Exception ex)
        {
            RelayLog.ConsumerRegistrationFailed(_logger, ex, _consumerName, _queueName);
            await DisposeRegistrationScopeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public async Task CancelQueueConsumerAsync(CancellationToken cancellationToken = default)
    {
        RelayLog.CancellingConsumer(_logger, _consumerName, _queueName);

        try
        {
            if (_consumerChannel is { IsOpen: true } && !string.IsNullOrEmpty(_consumerTag))
            {
                await _consumerChannel.BasicCancelAsync(_consumerTag, cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            RelayLog.ConsumerCancelFailed(_logger, ex, _consumerName, _queueName);
            throw;
        }
        finally
        {
            _consumerTag = null;
            _consumerChannel = null;
            await DisposeRegistrationScopeAsync().ConfigureAwait(false);
        }
    }

    internal async Task HandleMessageAsync(object sender, BasicDeliverEventArgs eventArgs)
    {
        var consumingChannel = ((AsyncEventingBasicConsumer)sender).Channel;
        await ProcessDeliveryAsync(consumingChannel, eventArgs).ConfigureAwait(false);
    }

    internal async Task ProcessDeliveryAsync(IChannel consumingChannel, BasicDeliverEventArgs eventArgs)
    {
        RelayLog.MessageReceived(_logger, _queueName, eventArgs.DeliveryTag);

        var headers = ExtractHeaders(eventArgs.BasicProperties.Headers);
        var parentContext = ExtractActivityContext(headers);
        var messageId = Guid.TryParse(eventArgs.BasicProperties.MessageId, out var parsedId)
            ? parsedId
            : Guid.Empty;

        using var activity = RabbitRelayDiagnostics.ActivitySource.StartActivity(
            $"process {_queueName}",
            ActivityKind.Consumer,
            parentContext);

        activity?.SetTag("messaging.system", "rabbitmq");
        activity?.SetTag("messaging.operation.type", "process");
        activity?.SetTag("messaging.destination.name", _queueName);
        activity?.SetTag("messaging.message.id", messageId.ToString());

        TMessage? message;
        try
        {
            message = _serializer.Deserialize<TMessage>(eventArgs.Body.Span);
            if (message is null)
            {
                throw new InvalidOperationException(
                    $"Deserialized message payload for queue '{_queueName}' was null.");
            }
        }
        catch (Exception ex)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
            RelayLog.MessageProcessingFailed(_logger, ex, eventArgs.DeliveryTag, _consumerName, attempts: 1);
            await RejectMessageAsync(eventArgs.DeliveryTag, consumingChannel, transactionContext: null)
                .ConfigureAwait(false);
            return;
        }

        var maxRetries = Math.Max(0, _queueOptions.MaxRetryAttempts ?? _relayOptions.MaxRetryAttempts);
        var baseDelay = _queueOptions.RetryDelay ?? _relayOptions.RetryDelay;
        var totalAttempts = maxRetries + 1;

        for (var attempt = 0; attempt < totalAttempts; attempt++)
        {
            await using var messageScope = _scopeFactory.CreateAsyncScope();
            var transactionContext = messageScope.ServiceProvider.GetService<ITransactionalChannelContext>();

            if (_relayOptions.EnableTransactions)
            {
                transactionContext?.Enable();
            }

            try
            {
                var context = new MessageContext
                {
                    MessageId = messageId,
                    CorrelationId = eventArgs.BasicProperties.CorrelationId,
                    QueueName = _queueName,
                    Exchange = eventArgs.Exchange,
                    RoutingKey = eventArgs.RoutingKey,
                    DeliveryTag = eventArgs.DeliveryTag,
                    Redelivered = eventArgs.Redelivered,
                    RetryAttempt = attempt,
                    Headers = headers
                };

                RelayLog.ProcessingMessage(_logger, messageId, _consumerName, attempt);

                var consumerInstance = messageScope.ServiceProvider.GetRequiredService<TConsumer>();
                await consumerInstance.ConsumeAsync(message, context, eventArgs.CancellationToken)
                    .ConfigureAwait(false);

                if (consumingChannel.IsClosed)
                {
                    throw new InvalidOperationException("The consuming RabbitMQ channel closed during message processing.");
                }

                if (transactionContext is not null)
                {
                    await transactionContext.CommitAsync(eventArgs.CancellationToken).ConfigureAwait(false);
                }

                await consumingChannel.BasicAckAsync(
                    eventArgs.DeliveryTag,
                    multiple: false,
                    eventArgs.CancellationToken).ConfigureAwait(false);

                RelayLog.MessageProcessed(_logger, messageId, _queueName);
                return;
            }
            catch (Exception ex)
            {
                await SafeRollbackAsync(transactionContext, eventArgs.DeliveryTag).ConfigureAwait(false);

                var canRetry = attempt < maxRetries
                    && consumingChannel.IsOpen
                    && !eventArgs.CancellationToken.IsCancellationRequested;

                if (canRetry)
                {
                    var delay = CalculateBackoffDelay(baseDelay, attempt);
                    RelayLog.MessageProcessingRetrying(
                        _logger,
                        ex,
                        attempt + 1,
                        eventArgs.DeliveryTag,
                        _consumerName,
                        delay.TotalMilliseconds);

                    if (delay > TimeSpan.Zero)
                    {
                        try
                        {
                            await Task.Delay(delay, eventArgs.CancellationToken).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                        {
                            await RejectMessageAsync(eventArgs.DeliveryTag, consumingChannel, transactionContext: null)
                                .ConfigureAwait(false);
                            return;
                        }
                    }

                    continue;
                }

                activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
                RelayLog.MessageProcessingFailed(_logger, ex, eventArgs.DeliveryTag, _consumerName, attempt + 1);
                await RejectMessageAsync(eventArgs.DeliveryTag, consumingChannel, transactionContext: null)
                    .ConfigureAwait(false);
                return;
            }
        }
    }

    private static TimeSpan CalculateBackoffDelay(TimeSpan baseDelay, int attemptIndex)
    {
        if (baseDelay <= TimeSpan.Zero)
        {
            return TimeSpan.Zero;
        }

        var multiplier = Math.Pow(2, Math.Min(attemptIndex, 10));
        return TimeSpan.FromTicks((long)(baseDelay.Ticks * multiplier));
    }

    private static Dictionary<string, string> ExtractHeaders(IDictionary<string, object?>? rawHeaders)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (rawHeaders is null)
        {
            return result;
        }

        foreach (var pair in rawHeaders)
        {
            if (pair.Value is byte[] bytes)
            {
                result[pair.Key] = Encoding.UTF8.GetString(bytes);
            }
            else if (pair.Value is string text)
            {
                result[pair.Key] = text;
            }
            else if (pair.Value is not null)
            {
                result[pair.Key] = pair.Value.ToString() ?? string.Empty;
            }
        }

        return result;
    }

    private static ActivityContext ExtractActivityContext(Dictionary<string, string> headers)
    {
        if (headers.TryGetValue(QueueConstants.TraceParentHeader, out var traceParent))
        {
            headers.TryGetValue(QueueConstants.TraceStateHeader, out var traceState);
            if (ActivityContext.TryParse(traceParent, traceState, isRemote: true, out var context))
            {
                return context;
            }
        }

        return default;
    }

    private async Task SafeRollbackAsync(ITransactionalChannelContext? transactionContext, ulong deliveryTag)
    {
        if (transactionContext is null || !transactionContext.IsTransactionStarted)
        {
            return;
        }

        try
        {
            await transactionContext.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            RelayLog.TransactionRolledBack(_logger, deliveryTag);
        }
        catch (Exception ex)
        {
            RelayLog.MessageRejectFailed(_logger, ex, deliveryTag);
        }
    }

    private async Task RejectMessageAsync(
        ulong deliveryTag,
        IChannel consumingChannel,
        ITransactionalChannelContext? transactionContext)
    {
        try
        {
            await SafeRollbackAsync(transactionContext, deliveryTag).ConfigureAwait(false);

            if (consumingChannel.IsOpen)
            {
                await consumingChannel.BasicRejectAsync(deliveryTag, requeue: false).ConfigureAwait(false);
                RelayLog.MessageRejected(_logger, deliveryTag, _queueName);
            }
        }
        catch (Exception ex)
        {
            RelayLog.MessageRejectFailed(_logger, ex, deliveryTag);
        }
    }

    private async ValueTask DisposeRegistrationScopeAsync()
    {
        if (_registrationScope.HasValue)
        {
            var scope = _registrationScope.Value;
            _registrationScope = null;
            await scope.DisposeAsync().ConfigureAwait(false);
        }
    }

    public ValueTask DisposeAsync()
    {
        return DisposeRegistrationScopeAsync();
    }
}
