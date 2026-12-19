using System.Diagnostics;
using System.Globalization;
using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitRelay.Abstractions;
using RabbitRelay.RabbitMQ.Configuration;
using RabbitRelay.RabbitMQ.Constants;
using RabbitRelay.RabbitMQ.Diagnostics;
using RabbitRelay.RabbitMQ.Serialization;
using RabbitRelay.RabbitMQ.Topology;

namespace RabbitRelay.RabbitMQ.Internal;

internal sealed class QueueProducer<TMessage> : IQueueProducer<TMessage>
    where TMessage : class
{
    private readonly ILogger<QueueProducer<TMessage>> _logger;
    private readonly IQueueChannelProvider<TMessage> _channelProvider;
    private readonly IMessageSerializer _serializer;
    private readonly RabbitRelayOptions _relayOptions;
    private readonly QueueOptions _queueOptions;
    private readonly string _exchangeName;
    private readonly string _queueName;
    private readonly ITransactionalChannelContext? _transactionalContext;

    public QueueProducer(
        ILogger<QueueProducer<TMessage>> logger,
        IQueueChannelProvider<TMessage> channelProvider,
        IMessageSerializer serializer,
        IQueueNameResolver queueNameResolver,
        IOptions<RabbitRelayOptions> relayOptions,
        TypedQueueOptions<TMessage>? typedQueueOptions = null,
        ITransactionalChannelContext? transactionalContext = null)
    {
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _channelProvider = channelProvider ?? throw new ArgumentNullException(nameof(channelProvider));
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        ArgumentNullException.ThrowIfNull(queueNameResolver);
        ArgumentNullException.ThrowIfNull(relayOptions);

        _relayOptions = relayOptions.Value;
        _queueOptions = typedQueueOptions?.Options ?? new QueueOptions();
        _exchangeName = queueNameResolver.ResolveExchangeName<TMessage>();
        _queueName = queueNameResolver.ResolveQueueName<TMessage>();
        _transactionalContext = transactionalContext;
    }

    public async Task PublishAsync(
        TMessage message,
        PublishOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);

        var messageId = options?.MessageId is { } id && id != Guid.Empty
            ? id
            : Guid.NewGuid();

        var effectiveTtl = options?.TimeToLive
            ?? _queueOptions.DefaultTimeToLive
            ?? _relayOptions.DefaultTimeToLive;

        if (effectiveTtl.HasValue && effectiveTtl.Value <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                effectiveTtl.Value,
                "Message TimeToLive must be greater than zero.");
        }

        var exchangeType = _queueOptions.ExchangeType ?? _relayOptions.DefaultExchangeType;
        var routingKey = ResolveRoutingKey(exchangeType, options);

        using var activity = RabbitRelayDiagnostics.ActivitySource.StartActivity(
            $"publish {_exchangeName}",
            ActivityKind.Producer);

        activity?.SetTag("messaging.system", "rabbitmq");
        activity?.SetTag("messaging.operation.type", "publish");
        activity?.SetTag("messaging.destination.name", _exchangeName);
        activity?.SetTag("messaging.message.id", messageId.ToString());
        if (!string.IsNullOrEmpty(routingKey))
        {
            activity?.SetTag("messaging.rabbitmq.destination.routing_key", routingKey);
        }

        try
        {
            var channel = await _channelProvider.GetChannelAsync(cancellationToken).ConfigureAwait(false);

            if (_transactionalContext is not null)
            {
                await _transactionalContext.EnsureTransactionStartedAsync(channel, cancellationToken)
                    .ConfigureAwait(false);
            }

            var payload = _serializer.Serialize(message);
            var properties = new BasicProperties
            {
                Persistent = options?.Persistent ?? true,
                ContentType = QueueConstants.JsonContentType,
                MessageId = messageId.ToString(),
                CorrelationId = options?.CorrelationId,
                Type = typeof(TMessage).FullName ?? typeof(TMessage).Name,
                Headers = BuildHeaders(options?.Headers, activity)
            };

            if (effectiveTtl.HasValue)
            {
                var expirationMs = (long)Math.Ceiling(effectiveTtl.Value.TotalMilliseconds);
                properties.Expiration = expirationMs.ToString(CultureInfo.InvariantCulture);
            }

            await channel.BasicPublishAsync(
                exchange: _exchangeName,
                routingKey: routingKey,
                mandatory: false,
                basicProperties: properties,
                body: payload,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            RelayLog.MessagePublished(_logger, messageId, _exchangeName, routingKey);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
            RelayLog.MessagePublishFailed(_logger, ex, messageId, _exchangeName);
            throw new InvalidOperationException($"Could not publish message to exchange '{_exchangeName}'.", ex);
        }
    }

    private string ResolveRoutingKey(ExchangeTypeMode exchangeType, PublishOptions? options)
    {
        if (!string.IsNullOrEmpty(options?.RoutingKey))
        {
            return options.RoutingKey;
        }

        if (exchangeType == ExchangeTypeMode.Fanout)
        {
            return string.Empty;
        }

        return !string.IsNullOrEmpty(_queueOptions.RoutingKey)
            ? _queueOptions.RoutingKey
            : _queueName;
    }

    private static Dictionary<string, object?>? BuildHeaders(
        IReadOnlyDictionary<string, string>? customHeaders,
        Activity? activity)
    {
        Dictionary<string, object?>? headers = null;

        if (customHeaders is { Count: > 0 })
        {
            headers = new Dictionary<string, object?>(customHeaders.Count + 2, StringComparer.OrdinalIgnoreCase);
            foreach (var pair in customHeaders)
            {
                headers[pair.Key] = Encoding.UTF8.GetBytes(pair.Value);
            }
        }

        if (activity is { Id: not null })
        {
            headers ??= new Dictionary<string, object?>(2, StringComparer.OrdinalIgnoreCase);
            headers[QueueConstants.TraceParentHeader] = Encoding.UTF8.GetBytes(activity.Id);

            if (!string.IsNullOrEmpty(activity.TraceStateString))
            {
                headers[QueueConstants.TraceStateHeader] = Encoding.UTF8.GetBytes(activity.TraceStateString);
            }
        }

        return headers;
    }
}
