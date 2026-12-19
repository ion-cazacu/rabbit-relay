using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitRelay.RabbitMQ.Configuration;
using RabbitRelay.RabbitMQ.Constants;
using RabbitRelay.RabbitMQ.Topology;

namespace RabbitRelay.RabbitMQ.Internal;

internal sealed class QueueChannelProvider<TMessage> : IQueueChannelProvider<TMessage>
    where TMessage : class
{
    private readonly IChannelProvider _channelProvider;
    private readonly RabbitRelayOptions _relayOptions;
    private readonly QueueOptions _defaultQueueOptions;
    private readonly string _defaultExchangeName;
    private readonly string _defaultQueueName;
    private readonly HashSet<string> _declaredTopologies = [];
    private IChannel? _declaredChannel;

    public QueueChannelProvider(
        IChannelProvider channelProvider,
        IQueueNameResolver queueNameResolver,
        IOptions<RabbitRelayOptions> relayOptions,
        TypedQueueOptions<TMessage>? typedQueueOptions = null)
    {
        _channelProvider = channelProvider ?? throw new ArgumentNullException(nameof(channelProvider));
        ArgumentNullException.ThrowIfNull(queueNameResolver);
        ArgumentNullException.ThrowIfNull(relayOptions);

        _relayOptions = relayOptions.Value;
        _defaultQueueOptions = typedQueueOptions?.Options ?? new QueueOptions();
        _defaultExchangeName = queueNameResolver.ResolveExchangeName<TMessage>();
        _defaultQueueName = queueNameResolver.ResolveQueueName<TMessage>();
    }

    public Task<IChannel> GetChannelAsync(CancellationToken cancellationToken = default)
    {
        var exchangeType = _defaultQueueOptions.ExchangeType ?? _relayOptions.DefaultExchangeType;
        var queueToDeclare = exchangeType == ExchangeTypeMode.Direct ? _defaultQueueName : null;

        return GetChannelForOptionsAsync(
            _defaultExchangeName,
            queueToDeclare,
            _defaultQueueOptions,
            cancellationToken);
    }

    public async Task<IChannel> GetChannelForOptionsAsync(
        string exchangeName,
        string? queueName,
        QueueOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(exchangeName);
        ArgumentNullException.ThrowIfNull(options);

        var channel = await _channelProvider.GetChannelAsync(cancellationToken).ConfigureAwait(false);

        if (!ReferenceEquals(_declaredChannel, channel) || !channel.IsOpen)
        {
            _declaredTopologies.Clear();
            _declaredChannel = channel;
        }

        var exchangeType = options.ExchangeType ?? _relayOptions.DefaultExchangeType;
        var topologyKey = $"{exchangeType}:{exchangeName}:{queueName ?? string.Empty}";

        if (_declaredTopologies.Add(topologyKey))
        {
            await DeclareTopologyAsync(channel, exchangeName, queueName, exchangeType, options, cancellationToken)
                .ConfigureAwait(false);
        }

        return channel;
    }

    private async Task DeclareTopologyAsync(
        IChannel channel,
        string exchangeName,
        string? queueName,
        ExchangeTypeMode exchangeTypeMode,
        QueueOptions options,
        CancellationToken cancellationToken)
    {
        var exchangeType = exchangeTypeMode switch
        {
            ExchangeTypeMode.Direct => ExchangeType.Direct,
            ExchangeTypeMode.Topic => ExchangeType.Topic,
            ExchangeTypeMode.Fanout => ExchangeType.Fanout,
            _ => ExchangeType.Direct
        };

        await channel.ExchangeDeclareAsync(
            exchangeName,
            exchangeType,
            durable: options.Durable,
            autoDelete: false,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        if (string.IsNullOrWhiteSpace(queueName))
        {
            return;
        }

        var queueType = options.QueueType ?? _relayOptions.DefaultQueueType;
        var queueTypeValue = queueType == QueueType.Quorum
            ? QueueConstants.QuorumQueueType
            : QueueConstants.ClassicQueueType;
        var enableDeadLetter = options.EnableDeadLetter ?? _relayOptions.EnableDeadLetter;
        var deadLetterSuffix = string.IsNullOrWhiteSpace(options.DeadLetterSuffix)
            ? _relayOptions.DeadLetterSuffix
            : options.DeadLetterSuffix;

        var queueArgs = new Dictionary<string, object?>
        {
            [QueueConstants.QueueTypeArgument] = queueTypeValue
        };

        if (queueType == QueueType.Quorum && !string.IsNullOrWhiteSpace(options.OverflowBehavior))
        {
            queueArgs[QueueConstants.OverflowArgument] = options.OverflowBehavior;
        }

        if (enableDeadLetter)
        {
            var deadLetterQueueName = $"{queueName}{deadLetterSuffix}";
            var deadLetterArgs = new Dictionary<string, object?>
            {
                [QueueConstants.QueueTypeArgument] = queueTypeValue
            };

            if (queueType == QueueType.Quorum && !string.IsNullOrWhiteSpace(options.OverflowBehavior))
            {
                deadLetterArgs[QueueConstants.OverflowArgument] = options.OverflowBehavior;
            }

            await channel.ExchangeDeclareAsync(
                deadLetterQueueName,
                ExchangeType.Direct,
                durable: options.Durable,
                autoDelete: false,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            await channel.QueueDeclareAsync(
                deadLetterQueueName,
                durable: options.Durable,
                exclusive: false,
                autoDelete: false,
                arguments: deadLetterArgs,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            await channel.QueueBindAsync(
                deadLetterQueueName,
                deadLetterQueueName,
                deadLetterQueueName,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            queueArgs[QueueConstants.DeadLetterExchangeArgument] = deadLetterQueueName;
            queueArgs[QueueConstants.DeadLetterRoutingKeyArgument] = deadLetterQueueName;

            if (queueType == QueueType.Quorum && !string.IsNullOrWhiteSpace(options.DeadLetterStrategy))
            {
                queueArgs[QueueConstants.DeadLetterStrategyArgument] = options.DeadLetterStrategy;
            }
        }

        await channel.QueueDeclareAsync(
            queueName,
            durable: options.Durable,
            exclusive: false,
            autoDelete: false,
            arguments: queueArgs,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        var bindingRoutingKey = exchangeTypeMode switch
        {
            ExchangeTypeMode.Fanout => string.Empty,
            ExchangeTypeMode.Topic => string.IsNullOrWhiteSpace(options.RoutingKey) ? "#" : options.RoutingKey,
            _ => string.IsNullOrWhiteSpace(options.RoutingKey) ? queueName : options.RoutingKey
        };

        await channel.QueueBindAsync(
            queueName,
            exchangeName,
            bindingRoutingKey,
            cancellationToken: cancellationToken).ConfigureAwait(false);
    }
}
