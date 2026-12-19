using Microsoft.Extensions.DependencyInjection;
using RabbitRelay.RabbitMQ.Topology;

namespace RabbitRelay.RabbitMQ.Internal;

internal sealed class DefaultQueueNameResolver : IQueueNameResolver
{
    private readonly IServiceProvider _serviceProvider;

    public DefaultQueueNameResolver(IServiceProvider serviceProvider)
    {
        _serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
    }

    public string ResolveQueueName<TMessage>() where TMessage : class
    {
        var typedOptions = _serviceProvider.GetService<TypedQueueOptions<TMessage>>();
        if (!string.IsNullOrWhiteSpace(typedOptions?.Options.QueueName))
        {
            return typedOptions.Options.QueueName;
        }

        return typeof(TMessage).FullName ?? typeof(TMessage).Name;
    }

    public string ResolveExchangeName<TMessage>() where TMessage : class
    {
        var typedOptions = _serviceProvider.GetService<TypedQueueOptions<TMessage>>();
        if (!string.IsNullOrWhiteSpace(typedOptions?.Options.ExchangeName))
        {
            return typedOptions.Options.ExchangeName;
        }

        return ResolveQueueName<TMessage>();
    }
}
