using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using RabbitRelay.Abstractions;
using RabbitRelay.RabbitMQ.Configuration;
using RabbitRelay.RabbitMQ.Serialization;
using RabbitRelay.RabbitMQ.Topology;

namespace RabbitRelay.RabbitMQ.Extensions;

/// <summary>
/// Fluent builder for registering RabbitRelay producers, consumers, health checks, and extensibility services.
/// </summary>
public sealed class RabbitRelayBuilder
{
    /// <summary>
    /// Gets the underlying service collection.
    /// </summary>
    public IServiceCollection Services { get; }

    internal RabbitRelayBuilder(IServiceCollection services)
    {
        Services = services ?? throw new ArgumentNullException(nameof(services));
    }

    /// <summary>
    /// Registers a scoped producer for <typeparamref name="TMessage"/>.
    /// </summary>
    public RabbitRelayBuilder AddProducer<TMessage>(Action<QueueOptions>? configureQueue = null)
        where TMessage : class
    {
        Services.AddQueueProducer<TMessage>(configureQueue);
        return this;
    }

    /// <summary>
    /// Registers a scoped consumer and its background hosted registration service for <typeparamref name="TMessage"/>.
    /// </summary>
    public RabbitRelayBuilder AddConsumer<TConsumer, TMessage>(Action<QueueOptions>? configureQueue = null)
        where TConsumer : class, IQueueConsumer<TMessage>
        where TMessage : class
    {
        Services.AddQueueConsumer<TConsumer, TMessage>(configureQueue);
        return this;
    }

    /// <summary>
    /// Registers a RabbitMQ connectivity health check with the application's health checks builder.
    /// </summary>
    public RabbitRelayBuilder AddHealthCheck(
        string name = "rabbitmq",
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null)
    {
        Services.AddHealthChecks().AddRabbitRelay(name, failureStatus, tags);
        return this;
    }

    /// <summary>
    /// Replaces the default <see cref="IMessageSerializer"/> implementation.
    /// </summary>
    public RabbitRelayBuilder UseMessageSerializer<TSerializer>()
        where TSerializer : class, IMessageSerializer
    {
        Services.Replace(ServiceDescriptor.Singleton<IMessageSerializer, TSerializer>());
        return this;
    }

    /// <summary>
    /// Replaces the default <see cref="IQueueNameResolver"/> implementation.
    /// </summary>
    public RabbitRelayBuilder UseQueueNameResolver<TResolver>()
        where TResolver : class, IQueueNameResolver
    {
        Services.Replace(ServiceDescriptor.Singleton<IQueueNameResolver, TResolver>());
        return this;
    }
}
