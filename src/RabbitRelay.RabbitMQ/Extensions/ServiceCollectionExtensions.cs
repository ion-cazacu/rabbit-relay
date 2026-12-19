using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitRelay.Abstractions;
using RabbitRelay.RabbitMQ.Configuration;
using RabbitRelay.RabbitMQ.HealthChecks;
using RabbitRelay.RabbitMQ.Internal;
using RabbitRelay.RabbitMQ.Serialization;
using RabbitRelay.RabbitMQ.Topology;

namespace RabbitRelay.RabbitMQ.Extensions;

/// <summary>
/// Dependency injection registration extensions for RabbitRelay.
/// </summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers RabbitRelay core services using the provided <see cref="RabbitRelayOptions"/> instance.
    /// </summary>
    public static RabbitRelayBuilder AddRabbitRelay(
        this IServiceCollection services,
        RabbitRelayOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        options.Validate();

        return services.AddRabbitRelay(configured => CopyOptions(options, configured));
    }

    /// <summary>
    /// Registers RabbitRelay core services using a configuration delegate wired into the standard
    /// <see cref="IOptions{TOptions}"/> pipeline with <c>ValidateOnStart</c>.
    /// </summary>
    public static RabbitRelayBuilder AddRabbitRelay(
        this IServiceCollection services,
        Action<RabbitRelayOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        services.AddOptions<RabbitRelayOptions>()
            .Configure(configure)
            .ValidateOnStart();

        return RegisterCoreServices(services);
    }

    /// <summary>
    /// Registers RabbitRelay core services by binding from the specified
    /// <see cref="IConfigurationSection"/> (typically <c>configuration.GetSection("RabbitRelay")</c>)
    /// with <c>ValidateOnStart</c>.
    /// </summary>
    public static RabbitRelayBuilder AddRabbitRelay(
        this IServiceCollection services,
        IConfigurationSection configurationSection)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configurationSection);

        services.AddOptions<RabbitRelayOptions>()
            .Bind(configurationSection)
            .ValidateOnStart();

        return RegisterCoreServices(services);
    }

    /// <summary>
    /// Registers a scoped producer for <typeparamref name="TMessage"/>.
    /// </summary>
    public static IServiceCollection AddQueueProducer<TMessage>(
        this IServiceCollection services,
        Action<QueueOptions>? configureQueue = null)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(services);

        if (configureQueue is not null)
        {
            var queueOptions = new QueueOptions();
            configureQueue(queueOptions);
            services.Replace(ServiceDescriptor.Singleton(new TypedQueueOptions<TMessage>(queueOptions)));
        }

        services.TryAddScoped<IQueueProducer<TMessage>, QueueProducer<TMessage>>();
        return services;
    }

    /// <summary>
    /// Registers a scoped consumer and its hosted registration service for <typeparamref name="TMessage"/>.
    /// Multiple distinct consumer types can subscribe to the same <typeparamref name="TMessage"/> with
    /// independent <see cref="QueueOptions"/>.
    /// </summary>
    public static IServiceCollection AddQueueConsumer<TConsumer, TMessage>(
        this IServiceCollection services,
        Action<QueueOptions>? configureQueue = null)
        where TConsumer : class, IQueueConsumer<TMessage>
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(services);

        if (configureQueue is not null)
        {
            var queueOptions = new QueueOptions();
            configureQueue(queueOptions);
            services.Replace(ServiceDescriptor.Singleton(new ConsumerQueueOptions<TConsumer, TMessage>(queueOptions)));
        }

        services.TryAddScoped<TConsumer>();
        services.TryAddScoped<IQueueConsumerHandler<TConsumer, TMessage>, QueueConsumerHandler<TConsumer, TMessage>>();
        services.AddHostedService<QueueConsumerRegistrationService<TConsumer, TMessage>>();
        return services;
    }

    /// <summary>
    /// Adds a health check verifying RabbitMQ broker connectivity via RabbitRelay's shared connection provider.
    /// </summary>
    public static IHealthChecksBuilder AddRabbitRelay(
        this IHealthChecksBuilder builder,
        string name = "rabbitmq",
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        return builder.Add(new HealthCheckRegistration(
            name,
            sp => new RabbitRelayHealthCheck(sp.GetRequiredService<IConnectionProvider>()),
            failureStatus,
            tags));
    }

    private static RabbitRelayBuilder RegisterCoreServices(IServiceCollection services)
    {
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IValidateOptions<RabbitRelayOptions>, RabbitRelayOptionsValidator>());

        services.TryAddSingleton<IMessageSerializer, JsonMessageSerializer>();
        services.TryAddSingleton<IQueueNameResolver, DefaultQueueNameResolver>();

        services.TryAddSingleton(sp =>
        {
            var options = sp.GetRequiredService<IOptions<RabbitRelayOptions>>().Value;
            return new ConnectionFactory
            {
                HostName = options.HostName,
                Port = options.Port,
                VirtualHost = options.VirtualHost,
                UserName = options.UserName,
                Password = options.Password,
                ConsumerDispatchConcurrency = options.ConsumerDispatchConcurrency,
                AutomaticRecoveryEnabled = options.AutomaticRecoveryEnabled
            };
        });

        services.TryAddSingleton<IConnectionProvider, ConnectionProvider>();
        services.TryAddScoped<IChannelProvider, ChannelProvider>();
        services.TryAddScoped<ITransactionalChannelContext, TransactionalChannelContext>();
        services.TryAddScoped(typeof(IQueueChannelProvider<>), typeof(QueueChannelProvider<>));

        return new RabbitRelayBuilder(services);
    }

    private static void CopyOptions(RabbitRelayOptions source, RabbitRelayOptions target)
    {
        target.HostName = source.HostName;
        target.Port = source.Port;
        target.VirtualHost = source.VirtualHost;
        target.UserName = source.UserName;
        target.Password = source.Password;
        target.ConsumerDispatchConcurrency = source.ConsumerDispatchConcurrency;
        target.PrefetchCount = source.PrefetchCount;
        target.AutomaticRecoveryEnabled = source.AutomaticRecoveryEnabled;
        target.DefaultExchangeType = source.DefaultExchangeType;
        target.DefaultQueueType = source.DefaultQueueType;
        target.EnableDeadLetter = source.EnableDeadLetter;
        target.DeadLetterSuffix = source.DeadLetterSuffix;
        target.EnableTransactions = source.EnableTransactions;
        target.MaxRetryAttempts = source.MaxRetryAttempts;
        target.RetryDelay = source.RetryDelay;
        target.DefaultTimeToLive = source.DefaultTimeToLive;
    }
}
