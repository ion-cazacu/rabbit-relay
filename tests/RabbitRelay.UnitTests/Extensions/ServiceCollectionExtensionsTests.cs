using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using RabbitRelay.Abstractions;
using RabbitRelay.RabbitMQ.Configuration;
using RabbitRelay.RabbitMQ.Extensions;
using RabbitRelay.RabbitMQ.Internal;
using RabbitRelay.RabbitMQ.Serialization;
using RabbitRelay.RabbitMQ.Topology;
using RabbitRelay.UnitTests.TestDoubles;

namespace RabbitRelay.UnitTests.Extensions;

public sealed class ServiceCollectionExtensionsTests
{
    [Fact]
    public async Task AddRabbitRelay_WithFluentBuilder_RegistersMultipleConsumersAndHealthCheck()
    {
        var services = new ServiceCollection();
        services.AddLogging();

        services.AddRabbitRelay(options =>
            {
                options.HostName = "rabbit.internal";
                options.Port = 5673;
                options.ConsumerDispatchConcurrency = 4;
                options.PrefetchCount = 20;
            })
            .AddProducer<SampleMessage>(q =>
            {
                q.ExchangeName = "samples.exchange";
                q.ExchangeType = ExchangeTypeMode.Fanout;
            })
            .AddConsumer<SampleConsumer, SampleMessage>(q => q.QueueName = "samples.consumer-a")
            .AddConsumer<SecondarySampleConsumer, SampleMessage>(q => q.QueueName = "samples.consumer-b")
            .AddHealthCheck("rabbitmq");

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();

        Assert.NotNull(provider.GetRequiredService<IMessageSerializer>());
        Assert.NotNull(provider.GetRequiredService<IQueueNameResolver>());
        Assert.NotNull(provider.GetRequiredService<IConnectionProvider>());
        Assert.NotNull(provider.GetRequiredService<IOptions<RabbitRelayOptions>>().Value);
        Assert.NotNull(scope.ServiceProvider.GetRequiredService<IQueueProducer<SampleMessage>>());
        Assert.NotNull(scope.ServiceProvider.GetRequiredService<SampleConsumer>());
        Assert.NotNull(scope.ServiceProvider.GetRequiredService<SecondarySampleConsumer>());

        var hostedServices = provider.GetServices<IHostedService>().ToList();
        Assert.Contains(hostedServices, s => s is QueueConsumerRegistrationService<SampleConsumer, SampleMessage>);
        Assert.Contains(hostedServices, s => s is QueueConsumerRegistrationService<SecondarySampleConsumer, SampleMessage>);

        var consumerAOptions = provider.GetRequiredService<ConsumerQueueOptions<SampleConsumer, SampleMessage>>();
        var consumerBOptions = provider.GetRequiredService<ConsumerQueueOptions<SecondarySampleConsumer, SampleMessage>>();
        Assert.Equal("samples.consumer-a", consumerAOptions.Options.QueueName);
        Assert.Equal("samples.consumer-b", consumerBOptions.Options.QueueName);

        var healthOptions = provider.GetRequiredService<IOptions<HealthCheckServiceOptions>>().Value;
        Assert.Contains(healthOptions.Registrations, r => r.Name == "rabbitmq");
    }

    [Fact]
    public async Task AddRabbitRelay_FromConfigurationSection_BindsAllOptions()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["RabbitRelay:HostName"] = "mq.example.com",
                ["RabbitRelay:Port"] = "5679",
                ["RabbitRelay:VirtualHost"] = "/app",
                ["RabbitRelay:UserName"] = "svc",
                ["RabbitRelay:Password"] = "secret",
                ["RabbitRelay:ConsumerDispatchConcurrency"] = "8",
                ["RabbitRelay:PrefetchCount"] = "32",
                ["RabbitRelay:AutomaticRecoveryEnabled"] = "false",
                ["RabbitRelay:DefaultExchangeType"] = "Topic",
                ["RabbitRelay:DefaultQueueType"] = "Classic",
                ["RabbitRelay:EnableDeadLetter"] = "false",
                ["RabbitRelay:DeadLetterSuffix"] = "-dlq",
                ["RabbitRelay:EnableTransactions"] = "true",
                ["RabbitRelay:MaxRetryAttempts"] = "5",
                ["RabbitRelay:RetryDelay"] = "00:00:03",
                ["RabbitRelay:DefaultTimeToLive"] = "00:05:00"
            })
            .Build();

        var services = new ServiceCollection();
        services.AddRabbitRelay(config.GetSection(RabbitRelayOptions.SectionName));

        await using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptions<RabbitRelayOptions>>().Value;

        Assert.Equal("mq.example.com", options.HostName);
        Assert.Equal(5679, options.Port);
        Assert.Equal("/app", options.VirtualHost);
        Assert.Equal("svc", options.UserName);
        Assert.Equal("secret", options.Password);
        Assert.Equal((ushort)8, options.ConsumerDispatchConcurrency);
        Assert.Equal((ushort)32, options.PrefetchCount);
        Assert.False(options.AutomaticRecoveryEnabled);
        Assert.Equal(ExchangeTypeMode.Topic, options.DefaultExchangeType);
        Assert.Equal(QueueType.Classic, options.DefaultQueueType);
        Assert.False(options.EnableDeadLetter);
        Assert.Equal("-dlq", options.DeadLetterSuffix);
        Assert.True(options.EnableTransactions);
        Assert.Equal(5, options.MaxRetryAttempts);
        Assert.Equal(TimeSpan.FromSeconds(3), options.RetryDelay);
        Assert.Equal(TimeSpan.FromMinutes(5), options.DefaultTimeToLive);
    }

    [Fact]
    public async Task AddRabbitRelay_WithInvalidOptions_FailsValidationOnAccess()
    {
        var services = new ServiceCollection();
        services.AddRabbitRelay(options => options.HostName = string.Empty);

        await using var provider = services.BuildServiceProvider();

        Assert.Throws<OptionsValidationException>(() =>
            provider.GetRequiredService<IOptions<RabbitRelayOptions>>().Value);
    }
}
