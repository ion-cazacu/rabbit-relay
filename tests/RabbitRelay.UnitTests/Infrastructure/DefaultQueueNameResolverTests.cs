using Microsoft.Extensions.DependencyInjection;
using RabbitRelay.RabbitMQ.Configuration;
using RabbitRelay.RabbitMQ.Internal;
using RabbitRelay.UnitTests.TestDoubles;

namespace RabbitRelay.UnitTests.Infrastructure;

public sealed class DefaultQueueNameResolverTests
{
    [Fact]
    public void ResolveQueueName_WithoutOverride_ReturnsFullTypeName()
    {
        var services = new ServiceCollection().BuildServiceProvider();
        var sut = new DefaultQueueNameResolver(services);

        var queueName = sut.ResolveQueueName<SampleMessage>();

        Assert.Equal(typeof(SampleMessage).FullName, queueName);
    }

    [Fact]
    public void ResolveQueueName_WithOverride_ReturnsConfiguredQueueName()
    {
        var services = new ServiceCollection()
            .AddSingleton(new TypedQueueOptions<SampleMessage>(new QueueOptions { QueueName = "custom-sample-queue" }))
            .BuildServiceProvider();
        var sut = new DefaultQueueNameResolver(services);

        var queueName = sut.ResolveQueueName<SampleMessage>();

        Assert.Equal("custom-sample-queue", queueName);
    }

    [Fact]
    public void ResolveExchangeName_WithOverride_ReturnsConfiguredExchangeName()
    {
        var services = new ServiceCollection()
            .AddSingleton(new TypedQueueOptions<SampleMessage>(new QueueOptions
            {
                ExchangeName = "events.exchange",
                QueueName = "events.queue"
            }))
            .BuildServiceProvider();
        var sut = new DefaultQueueNameResolver(services);

        Assert.Equal("events.exchange", sut.ResolveExchangeName<SampleMessage>());
        Assert.Equal("events.queue", sut.ResolveQueueName<SampleMessage>());
    }

    [Fact]
    public void ResolveExchangeName_WithoutOverride_MatchesQueueName()
    {
        var services = new ServiceCollection()
            .AddSingleton(new TypedQueueOptions<SampleMessage>(new QueueOptions { QueueName = "orders" }))
            .BuildServiceProvider();
        var sut = new DefaultQueueNameResolver(services);

        Assert.Equal("orders", sut.ResolveExchangeName<SampleMessage>());
    }
}
