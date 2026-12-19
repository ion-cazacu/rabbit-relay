using Microsoft.Extensions.Options;
using Moq;
using RabbitMQ.Client;
using RabbitRelay.RabbitMQ.Configuration;
using RabbitRelay.RabbitMQ.Constants;
using RabbitRelay.RabbitMQ.Internal;
using RabbitRelay.RabbitMQ.Topology;
using RabbitRelay.UnitTests.TestDoubles;

namespace RabbitRelay.UnitTests.Infrastructure;

public sealed class QueueChannelProviderTests
{
    [Fact]
    public async Task GetChannelAsync_DeclaresDirectQuorumQueueAndDeadLetterQueue()
    {
        var channel = new Mock<IChannel>();
        channel.SetupGet(c => c.IsOpen).Returns(true);

        var channelProvider = new Mock<IChannelProvider>();
        channelProvider.Setup(p => p.GetChannelAsync(It.IsAny<CancellationToken>())).ReturnsAsync(channel.Object);

        var nameResolver = new Mock<IQueueNameResolver>();
        nameResolver.Setup(r => r.ResolveExchangeName<SampleMessage>()).Returns("sample-queue");
        nameResolver.Setup(r => r.ResolveQueueName<SampleMessage>()).Returns("sample-queue");

        var sut = new QueueChannelProvider<SampleMessage>(
            channelProvider.Object,
            nameResolver.Object,
            Options.Create(new RabbitRelayOptions { DefaultQueueType = QueueType.Quorum, EnableDeadLetter = true }));

        var result = await sut.GetChannelAsync();

        Assert.Same(channel.Object, result);
        channel.Verify(c => c.ExchangeDeclareAsync(
            "sample-queue-deadLetter", ExchangeType.Direct, true, false,
            It.IsAny<IDictionary<string, object?>>(), false, false, It.IsAny<CancellationToken>()), Times.Once);
        channel.Verify(c => c.QueueDeclareAsync(
            "sample-queue-deadLetter", true, false, false,
            It.Is<IDictionary<string, object?>>(args =>
                Equals(args[QueueConstants.QueueTypeArgument], QueueConstants.QuorumQueueType)),
            false, false, It.IsAny<CancellationToken>()), Times.Once);
        channel.Verify(c => c.QueueBindAsync(
            "sample-queue-deadLetter", "sample-queue-deadLetter", "sample-queue-deadLetter",
            It.IsAny<IDictionary<string, object?>>(), false, It.IsAny<CancellationToken>()), Times.Once);

        channel.Verify(c => c.ExchangeDeclareAsync(
            "sample-queue", ExchangeType.Direct, true, false,
            It.IsAny<IDictionary<string, object?>>(), false, false, It.IsAny<CancellationToken>()), Times.Once);
        channel.Verify(c => c.QueueDeclareAsync(
            "sample-queue", true, false, false,
            It.Is<IDictionary<string, object?>>(args =>
                Equals(args[QueueConstants.QueueTypeArgument], QueueConstants.QuorumQueueType) &&
                Equals(args[QueueConstants.DeadLetterExchangeArgument], "sample-queue-deadLetter") &&
                Equals(args[QueueConstants.DeadLetterRoutingKeyArgument], "sample-queue-deadLetter") &&
                Equals(args[QueueConstants.DeadLetterStrategyArgument], "at-least-once")),
            false, false, It.IsAny<CancellationToken>()), Times.Once);
        channel.Verify(c => c.QueueBindAsync(
            "sample-queue", "sample-queue", "sample-queue",
            It.IsAny<IDictionary<string, object?>>(), false, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task GetChannelForOptionsAsync_FanoutMode_DeclaresFanoutExchangeAndBindsWithEmptyRoutingKey()
    {
        var channel = new Mock<IChannel>();
        channel.SetupGet(c => c.IsOpen).Returns(true);

        var channelProvider = new Mock<IChannelProvider>();
        channelProvider.Setup(p => p.GetChannelAsync(It.IsAny<CancellationToken>())).ReturnsAsync(channel.Object);

        var nameResolver = new Mock<IQueueNameResolver>();
        nameResolver.Setup(r => r.ResolveExchangeName<SampleMessage>()).Returns("events.fanout");
        nameResolver.Setup(r => r.ResolveQueueName<SampleMessage>()).Returns("events.sub");

        var sut = new QueueChannelProvider<SampleMessage>(
            channelProvider.Object,
            nameResolver.Object,
            Options.Create(new RabbitRelayOptions { EnableDeadLetter = false, DefaultQueueType = QueueType.Classic }));

        await sut.GetChannelForOptionsAsync(
            "events.fanout",
            "events.sub",
            new QueueOptions { ExchangeType = ExchangeTypeMode.Fanout });

        channel.Verify(c => c.ExchangeDeclareAsync(
            "events.fanout", ExchangeType.Fanout, true, false,
            It.IsAny<IDictionary<string, object?>>(), false, false, It.IsAny<CancellationToken>()), Times.Once);
        channel.Verify(c => c.QueueBindAsync(
            "events.sub", "events.fanout", string.Empty,
            It.IsAny<IDictionary<string, object?>>(), false, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task GetChannelForOptionsAsync_TopicMode_BindsWithConfiguredPattern()
    {
        var channel = new Mock<IChannel>();
        channel.SetupGet(c => c.IsOpen).Returns(true);

        var channelProvider = new Mock<IChannelProvider>();
        channelProvider.Setup(p => p.GetChannelAsync(It.IsAny<CancellationToken>())).ReturnsAsync(channel.Object);

        var nameResolver = new Mock<IQueueNameResolver>();
        nameResolver.Setup(r => r.ResolveExchangeName<SampleMessage>()).Returns("orders.topic");
        nameResolver.Setup(r => r.ResolveQueueName<SampleMessage>()).Returns("orders.eu");

        var sut = new QueueChannelProvider<SampleMessage>(
            channelProvider.Object,
            nameResolver.Object,
            Options.Create(new RabbitRelayOptions { EnableDeadLetter = false, DefaultQueueType = QueueType.Classic }));

        await sut.GetChannelForOptionsAsync(
            "orders.topic",
            "orders.eu",
            new QueueOptions { ExchangeType = ExchangeTypeMode.Topic, RoutingKey = "orders.eu.*" });

        channel.Verify(c => c.ExchangeDeclareAsync(
            "orders.topic", ExchangeType.Topic, true, false,
            It.IsAny<IDictionary<string, object?>>(), false, false, It.IsAny<CancellationToken>()), Times.Once);
        channel.Verify(c => c.QueueBindAsync(
            "orders.eu", "orders.topic", "orders.eu.*",
            It.IsAny<IDictionary<string, object?>>(), false, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task GetChannelAsync_FanoutProducer_DeclaresExchangeOnly()
    {
        var channel = new Mock<IChannel>();
        channel.SetupGet(c => c.IsOpen).Returns(true);

        var channelProvider = new Mock<IChannelProvider>();
        channelProvider.Setup(p => p.GetChannelAsync(It.IsAny<CancellationToken>())).ReturnsAsync(channel.Object);

        var nameResolver = new Mock<IQueueNameResolver>();
        nameResolver.Setup(r => r.ResolveExchangeName<SampleMessage>()).Returns("broadcast.events");
        nameResolver.Setup(r => r.ResolveQueueName<SampleMessage>()).Returns("broadcast.events");

        var sut = new QueueChannelProvider<SampleMessage>(
            channelProvider.Object,
            nameResolver.Object,
            Options.Create(new RabbitRelayOptions()),
            new TypedQueueOptions<SampleMessage>(new QueueOptions { ExchangeType = ExchangeTypeMode.Fanout }));

        await sut.GetChannelAsync();

        channel.Verify(c => c.ExchangeDeclareAsync(
            "broadcast.events", ExchangeType.Fanout, true, false,
            It.IsAny<IDictionary<string, object?>>(), false, false, It.IsAny<CancellationToken>()), Times.Once);
        channel.Verify(c => c.QueueDeclareAsync(
            It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<bool>(),
            It.IsAny<IDictionary<string, object?>>(), It.IsAny<bool>(), It.IsAny<bool>(),
            It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task GetChannelAsync_CachesTopologyDeclarationForSameOpenChannel()
    {
        var channel = new Mock<IChannel>();
        channel.SetupGet(c => c.IsOpen).Returns(true);

        var channelProvider = new Mock<IChannelProvider>();
        channelProvider.Setup(p => p.GetChannelAsync(It.IsAny<CancellationToken>())).ReturnsAsync(channel.Object);

        var nameResolver = new Mock<IQueueNameResolver>();
        nameResolver.Setup(r => r.ResolveExchangeName<SampleMessage>()).Returns("sample");
        nameResolver.Setup(r => r.ResolveQueueName<SampleMessage>()).Returns("sample");

        var sut = new QueueChannelProvider<SampleMessage>(
            channelProvider.Object,
            nameResolver.Object,
            Options.Create(new RabbitRelayOptions { EnableDeadLetter = false }));

        await sut.GetChannelAsync();
        await sut.GetChannelAsync();

        channel.Verify(c => c.QueueDeclareAsync(
            "sample", It.IsAny<bool>(), It.IsAny<bool>(), It.IsAny<bool>(),
            It.IsAny<IDictionary<string, object?>>(), It.IsAny<bool>(), It.IsAny<bool>(),
            It.IsAny<CancellationToken>()), Times.Once);
    }
}
