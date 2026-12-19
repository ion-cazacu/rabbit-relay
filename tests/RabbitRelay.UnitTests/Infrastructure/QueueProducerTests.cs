using System.Diagnostics;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using RabbitMQ.Client;
using RabbitRelay.Abstractions;
using RabbitRelay.RabbitMQ.Configuration;
using RabbitRelay.RabbitMQ.Constants;
using RabbitRelay.RabbitMQ.Diagnostics;
using RabbitRelay.RabbitMQ.Internal;
using RabbitRelay.RabbitMQ.Serialization;
using RabbitRelay.RabbitMQ.Topology;
using RabbitRelay.UnitTests.TestDoubles;

namespace RabbitRelay.UnitTests.Infrastructure;

public sealed class QueueProducerTests
{
    private readonly Mock<IChannel> _channel = new();
    private readonly Mock<IQueueChannelProvider<SampleMessage>> _channelProvider = new();
    private readonly Mock<IMessageSerializer> _serializer = new();
    private readonly Mock<IQueueNameResolver> _nameResolver = new();

    public QueueProducerTests()
    {
        _channelProvider.Setup(p => p.GetChannelAsync(It.IsAny<CancellationToken>()))
            .ReturnsAsync(_channel.Object);
        _nameResolver.Setup(r => r.ResolveExchangeName<SampleMessage>())
            .Returns("sample-exchange");
        _nameResolver.Setup(r => r.ResolveQueueName<SampleMessage>())
            .Returns("sample-queue");
        _serializer.Setup(s => s.Serialize(It.IsAny<SampleMessage>()))
            .Returns([1, 2, 3]);
    }

    [Fact]
    public async Task PublishAsync_PublishesMetadataHeadersAndTotalMillisecondsExpiration()
    {
        var sut = CreateSut();
        var messageId = Guid.NewGuid();
        var message = new SampleMessage("hello");
        var publishOptions = new PublishOptions
        {
            MessageId = messageId,
            CorrelationId = "corr-123",
            TimeToLive = TimeSpan.FromMinutes(2),
            RoutingKey = "custom.key",
            Headers = new Dictionary<string, string> { ["x-tenant"] = "acme" }
        };

        BasicProperties? capturedProperties = null;
        string? capturedRoutingKey = null;
        _channel.Setup(c => c.BasicPublishAsync(
                "sample-exchange",
                It.IsAny<string>(),
                false,
                It.IsAny<BasicProperties>(),
                It.IsAny<ReadOnlyMemory<byte>>(),
                It.IsAny<CancellationToken>()))
            .Callback<string, string, bool, BasicProperties, ReadOnlyMemory<byte>, CancellationToken>(
                (_, rk, _, props, _, _) =>
                {
                    capturedRoutingKey = rk;
                    capturedProperties = props;
                })
            .Returns(ValueTask.CompletedTask);

        await sut.PublishAsync(message, publishOptions);

        Assert.Equal("custom.key", capturedRoutingKey);
        Assert.NotNull(capturedProperties);
        Assert.True(capturedProperties.Persistent);
        Assert.Equal("120000", capturedProperties.Expiration);
        Assert.Equal("corr-123", capturedProperties.CorrelationId);
        Assert.Equal(QueueConstants.JsonContentType, capturedProperties.ContentType);
        Assert.Equal(messageId.ToString(), capturedProperties.MessageId);
        Assert.NotNull(capturedProperties.Headers);
        Assert.Equal("acme", Encoding.UTF8.GetString((byte[])capturedProperties.Headers["x-tenant"]!));
    }

    [Fact]
    public async Task PublishAsync_UsesDefaultTimeToLiveWhenOptionTtlIsNull()
    {
        var sut = CreateSut(new RabbitRelayOptions { DefaultTimeToLive = TimeSpan.FromSeconds(45) });
        BasicProperties? capturedProperties = null;

        _channel.Setup(c => c.BasicPublishAsync(
                It.IsAny<string>(),
                It.IsAny<string>(),
                false,
                It.IsAny<BasicProperties>(),
                It.IsAny<ReadOnlyMemory<byte>>(),
                It.IsAny<CancellationToken>()))
            .Callback<string, string, bool, BasicProperties, ReadOnlyMemory<byte>, CancellationToken>(
                (_, _, _, props, _, _) => capturedProperties = props)
            .Returns(ValueTask.CompletedTask);

        await sut.PublishAsync(new SampleMessage("hello"));

        Assert.NotNull(capturedProperties);
        Assert.Equal("45000", capturedProperties.Expiration);
    }

    [Fact]
    public async Task PublishAsync_WithActiveActivityListener_InjectsTraceParentHeader()
    {
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == RabbitRelayDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded
        };
        ActivitySource.AddActivityListener(listener);

        var sut = CreateSut();
        BasicProperties? capturedProperties = null;

        _channel.Setup(c => c.BasicPublishAsync(
                It.IsAny<string>(),
                It.IsAny<string>(),
                false,
                It.IsAny<BasicProperties>(),
                It.IsAny<ReadOnlyMemory<byte>>(),
                It.IsAny<CancellationToken>()))
            .Callback<string, string, bool, BasicProperties, ReadOnlyMemory<byte>, CancellationToken>(
                (_, _, _, props, _, _) => capturedProperties = props)
            .Returns(ValueTask.CompletedTask);

        await sut.PublishAsync(new SampleMessage("traced"));

        Assert.NotNull(capturedProperties?.Headers);
        Assert.True(capturedProperties.Headers.ContainsKey(QueueConstants.TraceParentHeader));
    }

    [Fact]
    public async Task PublishAsync_StartsLazyTransactionWhenEnabledInContext()
    {
        var txContext = new Mock<ITransactionalChannelContext>();
        var sut = CreateSut(transactionalContext: txContext.Object);

        await sut.PublishAsync(new SampleMessage("tx-msg"));

        txContext.Verify(t => t.EnsureTransactionStartedAsync(_channel.Object, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task PublishAsync_WithNullMessage_ThrowsArgumentNullException()
    {
        var sut = CreateSut();

        await Assert.ThrowsAsync<ArgumentNullException>(() => sut.PublishAsync(null!));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-10)]
    public async Task PublishAsync_WithNonPositiveTimeToLive_ThrowsArgumentOutOfRangeException(int seconds)
    {
        var sut = CreateSut();
        var options = new PublishOptions { TimeToLive = TimeSpan.FromSeconds(seconds) };

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            sut.PublishAsync(new SampleMessage("bad"), options));
    }

    [Fact]
    public async Task PublishAsync_WhenBrokerThrows_WrapsExceptionWithInnerException()
    {
        var sut = CreateSut();
        var inner = new IOException("connection lost");
        _channel.Setup(c => c.BasicPublishAsync(
                It.IsAny<string>(),
                It.IsAny<string>(),
                false,
                It.IsAny<BasicProperties>(),
                It.IsAny<ReadOnlyMemory<byte>>(),
                It.IsAny<CancellationToken>()))
            .ThrowsAsync(inner);

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(
            () => sut.PublishAsync(new SampleMessage("fail")));

        Assert.Same(inner, ex.InnerException);
    }

    private QueueProducer<SampleMessage> CreateSut(
        RabbitRelayOptions? options = null,
        ITransactionalChannelContext? transactionalContext = null)
    {
        return new QueueProducer<SampleMessage>(
            NullLogger<QueueProducer<SampleMessage>>.Instance,
            _channelProvider.Object,
            _serializer.Object,
            _nameResolver.Object,
            Options.Create(options ?? new RabbitRelayOptions()),
            transactionalContext: transactionalContext);
    }
}
