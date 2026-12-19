using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitRelay.RabbitMQ.Configuration;
using RabbitRelay.RabbitMQ.Constants;
using RabbitRelay.RabbitMQ.Internal;
using RabbitRelay.RabbitMQ.Topology;
using RabbitRelay.UnitTests.TestDoubles;

namespace RabbitRelay.UnitTests.Infrastructure;

public sealed class QueueConsumerHandlerTests
{
    private readonly Mock<IChannel> _consumingChannel = new();
    private readonly Mock<IChannel> _producingChannel = new();
    private readonly Mock<IQueueChannelProvider<SampleMessage>> _queueChannelProvider = new();
    private readonly Mock<IQueueNameResolver> _nameResolver = new();
    private readonly SampleConsumer _consumer = new();
    private readonly JsonMessageSerializer _serializer = new();

    public QueueConsumerHandlerTests()
    {
        _consumingChannel.SetupGet(c => c.IsOpen).Returns(true);
        _consumingChannel.SetupGet(c => c.IsClosed).Returns(false);

        _producingChannel.SetupGet(c => c.IsOpen).Returns(true);
        _producingChannel.SetupGet(c => c.IsClosed).Returns(false);

        _queueChannelProvider.Setup(p => p.GetChannelForOptionsAsync(
                It.IsAny<string>(),
                It.IsAny<string?>(),
                It.IsAny<QueueOptions>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(_consumingChannel.Object);
        _nameResolver.Setup(r => r.ResolveExchangeName<SampleMessage>()).Returns("sample-exchange");
        _nameResolver.Setup(r => r.ResolveQueueName<SampleMessage>()).Returns("sample-queue");
    }

    [Fact]
    public async Task RegisterAndCancel_AppliesPrefetchQosConsumesWithoutAutoAckAndCancelsByTag()
    {
        _consumingChannel.Setup(c => c.BasicConsumeAsync(
                "sample-queue",
                false,
                It.IsAny<string>(),
                It.IsAny<bool>(),
                It.IsAny<bool>(),
                It.IsAny<IDictionary<string, object?>>(),
                It.IsAny<IAsyncBasicConsumer>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync("tag-123");

        await using var sut = CreateSut(new RabbitRelayOptions { PrefetchCount = 25 });

        await sut.RegisterQueueConsumerAsync();
        await sut.CancelQueueConsumerAsync();

        _consumingChannel.Verify(c => c.BasicQosAsync(0, 25, false, It.IsAny<CancellationToken>()), Times.Once);
        _consumingChannel.Verify(c => c.BasicConsumeAsync(
            "sample-queue",
            false,
            It.IsAny<string>(),
            It.IsAny<bool>(),
            It.IsAny<bool>(),
            It.IsAny<IDictionary<string, object?>>(),
            It.IsAny<IAsyncBasicConsumer>(),
            It.IsAny<CancellationToken>()), Times.Once);
        _consumingChannel.Verify(c => c.BasicCancelAsync("tag-123", false, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task ProcessDeliveryAsync_LazyTransactions_DoesNotStartTransactionWhenNothingPublished()
    {
        var messageId = Guid.NewGuid();
        var message = new SampleMessage("read-only");
        var eventArgs = CreateDeliverArgs(deliveryTag: 7, _serializer.Serialize(message), messageId, "corr-1");

        await using var sut = CreateSut(new RabbitRelayOptions { EnableTransactions = true, MaxRetryAttempts = 0 });

        await sut.ProcessDeliveryAsync(_consumingChannel.Object, eventArgs);

        Assert.Single(_consumer.ReceivedMessages);
        Assert.Equal(messageId, _consumer.ReceivedMessages[0].Context.MessageId);
        Assert.Equal("corr-1", _consumer.ReceivedMessages[0].Context.CorrelationId);
        _producingChannel.Verify(c => c.TxSelectAsync(It.IsAny<CancellationToken>()), Times.Never);
        _producingChannel.Verify(c => c.TxCommitAsync(It.IsAny<CancellationToken>()), Times.Never);
        _consumingChannel.Verify(c => c.BasicAckAsync(7, false, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task ProcessDeliveryAsync_LazyTransactions_SelectsAndCommitsWhenConsumerPublishes()
    {
        var message = new SampleMessage("publish-and-commit");
        var eventArgs = CreateDeliverArgs(deliveryTag: 8, _serializer.Serialize(message));
        var txContext = new TransactionalChannelContext();

        _consumer.Handler = (_, _) => txContext.EnsureTransactionStartedAsync(_producingChannel.Object, CancellationToken.None);

        await using var sut = CreateSut(
            new RabbitRelayOptions { EnableTransactions = true, MaxRetryAttempts = 0 },
            txContext);

        await sut.ProcessDeliveryAsync(_consumingChannel.Object, eventArgs);

        _producingChannel.Verify(c => c.TxSelectAsync(It.IsAny<CancellationToken>()), Times.Once);
        _producingChannel.Verify(c => c.TxCommitAsync(It.IsAny<CancellationToken>()), Times.Once);
        _producingChannel.Verify(c => c.TxRollbackAsync(It.IsAny<CancellationToken>()), Times.Never);
        _consumingChannel.Verify(c => c.BasicAckAsync(8, false, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task ProcessDeliveryAsync_LazyTransactions_RollsBackWhenConsumerFailsAfterPublish()
    {
        var message = new SampleMessage("publish-and-fail");
        var eventArgs = CreateDeliverArgs(deliveryTag: 9, _serializer.Serialize(message));
        var txContext = new TransactionalChannelContext();

        _consumer.Handler = async (_, _) =>
        {
            await txContext.EnsureTransactionStartedAsync(_producingChannel.Object, CancellationToken.None);
            throw new InvalidOperationException("downstream failure");
        };

        await using var sut = CreateSut(
            new RabbitRelayOptions { EnableTransactions = true, MaxRetryAttempts = 0 },
            txContext);

        await sut.ProcessDeliveryAsync(_consumingChannel.Object, eventArgs);

        _producingChannel.Verify(c => c.TxSelectAsync(It.IsAny<CancellationToken>()), Times.Once);
        _producingChannel.Verify(c => c.TxCommitAsync(It.IsAny<CancellationToken>()), Times.Never);
        _producingChannel.Verify(c => c.TxRollbackAsync(It.IsAny<CancellationToken>()), Times.Once);
        _consumingChannel.Verify(c => c.BasicRejectAsync(9, false, It.IsAny<CancellationToken>()), Times.Once);
        _consumingChannel.Verify(c => c.BasicAckAsync(It.IsAny<ulong>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task ProcessDeliveryAsync_RetriesTransientFailureAndSucceeds()
    {
        var message = new SampleMessage("flaky");
        var eventArgs = CreateDeliverArgs(deliveryTag: 10, _serializer.Serialize(message));
        var attemptsSeen = new List<int>();

        _consumer.Handler = (_, ctx) =>
        {
            attemptsSeen.Add(ctx.RetryAttempt);
            if (ctx.RetryAttempt < 2)
            {
                throw new InvalidOperationException("transient error");
            }

            return Task.CompletedTask;
        };

        await using var sut = CreateSut(new RabbitRelayOptions
        {
            MaxRetryAttempts = 3,
            RetryDelay = TimeSpan.Zero
        });

        await sut.ProcessDeliveryAsync(_consumingChannel.Object, eventArgs);

        Assert.Equal([0, 1, 2], attemptsSeen);
        _consumingChannel.Verify(c => c.BasicAckAsync(10, false, It.IsAny<CancellationToken>()), Times.Once);
        _consumingChannel.Verify(c => c.BasicRejectAsync(It.IsAny<ulong>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task ProcessDeliveryAsync_WhenRetriesExhausted_RejectsToDeadLetterQueue()
    {
        var message = new SampleMessage("poison");
        var eventArgs = CreateDeliverArgs(deliveryTag: 11, _serializer.Serialize(message));

        _consumer.Handler = (_, _) => throw new InvalidOperationException("permanent error");

        await using var sut = CreateSut(new RabbitRelayOptions
        {
            MaxRetryAttempts = 2,
            RetryDelay = TimeSpan.Zero
        });

        await sut.ProcessDeliveryAsync(_consumingChannel.Object, eventArgs);

        Assert.Equal(3, _consumer.InvocationCount);
        _consumingChannel.Verify(c => c.BasicRejectAsync(11, false, It.IsAny<CancellationToken>()), Times.Once);
        _consumingChannel.Verify(c => c.BasicAckAsync(It.IsAny<ulong>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task ProcessDeliveryAsync_WhenPayloadIsEmpty_RejectsImmediatelyWithoutRetrying()
    {
        var eventArgs = CreateDeliverArgs(deliveryTag: 12, ReadOnlyMemory<byte>.Empty);

        await using var sut = CreateSut(new RabbitRelayOptions { MaxRetryAttempts = 3, RetryDelay = TimeSpan.Zero });

        await sut.ProcessDeliveryAsync(_consumingChannel.Object, eventArgs);

        Assert.Equal(0, _consumer.InvocationCount);
        _consumingChannel.Verify(c => c.BasicRejectAsync(12, false, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task ProcessDeliveryAsync_ExtractsHeadersIntoMessageContext()
    {
        var message = new SampleMessage("headers");
        var props = new BasicProperties
        {
            MessageId = Guid.NewGuid().ToString(),
            Headers = new Dictionary<string, object?>
            {
                ["x-source"] = Encoding.UTF8.GetBytes("billing"),
                [QueueConstants.TraceParentHeader] = Encoding.UTF8.GetBytes("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
            }
        };

        var eventArgs = new BasicDeliverEventArgs(
            consumerTag: "tag-1",
            deliveryTag: 14,
            redelivered: true,
            exchange: "sample-exchange",
            routingKey: "sample-queue",
            properties: props,
            body: _serializer.Serialize(message));

        await using var sut = CreateSut(new RabbitRelayOptions { MaxRetryAttempts = 0 });

        await sut.ProcessDeliveryAsync(_consumingChannel.Object, eventArgs);

        Assert.Single(_consumer.ReceivedMessages);
        var context = _consumer.ReceivedMessages[0].Context;
        Assert.True(context.Redelivered);
        Assert.Equal("billing", context.Headers["x-source"]);
    }

    [Fact]
    public async Task ProcessDeliveryAsync_WhenChannelClosesDuringProcessing_RollsBackAndDoesNotAck()
    {
        _consumingChannel.SetupGet(c => c.IsClosed).Returns(true);
        _consumingChannel.SetupGet(c => c.IsOpen).Returns(false);

        var message = new SampleMessage("closed");
        var eventArgs = CreateDeliverArgs(deliveryTag: 15, _serializer.Serialize(message));
        var txContext = new TransactionalChannelContext();

        _consumer.Handler = (_, _) => txContext.EnsureTransactionStartedAsync(_producingChannel.Object, CancellationToken.None);

        await using var sut = CreateSut(
            new RabbitRelayOptions { EnableTransactions = true, MaxRetryAttempts = 0 },
            txContext);

        await sut.ProcessDeliveryAsync(_consumingChannel.Object, eventArgs);

        _producingChannel.Verify(c => c.TxCommitAsync(It.IsAny<CancellationToken>()), Times.Never);
        _producingChannel.Verify(c => c.TxRollbackAsync(It.IsAny<CancellationToken>()), Times.Once);
        _consumingChannel.Verify(c => c.BasicAckAsync(It.IsAny<ulong>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    private QueueConsumerHandler<SampleConsumer, SampleMessage> CreateSut(
        RabbitRelayOptions options,
        ITransactionalChannelContext? txContext = null)
    {
        var services = new ServiceCollection();
        services.AddScoped<IQueueChannelProvider<SampleMessage>>(_ => _queueChannelProvider.Object);
        services.AddScoped(_ => _consumer);
        if (txContext is not null)
        {
            services.AddScoped(_ => txContext);
        }

        var provider = services.BuildServiceProvider();
        var scopeFactory = provider.GetRequiredService<IServiceScopeFactory>();

        return new QueueConsumerHandler<SampleConsumer, SampleMessage>(
            NullLogger<QueueConsumerHandler<SampleConsumer, SampleMessage>>.Instance,
            scopeFactory,
            _serializer,
            _nameResolver.Object,
            Options.Create(options));
    }

    private static BasicDeliverEventArgs CreateDeliverArgs(
        ulong deliveryTag,
        ReadOnlyMemory<byte> body,
        Guid? messageId = null,
        string? correlationId = null)
    {
        return new BasicDeliverEventArgs(
            consumerTag: "tag-1",
            deliveryTag: deliveryTag,
            redelivered: false,
            exchange: "sample-exchange",
            routingKey: "sample-queue",
            properties: new BasicProperties
            {
                MessageId = (messageId ?? Guid.NewGuid()).ToString(),
                CorrelationId = correlationId
            },
            body: body);
    }
}
