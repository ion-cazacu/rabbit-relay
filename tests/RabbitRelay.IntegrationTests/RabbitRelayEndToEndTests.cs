using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;
using RabbitRelay.Abstractions;
using RabbitRelay.RabbitMQ.Configuration;
using RabbitRelay.RabbitMQ.Extensions;

namespace RabbitRelay.IntegrationTests;

[Collection(RabbitMqTestGroup.Name)]
[Trait("Category", "Integration")]
public sealed class RabbitRelayEndToEndTests
{
    private readonly RabbitMqFixture _fixture;

    public RabbitRelayEndToEndTests(RabbitMqFixture fixture)
    {
        _fixture = fixture;
    }

    public sealed record IntegrationEvent(string Text);

    public sealed class RecordingConsumer : IQueueConsumer<IntegrationEvent>
    {
        public static TaskCompletionSource<(IntegrationEvent Message, MessageContext Context)>? Received { get; set; }

        public Task ConsumeAsync(IntegrationEvent message, MessageContext context, CancellationToken cancellationToken = default)
        {
            Received?.TrySetResult((message, context));
            return Task.CompletedTask;
        }
    }

    public sealed class FanoutConsumerA : IQueueConsumer<IntegrationEvent>
    {
        public static TaskCompletionSource<IntegrationEvent>? Received { get; set; }

        public Task ConsumeAsync(IntegrationEvent message, MessageContext context, CancellationToken cancellationToken = default)
        {
            Received?.TrySetResult(message);
            return Task.CompletedTask;
        }
    }

    public sealed class FanoutConsumerB : IQueueConsumer<IntegrationEvent>
    {
        public static TaskCompletionSource<IntegrationEvent>? Received { get; set; }

        public Task ConsumeAsync(IntegrationEvent message, MessageContext context, CancellationToken cancellationToken = default)
        {
            Received?.TrySetResult(message);
            return Task.CompletedTask;
        }
    }

    public sealed class FailingConsumer : IQueueConsumer<IntegrationEvent>
    {
        public static int Attempts { get; set; }

        public Task ConsumeAsync(IntegrationEvent message, MessageContext context, CancellationToken cancellationToken = default)
        {
            Attempts++;
            throw new InvalidOperationException("Simulated permanent failure");
        }
    }

    [Fact]
    public async Task DirectQueue_PublishesAndConsumesImmutableRecordWithMetadata()
    {
        var queueName = $"direct-{Guid.NewGuid():N}";
        var tcs = new TaskCompletionSource<(IntegrationEvent, MessageContext)>(TaskCreationOptions.RunContinuationsAsynchronously);
        RecordingConsumer.Received = tcs;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddRabbitRelay(options =>
                    {
                        options.HostName = _fixture.HostName;
                        options.Port = _fixture.Port;
                        options.DefaultQueueType = QueueType.Classic;
                    })
                    .AddProducer<IntegrationEvent>(q => q.QueueName = queueName)
                    .AddConsumer<RecordingConsumer, IntegrationEvent>(q => q.QueueName = queueName)
                    .AddHealthCheck();
            })
            .Build();

        await host.StartAsync();

        try
        {
            var healthCheckService = host.Services.GetRequiredService<HealthCheckService>();
            var healthReport = await healthCheckService.CheckHealthAsync();
            Assert.Equal(HealthStatus.Healthy, healthReport.Status);

            await using var scope = host.Services.CreateAsyncScope();
            var producer = scope.ServiceProvider.GetRequiredService<IQueueProducer<IntegrationEvent>>();
            var messageId = Guid.NewGuid();

            await producer.PublishAsync(
                new IntegrationEvent("hello-integration"),
                new PublishOptions
                {
                    MessageId = messageId,
                    CorrelationId = "corr-it-1",
                    TimeToLive = TimeSpan.FromMinutes(1),
                    Headers = new Dictionary<string, string> { ["x-env"] = "ci" }
                });

            var (message, context) = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal("hello-integration", message.Text);
            Assert.Equal(messageId, context.MessageId);
            Assert.Equal("corr-it-1", context.CorrelationId);
            Assert.Equal("ci", context.Headers["x-env"]);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task FanoutExchange_DeliversMessageToMultipleIndependentConsumers()
    {
        var exchangeName = $"fanout-{Guid.NewGuid():N}";
        var tcsA = new TaskCompletionSource<IntegrationEvent>(TaskCreationOptions.RunContinuationsAsynchronously);
        var tcsB = new TaskCompletionSource<IntegrationEvent>(TaskCreationOptions.RunContinuationsAsynchronously);
        FanoutConsumerA.Received = tcsA;
        FanoutConsumerB.Received = tcsB;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddRabbitRelay(options =>
                    {
                        options.HostName = _fixture.HostName;
                        options.Port = _fixture.Port;
                        options.DefaultQueueType = QueueType.Classic;
                    })
                    .AddProducer<IntegrationEvent>(q =>
                    {
                        q.ExchangeName = exchangeName;
                        q.ExchangeType = ExchangeTypeMode.Fanout;
                    })
                    .AddConsumer<FanoutConsumerA, IntegrationEvent>(q =>
                    {
                        q.ExchangeName = exchangeName;
                        q.ExchangeType = ExchangeTypeMode.Fanout;
                        q.QueueName = $"{exchangeName}-a";
                    })
                    .AddConsumer<FanoutConsumerB, IntegrationEvent>(q =>
                    {
                        q.ExchangeName = exchangeName;
                        q.ExchangeType = ExchangeTypeMode.Fanout;
                        q.QueueName = $"{exchangeName}-b";
                    });
            })
            .Build();

        await host.StartAsync();

        try
        {
            await using var scope = host.Services.CreateAsyncScope();
            var producer = scope.ServiceProvider.GetRequiredService<IQueueProducer<IntegrationEvent>>();
            await producer.PublishAsync(new IntegrationEvent("broadcast"));

            var receivedA = await tcsA.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var receivedB = await tcsB.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal("broadcast", receivedA.Text);
            Assert.Equal("broadcast", receivedB.Text);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task FailingConsumer_RetriesAndRoutesMessageToDeadLetterQueue()
    {
        var queueName = $"dlq-{Guid.NewGuid():N}";
        FailingConsumer.Attempts = 0;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddRabbitRelay(options =>
                    {
                        options.HostName = _fixture.HostName;
                        options.Port = _fixture.Port;
                        options.DefaultQueueType = QueueType.Classic;
                        options.EnableDeadLetter = true;
                        options.MaxRetryAttempts = 2;
                        options.RetryDelay = TimeSpan.FromMilliseconds(20);
                    })
                    .AddProducer<IntegrationEvent>(q => q.QueueName = queueName)
                    .AddConsumer<FailingConsumer, IntegrationEvent>(q => q.QueueName = queueName);
            })
            .Build();

        await host.StartAsync();

        try
        {
            await using var scope = host.Services.CreateAsyncScope();
            var producer = scope.ServiceProvider.GetRequiredService<IQueueProducer<IntegrationEvent>>();
            await producer.PublishAsync(new IntegrationEvent("poison"));

            var factory = new ConnectionFactory
            {
                HostName = _fixture.HostName,
                Port = _fixture.Port,
                UserName = "guest",
                Password = "guest"
            };

            await using var connection = await factory.CreateConnectionAsync();
            await using var channel = await connection.CreateChannelAsync();

            var dlqName = $"{queueName}-deadLetter";
            BasicGetResult? result = null;
            var deadline = DateTime.UtcNow.AddSeconds(10);

            while (DateTime.UtcNow < deadline && result is null)
            {
                result = await channel.BasicGetAsync(dlqName, autoAck: true);
                if (result is null)
                {
                    await Task.Delay(50);
                }
            }

            Assert.NotNull(result);
            Assert.Equal(3, FailingConsumer.Attempts);
        }
        finally
        {
            await host.StopAsync();
        }
    }
}
