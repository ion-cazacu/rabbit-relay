using RabbitRelay.Abstractions;

namespace RabbitRelay.UnitTests.TestDoubles;

public sealed record SampleMessage(string Payload);

public sealed class SampleConsumer : IQueueConsumer<SampleMessage>
{
    public List<(SampleMessage Message, MessageContext Context)> ReceivedMessages { get; } = [];
    public int InvocationCount { get; private set; }
    public Func<SampleMessage, MessageContext, Task>? Handler { get; set; }

    public async Task ConsumeAsync(
        SampleMessage message,
        MessageContext context,
        CancellationToken cancellationToken = default)
    {
        InvocationCount++;
        if (Handler is not null)
        {
            await Handler(message, context);
        }

        ReceivedMessages.Add((message, context));
    }
}

public sealed class SecondarySampleConsumer : IQueueConsumer<SampleMessage>
{
    public List<(SampleMessage Message, MessageContext Context)> ReceivedMessages { get; } = [];

    public Task ConsumeAsync(
        SampleMessage message,
        MessageContext context,
        CancellationToken cancellationToken = default)
    {
        ReceivedMessages.Add((message, context));
        return Task.CompletedTask;
    }
}
