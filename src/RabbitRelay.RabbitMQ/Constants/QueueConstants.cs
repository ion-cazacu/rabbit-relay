namespace RabbitRelay.RabbitMQ.Constants;

internal static class QueueConstants
{
    public const int DefaultPort = 5672;
    public const string DefaultDeadLetterSuffix = "-deadLetter";
    public const string JsonContentType = "application/json";

    public const string QueueTypeArgument = "x-queue-type";
    public const string DeadLetterExchangeArgument = "x-dead-letter-exchange";
    public const string DeadLetterRoutingKeyArgument = "x-dead-letter-routing-key";
    public const string DeadLetterStrategyArgument = "x-dead-letter-strategy";
    public const string OverflowArgument = "overflow";

    public const string QuorumQueueType = "quorum";
    public const string ClassicQueueType = "classic";

    public const string TraceParentHeader = "traceparent";
    public const string TraceStateHeader = "tracestate";
}
