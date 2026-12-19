using RabbitRelay.RabbitMQ.Constants;

namespace RabbitRelay.RabbitMQ.Configuration;

/// <summary>
/// Connection and default queueing options for RabbitRelay.
/// </summary>
public sealed class RabbitRelayOptions
{
    /// <summary>
    /// Default configuration section name used when binding from <c>appsettings.json</c>.
    /// </summary>
    public const string SectionName = "RabbitRelay";

    /// <summary>
    /// Hostname or IP address of the RabbitMQ broker.
    /// </summary>
    public string HostName { get; set; } = "localhost";

    /// <summary>
    /// AMQP port of the RabbitMQ broker.
    /// </summary>
    public int Port { get; set; } = QueueConstants.DefaultPort;

    /// <summary>
    /// Virtual host to connect to on the RabbitMQ broker.
    /// </summary>
    public string VirtualHost { get; set; } = "/";

    /// <summary>
    /// Username used to authenticate with the RabbitMQ broker.
    /// </summary>
    public string UserName { get; set; } = "guest";

    /// <summary>
    /// Password used to authenticate with the RabbitMQ broker.
    /// </summary>
    public string Password { get; set; } = "guest";

    /// <summary>
    /// Number of concurrent message dispatches per consumer channel.
    /// </summary>
    public ushort ConsumerDispatchConcurrency { get; set; } = 1;

    /// <summary>
    /// Default AMQP QoS prefetch count limiting unacknowledged messages pushed to each consumer.
    /// </summary>
    public ushort PrefetchCount { get; set; } = 10;

    /// <summary>
    /// Enables automatic connection and topology recovery on network failures.
    /// </summary>
    public bool AutomaticRecoveryEnabled { get; set; } = true;

    /// <summary>
    /// Default exchange pattern used when declaring exchanges without a per-queue override.
    /// </summary>
    public ExchangeTypeMode DefaultExchangeType { get; set; } = ExchangeTypeMode.Direct;

    /// <summary>
    /// Default queue type used when declaring queues without a per-queue override.
    /// </summary>
    public QueueType DefaultQueueType { get; set; } = QueueType.Quorum;

    /// <summary>
    /// Whether dead-letter exchanges and queues are automatically declared by default.
    /// </summary>
    public bool EnableDeadLetter { get; set; } = true;

    /// <summary>
    /// Suffix appended to a queue name to derive its dead-letter exchange and queue name.
    /// </summary>
    public string DeadLetterSuffix { get; set; } = QueueConstants.DefaultDeadLetterSuffix;

    /// <summary>
    /// Enables lazy AMQP transactions around consumer processing: a transaction is started
    /// only if the consumer actually publishes a message within its scope.
    /// Defaults to <see langword="false"/> for higher throughput.
    /// </summary>
    public bool EnableTransactions { get; set; }

    /// <summary>
    /// Maximum number of in-process retry attempts before rejecting a failed message to the dead-letter queue.
    /// Set to <c>0</c> to disable retries.
    /// </summary>
    public int MaxRetryAttempts { get; set; } = 3;

    /// <summary>
    /// Initial delay before the first retry attempt. Subsequent retries use exponential backoff.
    /// </summary>
    public TimeSpan RetryDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Optional default TTL applied when a published message leaves <c>TimeToLive</c> unset.
    /// </summary>
    public TimeSpan? DefaultTimeToLive { get; set; }

    /// <summary>
    /// Validates the current configuration values and throws <see cref="ArgumentException"/>
    /// or <see cref="ArgumentOutOfRangeException"/> if any setting is invalid.
    /// </summary>
    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(HostName))
        {
            throw new ArgumentException("RabbitRelay HostName must not be empty.", nameof(HostName));
        }

        if (Port is <= 0 or > 65535)
        {
            throw new ArgumentOutOfRangeException(nameof(Port), Port, "RabbitRelay Port must be between 1 and 65535.");
        }

        if (string.IsNullOrWhiteSpace(VirtualHost))
        {
            throw new ArgumentException("RabbitRelay VirtualHost must not be empty.", nameof(VirtualHost));
        }

        if (string.IsNullOrWhiteSpace(UserName))
        {
            throw new ArgumentException("RabbitRelay UserName must not be empty.", nameof(UserName));
        }

        if (Password is null)
        {
            throw new ArgumentException("RabbitRelay Password must not be null.", nameof(Password));
        }

        if (ConsumerDispatchConcurrency == 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(ConsumerDispatchConcurrency),
                ConsumerDispatchConcurrency,
                "RabbitRelay ConsumerDispatchConcurrency must be at least 1.");
        }

        if (EnableDeadLetter && string.IsNullOrWhiteSpace(DeadLetterSuffix))
        {
            throw new ArgumentException(
                "RabbitRelay DeadLetterSuffix must not be empty when dead-letter queues are enabled.",
                nameof(DeadLetterSuffix));
        }

        if (MaxRetryAttempts < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxRetryAttempts),
                MaxRetryAttempts,
                "RabbitRelay MaxRetryAttempts must be zero or greater.");
        }

        if (RetryDelay < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(RetryDelay),
                RetryDelay,
                "RabbitRelay RetryDelay must not be negative.");
        }

        if (DefaultTimeToLive.HasValue && DefaultTimeToLive.Value <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(DefaultTimeToLive),
                DefaultTimeToLive.Value,
                "RabbitRelay DefaultTimeToLive must be greater than zero when specified.");
        }
    }
}
