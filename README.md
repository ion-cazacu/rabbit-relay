# RabbitRelay

A lightweight, production-ready RabbitMQ messaging library for **.NET 8 & .NET 9** built with Clean Architecture principles. Drop it into any ASP.NET Core Web API, Worker Service, or Generic Host application to publish and consume pure, immutable message contracts — zero marker interfaces required.

## Features

- **Pure Clean Architecture contracts** — `RabbitRelay.Abstractions` has zero external dependencies and requires no marker interface on your messages. Publish any class or immutable `record`; transport metadata (`MessageId`, `CorrelationId`, `TimeToLive`, `RoutingKey`, `Headers`) lives in `PublishOptions` and `MessageContext`.
- **Multi-targeted & NuGet-ready** — both library packages target `net8.0;net9.0` with XML documentation, symbols (`.snupkg`), and centralized package metadata.
- **Direct, Topic, and Fanout exchanges** — point-to-point queues, wildcard topic routing, and multi-subscriber fanout pub-sub out of the box.
- **Multiple independent consumers per message** — each consumer type can bind its own queue and options for the same message type.
- **Resilient by default** — AMQP QoS prefetch (`PrefetchCount`), in-process retry with exponential backoff (`MaxRetryAttempts` / `RetryDelay`), automatic **Quorum** or **Classic** queue declaration, and dead-letter queue routing.
- **Lazy AMQP transactions** — disabled by default for high throughput; when `EnableTransactions = true`, `TxSelect` is started only if a consumer actually publishes a message inside its scope.
- **Standard .NET Options pipeline** — binds via `IOptions<RabbitRelayOptions>` with `ValidateOnStart()`.
- **Built-in observability & health checks** — native `ActivitySource` (`"RabbitRelay"`) with W3C `traceparent` header propagation for OpenTelemetry, plus `AddHealthCheck()` / `AddRabbitRelay()` for ASP.NET Core health checks.
- **Extensible** — swap `IMessageSerializer` or `IQueueNameResolver` in one line.
- **Collision-safe default naming** — defaults to `typeof(TMessage).FullName` (overridable via `QueueOptions`).

## Architecture

```mermaid
flowchart LR
    SampleApi["RabbitRelay.SampleApi<br/>(Presentation / Host)"] --> Abstractions["RabbitRelay.Abstractions<br/>(Zero-dep Contracts | net8.0;net9.0)"]
    SampleApi --> Infrastructure["RabbitRelay.RabbitMQ<br/>(RabbitMQ.Client + Health + OTel | net8.0;net9.0)"]
    Infrastructure --> Abstractions
    UnitTests["RabbitRelay.UnitTests<br/>(xUnit + Moq)"] --> Abstractions
    UnitTests --> Infrastructure
    UnitTests --> SampleApi
    IntegrationTests["RabbitRelay.IntegrationTests<br/>(Testcontainers.RabbitMq)"] --> Abstractions
    IntegrationTests --> Infrastructure
```

```
.
├── src/
│   ├── RabbitRelay.Abstractions/      # IQueueProducer<T>, IQueueConsumer<T>, PublishOptions, MessageContext
│   ├── RabbitRelay.RabbitMQ/          # Options, validator, exchanges/DLQ, retries, lazy tx, health check, OTel
│   └── RabbitRelay.SampleApi/         # Reference ASP.NET Core Web API with /health endpoint
├── tests/
│   ├── RabbitRelay.UnitTests/         # Fast unit tests organized by architectural layer
│   └── RabbitRelay.IntegrationTests/  # End-to-end RabbitMQ 4 tests via Testcontainers
├── docker-compose.yml                 # Local RabbitMQ 4 broker with management UI
├── Directory.Build.props              # Shared analyzer & NuGet packaging metadata
└── RabbitRelay.sln
```

## Quick Start

### 1. Start RabbitMQ locally

```bash
docker compose up -d
```

The management UI is available at `http://localhost:15672` (`guest` / `guest`).

### 2. Run the sample API

```bash
dotnet run --project src/RabbitRelay.SampleApi
```

- Health check: `GET http://localhost:5237/health`
- Enqueue notification:

```bash
curl -X POST http://localhost:5237/api/notifications \
  -H "Content-Type: application/json" \
  -d '{"content": "Hello from RabbitRelay!"}'
```

## Integrating Into Your Solution

### 1. Reference the packages / projects

- **Domain / Application layer**: `RabbitRelay.Abstractions`
- **Composition Root / Infrastructure layer**: `RabbitRelay.RabbitMQ`

### 2. Define a pure message contract

```csharp
public sealed record OrderCreated(string OrderNumber, decimal Total);
```

### 3. Implement a consumer

```csharp
using RabbitRelay.Abstractions;

public sealed class OrderCreatedConsumer(ILogger<OrderCreatedConsumer> logger)
    : IQueueConsumer<OrderCreated>
{
    public Task ConsumeAsync(
        OrderCreated message,
        MessageContext context,
        CancellationToken cancellationToken = default)
    {
        logger.LogInformation(
            "Processing order {OrderNumber} (message {MessageId}, attempt {RetryAttempt})",
            message.OrderNumber,
            context.MessageId,
            context.RetryAttempt);
        return Task.CompletedTask;
    }
}
```

### 4. Register RabbitRelay in `Program.cs`

From `appsettings.json` (with `ValidateOnStart()` and `/health` check):

```csharp
using RabbitRelay.RabbitMQ.Configuration;
using RabbitRelay.RabbitMQ.Extensions;

builder.Services
    .AddRabbitRelay(builder.Configuration.GetSection(RabbitRelayOptions.SectionName))
    .AddProducer<OrderCreated>()
    .AddConsumer<OrderCreatedConsumer, OrderCreated>()
    .AddHealthCheck();
```

#### Fanout / Pub-Sub (multiple consumers for the same event)

```csharp
builder.Services
    .AddRabbitRelay(builder.Configuration.GetSection(RabbitRelayOptions.SectionName))
    .AddProducer<OrderCreated>(q =>
    {
        q.ExchangeName = "orders.created";
        q.ExchangeType = ExchangeTypeMode.Fanout;
    })
    .AddConsumer<EmailNotificationConsumer, OrderCreated>(q =>
    {
        q.ExchangeName = "orders.created";
        q.ExchangeType = ExchangeTypeMode.Fanout;
        q.QueueName = "orders.created.email";
    })
    .AddConsumer<AnalyticsConsumer, OrderCreated>(q =>
    {
        q.ExchangeName = "orders.created";
        q.ExchangeType = ExchangeTypeMode.Fanout;
        q.QueueName = "orders.created.analytics";
    });
```

### 5. Publish messages

```csharp
public sealed class OrdersService(IQueueProducer<OrderCreated> producer)
{
    public Task CreateAsync(string orderNumber, decimal total, CancellationToken cancellationToken)
    {
        return producer.PublishAsync(
            new OrderCreated(orderNumber, total),
            new PublishOptions
            {
                CorrelationId = Activity.Current?.Id,
                TimeToLive = TimeSpan.FromMinutes(5),
                Headers = new Dictionary<string, string> { ["x-source"] = "orders-api" }
            },
            cancellationToken);
    }
}
```

### OpenTelemetry Tracing

Register the built-in `ActivitySource` in your OpenTelemetry setup:

```csharp
builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing.AddSource(RabbitRelayDiagnostics.ActivitySourceName));
```

## Configuration Reference

| Option | Default | Description |
| --- | --- | --- |
| `HostName` | `"localhost"` | RabbitMQ broker hostname or IP address. |
| `Port` | `5672` | AMQP port (`1`–`65535`). |
| `VirtualHost` | `"/"` | RabbitMQ virtual host. |
| `UserName` | `"guest"` | Authentication username. |
| `Password` | `"guest"` | Authentication password. |
| `ConsumerDispatchConcurrency` | `1` | Concurrent message dispatches per consumer channel. |
| `PrefetchCount` | `10` | AMQP QoS prefetch count limiting unacked messages per consumer. |
| `AutomaticRecoveryEnabled` | `true` | Enables RabbitMQ automatic connection/topology recovery. |
| `DefaultExchangeType` | `Direct` | Default exchange mode (`Direct`, `Topic`, or `Fanout`). |
| `DefaultQueueType` | `Quorum` | Default queue type (`Quorum` or `Classic`). |
| `EnableDeadLetter` | `true` | Automatically declares dead-letter exchanges and queues. |
| `DeadLetterSuffix` | `"-deadLetter"` | Suffix appended to queue names for dead-letter topology. |
| `EnableTransactions` | `false` | Enables lazy AMQP transactions (started only when a consumer publishes). |
| `MaxRetryAttempts` | `3` | In-process retry attempts before dead-lettering (`0` disables retries). |
| `RetryDelay` | `00:00:01` | Initial retry delay with exponential backoff. |
| `DefaultTimeToLive` | `null` | Optional fallback TTL when `PublishOptions.TimeToLive` is unset. |

## Building, Packing & Testing

```bash
# Build all projects (net8.0 & net9.0)
dotnet build RabbitRelay.sln --configuration Release

# Run fast unit tests
dotnet test tests/RabbitRelay.UnitTests/RabbitRelay.UnitTests.csproj --configuration Release --no-build

# Run Testcontainers integration tests (requires Docker)
dotnet test tests/RabbitRelay.IntegrationTests/RabbitRelay.IntegrationTests.csproj --configuration Release

# Pack NuGet packages (.nupkg + .snupkg)
dotnet pack src/RabbitRelay.Abstractions/RabbitRelay.Abstractions.csproj --configuration Release --no-build --output artifacts/packages
dotnet pack src/RabbitRelay.RabbitMQ/RabbitRelay.RabbitMQ.csproj --configuration Release --no-build --output artifacts/packages
```

## License

Licensed under the [MIT License](LICENSE).
