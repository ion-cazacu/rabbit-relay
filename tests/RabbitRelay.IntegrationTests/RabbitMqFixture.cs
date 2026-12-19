using Testcontainers.RabbitMq;

namespace RabbitRelay.IntegrationTests;

public sealed class RabbitMqFixture : IAsyncLifetime
{
    public RabbitMqContainer Container { get; } = new RabbitMqBuilder()
        .WithImage("rabbitmq:4-management")
        .WithUsername("guest")
        .WithPassword("guest")
        .Build();

    public string HostName => Container.Hostname;
    public int Port => Container.GetMappedPublicPort(5672);

    public Task InitializeAsync() => Container.StartAsync();

    public Task DisposeAsync() => Container.DisposeAsync().AsTask();
}

[CollectionDefinition(Name)]
public sealed class RabbitMqTestGroup : ICollectionFixture<RabbitMqFixture>
{
    public const string Name = "RabbitMq";
}
