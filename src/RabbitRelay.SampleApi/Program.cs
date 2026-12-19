using RabbitRelay.RabbitMQ.Configuration;
using RabbitRelay.RabbitMQ.Extensions;
using RabbitRelay.SampleApi.Consumers;
using RabbitRelay.SampleApi.Models;

var builder = WebApplication.CreateBuilder(args);

builder.Services
    .AddRabbitRelay(builder.Configuration.GetSection(RabbitRelayOptions.SectionName))
    .AddProducer<NotificationMessage>()
    .AddConsumer<NotificationMessageConsumer, NotificationMessage>()
    .AddHealthCheck();

builder.Services.AddControllers();

var app = builder.Build();

app.UseHttpsRedirection();
app.MapHealthChecks("/health");
app.MapControllers();

app.Run();
