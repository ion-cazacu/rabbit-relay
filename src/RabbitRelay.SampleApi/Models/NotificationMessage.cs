namespace RabbitRelay.SampleApi.Models;

/// <summary>
/// Pure immutable message contract with zero coupling to RabbitRelay infrastructure.
/// </summary>
public sealed record NotificationMessage(string Content);
