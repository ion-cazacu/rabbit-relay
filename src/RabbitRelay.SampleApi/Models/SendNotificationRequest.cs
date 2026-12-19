using System.ComponentModel.DataAnnotations;

namespace RabbitRelay.SampleApi.Models;

public sealed class SendNotificationRequest
{
    [Required]
    public string Content { get; set; } = string.Empty;
}
