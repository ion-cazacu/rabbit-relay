using System.Text.Json;
using RabbitRelay.RabbitMQ.Serialization;

namespace RabbitRelay.RabbitMQ.Internal;

internal sealed class JsonMessageSerializer : IMessageSerializer
{
    private readonly JsonSerializerOptions _serializerOptions;

    public JsonMessageSerializer(JsonSerializerOptions? serializerOptions = null)
    {
        _serializerOptions = serializerOptions ?? new JsonSerializerOptions(JsonSerializerDefaults.Web);
    }

    public byte[] Serialize<TMessage>(TMessage message) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);
        return JsonSerializer.SerializeToUtf8Bytes(message, _serializerOptions);
    }

    public TMessage? Deserialize<TMessage>(ReadOnlySpan<byte> payload) where TMessage : class
    {
        if (payload.IsEmpty)
        {
            return null;
        }

        return JsonSerializer.Deserialize<TMessage>(payload, _serializerOptions);
    }
}
