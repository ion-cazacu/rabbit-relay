namespace RabbitRelay.RabbitMQ.Serialization;

/// <summary>
/// Serializes and deserializes queue messages to and from raw byte payloads.
/// </summary>
public interface IMessageSerializer
{
    /// <summary>
    /// Serializes the specified message instance to bytes.
    /// </summary>
    byte[] Serialize<TMessage>(TMessage message) where TMessage : class;

    /// <summary>
    /// Deserializes the specified byte payload into a message instance.
    /// </summary>
    TMessage? Deserialize<TMessage>(ReadOnlySpan<byte> payload) where TMessage : class;
}
