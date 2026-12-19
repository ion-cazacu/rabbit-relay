using System.Text;
using RabbitRelay.RabbitMQ.Internal;
using RabbitRelay.UnitTests.TestDoubles;

namespace RabbitRelay.UnitTests.Infrastructure;

public sealed class JsonMessageSerializerTests
{
    private readonly JsonMessageSerializer _sut = new();

    [Fact]
    public void SerializeAndDeserialize_RoundTripsImmutableRecord()
    {
        var message = new SampleMessage("hello world");

        var bytes = _sut.Serialize(message);
        var result = _sut.Deserialize<SampleMessage>(bytes);

        Assert.NotNull(result);
        Assert.Equal(message.Payload, result.Payload);
    }

    [Fact]
    public void Serialize_WithNullMessage_ThrowsArgumentNullException()
    {
        Assert.Throws<ArgumentNullException>(() => _sut.Serialize<SampleMessage>(null!));
    }

    [Fact]
    public void Deserialize_WithEmptyPayload_ReturnsNull()
    {
        var result = _sut.Deserialize<SampleMessage>(ReadOnlySpan<byte>.Empty);

        Assert.Null(result);
    }

    [Fact]
    public void Deserialize_WithNullJsonLiteral_ReturnsNull()
    {
        var bytes = Encoding.UTF8.GetBytes("null");

        var result = _sut.Deserialize<SampleMessage>(bytes);

        Assert.Null(result);
    }
}
