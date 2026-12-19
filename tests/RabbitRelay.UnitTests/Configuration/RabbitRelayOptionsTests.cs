using RabbitRelay.RabbitMQ.Configuration;

namespace RabbitRelay.UnitTests.Configuration;

public sealed class RabbitRelayOptionsTests
{
    [Fact]
    public void Validate_WithDefaults_Succeeds()
    {
        var options = new RabbitRelayOptions();

        var exception = Record.Exception(options.Validate);

        Assert.Null(exception);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public void Validate_WithEmptyHostName_ThrowsArgumentException(string hostName)
    {
        var options = new RabbitRelayOptions { HostName = hostName };

        Assert.Throws<ArgumentException>(options.Validate);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(65536)]
    public void Validate_WithInvalidPort_ThrowsArgumentOutOfRangeException(int port)
    {
        var options = new RabbitRelayOptions { Port = port };

        Assert.Throws<ArgumentOutOfRangeException>(options.Validate);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public void Validate_WithEmptyVirtualHost_ThrowsArgumentException(string virtualHost)
    {
        var options = new RabbitRelayOptions { VirtualHost = virtualHost };

        Assert.Throws<ArgumentException>(options.Validate);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public void Validate_WithEmptyUserName_ThrowsArgumentException(string userName)
    {
        var options = new RabbitRelayOptions { UserName = userName };

        Assert.Throws<ArgumentException>(options.Validate);
    }

    [Fact]
    public void Validate_WithNullPassword_ThrowsArgumentException()
    {
        var options = new RabbitRelayOptions { Password = null! };

        Assert.Throws<ArgumentException>(options.Validate);
    }

    [Fact]
    public void Validate_WithZeroConcurrency_ThrowsArgumentOutOfRangeException()
    {
        var options = new RabbitRelayOptions { ConsumerDispatchConcurrency = 0 };

        Assert.Throws<ArgumentOutOfRangeException>(options.Validate);
    }

    [Fact]
    public void Validate_WithEmptyDeadLetterSuffixWhenEnabled_ThrowsArgumentException()
    {
        var options = new RabbitRelayOptions
        {
            EnableDeadLetter = true,
            DeadLetterSuffix = " "
        };

        Assert.Throws<ArgumentException>(options.Validate);
    }

    [Fact]
    public void Validate_WithEmptyDeadLetterSuffixWhenDisabled_Succeeds()
    {
        var options = new RabbitRelayOptions
        {
            EnableDeadLetter = false,
            DeadLetterSuffix = string.Empty
        };

        var exception = Record.Exception(options.Validate);

        Assert.Null(exception);
    }

    [Fact]
    public void Validate_WithNegativeMaxRetryAttempts_ThrowsArgumentOutOfRangeException()
    {
        var options = new RabbitRelayOptions { MaxRetryAttempts = -1 };

        Assert.Throws<ArgumentOutOfRangeException>(options.Validate);
    }

    [Fact]
    public void Validate_WithNegativeRetryDelay_ThrowsArgumentOutOfRangeException()
    {
        var options = new RabbitRelayOptions { RetryDelay = TimeSpan.FromSeconds(-1) };

        Assert.Throws<ArgumentOutOfRangeException>(options.Validate);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-5)]
    public void Validate_WithNonPositiveDefaultTimeToLive_ThrowsArgumentOutOfRangeException(int seconds)
    {
        var options = new RabbitRelayOptions
        {
            DefaultTimeToLive = TimeSpan.FromSeconds(seconds)
        };

        Assert.Throws<ArgumentOutOfRangeException>(options.Validate);
    }

    [Fact]
    public void Validator_ReturnsSuccessForValidOptionsAndFailureForInvalid()
    {
        var validator = new RabbitRelayOptionsValidator();

        Assert.True(validator.Validate(null, new RabbitRelayOptions()).Succeeded);
        Assert.True(validator.Validate(null, new RabbitRelayOptions { Port = 0 }).Failed);
    }
}
