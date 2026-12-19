using Microsoft.Extensions.Options;

namespace RabbitRelay.RabbitMQ.Configuration;

/// <summary>
/// Validates <see cref="RabbitRelayOptions"/> during host startup via the standard .NET options pipeline.
/// </summary>
internal sealed class RabbitRelayOptionsValidator : IValidateOptions<RabbitRelayOptions>
{
    public ValidateOptionsResult Validate(string? name, RabbitRelayOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        try
        {
            options.Validate();
            return ValidateOptionsResult.Success;
        }
        catch (ArgumentException ex)
        {
            return ValidateOptionsResult.Fail(ex.Message);
        }
    }
}
