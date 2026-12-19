using Microsoft.Extensions.Diagnostics.HealthChecks;
using RabbitRelay.RabbitMQ.Internal;

namespace RabbitRelay.RabbitMQ.HealthChecks;

/// <summary>
/// Verifies that RabbitRelay can maintain an open connection to the configured RabbitMQ broker.
/// </summary>
public sealed class RabbitRelayHealthCheck : IHealthCheck
{
    private readonly IConnectionProvider _connectionProvider;

    internal RabbitRelayHealthCheck(IConnectionProvider connectionProvider)
    {
        _connectionProvider = connectionProvider ?? throw new ArgumentNullException(nameof(connectionProvider));
    }

    /// <inheritdoc />
    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var connection = await _connectionProvider.GetConnectionAsync(cancellationToken).ConfigureAwait(false);
            return connection.IsOpen
                ? HealthCheckResult.Healthy("RabbitMQ connection is open.")
                : HealthCheckResult.Unhealthy("RabbitMQ connection is closed.");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return HealthCheckResult.Unhealthy("Failed to connect to RabbitMQ.", ex);
        }
    }
}
