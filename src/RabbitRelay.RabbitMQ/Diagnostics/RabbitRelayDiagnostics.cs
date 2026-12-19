using System.Diagnostics;

namespace RabbitRelay.RabbitMQ.Diagnostics;

/// <summary>
/// Diagnostic constants for OpenTelemetry integration with RabbitRelay.
/// Register <see cref="ActivitySourceName"/> via <c>TracerProviderBuilder.AddSource</c>
/// to capture end-to-end distributed traces across producers and consumers.
/// </summary>
public static class RabbitRelayDiagnostics
{
    /// <summary>
    /// The <see cref="System.Diagnostics.ActivitySource"/> name emitted by RabbitRelay.
    /// </summary>
    public const string ActivitySourceName = "RabbitRelay";

    /// <summary>
    /// The shared <see cref="System.Diagnostics.ActivitySource"/> used for messaging spans.
    /// </summary>
    internal static readonly ActivitySource ActivitySource = new(ActivitySourceName, "1.0.0");
}
