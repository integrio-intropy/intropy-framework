namespace Intropy.Framework.Hosting.Jobs;

/// <summary>
/// Configuration options for a run-to-completion job host.
/// </summary>
public class JobOptions
{
    /// <summary>
    /// The name of the job. Used as the tracing activity name and in log statements,
    /// so multiple jobs are distinguishable in telemetry. When empty, the component name from
    /// <c>FrameworkOptions</c> (<c>AddIntropyFramework</c>) is used.
    /// </summary>
    public string JobName { get; set; } = "";

    /// <summary>
    /// The maximum time to wait for the Dapr sidecar to become available. The sidecar is available
    /// once it has initialised all its components, which on a busy node can take well over 30
    /// seconds. The deployment sets it, in whole seconds, with the
    /// <c>INTROPY_JOB_SIDECAR_TIMEOUT_SECONDS</c> environment variable; a value set in code wins.
    /// </summary>
    /// <value>Default: 60 seconds</value>
    public TimeSpan SidecarTimeout { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// The maximum time to wait for the Dapr sidecar to shut down.
    /// Bounded on purpose: a wedged sidecar must not hang the job after the work
    /// has completed — an external scheduler would record a failed run despite a
    /// successful execution.
    /// </summary>
    /// <value>Default: 10 seconds</value>
    public TimeSpan SidecarShutdownTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// When the Dapr sidecar is shut down after the job. The deployment sets it with the
    /// <c>INTROPY_JOB_SIDECAR_SHUTDOWN</c> environment variable; a value set in code wins.
    /// </summary>
    /// <value>Default: <see cref="Jobs.SidecarShutdown.Always"/></value>
    public SidecarShutdown SidecarShutdown { get; set; } = SidecarShutdown.Always;

    internal const string SidecarShutdownEnvironmentVariable = "INTROPY_JOB_SIDECAR_SHUTDOWN";

    internal const string SidecarTimeoutEnvironmentVariable = "INTROPY_JOB_SIDECAR_TIMEOUT_SECONDS";

    /// <summary>Parses the deployment's <c>INTROPY_JOB_SIDECAR_TIMEOUT_SECONDS</c>; unset or empty
    /// is null. Anything but a positive whole number of seconds fails, so a typo cannot silently
    /// keep the default.</summary>
    internal static TimeSpan? ParseSidecarTimeout(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
            return null;
        if (int.TryParse(value.Trim(), System.Globalization.NumberStyles.None,
                System.Globalization.CultureInfo.InvariantCulture, out var seconds) && seconds > 0)
            return TimeSpan.FromSeconds(seconds);
        throw new InvalidOperationException(
            $"{SidecarTimeoutEnvironmentVariable} is '{value}'; expected a positive whole number of seconds.");
    }

    /// <summary>Parses the deployment's <c>INTROPY_JOB_SIDECAR_SHUTDOWN</c>; unset or empty is
    /// null. Anything but a member name fails, so a typo cannot silently keep the default.</summary>
    internal static SidecarShutdown? ParseSidecarShutdown(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
            return null;
        foreach (var member in Enum.GetValues<SidecarShutdown>())
        {
            if (string.Equals(member.ToString(), value.Trim(), StringComparison.OrdinalIgnoreCase))
                return member;
        }
        throw new InvalidOperationException(
            $"{SidecarShutdownEnvironmentVariable} is '{value}'; expected " +
            $"{string.Join(" or ", Enum.GetNames<SidecarShutdown>())}.");
    }
}
