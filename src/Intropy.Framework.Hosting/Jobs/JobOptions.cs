namespace Intropy.Framework.Hosting.Jobs;

/// <summary>
/// Configuration options for a job. The sidecar options apply when the process runs the job once;
/// <see cref="TriggerBinding"/> and <see cref="CallbackPort"/> when it runs the job on triggers.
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

    /// <summary>
    /// The Dapr input binding whose events trigger the job when the process runs it on triggers
    /// (<c>INTROPY_JOB_MODE=triggered</c>). When empty, <c>{JobName}-trigger</c>.
    /// </summary>
    public string TriggerBinding { get; set; } = "";

    /// <summary>
    /// The port the Dapr app callback listens on for triggers, when the component has no
    /// subscription of its own to serve them. Unset: <c>APP_PORT</c> from the environment, else 8080.
    /// A component whose subscription serves the callback (a Transactional Integration) takes the
    /// port from its subscription's options; setting this one fails registration.
    /// </summary>
    public int? CallbackPort { get; set; }

    /// <summary>How the process runs the job, from <c>INTROPY_JOB_MODE</c>.</summary>
    internal JobMode Mode { get; set; } = JobMode.Once;

    internal const string ModeEnvironmentVariable = "INTROPY_JOB_MODE";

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

    /// <summary>Parses the deployment's <c>INTROPY_JOB_MODE</c>: <c>once</c> or <c>triggered</c>; unset
    /// or empty is null. Anything else fails, so a typo cannot silently run the job once.</summary>
    internal static JobMode? ParseMode(string? value) =>
        value?.Trim().ToUpperInvariant() switch
        {
            null or "" => null,
            "ONCE" => JobMode.Once,
            "TRIGGERED" => JobMode.Triggered,
            _ => throw new InvalidOperationException(
                $"{ModeEnvironmentVariable} is '{value}'; expected once or triggered."),
        };

    /// <summary>A copy of these options named <paramref name="jobName"/>, with the trigger binding
    /// defaulted from it.</summary>
    internal JobOptions Named(string jobName) => new()
    {
        JobName = jobName,
        TriggerBinding = string.IsNullOrWhiteSpace(TriggerBinding) ? $"{jobName}-trigger" : TriggerBinding,
        CallbackPort = CallbackPort,
        Mode = Mode,
        SidecarTimeout = SidecarTimeout,
        SidecarShutdownTimeout = SidecarShutdownTimeout,
        SidecarShutdown = SidecarShutdown,
    };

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
