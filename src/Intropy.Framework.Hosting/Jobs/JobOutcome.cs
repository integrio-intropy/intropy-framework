using Intropy.Framework.Hosting.Common;

namespace Intropy.Framework.Hosting.Jobs;

/// <summary>
/// How a job run ended. Items the run could not handle do not decide it: they are counted in
/// <see cref="RunSummary.Failed"/> and reported per item.
/// </summary>
internal enum JobOutcome
{
    /// <summary>The run did its work, whatever happened to individual items.</summary>
    Completed,

    /// <summary>The run could not do its work: the job threw.</summary>
    Failed,

    /// <summary>Infrastructure the run needs was not available: the Dapr sidecar, or something the
    /// job checks before working (see <see cref="InfrastructureUnavailableException"/>).</summary>
    Unavailable,

    /// <summary>The host is stopping. Not a failure: the next run picks up what was left.</summary>
    Interrupted,
}

internal static class JobOutcomeExtensions
{
    /// <summary>The process exit code for a run that ended with <paramref name="outcome"/>.</summary>
    internal static int ToExitCode(this JobOutcome outcome) => outcome switch
    {
        JobOutcome.Completed or JobOutcome.Interrupted => JobExitCodes.Success,
        JobOutcome.Unavailable => JobExitCodes.InfrastructureFailure,
        _ => JobExitCodes.JobFailure,
    };

    /// <summary>The outcome's name on metrics and spans.</summary>
    internal static string ToTagValue(this JobOutcome outcome) => outcome switch
    {
        JobOutcome.Completed => OutcomeNames.Completed,
        JobOutcome.Unavailable => OutcomeNames.Unavailable,
        JobOutcome.Interrupted => OutcomeNames.Interrupted,
        _ => OutcomeNames.Failed,
    };
}
