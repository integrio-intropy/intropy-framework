namespace Intropy.Framework.Hosting.Jobs;

/// <summary>
/// Process exit codes of a job run by <see cref="ComponentHostExtensions.RunComponentAsync"/>.
/// </summary>
public static class JobExitCodes
{
    /// <summary>
    /// The run completed, had nothing to do, or the host cancelled it. A run completes even when
    /// some of its items failed: those are counted in <see cref="RunSummary.Failed"/> and left for
    /// the next run. Host cancellation is a success by design: the integration is idempotent, and
    /// the next scheduled run picks up whatever was left.
    /// </summary>
    public const int Success = 0;

    /// <summary>
    /// The run failed: the job threw an unhandled exception, for example because a source port
    /// could not be swept at all.
    /// </summary>
    public const int JobFailure = 1;

    /// <summary>
    /// The infrastructure failed before the job could run: the Dapr sidecar did
    /// not become available within <see cref="JobOptions.SidecarTimeout"/>, or infrastructure
    /// the job checks before working did not become usable (a Transactional Integration's
    /// internal queue delivering nothing within its <c>InternalQueueReadyTimeout</c>).
    /// </summary>
    public const int InfrastructureFailure = 2;
}
