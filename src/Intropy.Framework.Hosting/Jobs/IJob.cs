namespace Intropy.Framework.Hosting.Jobs;

/// <summary>
/// A run-to-completion workload: one sweep, then exit. Scheduled externally
/// (system host locally, Kubernetes CronJob in production).
/// </summary>
/// <remarks>
/// Implementations are expected to be idempotent. A job may also abort itself by throwing
/// <see cref="OperationCanceledException"/> — e.g. when it decides no processing is needed —
/// which ends the run as interrupted, a success exit code by design.
/// </remarks>
public interface IJob
{
    /// <summary>
    /// Executes the job.
    /// </summary>
    /// <param name="ct">A cancellation token that can be used to abort the job.</param>
    /// <returns>A summary of what the run did with its items, for the log and the run's span. Items
    /// that failed are counted, not raised: they do not fail the run. Throw to fail it.</returns>
    Task<RunSummary> ExecuteAsync(CancellationToken ct);
}
