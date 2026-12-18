using System.Diagnostics;
using Dapr.Client;
using Intropy.Framework.Hosting.Common;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Hosting.Jobs;

/// <summary>
/// Runs an <see cref="IJob"/> once: waits for the Dapr sidecar, executes the job in its own DI
/// scope inside a traced activity, finishes the work registered as <see cref="IDrainBeforeExit"/>,
/// shuts the sidecar down (see <see cref="JobOptions.SidecarShutdown"/>), and maps the outcome to
/// an exit code (see <see cref="JobExitCodes"/>).
/// </summary>
internal sealed class JobRunner
{
    private readonly DaprClient _daprClient;
    private readonly IServiceScopeFactory _scopes;
    private readonly JobRegistration _registration;
    private readonly JobOptions _options;
    private readonly IReadOnlyList<IDrainBeforeExit> _drains;
    private readonly ILogger<JobRunner> _logger;

    /// <summary>
    /// Creates a new instance of <see cref="JobRunner"/>.
    /// </summary>
    /// <param name="daprClient">The Dapr client used for sidecar operations.</param>
    /// <param name="scopes">Creates the scope each run resolves its job in.</param>
    /// <param name="registration">The job to run, and its options.</param>
    /// <param name="loggerFactory">Logger factory for creating loggers.</param>
    /// <param name="drains">Work finished after the run, before the sidecar shuts down.</param>
    internal JobRunner(
        DaprClient daprClient,
        IServiceScopeFactory scopes,
        JobRegistration registration,
        ILoggerFactory loggerFactory,
        IEnumerable<IDrainBeforeExit>? drains = null)
    {
        _daprClient = daprClient;
        _scopes = scopes;
        _registration = registration;
        _options = registration.Options;
        _drains = drains?.ToList() ?? [];
        _logger = loggerFactory.CreateLogger<JobRunner>();
    }

    /// <summary>
    /// Resolves the job once, in a scope of its own, so a job that cannot be composed fails before
    /// the host starts rather than when it runs.
    /// </summary>
    internal async Task ValidateAsync()
    {
        await using var scope = _scopes.CreateAsyncScope();
        _ = _registration.Resolve(scope.ServiceProvider);
    }

    /// <summary>
    /// Runs the job to completion.
    /// </summary>
    /// <param name="ct">
    /// A cancellation token owned by the host's entry point (e.g. wired to SIGTERM).
    /// Host cancellation maps to a success exit code by design: jobs are idempotent. An
    /// OperationCanceledException the host did not request is a job failure.
    /// </param>
    /// <returns>
    /// 0 when the run completed or the host cancelled it, 1 when the run failed, 2 when
    /// infrastructure was unavailable. See <see cref="JobExitCodes"/>.
    /// </returns>
    internal async Task<int> RunAsync(CancellationToken ct = default)
    {
        try
        {
            await DaprSidecarManager.WaitAsync(_daprClient, _options.SidecarTimeout, _logger, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            _logger.LogInformation("Job {JobName} was cancelled before it started", _options.JobName);
            HostingMetrics.RecordJobRun(_options.JobName, JobOutcome.Interrupted);
            return JobExitCodes.Success;
        }
        catch (Exception e)
        {
            _logger.LogError(e, "Dapr sidecar did not become available within {Timeout} seconds",
                _options.SidecarTimeout.TotalSeconds);
            HostingMetrics.RecordJobRun(_options.JobName, JobOutcome.Unavailable);
            return JobExitCodes.InfrastructureFailure;
        }

        var outcome = JobOutcome.Failed;
        try
        {
            outcome = await ExecuteJobAsync(ct);
            return outcome.ToExitCode();
        }
        finally
        {
            await DrainAsync(ct);
            await ShutdownSidecarAsync(outcome);
        }
    }

    private async Task DrainAsync(CancellationToken ct)
    {
        foreach (var drain in _drains)
        {
            try
            {
                await drain.DrainAsync(ct);
            }
            catch (Exception e)
            {
                // The run's outcome is already decided; what is left is redelivered to the next run.
                _logger.LogWarning(e, "Job {JobName} could not finish its work after the run", _options.JobName);
            }
        }
    }

    private async Task<JobOutcome> ExecuteJobAsync(CancellationToken ct)
    {
        var start = Stopwatch.GetTimestamp();
        var outcome = await ExecuteTracedAsync(ct);
        HostingMetrics.RecordJobRun(_options.JobName, outcome, Stopwatch.GetElapsedTime(start));
        return outcome;
    }

    private async Task<JobOutcome> ExecuteTracedAsync(CancellationToken ct)
    {
        using var activity = ActivitySourceProvider.ActivitySource.StartActivity(_options.JobName);

        try
        {
            RunSummary summary;
            await using (var scope = _scopes.CreateAsyncScope())
                summary = await _registration.Resolve(scope.ServiceProvider).ExecuteAsync(ct);

            _logger.LogInformation(
                "Job {JobName} completed: {Processed} processed, {Failed} failed, {Skipped} skipped",
                _options.JobName, summary.Processed, summary.Failed, summary.Skipped);

            activity?.SetTag("intropy.job.processed", summary.Processed);
            activity?.SetTag("intropy.job.failed", summary.Failed);
            activity?.SetTag("intropy.job.skipped", summary.Skipped);
            return SetOutcome(activity, JobOutcome.Completed);
        }
        catch (InfrastructureUnavailableException e)
        {
            _logger.LogError(e, "Job {JobName} could not run: {Reason}", _options.JobName, e.Message);
            activity?.AddException(e);
            activity?.SetStatus(ActivityStatusCode.Error, e.Message);
            return SetOutcome(activity, JobOutcome.Unavailable);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Host cancellation is not failure by design: the job is idempotent. A cancellation
            // the host did not request falls through to the job-failure catch below, so a stray
            // OperationCanceledException can never report a failed run as success.
            _logger.LogInformation("Job {JobName} was cancelled", _options.JobName);
            return SetOutcome(activity, JobOutcome.Interrupted);
        }
        catch (Exception e)
        {
            _logger.LogError(e, "Job {JobName} failed", _options.JobName);
            activity?.AddException(e);
            activity?.SetStatus(ActivityStatusCode.Error, e.Message);
            return SetOutcome(activity, JobOutcome.Failed);
        }
    }

    private static JobOutcome SetOutcome(Activity? activity, JobOutcome outcome)
    {
        activity?.SetTag("intropy.job.outcome", outcome.ToTagValue());
        return outcome;
    }

    private async Task ShutdownSidecarAsync(JobOutcome outcome)
    {
        if (_options.SidecarShutdown == SidecarShutdown.Never)
            return;

        var exitCode = outcome.ToExitCode();
        if (_options.SidecarShutdown == SidecarShutdown.OnSuccess && exitCode != JobExitCodes.Success)
        {
            _logger.LogInformation(
                "Leaving the Dapr sidecar running after exit code {ExitCode}, for a restart in the same pod",
                exitCode);
            return;
        }

        await DaprSidecarManager.ShutdownAsync(_daprClient, _options.SidecarShutdownTimeout, _logger);
    }
}
