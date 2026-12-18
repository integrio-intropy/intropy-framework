using System.Diagnostics;
using Intropy.Framework.Hosting.Common;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Hosting.Jobs;

/// <summary>
/// Executes one run of a job: resolves the job in a DI scope of its own, runs it inside a traced
/// activity named after the job, maps the result to a <see cref="JobOutcome"/>, and records the run
/// on the job metrics. Whatever starts the run (a process that runs the job once, or a trigger)
/// owns everything around it.
/// </summary>
internal sealed class JobRun
{
    private readonly IServiceScopeFactory _scopes;
    private readonly JobRegistration _registration;
    private readonly JobOptions _options;
    private readonly ILogger _logger;

    /// <summary>Creates the run execution of the job <paramref name="registration"/> names.</summary>
    /// <param name="scopes">Creates the scope each run resolves its job in.</param>
    /// <param name="registration">The job, and its options.</param>
    /// <param name="loggerFactory">Creates the run's logger.</param>
    internal JobRun(IServiceScopeFactory scopes, JobRegistration registration, ILoggerFactory loggerFactory)
    {
        _scopes = scopes;
        _registration = registration;
        _options = registration.Options;
        _logger = loggerFactory.CreateLogger<JobRun>();
    }

    /// <summary>
    /// Resolves the job once, in a scope of its own, so a job that cannot be composed fails before
    /// it is first run.
    /// </summary>
    internal async Task ValidateAsync()
    {
        await using var scope = _scopes.CreateAsyncScope();
        _ = _registration.Resolve(scope.ServiceProvider);
    }

    /// <summary>Runs the job once.</summary>
    /// <param name="parent">The trace context the run continues, such as the trigger's;
    /// <see langword="default"/> to continue the current activity.</param>
    /// <param name="ct">The host's cancellation. A run it cancels ends as
    /// <see cref="JobOutcome.Interrupted"/>; an <see cref="OperationCanceledException"/> it did not
    /// request fails the run.</param>
    internal async Task<JobOutcome> ExecuteAsync(ActivityContext parent, CancellationToken ct)
    {
        var start = Stopwatch.GetTimestamp();
        var outcome = await ExecuteTracedAsync(parent, ct);
        HostingMetrics.RecordJobRun(_options.JobName, outcome, Stopwatch.GetElapsedTime(start));
        return outcome;
    }

    private async Task<JobOutcome> ExecuteTracedAsync(ActivityContext parent, CancellationToken ct)
    {
        using var activity = parent == default
            ? ActivitySourceProvider.ActivitySource.StartActivity(_options.JobName)
            : ActivitySourceProvider.ActivitySource.StartActivity(_options.JobName, ActivityKind.Internal, parent);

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
}
