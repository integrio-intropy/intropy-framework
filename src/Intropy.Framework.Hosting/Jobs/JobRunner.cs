using Dapr.Client;
using Intropy.Framework.Hosting.Common;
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
    private readonly JobRun _run;
    private readonly JobOptions _options;
    private readonly IReadOnlyList<IDrainBeforeExit> _drains;
    private readonly ILogger<JobRunner> _logger;

    /// <summary>
    /// Creates a new instance of <see cref="JobRunner"/>.
    /// </summary>
    /// <param name="daprClient">The Dapr client used for sidecar operations.</param>
    /// <param name="run">Executes the run.</param>
    /// <param name="registration">The job to run, and its options.</param>
    /// <param name="loggerFactory">Logger factory for creating loggers.</param>
    /// <param name="drains">Work finished after the run, before the sidecar shuts down.</param>
    internal JobRunner(
        DaprClient daprClient,
        JobRun run,
        JobRegistration registration,
        ILoggerFactory loggerFactory,
        IEnumerable<IDrainBeforeExit>? drains = null)
    {
        _daprClient = daprClient;
        _run = run;
        _options = registration.Options;
        _drains = drains?.ToList() ?? [];
        _logger = loggerFactory.CreateLogger<JobRunner>();
    }

    /// <summary>
    /// Resolves the job once, in a scope of its own, so a job that cannot be composed fails before
    /// the host starts rather than when it runs.
    /// </summary>
    internal Task ValidateAsync() => _run.ValidateAsync();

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
        _logger.LogInformation("Job {JobName} runs once", _options.JobName);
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
            outcome = await _run.ExecuteAsync(default, ct);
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
