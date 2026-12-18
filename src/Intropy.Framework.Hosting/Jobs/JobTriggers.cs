using System.Diagnostics;
using Intropy.Framework.Hosting.Common;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Hosting.Jobs;

/// <summary>A job that runs when its trigger arrives.</summary>
/// <param name="BindingName">The name of the Dapr input binding that triggers the job.</param>
/// <param name="JobName">The job's name, for logs and metrics.</param>
/// <param name="RunAsync">Runs the job once, continuing the trigger's trace context. Cancelled when
/// the host is stopping.</param>
internal sealed record JobTrigger(string BindingName, string JobName,
    Func<ActivityContext, CancellationToken, Task> RunAsync);

/// <summary>What <see cref="JobTriggers.TryStart"/> did with a trigger.</summary>
internal enum TriggerResult
{
    /// <summary>A run of the trigger's job started.</summary>
    Started,

    /// <summary>The triggers are not open yet, the trigger's job was already running, or the host is
    /// stopping: no run started.</summary>
    Skipped,

    /// <summary>No job is triggered by that binding.</summary>
    Unknown,
}

/// <summary>
/// The jobs a process runs on triggers, by the name of the input binding that triggers each. A
/// trigger starts a run in the background and returns at once, so the caller can acknowledge it
/// without waiting for the run. Runs of one job never overlap: a trigger that arrives while its
/// job is running is skipped.
/// </summary>
/// <remarks>
/// The triggers start closed: a trigger is skipped until <see cref="Open"/> is called, once the
/// jobs are known to be composable. The callback that delivers triggers may start listening first.
/// </remarks>
internal sealed class JobTriggers : IAsyncDisposable
{
    private readonly Dictionary<string, Entry> _triggers;
    private readonly CancellationTokenSource _stopping = new();
    private readonly Lock _lock = new();
    private readonly ILogger _logger;
    private bool _open;
    private bool _stopped;

    /// <summary>Creates the trigger table.</summary>
    /// <param name="triggers">The triggered jobs; binding names must be unique.</param>
    /// <param name="logger">Logs started, skipped and failed runs.</param>
    internal JobTriggers(IEnumerable<JobTrigger> triggers, ILogger logger)
    {
        _triggers = triggers.ToDictionary(t => t.BindingName, t => new Entry(t), StringComparer.Ordinal);
        _logger = logger;
    }

    /// <summary>The names of the input bindings that trigger a job.</summary>
    internal IReadOnlyCollection<string> BindingNames => _triggers.Keys;

    /// <summary>Starts accepting triggers.</summary>
    internal void Open()
    {
        lock (_lock)
            _open = true;
    }

    /// <summary>Starts a run of the job <paramref name="bindingName"/> triggers, unless it is
    /// already running or the host is stopping.</summary>
    /// <param name="bindingName">The input binding the trigger came from.</param>
    /// <param name="trigger">The trigger's trace context, which the run continues;
    /// <see langword="default"/> when it carried none.</param>
    internal TriggerResult TryStart(string bindingName, ActivityContext trigger = default)
    {
        if (!_triggers.TryGetValue(bindingName, out var entry))
            return TriggerResult.Unknown;

        lock (_lock)
        {
            if (!_open)
            {
                _logger.LogInformation("Trigger {Binding} skipped: job {JobName} is not ready yet",
                    bindingName, entry.Trigger.JobName);
                HostingMetrics.RecordJobTrigger(entry.Trigger.JobName, started: false);
                return TriggerResult.Skipped;
            }

            if (_stopped)
            {
                _logger.LogInformation("Trigger {Binding} skipped: the host is stopping", bindingName);
                HostingMetrics.RecordJobTrigger(entry.Trigger.JobName, started: false);
                return TriggerResult.Skipped;
            }

            if (entry.Run is { IsCompleted: false })
            {
                _logger.LogInformation("Trigger {Binding} skipped: job {JobName} is still running",
                    bindingName, entry.Trigger.JobName);
                HostingMetrics.RecordJobTrigger(entry.Trigger.JobName, started: false);
                return TriggerResult.Skipped;
            }

            HostingMetrics.RecordJobTrigger(entry.Trigger.JobName, started: true);
            entry.Run = Task.Run(() => RunAsync(entry.Trigger, trigger), CancellationToken.None);
            return TriggerResult.Started;
        }
    }

    /// <summary>Stops starting runs, cancels the runs in progress and waits for them to end.</summary>
    /// <param name="cancellationToken">Stops waiting.</param>
    internal async Task StopAsync(CancellationToken cancellationToken)
    {
        Task[] running;
        lock (_lock)
        {
            _stopped = true;
            running = _triggers.Values.Select(e => e.Run).OfType<Task>().ToArray();
        }

        await _stopping.CancelAsync();
        await Task.WhenAll(running).WaitAsync(cancellationToken);
    }

    public ValueTask DisposeAsync()
    {
        _stopping.Dispose();
        return ValueTask.CompletedTask;
    }

    private async Task RunAsync(JobTrigger trigger, ActivityContext parent)
    {
        try
        {
            await trigger.RunAsync(parent, _stopping.Token);
        }
        catch (Exception e)
        {
            // A run reports its own outcome; this only keeps an unexpected error from going unseen.
            _logger.LogError(e, "Job {JobName} ended with an unexpected error", trigger.JobName);
        }
    }

    private sealed class Entry(JobTrigger trigger)
    {
        public JobTrigger Trigger { get; } = trigger;
        public Task? Run { get; set; }
    }
}
