using Intropy.Framework.Hosting.Jobs;
using Microsoft.Extensions.Logging.Abstractions;

namespace Intropy.Framework.Hosting.Test.Jobs;

public class JobTriggersTests
{
    [Fact]
    public async Task TryStart_StartsARun_AndReturnsBeforeItEnds()
    {
        var run = new GatedRun();
        await using var triggers = Triggers(("orders-trigger", "orders", run.RunAsync));

        Assert.Equal(TriggerResult.Started, triggers.TryStart("orders-trigger"));
        await run.Entered.WaitAsync(TimeSpan.FromSeconds(10));

        run.Release();
        await run.Ended.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task TryStart_SkipsATrigger_WhileItsJobIsRunning_AndStartsTheNextOneAfter()
    {
        using var metrics = new MetricCapture();
        var job = $"overlap-{Guid.NewGuid()}";
        var runs = 0;
        var run = new GatedRun();
        await using var triggers = Triggers(("trigger", job, async ct =>
        {
            Interlocked.Increment(ref runs);
            await run.RunAsync(ct);
        }));

        Assert.Equal(TriggerResult.Started, triggers.TryStart("trigger"));
        await run.Entered.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(TriggerResult.Skipped, triggers.TryStart("trigger"));
        run.Release();
        await run.Ended.WaitAsync(TimeSpan.FromSeconds(10));
        await WaitUntilAsync(() => triggers.TryStart("trigger") == TriggerResult.Started);
        await WaitUntilAsync(() => Volatile.Read(ref runs) == 2);

        var counted = metrics.Of("intropy.job.triggers", "intropy.job.name", job)
            .GroupBy(m => m.Tags["intropy.job.trigger.result"]).ToDictionary(g => g.Key!, g => g.Count());
        Assert.Equal(2, counted["started"]);
        // The trigger during the run, plus any the wait above made while the run was finishing.
        Assert.True(counted["skipped"] >= 1);
    }

    [Fact]
    public async Task TryStart_RunsDifferentJobsIndependently()
    {
        var first = new GatedRun();
        var second = new GatedRun();
        await using var triggers = Triggers(("first-trigger", "first", first.RunAsync),
            ("second-trigger", "second", second.RunAsync));

        Assert.Equal(TriggerResult.Started, triggers.TryStart("first-trigger"));
        Assert.Equal(TriggerResult.Started, triggers.TryStart("second-trigger"));
        await Task.WhenAll(first.Entered, second.Entered).WaitAsync(TimeSpan.FromSeconds(10));

        first.Release();
        second.Release();
    }

    [Fact]
    public async Task TryStart_SkipsATrigger_UntilTheTriggersAreOpened()
    {
        using var metrics = new MetricCapture();
        var job = $"closed-{Guid.NewGuid()}";
        var runs = 0;
        await using var triggers = Closed(("trigger", job, _ =>
        {
            Interlocked.Increment(ref runs);
            return Task.CompletedTask;
        }));

        Assert.Equal(TriggerResult.Skipped, triggers.TryStart("trigger"));
        triggers.Open();
        Assert.Equal(TriggerResult.Started, triggers.TryStart("trigger"));
        await WaitUntilAsync(() => Volatile.Read(ref runs) == 1);

        var skipped = Assert.Single(metrics.Of("intropy.job.triggers", "intropy.job.name", job),
            m => Equals(m.Tags["intropy.job.trigger.result"], "skipped"));
        Assert.Equal(1, skipped.Value);
    }

    [Fact]
    public async Task TryStart_ReportsABindingThatTriggersNoJob()
    {
        await using var triggers = Triggers(("orders-trigger", "orders", _ => Task.CompletedTask));

        Assert.Equal(TriggerResult.Unknown, triggers.TryStart("something-else"));
    }

    [Fact]
    public async Task StopAsync_CancelsTheRunInProgress_AndWaitsForIt_ThenSkipsTriggers()
    {
        var run = new GatedRun();
        await using var triggers = Triggers(("trigger", "job", run.RunAsync));
        triggers.TryStart("trigger");
        await run.Entered.WaitAsync(TimeSpan.FromSeconds(10));

        await triggers.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));

        Assert.True(run.WasCancelled);
        Assert.True(run.Ended.IsCompleted);
        Assert.Equal(TriggerResult.Skipped, triggers.TryStart("trigger"));
    }

    [Fact]
    public async Task ARunThatThrows_DoesNotBlockTheNextTrigger()
    {
        var attempts = 0;
        await using var triggers = Triggers(("trigger", "job", _ =>
        {
            Interlocked.Increment(ref attempts);
            throw new InvalidOperationException("unexpected");
        }));

        triggers.TryStart("trigger");
        await WaitUntilAsync(() => triggers.TryStart("trigger") == TriggerResult.Started);
        await WaitUntilAsync(() => Volatile.Read(ref attempts) == 2);
    }

    private static JobTriggers Triggers(params (string Binding, string Job, Func<CancellationToken, Task> Run)[] jobs)
    {
        var triggers = Closed(jobs);
        triggers.Open();
        return triggers;
    }

    private static JobTriggers Closed(params (string Binding, string Job, Func<CancellationToken, Task> Run)[] jobs) =>
        new(jobs.Select(j => new JobTrigger(j.Binding, j.Job, (_, ct) => j.Run(ct))), NullLogger.Instance);

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "The condition was not met in time");
            await Task.Delay(10);
        }
    }

    /// <summary>A run that waits until the test releases it or the host stops.</summary>
    private sealed class GatedRun
    {
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _ended = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Entered => _entered.Task;
        public Task Ended => _ended.Task;
        public bool WasCancelled { get; private set; }

        public void Release() => _released.TrySetResult();

        public async Task RunAsync(CancellationToken ct)
        {
            _entered.TrySetResult();
            try
            {
                await _released.Task.WaitAsync(ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                WasCancelled = true;
            }
            finally
            {
                _ended.TrySetResult();
            }
        }
    }
}
