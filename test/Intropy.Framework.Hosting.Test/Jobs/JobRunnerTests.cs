using System.Diagnostics;
using Dapr.Client;
using Intropy.Framework.Hosting.Jobs;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NSubstitute;
using NSubstitute.ExceptionExtensions;

namespace Intropy.Framework.Hosting.Test.Jobs;

public class JobRunnerTests
{
    private readonly DaprClient _daprClient = Substitute.For<DaprClient>();
    private readonly IJob _job = Substitute.For<IJob>();
    private readonly ILoggerFactory _loggerFactory = Substitute.For<ILoggerFactory>();

    private readonly JobOptions _options = new()
    {
        JobName = "test-job",
        SidecarTimeout = TimeSpan.FromSeconds(1),
        SidecarShutdownTimeout = TimeSpan.FromSeconds(1)
    };

    public JobRunnerTests()
    {
        _loggerFactory.CreateLogger(Arg.Any<string>()).Returns(Substitute.For<ILogger>());
    }

    [Fact]
    public async Task RunAsync_ShouldReturnSuccess_WhenJobCompletesWithNoFailures()
    {
        _job.ExecuteAsync(Arg.Any<CancellationToken>())
            .Returns(new RunSummary(Processed: 10, Failed: 0, Skipped: 2));

        var runner = CreateRunner();

        var result = await runner.RunAsync();

        Assert.Equal(JobExitCodes.Success, result);
    }

    [Fact]
    public async Task RunAsync_ShouldReturnSuccess_WhenJobHasNothingToDo()
    {
        _job.ExecuteAsync(Arg.Any<CancellationToken>()).Returns(RunSummary.Empty);

        var runner = CreateRunner();

        var result = await runner.RunAsync();

        Assert.Equal(JobExitCodes.Success, result);
    }

    [Fact]
    public async Task RunAsync_ShouldReturnSuccess_WhenCancelledDuringSidecarWait()
    {
        // External cancellation before the job starts is success by design — the
        // job is idempotent and must not be retried by the scheduler. It must not
        // be confused with a sidecar timeout (infrastructure failure).
        _daprClient.WaitForSidecarAsync(Arg.Any<CancellationToken>())
            .Returns(async callInfo =>
            {
                var ct = callInfo.Arg<CancellationToken>();
                await Task.Delay(Timeout.Infinite, ct);
            });

        using var cts = new CancellationTokenSource();
        var runner = CreateRunner();

        var run = runner.RunAsync(cts.Token);
        await cts.CancelAsync();

        var result = await run;

        Assert.Equal(JobExitCodes.Success, result);
        await _job.DidNotReceive().ExecuteAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task RunAsync_ShouldReturnSuccess_WhenJobReportsFailedItems()
    {
        // Items that failed are left for the next run; the run itself completed.
        _job.ExecuteAsync(Arg.Any<CancellationToken>())
            .Returns(new RunSummary(Processed: 10, Failed: 1, Skipped: 0));

        var runner = CreateRunner();

        var result = await runner.RunAsync();

        Assert.Equal(JobExitCodes.Success, result);
    }

    [Fact]
    public async Task RunAsync_ShouldReturnInfrastructureFailure_WhenJobFindsItsInfrastructureUnavailable()
    {
        _job.ExecuteAsync(Arg.Any<CancellationToken>())
            .ThrowsAsync(new InfrastructureUnavailableException("the internal queue delivered nothing"));

        var result = await CreateRunner().RunAsync();

        Assert.Equal(JobExitCodes.InfrastructureFailure, result);
    }

    [Fact]
    public async Task RunAsync_ShouldReturnJobFailure_WhenJobThrows()
    {
        _job.ExecuteAsync(Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException("job failed"));

        var runner = CreateRunner();

        var result = await runner.RunAsync();

        Assert.Equal(JobExitCodes.JobFailure, result);
    }

    [Fact]
    public async Task RunAsync_ShouldReturnSuccess_WhenHostCancelsTheJob()
    {
        // Host cancellation is success by design: the job is idempotent.
        using var cts = new CancellationTokenSource();
        _job.ExecuteAsync(Arg.Any<CancellationToken>())
            .Returns<Task<RunSummary>>(async _ =>
            {
                await cts.CancelAsync();
                throw new OperationCanceledException(cts.Token);
            });

        var runner = CreateRunner();

        var result = await runner.RunAsync(cts.Token);

        Assert.Equal(JobExitCodes.Success, result);
    }

    [Fact]
    public async Task RunAsync_ShouldReturnJobFailure_WhenJobThrowsCancellationTheHostDidNotRequest()
    {
        // A stray OperationCanceledException (e.g. an HTTP timeout) must not report success.
        _job.ExecuteAsync(Arg.Any<CancellationToken>())
            .ThrowsAsync(new OperationCanceledException());

        var runner = CreateRunner();

        var result = await runner.RunAsync();

        Assert.Equal(JobExitCodes.JobFailure, result);
    }

    [Fact]
    public async Task RunAsync_ShouldReturnInfrastructureFailure_WhenSidecarTimesOut()
    {
        _daprClient.WaitForSidecarAsync(Arg.Any<CancellationToken>())
            .Returns(async callInfo =>
            {
                var ct = callInfo.Arg<CancellationToken>();
                await Task.Delay(Timeout.Infinite, ct);
            });

        var runner = CreateRunner();

        var result = await runner.RunAsync();

        Assert.Equal(JobExitCodes.InfrastructureFailure, result);
    }

    [Fact]
    public async Task RunAsync_ShouldNotInvokeJob_WhenSidecarTimesOut()
    {
        _daprClient.WaitForSidecarAsync(Arg.Any<CancellationToken>())
            .Returns(async callInfo =>
            {
                var ct = callInfo.Arg<CancellationToken>();
                await Task.Delay(Timeout.Infinite, ct);
            });

        var runner = CreateRunner();

        await runner.RunAsync();

        await _job.DidNotReceive().ExecuteAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task RunAsync_ShouldPassCancellationTokenToJob()
    {
        using var cts = new CancellationTokenSource();
        _job.ExecuteAsync(Arg.Any<CancellationToken>()).Returns(RunSummary.Empty);

        var runner = CreateRunner();

        await runner.RunAsync(cts.Token);

        await _job.Received(1).ExecuteAsync(cts.Token);
    }

    [Fact]
    public async Task RunAsync_ShouldShutdownSidecar_WhenJobSucceeds()
    {
        _job.ExecuteAsync(Arg.Any<CancellationToken>()).Returns(RunSummary.Empty);

        var runner = CreateRunner();

        await runner.RunAsync();

        await _daprClient.Received(1).ShutdownSidecarAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task RunAsync_ShouldShutdownSidecar_WhenJobThrows()
    {
        _job.ExecuteAsync(Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException("job failed"));

        var runner = CreateRunner();

        await runner.RunAsync();

        await _daprClient.Received(1).ShutdownSidecarAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task RunAsync_ShouldShutdownSidecar_WhenJobIsCancelled()
    {
        using var cts = new CancellationTokenSource();
        _job.ExecuteAsync(Arg.Any<CancellationToken>())
            .Returns<Task<RunSummary>>(async _ =>
            {
                await cts.CancelAsync();
                throw new OperationCanceledException(cts.Token);
            });

        var runner = CreateRunner();

        await runner.RunAsync(cts.Token);

        await _daprClient.Received(1).ShutdownSidecarAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task RunAsync_ShouldNotHang_WhenSidecarShutdownIsWedged()
    {
        // A wedged sidecar must not hang the job — the scheduler would record a
        // failed run despite a successful execution.
        _job.ExecuteAsync(Arg.Any<CancellationToken>())
            .Returns(new RunSummary(Processed: 5, Failed: 0, Skipped: 0));
        _daprClient.ShutdownSidecarAsync(Arg.Any<CancellationToken>())
            .Returns(async callInfo =>
            {
                var ct = callInfo.Arg<CancellationToken>();
                await Task.Delay(Timeout.Infinite, ct);
            });

        var runner = CreateRunner();

        var run = runner.RunAsync();
        var completed = await Task.WhenAny(run, Task.Delay(TimeSpan.FromSeconds(10)));

        Assert.Same(run, completed);
        Assert.Equal(JobExitCodes.Success, await run);
    }

    [Fact]
    public async Task RunAsync_ShouldPreserveJobOutcome_WhenSidecarShutdownThrows()
    {
        _job.ExecuteAsync(Arg.Any<CancellationToken>()).Returns(RunSummary.Empty);
        _daprClient.ShutdownSidecarAsync(Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException("shutdown failed"));

        var runner = CreateRunner();

        var result = await runner.RunAsync();

        Assert.Equal(JobExitCodes.Success, result);
    }

    [Fact]
    public async Task RunAsync_TagsTheJobSpanCompleted_WhenJobReportsFailedItems()
    {
        _job.ExecuteAsync(Arg.Any<CancellationToken>())
            .Returns(new RunSummary(Processed: 10, Failed: 2, Skipped: 0));

        var span = await CaptureJobSpanAsync(CreateRunner());

        Assert.Equal(ActivityStatusCode.Unset, span.Status);
        Assert.Equal("completed", span.GetTagItem("intropy.job.outcome"));
        Assert.Equal(2, span.GetTagItem("intropy.job.failed"));
        Assert.False(string.IsNullOrEmpty(span.Source.Version));
    }

    [Fact]
    public async Task RunAsync_LeavesTheJobSpanUnset_WhenNoItemFailed()
    {
        _job.ExecuteAsync(Arg.Any<CancellationToken>())
            .Returns(new RunSummary(Processed: 10, Failed: 0, Skipped: 2));

        var span = await CaptureJobSpanAsync(CreateRunner());

        Assert.Equal(ActivityStatusCode.Unset, span.Status);
    }

    [Fact]
    public async Task RunAsync_RecordsTheExceptionOnTheJobSpan_WhenJobThrows()
    {
        _job.ExecuteAsync(Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException("job failed"));

        var span = await CaptureJobSpanAsync(CreateRunner());

        Assert.Equal(ActivityStatusCode.Error, span.Status);
        Assert.Equal("failed", span.GetTagItem("intropy.job.outcome"));
        var exception = Assert.Single(span.Events, e => e.Name == "exception");
        Assert.Contains(exception.Tags, t => t.Key == "exception.type" &&
            (string?)t.Value == typeof(InvalidOperationException).FullName);
    }

    public static TheoryData<Exception?, string> RunsAndOutcomes => new()
    {
        { null, "completed" },
        { new InvalidOperationException("job failed"), "failed" },
        { new InfrastructureUnavailableException("the internal queue delivered nothing"), "unavailable" },
    };

    [Theory]
    [MemberData(nameof(RunsAndOutcomes))]
    public async Task RunAsync_RecordsTheRunAndItsDuration_ByOutcome(Exception? thrown, string outcome)
    {
        using var metrics = new MetricCapture();
        _options.JobName = $"metrics-job-{Guid.NewGuid()}";
        if (thrown is null)
            _job.ExecuteAsync(Arg.Any<CancellationToken>()).Returns(new RunSummary(Processed: 1, Failed: 3, Skipped: 0));
        else
            _job.ExecuteAsync(Arg.Any<CancellationToken>()).ThrowsAsync(thrown);

        await CreateRunner().RunAsync();

        var run = Assert.Single(metrics.Of("intropy.job.runs", "intropy.job.name", _options.JobName));
        Assert.Equal(1, run.Value);
        Assert.Equal(outcome, run.Tags["intropy.job.outcome"]);
        Assert.False(run.Tags.ContainsKey("process.exit.code"));
        var duration = Assert.Single(metrics.Of("intropy.job.duration", "intropy.job.name", _options.JobName));
        Assert.Equal(outcome, duration.Tags["intropy.job.outcome"]);
        Assert.True(duration.Value >= 0);
    }

    [Fact]
    public async Task RunAsync_RecordsTheRunInterrupted_WhenTheHostCancelsTheJob()
    {
        using var metrics = new MetricCapture();
        _options.JobName = $"metrics-job-{Guid.NewGuid()}";
        using var cts = new CancellationTokenSource();
        _job.ExecuteAsync(Arg.Any<CancellationToken>())
            .Returns<Task<RunSummary>>(async _ =>
            {
                await cts.CancelAsync();
                throw new OperationCanceledException(cts.Token);
            });

        await CreateRunner().RunAsync(cts.Token);

        var run = Assert.Single(metrics.Of("intropy.job.runs", "intropy.job.name", _options.JobName));
        Assert.Equal("interrupted", run.Tags["intropy.job.outcome"]);
    }

    [Fact]
    public async Task RunAsync_RecordsTheRunUnavailable_WithoutADuration_WhenTheSidecarNeverBecomesAvailable()
    {
        // The run that never started is the one most worth alerting on
        using var metrics = new MetricCapture();
        _options.JobName = $"metrics-job-{Guid.NewGuid()}";
        _daprClient.WaitForSidecarAsync(Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException("sidecar unreachable"));

        await CreateRunner().RunAsync();

        var run = Assert.Single(metrics.Of("intropy.job.runs", "intropy.job.name", _options.JobName));
        Assert.Equal("unavailable", run.Tags["intropy.job.outcome"]);
        Assert.Empty(metrics.Of("intropy.job.duration", "intropy.job.name", _options.JobName));
    }

    /// <summary>Runs the job under a test-owned root span and returns the runner's job span in its
    /// trace only, so spans from tests running in parallel are ignored.</summary>
    private async Task<Activity> CaptureJobSpanAsync(JobRunner runner)
    {
        using var testSource = new ActivitySource($"runner-tracing-test-{Guid.NewGuid()}");
        var stopped = new List<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source == testSource || source.Name == "Intropy.Framework.Hosting",
            Sample = (ref _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => { lock (stopped) stopped.Add(activity); }
        };
        ActivitySource.AddActivityListener(listener);

        ActivityTraceId traceId;
        using (var root = testSource.StartActivity("test")!)
        {
            traceId = root.TraceId;
            await runner.RunAsync();
        }

        lock (stopped)
            return Assert.Single(stopped, a => a.DisplayName == _options.JobName && a.TraceId == traceId);
    }

    [Fact]
    public async Task RunAsync_OnSuccess_ShutsTheSidecarDown_WhenJobSucceeds()
    {
        _options.SidecarShutdown = SidecarShutdown.OnSuccess;
        _job.ExecuteAsync(Arg.Any<CancellationToken>()).Returns(RunSummary.Empty);

        await CreateRunner().RunAsync();

        await _daprClient.Received(1).ShutdownSidecarAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task RunAsync_OnSuccess_ShutsTheSidecarDown_WhenHostCancelsTheJob()
    {
        // Cancellation exits 0: the pod is being torn down, not restarted.
        _options.SidecarShutdown = SidecarShutdown.OnSuccess;
        using var cts = new CancellationTokenSource();
        _job.ExecuteAsync(Arg.Any<CancellationToken>())
            .Returns<Task<RunSummary>>(async _ =>
            {
                await cts.CancelAsync();
                throw new OperationCanceledException(cts.Token);
            });

        await CreateRunner().RunAsync(cts.Token);

        await _daprClient.Received(1).ShutdownSidecarAsync(Arg.Any<CancellationToken>());
    }

    public static TheoryData<Exception, int> FailedRuns => new()
    {
        { new InvalidOperationException("job failed"), JobExitCodes.JobFailure },
        { new InfrastructureUnavailableException("the internal queue delivered nothing"), JobExitCodes.InfrastructureFailure },
    };

    [Theory]
    [MemberData(nameof(FailedRuns))]
    public async Task RunAsync_OnSuccess_LeavesTheSidecarRunning_WhenTheRunFails(Exception thrown, int exitCode)
    {
        // Arrange: the app is restarted in the same pod and must find the sidecar there.
        _options.SidecarShutdown = SidecarShutdown.OnSuccess;
        _job.ExecuteAsync(Arg.Any<CancellationToken>()).ThrowsAsync(thrown);

        // Act
        var result = await CreateRunner().RunAsync();

        // Assert
        Assert.Equal(exitCode, result);
        await _daprClient.DidNotReceive().ShutdownSidecarAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task RunAsync_OnSuccess_ShutsTheSidecarDown_WhenItemsFail()
    {
        _options.SidecarShutdown = SidecarShutdown.OnSuccess;
        _job.ExecuteAsync(Arg.Any<CancellationToken>()).Returns(new RunSummary(Processed: 1, Failed: 1, Skipped: 0));

        Assert.Equal(JobExitCodes.Success, await CreateRunner().RunAsync());
        await _daprClient.Received(1).ShutdownSidecarAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task RunAsync_ShutsTheSidecarDown_WhenItemsFail_ByDefault()
    {
        _job.ExecuteAsync(Arg.Any<CancellationToken>()).Returns(new RunSummary(Processed: 1, Failed: 1, Skipped: 0));

        await CreateRunner().RunAsync();

        await _daprClient.Received(1).ShutdownSidecarAsync(Arg.Any<CancellationToken>());
    }

    public static TheoryData<int, int> RunsUnderNever => new()
    {
        { 0, JobExitCodes.Success },
        { 1, JobExitCodes.Success },
    };

    [Theory]
    [MemberData(nameof(RunsUnderNever))]
    public async Task RunAsync_Never_LeavesTheSidecarToTheKubelet_WhateverTheOutcome(int failed, int exitCode)
    {
        // Arrange: a native sidecar, which the kubelet stops when the app exits.
        _options.SidecarShutdown = SidecarShutdown.Never;
        _job.ExecuteAsync(Arg.Any<CancellationToken>()).Returns(new RunSummary(Processed: 1, Failed: failed, Skipped: 0));

        // Act
        var result = await CreateRunner().RunAsync();

        // Assert
        Assert.Equal(exitCode, result);
        await _daprClient.DidNotReceive().ShutdownSidecarAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task RunAsync_DrainsAfterTheRun_BeforeTheSidecarShutsDown()
    {
        var order = new List<string>();
        _job.ExecuteAsync(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            order.Add("run");
            return RunSummary.Empty;
        });
        _daprClient.ShutdownSidecarAsync(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            order.Add("shutdown");
            return Task.CompletedTask;
        });
        var drain = new RecordingDrain(() => order.Add("drain"));

        await CreateRunner(drain).RunAsync();

        Assert.Equal(["run", "drain", "shutdown"], order);
        Assert.False(drain.Token.IsCancellationRequested);
    }

    [Fact]
    public async Task RunAsync_DrainsAfterAFailedRun()
    {
        _job.ExecuteAsync(Arg.Any<CancellationToken>()).ThrowsAsync(new InvalidOperationException("job failed"));
        var drain = new RecordingDrain();

        var result = await CreateRunner(drain).RunAsync();

        Assert.Equal(JobExitCodes.JobFailure, result);
        Assert.True(drain.Drained);
    }

    [Fact]
    public async Task RunAsync_DrainsWithTheHostsCancellation_WhenTheHostCancelsTheRun()
    {
        using var cts = new CancellationTokenSource();
        _job.ExecuteAsync(Arg.Any<CancellationToken>())
            .Returns<Task<RunSummary>>(async _ =>
            {
                await cts.CancelAsync();
                throw new OperationCanceledException(cts.Token);
            });
        var drain = new RecordingDrain();

        await CreateRunner(drain).RunAsync(cts.Token);

        Assert.True(drain.Drained);
        Assert.True(drain.Token.IsCancellationRequested);
    }

    [Fact]
    public async Task RunAsync_KeepsTheRunsOutcome_WhenADrainFails()
    {
        _job.ExecuteAsync(Arg.Any<CancellationToken>()).Returns(RunSummary.Empty);
        var drain = new RecordingDrain(() => throw new InvalidOperationException("drain failed"));

        var result = await CreateRunner(drain).RunAsync();

        Assert.Equal(JobExitCodes.Success, result);
        await _daprClient.Received(1).ShutdownSidecarAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task RunAsync_DoesNotDrain_WhenTheSidecarNeverBecomesAvailable()
    {
        _daprClient.WaitForSidecarAsync(Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException("sidecar unreachable"));
        var drain = new RecordingDrain();

        await CreateRunner(drain).RunAsync();

        Assert.False(drain.Drained);
    }

    private sealed class RecordingDrain(Action? onDrain = null) : IDrainBeforeExit
    {
        public bool Drained { get; private set; }
        public CancellationToken Token { get; private set; }

        public Task DrainAsync(CancellationToken ct)
        {
            Drained = true;
            Token = ct;
            onDrain?.Invoke();
            return Task.CompletedTask;
        }
    }

    private JobRunner CreateRunner(params IDrainBeforeExit[] drains)
    {
        var provider = new ServiceCollection().AddSingleton(_job).BuildServiceProvider();
        var registration = new JobRegistration(typeof(IJob), _options);
        return new JobRunner(_daprClient,
            new JobRun(provider.GetRequiredService<IServiceScopeFactory>(), registration, _loggerFactory),
            registration, _loggerFactory, drains);
    }
}
