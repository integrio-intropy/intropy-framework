using System.Diagnostics;
using Dapr.Client;
using Grpc.Core;
using Intropy.Framework.Hosting.Jobs;
using Intropy.Framework.Hosting.Test.Messaging;
using Intropy.Framework.Testing.Delivery;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NSubstitute;

namespace Intropy.Framework.Hosting.Test.Jobs;

/// <summary>
/// A job run on triggers, through a real host and app callback: each trigger of its input binding
/// starts one run in a new scope, a trigger during a run is skipped, and stopping the host cancels
/// the run in progress.
/// </summary>
public class TriggeredJobServiceTests
{
    private readonly int _port = AppCallbackDelivery.AvailablePort();
    private readonly string _jobName = $"triggered-{Guid.NewGuid():N}";
    private readonly DaprClient _daprClient = Substitute.For<DaprClient>();
    private readonly RunLog _log = new();

    private string Binding => $"{_jobName}-trigger";

    [Fact]
    public async Task EachTrigger_RunsTheJobOnce_InANewScope_WithoutWaitingForTheSidecar()
    {
        using var host = Host();
        var component = host.RunComponentAsync();
        using var client = new AppCallbackClient(_port);
        await client.WaitUntilListeningAsync();

        await client.TriggerAsync(Binding);
        await _log.WaitForRunsAsync(1);
        await client.TriggerAsync(Binding);
        await _log.WaitForRunsAsync(2);
        var bindings = await client.ListInputBindingsAsync();
        host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();

        Assert.Equal(0, await component.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.Equal([Binding], bindings.Bindings);
        Assert.Equal(2, _log.Jobs.Distinct().Count());
        Assert.Equal(2, _log.Dependencies.Distinct().Count());
        await _daprClient.DidNotReceive().WaitForSidecarAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task ATriggerDuringARun_IsSkipped()
    {
        _log.Hold();
        using var host = Host();
        var component = host.RunComponentAsync();
        using var client = new AppCallbackClient(_port);
        await client.WaitUntilListeningAsync();

        await client.TriggerAsync(Binding);
        await _log.WaitForRunsAsync(1);
        await client.TriggerAsync(Binding);
        _log.Release();
        await _log.WaitForEndedAsync(1);
        host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();
        await component.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Single(_log.Jobs);
    }

    [Fact]
    public async Task StoppingTheHost_InterruptsTheRunInProgress_AndExitsZero()
    {
        using var metrics = new MetricCapture();
        _log.Hold();
        using var host = Host();
        var component = host.RunComponentAsync();
        using var client = new AppCallbackClient(_port);
        await client.WaitUntilListeningAsync();
        await client.TriggerAsync(Binding);
        await _log.WaitForRunsAsync(1);

        host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();

        Assert.Equal(0, await component.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.True(_log.Cancelled);
        var run = Assert.Single(metrics.Of("intropy.job.runs", "intropy.job.name", _jobName));
        Assert.Equal("interrupted", run.Tags["intropy.job.outcome"]);
    }

    [Fact]
    public async Task AJobThatCannotBeComposed_StopsTheHostBeforeItServesTriggers()
    {
        using var host = Host(services => services.AddJob<UncomposableJob>(Configure));

        var exitCode = await host.RunComponentAsync().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(JobExitCodes.InfrastructureFailure, exitCode);
        using var client = new AppCallbackClient(_port);
        var refused = await Assert.ThrowsAsync<RpcException>(() => client.ListInputBindingsAsync());
        Assert.Equal(StatusCode.Unavailable, refused.StatusCode);
    }

    [Fact]
    public async Task TheRun_ContinuesTheTriggersTrace()
    {
        var traceId = ActivityTraceId.CreateRandom();
        var spanId = ActivitySpanId.CreateRandom();
        var stopped = new List<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "Intropy.Framework.Hosting",
            Sample = (ref _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => { lock (stopped) stopped.Add(activity); }
        };
        ActivitySource.AddActivityListener(listener);
        using var host = Host();
        var component = host.RunComponentAsync();
        using var client = new AppCallbackClient(_port);
        await client.WaitUntilListeningAsync();

        await client.TriggerAsync(Binding, $"00-{traceId}-{spanId}-01");
        await _log.WaitForEndedAsync(1);
        host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();
        await component.WaitAsync(TimeSpan.FromSeconds(10));

        Activity run;
        lock (stopped)
            run = Assert.Single(stopped, a => a.DisplayName == _jobName);
        Assert.Equal(traceId, run.TraceId);
        Assert.Equal(spanId, run.ParentSpanId);
    }

    private void Configure(JobOptions options)
    {
        options.JobName = _jobName;
        options.Mode = JobMode.Triggered;
        options.CallbackPort = _port;
    }

    private IHost Host(Action<IServiceCollection>? registerJob = null) =>
        new HostBuilder().ConfigureServices(services =>
        {
            services.AddSingleton(_daprClient);
            services.AddSingleton(_log);
            services.AddScoped<RunDependency>();
            if (registerJob is null)
                services.AddJob<RecordingJob>(Configure);
            else
                registerJob(services);
        }).Build();

    public sealed class RunDependency;

    public sealed class RecordingJob(RunLog log, RunDependency dependency) : IJob
    {
        public Task<RunSummary> ExecuteAsync(CancellationToken ct) => log.RunAsync(this, dependency, ct);
    }

    public sealed class MissingDependency;

    public sealed class UncomposableJob(MissingDependency dependency) : IJob
    {
        public MissingDependency Dependency { get; } = dependency;

        public Task<RunSummary> ExecuteAsync(CancellationToken ct) => Task.FromResult(RunSummary.Empty);
    }

    /// <summary>Records each run; while held, a run waits until released or cancelled.</summary>
    public sealed class RunLog
    {
        private readonly Lock _lock = new();
        private readonly List<RecordingJob> _jobs = [];
        private readonly List<RunDependency> _dependencies = [];
        private TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _ended;

        public RunLog() => _released.TrySetResult();

        public IReadOnlyList<RecordingJob> Jobs { get { lock (_lock) return [.. _jobs]; } }
        public IReadOnlyList<RunDependency> Dependencies { get { lock (_lock) return [.. _dependencies]; } }
        public bool Cancelled { get; private set; }

        public void Hold() => _released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Release() => _released.TrySetResult();

        public async Task<RunSummary> RunAsync(RecordingJob job, RunDependency dependency, CancellationToken ct)
        {
            lock (_lock)
            {
                _jobs.Add(job);
                _dependencies.Add(dependency);
            }
            try
            {
                await _released.Task.WaitAsync(ct);
                return RunSummary.Empty;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                Cancelled = true;
                throw;
            }
            finally
            {
                Interlocked.Increment(ref _ended);
            }
        }

        public Task WaitForRunsAsync(int count) => WaitUntilAsync(() => Jobs.Count >= count);

        public Task WaitForEndedAsync(int count) => WaitUntilAsync(() => Volatile.Read(ref _ended) >= count);

        private static async Task WaitUntilAsync(Func<bool> condition)
        {
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (!condition())
            {
                Assert.True(DateTime.UtcNow < deadline, "The condition was not met in time");
                await Task.Delay(10);
            }
        }
    }
}
