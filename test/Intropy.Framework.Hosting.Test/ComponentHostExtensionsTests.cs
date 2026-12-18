using Dapr.Client;
using Intropy.Framework.Hosting.Jobs;
using Intropy.Framework.Hosting.Test.Loader;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NSubstitute;

namespace Intropy.Framework.Hosting.Test;

[Collection(ProcessStateCollection.Name)]
public class ComponentHostExtensionsTests
{
    [Fact]
    public async Task RunComponentAsync_StartsTheHostBeforeTheJobRuns()
    {
        var probe = new TelemetryProviderProbe();
        // OpenTelemetry's hosting integration creates its providers in a hosted service; a job
        // that runs before the host starts is never traced.
        var job = new ProbeJob(probe, _ => Task.FromResult(RunSummary.Empty));

        await BuildHost(job, probe).RunComponentAsync();

        Assert.True(job.HostWasStartedWhenJobRan);
    }

    [Fact]
    public async Task RunComponentAsync_DisposesTheHostAfterTheJob_SoTelemetryIsFlushed()
    {
        var probe = new TelemetryProviderProbe();
        var job = new ProbeJob(probe, _ => Task.FromResult(RunSummary.Empty));

        await BuildHost(job, probe).RunComponentAsync();

        Assert.True(probe.Stopped);
        Assert.True(probe.Disposed);
    }

    [Fact]
    public async Task RunComponentAsync_ReturnsTheRunnersExitCode()
    {
        var probe = new TelemetryProviderProbe();
        var job = new ProbeJob(probe, _ => throw new InvalidOperationException("job failed"));

        var exitCode = await BuildHost(job, probe).RunComponentAsync();

        Assert.Equal(JobExitCodes.JobFailure, exitCode);
        Assert.True(probe.Disposed);
    }

    [Fact]
    public async Task RunComponentAsync_CancelsTheJob_WhenTheHostIsAskedToStop()
    {
        var probe = new TelemetryProviderProbe();
        // SIGTERM reaches the job through the host's lifetime; host cancellation is a success.
        IHost? host = null;
        var job = new ProbeJob(probe, async ct =>
        {
            host!.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();
            await Task.Delay(Timeout.Infinite, ct);
            return RunSummary.Empty;
        });
        host = BuildHost(job, probe);

        var run = host.RunComponentAsync();
        var completed = await Task.WhenAny(run, Task.Delay(TimeSpan.FromSeconds(10)));

        Assert.Same(run, completed);
        Assert.Equal(JobExitCodes.Success, await run);
        Assert.True(probe.Disposed);
    }

    [Fact]
    public async Task RunComponentAsync_ReturnsInfrastructureFailure_WhenTheHostFailsToStart()
    {
        var probe = new TelemetryProviderProbe();
        var job = new ProbeJob(probe, _ => Task.FromResult(RunSummary.Empty));
        probe.FailOnStart = true;

        var exitCode = await BuildHost(job, probe).RunComponentAsync();

        Assert.Equal(JobExitCodes.InfrastructureFailure, exitCode);
        Assert.False(job.Ran);
        Assert.True(probe.Disposed);
    }

    [Fact]
    public async Task RunComponentAsync_ReturnsInfrastructureFailure_WhenTheJobCannotBeResolved()
    {
        // A misconfigured host must leave through the exit-code contract, not crash the process
        // with an unhandled resolution exception.
        var host = new HostBuilder()
            .ConfigureServices(services => services.AddJob<ProbeJob>())
            .Build();

        var exitCode = await host.RunComponentAsync();

        Assert.Equal(JobExitCodes.InfrastructureFailure, exitCode);
    }

    [Fact]
    public async Task RunComponentAsync_ReturnsInfrastructureFailure_BeforeTheHostStarts_WhenTheJobCannotBeComposed()
    {
        var probe = new TelemetryProviderProbe();
        var host = new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(Substitute.For<DaprClient>());
                services.AddSingleton(probe);
                services.AddHostedService(sp => sp.GetRequiredService<TelemetryProviderProbe>());
                // The job's dependency is not registered.
                services.AddJob<JobWithAMissingDependency>(options => options.JobName = "uncomposable-job");
            })
            .Build();

        var exitCode = await host.RunComponentAsync();

        Assert.Equal(JobExitCodes.InfrastructureFailure, exitCode);
        Assert.False(probe.Started);
    }

    [Fact]
    public async Task RunComponentAsync_RunsAHostWithoutAJob_UntilItIsAskedToStop()
    {
        var probe = new TelemetryProviderProbe();
        var host = BuildLongLivedHost(probe);

        var run = host.RunComponentAsync();
        await Task.Delay(TimeSpan.FromMilliseconds(100));
        Assert.False(run.IsCompleted);

        host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();
        var completed = await Task.WhenAny(run, Task.Delay(TimeSpan.FromSeconds(10)));

        Assert.Same(run, completed);
        Assert.Equal(0, await run);
        Assert.True(probe.Started);
        Assert.True(probe.Stopped);
        Assert.True(probe.Disposed);
    }

    [Fact]
    public async Task RunComponentAsync_StopsAHostWithoutAJob_WhenCancelled()
    {
        var probe = new TelemetryProviderProbe();
        using var cts = new CancellationTokenSource();

        var run = BuildLongLivedHost(probe).RunComponentAsync(cts.Token);
        await cts.CancelAsync();
        var completed = await Task.WhenAny(run, Task.Delay(TimeSpan.FromSeconds(10)));

        Assert.Same(run, completed);
        Assert.Equal(0, await run);
        Assert.True(probe.Disposed);
    }

    [Fact]
    public async Task RunComponentAsync_ReturnsTheProcessExitCode_ForAHostWithoutAJob()
    {
        try
        {
            // A component that stops itself on a fatal error (a loader whose routes cannot be
            // composed) sets the exit code before it stops the host.
            var probe = new TelemetryProviderProbe { OnStart = sp =>
            {
                Environment.ExitCode = 1;
                sp.GetRequiredService<IHostApplicationLifetime>().StopApplication();
            } };

            var exitCode = await BuildLongLivedHost(probe).RunComponentAsync()
                .WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(1, exitCode);
        }
        finally
        {
            Environment.ExitCode = 0;
        }
    }

    [Fact]
    public async Task RunComponentAsync_ReturnsInfrastructureFailure_WhenAHostWithoutAJobFailsToStart()
    {
        var probe = new TelemetryProviderProbe { FailOnStart = true };

        var exitCode = await BuildLongLivedHost(probe).RunComponentAsync();

        Assert.Equal(JobExitCodes.InfrastructureFailure, exitCode);
        Assert.True(probe.Disposed);
    }

    /// <summary>A host with no job, like a loader's or a gateway's.</summary>
    private static IHost BuildLongLivedHost(TelemetryProviderProbe probe) =>
        new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(probe);
                services.AddHostedService(sp =>
                {
                    probe.Services = sp;
                    return sp.GetRequiredService<TelemetryProviderProbe>();
                });
            })
            .Build();

    private static IHost BuildHost(ProbeJob job, TelemetryProviderProbe probe) =>
        new HostBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(Substitute.For<DaprClient>());
                // Stands in for OpenTelemetry's providers: created by a hosted service, flushed on disposal.
                services.AddSingleton(probe);
                services.AddHostedService(sp => sp.GetRequiredService<TelemetryProviderProbe>());
                services.AddSingleton(job);
                services.AddJob<ProbeJob>(options =>
                {
                    options.JobName = "host-test-job";
                    options.SidecarTimeout = TimeSpan.FromSeconds(1);
                    options.SidecarShutdownTimeout = TimeSpan.FromSeconds(1);
                });
            })
            .Build();

    private sealed class TelemetryProviderProbe : IHostedService, IAsyncDisposable
    {
        public bool FailOnStart { get; set; }
        public Action<IServiceProvider>? OnStart { get; init; }
        public IServiceProvider? Services { get; set; }
        public bool Started { get; private set; }
        public bool Stopped { get; private set; }
        public bool Disposed { get; private set; }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            if (FailOnStart)
                throw new InvalidOperationException("exporter misconfigured");
            Started = true;
            OnStart?.Invoke(Services!);
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            Stopped = true;
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            Disposed = true;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class MissingDependency;

    private sealed class JobWithAMissingDependency(MissingDependency dependency) : IJob
    {
        public MissingDependency Dependency { get; } = dependency;

        public Task<RunSummary> ExecuteAsync(CancellationToken ct) => Task.FromResult(RunSummary.Empty);
    }

    private sealed class ProbeJob(TelemetryProviderProbe probe, Func<CancellationToken, Task<RunSummary>> execute)
        : IJob
    {
        public bool Ran { get; private set; }
        public bool HostWasStartedWhenJobRan { get; private set; }

        public Task<RunSummary> ExecuteAsync(CancellationToken ct)
        {
            Ran = true;
            HostWasStartedWhenJobRan = probe.Started;
            return execute(ct);
        }
    }
}
