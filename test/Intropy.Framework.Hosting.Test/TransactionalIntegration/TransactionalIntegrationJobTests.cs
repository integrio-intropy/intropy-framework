using System.Diagnostics;
using Intropy.Framework.Adapters.File;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.TransactionalIntegration.Receive;
using Intropy.Framework.Blocks.TransactionalIntegration.Send;
using Intropy.Framework.Core.Configuration;
using Intropy.Framework.Core.Pipeline.Abstractions.Failures;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Blocks.TransactionalIntegration;
using Intropy.Framework.Hosting.FileSweeps;
using Intropy.Framework.Hosting.Sweeps;
using Intropy.Framework.Hosting.Jobs;
using Intropy.Framework.Hosting.TransactionalIntegration;
using Intropy.Framework.Testing.Adapters;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using NSubstitute;

namespace Intropy.Framework.Hosting.Test.TransactionalIntegration;

public class TransactionalIntegrationJobTests
{
    private const string SourceKey = "source";
    private static readonly ContextFactory<Context> NewContext = (metadata, isRetry) => new Context(metadata, isRetry);
    private static readonly FrameworkOptions Identity = new() { ComponentName = "test-integration", ServiceNamespace = "test" };

    private readonly IReceivePipeline<Context> _receivePipeline = Substitute.For<IReceivePipeline<Context>>();
    private readonly ILoggerFactory _loggerFactory = Substitute.For<ILoggerFactory>();

    /// <summary>The clock the sweep stamps the pickup time from, pinned so the test can assert it.</summary>
    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 10, 14, 6, 30, 0, TimeSpan.Zero));

    public TransactionalIntegrationJobTests()
    {
        var mockLogger = Substitute.For<ILogger>();
        _loggerFactory.CreateLogger(Arg.Any<string>()).Returns(mockLogger);
    }

    /// <summary>The readiness gate of the job <see cref="Lifecycle"/> built last.</summary>
    private InternalQueueReadinessGate? _gate;

    [Fact]
    public async Task ExecuteAsync_ShouldPublishEverySourceFile_AndCompleteItOnlyAfterPublishing()
    {
        // Verifies that each file goes through the receive pipeline while it is still in the
        // source, and is deleted only once the pipeline succeeded
        var source = new InMemoryFileAdapter().AddFile("file1.txt", "one").AddFile("file2.txt", "two");
        var presentWhilePublishing = new List<bool>();
        _receivePipeline.Execute(Arg.Any<SourceItem>(), Arg.Any<Context>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                var item = callInfo.Arg<SourceItem>();
                presentWhilePublishing.Add(source.Files.ContainsKey(item.Id));
                return (new StepResult<SourceItem>.Success(item), callInfo.Arg<Context>());
            });

        var summary = await Lifecycle(source).ExecuteAsync(CancellationToken.None);
        var firstContent = "one"u8.ToArray();

        Assert.Equal([true, true], presentWhilePublishing);
        Assert.Empty(source.Files);
        Assert.Equal(2, summary.Processed);
        await _receivePipeline.Received(1).Execute(
            Arg.Is<SourceItem>(item => item.Id == "file1.txt" && item.Data.SequenceEqual(firstContent)
                && item.Port == SourceKey),
            Arg.Any<Context>(), Arg.Any<bool>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task ExecuteAsync_GivesEachFileAFreshContextNamingTheSourceFileAndPort_AndWhenItWasReceived()
    {
        // Verifies that the receive pipeline sees the framework's source file, port and pickup-time
        // keys, the same keys extractors get, and that contexts are not shared between files
        var source = new InMemoryFileAdapter().AddFile("file1.txt", "one").AddFile("file2.txt", "two");
        var contexts = new List<Context>();
        _receivePipeline.Execute(Arg.Any<SourceItem>(), Arg.Any<Context>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                contexts.Add(callInfo.Arg<Context>());
                return (new StepResult<SourceItem>.Success(callInfo.Arg<SourceItem>()), callInfo.Arg<Context>());
            });

        await Lifecycle(source).ExecuteAsync(CancellationToken.None);

        Assert.Equal(["file1.txt", "file2.txt"], contexts.Select(c => c.Metadata[SourceContextKeys.FileName]));
        Assert.All(contexts, c => Assert.Equal(SourceKey, c.Metadata[SourceContextKeys.SourcePort]));
        // Stamped from the sweep's clock, before the file is read, so the send side has one stable
        // timestamp instead of the time at send.
        Assert.All(contexts, c => Assert.Equal(_time.GetUtcNow().ToString("O"),
            c.Metadata[SourceContextKeys.ReceivedAt]));
        Assert.NotSame(contexts[0], contexts[1]);
    }

    [Fact]
    public async Task ExecuteAsync_RunsEachFileAsItsOwnTrace()
    {
        // Verifies that the receive side traces files the same way extractors do: the receive
        // pipeline continues the file's own trace (whose root the sweep links to the job), so the
        // trace carries on through the queue
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "Intropy.Framework.Hosting",
            Sample = (ref _) => ActivitySamplingResult.AllDataAndRecorded
        };
        ActivitySource.AddActivityListener(listener);
        var source = new InMemoryFileAdapter().AddFile("file1.txt", "one");
        Activity? current = null;
        _receivePipeline.Execute(Arg.Any<SourceItem>(), Arg.Any<Context>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                current = Activity.Current;
                return (new StepResult<SourceItem>.Success(callInfo.Arg<SourceItem>()), callInfo.Arg<Context>());
            });

        await Lifecycle(source).ExecuteAsync(CancellationToken.None);

        await _receivePipeline.Received(1).Execute(Arg.Any<SourceItem>(), Arg.Any<Context>(), false,
            Arg.Any<CancellationToken>());
        Assert.NotNull(current);
        Assert.StartsWith("process ", current.DisplayName);
        Assert.Equal("file1.txt", current.GetTagItem("file.name"));
    }

    [Fact]
    public async Task ExecuteAsync_GivesTheReceivePipelineTheIntegrationsOwnContext()
    {
        // Verifies that an integration with its own context type gets it from its factory on the
        // receive side, with the framework's source file key set
        var source = new InMemoryFileAdapter().AddFile("file1.txt", "one");
        var receivePipeline = Substitute.For<IReceivePipeline<OrderContext>>();
        OrderContext? received = null;
        receivePipeline.Execute(Arg.Any<SourceItem>(), Arg.Do<OrderContext>(c => received = c), Arg.Any<bool>(),
                Arg.Any<CancellationToken>())
            .Returns(callInfo => (new StepResult<SourceItem>.Success(callInfo.Arg<SourceItem>()), callInfo.Arg<OrderContext>()));
        var services = new ServiceCollection();
        services.AddKeyedSingleton<IFileAdapter>(SourceKey, source);
        services.AddSourcePort(SourceKey);
        services.AddSingleton(Identity);
        services.AddSingleton(receivePipeline);
        var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        ContextFactory<OrderContext> factory = (metadata, isRetry) => new OrderContext(metadata, isRetry);
        var lifecycle = new TransactionalIntegrationJob<OrderContext>(
            new TransactionalIntegrationReceiver<OrderContext>(provider, Identity, factory, _loggerFactory),
            _loggerFactory);

        await lifecycle.ExecuteAsync(CancellationToken.None);

        Assert.NotNull(received);
        Assert.Equal("file1.txt", received.Metadata[SourceContextKeys.FileName]);
        Assert.False(received.IsRetry);
    }

    [Fact]
    public async Task ExecuteAsync_WithoutAReceivePipeline_FailsBeforeTouchingTheSource()
    {
        // Verifies that a misconfigured integration fails the run once, before any file is
        // listed, instead of failing every file
        var source = new InMemoryFileAdapter().AddFile("file1.txt", "one");
        var services = new ServiceCollection();
        services.AddKeyedSingleton<IFileAdapter>(SourceKey, source);
        services.AddSourcePort(SourceKey);
        services.AddSingleton(Identity);
        var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        var receiver = new TransactionalIntegrationReceiver<Context>(provider, Identity, NewContext, _loggerFactory);
        var lifecycle = new TransactionalIntegrationJob<Context>(receiver, _loggerFactory);

        await Assert.ThrowsAsync<InvalidOperationException>(() => lifecycle.ExecuteAsync(CancellationToken.None));

        Assert.True(source.Files.ContainsKey("file1.txt"));
    }

    [Fact]
    public async Task ExecuteAsync_WhenPublishingFails_KeepsTheSourceFileAndReportsTheFailure()
    {
        // Verifies that a file whose content never reached the queue is not completed
        var source = new InMemoryFileAdapter().AddFile("file1.txt", "one");
        _receivePipeline.Execute(Arg.Any<SourceItem>(), Arg.Any<Context>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(callInfo => (
                new StepResult<SourceItem>.TechnicalFailure(new TechnicalFailure(Description: "Queue unavailable")),
                callInfo.Arg<Context>()));

        var summary = await Lifecycle(source).ExecuteAsync(CancellationToken.None);

        Assert.True(source.Files.ContainsKey("file1.txt"));
        Assert.Equal(1, summary.Failed);
    }

    [Fact]
    public async Task ExecuteAsync_WhenTheSweepFails_FailsTheRunNamingThePort()
    {
        var source = Substitute.For<IFileAdapter>();
        source.ListAsync().Returns<Task<List<Adapters.Common.FileEntry>>>(
            _ => throw new InvalidOperationException("couldn't find output binding"));

        var error = await Assert.ThrowsAsync<InvalidOperationException>(
            () => Lifecycle(source).ExecuteAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10)));

        // The port's failure is isolated, so the run fails with the aggregated error naming the port.
        Assert.Equal("Component 'test-integration': sweeping source port(s) 'source' failed", error.Message);
        var inner = Assert.IsType<AggregateException>(error.InnerException);
        Assert.Equal("couldn't find output binding", Assert.Single(inner.InnerExceptions).Message);
    }

    [Fact]
    public async Task ExecuteAsync_WithArchiveCompletion_ArchivesThePublishedFile()
    {
        // Verifies that the configured completion is applied after publishing
        var source = new InMemoryFileAdapter().AddFile("file1.txt", "one");
        _receivePipeline.Execute(Arg.Any<SourceItem>(), Arg.Any<Context>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(callInfo => (new StepResult<SourceItem>.Success(callInfo.Arg<SourceItem>()), callInfo.Arg<Context>()));

        await Lifecycle(source, FileCompletion.Archive("archive")).ExecuteAsync(CancellationToken.None);

        Assert.False(source.Files.ContainsKey("file1.txt"));
        Assert.Equal("one", source.GetString("archive", "file1.txt"));
    }

    [Fact]
    public async Task ExecuteAsync_WhenTheHostCancels_StopsAndKeepsTheUnpublishedFile()
    {
        // Verifies that host cancellation ends the run: the interrupted file stays in the source
        var source = new InMemoryFileAdapter().AddFile("file1.txt", "one");
        using var cts = new CancellationTokenSource();
        _receivePipeline.Execute(Arg.Any<SourceItem>(), Arg.Any<Context>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns<Task<(StepResult<SourceItem>, Context)>>(async callInfo =>
            {
                await cts.CancelAsync();
                await Task.Delay(Timeout.Infinite, callInfo.Arg<CancellationToken>());
                throw new InvalidOperationException("unreachable");
            });

        var summary = await Lifecycle(source).ExecuteAsync(cts.Token).WaitAsync(TimeSpan.FromSeconds(10));

        Assert.True(source.Files.ContainsKey("file1.txt"));
        Assert.Equal(0, summary.Processed);
        Assert.Equal(0, summary.Failed);
    }

    [Fact]
    public async Task ExecuteAsync_ShouldCompleteSuccessfully_WhenNoSourceItemsExist()
    {
        // Verifies graceful handling when there are no source items to process
        var summary = await Lifecycle(new InMemoryFileAdapter()).ExecuteAsync(CancellationToken.None);

        Assert.Equal(0, summary.Failed);
        await _receivePipeline.DidNotReceiveWithAnyArgs().Execute(default!, default!, default);
    }

    [Fact]
    public async Task ExecuteAsync_SweepsOnlyOnceAProbeHasComeBack()
    {
        // Verifies the fix for files lost on a first deploy: the broker discards what is
        // published before the subscription has made its queue, so no file is published (and
        // deleted) until a probe has made the round trip
        var source = new InMemoryFileAdapter().AddFile("file1.txt", "one");
        var internalQueue = new LoopbackInternalQueue(() => _gate!, discardFirst: 2);
        var probesPublishedAtSweep = -1;
        _receivePipeline.Execute(Arg.Any<SourceItem>(), Arg.Any<Context>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                probesPublishedAtSweep = internalQueue.Published;
                return (new StepResult<SourceItem>.Success(callInfo.Arg<SourceItem>()), callInfo.Arg<Context>());
            });

        var summary = await Lifecycle(source, internalQueue: internalQueue).ExecuteAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(3, probesPublishedAtSweep);
        Assert.Equal(1, internalQueue.Delivered);
        Assert.Empty(source.Files);
        Assert.Equal(new RunSummary(Processed: 1, Failed: 0, Skipped: 0), summary);
    }

    [Fact]
    public async Task ExecuteAsync_AStaleProbeDoesNotUnlockTheSweep()
    {
        var source = new InMemoryFileAdapter().AddFile("file1.txt", "one");
        var internalQueue = new LoopbackInternalQueue(() => _gate!, deliverStaleFirst: true);
        var probesAtSweep = 0;
        _receivePipeline.Execute(Arg.Any<SourceItem>(), Arg.Any<Context>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                probesAtSweep = internalQueue.Published;
                return (new StepResult<SourceItem>.Success(call.Arg<SourceItem>()), call.Arg<Context>());
            });

        var summary = await Lifecycle(source, internalQueue: internalQueue).ExecuteAsync(CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(2, probesAtSweep);
        Assert.Empty(source.Files);
        Assert.Equal(new RunSummary(Processed: 1, Failed: 0, Skipped: 0), summary);
    }

    [Fact]
    public async Task ExecuteAsync_WhenTheInternalQueueNeverDelivers_TouchesNoFileAndFailsAsInfrastructure()
    {
        // Verifies that a missing internal queue (every probe discarded) leaves every file in
        // the source for the next run, and fails the run as an infrastructure failure
        var source = new InMemoryFileAdapter().AddFile("file1.txt", "one");
        var internalQueue = new LoopbackInternalQueue(() => _gate!, discardFirst: int.MaxValue);

        var job = Lifecycle(source, internalQueue: internalQueue, internalQueueReadyTimeout: TimeSpan.FromMilliseconds(300));
        await Assert.ThrowsAsync<InfrastructureUnavailableException>(
            () => job.ExecuteAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10)));

        Assert.True(source.Files.ContainsKey("file1.txt"));
        Assert.True(internalQueue.Published > 1);
        await _receivePipeline.DidNotReceive().Execute(Arg.Any<SourceItem>(), Arg.Any<Context>(), Arg.Any<bool>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task ExecuteAsync_WhenAProbePublishFails_PublishesAnother()
    {
        // Verifies that a broker briefly refusing publishes does not fail the run
        var source = new InMemoryFileAdapter().AddFile("file1.txt", "one");
        var internalQueue = new LoopbackInternalQueue(() => _gate!, failFirst: 1);
        _receivePipeline.Execute(Arg.Any<SourceItem>(), Arg.Any<Context>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(callInfo => (new StepResult<SourceItem>.Success(callInfo.Arg<SourceItem>()), callInfo.Arg<Context>()));

        var summary = await Lifecycle(source, internalQueue: internalQueue).ExecuteAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(1, summary.Processed);
        Assert.Equal(1, internalQueue.Delivered);
    }

    [Fact]
    public async Task ExecuteAsync_WhenTheHostCancelsWhileProbing_TouchesNoFile()
    {
        var source = new InMemoryFileAdapter().AddFile("file1.txt", "one");
        var internalQueue = new LoopbackInternalQueue(() => _gate!, discardFirst: int.MaxValue);
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));

        var job = Lifecycle(source, internalQueue: internalQueue);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => job.ExecuteAsync(cts.Token).WaitAsync(TimeSpan.FromSeconds(10)));

        Assert.True(source.Files.ContainsKey("file1.txt"));
    }

    /// <summary>An internal queue whose probes reach the readiness gate, the way the send side reports
    /// them once the queue exists: the first <c>discardFirst</c> probes are discarded, as a broker
    /// with no queue bound does, and the first <c>failFirst</c> publishes throw.</summary>
    private sealed class LoopbackInternalQueue(Func<InternalQueueReadinessGate> gate, int discardFirst = 0,
        int failFirst = 0, bool deliverStaleFirst = false) : IInternalQueueProbe
    {
        private int _attempts;
        private int _published;
        private int _delivered;

        internal int Published => _published;
        internal int Delivered => _delivered;

        public Task PublishProbeAsync(string probeId, CancellationToken ct)
        {
            if (Interlocked.Increment(ref _attempts) <= failFirst)
                throw new InvalidOperationException("Broker unreachable");
            if (Interlocked.Increment(ref _published) <= discardFirst)
                return Task.CompletedTask;

            // Delivered after the publish returns, as a broker would.
            _ = Task.Run(() =>
            {
                gate().Delivered(deliverStaleFirst && Published == 1 ? "probe-from-an-earlier-run" : probeId);
                Interlocked.Increment(ref _delivered);
            }, CancellationToken.None);
            return Task.CompletedTask;
        }
    }

    private TransactionalIntegrationJob<Context> Lifecycle(IFileAdapter source, FileCompletion? completion = null,
        IInternalQueueProbe? internalQueue = null, TimeSpan? internalQueueReadyTimeout = null)
    {
        var services = new ServiceCollection();
        services.AddKeyedSingleton(SourceKey, source);
        services.AddSourcePort(SourceKey, completion);
        services.AddSingleton(Identity);
        services.AddSingleton(_receivePipeline);
        services.AddSingleton<TimeProvider>(_time);
        var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

        var receiver = new TransactionalIntegrationReceiver<Context>(provider, Identity, NewContext, _loggerFactory);
        _gate = new InternalQueueReadinessGate(internalQueue, internalQueueReadyTimeout ?? TimeSpan.FromSeconds(10),
            TimeSpan.FromMilliseconds(50), _loggerFactory.CreateLogger("internalQueue"));
        return new TransactionalIntegrationJob<Context>(receiver, _loggerFactory, _gate);
    }

    public sealed record OrderContext(Dictionary<string, string> Metadata, bool IsRetry) : Context(Metadata, IsRetry);
}
