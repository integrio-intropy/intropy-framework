using System.Diagnostics;
using System.Text;
using Intropy.Framework.Adapters.File;
using Intropy.Framework.Hosting.Jobs;
using Intropy.Framework.Hosting.FileSweeps;
using Intropy.Framework.Hosting.Sweeps;
using Intropy.Framework.Testing.Adapters;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

namespace Intropy.Framework.Hosting.Test.FileSweeps;

/// <summary>
/// The component-neutral file sweep: a source file is completed (deleted, archived, or by a custom
/// completion) only after its handler reports it consumed or a duplicate; a failed, throwing, or
/// uncompletable file stays for the next run and is counted. The extractor's own sweep tests
/// cover cancellation and cleanup through the same code.
/// </summary>
public class FileSweepTests
{
    private const string SourceKey = "source";

    [Fact]
    public async Task SweepAsync_WithConsumedFile_DeletesItOnlyAfterTheHandlerReturns()
    {
        var source = new InMemoryFileAdapter().AddFile("order.json", "{}");
        var presentWhileHandling = false;

        var summary = await Sweep(source).SweepAsync((file, _) =>
        {
            presentWhileHandling = source.Files.ContainsKey(file.Name);
            return Task.FromResult(SweepOutcome.Consumed);
        }, CancellationToken.None);

        Assert.True(presentWhileHandling);
        Assert.Empty(source.Files);
        Assert.Equal(1, summary.Processed);
    }

    [Fact]
    public async Task SweepAsync_WithDuplicate_CompletesTheFileAndCountsItSkipped()
    {
        var source = new InMemoryFileAdapter().AddFile("order.json", "{}");

        var summary = await Sweep(source).SweepAsync((_, _) => Task.FromResult(SweepOutcome.Duplicate), CancellationToken.None);

        Assert.Empty(source.Files);
        Assert.Equal(1, summary.Skipped);
        Assert.Equal(0, summary.Failed);
    }

    [Fact]
    public async Task SweepAsync_WithAFileAStepCancelled_CompletesItCountsItSkipped_AndRecordsWhy()
    {
        var stopped = new List<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "Intropy.Framework.Hosting",
            Sample = (ref _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => { lock (stopped) stopped.Add(activity); }
        };
        ActivitySource.AddActivityListener(listener);
        var name = $"{Guid.NewGuid():N}-order.json";
        var source = new InMemoryFileAdapter().AddFile(name, "{}");
        var completion = new RecordingCompletion();

        var summary = await Sweep(source, completion)
            .SweepAsync((file, _) =>
            {
                file.CancelReason = "test order"; // as the framework's own handler records a step's reason
                return Task.FromResult(SweepOutcome.Cancelled);
            }, CancellationToken.None);

        Assert.Equal([(name, SweepOutcome.Cancelled)], completion.Completed);
        Assert.Equal(new RunSummary(Processed: 0, Failed: 0, Skipped: 1), summary);
        List<Activity> spans;
        lock (stopped) spans = [.. stopped];
        var item = spans.Single(a => (string?)a.GetTagItem("intropy.source.item") == name);
        Assert.Equal("cancelled", item.GetTagItem("intropy.sweep.outcome"));
        Assert.Equal("test order", item.GetTagItem("intropy.cancel_reason"));
        var settled = spans.Single(a => a.DisplayName == "Item.Settled" && a.ParentSpanId == item.SpanId);
        Assert.Equal("cancelled", settled.GetTagItem("intropy.item.outcome"));
        Assert.Equal("test order", settled.GetTagItem("intropy.cancel_reason"));
    }

    [Fact]
    public async Task SweepAsync_WithFailedOrThrowingHandler_KeepsTheFilesAndCountsThem()
    {
        var source = new InMemoryFileAdapter().AddFile("failed.json", "{}").AddFile("throws.json", "{}");

        var summary = await Sweep(source).SweepAsync((file, _) => file.Name == "throws.json"
            ? throw new InvalidOperationException("broken handler")
            : Task.FromResult(SweepOutcome.Failed), CancellationToken.None);

        Assert.Equal(2, source.Files.Count);
        Assert.Equal(2, summary.Failed);
    }

    [Fact]
    public async Task SweepAsync_WithArchiveCompletion_ArchivesTheContentThenDeletesTheSource()
    {
        var source = new InMemoryFileAdapter().AddFile("order.json", "{\"id\":1}");

        var summary = await Sweep(source, FileCompletion.Archive("archive"))
            .SweepAsync(async (file, _) =>
            {
                Assert.Equal("{\"id\":1}", Encoding.UTF8.GetString(await file.ReadAsync(_)));
                return SweepOutcome.Consumed;
            }, CancellationToken.None);

        Assert.Equal(1, summary.Processed);
        Assert.False(source.Files.ContainsKey("order.json"));
        Assert.Equal("{\"id\":1}", source.GetString("archive", "order.json"));
    }

    [Fact]
    public async Task SweepAsync_WithArchiveCompletion_ArchivesUnreadContentToo()
    {
        var source = new InMemoryFileAdapter().AddFile("order.json", "{\"id\":2}");

        await Sweep(source, FileCompletion.Archive("archive"))
            .SweepAsync((_, _) => Task.FromResult(SweepOutcome.Duplicate), CancellationToken.None);

        Assert.Equal("{\"id\":2}", source.GetString("archive", "order.json"));
    }

    [Fact]
    public async Task SweepAsync_WhenArchivingFails_KeepsTheSourceAndCountsAFailure()
    {
        var source = new InMemoryFileAdapter().AddFile("order.json", "{}");
        source.WriteException = new IOException("archive unavailable");

        var summary = await Sweep(source, FileCompletion.Archive("archive"))
            .SweepAsync((_, _) => Task.FromResult(SweepOutcome.Consumed), CancellationToken.None);

        Assert.Equal(1, summary.Failed);
        Assert.True(source.Files.ContainsKey("order.json"));
    }

    [Fact]
    public async Task SweepAsync_WithCustomCompletion_CompletesEachHandledFileWithItsOutcome()
    {
        var source = new InMemoryFileAdapter()
            .AddFile("new.json", "{}").AddFile("duplicate.json", "{}").AddFile("failed.json", "{}");
        var completion = new RecordingCompletion();

        await Sweep(source, completion).SweepAsync((file, _) => Task.FromResult(file.Name switch
        {
            "new.json" => SweepOutcome.Consumed,
            "duplicate.json" => SweepOutcome.Duplicate,
            _ => SweepOutcome.Failed
        }), CancellationToken.None);

        Assert.Equal([("new.json", SweepOutcome.Consumed), ("duplicate.json", SweepOutcome.Duplicate)],
            completion.Completed);
        Assert.Equal(3, source.Files.Count); // this completion leaves files in place
    }

    [Fact]
    public async Task SweepAsync_WhenCustomCompletionThrows_KeepsTheSourceAndCountsAFailure()
    {
        var source = new InMemoryFileAdapter().AddFile("order.json", "{}");

        var summary = await Sweep(source, new ThrowingCompletion())
            .SweepAsync((_, _) => Task.FromResult(SweepOutcome.Consumed), CancellationToken.None);

        Assert.Equal(0, summary.Processed);
        Assert.Equal(1, summary.Failed);
        Assert.True(source.Files.ContainsKey("order.json"));
    }

    [Fact]
    public async Task SweepAsync_GivesEachFileItsOwnScope()
    {
        var source = new InMemoryFileAdapter().AddFile("a.json", "{}").AddFile("b.json", "{}");
        var scopes = new List<ScopedMarker>();

        await Sweep(source, services: s => s.AddScoped<ScopedMarker>())
            .SweepAsync((file, _) =>
            {
                scopes.Add(file.Services.GetRequiredService<ScopedMarker>());
                return Task.FromResult(SweepOutcome.Consumed);
            }, CancellationToken.None);

        Assert.Equal(2, scopes.Count);
        Assert.NotSame(scopes[0], scopes[1]);
    }

    [Fact]
    public async Task SweepAsync_RecordsEachFileByOutcome_InTheCompletionSpansWords()
    {
        using var metrics = new MetricCapture();
        var port = $"metrics-port-{Guid.NewGuid()}";
        var source = new InMemoryFileAdapter()
            .AddFile("consumed.json", "{}").AddFile("rejected.json", "{}")
            .AddFile("duplicate.json", "{}").AddFile("failed.json", "{}");
        var collection = new ServiceCollection();
        collection.AddKeyedSingleton<IFileAdapter>(port, source);
        var sweep = new FileSweep(collection.BuildServiceProvider(), port, "sweep-test", FileCompletion.Delete,
            NullLoggerFactory.Instance);

        await sweep.SweepAsync((file, _) =>
        {
            if (file.Name == "rejected.json")
                file.IncidentRouted = true; // as the framework's own handler marks a routed incident
            return Task.FromResult(file.Name switch
            {
                "consumed.json" or "rejected.json" => SweepOutcome.Consumed,
                "duplicate.json" => SweepOutcome.Duplicate,
                _ => SweepOutcome.Failed
            });
        }, CancellationToken.None);

        // Files are counted on the metric every kind of source shares, and only there.
        var items = metrics.Of("intropy.sweep.items", "intropy.source.port", port);
        Assert.Equal(["completed", "duplicate", "failed", "rejected"],
            items.Select(i => (string)i.Tags["intropy.sweep.outcome"]!).Order());
        Assert.All(items, i =>
        {
            Assert.Equal(1, i.Value);
            Assert.Equal("sweep-test", i.Tags["intropy.component.name"]);
        });
        Assert.Empty(metrics.Of("intropy.sweep.files", "intropy.source.port", port));
    }

    [Fact]
    public async Task SweepAsync_WritesTheCompletionSpan_UnderTheFilesSpan_OnlyOnceTheFileIsCompleted()
    {
        var stopped = new List<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "Intropy.Framework.Hosting",
            Sample = (ref _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => { lock (stopped) stopped.Add(activity); }
        };
        ActivitySource.AddActivityListener(listener);
        var run = Guid.NewGuid().ToString("N");
        var source = new InMemoryFileAdapter()
            .AddFile($"{run}-consumed.json", "{}").AddFile($"{run}-rejected.json", "{}")
            .AddFile($"{run}-duplicate.json", "{}").AddFile($"{run}-failed.json", "{}");

        await Sweep(source).SweepAsync((file, _) =>
        {
            if (file.Name.EndsWith("-rejected.json", StringComparison.Ordinal))
                file.IncidentRouted = true; // as the framework's own handler marks a routed incident
            return Task.FromResult(file.Name.Split('-')[^1] switch
            {
                "consumed.json" or "rejected.json" => SweepOutcome.Consumed,
                "duplicate.json" => SweepOutcome.Duplicate,
                _ => SweepOutcome.Failed
            });
        }, CancellationToken.None);

        List<Activity> spans;
        lock (stopped) spans = [.. stopped];
        Activity? SettledUnder(string name)
        {
            var file = spans.Single(a => (string?)a.GetTagItem("intropy.source.item") == $"{run}-{name}");
            return spans.SingleOrDefault(a => a.DisplayName == "Item.Settled" && a.ParentSpanId == file.SpanId);
        }

        Assert.Equal("completed", SettledUnder("consumed.json")?.GetTagItem("intropy.item.outcome"));
        Assert.Equal("rejected", SettledUnder("rejected.json")?.GetTagItem("intropy.item.outcome"));
        Assert.Equal("duplicate", SettledUnder("duplicate.json")?.GetTagItem("intropy.item.outcome"));
        Assert.Null(SettledUnder("failed.json")); // stays for the next run
        foreach (var settled in (List<Activity?>)[SettledUnder("consumed.json"), SettledUnder("rejected.json"), SettledUnder("duplicate.json")])
        {
            Assert.Equal("file", settled!.GetTagItem("intropy.item.kind"));
            Assert.Null(settled.GetTagItem("intropy.item.attempt"));
            Assert.Equal(ActivityStatusCode.Ok, settled.Status);
        }
    }

    [Fact]
    public async Task SweepAsync_WritesNoCompletionSpan_WhenCompletingTheFileFails()
    {
        var stopped = new List<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "Intropy.Framework.Hosting",
            Sample = (ref _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => { lock (stopped) stopped.Add(activity); }
        };
        ActivitySource.AddActivityListener(listener);
        var name = $"{Guid.NewGuid():N}-uncompletable.json";
        var source = new InMemoryFileAdapter().AddFile(name, "{}");

        await Sweep(source, new ThrowingCompletion())
            .SweepAsync((_, _) => Task.FromResult(SweepOutcome.Consumed), CancellationToken.None);

        List<Activity> spans;
        lock (stopped) spans = [.. stopped];
        var file = spans.Single(a => (string?)a.GetTagItem("intropy.source.item") == name);
        Assert.DoesNotContain(spans, a => a.DisplayName == "Item.Settled" && a.ParentSpanId == file.SpanId);
    }

    private static FileSweep Sweep(
        InMemoryFileAdapter source,
        FileCompletion? completion = null,
        Action<IServiceCollection>? services = null)
    {
        var collection = new ServiceCollection();
        collection.AddKeyedSingleton<IFileAdapter>(SourceKey, source);
        services?.Invoke(collection);
        var provider = collection.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        return new FileSweep(provider, SourceKey, "sweep-test", completion ?? FileCompletion.Delete, NullLoggerFactory.Instance);
    }

    private sealed class ScopedMarker;

    private sealed class RecordingCompletion : FileCompletion
    {
        public List<(string, SweepOutcome)> Completed { get; } = [];

        public override Task CompleteAsync(IFileAdapter source, SweptFile file, SweepOutcome outcome)
        {
            Completed.Add((file.Name, outcome));
            return Task.CompletedTask;
        }
    }

    private sealed class ThrowingCompletion : FileCompletion
    {
        public override Task CompleteAsync(IFileAdapter source, SweptFile file, SweepOutcome outcome) =>
            throw new IOException("target unavailable");
    }
}
