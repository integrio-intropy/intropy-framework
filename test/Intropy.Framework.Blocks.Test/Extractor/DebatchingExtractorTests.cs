using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using CloudNative.CloudEvents;
using Intropy.Contracts.BusinessIncidentService;
using Intropy.Contracts.IdempotencyService;
using Intropy.Framework.Adapters.Common;
using Intropy.Framework.Adapters.File;
using Intropy.Framework.Blocks.Extractor;
using Intropy.Framework.Blocks.Extractor.Steps;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.Shared.Steps;
using Intropy.Framework.Core.Configuration;
using Intropy.Framework.Core.Pipeline.Abstractions.Failures;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Action = Intropy.Contracts.IdempotencyService.Action;

namespace Intropy.Framework.Blocks.Test.Extractor;

/// <summary>One line of a test file: its text, and the problems found while splitting it.</summary>
public sealed record Line(string Text, IReadOnlyList<string> Errors);

/// <summary>
/// A whole debatching extractor over a small line-based file: each line is an item, a line starting
/// with <c>!</c> does not parse, and a line reading <c>reject</c> fails validation.
/// </summary>
public sealed class DebatchingExtractorTests : IDisposable
{
    private static readonly DateTimeOffset Time = new(2026, 12, 1, 8, 0, 0, TimeSpan.Zero);

    private readonly IBusinessIncidentServiceClient _incidents = Substitute.For<IBusinessIncidentServiceClient>();
    private readonly IIdempotencyServiceClient _idempotency = Substitute.For<IIdempotencyServiceClient>();
    private readonly ServiceProvider _provider;
    private readonly RecordingSender _sender = new();

    public DebatchingExtractorTests()
    {
        _idempotency.GetStatusAsync(Arg.Any<MessageInfo>())
            .ReturnsForAnyArgs(Task.FromResult(new StatusResponse(Action.Proceed, Reason.NoPreviousData)));

        var services = new ServiceCollection();
        services.AddSingleton(_incidents);
        services.AddSingleton(_idempotency);
        services.AddLogging();
        services.AddIntropyFramework(conf =>
        {
            conf.ComponentName = "lines";
            conf.ServiceNamespace = "example";
        });
        _provider = services.BuildServiceProvider();
    }

    public void Dispose() => _provider.Dispose();

    private DebatchingExtractorBuilder<string, Line, string, Context> Builder(string? port = null)
    {
        ContextFactory<Context> factory = (metadata, isRetry) => new Context(metadata, isRetry);
        var builder = port is null
            ? DebatchingExtractorBuilder<string, Line, string, Context>.Create("lines.Process", _provider, factory)
            : DebatchingExtractorBuilder<string, Line, string, Context>.Create("lines.Process", _provider, factory,
                port);
        return builder
            .WithDeserializer(new TextDeserializer())
            .Debatch((text, _) => text.Split('\n').Select(line => new DebatchedItem<Line>(
                new Line(line.TrimStart('!'), line.StartsWith('!') ? ["does not parse"] : []),
                Key: $"line {line.TrimStart('!')}",
                Metadata: new Dictionary<string, string> { ["line_text"] = line })))
            .WithValidator(new LineValidator())
            .WithTransformer(new LineTransformer())
            .WithSerializer(new CloudEventSerializeStep<string, Context>(s => s, _ => Time))
            .WithSender(_sender)
            .WithBusinessIncidents(c => c.Metadata.GetValueOrDefault(DebatchContextKeys.ItemKey, "file"), _ => "lines");
    }

    private static ReadOnlyMemory<byte> File(string text) => Encoding.UTF8.GetBytes(text);

    private static Context FileContext(string name = "lines-1.txt") => new(new Dictionary<string, string>
    {
        [SourceContextKeys.FileName] = name,
        [SourceContextKeys.ReceivedAt] = "2026-12-01T08:00:00.0000000Z"
    });

    private List<BusinessIncidentData> Incidents() =>
    [
        .. _incidents.ReceivedCalls()
            .Where(c => c.GetMethodInfo().Name == nameof(IBusinessIncidentServiceClient.Trigger))
            .Select(c => (BusinessIncidentData)c.GetArguments()[3]!)
    ];

    [Fact]
    public async Task EveryItemPublished_TheFileSucceeds_WithOneEventPerItemInFileOrder()
    {
        var run = await Builder().Build().Execute(File("a\nb\nc"), FileContext());

        var success = Assert.IsType<StepResult<IReadOnlyList<CloudEvent>>.Success>(run.Result);
        Assert.Equal(["a", "b", "c"], success.Value.Select(e => (string)e.Data!));
        Assert.Equal(["a", "b", "c"], _sender.Published.Select(e => (string)e.Data!));
        Assert.Equal(3, run.Items.Count);
        Assert.Empty(Incidents());
    }

    [Fact]
    public async Task AnItemFailingValidation_RaisesOneIncidentForThatItem_AndTheRestArePublished()
    {
        var run = await Builder().Build().Execute(File("a\nreject\nc"), FileContext());

        var routed = Assert.IsType<StepResult<IReadOnlyList<CloudEvent>>.RoutedIncident>(run.Result);
        Assert.Equal("1 of 3 items raised business incidents", routed.Description);
        Assert.Equal(["a", "c"], _sender.Published.Select(e => (string)e.Data!));
        var incident = Assert.Single(Incidents());
        Assert.Equal("1", incident.Context![DebatchContextKeys.ItemIndex]);
        Assert.Equal("line reject", incident.Context[DebatchContextKeys.ItemKey]);
        Assert.Equal("3", incident.Context[DebatchContextKeys.ItemCount]);
    }

    [Fact]
    public async Task AnErrorFoundWhileSplitting_TravelsOnTheItem_AndFailsOnlyThatItem()
    {
        var run = await Builder().Build().Execute(File("a\n!b\nc"), FileContext());

        Assert.IsType<StepResult<IReadOnlyList<CloudEvent>>.RoutedIncident>(run.Result);
        Assert.Equal("Line 'b': does not parse", Assert.Single(Incidents()).Description);
        Assert.Equal(["a", "c"], _sender.Published.Select(e => (string)e.Data!));
    }

    [Fact]
    public async Task EachItemHasAContextOfItsOwn_WithTheFilesMetadata_AndItsOwn()
    {
        var run = await Builder().Build().Execute(File("a\nb"), FileContext());

        var (_, first) = run.Items[0];
        var (_, second) = run.Items[1];
        Assert.NotSame(first, second);
        Assert.Equal("lines-1.txt", first.Metadata[SourceContextKeys.FileName]);
        Assert.Equal("a", first.Metadata["line_text"]);
        Assert.Equal("b", second.Metadata["line_text"]);
        Assert.Equal("0", first.Metadata[DebatchContextKeys.ItemIndex]);
        Assert.Equal("1", second.Metadata[DebatchContextKeys.ItemIndex]);
        Assert.DoesNotContain("line_text", run.Context.Metadata.Keys);
    }

    [Fact]
    public async Task ADebatchThatThrows_RaisesOneIncidentForTheFile()
    {
        var pipeline = Builder()
            .Debatch((Func<string, IEnumerable<Line>>)(_ => throw new FormatException("not a lines file")))
            .Build();

        var run = await pipeline.Execute(File("a\nb"), FileContext());

        Assert.IsType<StepResult<IReadOnlyList<CloudEvent>>.RoutedIncident>(run.Result);
        Assert.Empty(run.Items);
        Assert.Contains("not a lines file", Assert.Single(Incidents()).Description, StringComparison.Ordinal);
        Assert.Empty(_sender.Published);
    }

    [Fact]
    public async Task AFileWithNoItems_IsCompleted_WithNothingPublished()
    {
        var run = await Builder().Debatch(_ => []).Build().Execute(File("ignored"), FileContext());

        var success = Assert.IsType<StepResult<IReadOnlyList<CloudEvent>>.Success>(run.Result);
        Assert.Empty(success.Value);
        Assert.Empty(_sender.Published);
    }

    [Fact]
    public async Task ARetriableBatchStepFailure_KeepsTheFile_AndPublishesNothing()
    {
        var run = await Builder().WithBatchExtractor(new ThrowingLookup()).Build()
            .Execute(File("a\nb\nc"), FileContext());

        var failure = Assert.IsType<StepResult<IReadOnlyList<CloudEvent>>.TechnicalFailure>(run.Result);
        Assert.StartsWith("3 of 3 items are not done", failure.Value.Description, StringComparison.Ordinal);
        Assert.Empty(_sender.Published);
        // A business batch step raises an incident per item, every time the file is tried.
        Assert.Equal(3, Incidents().Count);
    }

    [Fact]
    public async Task ATechnicalBatchStepFailure_KeepsTheFile_WithoutRaisingIncidents()
    {
        var run = await Builder().WithBatchExtractor(new ThrowingTechnicalLookup()).Build()
            .Execute(File("a\nb\nc"), FileContext());

        Assert.IsType<StepResult<IReadOnlyList<CloudEvent>>.TechnicalFailure>(run.Result);
        Assert.Empty(_sender.Published);
        Assert.Empty(Incidents());
    }

    [Fact]
    public async Task EachItemIsCheckedForIdempotencyWithItsOwnKey_PerPort()
    {
        var pipeline = Builder("lines-in")
            .WithIdempotency((line, _) => line.Text, (_, _) => Time)
            .Build();

        await pipeline.Execute(File("a\nb"), FileContext());

        var ids = _idempotency.ReceivedCalls()
            .Where(c => c.GetMethodInfo().Name == nameof(IIdempotencyServiceClient.GetStatusAsync))
            .Select(c => ((MessageInfo)c.GetArguments()[0]!).Id)
            .Order(StringComparer.Ordinal);
        Assert.Equal(["lines-in:a", "lines-in:b"], ids);
        Assert.Equal(2, _idempotency.ReceivedCalls()
            .Count(c => c.GetMethodInfo().Name == nameof(IIdempotencyServiceClient.CommitAsync)));
    }

    [Fact]
    public async Task ADuplicateItemIsSkipped_AndTheRestOfTheFileGoesOn()
    {
        _idempotency.GetStatusAsync(Arg.Is<MessageInfo>(m => m.Id == "b"))
            .Returns(Task.FromResult(new StatusResponse(Action.Ignore, Reason.SameData)));
        var pipeline = Builder().WithIdempotency((line, _) => line.Text, (_, _) => Time).Build();

        var run = await pipeline.Execute(File("a\nb\nc"), FileContext());

        Assert.IsType<StepResult<IReadOnlyList<CloudEvent>>.Success>(run.Result);
        Assert.IsType<StepResult<CloudEvent>.Cancelled>(run.Items[1].Result);
        Assert.Equal(["a", "c"], _sender.Published.Select(e => (string)e.Data!));
    }

    [Fact]
    public async Task WithParallelism_ItemsFinishInAnyOrder_ButTheBatchSenderAndTheResultsKeepFileOrder()
    {
        var batchSender = new RecordingBatchSender();
        var lines = Enumerable.Range(0, 20).Select(i => $"item{i:D2}").ToList();
        var pipeline = Builder()
            .WithExtractor(new ReverseDelay())
            .WithBatchSender(batchSender)
            .WithParallelism(4)
            .Build();

        var run = await pipeline.Execute(File(string.Join('\n', lines)), FileContext());

        Assert.IsType<StepResult<IReadOnlyList<CloudEvent>>.Success>(run.Result);
        Assert.Equal(lines, Assert.Single(batchSender.Calls).Select(e => (string)e.Data!));
        Assert.Equal(lines, run.Items.Select(i => (string)((StepResult<CloudEvent>.Success)i.Result).Value.Data!));
    }

    [Fact]
    public async Task TheLastSenderConfiguredWins()
    {
        var batchSender = new RecordingBatchSender();

        await Builder().WithBatchSender(batchSender).WithSender(_sender).Build().Execute(File("a"), FileContext());

        Assert.Empty(batchSender.Calls);
        Assert.Single(_sender.Published);
    }

    [Fact]
    public async Task ARunOfAKeptFile_PublishesItsItemsWithTheSameIds()
    {
        _sender.FailOn = "c";
        var first = await Builder().Build().Execute(File("a\nb\nc"), FileContext());
        Assert.IsType<StepResult<IReadOnlyList<CloudEvent>>.TechnicalFailure>(first.Result);
        var firstIds = first.Items.Select(i => i.Context.Metadata[DebatchContextKeys.EventId]).ToList();

        _sender.FailOn = null;
        var second = await Builder().Build().Execute(File("a\nb\nc"), FileContext());

        Assert.IsType<StepResult<IReadOnlyList<CloudEvent>>.Success>(second.Result);
        Assert.Equal(firstIds, second.Items.Select(i => ((StepResult<CloudEvent>.Success)i.Result).Value.Id));
        // The first run published a and b, and the second publishes them again with the same ids.
        Assert.Equal(_sender.Published.Take(2).Select(e => e.Id), _sender.Published.Skip(2).Take(2).Select(e => e.Id));
        Assert.Equal(3, firstIds.Distinct().Count());
        Assert.All(firstIds, id => Assert.True(Guid.TryParse(id, out var guid) && guid.Version == 8));
    }

    [Fact]
    public async Task AFileWithOtherContentOrAnotherName_GetsOtherIds()
    {
        var pipeline = Builder().Build();

        var original = await pipeline.Execute(File("a\nb"), FileContext());
        var changed = await pipeline.Execute(File("a\nB"), FileContext());
        var renamed = await pipeline.Execute(File("a\nb"), FileContext("lines-2.txt"));

        var id = (DebatchingExtractorResult<Context> run) => run.Items[0].Context.Metadata[DebatchContextKeys.EventId];
        Assert.NotEqual(id(original), id(changed));
        Assert.NotEqual(id(original), id(renamed));
    }

    [Fact]
    public async Task WithEventId_TheSameKeyGivesTheSameId_InAnyFile()
    {
        var pipeline = Builder().WithEventId((line, _) => line.Text).Build();

        var first = await pipeline.Execute(File("a\nb"), FileContext());
        var second = await pipeline.Execute(File("x\na"), FileContext("lines-2.txt"));

        Assert.Equal(first.Items[0].Context.Metadata[DebatchContextKeys.EventId],
            second.Items[1].Context.Metadata[DebatchContextKeys.EventId]);
    }

    [Fact]
    public async Task ThePortIsStampedOnEveryEvent()
    {
        await Builder("lines-in").Build().Execute(File("a\nb"), FileContext());

        Assert.All(_sender.Published, e => Assert.Equal("lines-in", e[CloudEventExtensionKeys.SourcePort]));
    }

    [Fact]
    public async Task SeveralItemIncidents_ShareOneArchiveCopyOfTheFile()
    {
        var store = new CountingStore();
        var pipeline = Builder()
            .WithArchive(new ArchivePolicy("lines", store, ArchiveMode.OnIncident, null, TimeProvider.System))
            .WithParallelism(3)
            .Build();

        await pipeline.Execute(File("reject\n!b\nreject"), FileContext());

        Assert.Equal(1, store.Writes);
        var refs = Incidents().Select(i => i.Context![ArchiveContextKeys.IncidentDataRef]).Distinct();
        Assert.Equal(Assert.Single(store.Files).Key, Assert.Single(refs));
    }

    [Fact]
    public void TheClaimCheck_WithABatchSenderThatDeclaresNoEnvelope_IsRejectedWhenBuilt()
    {
        var builder = Builder()
            .WithBatchSender(new RecordingBatchSender())
            .WithClaimCheck(new CountingStore(), ClaimCheckPolicy.Always);

        var e = Assert.Throws<InvalidOperationException>(() => builder.Build());
        Assert.Contains(nameof(CloudEventBatchSendStep<Context>), e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheClaimCheck_WithABatchSender_SettlesEachItemsPayloadBeforeTheCall()
    {
        var store = new CountingStore();
        var sender = new EnvelopeBatchSender();

        var run = await Builder().WithBatchSender(sender).WithClaimCheck(store, ClaimCheckPolicy.Always).Build()
            .Execute(File("a\nb"), FileContext());

        Assert.IsType<StepResult<IReadOnlyList<CloudEvent>>.Success>(run.Result);
        var sent = Assert.Single(sender.Calls);
        Assert.Equal(2, sent.Count);
        Assert.All(sent, e =>
        {
            Assert.Null(e.Data);
            Assert.Equal("urn:example:lines", e.Source!.ToString());
            var key = Assert.IsType<string>(e[CloudEventExtensionKeys.DataRef]);
            Assert.Contains(e.Id!, key, StringComparison.Ordinal);
        });
        Assert.Equal(2, store.Writes);
    }

    [Fact]
    public async Task ABatchSender_GetsEachEventCarryingItsOwnItemsTrace()
    {
        var stopped = new ConcurrentBag<Activity>();
        using var parent = new Activity("test").SetIdFormat(ActivityIdFormat.W3C).Start();
        var trace = parent.TraceId;
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name.StartsWith("Intropy.Framework.", StringComparison.Ordinal),
            Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
                options.TraceId == trace ? ActivitySamplingResult.AllDataAndRecorded : ActivitySamplingResult.None,
            ActivityStopped = stopped.Add
        };
        ActivitySource.AddActivityListener(listener);
        var sender = new RecordingBatchSender();

        await Builder().WithBatchSender(sender).Build().Execute(File("a\nb"), FileContext());

        var items = stopped.Where(s => s.DisplayName == "Pipeline.lines.Process.Item").Select(s => s.Id).ToHashSet();
        var carried = Assert.Single(sender.Calls).Select(e => (string?)e["traceparent"]).ToList();
        Assert.Equal(2, items.Count);
        Assert.Equal(items, carried.ToHashSet());
    }

    [Fact]
    public async Task EachItemHasASpanUnderTheFiles_AndABatchCallIsTracedUnderTheFileToo()
    {
        var stopped = new ConcurrentBag<Activity>();
        using var parent = new Activity("test").SetIdFormat(ActivityIdFormat.W3C).Start();
        var trace = parent.TraceId;
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name.StartsWith("Intropy.Framework.", StringComparison.Ordinal),
            Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
                options.TraceId == trace ? ActivitySamplingResult.AllDataAndRecorded : ActivitySamplingResult.None,
            ActivityStopped = stopped.Add
        };
        ActivitySource.AddActivityListener(listener);

        await Builder().WithBatchSender(new RecordingBatchSender()).Build().Execute(File("a\nb"), FileContext());

        var file = Assert.Single(stopped, s => s.DisplayName == "Pipeline.lines.Process");
        var items = stopped.Where(s => s.DisplayName == "Pipeline.lines.Process.Item").ToList();
        Assert.Equal(2, items.Count);
        Assert.All(items, item => Assert.Equal(file.SpanId, item.ParentSpanId));
        var call = Assert.Single(stopped, s => s.DisplayName == "Step.BatchSend" && s.ParentSpanId == file.SpanId);
        Assert.Equal(2, call.Links.Count());
    }

    private sealed class TextDeserializer : DeserializeStep<string, Context>
    {
        public override Task<(BusinessStepResult<string> Result, Context Context)> ExecuteAsync(
            ReadOnlyMemory<byte> input, Context context, CancellationToken ct) =>
            Task.FromResult<(BusinessStepResult<string>, Context)>(
                (new BusinessStepResult<string>.Success(Encoding.UTF8.GetString(input.Span)), context));
    }

    private sealed class LineValidator : ValidateStep<Line, Context>
    {
        public override Task<(BusinessStepResult<Line> Result, Context Context)> ExecuteAsync(Line input,
            Context context, CancellationToken ct)
        {
            BusinessStepResult<Line> result = input switch
            {
                { Errors.Count: > 0 } => Reject($"Line '{input.Text}': {string.Join(", ", input.Errors)}"),
                { Text: "reject" } => Reject("Line rejected"),
                _ => new BusinessStepResult<Line>.Success(input)
            };
            return Task.FromResult((result, context));
        }

        private static BusinessStepResult<Line> Reject(string description) =>
            new BusinessStepResult<Line>.Failure(new BusinessIncidentData { Description = description },
                Retriable: false);
    }

    private sealed class LineTransformer : TransformStep<Line, string, Context>
    {
        public override Task<(TechnicalStepResult<string> Result, Context Context)> ExecuteAsync(Line input,
            Context context, CancellationToken ct) =>
            Task.FromResult<(TechnicalStepResult<string>, Context)>(
                (new TechnicalStepResult<string>.Success(input.Text), context));
    }

    /// <summary>Delays later items less, so items finish in roughly reverse order.</summary>
    private sealed class ReverseDelay : ExtractStep<Line, Context>
    {
        public override async Task<(BusinessStepResult<Line> Result, Context Context)> ExecuteAsync(Line input,
            Context context, CancellationToken ct)
        {
            await Task.Delay((20 - int.Parse(input.Text[4..], System.Globalization.CultureInfo.InvariantCulture)) * 2, ct);
            return (new BusinessStepResult<Line>.Success(input), context);
        }
    }

    private sealed class ThrowingLookup : BatchExtractStep<Line, Context>
    {
        public override Task<IReadOnlyList<StepResult<Line>>> ExecuteBatchAsync(
            IReadOnlyList<(Line Value, Context Context)> entries, CancellationToken ct) =>
            throw new HttpRequestException("lookup unavailable");
    }

    private sealed class ThrowingTechnicalLookup : TechnicalBatchExtractStep<Line, Context>
    {
        public override Task<IReadOnlyList<StepResult<Line>>> ExecuteBatchAsync(
            IReadOnlyList<(Line Value, Context Context)> entries, CancellationToken ct) =>
            throw new HttpRequestException("lookup unavailable");
    }

    private sealed class RecordingSender : SendStep<Context>
    {
        private readonly List<CloudEvent> _published = [];

        public string? FailOn { get; set; }

        public IReadOnlyList<CloudEvent> Published
        {
            get
            {
                lock (_published) return [.. _published];
            }
        }

        public override Task<(TechnicalStepResult<CloudEvent> Result, Context Context)> ExecuteAsync(
            CloudEvent input, Context context, CancellationToken ct)
        {
            if ((string?)input.Data == FailOn)
                return Task.FromResult<(TechnicalStepResult<CloudEvent>, Context)>(
                    (new TechnicalStepResult<CloudEvent>.Failure(new TechnicalFailure("broker unavailable")), context));
            lock (_published) _published.Add(input);
            return Task.FromResult<(TechnicalStepResult<CloudEvent>, Context)>(
                (new TechnicalStepResult<CloudEvent>.Success(input), context));
        }
    }

    private sealed class RecordingBatchSender : BatchSendStep<CloudEvent, Context>
    {
        public List<IReadOnlyList<CloudEvent>> Calls { get; } = [];

        public override Task<IReadOnlyList<StepResult<CloudEvent>>> ExecuteBatchAsync(
            IReadOnlyList<(CloudEvent Value, Context Context)> entries, CancellationToken ct)
        {
            Calls.Add([.. entries.Select(e => e.Value)]);
            return Task.FromResult<IReadOnlyList<StepResult<CloudEvent>>>(
                [.. entries.Select(e => (StepResult<CloudEvent>)new StepResult<CloudEvent>.Success(e.Value))]);
        }
    }

    private sealed class EnvelopeBatchSender : CloudEventBatchSendStep<Context>
    {
        private static readonly Uri Source = new("urn:example:lines");

        public List<IReadOnlyList<CloudEvent>> Calls { get; } = [];

        protected internal override (Uri Source, string Type)? EnvelopeDefaults => (Source, "example.line");

        public override Task<IReadOnlyList<StepResult<CloudEvent>>> ExecuteBatchAsync(
            IReadOnlyList<(CloudEvent Value, Context Context)> entries, CancellationToken ct)
        {
            Calls.Add([.. entries.Select(e => e.Value)]);
            return Task.FromResult<IReadOnlyList<StepResult<CloudEvent>>>(
                [.. entries.Select(e => (StepResult<CloudEvent>)new StepResult<CloudEvent>.Success(e.Value))]);
        }
    }

    private sealed class CountingStore : IFileAdapter
    {
        private int _writes;

        public ConcurrentDictionary<string, byte[]> Files { get; } = new(StringComparer.Ordinal);

        public int Writes => _writes;

        public Task WriteAsync(string fileName, byte[] content, string? basePathOverride = null,
            CancellationToken ct = default)
        {
            Interlocked.Increment(ref _writes);
            Files[fileName] = content;
            return Task.CompletedTask;
        }

        public Task<byte[]> GetContentAsync(string fileName, CancellationToken ct = default) =>
            Task.FromResult(Files[fileName]);

        public Task<List<FileEntry>> ListAsync(CancellationToken ct = default) => Task.FromResult(new List<FileEntry>());

        public Task DeleteAsync(string fileName, CancellationToken ct = default) => Task.CompletedTask;
    }
}
