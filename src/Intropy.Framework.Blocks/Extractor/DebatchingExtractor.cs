using System.Diagnostics;
using CloudNative.CloudEvents;
using Intropy.Framework.Blocks.Common;
using Intropy.Framework.Blocks.Extractor.Steps;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.Shared.Batching;
using Intropy.Framework.Blocks.Shared.Steps;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Core.Pipeline.Core;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Blocks.Extractor;

/// <summary>
/// An extractor that splits each source file into items and publishes one CloudEvent per item. It
/// follows these steps:
/// <list type="number">
///   <item>Per file: Archive (optional, archive mode OnReceipt), Deserialize the file, Debatch it
///   into items. A file that fails here raises one business incident, as in an
///   <see cref="Extractor{TInput,TOutput,TCtx}"/>.</item>
///   <item>Per item, each in a context of its own: Extract(s), per item or for every item at once;
///   Validate; Idempotency check (optional); Transform; Serialize; Send, per item or for every item
///   at once; Record idempotency (optional); Archive incident (optional); Route business
///   incidents.</item>
/// </list>
/// Build one with <see cref="DebatchingExtractorBuilder{TBatch,TItem,TOutput,TCtx}"/>.
/// </summary>
/// <remarks>
/// <para>
/// The items' results fold into the file's one result (<see cref="DebatchingExtractorResult{TCtx}.Result"/>),
/// which decides what happens to the file. Any item not done — a technical failure, or a business
/// failure to be tried again — makes it a technical failure, so the file is kept and the next run
/// tries every item again. When every item is done, the file is completed: a routed incident when
/// some items raised incidents, a duplicate when every item was one, otherwise a success. A file
/// with no items is completed, with a warning.
/// </para>
/// <para>
/// Each item's event is published with an id that is the same on every run of the same file
/// (<see cref="DebatchContextKeys.EventId"/>), so the items a kept file publishes again carry the
/// ids they had the first time. A file with other content or another name gets other ids.
/// </para>
/// <para>
/// Items are processed in parallel up to the configured degree, and every batch step gets them in
/// file order. At a degree of 1, items are also published in file order, but an item that fails does
/// not stop the items after it.
/// </para>
/// <para>
/// The file has one pipeline span; each item has a span of its own under it, and each batch step's
/// call is a span under the file's, linked to every item it carried.
/// </para>
/// </remarks>
/// <typeparam name="TBatch">The file, deserialized.</typeparam>
/// <typeparam name="TItem">One item of the file.</typeparam>
/// <typeparam name="TOutput">The published payload of one item.</typeparam>
/// <typeparam name="TCtx">The context type, of the file and of each item.</typeparam>
public class DebatchingExtractor<TBatch, TItem, TOutput, TCtx> where TCtx : Context
{
    private readonly string _pipelineName;
    private readonly ILogger _logger;
    private readonly string _componentName;
    private readonly string? _sourcePort;
    private readonly ContextFactory<TCtx> _contextFactory;
    private readonly DeserializeStep<TBatch, TCtx> _deserializer;
    private readonly DebatchStep<TBatch, TItem, TCtx> _debatch;
    private readonly ExtractorChain<TItem, TCtx> _extractors;
    private readonly ValidateStep<TItem, TCtx> _validator;
    private readonly IdempotencyCheckStep<TItem, TCtx>? _idempotencyChecker;
    private readonly TransformStep<TItem, TOutput, TCtx> _transformer;
    private readonly SerializeStep<TOutput, TCtx> _serializer;
    private readonly ItemEnvelopeStamp<TCtx> _envelopeStamp;
    private readonly SendStep<TCtx>? _sender;
    private readonly BatchSendStep<CloudEvent, TCtx>? _batchSender;
    private readonly SendStep<TCtx>? _batchClaimCheck;
    private readonly IdempotencyRecordStep<CloudEvent, TCtx>? _idempotencyRecorder;
    private readonly DebatchIncidentTag<CloudEvent, TCtx> _incidentTag = new();
    private readonly BusinessIncidentRouteStep<CloudEvent, TCtx> _businessIncidentRouter;
    private readonly ArchivePolicy? _archive;
    private readonly int _degreeOfParallelism;
    private readonly Func<TItem, TCtx, string>? _eventKey;

    internal DebatchingExtractor(
        string pipelineName,
        ILogger logger,
        string componentName,
        string? sourcePort,
        ContextFactory<TCtx> contextFactory,
        DeserializeStep<TBatch, TCtx> deserializer,
        Func<TBatch, TCtx, IEnumerable<DebatchedItem<TItem>>> debatch,
        IReadOnlyList<(IExtractStep<TItem, TCtx>? PerItem, BatchExtractStep<TItem, TCtx>? Batch)> extractors,
        ValidateStep<TItem, TCtx> validator,
        IdempotencyCheckStep<TItem, TCtx>? idempotencyChecker,
        TransformStep<TItem, TOutput, TCtx> transformer,
        SerializeStep<TOutput, TCtx> serializer,
        SendStep<TCtx>? sender,
        BatchSendStep<CloudEvent, TCtx>? batchSender,
        SendStep<TCtx>? batchClaimCheck,
        IdempotencyRecordStep<CloudEvent, TCtx>? idempotencyRecorder,
        BusinessIncidentRouteStep<CloudEvent, TCtx> businessIncidentRouter,
        ArchivePolicy? archive,
        int degreeOfParallelism,
        Func<TItem, TCtx, string>? eventKey)
    {
        if ((sender is null) == (batchSender is null))
            throw new ArgumentException("Exactly one of a per-item sender and a batch sender must be given.");

        _pipelineName = pipelineName;
        _logger = logger;
        _componentName = componentName;
        _sourcePort = sourcePort;
        _contextFactory = contextFactory;
        _deserializer = deserializer;
        _debatch = new DebatchStep<TBatch, TItem, TCtx>(debatch);
        _extractors = new ExtractorChain<TItem, TCtx>(extractors);
        _validator = validator;
        _idempotencyChecker = idempotencyChecker;
        _transformer = transformer;
        _serializer = serializer;
        _envelopeStamp = new ItemEnvelopeStamp<TCtx>(sourcePort);
        _sender = sender;
        _batchSender = batchSender;
        _batchClaimCheck = batchClaimCheck;
        _idempotencyRecorder = idempotencyRecorder;
        _businessIncidentRouter = businessIncidentRouter;
        _archive = archive;
        _degreeOfParallelism = degreeOfParallelism;
        _eventKey = eventKey;
    }

    /// <summary>
    /// Runs one file through the pipeline, continuing the current trace.
    /// </summary>
    /// <param name="input">The raw bytes of the file, passed to the deserializer undecoded.</param>
    /// <param name="context">The file's context. Each item gets a context of its own, made by the
    /// context factory from a copy of this one's metadata.</param>
    /// <param name="ct">A cancellation token that can be used to abort the run.</param>
    /// <returns>The file's result, folded from its items', and each item's own.</returns>
    public async Task<DebatchingExtractorResult<TCtx>> Execute(ReadOnlyMemory<byte> input, TCtx context,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        using var fileSpan = PipelineTracing.StartPipelineActivity(_pipelineName);
        try
        {
            var (split, fileContext, _) = await Pipeline.Start(input, context, ct)
                .AddOptionalStep(ArchiveSteps.OnReceipt<TCtx>(_archive, _logger))
                .AddStep(_deserializer)
                .AddStep(_debatch);

            if (split is not StepResult<IReadOnlyList<DebatchedItem<TItem>>>.Success { Value: var items })
            {
                // The file failed before it was split: one incident for the whole file, as a
                // single-item extractor raises.
                var (result, finalContext, _) = await BatchPipeline
                    .Resume(Retype<IReadOnlyList<DebatchedItem<TItem>>, CloudEvent>(split, _ => new CloudEvent()),
                        fileContext, ct)
                    .AddOptionalFinalizer(ArchiveSteps.OnIncident<CloudEvent, TCtx>(_archive, input))
                    .AddFinalizer(_businessIncidentRouter);
                var fileResult = Retype<CloudEvent, IReadOnlyList<CloudEvent>>(result, _ => []);
                PipelineTracing.Complete(fileSpan, fileResult, _logger);
                return new DebatchingExtractorResult<TCtx>(fileResult, finalContext, []);
            }

            fileSpan?.SetTag("intropy.debatch.item_count", items.Count);
            if (items.Count == 0)
                _logger.LogWarning("{Pipeline}: the file split into no items; it is completed with nothing published",
                    _pipelineName);

            var itemResults = await RunItemsAsync(input, fileContext, items, fileSpan, ct);
            var folded = DebatchOutcome.Fold([.. itemResults.Select(r => r.Result)]);
            fileSpan?.SetTag("intropy.debatch.published_count",
                itemResults.Count(r => r.Result is StepResult<CloudEvent>.Success
                    and not StepResult<CloudEvent>.RoutedIncident));
            PipelineTracing.Complete(fileSpan, folded, _logger);
            return new DebatchingExtractorResult<TCtx>(folded, fileContext, itemResults);
        }
        catch (Exception e)
        {
            PipelineTracing.Fail(fileSpan, e, _pipelineName, _logger);
            throw;
        }
    }

    private async Task<(StepResult<CloudEvent> Result, TCtx Context)[]> RunItemsAsync(ReadOnlyMemory<byte> input,
        TCtx fileContext, IReadOnlyList<DebatchedItem<TItem>> items, Activity? fileSpan, CancellationToken ct)
    {
        var contentHash = _eventKey is null ? EventIds.HashOf(input.Span) : null;
        var contexts = new TCtx[items.Count];
        for (var i = 0; i < items.Count; i++)
            contexts[i] = ItemContext(fileContext, items[i], i, items.Count, contentHash);

        // The file is archived at most once for all its items' incidents.
        using var copy = _archive is null ? null : new SharedArchiveCopy(_archive, fileContext, input);
        var archiveIncident = ArchiveSteps.OnIncident<CloudEvent, TCtx>(copy);

        using var run = ItemRunner.Start($"{_pipelineName}.Item", _logger, _degreeOfParallelism, items.Count,
            batchParent: fileSpan?.Context ?? default);
        try
        {
            var extracted = await run.PerItemAsync(items, (item, i, token) =>
                Pipeline.Start(item.Value, contexts[i], token).AddExtractSteps(_extractors.Leading), ct);
            extracted = await _extractors.RunBatchesAsync(run, extracted, ct);

            if (_sender is not null)
                return await run.PerItemAsync(extracted, (entry, i, token) =>
                    FinishAsync(Prepare(entry, token).AddStep(_sender), archiveIncident, run, i), ct);

            var prepared = await run.PerItemAsync(extracted, (entry, i, token) =>
                CarryTrace(Prepare(entry, token), run.Spans[i]).AddOptionalStep(_batchClaimCheck), ct);
            var sent = await run.BatchAsync(prepared, _batchSender!, ct);
            return await run.PerItemAsync(sent, (entry, i, token) =>
                FinishAsync(BatchPipeline.Resume(entry.Result, entry.Context, token), archiveIncident, run, i), ct);
        }
        catch (Exception e)
        {
            run.FailOpen(e);
            throw;
        }
    }

    /// <summary>The item's own context: a copy of the file's metadata, the item's metadata over it,
    /// and the item's place in the file and its event id.</summary>
    private TCtx ItemContext(TCtx file, DebatchedItem<TItem> item, int index, int count, string? contentHash)
    {
        var metadata = new Dictionary<string, string>(file.Metadata);
        if (item.Metadata is not null)
            foreach (var (key, value) in item.Metadata)
                metadata[key] = value;
        metadata[DebatchContextKeys.ItemIndex] = index.ToString(System.Globalization.CultureInfo.InvariantCulture);
        metadata[DebatchContextKeys.ItemCount] = count.ToString(System.Globalization.CultureInfo.InvariantCulture);
        if (string.IsNullOrEmpty(item.Key))
            metadata.Remove(DebatchContextKeys.ItemKey);
        else
            metadata[DebatchContextKeys.ItemKey] = item.Key;

        var context = _contextFactory(metadata, false) ?? throw new InvalidOperationException(
            $"{_pipelineName}: the context factory returned null for item {index}.");
        if (!ReferenceEquals(context.Metadata, metadata))
            foreach (var (key, value) in metadata)
                context.Metadata[key] = value;

        context.Metadata[DebatchContextKeys.EventId] = _eventKey is null
            ? EventIds.ForPosition(_componentName, _sourcePort,
                file.Metadata.GetValueOrDefault(SourceContextKeys.FileName), contentHash!, index)
            : EventIds.ForKey(_componentName, _sourcePort, _eventKey(item.Value, context));
        return context;
    }

    private Task<(StepResult<CloudEvent> Result, TCtx Context, CancellationToken CancellationToken)> Prepare(
        (StepResult<TItem> Result, TCtx Context, CancellationToken CancellationToken) entry, CancellationToken ct) =>
        BatchPipeline.Resume(entry.Result, entry.Context, ct)
            .AddStep(_validator)
            .AddIdempotencyCheck(_idempotencyChecker)
            .AddStep(_transformer)
            .AddStep(_serializer)
            .AddStep(_envelopeStamp);

    /// <summary>Puts the item's trace context on its event, so a batch sender, which publishes
    /// outside the item's span, can still hand each consumer the trace of its own item. Before the
    /// claim check, which measures the envelope as it is published.</summary>
    private static async Task<(StepResult<CloudEvent> Result, TCtx Context, CancellationToken CancellationToken)>
        CarryTrace(Task<(StepResult<CloudEvent> Result, TCtx Context, CancellationToken CancellationToken)> prepared,
            Activity? itemSpan)
    {
        var entry = await prepared;
        if (entry.Result is StepResult<CloudEvent>.Success { Value: { } cloudEvent })
            MessagingTelemetry.Propagate(itemSpan, cloudEvent);
        return entry;
    }

    private async Task<(StepResult<CloudEvent> Result, TCtx Context)> FinishAsync(
        Task<(StepResult<CloudEvent> Result, TCtx Context, CancellationToken CancellationToken)> sent,
        ArchiveIncidentFinalizer<CloudEvent, TCtx>? archiveIncident, ItemRunner run, int i)
    {
        var (result, context, _) = await sent
            .AddOptionalStep(_idempotencyRecorder)
            .AddOptionalFinalizer(archiveIncident)
            .AddFinalizer(_incidentTag)
            .AddFinalizer(_businessIncidentRouter);
        run.Complete(i, result);
        return (result, context);
    }

    /// <summary><paramref name="result"/> as a result of another type: a success's value mapped, any
    /// other outcome carried over as it is.</summary>
    private static StepResult<TTo> Retype<TFrom, TTo>(StepResult<TFrom> result, Func<TFrom, TTo> value) =>
        result switch
        {
            StepResult<TFrom>.RoutedIncident routed => new StepResult<TTo>.RoutedIncident(value(routed.Value),
                routed.Description),
            StepResult<TFrom>.Success success => new StepResult<TTo>.Success(value(success.Value)),
            StepResult<TFrom>.Duplicate duplicate => new StepResult<TTo>.Duplicate(duplicate.Reason),
            StepResult<TFrom>.Cancelled cancelled => new StepResult<TTo>.Cancelled(cancelled.Reason),
            StepResult<TFrom>.BusinessFailure failure => new StepResult<TTo>.BusinessFailure(failure.Value,
                failure.Retriable),
            StepResult<TFrom>.TechnicalFailure failure => new StepResult<TTo>.TechnicalFailure(failure.Value),
            StepResult<TFrom>.Aborted => new StepResult<TTo>.Aborted(),
            _ => throw new ArgumentOutOfRangeException(nameof(result), result, "Unknown result.")
        };
}
