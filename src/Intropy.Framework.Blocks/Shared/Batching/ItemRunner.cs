using System.Diagnostics;
using Intropy.Framework.Blocks.Shared.Steps;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Core.Pipeline.Core;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Blocks.Shared.Batching;

/// <summary>
/// One run of a pipeline over a batch of items, split at each batch step: the stretches of per-item
/// steps between two batch steps run per item, in parallel up to a bound, and each batch step is
/// called once with the items still succeeding.
/// </summary>
/// <remarks>
/// Each item gets one pipeline span, open from its first step to its last, so the steps on either
/// side of a batch step sit under the same span — the shape a single-item run has. A stretch that
/// throws ends that item's span with the error; anything else that ends the run early ends every
/// span still open with it (<see cref="FailOpen"/>). Disposing the run disposes every span and
/// restores the caller's current span.
/// </remarks>
internal sealed class ItemRunner : IDisposable
{
    private readonly string _pipelineName;
    private readonly ILogger _logger;
    private readonly int _degreeOfParallelism;
    private readonly Activity? _caller;
    private readonly Activity?[] _spans;
    private readonly bool[] _ended;
    private readonly ActivityContext _batchParent;

    private ItemRunner(string pipelineName, ILogger logger, int degreeOfParallelism, int count,
        IReadOnlyList<ActivityContext>? parents, ActivityContext batchParent)
    {
        _batchParent = batchParent;
        _pipelineName = pipelineName;
        _logger = logger;
        _degreeOfParallelism = degreeOfParallelism;
        _caller = Activity.Current;
        _spans = new Activity?[count];
        _ended = new bool[count];

        // Starting a span makes it current: restore the caller's before the next one, so no item's
        // span is started under another's.
        for (var i = 0; i < count; i++)
        {
            _spans[i] = PipelineTracing.StartPipelineActivity(pipelineName, parents?[i] ?? default);
            Activity.Current = _caller;
        }
    }

    /// <summary>The span of each item, by position.</summary>
    internal IReadOnlyList<Activity?> Spans => _spans;

    /// <summary>
    /// Starts a run over <paramref name="count"/> items, starting each item's pipeline span.
    /// </summary>
    /// <param name="pipelineName">The name each item's span is given.</param>
    /// <param name="logger">Logger for a stretch that throws.</param>
    /// <param name="degreeOfParallelism">The most items a stretch of per-item steps runs at once.</param>
    /// <param name="count">How many items the run has.</param>
    /// <param name="parents">The span to trace each item under, one per item; a
    /// <see langword="default"/> entry, or no list at all, traces the item under the current span.</param>
    /// <param name="batchParent">The span each batch step's call is traced under; by default each call
    /// starts a trace of its own (see <see cref="BatchStepTracing"/>).</param>
    internal static ItemRunner Start(string pipelineName, ILogger logger, int degreeOfParallelism, int count,
        IReadOnlyList<ActivityContext>? parents = null, ActivityContext batchParent = default)
    {
        if (parents is not null && parents.Count != count)
            throw new ArgumentException($"Expected one parent per item ({count}), got {parents.Count}.",
                nameof(parents));
        return new ItemRunner(pipelineName, logger, degreeOfParallelism, count, parents, batchParent);
    }

    /// <summary>
    /// Runs a stretch of per-item steps over every item, each under its own span. Setting the current
    /// span in <paramref name="chain"/> is local to that item's run.
    /// </summary>
    internal Task<TOut[]> PerItemAsync<TIn, TOut>(IReadOnlyList<TIn> items,
        Func<TIn, int, CancellationToken, Task<TOut>> chain, CancellationToken ct) =>
        BoundedParallel.RunAsync(items, _degreeOfParallelism, async (item, i, token) =>
        {
            Activity.Current = _spans[i];
            try
            {
                return await chain(item, i, token);
            }
            catch (Exception e)
            {
                PipelineTracing.Fail(_spans[i], e, _pipelineName, _logger);
                _ended[i] = true;
                throw;
            }
        }, ct);

    /// <summary>
    /// Calls <paramref name="step"/> once with every item still succeeding, and gives each item the
    /// step's verdict for it; the rest pass through unchanged (see <see cref="BatchStage"/>).
    /// </summary>
    internal Task<(StepResult<T> Result, TCtx Context, CancellationToken CancellationToken)[]> BatchAsync<T, TCtx>(
        (StepResult<T> Result, TCtx Context, CancellationToken CancellationToken)[] items, BatchStep<T, TCtx> step,
        CancellationToken ct) where TCtx : Context =>
        BatchStage.ApplyAsync(items, step, ct, _spans, _batchParent);

    /// <summary>Ends the span of item <paramref name="index"/> with its final result.</summary>
    internal void Complete<T>(int index, StepResult<T> result)
    {
        PipelineTracing.Complete(_spans[index], result, _logger);
        _ended[index] = true;
    }

    /// <summary>
    /// Ends every span still open with <paramref name="exception"/>: what ended the run ended every
    /// item still in it — a batch step throwing, or the run being cancelled.
    /// </summary>
    internal void FailOpen(Exception exception)
    {
        for (var i = 0; i < _spans.Length; i++)
            if (!_ended[i])
                _spans[i]?.SetStatus(ActivityStatusCode.Error, exception.Message);
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        foreach (var span in _spans)
            span?.Dispose();
        Activity.Current = _caller;
    }
}
