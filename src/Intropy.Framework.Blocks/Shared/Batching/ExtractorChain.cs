using Intropy.Framework.Blocks.Shared.Steps;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;

namespace Intropy.Framework.Blocks.Shared.Batching;

/// <summary>
/// A pipeline's extractors, per item and batch mixed, grouped at each batch extractor: the per-item
/// ones before the first batch extractor run in the stretch that starts the chain
/// (<see cref="Leading"/>), and those after each batch extractor in the stretch it resumes
/// (<see cref="RunBatchesAsync"/>). Every extractor runs in the order it was added.
/// </summary>
/// <typeparam name="TInput">The type the extractors work on.</typeparam>
/// <typeparam name="TCtx">The type of the context.</typeparam>
internal sealed class ExtractorChain<TInput, TCtx> where TCtx : Context
{
    private readonly List<(BatchExtractStep<TInput, TCtx> Batch, IReadOnlyList<IExtractStep<TInput, TCtx>> Then)> _batches = [];

    /// <param name="extractors">The extractors in the order they run; each entry is either a per-item
    /// or a batch extractor.</param>
    internal ExtractorChain(
        IEnumerable<(IExtractStep<TInput, TCtx>? PerItem, BatchExtractStep<TInput, TCtx>? Batch)> extractors)
    {
        ArgumentNullException.ThrowIfNull(extractors);
        var leading = new List<IExtractStep<TInput, TCtx>>();
        var group = leading;
        foreach (var (perItem, batch) in extractors)
        {
            if (batch is not null)
            {
                group = [];
                _batches.Add((batch, group));
            }
            else if (perItem is not null)
            {
                group.Add(perItem);
            }
        }

        Leading = leading;
    }

    /// <summary>The per-item extractors before the first batch extractor.</summary>
    internal IReadOnlyList<IExtractStep<TInput, TCtx>> Leading { get; }

    /// <summary>
    /// Runs each batch extractor over the items, then the per-item extractors that follow it, each
    /// item resuming from the batch extractor's verdict for it.
    /// </summary>
    internal async Task<(StepResult<TInput> Result, TCtx Context, CancellationToken CancellationToken)[]> RunBatchesAsync(
        ItemRunner runner, (StepResult<TInput> Result, TCtx Context, CancellationToken CancellationToken)[] items,
        CancellationToken ct)
    {
        foreach (var (batch, then) in _batches)
        {
            items = await runner.BatchAsync(items, batch, ct);
            if (then.Count > 0)
                items = await runner.PerItemAsync(items, (entry, _, token) =>
                    BatchPipeline.Resume(entry.Result, entry.Context, token).AddExtractSteps(then), ct);
        }

        return items;
    }
}
