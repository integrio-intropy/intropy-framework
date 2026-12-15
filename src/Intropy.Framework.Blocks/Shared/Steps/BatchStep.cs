using Intropy.Contracts.BusinessIncidentService;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;

namespace Intropy.Framework.Blocks.Shared.Steps;

/// <summary>
/// A pipeline position that handles every item of a batch in one call, instead of one call per
/// item. Implementations see only the entries whose chain up to this step succeeded; the block
/// running the step (a bulk loader) passes the rest through unchanged and merges verdicts back into
/// the original batch order — implementations never partition, merge, or reorder the batch
/// themselves.
/// </summary>
/// <typeparam name="T">Per-item input and output type.</typeparam>
/// <typeparam name="TCtx">The type of the context.</typeparam>
public abstract class BatchStep<T, TCtx> where TCtx : Context
{
    /// <summary>The step's name, used in diagnostics.</summary>
    public abstract string StepName { get; }

    /// <summary>
    /// Whether an exception <see cref="ExecuteBatchAsync"/> does not catch itself leaves every entry
    /// in the call to be tried again. The default is <see langword="true"/>, as for a
    /// <see cref="Intropy.Framework.Core.Pipeline.Abstractions.Steps.BusinessStep{TIn,TOut,TCtx}"/>.
    /// </summary>
    protected virtual bool ExceptionsAreRetriable => true;

    /// <summary>
    /// Handles every entry in one call. Must return exactly one <see cref="StepResult{T}"/> per
    /// entry, in the same order as <paramref name="entries"/>. An outcome specific to one entry maps
    /// to that entry's own result; nothing differs per entry when the whole call fails, so an
    /// uncaught exception here is turned into the same failure for every entry (see
    /// <see cref="MapException"/>) rather than tolerated as a partial result. Entries may repeat a
    /// key the external system needs only once; collapsing those into one request, and fanning the
    /// answer back out to each entry, is the implementation's job.
    /// </summary>
    /// <param name="entries">The entries to handle, each with the context it carries through the
    /// rest of the pipeline.</param>
    /// <param name="ct">A cancellation token for the call.</param>
    /// <returns>Exactly one result per entry, same order as <paramref name="entries"/>.</returns>
    public abstract Task<IReadOnlyList<StepResult<T>>> ExecuteBatchAsync(
        IReadOnlyList<(T Value, TCtx Context)> entries, CancellationToken ct);

    /// <summary>
    /// Maps an exception <see cref="ExecuteBatchAsync"/> did not catch itself into the
    /// <see cref="BusinessIncidentData"/> every entry in the call receives. A whole-batch failure is a
    /// business failure, so it reaches
    /// <see cref="Intropy.Framework.Blocks.Shared.Steps.BusinessIncidentRouteStep{T,TCtx}"/> and leaves
    /// an incident trail like any other; whether it is retried follows
    /// <see cref="ExceptionsAreRetriable"/>. A technical batch step
    /// (<see cref="TechnicalBatchExtractStep{TInput,TCtx}"/>, <see cref="TechnicalBatchSendStep{T,TCtx}"/>)
    /// makes it a technical failure instead, and does not call this.
    /// </summary>
    /// <param name="exception">The exception <see cref="ExecuteBatchAsync"/> let escape.</param>
    protected virtual BusinessIncidentData MapException(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        return new BusinessIncidentData
        {
            Description = $"The batch step '{StepName}' failed: {exception.Message}",
            Context = new Dictionary<string, string> { ["exceptionType"] = exception.GetType().FullName ?? "?" }
        };
    }

    /// <summary>
    /// The verdict every entry receives when <see cref="ExecuteBatchAsync"/> throws: a business
    /// failure from <see cref="MapException"/>, unless a technical batch step's base class says
    /// otherwise.
    /// </summary>
    private protected virtual StepResult<T> FailureOf(Exception exception) =>
        new StepResult<T>.BusinessFailure(MapException(exception), ExceptionsAreRetriable);

    /// <summary>Runs <see cref="ExecuteBatchAsync"/>, validating its result count and mapping an
    /// uncaught exception into a shared failure verdict for every entry.</summary>
    internal async Task<IReadOnlyList<StepResult<T>>> ExecuteBatchAsyncInternal(
        IReadOnlyList<(T Value, TCtx Context)> entries, CancellationToken ct)
    {
        if (entries.Count == 0)
            return [];

        IReadOnlyList<StepResult<T>> results;
        try
        {
            results = await ExecuteBatchAsync(entries, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var failure = FailureOf(ex);
            return entries.Select(_ => failure).ToList();
        }

        if (results.Count != entries.Count)
            throw new InvalidOperationException(
                $"'{StepName}' returned {results.Count} result(s) for {entries.Count} entries; " +
                "a batch step must return exactly one verdict per entry it was given.");
        return results;
    }
}
