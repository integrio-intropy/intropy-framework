using Intropy.Contracts.BusinessIncidentService;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Core.Pipeline.Abstractions.Steps;

namespace Intropy.Framework.Blocks.Extractor.Steps;

/// <summary>
/// Splits a deserialized file into its items. A business step: a file that cannot be split is
/// something wrong with the file, so an exception here is one business incident for the whole file,
/// not to be tried again.
/// </summary>
internal sealed class DebatchStep<TBatch, TItem, TCtx>(
    Func<TBatch, TCtx, IEnumerable<DebatchedItem<TItem>>> debatch)
    : BusinessStep<TBatch, IReadOnlyList<DebatchedItem<TItem>>, TCtx> where TCtx : Context
{
    public override string StepName => "Debatch";

    public override Task<(BusinessStepResult<IReadOnlyList<DebatchedItem<TItem>>> Result, TCtx Context)> ExecuteAsync(
        TBatch input, TCtx context, CancellationToken ct)
    {
        BusinessStepResult<IReadOnlyList<DebatchedItem<TItem>>> result;
        try
        {
            // Enumerated here, so an exception thrown while splitting is this step's.
            IReadOnlyList<DebatchedItem<TItem>> items = [.. debatch(input, context)];
            if (items.Any(item => item is null))
                throw new InvalidOperationException("an item is null");
            result = new BusinessStepResult<IReadOnlyList<DebatchedItem<TItem>>>.Success(items);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            // A verdict on the file: splitting it again gives the same answer.
            result = new BusinessStepResult<IReadOnlyList<DebatchedItem<TItem>>>.Failure(new BusinessIncidentData
            {
                Description = $"The file could not be split into items: {e.Message}",
                Context = new Dictionary<string, string> { ["exceptionType"] = e.GetType().FullName ?? "?" }
            }, Retriable: false);
        }

        return Task.FromResult((result, context));
    }
}
