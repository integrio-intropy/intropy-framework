using Intropy.Contracts.BusinessIncidentService;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Core.Pipeline.Abstractions.Enums;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Core.Pipeline.Abstractions.Steps;

namespace Intropy.Framework.Blocks.Extractor.Steps;

/// <summary>
/// Names the item on a debatched item's incident — its index, key and the file's item count — so
/// the incident says which part of the file it is about. Runs before the incident is routed; the
/// incident's own context is copied, not changed.
/// </summary>
internal sealed class DebatchIncidentTag<T, TCtx> : Finalizer<T, TCtx> where TCtx : Context
{
    private static readonly string[] Keys =
        [DebatchContextKeys.ItemIndex, DebatchContextKeys.ItemKey, DebatchContextKeys.ItemCount];

    public override string FinalizerName => "DebatchIncidentTag";

    public override FinalizerTrigger Triggers => FinalizerTrigger.OnBusinessFailure;

    public override Task<(StepResult<T> Result, TCtx Context)> ExecuteAsync(StepResult<T> result, TCtx context,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(context);
        if (result is not StepResult<T>.BusinessFailure failure)
            return Task.FromResult((result, context));

        var incidentContext = failure.Value.Context is { } existing
            ? new Dictionary<string, string>(existing)
            : [];
        foreach (var key in Keys)
            if (context.Metadata.TryGetValue(key, out var value))
                incidentContext[key] = value;

        var incident = new BusinessIncidentData { Description = failure.Value.Description, Context = incidentContext };
        return Task.FromResult<(StepResult<T>, TCtx)>((failure with { Value = incident }, context));
    }
}
