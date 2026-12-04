using System.Diagnostics.CodeAnalysis;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.Shared.Steps;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Core.Pipeline.Abstractions.Steps;
using Intropy.Framework.Core.Pipeline.Core;

namespace Intropy.Framework.Blocks.Extractor.Steps;

/// <summary>
/// An extract step whose failures are technical: a lookup against a service you run yourself, such
/// as an internal API or a state store, where an outage is yours to fix rather than a problem with
/// the data.
/// </summary>
/// <remarks>
/// It returns <see cref="TechnicalStepResult{T}"/>, so it can't raise a business incident; an
/// exception it does not catch is a technical failure too. On a technical failure a hosted
/// extractor leaves the source item for the next run and a gateway answers 503 or 500, and no
/// business incident is routed. Where a failed lookup means the data is wrong, use
/// <see cref="ExtractStep{TInput,TCtx}"/>, or leave the decision to the validator, which runs after
/// the extract steps. Both kinds can be added to one pipeline and run in the order they are added.
/// </remarks>
/// <typeparam name="TInput">The input type to the pipeline</typeparam>
/// <typeparam name="TCtx">The type of the context.</typeparam>
public abstract class TechnicalExtractStep<TInput, TCtx> : TechnicalStep<TInput, TInput, TCtx>, IExtractStep<TInput, TCtx>
    where TCtx : Context
{
    /// <inheritdoc/>
    public override string StepName => "Extract";

    /// <inheritdoc/>
    [SuppressMessage("Design", "CA1033:Interface methods should be callable by child types",
        Justification = "The member is internal: only the builders add an extract step to a pipeline.")]
    Task<(StepResult<TInput> Result, TCtx Context, CancellationToken CancellationToken)> IExtractStep<TInput, TCtx>.AppendTo(
        Task<(StepResult<TInput> Result, TCtx Context, CancellationToken CancellationToken)> pipeline) =>
        pipeline.AddStep(this);
}
