using System.Diagnostics.CodeAnalysis;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.Shared.Steps;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Core.Pipeline.Abstractions.Steps;
using Intropy.Framework.Core.Pipeline.Core;

namespace Intropy.Framework.Blocks.BulkLoader.Steps;

/// <summary>
/// A step that extracts additional data for one message of a batch. For one call that covers the
/// whole batch, use <see cref="BatchExtractStep{TInput,TCtx}"/>.
/// </summary>
/// <remarks>
/// A failure is a business incident, and so is an exception the step does not catch: use it where a
/// failed lookup means something is wrong with the data. For a lookup against a service you run
/// yourself, where a failure is yours to fix, use <see cref="TechnicalExtractStep{TInput,TCtx}"/>.
/// </remarks>
/// <typeparam name="TInput">The input type to the pipeline</typeparam>
/// <typeparam name="TCtx">The type of the context.</typeparam>
public abstract class ExtractStep<TInput, TCtx> : BusinessStep<TInput, TInput, TCtx>, IExtractStep<TInput, TCtx>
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
