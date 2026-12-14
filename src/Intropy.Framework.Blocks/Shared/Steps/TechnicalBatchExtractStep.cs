using Intropy.Framework.Core.Pipeline.Abstractions.Results;

namespace Intropy.Framework.Blocks.Shared.Steps;

/// <summary>
/// A batch lookup against a service you run yourself, where a failed call is yours to fix: the batch
/// counterpart of a block's <c>TechnicalExtractStep</c>. An exception the step does not catch is a
/// technical failure for every entry in the call, not a business incident, so an outage raises no
/// incidents and the item is left to be tried again. A reference the source does not resolve is
/// still that entry's own business failure, returned as its verdict.
/// </summary>
/// <typeparam name="TInput">The input type of the pipeline.</typeparam>
/// <typeparam name="TCtx">The type of the context.</typeparam>
public abstract class TechnicalBatchExtractStep<TInput, TCtx> : BatchExtractStep<TInput, TCtx> where TCtx : Context
{
    private protected override StepResult<TInput> FailureOf(Exception exception) =>
        TechnicalBatchFailure.Of<TInput>(StepName, exception);
}
