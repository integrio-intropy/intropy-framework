using Intropy.Framework.Core.Pipeline.Abstractions.Results;

namespace Intropy.Framework.Blocks.Shared.Steps;

/// <summary>
/// A batch send whose failure is yours to fix, such as a publish to a broker you run: an exception
/// the step does not catch is a technical failure for every entry in the call, not a business
/// incident, so the items are left to be tried again and no incidents are raised. A rejection specific
/// to one entry is still that entry's own verdict.
/// </summary>
/// <typeparam name="T">Per-item input and output type.</typeparam>
/// <typeparam name="TCtx">The type of the context.</typeparam>
public abstract class TechnicalBatchSendStep<T, TCtx> : BatchSendStep<T, TCtx> where TCtx : Context
{
    private protected override StepResult<T> FailureOf(Exception exception) =>
        TechnicalBatchFailure.Of<T>(StepName, exception);
}
