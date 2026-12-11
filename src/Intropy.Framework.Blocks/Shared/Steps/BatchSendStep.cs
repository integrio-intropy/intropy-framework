namespace Intropy.Framework.Blocks.Shared.Steps;

/// <summary>
/// A pipeline position that sends every item's data in one call, instead of one call per item — the
/// batch counterpart of a block's <c>SendStep</c>. A rejection specific to one entry maps to that
/// entry's own <see cref="Intropy.Framework.Core.Pipeline.Abstractions.Results.StepResult{T}.BusinessFailure"/>.
/// </summary>
/// <typeparam name="T">Per-item input and output type (identity, like a <c>SendStep</c>).</typeparam>
/// <typeparam name="TCtx">The type of the context.</typeparam>
public abstract class BatchSendStep<T, TCtx> : BatchStep<T, TCtx> where TCtx : Context
{
    /// <inheritdoc/>
    public override string StepName => "BatchSend";
}
