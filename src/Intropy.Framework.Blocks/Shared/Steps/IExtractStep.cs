using Intropy.Framework.Core.Pipeline.Abstractions.Results;

namespace Intropy.Framework.Blocks.Shared.Steps;

/// <summary>
/// An extract step of any failure domain: a block's <c>ExtractStep</c>, whose failures are
/// business incidents, or its <c>TechnicalExtractStep</c>, whose failures are technical. The
/// builders take either through this interface, so both kinds can be mixed in one pipeline and run
/// in the order they are added.
/// </summary>
/// <remarks>
/// Derive from one of the two base classes rather than implementing this interface: only they can.
/// </remarks>
/// <typeparam name="TInput">The input type of the pipeline.</typeparam>
/// <typeparam name="TCtx">The type of the context.</typeparam>
public interface IExtractStep<TInput, TCtx> where TCtx : Context
{
    /// <summary>Adds the step to <paramref name="pipeline"/>, run only if it has succeeded so far.</summary>
    internal Task<(StepResult<TInput> Result, TCtx Context, CancellationToken CancellationToken)> AppendTo(
        Task<(StepResult<TInput> Result, TCtx Context, CancellationToken CancellationToken)> pipeline);
}

/// <summary>Adds extract steps of either failure domain to a pipeline.</summary>
internal static class ExtractSteps
{
    /// <summary>
    /// Adds <paramref name="steps"/> to the pipeline in order. Each runs only if every step before
    /// it succeeded.
    /// </summary>
    public static Task<(StepResult<T> Result, TCtx Context, CancellationToken CancellationToken)> AddExtractSteps<T, TCtx>(
        this Task<(StepResult<T> Result, TCtx Context, CancellationToken CancellationToken)> pipeline,
        IEnumerable<IExtractStep<T, TCtx>> steps)
        where TCtx : Context
    {
        ArgumentNullException.ThrowIfNull(pipeline);
        ArgumentNullException.ThrowIfNull(steps);
        return steps.Aggregate(pipeline, (current, step) => step.AppendTo(current));
    }
}
