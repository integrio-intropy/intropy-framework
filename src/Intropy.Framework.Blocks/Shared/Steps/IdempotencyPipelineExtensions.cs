using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Core.Pipeline.Core;

namespace Intropy.Framework.Blocks.Shared.Steps;

/// <summary>
/// Adds an idempotency check to a pipeline so that the item it stops is known as a duplicate.
/// </summary>
public static class IdempotencyPipelineExtensions
{
    /// <summary>
    /// Adds an optional <see cref="IdempotencyCheckStep{T,TCtx}"/> to the pipeline. A cancellation by
    /// the check ends the pipeline as <see cref="StepResult{T}.Duplicate"/>, whatever check it is, so
    /// a host can tell a duplicate from an item another step stopped on purpose. A cancellation from
    /// an earlier step passes through unchanged.
    /// </summary>
    /// <param name="input">The previous step</param>
    /// <param name="step">The idempotency check to add, or null to skip</param>
    /// <typeparam name="T">The type that enters and exits the step</typeparam>
    /// <typeparam name="TCtx">The type of context used in the step</typeparam>
    public static async Task<(StepResult<T> Result, TCtx Context, CancellationToken CancellationToken)>
        AddIdempotencyCheck<T, TCtx>(
            this Task<(StepResult<T> Result, TCtx Context, CancellationToken CancellationToken)> input,
            IdempotencyCheckStep<T, TCtx>? step)
    {
        ArgumentNullException.ThrowIfNull(input);

        var before = await input;
        if (step is null || before.Result is not StepResult<T>.Success)
            return before;

        var after = await Task.FromResult(before).AddStep(step);
        return after.Result is StepResult<T>.Cancelled cancelled and not StepResult<T>.Duplicate
            ? (new StepResult<T>.Duplicate(cancelled.Reason), after.Context, after.CancellationToken)
            : after;
    }
}
