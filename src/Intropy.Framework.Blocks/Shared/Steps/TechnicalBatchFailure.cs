using Intropy.Framework.Core.Pipeline.Abstractions.Failures;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;

namespace Intropy.Framework.Blocks.Shared.Steps;

/// <summary>The technical failure every entry of a technical batch step's call gets when the call
/// throws.</summary>
internal static class TechnicalBatchFailure
{
    internal static StepResult<T> Of<T>(string stepName, Exception exception) =>
        new StepResult<T>.TechnicalFailure(new TechnicalFailure(
            $"The batch step '{stepName}' failed: {exception.Message}",
            "The batch step {StepName} failed", exception, stepName));
}
