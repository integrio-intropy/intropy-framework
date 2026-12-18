using CloudNative.CloudEvents;
using Intropy.Framework.Core.Pipeline.Abstractions.Failures;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;

namespace Intropy.Framework.Blocks.Extractor;

/// <summary>
/// Folds the results of a file's items into the file's one outcome, which decides what happens to
/// the file: kept for the next run, or completed.
/// </summary>
/// <remarks>
/// <list type="table">
///   <item><term>Any item aborted</term><description>Aborted: the run was interrupted.</description></item>
///   <item><term>Any item not done</term><description>A technical failure, so the file is kept: a
///   technical failure, or a business failure that is to be tried again.</description></item>
///   <item><term>Every item done, some raised incidents</term><description>A routed incident, so the
///   file is completed and counted as one that raised incidents.</description></item>
///   <item><term>Every item a duplicate</term><description>A duplicate.</description></item>
///   <item><term>Every item cancelled, some by a step of its own</term><description>Cancelled, with
///   the steps' reason when they all gave the same one.</description></item>
///   <item><term>Otherwise, including no items</term><description>Success, with the events
///   published.</description></item>
/// </list>
/// An item is done when it was published, was a duplicate, was cancelled by a step, or raised an incident that is not to be
/// tried again.
/// </remarks>
internal static class DebatchOutcome
{
    internal static StepResult<IReadOnlyList<CloudEvent>> Fold(IReadOnlyList<StepResult<CloudEvent>> items)
    {
        ArgumentNullException.ThrowIfNull(items);
        if (items.Any(r => r is StepResult<CloudEvent>.Aborted))
            return new StepResult<IReadOnlyList<CloudEvent>>.Aborted();

        var notDone = items.Where(r => r is StepResult<CloudEvent>.TechnicalFailure
            or StepResult<CloudEvent>.BusinessFailure { Retriable: true }).ToList();
        if (notDone.Count > 0)
            return new StepResult<IReadOnlyList<CloudEvent>>.TechnicalFailure(new TechnicalFailure(
                $"{notDone.Count} of {items.Count} items are not done, so the file is kept: {ReasonOf(notDone[0])}"));

        var published = items.OfType<StepResult<CloudEvent>.Success>()
            .Where(r => r is not StepResult<CloudEvent>.RoutedIncident)
            .Select(r => r.Value)
            .ToList();
        var incidents = items.Count(r => r is StepResult<CloudEvent>.RoutedIncident
            or StepResult<CloudEvent>.BusinessFailure);
        if (incidents > 0)
            return new StepResult<IReadOnlyList<CloudEvent>>.RoutedIncident(published,
                $"{incidents} of {items.Count} items raised business incidents");

        if (items.Count > 0 && items.All(r => r is StepResult<CloudEvent>.Duplicate))
            return new StepResult<IReadOnlyList<CloudEvent>>.Duplicate();

        if (items.Count > 0 && items.All(r => r is StepResult<CloudEvent>.Cancelled))
        {
            // Duplicates among them say nothing about why the others were stopped.
            var reasons = items.OfType<StepResult<CloudEvent>.Cancelled>()
                .Where(r => r is not StepResult<CloudEvent>.Duplicate)
                .Select(r => r.Reason)
                .Distinct()
                .ToList();
            return new StepResult<IReadOnlyList<CloudEvent>>.Cancelled(reasons.Count == 1 ? reasons[0] : null);
        }

        return new StepResult<IReadOnlyList<CloudEvent>>.Success(published);
    }

    private static string ReasonOf(StepResult<CloudEvent> result) => result switch
    {
        StepResult<CloudEvent>.TechnicalFailure t => t.Value.Description,
        StepResult<CloudEvent>.BusinessFailure b => b.Value.Description ?? "a business failure to be tried again",
        _ => "?"
    };
}
