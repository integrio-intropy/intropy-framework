namespace Intropy.Framework.Hosting.Jobs;

/// <summary>
/// What a run did with its items: a run-to-completion job's result, and the result of each part
/// of a run (a sweep of a source port, a subscription's messages) that the job adds together.
/// </summary>
/// <param name="Processed">The number of items processed.</param>
/// <param name="Failed">The number of items that failed and were left for the next run. Failed items
/// do not fail the run.</param>
/// <param name="Skipped">
/// The number of items deliberately skipped (e.g. duplicates detected by idempotency).
/// Skipped items are not failures.
/// </param>
public record RunSummary(int Processed, int Failed, int Skipped)
{
    /// <summary>
    /// A summary for a run that had nothing to process.
    /// </summary>
    public static RunSummary Empty => new(0, 0, 0);
}
