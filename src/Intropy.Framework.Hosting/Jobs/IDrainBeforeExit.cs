namespace Intropy.Framework.Hosting.Jobs;

/// <summary>
/// Work a run-once process finishes after its run and before the Dapr sidecar shuts down, such
/// as consuming what the run put on a queue.
/// </summary>
internal interface IDrainBeforeExit
{
    /// <summary>Finishes the work.</summary>
    /// <param name="ct">Cancelled when the host is stopping: finish what is in flight and stop.</param>
    Task DrainAsync(CancellationToken ct);
}
