namespace Intropy.Framework.Hosting.Messaging;

/// <summary>
/// How one consumed message ended, whatever consumed it (a Transactional Integration's send
/// pipeline or a loader route). The transport maps it to its acknowledgement.
/// </summary>
internal enum MessageOutcome
{
    /// <summary>Acknowledged: the message was processed. Recorded as <c>completed</c>, or as
    /// <c>rejected</c> when a business incident was routed for it.</summary>
    Processed,

    /// <summary>An idempotent duplicate: acknowledged, recorded as <c>duplicate</c>.</summary>
    Skipped,

    /// <summary>Left for redelivery, recorded as <c>failed</c>.</summary>
    Failed,

    /// <summary>Interrupted by the host stopping: left for redelivery. Recorded as
    /// <c>interrupted</c>, not as a failure, and left out of a Transactional Integration's run
    /// summary.</summary>
    Interrupted,

    /// <summary>No route handles the message's event type; acknowledged as the loader's
    /// <see cref="UnroutedPolicy"/> says.</summary>
    Unrouted,

    /// <summary>A Transactional Integration's internal queue probe: acknowledged without running any
    /// pipeline, and left out of the run summary.</summary>
    Probe
}
