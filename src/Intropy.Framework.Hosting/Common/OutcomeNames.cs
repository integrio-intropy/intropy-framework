namespace Intropy.Framework.Hosting.Common;

/// <summary>
/// The words the host's telemetry uses for how a unit of work ended: the completion span's
/// <c>intropy.item.outcome</c> (<see cref="ItemSettlement"/>), and the outcome tags and metric
/// attributes of messages (<c>intropy.message.outcome</c>), swept items
/// (<c>intropy.sweep.outcome</c>) and gateway requests (<c>intropy.gateway.outcome</c>). A completed
/// unit is <see cref="Completed"/>, <see cref="Duplicate"/>, <see cref="Cancelled"/>,
/// <see cref="Rejected"/> or <see cref="Unrouted"/> everywhere; the other words name units that are not completed, or
/// outcomes only one kind of unit has.
/// </summary>
internal static class OutcomeNames
{
    /// <summary>Handled: published, loaded or sent.</summary>
    internal const string Completed = "completed";

    /// <summary>An idempotent duplicate of a unit already handled: stopped by the idempotency
    /// check, and by nothing else.</summary>
    internal const string Duplicate = "duplicate";

    /// <summary>Stopped by a pipeline step on purpose, without a business incident, and completed.
    /// The step's reason, when it gave one, is on <see cref="ItemSettlement.CancelReasonAttribute"/>.</summary>
    internal const string Cancelled = "cancelled";

    /// <summary>Rejected on business grounds and completed: a business incident was routed for it,
    /// or a gateway refused it for good.</summary>
    internal const string Rejected = "rejected";

    /// <summary>A message no route handles.</summary>
    internal const string Unrouted = "unrouted";

    /// <summary>Not completed: left for redelivery, for the next run, or for the caller to resend.</summary>
    internal const string Failed = "failed";

    /// <summary>Not completed because the host is stopping: left for redelivery or the next run,
    /// and not a failure.</summary>
    internal const string Interrupted = "interrupted";

    /// <summary>A Transactional Integration's internal queue probe, acknowledged without running a
    /// pipeline.</summary>
    internal const string Probe = "probe";

    /// <summary>A gateway request whose body is over the limit (<c>413</c>). Completed, and its
    /// completion span says <see cref="Rejected"/>; the gateway's metric keeps it apart, since it
    /// usually means the limit is set too low.</summary>
    internal const string TooLarge = "too_large";

    /// <summary>A gateway request answered <c>503</c>: not completed, for the caller to resend.</summary>
    internal const string Unavailable = "unavailable";
}
