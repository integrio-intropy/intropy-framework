using System.Diagnostics;

namespace Intropy.Framework.Hosting.Common;

/// <summary>
/// The completion span: one <c>Item.Settled</c> span, written when a unit of work is completed —
/// a consumed message acknowledged, a swept file or polled row completed in its source, a gateway
/// request answered for good. A monitoring tool can then tell a unit that is done from one that is
/// stuck or failed by one span name, whatever the component's configuration (archive, incident
/// routing).
/// </summary>
/// <remarks>
/// The rule is the one that completes the unit: a unit left for redelivery, for the next run or
/// for the caller to resend gets no completion span, and stays open for a completion rule's
/// timeout. A business rejection is completed — acknowledged and routed as an incident — so it
/// gets one too. The span's status is always Ok: business incidents have their own escalation and
/// stay out of error alerting. It is a child of the unit's own root span (the consumer
/// <c>process</c> span, the swept item's span, the gateway request's span), so it is there for a
/// message no route took, which has no pipeline span.
/// </remarks>
internal static class ItemSettlement
{
    /// <summary>The completion span's name.</summary>
    internal const string SpanName = "Item.Settled";

    /// <summary>How the unit was completed: one of <see cref="Outcomes"/>.</summary>
    internal const string OutcomeAttribute = "intropy.item.outcome";

    /// <summary>What the unit is: one of <see cref="Kinds"/>.</summary>
    internal const string KindAttribute = "intropy.item.kind";

    /// <summary>The delivery attempt that completed a message, counted from 1.</summary>
    internal const string AttemptAttribute = "intropy.item.attempt";

    /// <summary>The values of <see cref="OutcomeAttribute"/>.</summary>
    internal static class Outcomes
    {
        /// <summary>Handled: published, loaded or sent.</summary>
        internal const string Completed = "completed";

        /// <summary>An idempotent duplicate of a unit already handled.</summary>
        internal const string Duplicate = "duplicate";

        /// <summary>Rejected on business grounds: a business incident was routed for it, or a
        /// gateway refused it for good.</summary>
        internal const string Rejected = "rejected";

        /// <summary>A message no route handles, acknowledged because the loader drops unrouted
        /// messages.</summary>
        internal const string Unrouted = "unrouted";
    }

    /// <summary>The values of <see cref="KindAttribute"/>.</summary>
    internal static class Kinds
    {
        internal const string Message = "message";
        internal const string File = "file";
        internal const string Row = "row";
        internal const string Request = "request";
    }

    /// <summary>Writes the completion span as a child of <paramref name="unit"/>, the unit's root
    /// span. Nothing is written when the unit has no span (no listener samples it).</summary>
    /// <param name="unit">The unit's root span.</param>
    /// <param name="kind">What the unit is: one of <see cref="Kinds"/>.</param>
    /// <param name="outcome">How it was completed: one of <see cref="Outcomes"/>.</param>
    /// <param name="attempt">The delivery attempt that completed a message; null for other units.</param>
    internal static void Record(Activity? unit, string kind, string outcome, long? attempt = null)
    {
        if (unit is null)
            return;

        var tags = new TagList
        {
            { KindAttribute, kind },
            { OutcomeAttribute, outcome }
        };
        if (attempt is not null)
            tags.Add(AttemptAttribute, attempt.Value);

        // Starting a span makes it current, and stopping one created from a parent context does
        // not restore what was current before: keep the caller's current span.
        var current = Activity.Current;
        try
        {
            using var settled = ActivitySourceProvider.ActivitySource.StartActivity(
                SpanName, ActivityKind.Internal, unit.Context, tags);
            settled?.SetStatus(ActivityStatusCode.Ok);
        }
        finally
        {
            Activity.Current = current;
        }
    }
}
