using System.Diagnostics;
using CloudNative.CloudEvents;
using Dapr.Client;
using Intropy.Framework.Blocks.Common;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Core.Pipeline.Abstractions.Failures;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;

namespace Intropy.Framework.Blocks.Extractor.Steps;

/// <summary>
/// Publishes the events of a debatched file to a Dapr pub/sub topic in one bulk call, instead of
/// one call per item. Each event is completed and published exactly as
/// <see cref="DaprTopicPublisher{TCtx}"/> publishes one.
/// </summary>
/// <remarks>
/// <para>
/// The sidecar answers with the entries the broker did not take; each of those is a technical
/// failure of its own item, so the file is kept and only those items are not done. A call that
/// fails as a whole (the sidecar is down, or offers no bulk publish) is a technical failure of every
/// item in it. An event without the subject or time its serialize step must set fails only its own
/// item.
/// </para>
/// <para>
/// The Dapr SDK uses the sidecar's stable bulk publish API when it has one and its alpha API
/// otherwise. Whether the broker takes a bulk call in one request or the sidecar publishes the
/// entries one by one depends on the pub/sub component.
/// </para>
/// <para>
/// It publishes under one <c>send {topic}</c> producer span, linked to each item's span. Each event
/// carries its own item's trace context (<c>traceparent</c>), put on it when its envelope was
/// stamped, so each consumer continues the trace of the item it handles.
/// </para>
/// <para>
/// The entries are published raw (the <c>rawPayload</c> request metadata). Otherwise the sidecar
/// completes each one as a CloudEvent of its own and sets its <c>traceparent</c> to the bulk call's
/// trace context, so every event of a file would carry the same one. A raw entry reaches the broker
/// exactly as encoded here, without the <c>pubsubname</c>, <c>topic</c>, <c>traceid</c> and
/// <c>tracestate</c> attributes the sidecar would add; a Dapr subscriber still reads it as a
/// CloudEvent, since it is one.
/// </para>
/// </remarks>
/// <typeparam name="TCtx">The type of the context.</typeparam>
/// <param name="daprClient">The Dapr client used for pub/sub publishing.</param>
/// <param name="pubSubName">The name of the Dapr pub/sub component.</param>
/// <param name="topicName">The topic to publish to.</param>
/// <param name="source">The CloudEvent source URI identifying where the data came from.</param>
/// <param name="type">The fallback CloudEvent type, used when the serialize step set none.</param>
public class DaprBulkPublisher<TCtx>(
    DaprClient daprClient,
    string pubSubName,
    string topicName,
    Uri source,
    string type) : CloudEventBatchSendStep<TCtx> where TCtx : Context
{
    /// <summary>The bulk call's metadata: publish each entry as it is (see the remarks).</summary>
    private static readonly Dictionary<string, string> RawPayload = new() { ["rawPayload"] = "true" };

    /// <inheritdoc/>
    protected internal override (Uri Source, string Type)? EnvelopeDefaults => (source, type);

    /// <inheritdoc/>
    public override async Task<IReadOnlyList<StepResult<CloudEvent>>> ExecuteBatchAsync(
        IReadOnlyList<(CloudEvent Value, TCtx Context)> entries, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(entries);

        var results = new StepResult<CloudEvent>[entries.Count];
        var published = new List<BulkPublishedEvent>(entries.Count);
        var positions = new Dictionary<BulkPublishedEvent, int>(ReferenceEqualityComparer.Instance);
        var links = new List<ActivityLink>(entries.Count);
        for (var i = 0; i < entries.Count; i++)
        {
            var input = entries[i].Value;
            if (Unpublishable(input) is { } reason)
            {
                results[i] = new StepResult<CloudEvent>.TechnicalFailure(new TechnicalFailure(reason));
                continue;
            }

            EnvelopeCompletion.Apply(input, source, type);
            if (input["traceparent"] is string parent &&
                ActivityContext.TryParse(parent, input["tracestate"] as string, out var item))
                links.Add(new ActivityLink(item));

            var entry = BulkPublishedEvent.From(CloudEventFormat.Formatter.EncodeStructuredModeMessage(input, out _));
            positions[entry] = i;
            published.Add(entry);
        }

        if (published.Count == 0)
            return results;

        using var activity = MessagingTelemetry.StartSendActivity(topicName, "dapr", links);
        activity?.SetTag("messaging.batch.message_count", published.Count);

        BulkPublishResponse<BulkPublishedEvent> response;
        try
        {
            response = await daprClient.BulkPublishEventAsync(pubSubName, topicName, published,
                new Dictionary<string, string>(RawPayload), ct);
        }
        catch (Exception e) when (e is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            MessagingTelemetry.Fail(activity, e);
            throw;
        }

        foreach (var failed in response.FailedEntries)
        {
            var i = positions[failed.Entry.EventData];
            results[i] = new StepResult<CloudEvent>.TechnicalFailure(new TechnicalFailure(
                $"The pub/sub component '{pubSubName}' did not publish event '{entries[i].Value.Id}' to " +
                $"topic '{topicName}': {failed.ErrorMessage}"));
        }

        if (response.FailedEntries.Count > 0)
            MessagingTelemetry.Fail(activity, "partial_failure",
                $"{response.FailedEntries.Count} of {published.Count} events were not published.");

        foreach (var (entry, i) in positions)
            results[i] ??= new StepResult<CloudEvent>.Success(entries[i].Value);
        return results;
    }

    /// <summary>Why the event cannot be published, or <see langword="null"/> when it can: the
    /// serialize step must set the subject and the time, as for <see cref="DaprTopicPublisher{TCtx}"/>.</summary>
    private static string? Unpublishable(CloudEvent? input) => input switch
    {
        null => "There is no event to publish.",
        { Subject: null or "" } =>
            "CloudEvent.Subject must be set by the SerializeStep. The subject identifies the entity this event is about.",
        { Time: null } =>
            "CloudEvent.Time must be set by the SerializeStep. The time indicates when the event occurred in the source system.",
        _ => null,
    };
}
