using System.Diagnostics;
using System.Globalization;
using CloudNative.CloudEvents;
using Dapr.Client;
using Intropy.Framework.Blocks.Common;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Core.Pipeline.Abstractions.Failures;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;

namespace Intropy.Framework.Blocks.Extractor.Steps;

/// <summary>The defaults of <see cref="DaprBulkPublisher{TCtx}"/>.</summary>
public static class DaprBulkPublisher
{
    /// <summary>The most bytes one bulk call carries unless configured otherwise: 128 KiB, the
    /// default batch size of Dapr's Azure Service Bus and Event Hubs components.</summary>
    public const int DefaultMaxBulkBytes = 128 * 1024;

    /// <summary>The bytes counted for each event on top of its encoded size, for the fields a broker
    /// adds to every message in a batch (its id, content type and properties).</summary>
    public const int EntryAllowance = 512;
}

/// <summary>
/// Publishes the events of a debatched file to a Dapr pub/sub topic in bulk calls, instead of one
/// call per item. Each event is completed and published exactly as
/// <see cref="DaprTopicPublisher{TCtx}"/> publishes one.
/// </summary>
/// <remarks>
/// <para>
/// The events go out in file order, in as few calls as fit: each call carries at most
/// <c>maxBulkBytes</c>, counting each event's encoded size plus
/// <see cref="DaprBulkPublisher.EntryAllowance"/>. The same limit is passed to the component as
/// <c>maxBulkPubBytes</c>, so a component that sends a call as one broker batch (Azure Service Bus,
/// Event Hubs) never gets more than its batch takes. A component without bulk publish of its own,
/// such as RabbitMQ, has the sidecar publish a call's entries separately, up to 100 at a time, so
/// their order within the call is not kept. An event too large for any call fails on its own.
/// </para>
/// <para>
/// A call that fails is a technical failure of every item in it, and the calls after it still go
/// out. The sidecar answers a call with an error whenever any of its entries failed, without saying
/// which (Dapr 1.19), so on a component that publishes the entries separately some of a failed
/// call's events may already be on the topic. They are published again, under the same ids, when the
/// file is run again; that happens even with idempotency, since their items were not done. An entry
/// the sidecar does report as failed fails only its own item. An event without the subject or time
/// its serialize step must set fails only its own item too.
/// </para>
/// <para>
/// Each call is one <c>send {topic}</c> producer span, linked to the span of each item it carries,
/// with <c>messaging.batch.message_count</c> and <c>intropy.batch.failed_count</c> (0 when the call
/// succeeds). Each event carries its own item's trace context (<c>traceparent</c>), put on it when
/// its envelope was stamped, so each consumer continues the trace of the item it handles.
/// </para>
/// <para>
/// The entries are published raw (the <c>rawPayload</c> request metadata). Otherwise the sidecar
/// sets each entry's trace context to a span of its own under the bulk call, so no consumer would
/// continue its item's trace. A raw entry reaches the broker exactly as encoded here, without the
/// <c>pubsubname</c>, <c>topic</c>, <c>traceid</c> and <c>tracestate</c> attributes the sidecar
/// would add; a Dapr subscriber still reads it as a CloudEvent, since it is one.
/// </para>
/// </remarks>
/// <typeparam name="TCtx">The type of the context.</typeparam>
/// <param name="daprClient">The Dapr client used for pub/sub publishing.</param>
/// <param name="pubSubName">The name of the Dapr pub/sub component.</param>
/// <param name="topicName">The topic to publish to.</param>
/// <param name="source">The CloudEvent source URI identifying where the data came from.</param>
/// <param name="type">The fallback CloudEvent type, used when the serialize step set none.</param>
/// <param name="maxBulkBytes">The most bytes one call carries; see the remarks.</param>
public class DaprBulkPublisher<TCtx>(
    DaprClient daprClient,
    string pubSubName,
    string topicName,
    Uri source,
    string type,
    int maxBulkBytes = DaprBulkPublisher.DefaultMaxBulkBytes) : CloudEventBatchSendStep<TCtx> where TCtx : Context
{
    private const string FailedCount = "intropy.batch.failed_count";

    private readonly int _maxBulkBytes = maxBulkBytes > DaprBulkPublisher.EntryAllowance
        ? maxBulkBytes
        : throw new ArgumentOutOfRangeException(nameof(maxBulkBytes), maxBulkBytes,
            $"A bulk call must take more than the {DaprBulkPublisher.EntryAllowance} bytes counted for each event.");

    /// <inheritdoc/>
    protected internal override (Uri Source, string Type)? EnvelopeDefaults => (source, type);

    /// <inheritdoc/>
    public override async Task<IReadOnlyList<StepResult<CloudEvent>>> ExecuteBatchAsync(
        IReadOnlyList<(CloudEvent Value, TCtx Context)> entries, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(entries);

        var results = new StepResult<CloudEvent>[entries.Count];
        var call = new List<Pending>();
        var callBytes = 0;
        for (var i = 0; i < entries.Count; i++)
        {
            var input = entries[i].Value;
            if (Unpublishable(input) is { } reason)
            {
                results[i] = new StepResult<CloudEvent>.TechnicalFailure(new TechnicalFailure(reason));
                continue;
            }

            EnvelopeCompletion.Apply(input, source, type);
            var encoded = CloudEventFormat.Formatter.EncodeStructuredModeMessage(input, out _);
            var size = encoded.Length + DaprBulkPublisher.EntryAllowance;
            if (size > _maxBulkBytes)
            {
                results[i] = new StepResult<CloudEvent>.TechnicalFailure(new TechnicalFailure(
                    $"Event '{input.Id}' takes {size} bytes of a bulk call ({encoded.Length} encoded, plus " +
                    $"{DaprBulkPublisher.EntryAllowance} for the broker's fields), more than the {_maxBulkBytes} " +
                    "one call carries. Turn on the claim check, or raise the limit as far as the broker allows."));
                continue;
            }

            if (callBytes + size > _maxBulkBytes)
            {
                await PublishAsync(call, entries, results, ct);
                call = [];
                callBytes = 0;
            }

            var link = input["traceparent"] is string parent &&
                       ActivityContext.TryParse(parent, input["tracestate"] as string, out var item)
                ? new ActivityLink(item)
                : (ActivityLink?)null;
            call.Add(new Pending(i, BulkPublishedEvent.From(encoded), link));
            callBytes += size;
        }

        if (call.Count > 0)
            await PublishAsync(call, entries, results, ct);
        return results;
    }

    /// <summary>Publishes one call's events, setting the verdict of each.</summary>
    private async Task PublishAsync(List<Pending> call, IReadOnlyList<(CloudEvent Value, TCtx Context)> entries,
        StepResult<CloudEvent>[] results, CancellationToken ct)
    {
        using var activity = MessagingTelemetry.StartSendActivity(topicName, "dapr",
            call.Where(p => p.Link is not null).Select(p => p.Link!.Value));
        activity?.SetTag("messaging.batch.message_count", call.Count);

        var metadata = new Dictionary<string, string>
        {
            ["rawPayload"] = "true",
            ["maxBulkPubBytes"] = _maxBulkBytes.ToString(CultureInfo.InvariantCulture),
        };
        BulkPublishResponse<BulkPublishedEvent> response;
        try
        {
            response = await daprClient.BulkPublishEventAsync(pubSubName, topicName,
                call.Select(p => p.Entry).ToList(), metadata, ct);
        }
        catch (Exception e) when (e is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            MessagingTelemetry.Fail(activity, e);
            activity?.SetTag(FailedCount, call.Count);
            var failure = new TechnicalFailure(
                $"The pub/sub component '{pubSubName}' did not publish a bulk call of {call.Count} events to " +
                $"topic '{topicName}': {e.Message}. Some of them may have been published; they are published " +
                "again, under the same ids, when the file is run again.");
            foreach (var pending in call)
                results[pending.Index] = new StepResult<CloudEvent>.TechnicalFailure(failure);
            return;
        }

        var positions = new Dictionary<BulkPublishedEvent, int>(ReferenceEqualityComparer.Instance);
        foreach (var pending in call)
            positions[pending.Entry] = pending.Index;
        foreach (var failed in response.FailedEntries)
        {
            var i = positions[failed.Entry.EventData];
            results[i] = new StepResult<CloudEvent>.TechnicalFailure(new TechnicalFailure(
                $"The pub/sub component '{pubSubName}' did not publish event '{entries[i].Value.Id}' to " +
                $"topic '{topicName}': {failed.ErrorMessage}"));
        }

        activity?.SetTag(FailedCount, response.FailedEntries.Count);
        if (response.FailedEntries.Count > 0)
            MessagingTelemetry.Fail(activity, "partial_failure",
                $"{response.FailedEntries.Count} of {call.Count} events were not published.");

        foreach (var pending in call)
            results[pending.Index] ??= new StepResult<CloudEvent>.Success(entries[pending.Index].Value);
    }

    /// <summary>An event waiting for its call: its position in the file, the entry the SDK sends and
    /// the link to its item's span.</summary>
    private sealed record Pending(int Index, BulkPublishedEvent Entry, ActivityLink? Link);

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
