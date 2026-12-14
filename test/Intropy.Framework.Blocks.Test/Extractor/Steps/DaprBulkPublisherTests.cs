using System.Diagnostics;
using System.Text.Json;
using CloudNative.CloudEvents;
using CloudNative.CloudEvents.SystemTextJson;
using DaprException = Dapr.DaprException;
using Dapr.Client;
using Intropy.Framework.Blocks.Extractor.Steps;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using NSubstitute;
using NSubstitute.ExceptionExtensions;

namespace Intropy.Framework.Blocks.Test.Extractor.Steps;

/// <summary>
/// The extractor's bulk publisher: a debatched file's events go to the topic in one call, each the
/// same structured CloudEvent a per-item publisher sends, and each entry the broker does not take
/// fails only its own item.
/// </summary>
public sealed class DaprBulkPublisherTests
{
    private static readonly Uri Source = new("urn:example:orders");
    private static readonly CloudEventAttribute Port =
        CloudEventAttribute.CreateExtension(CloudEventExtensionKeys.SourcePort, CloudEventAttributeType.String);
    private static readonly CloudEventAttribute TraceParent =
        CloudEventAttribute.CreateExtension("traceparent", CloudEventAttributeType.String);

    private static readonly JsonSerializerOptions SdkDefaults = new(JsonSerializerDefaults.Web);

    private readonly DaprClient _dapr = Substitute.For<DaprClient>();
    private readonly List<IReadOnlyList<BulkPublishedEvent>> _calls = [];
    private readonly List<IReadOnlyDictionary<string, string>?> _metadata = [];

    public DaprBulkPublisherTests() => Answer(_ => null);

    [Fact]
    public async Task PublishesEveryEventInOneCall_EachAsTheWholeStructuredCloudEvent()
    {
        var first = Event("order-1", data: new { OrderId = "ORD-1" });
        var second = Event("order-2", data: new { OrderId = "ORD-2" }, type: null);

        var results = await Publisher().ExecuteBatchAsync([(first, NewContext()), (second, NewContext())],
            CancellationToken.None);

        Assert.All(results, r => Assert.IsType<StepResult<CloudEvent>.Success>(r));
        var sent = Assert.Single(_calls);
        Assert.Equal(2, sent.Count);
        // The SDK sends an entry as application/cloudevents+json only when it is a Dapr CloudEvent.
        Assert.All(sent, entry => Assert.IsAssignableFrom<Dapr.CloudEvent>(entry));

        var decoded = sent.Select(Decode).ToList();
        Assert.Equal([first.Id, second.Id], decoded.Select(e => e.Id));
        Assert.Equal(["order-1", "order-2"], decoded.Select(e => e.Subject));
        Assert.Equal(["orders.accepted", "orders.fallback"], decoded.Select(e => e.Type));
        Assert.All(decoded, e =>
        {
            Assert.Equal(Source, e.Source);
            Assert.Equal(first.Time, e.Time);
            Assert.Equal("orders-in", e[Port]);
            Assert.Equal("application/json", e.DataContentType);
        });
        using var data = JsonDocument.Parse(((JsonElement)decoded[1].Data!).GetRawText());
        Assert.Equal("ORD-2", data.RootElement.GetProperty("orderId").GetString());
    }

    [Fact]
    public async Task AFailedEntryTheSidecarReports_FailsOnlyItsOwnItem_Technically()
    {
        // The SDK's contract. Dapr 1.19 reports none: when any entry fails it fails the whole call.
        Answer(entries => [new BulkPublishResponseFailedEntry<BulkPublishedEvent>(
            new BulkPublishEntry<BulkPublishedEvent>("1", entries[1], "application/cloudevents+json",
                new Dictionary<string, string>()), "broker full")]);
        var events = new[] { Event("order-1"), Event("order-2"), Event("order-3") };

        var results = await Publisher().ExecuteBatchAsync([.. events.Select(e => (e, NewContext()))],
            CancellationToken.None);

        Assert.IsType<StepResult<CloudEvent>.Success>(results[0]);
        var failure = Assert.IsType<StepResult<CloudEvent>.TechnicalFailure>(results[1]);
        Assert.Contains(events[1].Id!, failure.Value.Description, StringComparison.Ordinal);
        Assert.Contains("broker full", failure.Value.Description, StringComparison.Ordinal);
        Assert.IsType<StepResult<CloudEvent>.Success>(results[2]);
    }

    [Fact]
    public async Task AFailedCall_FailsEveryItemInIt_AndTheNextCallsStillGoOut()
    {
        var calls = 0;
        Answer(_ => ++calls == 1 ? throw new DaprException("sidecar unavailable") : null);
        var events = Enumerable.Range(1, 4).Select(i => Event($"order-{i}")).ToList();

        var results = await Publisher(maxBulkBytes: 2 * Size(events[0])).ExecuteBatchAsyncInternal(
            [.. events.Select(e => (e, NewContext()))], CancellationToken.None);

        Assert.Equal(2, _calls.Count);
        Assert.All(results.Take(2), r =>
        {
            var failure = Assert.IsType<StepResult<CloudEvent>.TechnicalFailure>(r).Value.Description;
            Assert.Contains("sidecar unavailable", failure, StringComparison.Ordinal);
            Assert.Contains("may have been published", failure, StringComparison.Ordinal);
        });
        Assert.All(results.Skip(2), r => Assert.IsType<StepResult<CloudEvent>.Success>(r));
    }

    [Fact]
    public async Task SplitsTheEventsIntoCallsWithinTheLimit_InFileOrder()
    {
        var events = Enumerable.Range(1, 5).Select(i => Event($"order-{i}")).ToList();

        var results = await Publisher(maxBulkBytes: 2 * Size(events[0]) + 1).ExecuteBatchAsync(
            [.. events.Select(e => (e, NewContext()))], CancellationToken.None);

        Assert.All(results, r => Assert.IsType<StepResult<CloudEvent>.Success>(r));
        Assert.Equal([2, 2, 1], _calls.Select(c => c.Count));
        Assert.Equal(events.Select(e => e.Id), _calls.SelectMany(c => c).Select(Decode).Select(e => e.Id));
    }

    [Fact]
    public async Task PassesTheLimitToTheComponent_AsMaxBulkPubBytes()
    {
        await Publisher(maxBulkBytes: 100_000).ExecuteBatchAsync([(Event("order-1"), NewContext())],
            CancellationToken.None);

        Assert.Equal("100000", Assert.Single(_metadata)!["maxBulkPubBytes"]);
    }

    [Fact]
    public async Task AnEventTooLargeForAnyCall_FailsOnItsOwn_AndTheOthersArePublished()
    {
        var small = Event("order-1");
        var large = Event("order-2", data: new { OrderId = "ORD-2", Lines = new string('x', 4_000) });

        var results = await Publisher(maxBulkBytes: 2 * Size(small)).ExecuteBatchAsync(
            [(small, NewContext()), (large, NewContext()), (Event("order-3"), NewContext())], CancellationToken.None);

        Assert.IsType<StepResult<CloudEvent>.Success>(results[0]);
        var failure = Assert.IsType<StepResult<CloudEvent>.TechnicalFailure>(results[1]).Value.Description;
        Assert.Contains(large.Id!, failure, StringComparison.Ordinal);
        Assert.Contains("claim check", failure, StringComparison.Ordinal);
        Assert.IsType<StepResult<CloudEvent>.Success>(results[2]);
        Assert.Equal(["order-1", "order-3"], _calls.SelectMany(c => c).Select(Decode).Select(e => e.Subject));
    }

    [Fact]
    public void ALimitThatTakesNoEvent_IsRefused() =>
        Assert.Throws<ArgumentOutOfRangeException>(() => Publisher(maxBulkBytes: DaprBulkPublisher.EntryAllowance));

    [Fact]
    public async Task EachCallIsASendSpan_WithItsMessageAndFailedCount()
    {
        using var testSource = new ActivitySource($"bulk-publisher-test-{Guid.NewGuid()}");
        var stopped = new List<Activity>();
        var trace = default(ActivityTraceId);
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source == testSource || source.Name == "Intropy.Framework.Blocks",
            Sample = (ref options) => options.Source == testSource || options.TraceId == trace
                ? ActivitySamplingResult.AllDataAndRecorded
                : ActivitySamplingResult.None,
            ActivityStopped = activity => { lock (stopped) stopped.Add(activity); }
        };
        ActivitySource.AddActivityListener(listener);
        var calls = 0;
        Answer(_ => ++calls == 2 ? throw new DaprException("sidecar unavailable") : null);
        var events = Enumerable.Range(1, 3).Select(i => Event($"order-{i}")).ToList();

        using (var root = testSource.StartActivity("test")!)
        {
            trace = root.TraceId;
            await Publisher(maxBulkBytes: 2 * Size(events[0])).ExecuteBatchAsync(
                [.. events.Select(e => (e, NewContext()))], CancellationToken.None);
        }

        var sends = stopped.Where(s => s.DisplayName == "send orders.accepted").OrderBy(s => s.StartTimeUtc).ToList();
        Assert.Equal([2, 1], sends.Select(s => s.GetTagItem("messaging.batch.message_count")));
        Assert.Equal([0, 1], sends.Select(s => s.GetTagItem("intropy.batch.failed_count")));
        Assert.Equal([ActivityStatusCode.Unset, ActivityStatusCode.Error], sends.Select(s => s.Status));
    }

    [Fact]
    public async Task AnEventWithoutASubject_FailsOnlyItself_AndTheOthersArePublished()
    {
        var unnamed = Event("order-1");
        unnamed.Subject = null;

        var results = await Publisher().ExecuteBatchAsync([(unnamed, NewContext()), (Event("order-2"), NewContext())],
            CancellationToken.None);

        Assert.Contains("Subject", Assert.IsType<StepResult<CloudEvent>.TechnicalFailure>(results[0]).Value.Description,
            StringComparison.Ordinal);
        Assert.IsType<StepResult<CloudEvent>.Success>(results[1]);
        Assert.Equal("order-2", Decode(Assert.Single(Assert.Single(_calls))).Subject);
    }

    [Fact]
    public async Task PublishesUnderOneProducerSpan_LinkedToEachItem_WhileEachEventKeepsItsItemsTrace()
    {
        using var testSource = new ActivitySource($"bulk-publisher-test-{Guid.NewGuid()}");
        var stopped = new List<Activity>();
        var trace = default(ActivityTraceId);
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source == testSource || source.Name == "Intropy.Framework.Blocks",
            Sample = (ref options) => options.Source == testSource || options.TraceId == trace
                ? ActivitySamplingResult.AllDataAndRecorded
                : ActivitySamplingResult.None,
            ActivityStopped = activity => { lock (stopped) stopped.Add(activity); }
        };
        ActivitySource.AddActivityListener(listener);
        var items = new[] { ActivityTraceId.CreateRandom(), ActivityTraceId.CreateRandom() }
            .Select(id => new ActivityContext(id, ActivitySpanId.CreateRandom(), ActivityTraceFlags.Recorded))
            .ToList();
        var events = items.Select((item, i) =>
        {
            var e = Event($"order-{i}");
            e[TraceParent] = $"00-{item.TraceId}-{item.SpanId}-01";
            return e;
        }).ToList();

        Activity root;
        using (root = testSource.StartActivity("test")!)
        {
            trace = root.TraceId;
            await Publisher().ExecuteBatchAsync([.. events.Select(e => (e, NewContext()))], CancellationToken.None);
        }

        var send = Assert.Single(stopped, s => s.DisplayName == "send orders.accepted");
        Assert.Equal(ActivityKind.Producer, send.Kind);
        Assert.Equal(root.SpanId, send.ParentSpanId);
        Assert.Equal(2, send.GetTagItem("messaging.batch.message_count"));
        Assert.Equal(0, send.GetTagItem("intropy.batch.failed_count"));
        Assert.Equal(items.Select(i => i.SpanId), send.Links.Select(l => l.Context.SpanId));
        Assert.Equal(events.Select(e => e[TraceParent]), Assert.Single(_calls).Select(Decode).Select(e => e[TraceParent]));
    }

    [Fact]
    public async Task PublishesTheEntriesRaw_SoTheSidecarKeepsEachEventsTraceContext()
    {
        await Publisher().ExecuteBatchAsync([(Event("order-1"), NewContext()), (Event("order-2"), NewContext())],
            CancellationToken.None);

        // Without it the sidecar gives every entry a trace context of its own under the bulk call.
        var metadata = Assert.Single(_metadata);
        Assert.NotNull(metadata);
        Assert.Equal("true", metadata["rawPayload"]);
    }

    private DaprBulkPublisher<Context> Publisher(int maxBulkBytes = DaprBulkPublisher.DefaultMaxBulkBytes) =>
        new(_dapr, "pubsub", "orders.accepted", Source, "orders.fallback", maxBulkBytes);

    /// <summary>What an event counts against a call's limit: its size encoded as the publisher
    /// completes it, plus the allowance.</summary>
    private static int Size(CloudEvent cloudEvent)
    {
        EnvelopeCompletion.Apply(cloudEvent, Source, "orders.fallback");
        return CloudEventFormat.Formatter.EncodeStructuredModeMessage(cloudEvent, out _).Length +
               DaprBulkPublisher.EntryAllowance;
    }

    /// <summary>Answers each bulk call with the entries <paramref name="failed"/> picks, recording the
    /// call.</summary>
    private void Answer(Func<IReadOnlyList<BulkPublishedEvent>, List<BulkPublishResponseFailedEntry<BulkPublishedEvent>>?> failed) =>
        _dapr.BulkPublishEventAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<IReadOnlyList<BulkPublishedEvent>>(),
                Arg.Any<Dictionary<string, string>>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                var entries = call.ArgAt<IReadOnlyList<BulkPublishedEvent>>(2);
                lock (_calls)
                {
                    _calls.Add(entries);
                    _metadata.Add(call.ArgAt<Dictionary<string, string>?>(3));
                }
                return Task.FromResult(new BulkPublishResponse<BulkPublishedEvent>(failed(entries) ?? []));
            });

    /// <summary>The entry as the SDK writes it (its default options are the web defaults), read back
    /// as the CloudEvent a subscriber receives.</summary>
    private static CloudEvent Decode(BulkPublishedEvent entry) =>
        new JsonEventFormatter().DecodeStructuredModeMessage(
            JsonSerializer.SerializeToUtf8Bytes(entry, SdkDefaults), null,
            [Port, TraceParent]);

    private static CloudEvent Event(string subject, object? data = null, string? type = "orders.accepted")
    {
        var cloudEvent = new CloudEvent
        {
            Id = Guid.NewGuid().ToString(),
            Subject = subject,
            Time = new DateTimeOffset(2026, 12, 1, 8, 0, 0, TimeSpan.Zero),
            DataContentType = "application/json",
            Data = data ?? new { OrderId = subject },
            Type = type,
        };
        cloudEvent[Port] = "orders-in";
        return cloudEvent;
    }

    private static Context NewContext() => new(new Dictionary<string, string>());
}
