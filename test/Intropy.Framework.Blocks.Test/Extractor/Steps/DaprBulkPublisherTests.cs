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
    public async Task AnEntryTheBrokerDoesNotTake_FailsOnlyItsOwnItem_Technically()
    {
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
    public async Task ACallThatFails_IsATechnicalFailureOfEveryItem()
    {
        _dapr.BulkPublishEventAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<IReadOnlyList<BulkPublishedEvent>>(),
                Arg.Any<Dictionary<string, string>>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new DaprException("sidecar unavailable"));

        var results = await Publisher().ExecuteBatchAsyncInternal(
            [(Event("order-1"), NewContext()), (Event("order-2"), NewContext())], CancellationToken.None);

        Assert.All(results, r => Assert.Contains("sidecar unavailable",
            Assert.IsType<StepResult<CloudEvent>.TechnicalFailure>(r).Value.Description, StringComparison.Ordinal));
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
        Assert.Equal(items.Select(i => i.SpanId), send.Links.Select(l => l.Context.SpanId));
        Assert.Equal(events.Select(e => e[TraceParent]), Assert.Single(_calls).Select(Decode).Select(e => e[TraceParent]));
    }

    [Fact]
    public async Task PublishesTheEntriesRaw_SoTheSidecarKeepsEachEventsTraceContext()
    {
        await Publisher().ExecuteBatchAsync([(Event("order-1"), NewContext()), (Event("order-2"), NewContext())],
            CancellationToken.None);

        // Without it the sidecar gives every entry the bulk call's traceparent.
        var metadata = Assert.Single(_metadata);
        Assert.NotNull(metadata);
        Assert.Equal("true", metadata["rawPayload"]);
    }

    private DaprBulkPublisher<Context> Publisher() =>
        new(_dapr, "pubsub", "orders.accepted", Source, "orders.fallback");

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
