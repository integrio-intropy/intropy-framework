using System.Diagnostics;
using System.Text;
using Azure.Messaging.ServiceBus;
using Intropy.Framework.Hosting.Jobs;
using Intropy.Framework.Hosting.Sweeps;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;

namespace Intropy.Framework.Adapters.ServiceBus.Test;

public sealed class ServiceBusSweepTests : IDisposable
{
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Usage", "CA2213:Disposable fields should be disposed",
        Justification = "A fake with no connection to close.")]
    private readonly FakeReceiver _receiver = new();
    private readonly Dictionary<string, string?> _settings = new()
    {
        ["Ports:orders:Kind"] = "ServiceBus",
        ["Ports:orders:FullyQualifiedNamespace"] = "example.servicebus.windows.net",
        ["Ports:orders:TopicName"] = "orders",
        ["Ports:orders:SubscriptionName"] = "loader",
    };
    private ServiceProvider? _provider;

    [Fact]
    public async Task AConsumedOrDuplicateMessage_IsCompleted_AFailedOneIsLeftLocked()
    {
        _receiver.Add(Messages.Received("a"), Messages.Received("b"), Messages.Received("c"));

        var summary = await SweepAsync(item => item.Id switch
        {
            "a" => SweepOutcome.Consumed,
            "b" => SweepOutcome.Failed,
            _ => SweepOutcome.Duplicate,
        });

        Assert.Equal(new RunSummary(1, 1, 1), summary);
        Assert.Equal(["a", "c"], _receiver.Completed);
    }

    [Fact]
    public async Task ARun_EndsWhenAReceiveGetsNothing()
    {
        _receiver.Add(Messages.Received("a"));

        var summary = await SweepAsync(_ => SweepOutcome.Consumed);

        Assert.Equal(new RunSummary(1, 0, 0), summary);
        Assert.Equal([20, 20], _receiver.BatchSizes);
    }

    [Fact]
    public async Task ARun_HandlesAtMostMaxMessagesPerRun_AndAsksForNoMore()
    {
        _settings["Ports:orders:ReceiveBatchSize"] = "2";
        _settings["Ports:orders:MaxMessagesPerRun"] = "3";
        _receiver.Add([.. Enumerable.Range(1, 5).Select(i => Messages.Received($"m{i}"))]);

        var summary = await SweepAsync(_ => SweepOutcome.Consumed);

        Assert.Equal(new RunSummary(3, 0, 0), summary);
        Assert.Equal([2, 1], _receiver.BatchSizes);
        Assert.Equal(2, _receiver.Waiting);
    }

    [Fact]
    public async Task AFailedCompletion_KeepsTheMessage_AndCountsAsFailed()
    {
        _receiver.Add(Messages.Received("a"));
        _receiver.CompletionFailure = new ServiceBusException("The lock was lost.", ServiceBusFailureReason.MessageLockLost);

        var summary = await SweepAsync(_ => SweepOutcome.Consumed);

        Assert.Equal(new RunSummary(0, 1, 0), summary);
    }

    [Fact]
    public async Task ALockAboutToRunOut_IsRenewed_BeforeItsMessageIsHandled()
    {
        _receiver.Add(Messages.Received("soon", lockedFor: TimeSpan.FromSeconds(10)),
            Messages.Received("later", lockedFor: TimeSpan.FromMinutes(1)));
        var renewedBeforeHandling = new List<bool>();

        await SweepAsync(item =>
        {
            renewedBeforeHandling.Add(_receiver.Renewed.Contains(item.Id));
            return SweepOutcome.Consumed;
        });

        Assert.Equal(["soon"], _receiver.Renewed);
        Assert.Equal([true, false], renewedBeforeHandling);
    }

    [Theory]
    [InlineData(ServiceBusFailureReason.MessageLockLost)]
    [InlineData(ServiceBusFailureReason.ServiceBusy)]
    [InlineData(ServiceBusFailureReason.ServiceCommunicationProblem)]
    public async Task AMessageWhoseLockCannotBeRenewed_FailsWithoutBeingHandled_AndTheOthersAreHandled(
        ServiceBusFailureReason reason)
    {
        _receiver.Add(Messages.Received("lost", lockedFor: TimeSpan.FromSeconds(1)), Messages.Received("held"));
        _receiver.RenewFailures["lost"] = reason;
        var handled = new List<string>();

        var summary = await SweepAsync(item =>
        {
            handled.Add(item.Id);
            return SweepOutcome.Consumed;
        });

        Assert.Equal(["held"], handled);
        Assert.Equal(new RunSummary(1, 1, 0), summary);
        Assert.Equal(["held"], _receiver.Completed);
    }

    [Fact]
    public async Task AMessageThatFailed_IsNotHandledAgain_WhenItComesBackInTheSameRun()
    {
        // Its lock ran out during the run, so Service Bus delivered it again.
        _receiver.Add(Messages.Received("a", sequenceNumber: 5), Messages.Received("b"),
            Messages.Received("a", sequenceNumber: 5, deliveryCount: 2));
        var handled = new List<string>();

        var summary = await SweepAsync(item =>
        {
            handled.Add(item.Id);
            return item.Id == "a" ? SweepOutcome.Failed : SweepOutcome.Consumed;
        });

        Assert.Equal(["a", "b"], handled);
        Assert.Equal(new RunSummary(1, 1, 0), summary);
        Assert.Equal(["b"], _receiver.Completed);
    }

    [Fact]
    public async Task MessagesWithTheSameMessageId_AreKeptApartByTheirSequenceNumbers()
    {
        // A sender may use a business key as the message id, on every update.
        _receiver.Add(Messages.Received("sku-1", sequenceNumber: 1), Messages.Received("sku-1", sequenceNumber: 2));
        var keys = new List<string>();

        var summary = await SweepAsync(item =>
        {
            keys.Add(item.Metadata["source_idempotency_key"]);
            return SweepOutcome.Consumed;
        });

        Assert.Equal(new RunSummary(2, 0, 0), summary);
        Assert.Equal(["orders:1", "orders:2"], keys);
    }

    [Fact]
    public async Task AnApplicationPropertyWithoutAName_IsLeftOut()
    {
        _receiver.Add(Messages.Received("a", properties: new Dictionary<string, object> { [" "] = "x", ["kind"] = "update" }));
        SweptItem? swept = null;

        var summary = await SweepAsync(item =>
        {
            swept = item;
            return SweepOutcome.Consumed;
        });

        Assert.Equal(new RunSummary(1, 0, 0), summary);
        Assert.Equal("update", swept!.Metadata["servicebus.properties.kind"]);
        Assert.DoesNotContain(swept.Metadata.Keys, k => k.StartsWith("servicebus.properties.", StringComparison.Ordinal)
                                                       && k != "servicebus.properties.kind");
    }

    [Fact]
    public async Task ALockRenewalThresholdOfZero_NeverRenews()
    {
        _settings["Ports:orders:LockRenewalThreshold"] = "00:00:00";
        _receiver.Add(Messages.Received("soon", lockedFor: TimeSpan.FromSeconds(1)));

        await SweepAsync(_ => SweepOutcome.Consumed);

        Assert.Empty(_receiver.Renewed);
        Assert.Equal(["soon"], _receiver.Completed);
    }

    [Fact]
    public async Task TheItem_CarriesTheMessage()
    {
        _receiver.Add(Messages.Received("a", body: "[{\"id\":1}]", subject: "part-1", correlationId: "c-1",
            deliveryCount: 2, sequenceNumber: 42,
            properties: new Dictionary<string, object>
            {
                ["eventType"] = "update",
                ["rows"] = 20,
                ["ratio"] = 0.5,
                ["sentAt"] = new DateTimeOffset(2026, 12, 15, 8, 0, 0, TimeSpan.FromHours(1)),
                ["token"] = new byte[] { 1, 2, 3 },
            }));
        SweptItem? swept = null;
        string? body = null;

        await SweepAsync(item =>
        {
            swept = item;
            body = Encoding.UTF8.GetString(item.ReadAsync().GetAwaiter().GetResult());
            return SweepOutcome.Consumed;
        });

        var item = Assert.IsType<ServiceBusItem>(swept);
        Assert.Equal("a", item.Id);
        Assert.Equal("orders", item.Port);
        Assert.Equal("[{\"id\":1}]", body);
        Assert.Equal(new Dictionary<string, string>
        {
            ["servicebus.messageId"] = "a",
            ["source_idempotency_key"] = "orders:42",
            ["servicebus.sequenceNumber"] = "42",
            ["servicebus.enqueuedTime"] = "2026-12-15T08:59:00.0000000+00:00",
            ["servicebus.deliveryCount"] = "2",
            ["servicebus.subject"] = "part-1",
            ["servicebus.correlationId"] = "c-1",
            ["servicebus.properties.eventType"] = "update",
            ["servicebus.properties.rows"] = "20",
            ["servicebus.properties.ratio"] = "0.5",
            ["servicebus.properties.sentAt"] = "2026-12-15T08:00:00.0000000+01:00",
            ["servicebus.properties.token"] = "AQID",
        }, item.Metadata);
    }

    [Fact]
    public async Task AMessageWithoutAnId_IsKnownByItsSequenceNumber()
    {
        _receiver.Add(Messages.Received(null, sequenceNumber: 7));
        SweptItem? swept = null;

        var summary = await SweepAsync(item =>
        {
            swept = item;
            return SweepOutcome.Consumed;
        });

        Assert.Equal(new RunSummary(1, 0, 0), summary);
        Assert.Equal("seq:7", swept!.Id);
        Assert.Equal("seq:7", swept.Metadata["servicebus.messageId"]);
        Assert.Equal("orders:7", swept.Metadata["source_idempotency_key"]);
    }

    [Fact]
    public async Task EachMessage_IsTracedWithItsMessagingTags_AndSettledAsAMessageOnItsDelivery()
    {
        _receiver.Add(Messages.Received("a", deliveryCount: 3));
        var stopped = new List<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == "Intropy.Framework.Hosting",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a => { lock (stopped) stopped.Add(a); },
        };
        ActivitySource.AddActivityListener(listener);

        await SweepAsync(_ => SweepOutcome.Consumed);

        List<Activity> spans;
        lock (stopped)
            spans = [.. stopped];
        var item = Assert.Single(spans, s => (string?)s.GetTagItem("intropy.source.item") == "a"
                                             && (string?)s.GetTagItem("intropy.source.port") == "orders");
        Assert.Equal("servicebus", item.GetTagItem("messaging.system"));
        Assert.Equal("process", item.GetTagItem("messaging.operation.type"));
        Assert.Equal("example.servicebus.windows.net", item.GetTagItem("server.address"));
        Assert.Equal("a", item.GetTagItem("messaging.message.id"));
        Assert.Equal("orders", item.GetTagItem("messaging.destination.name"));
        Assert.Equal("loader", item.GetTagItem("messaging.destination.subscription.name"));
        Assert.Equal(3, item.GetTagItem("messaging.servicebus.message.delivery_count"));
        var settled = Assert.Single(spans, s => s.DisplayName == "Item.Settled" && s.ParentSpanId == item.SpanId);
        Assert.Equal("message", settled.GetTagItem("intropy.item.kind"));
        Assert.Equal(3L, settled.GetTagItem("intropy.item.attempt"));
    }

    [Fact]
    public async Task Validation_WithoutARegisteredSource_SaysHowToRegisterIt()
    {
        await using var provider = new ServiceCollection().BuildServiceProvider();
        var sweep = new ServiceBusSourcePort("orders").CreateSweep(
            new SourceSweepContext(provider, "acme-extractor", NullLoggerFactory.Instance));

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => sweep.ValidateAsync(CancellationToken.None));

        Assert.Contains("Component 'acme-extractor'", error.Message, StringComparison.Ordinal);
        Assert.Contains("AddServiceBusSource(\"orders\"", error.Message, StringComparison.Ordinal);
    }

    public void Dispose() => _provider?.Dispose();

    private async Task<RunSummary> SweepAsync(Func<SweptItem, SweepOutcome> handle)
    {
        var services = new ServiceCollection();
        services.AddServiceBusSource("orders",
            new ConfigurationBuilder().AddInMemoryCollection(_settings).Build().GetSection("Ports:orders"));
        // A component's own tests replace the receiver the same way.
        services.AddKeyedSingleton<ServiceBusReceiver>("orders", _receiver);
        services.AddSingleton<TimeProvider>(new FakeTimeProvider(Messages.Now));
        _provider = services.BuildServiceProvider();

        var sweep = new ServiceBusSourcePort("orders").CreateSweep(
            new SourceSweepContext(_provider, "acme-extractor", NullLoggerFactory.Instance));
        await sweep.ValidateAsync(CancellationToken.None);
        return await sweep.SweepAsync((item, _) => Task.FromResult(handle(item)), CancellationToken.None);
    }
}
