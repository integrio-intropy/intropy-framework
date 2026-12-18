using System.Threading.Channels;
using CloudNative.CloudEvents;
using Grpc.Core;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.TransactionalIntegration;
using Intropy.Framework.Blocks.TransactionalIntegration.Receive;
using Intropy.Framework.Blocks.TransactionalIntegration.Send;
using Intropy.Framework.Core.Pipeline.Abstractions.Failures;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Hosting.Messaging;
using Intropy.Framework.Hosting.TransactionalIntegration;
using Intropy.Framework.Testing.Delivery;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using NSubstitute;

namespace Intropy.Framework.Hosting.Test.TransactionalIntegration;

/// <summary>
/// The send side of a Transactional Integration, through its real app callback: it serves the
/// callback from host start to host stop, sends each message through its route, reports probes to
/// the readiness gate, and drains before it stops.
/// </summary>
public class SendSideServiceTests
{
    private const string PubSub = "pubsub";
    private const string Topic = "internal-test-integration";

    private readonly ISendPipeline<Context> _pipeline = Substitute.For<ISendPipeline<Context>>();

    public SendSideServiceTests() => PipelineReturns(_ => new StepResult<byte[]>.Success([]));

    private static TransactionalIntegrationOptions Options(TimeSpan? idleTimeout = null,
        TimeSpan? gracePeriod = null) => new()
    {
        DaprPubSubName = PubSub,
        DaprTopicName = Topic,
        IdleTimeout = idleTimeout ?? TimeSpan.FromMilliseconds(500),
        PostIdleGracePeriod = gracePeriod ?? TimeSpan.FromSeconds(5),
        MaxMessageProcessingTime = TimeSpan.FromSeconds(30),
        CallbackPort = AppCallbackDelivery.AvailablePort()
    };

    private static InternalQueueReadinessGate Gate(IInternalQueueProbe? probe = null) =>
        new(probe, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(1), NullLogger<InternalQueueReadinessGate>.Instance);

    private SendSideService Service(TransactionalIntegrationOptions options, InternalQueueReadinessGate? gate = null,
        TimeProvider? time = null, RoutingMessageHandler? handler = null) =>
        new(handler ?? SendRouting.Handler(_pipeline, (metadata, isRetry) => new Context(metadata, isRetry)), options,
            "test-integration", gate ?? Gate(), NullLoggerFactory.Instance, time);

    /// <summary>The send pipeline's result for each message, by its message id.</summary>
    private void PipelineReturns(Func<string, StepResult<byte[]>> result) =>
        _pipeline.Execute(Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<Context>(), Arg.Any<CancellationToken>())
            .Returns(call => (result(call.Arg<Context>().Metadata[ContextKeys.MessageId]), call.Arg<Context>()));

    private static CloudEvent Event(string id) => new()
    {
        Id = id, Source = new Uri("urn:test"), Type = "file.received", DataContentType = "application/json",
        Data = new { File = "orders.csv" }
    };

    private static AppCallbackDelivery Delivery(TransactionalIntegrationOptions options) =>
        new(options.CallbackPort!.Value, PubSub, Topic);

    [Fact]
    public async Task ServesTheCallback_FromStartUntilStop()
    {
        var options = Options();
        var service = Service(options);

        await service.StartAsync(CancellationToken.None);
        using var delivery = Delivery(options);
        Assert.Empty(await delivery.GetSubscriptionsAsync());
        await service.StopAsync(CancellationToken.None);

        var refused = await Assert.ThrowsAsync<RpcException>(() => delivery.GetSubscriptionsAsync());
        Assert.Equal(StatusCode.Unavailable, refused.StatusCode);
        await service.DisposeAsync();
    }

    [Fact]
    public async Task SendsEachMessageThroughItsRoute_AndAcknowledgesByOutcome()
    {
        PipelineReturns(id => id switch
        {
            "duplicate" => new StepResult<byte[]>.Cancelled(),
            "failing" => new StepResult<byte[]>.TechnicalFailure(new TechnicalFailure("send failed")),
            _ => new StepResult<byte[]>.Success([])
        });
        var options = Options();
        await using var service = Service(options);
        await service.StartAsync(CancellationToken.None);
        using var delivery = Delivery(options);

        var acks = new[]
        {
            await delivery.DeliverAsync(Event("processed")),
            await delivery.DeliverAsync(Event("duplicate")),
            await delivery.DeliverAsync(Event("failing"))
        };
        await service.StopAsync(CancellationToken.None);

        Assert.Equal([DeliveryAck.Success, DeliveryAck.Success, DeliveryAck.Retry], acks);
    }

    [Fact]
    public async Task LeavesAnUnroutedMessageForRedelivery()
    {
        // An integration with send routes: a message no route matches has no send pipeline, and is
        // never acknowledged.
        var options = Options();
        var handler = SendRouting.Handler(new MessageRouteTable([new PortRoute("orders-in")]));
        await using var service = Service(options, handler: handler);
        await service.StartAsync(CancellationToken.None);
        using var delivery = Delivery(options);

        var acks = new[]
        {
            await delivery.DeliverAsync(FromPort(Event("routed"), "orders-in")),
            await delivery.DeliverAsync(FromPort(Event("unrouted"), "stock-in"))
        };
        await service.StopAsync(CancellationToken.None);

        Assert.Equal([DeliveryAck.Success, DeliveryAck.Retry], acks);
    }

    [Fact]
    public async Task AcknowledgesAProbe_WithoutTheSendPipeline_AndReportsItToTheRunInProgress()
    {
        var probe = new RecordingProbe();
        var gate = Gate(probe);
        var options = Options();
        await using var service = Service(options, gate);
        await service.StartAsync(CancellationToken.None);
        using var delivery = Delivery(options);

        var ready = gate.CreateCheck()!.WaitAsync(CancellationToken.None);
        var ack = await delivery.DeliverAsync(Probe(await probe.NextAsync()));
        await ready.WaitAsync(TimeSpan.FromSeconds(10));
        await service.StopAsync(CancellationToken.None);

        Assert.Equal(DeliveryAck.Success, ack);
        await _pipeline.DidNotReceive().Execute(Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<Context>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task AcknowledgesAProbeThatArrivesBetweenRuns()
    {
        var options = Options();
        await using var service = Service(options, Gate(new RecordingProbe()));
        await service.StartAsync(CancellationToken.None);
        using var delivery = Delivery(options);

        var ack = await delivery.DeliverAsync(Probe("probe-from-an-earlier-run"));
        await service.StopAsync(CancellationToken.None);

        Assert.Equal(DeliveryAck.Success, ack);
    }

    [Fact]
    public async Task DrainAsync_OpensAFreshIdleWindow_ThenStopsServing()
    {
        // A run outlasting the idle timeout must not make the queue look idle already: the window
        // is measured from when the drain starts.
        var time = new FakeTimeProvider();
        var options = Options(idleTimeout: TimeSpan.FromSeconds(5));
        await using var service = Service(options, time: time);
        await service.StartAsync(CancellationToken.None);
        using var delivery = Delivery(options);

        time.Advance(TimeSpan.FromSeconds(10));
        var drain = service.DrainAsync(CancellationToken.None);
        await Task.Delay(100);
        time.Advance(TimeSpan.FromSeconds(1));
        await Task.Delay(100);
        Assert.False(drain.IsCompleted);

        time.Advance(TimeSpan.FromSeconds(5));
        await drain.WaitAsync(TimeSpan.FromSeconds(10));

        var refused = await Assert.ThrowsAsync<RpcException>(() => delivery.GetSubscriptionsAsync());
        Assert.Equal(StatusCode.Unavailable, refused.StatusCode);
    }

    [Fact]
    public async Task DrainAsync_ConsumesWhatArrivesBeforeTheQueueGoesIdle()
    {
        var options = Options(idleTimeout: TimeSpan.FromMilliseconds(500));
        await using var service = Service(options);
        await service.StartAsync(CancellationToken.None);
        using var delivery = Delivery(options);

        var drain = service.DrainAsync(CancellationToken.None);
        var ack = await delivery.DeliverAsync(Event("published-by-the-run"));
        await drain.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(DeliveryAck.Success, ack);
        await _pipeline.Received(1).Execute(Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<Context>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task DrainAsync_WhenTheHostIsStopping_InterruptsAMessageOutlivingTheGracePeriod()
    {
        // The host stopping is not a failure, but the message still goes back for redelivery.
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _pipeline.Execute(Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<Context>(), Arg.Any<CancellationToken>())
            .Returns(async call =>
            {
                entered.TrySetResult();
                await Task.Delay(Timeout.Infinite, call.Arg<CancellationToken>());
                return ((StepResult<byte[]>)new StepResult<byte[]>.Success([]), call.Arg<Context>());
            });
        var options = Options(idleTimeout: TimeSpan.FromHours(1), gracePeriod: TimeSpan.FromMilliseconds(200));
        await using var service = Service(options);
        await service.StartAsync(CancellationToken.None);
        using var delivery = Delivery(options);
        using var stopping = new CancellationTokenSource();

        var ack = delivery.DeliverAsync(Event("msg-1"));
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await stopping.CancelAsync();
        await service.DrainAsync(stopping.Token).WaitAsync(TimeSpan.FromSeconds(30));

        Assert.Equal(DeliveryAck.Retry, await ack.WaitAsync(TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task StopAsync_AfterTheDrain_DoesNothing()
    {
        var options = Options(idleTimeout: TimeSpan.FromMilliseconds(100));
        await using var service = Service(options);
        await service.StartAsync(CancellationToken.None);

        await service.DrainAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));
        await service.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));
    }

    private static CloudEvent Probe(string id) => new()
    {
        Id = id, Source = new Uri("urn:test-integration"), Type = InternalQueueMessageTypes.Probe
    };

    private static CloudEvent FromPort(CloudEvent cloudEvent, string port)
    {
        cloudEvent[CloudEventAttribute.CreateExtension(CloudEventExtensionKeys.SourcePort,
            CloudEventAttributeType.String)] = port;
        return cloudEvent;
    }

    /// <summary>A send route for one source port whose pipeline always succeeds.</summary>
    private sealed class PortRoute(string port) : IMessageRoute
    {
        public string? Name => port;

        public bool IsCatchAll => false;

        public bool Matches(IncomingMessage message) =>
            message.GetExtension(CloudEventExtensionKeys.SourcePort) == port;

        public void Verify(IServiceProvider scope, string componentName) { }

        public Task<PipelineOutcome> ExecuteAsync(IncomingMessage message, IServiceScopeFactory scopes,
            string componentName, CancellationToken interrupt, CancellationToken cancellationToken) =>
            Task.FromResult(new PipelineOutcome(MessageOutcome.Processed));
    }

    private sealed class RecordingProbe : IInternalQueueProbe
    {
        private readonly Channel<string> _ids = Channel.CreateUnbounded<string>();

        public Task PublishProbeAsync(string probeId, CancellationToken ct) =>
            _ids.Writer.WriteAsync(probeId, ct).AsTask();

        public Task<string> NextAsync() =>
            _ids.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
    }
}
