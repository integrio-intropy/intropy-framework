using Dapr.AppCallback.Autogen.Grpc.v1;
using Grpc.Core;
using Intropy.Framework.Hosting.Jobs;
using Intropy.Framework.Hosting.Messaging;
using Intropy.Framework.Testing.Delivery;
using Microsoft.Extensions.Logging.Abstractions;

namespace Intropy.Framework.Hosting.Test.Messaging;

/// <summary>
/// The app callback triggering jobs: it announces the triggers' input bindings to the sidecar, and
/// a binding event starts a run of its job and is acknowledged at once.
/// </summary>
public sealed class MessageCallbackServerTriggerTests
{
    [Fact]
    public async Task AnnouncesTheTriggersInputBindings_AndNoSubscription()
    {
        await using var server = await TriggerServer.StartAsync();

        var bindings = await server.Client.ListInputBindingsAsync();
        var subscriptions = await server.Client.ListTopicSubscriptionsAsync();

        Assert.Equal(["orders-trigger"], bindings.Bindings);
        Assert.Empty(subscriptions.Subscriptions);
    }

    [Fact]
    public async Task ABindingEvent_StartsARun_AndIsAcknowledgedBeforeTheRunEnds()
    {
        await using var server = await TriggerServer.StartAsync();

        var response = await server.Client.TriggerAsync("orders-trigger")
            .WaitAsync(TimeSpan.FromSeconds(10));

        Assert.NotNull(response);
        await server.Ran.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task ABindingEventWhileTheJobRuns_IsAcknowledged()
    {
        await using var server = await TriggerServer.StartAsync();
        await server.Client.TriggerAsync("orders-trigger");
        await server.Ran.WaitAsync(TimeSpan.FromSeconds(10));

        var skipped = await server.Client.TriggerAsync("orders-trigger");

        Assert.NotNull(skipped);
    }

    [Fact]
    public async Task ABindingEventForAnUnknownBinding_IsRefused()
    {
        await using var server = await TriggerServer.StartAsync();

        var refused = await Assert.ThrowsAsync<RpcException>(() =>
            server.Client.TriggerAsync("something-else"));

        Assert.Equal(StatusCode.NotFound, refused.StatusCode);
    }

    [Fact]
    public async Task AMessage_IsLeftForRedelivery_WhenTheCallbackServesTriggersOnly()
    {
        await using var server = await TriggerServer.StartAsync();

        var response = await server.Client.OnTopicEventAsync(new TopicEventRequest { Id = "msg-1", Topic = "orders" });

        Assert.Equal(TopicEventResponse.Types.TopicEventResponseStatus.Retry, response.Status);
    }

    /// <summary>A callback that serves one trigger and no subscription. Its job runs until the
    /// server is disposed.</summary>
    private sealed class TriggerServer : IAsyncDisposable
    {
        private readonly TaskCompletionSource _ran = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly JobTriggers _triggers;
        private readonly MessageCallbackServer _server;

        private TriggerServer()
        {
            var port = AppCallbackDelivery.AvailablePort();
            _triggers = new JobTriggers([new JobTrigger("orders-trigger", "orders", async (_, ct) =>
            {
                _ran.TrySetResult();
                await _release.Task.WaitAsync(ct);
            })], NullLogger.Instance);
            _triggers.Open();
            _server = new MessageCallbackServer(consumer: null, bulkConsumer: null, port, NullLoggerFactory.Instance,
                _triggers);
            Client = new AppCallbackClient(port);
        }

        public AppCallbackClient Client { get; }

        public Task Ran => _ran.Task;

        public static async Task<TriggerServer> StartAsync()
        {
            var server = new TriggerServer();
            await server._server.StartAsync(CancellationToken.None);
            return server;
        }

        public async ValueTask DisposeAsync()
        {
            _release.TrySetResult();
            await _triggers.StopAsync(CancellationToken.None);
            Client.Dispose();
            await _server.StopAsync(CancellationToken.None);
            await _server.DisposeAsync();
            await _triggers.DisposeAsync();
        }
    }
}
