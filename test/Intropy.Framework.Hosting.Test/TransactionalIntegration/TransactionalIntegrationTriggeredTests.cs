using CloudNative.CloudEvents;
using Dapr.Client;
using Intropy.Framework.Adapters.File;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.TransactionalIntegration.Receive.Steps;
using Intropy.Framework.Blocks.TransactionalIntegration.Send;
using Intropy.Framework.Core.Configuration;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Hosting.Jobs;
using Intropy.Framework.Hosting.Sweeps;
using Intropy.Framework.Hosting.Test.Messaging;
using Intropy.Framework.Hosting.TransactionalIntegration;
using Intropy.Framework.Testing.Adapters;
using Intropy.Framework.Testing.Delivery;
using Intropy.Framework.Testing.Topics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using NSubstitute;

namespace Intropy.Framework.Hosting.Test.TransactionalIntegration;

/// <summary>
/// A Transactional Integration run on triggers: one app callback serves both its queue and its
/// trigger. The send side consumes whether or not a run is in progress; each trigger sweeps the
/// source.
/// </summary>
public class TransactionalIntegrationTriggeredTests
{
    private const string PubSub = "test-pubsub";
    private const string Topic = "test-topic";

    private readonly int _port = AppCallbackDelivery.AvailablePort();
    private readonly InMemoryFileAdapter _source = new();
    private readonly ISendPipeline<Context> _sendPipeline = Substitute.For<ISendPipeline<Context>>();

    public TransactionalIntegrationTriggeredTests() =>
        _sendPipeline.Execute(Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<Context>(), Arg.Any<CancellationToken>())
            .Returns(call => ((StepResult<byte[]>)new StepResult<byte[]>.Success([]), call.Arg<Context>()));

    [Fact]
    public async Task OneCallback_ConsumesTheQueueBetweenRuns_AndSweepsOnEachTrigger()
    {
        using var host = Host();
        var component = host.RunComponentAsync();
        using var client = new AppCallbackClient(_port);
        await client.WaitUntilListeningAsync();
        using var delivery = new AppCallbackDelivery(_port, PubSub, Topic);

        // Before any run: the queue is consumed all the same.
        var ack = await delivery.DeliverAsync(new CloudEvent
        {
            Id = "left-by-an-earlier-run", Source = new Uri("urn:test"), Type = "file.received",
            DataContentType = "application/json", Data = "order"
        });
        _source.AddFile("ORD-1.json", "order");
        var bindings = await client.ListInputBindingsAsync();
        await client.TriggerAsync("orders-ti-trigger");
        var enqueuer = (FakeEnqueueStep<Context>)host.Services.GetRequiredService<EnqueueStep<Context>>();
        await WaitUntilAsync(() => enqueuer.Count == 1 && _source.Files.Count == 0);
        host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();

        Assert.Equal(0, await component.WaitAsync(TimeSpan.FromSeconds(30)));
        Assert.Equal(DeliveryAck.Success, ack);
        Assert.Equal(["orders-ti-trigger"], bindings.Bindings);
        await _sendPipeline.Received(1).Execute(Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<Context>(),
            Arg.Any<CancellationToken>());
    }

    private IHost Host() =>
        new HostBuilder().ConfigureServices(services =>
        {
            services.AddSingleton(Substitute.For<DaprClient>());
            services.AddIntropyFramework(options =>
            {
                options.ComponentName = "orders-ti";
                options.ServiceNamespace = "test";
            });
            services.AddKeyedSingleton<IFileAdapter>("inbox", _source);
            services.AddSourcePort("inbox");
            services.AddSingleton<EnqueueStep<Context>>(sp =>
                new FakeEnqueueStep<Context>(sp.GetRequiredService<FrameworkOptions>()));
            services.AddSingleton(_sendPipeline);
            services.AddTransactionalIntegration(options =>
            {
                options.DaprPubSubName = PubSub;
                options.DaprTopicName = Topic;
                options.CallbackPort = _port;
                options.PostIdleGracePeriod = TimeSpan.FromSeconds(1);
            }, job => job.Mode = JobMode.Triggered);
        }).Build();

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "The condition was not met in time");
            await Task.Delay(10);
        }
    }
}
