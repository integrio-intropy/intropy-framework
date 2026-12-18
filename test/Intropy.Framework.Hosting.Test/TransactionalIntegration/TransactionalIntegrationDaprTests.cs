using System.Globalization;
using System.Net;
using System.Text;
using Dapr.Client;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Networks;
using Intropy.Framework.Adapters.File;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.TransactionalIntegration.Receive.Steps;
using Intropy.Framework.Blocks.TransactionalIntegration.Send;
using Intropy.Framework.Core.Configuration;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Hosting.Common;
using Intropy.Framework.Hosting.FileSweeps;
using Intropy.Framework.Hosting.Sweeps;
using Intropy.Framework.Hosting.Jobs;
using Intropy.Framework.Hosting.TransactionalIntegration;
using Intropy.Framework.Testing.Adapters;
using Intropy.Framework.Testing.Delivery;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Intropy.Framework.Hosting.Test.TransactionalIntegration;

/// <summary>
/// Startup with a real Dapr/RabbitMQ internal queue and no subscription queue yet. The receive pipeline,
/// publisher, callback and source completion are real; the send pipeline records delivered data.
/// </summary>
[Trait("Category", "Integration")]
public class TransactionalIntegrationDaprTests : IAsyncLifetime
{
    private const string AppId = "test-hop";
    private const string PubSubName = "test-system-queue-pubsub";
    private const string Topic = $"internal-{AppId}";
    private const string Queue = $"{AppId}-{Topic}";
    private const string Source = "inbox";
    private const int HttpPort = 3500;
    private const int GrpcPort = 50001;

    private INetwork _network = null!;
    private IContainer _rabbit = null!;
    private IContainer? _sidecar;
    private readonly int _appPort = AppCallbackDelivery.AvailablePort();

    public async Task InitializeAsync()
    {
        _network = new NetworkBuilder().Build();
        await _network.CreateAsync();
        _rabbit = new ContainerBuilder("rabbitmq:3-management")
            .WithNetwork(_network)
            .WithNetworkAliases("rabbitmq")
            .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("Server startup complete"))
            .Build();
        await _rabbit.StartAsync();
    }

    [Fact]
    public async Task MissingQueue_ProbesBeforeSweeping_AndDeliversTheRealFile()
    {
        using var client = await StartSidecarAsync(withSubscription: true);
        await AssertPublishCanSucceedWithoutAQueueAsync(client);
        var source = new InMemoryFileAdapter().AddFile("ORD-1001.json", "{\"orderId\":\"ORD-1001\"}");
        var sink = new RecordingSendPipeline();
        var completion = new QueueCheckedCompletion(this);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(60));

        var summary = await RunOnceAsync(Services(client, source, sink, completion), deadline.Token);
        var delivered = await sink.Delivered.Task.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal("{\"orderId\":\"ORD-1001\"}", Encoding.UTF8.GetString(delivered));
        Assert.Equal(1, sink.Count); // probes never enter the send pipeline
        Assert.True(completion.QueueExistedAtCompletion);
        Assert.Empty(source.Files);
        Assert.Equal(new RunSummary(Processed: 1, Failed: 0, Skipped: 0), summary);
    }

    [Fact]
    public async Task AClaimCheckedFile_TravelsAsAPointer_AndArrivesIntact()
    {
        using var client = await StartSidecarAsync(withSubscription: true);
        const string payload = "{\"orderId\":\"ORD-1001\",\"note\":\"too big to ride along\"}";
        var source = new InMemoryFileAdapter().AddFile("ORD-1001.json", payload);
        var claims = new InMemoryFileAdapter();
        var sink = new RecordingSendPipeline();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(60));

        var summary = await RunOnceAsync(Services(client, source, sink, FileCompletion.Delete,
            claimStore: claims), deadline.Token);
        var delivered = await sink.Delivered.Task.WaitAsync(TimeSpan.FromSeconds(10));

        // The payload went to the claim store and came back out of it, over a real broker, without the
        // send pipeline knowing: what it received is the file, byte for byte.
        Assert.Equal(payload, Encoding.UTF8.GetString(delivered));
        var claim = Assert.Single(claims.Files);
        Assert.Equal(payload, Encoding.UTF8.GetString(claim.Value));
        // Keyed by component, date and the id the message carries, so a dead-lettered message leads
        // back to its payload.
        Assert.Matches($@"^{AppId}/\d{{4}}/\d{{2}}/\d{{2}}/[0-9a-f-]{{36}}$", claim.Key);
        Assert.Empty(source.Files);
        Assert.Equal(new RunSummary(Processed: 1, Failed: 0, Skipped: 0), summary);
    }

    [Fact]
    public async Task NeverMode_KeepsTheStoreRegistered_AndStillSendsThePayloadInline()
    {
        // The rollback state: claims are no longer written, but the store stays registered so messages
        // already carrying a pointer can still be resolved and drained.
        using var client = await StartSidecarAsync(withSubscription: true);
        const string payload = "{\"orderId\":\"ORD-1003\",\"note\":\"inline again\"}";
        var source = new InMemoryFileAdapter().AddFile("ORD-1003.json", payload);
        var claims = new InMemoryFileAdapter();
        var sink = new RecordingSendPipeline();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(60));

        var summary = await RunOnceAsync(Services(client, source, sink, FileCompletion.Delete,
            claimStore: claims, claimCheckMode: ClaimCheckMode.Never), deadline.Token);
        var delivered = await sink.Delivered.Task.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(payload, Encoding.UTF8.GetString(delivered));
        Assert.Empty(claims.Files);
        Assert.Empty(source.Files);
        Assert.Equal(new RunSummary(Processed: 1, Failed: 0, Skipped: 0), summary);
    }

    [Fact]
    public async Task MissingSubscription_LeavesTheSourceUntouched_AndExitsAsInfrastructureFailure()
    {
        using var client = await StartSidecarAsync(withSubscription: false);
        await AssertPublishCanSucceedWithoutAQueueAsync(client);
        var source = new InMemoryFileAdapter().AddFile("ORD-1001.json", "order");
        // Any source listing/reading would throw: the gate must fail before source I/O begins.
        source.ReadException = new InvalidOperationException("The source must not be touched while probing");
        var sink = new RecordingSendPipeline();
        using var host = Host(Services(client, source, sink, FileCompletion.Delete,
            internalQueueReadyTimeout: TimeSpan.FromSeconds(2)));
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var exitCode = await host.RunComponentAsync(deadline.Token);

        Assert.Equal(JobExitCodes.InfrastructureFailure, exitCode);
        Assert.True(source.Files.ContainsKey("ORD-1001.json"));
        Assert.Equal(0, sink.Count);
        Assert.False(await QueueExistsAsync());
    }

    private static IHost Host(ServiceCollection services) =>
        new HostBuilder().ConfigureServices(host =>
        {
            foreach (var service in services)
                host.Add(service);
        }).Build();

    /// <summary>Runs the integration's job once inside a started host, then drains the send side
    /// and stops the host, the way a run-once process does around its sidecar.</summary>
    private static async Task<RunSummary> RunOnceAsync(ServiceCollection services, CancellationToken ct)
    {
        using var host = Host(services);
        await host.StartAsync(ct);
        try
        {
            RunSummary summary;
            await using (var scope = host.Services.CreateAsyncScope())
                summary = await scope.ServiceProvider.GetRequiredService<TransactionalIntegrationJob<Context>>()
                    .ExecuteAsync(ct);
            await host.Services.GetRequiredService<SendSideService>().DrainAsync(ct);
            return summary;
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    private ServiceCollection Services(DaprClient client, IFileAdapter source, ISendPipeline<Context> sink,
        FileCompletion completion, TimeSpan? internalQueueReadyTimeout = null, IFileAdapter? claimStore = null,
        ClaimCheckMode claimCheckMode = ClaimCheckMode.Always)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(client);
        services.AddIntropyFramework(options =>
        {
            options.ComponentName = AppId;
            options.ServiceNamespace = "test";
            options.PubSubName = PubSubName;
            options.TopicName = Topic;
        });
        services.AddKeyedSingleton(Source, source);
        services.AddSingleton(sink);
        if (claimStore is not null)
            services.AddKeyedSingleton(ClaimStoreServiceCollectionExtensions.ClaimStoreKey, claimStore);
        services.AddTransactionalIntegration(new TransactionalIntegrationDefinition<Context>
        {
            SourcePort = Source,
            Completion = completion,
            Configure = options =>
            {
                options.CallbackPort = _appPort;
                options.IdleTimeout = TimeSpan.FromSeconds(1);
                options.PostIdleGracePeriod = TimeSpan.FromSeconds(5);
                options.InternalQueueReadyTimeout = internalQueueReadyTimeout ?? TimeSpan.FromSeconds(30);
                options.InternalQueueProbeInterval = TimeSpan.FromMilliseconds(100);
                options.ClaimCheckMode = claimCheckMode;
            }
        });
        return services;
    }

    private async Task<DaprClient> StartSidecarAsync(bool withSubscription)
    {
        var builder = new ContainerBuilder("daprio/daprd:1.18.1")
            .WithNetwork(_network)
            .WithExtraHost("host.docker.internal", "host-gateway")
            .WithResourceMapping(Encoding.UTF8.GetBytes(PubSub), "/resources/pubsub.yaml");
        if (withSubscription)
            builder = builder.WithResourceMapping(Encoding.UTF8.GetBytes(Subscription), "/resources/subscription.yaml");
        _sidecar = builder
            .WithCommand("./daprd", "--app-id", AppId,
                "--app-port", _appPort.ToString(CultureInfo.InvariantCulture),
                "--app-protocol", "grpc", "--app-channel-address", "host.docker.internal",
                "--dapr-http-port", HttpPort.ToString(CultureInfo.InvariantCulture),
                "--dapr-grpc-port", GrpcPort.ToString(CultureInfo.InvariantCulture),
                "--resources-path", "/resources")
            .WithPortBinding(HttpPort, true)
            .WithPortBinding(GrpcPort, true)
            // Outbound readiness deliberately does not wait for the app/subscription.
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(request => request
                .ForPort(HttpPort).ForPath("/v1.0/healthz/outbound").ForStatusCode(HttpStatusCode.NoContent)))
            .Build();
        await _sidecar.StartAsync();
        return new DaprClientBuilder()
            .UseHttpEndpoint($"http://{_sidecar.Hostname}:{_sidecar.GetMappedPublicPort(HttpPort)}")
            .UseGrpcEndpoint($"http://{_sidecar.Hostname}:{_sidecar.GetMappedPublicPort(GrpcPort)}")
            .Build();
    }

    private async Task AssertPublishCanSucceedWithoutAQueueAsync(DaprClient client)
    {
        Assert.False(await QueueExistsAsync());
        var publisher = new DaprTopicEnqueuer<Context>(client, PubSubName, Topic,
            new FrameworkOptions { ComponentName = AppId, ServiceNamespace = "test" });
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await publisher.PublishProbeAsync(Guid.NewGuid().ToString(), deadline.Token);
        Assert.False(await QueueExistsAsync()); // even publisherConfirm cannot detect unroutable publishes
    }

    private async Task<bool> QueueExistsAsync()
    {
        var result = await _rabbit.ExecAsync(["rabbitmqctl", "-q", "list_queues", "name"]);
        Assert.Equal(0, result.ExitCode);
        return result.Stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Any(line => line.Trim() == Queue);
    }

    public async Task DisposeAsync()
    {
        if (_sidecar is not null)
            await _sidecar.DisposeAsync();
        await _rabbit.DisposeAsync();
        await _network.DisposeAsync();
    }

    private sealed class RecordingSendPipeline : ISendPipeline<Context>
    {
        private int _count;
        public int Count => Volatile.Read(ref _count);
        public TaskCompletionSource<byte[]> Delivered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<(StepResult<byte[]> Result, Context Context)> Execute(ReadOnlyMemory<byte> input,
            Context context, CancellationToken ct = default)
        {
            Interlocked.Increment(ref _count);
            Delivered.TrySetResult(input.ToArray());
            return Task.FromResult(((StepResult<byte[]>)new StepResult<byte[]>.Success("sent"u8.ToArray()), context));
        }
    }

    private sealed class QueueCheckedCompletion(TransactionalIntegrationDaprTests test) : FileCompletion
    {
        public bool QueueExistedAtCompletion { get; private set; }

        public override async Task CompleteAsync(IFileAdapter source, SweptFile file, SweepOutcome outcome)
        {
            QueueExistedAtCompletion = await test.QueueExistsAsync();
            if (!QueueExistedAtCompletion)
                throw new InvalidOperationException("Source completion ran without the destination queue");
            await source.DeleteAsync(file.Name);
        }
    }

    private const string PubSub = $"""
        apiVersion: dapr.io/v1alpha1
        kind: Component
        metadata:
          name: {PubSubName}
        spec:
          type: pubsub.rabbitmq
          version: v1
          metadata:
            - name: connectionString
              value: amqp://guest:guest@rabbitmq:5672
            - name: durable
              value: "true"
            - name: deletedWhenUnused
              value: "false"
            - name: deliveryMode
              value: "2"
            - name: publisherConfirm
              value: "true"
        """;

    private const string Subscription = $"""
        apiVersion: dapr.io/v2alpha1
        kind: Subscription
        metadata:
          name: test-hop
        spec:
          pubsubname: {PubSubName}
          topic: {Topic}
          routes:
            default: /hop
        scopes:
          - {AppId}
        """;
}
