using Azure.Messaging.ServiceBus;
using Intropy.Contracts.BusinessIncidentService;
using Intropy.Contracts.IdempotencyService;
using Intropy.Framework.Adapters.File;
using Intropy.Framework.Blocks.Extractor.Steps;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Core.Configuration;
using Intropy.Framework.Hosting.Common;
using Intropy.Framework.Hosting.Extractor;
using Intropy.Framework.Hosting.Jobs;
using Intropy.Framework.Testing.Adapters;
using Intropy.Framework.Testing.Services;
using Microsoft.Extensions.DependencyInjection;
using Action = Intropy.Contracts.IdempotencyService.Action;

namespace Intropy.Framework.Adapters.ServiceBus.Test;

/// <summary>
/// A Service Bus source port through a real extractor, with the public API only: each message is
/// published once and completed, its copy archived on receipt under its message id, and checked
/// for duplicates by its sequence number; a message published before is a duplicate and completed; a message whose publish fails is left for
/// Service Bus to deliver again.
/// </summary>
[System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1001:Types that own disposable fields should be disposable",
    Justification = "The fake receiver has no connection to close.")]
public sealed class ServiceBusExtractorTests
{
    private const string Port = "orders";

    private readonly FakeReceiver _receiver = new();
    private readonly FakeIdempotencyServiceClient _idempotency = new();
    private readonly RecordingDeserializer _deserializer = new();
    private readonly RecordingSender _sender = new();
    private readonly InMemoryFileAdapter _archive = new();

    [Fact]
    public async Task EachMessage_IsPublishedOnce_ArchivedUnderItsId_AndCompleted()
    {
        _receiver.Add(Messages.Received("a", body: "[1]", sequenceNumber: 1),
            Messages.Received("b", body: "[2]", sequenceNumber: 2));
        await using var provider = Extractor();

        var summary = await RunAsync(provider);

        Assert.Equal(new RunSummary(2, 0, 0), summary);
        Assert.Equal(["[1]", "[2]"], _sender.Sent.Select(e => (string)e.Data!));
        Assert.Equal(["a", "b"], _receiver.Completed);
        Assert.Equal(["orders:1", "orders:2"], _idempotency.Committed.Select(m => m.Id));
        Assert.Collection(_archive.Files.Keys.Order(StringComparer.Ordinal),
            key => Assert.Contains("/a", key, StringComparison.Ordinal),
            key => Assert.Contains("/b", key, StringComparison.Ordinal));
    }

    [Fact]
    public async Task ThePipeline_StartsWithTheMessagesContext()
    {
        _receiver.Add(Messages.Received("a", sequenceNumber: 7,
            properties: new Dictionary<string, object> { ["eventType"] = "update" }));
        await using var provider = Extractor();

        await RunAsync(provider);

        var context = Assert.Single(_deserializer.Contexts);
        Assert.Equal(Port, context[SourceContextKeys.SourcePort]);
        Assert.Equal("a", context[SourceContextKeys.SourceItem]);
        Assert.Equal("a", context[ServiceBusContextKeys.MessageId]);
        Assert.Equal("update", context[ServiceBusContextKeys.Property("eventType")]);
        Assert.Equal("orders:7", context[SourceContextKeys.IdempotencyKey]);
        Assert.True(context.ContainsKey(SourceContextKeys.ReceivedAt));
    }

    [Fact]
    public async Task AMessagePublishedBefore_IsADuplicate_AndCompleted()
    {
        _receiver.Add(Messages.Received("a"));
        _idempotency.NextStatus = new StatusResponse(Action.Ignore, Reason.SameData);
        await using var provider = Extractor();

        var summary = await RunAsync(provider);

        Assert.Equal(new RunSummary(0, 0, 1), summary);
        Assert.Empty(_sender.Sent);
        Assert.Equal(["a"], _receiver.Completed);
    }

    [Fact]
    public async Task AMessageWhosePublishFails_IsLeftForServiceBusToDeliverAgain()
    {
        _receiver.Add(Messages.Received("a"));
        _sender.Fail = true;
        await using var provider = Extractor();

        var summary = await RunAsync(provider);

        Assert.Equal(new RunSummary(0, 1, 0), summary);
        Assert.Empty(_receiver.Completed);
    }

    private ServiceProvider Extractor()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddIntropyFramework(options =>
        {
            options.ComponentName = "sb-extractor";
            options.ServiceNamespace = "example";
        });
        services.AddSingleton<IIdempotencyServiceClient>(_idempotency);
        services.AddSingleton<IBusinessIncidentServiceClient>(new FakeBusinessIncidentServiceClient());
        services.AddSingleton<SendStep<Context>>(_sender);
        services.AddSingleton(new ArchiveOptions { Mode = ArchiveMode.OnReceipt });
        services.AddKeyedSingleton<IFileAdapter>(ArchiveStoreServiceCollectionExtensions.ArchiveStoreKey, _archive);
        services.AddServiceBusSource(Port, new ServiceBusSourceOptions
        {
            FullyQualifiedNamespace = "example.servicebus.windows.net",
            TopicName = "orders",
            SubscriptionName = "extractor"
        });
        services.AddKeyedSingleton<ServiceBusReceiver>(Port, _receiver);
        services.AddExtractor(
            sources => sources.Port(new ServiceBusSourcePort(Port)),
            routes => routes.On<string, string>([Port], (builder, _) => builder
                .WithDeserializer(_deserializer)
                .WithValidator(new AcceptValidator())
                .WithTransformer(new IdentityTransformer())
                .WithSerializer(new CloudEventSerializeStep<string, Context>(text => Port, _ => DateTimeOffset.UnixEpoch,
                    type: (_, _) => "orders.received"))
                .WithSenderFromServices()
                .WithSourceIdempotency()
                .WithBusinessIncidents(_ => "unknown", _ => "unknown")));
        return services.BuildServiceProvider();
    }

    private static Task<RunSummary> RunAsync(IServiceProvider provider) =>
        provider.GetRequiredService<IJob>().ExecuteAsync(CancellationToken.None);
}
