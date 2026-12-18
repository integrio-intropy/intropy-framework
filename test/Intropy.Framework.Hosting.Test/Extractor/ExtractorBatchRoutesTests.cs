using CloudNative.CloudEvents;
using Intropy.Contracts.BusinessIncidentService;
using Intropy.Framework.Adapters.File;
using Intropy.Framework.Blocks.Extractor;
using Intropy.Framework.Blocks.Extractor.Steps;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Core.Configuration;
using Intropy.Framework.Core.Pipeline.Abstractions.Failures;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Hosting.Extractor;
using Intropy.Framework.Hosting.Jobs;
using Intropy.Framework.Hosting.Sweeps;
using Intropy.Framework.Testing.Adapters;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;

namespace Intropy.Framework.Hosting.Test.Extractor;

/// <summary>
/// An extractor with debatching routes: each file of an <c>OnBatch</c> port is split into lines and
/// each line published as its own event. The file is completed when every line is done and kept when
/// one is not, and the same port rules apply as for <c>On</c>.
/// </summary>
public sealed class ExtractorBatchRoutesTests
{
    private readonly RecordingSender _sender = new();
    private readonly IBusinessIncidentServiceClient _incidents = Substitute.For<IBusinessIncidentServiceClient>();
    private readonly InMemoryFileAdapter _orders = new();
    private readonly InMemoryFileAdapter _invoices = new();
    private readonly List<LineContext> _itemContexts = [];

    [Fact]
    public async Task OnBatch_PublishesEveryLineOfAFile_AndCompletesTheFile()
    {
        _orders.AddFile("orders.txt", "o-1\no-2\no-3");
        _invoices.AddFile("invoice.txt", "i-1");
        await using var provider = Register(routes => routes
            .OnBatch<string, string, string>(["orders-se"], Lines("orders.accepted"))
            .On<string, string>(["invoices-no"], Whole("invoices.accepted")));

        var summary = await RunAsync(provider);

        Assert.Equal(2, summary.Processed);
        Assert.Equal(["o-1", "o-2", "o-3", "i-1"], _sender.Sent.Select(e => (string)e.Data!));
        Assert.Equal(["orders-se", "orders-se", "orders-se", "invoices-no"],
            _sender.Sent.Select(e => e[CloudEventExtensionKeys.SourcePort]));
        Assert.Empty(_orders.Files);
        Assert.Empty(_invoices.Files);
    }

    [Fact]
    public async Task OnAnyBatch_SplitsTheFilesOfEveryPort()
    {
        _orders.AddFile("orders.txt", "o-1\no-2");
        _invoices.AddFile("invoices.txt", "i-1\ni-2");
        await using var provider = Register(routes => routes.OnAnyBatch<string, string, string>(Lines("lines")));

        var summary = await RunAsync(provider);

        Assert.Equal(2, summary.Processed);
        Assert.Equal(["o-1", "o-2", "i-1", "i-2"], _sender.Sent.Select(e => (string)e.Data!));
    }

    [Fact]
    public async Task ALineNotDone_KeepsTheFile_AndTheNextRunPublishesItsLinesWithTheSameIds()
    {
        _orders.AddFile("orders.txt", "o-1\no-2\no-3");
        _sender.FailOn = "o-2";
        await using var provider = Register(routes => routes.OnAnyBatch<string, string, string>(Lines("lines")));

        var first = await RunAsync(provider);

        Assert.Equal(1, first.Failed);
        Assert.Single(_orders.Files);
        Assert.Equal(["o-1", "o-3"], _sender.Sent.Select(e => (string)e.Data!));
        var firstIds = _sender.Sent.Select(e => e.Id).ToList();

        _sender.FailOn = null;
        _sender.Sent.Clear();
        var second = await RunAsync(provider);

        Assert.Equal(1, second.Processed);
        Assert.Empty(_orders.Files);
        Assert.Equal(["o-1", "o-2", "o-3"], _sender.Sent.Select(e => (string)e.Data!));
        Assert.Equal(firstIds, [_sender.Sent[0].Id, _sender.Sent[2].Id]);
    }

    [Fact]
    public async Task ALineRaisingAnIncident_IsDone_SoTheFileIsCompleted()
    {
        _orders.AddFile("orders.txt", "o-1\nreject\no-3");
        await using var provider = Register(routes => routes.OnAnyBatch<string, string, string>(Lines("lines")));

        var summary = await RunAsync(provider);

        Assert.Equal(1, summary.Processed);
        Assert.Empty(_orders.Files);
        Assert.Equal(["o-1", "o-3"], _sender.Sent.Select(e => (string)e.Data!));
        await _incidents.ReceivedWithAnyArgs(1).Trigger(default!, default!, default!, default!, default);
    }

    [Fact]
    public async Task EachLinesContext_IsMadeByTheComponentsContextFactory_FromTheFilesMetadataAndItsOwn()
    {
        _orders.AddFile("orders.txt", "o-1\no-2");
        await using var provider = Register(routes => routes.OnAnyBatch<string, string, string>(Lines("lines")));

        await RunAsync(provider);

        Assert.Equal(2, _itemContexts.Count);
        Assert.All(_itemContexts, context =>
        {
            Assert.Equal("orders.txt", context.Metadata[SourceContextKeys.FileName]);
            Assert.Equal("orders-se", context.Metadata[SourceContextKeys.SourcePort]);
        });
        Assert.Equal(["o-1", "o-2"], _itemContexts.Select(c => c.Metadata["line"]));
    }

    [Fact]
    public void AddExtractor_RejectsARouteForEveryFileCombinedWithOtherRoutes()
    {
        var error = Assert.Throws<InvalidOperationException>(() => GetServices().AddExtractor(Sources,
            routes => routes
                .On<string, string>(["orders-se"], (builder, _) => builder)
                .OnAnyBatch<string, string, string>((builder, _) => builder),
            Factory));

        Assert.Contains("cannot be combined with other routes", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void AddExtractor_RejectsAPortRoutedByBothKindsOfRoute()
    {
        var error = Assert.Throws<InvalidOperationException>(() => GetServices().AddExtractor(Sources,
            routes => routes
                .On<string, string>(["orders-se", "invoices-no"], (builder, _) => builder)
                .OnBatch<string, string, string>(["orders-se"], (builder, _) => builder),
            Factory));

        Assert.Contains("'orders-se' is handled by more than one route", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void OnBatch_RejectsNoPorts() =>
        Assert.Throws<ArgumentException>(() =>
            new ExtractorRoutes<LineContext>().OnBatch<string, string, string>([], (builder, _) => builder));

    private static void Sources(Sources sources) => sources.Port("orders-se").Port("invoices-no");

    private static LineContext Factory(Dictionary<string, string> metadata, bool isRetry) => new(metadata, isRetry);

    /// <summary>Splits a file into its lines and publishes each as <paramref name="type"/>; a line
    /// reading <c>reject</c> fails validation.</summary>
    private Func<DebatchingExtractorBuilder<string, string, string, LineContext>, IServiceProvider,
        DebatchingExtractorBuilder<string, string, string, LineContext>> Lines(string type) =>
        (builder, _) => builder
            .WithDeserializer(new TextDeserializer())
            .Debatch((text, _) => text.Split('\n').Select(line =>
                new DebatchedItem<string>(line, line, new Dictionary<string, string> { ["line"] = line })))
            .WithValidator(new RejectValidator(_itemContexts))
            .WithTransformer(new IdentityTransformer())
            .WithSerializer(Serializer(type))
            .WithSenderFromServices()
            .WithBusinessIncidents(c => c.Metadata.GetValueOrDefault(DebatchContextKeys.ItemKey, "file"),
                _ => "lines");

    /// <summary>Publishes a whole file as one event of <paramref name="type"/>.</summary>
    private static Func<ExtractorBuilder<string, string, LineContext>, IServiceProvider,
        ExtractorBuilder<string, string, LineContext>> Whole(string type) =>
        (builder, _) => builder
            .WithDeserializer(new TextDeserializer())
            .WithValidator(new RejectValidator([]))
            .WithTransformer(new IdentityTransformer())
            .WithSerializer(Serializer(type))
            .WithSenderFromServices()
            .WithBusinessIncidents(_ => "file", _ => "file");

    private static CloudEventSerializeStep<string, LineContext> Serializer(string type) =>
        new(text => text, _ => DateTimeOffset.UnixEpoch, type: (_, _) => type);

    private ServiceProvider Register(Action<ExtractorRoutes<LineContext>> routes)
    {
        var services = GetServices();
        services.AddSingleton(_incidents);
        services.AddSingleton<SendStep<LineContext>>(_sender);
        services.AddKeyedSingleton<IFileAdapter>("orders-se", _orders);
        services.AddKeyedSingleton<IFileAdapter>("invoices-no", _invoices);
        services.AddExtractor(Sources, routes, Factory);
        return services.BuildServiceProvider();
    }

    private static Task<RunSummary> RunAsync(IServiceProvider provider) =>
        provider.GetRequiredService<ExtractorJob<LineContext>>().ExecuteAsync(CancellationToken.None);

    private static ServiceCollection GetServices()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddIntropyFramework(options =>
        {
            options.ComponentName = "lines-extractor";
            options.ServiceNamespace = "example";
        });
        return services;
    }

    /// <summary>A component's own context type, to show each line's context is made by its factory.</summary>
    public sealed record LineContext(Dictionary<string, string> Metadata, bool IsRetry = false)
        : Context(Metadata, IsRetry);

    private sealed class TextDeserializer : DeserializeStep<string, LineContext>
    {
        public override Task<(BusinessStepResult<string> Result, LineContext Context)> ExecuteAsync(
            ReadOnlyMemory<byte> input, LineContext context, CancellationToken ct) =>
            Task.FromResult<(BusinessStepResult<string>, LineContext)>(
                (new BusinessStepResult<string>.Success(System.Text.Encoding.UTF8.GetString(input.Span)), context));
    }

    private sealed class RejectValidator(List<LineContext> seen) : ValidateStep<string, LineContext>
    {
        public override Task<(BusinessStepResult<string> Result, LineContext Context)> ExecuteAsync(string input,
            LineContext context, CancellationToken ct)
        {
            lock (seen) seen.Add(context);
            BusinessStepResult<string> result = input == "reject"
                ? new BusinessStepResult<string>.Failure(new BusinessIncidentData { Description = "rejected" },
                    Retriable: false)
                : new BusinessStepResult<string>.Success(input);
            return Task.FromResult((result, context));
        }
    }

    private sealed class IdentityTransformer : TransformStep<string, string, LineContext>
    {
        public override Task<(TechnicalStepResult<string> Result, LineContext Context)> ExecuteAsync(string input,
            LineContext context, CancellationToken ct) =>
            Task.FromResult<(TechnicalStepResult<string>, LineContext)>(
                (new TechnicalStepResult<string>.Success(input), context));
    }

    private sealed class RecordingSender : SendStep<LineContext>
    {
        public string? FailOn { get; set; }

        public List<CloudEvent> Sent { get; } = [];

        public override Task<(TechnicalStepResult<CloudEvent> Result, LineContext Context)> ExecuteAsync(
            CloudEvent input, LineContext context, CancellationToken ct)
        {
            if ((string?)input.Data == FailOn)
                return Task.FromResult<(TechnicalStepResult<CloudEvent>, LineContext)>(
                    (new TechnicalStepResult<CloudEvent>.Failure(new TechnicalFailure("broker unavailable")), context));
            Sent.Add(input);
            return Task.FromResult<(TechnicalStepResult<CloudEvent>, LineContext)>(
                (new TechnicalStepResult<CloudEvent>.Success(input), context));
        }
    }
}
