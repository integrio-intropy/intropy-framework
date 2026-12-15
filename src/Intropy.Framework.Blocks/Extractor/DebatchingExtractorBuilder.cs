using CloudNative.CloudEvents;
using Intropy.Contracts.BusinessIncidentService;
using Intropy.Contracts.IdempotencyService;
using Intropy.Framework.Adapters.File;
using Intropy.Framework.Blocks.Extractor.Steps;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.Shared.Steps;
using Intropy.Framework.Core.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Blocks.Extractor;

/// <summary>
/// Builds a <see cref="DebatchingExtractor{TBatch,TItem,TOutput,TCtx}"/>: an extractor that splits
/// each source file into items and publishes one CloudEvent per item.
/// </summary>
/// <remarks>
/// The steps are those of an <see cref="ExtractorBuilder{TInput,TOutput,TCtx}"/>, split at
/// <see cref="Debatch(Func{TBatch, TCtx, IEnumerable{DebatchedItem{TItem}}})"/>: the deserializer
/// reads the whole file, and every step after the split works on one item. Extractors and the sender
/// can each run per item or once for all the file's items (<see cref="WithBatchExtractor"/>,
/// <see cref="WithBatchSender"/>).
/// </remarks>
/// <typeparam name="TBatch">The file, deserialized.</typeparam>
/// <typeparam name="TItem">One item of the file.</typeparam>
/// <typeparam name="TOutput">The published payload of one item.</typeparam>
/// <typeparam name="TCtx">The context type, of the file and of each item.</typeparam>
public class DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> where TCtx : Context
{
    private readonly string _pipelineName;
    private readonly IServiceProvider _serviceProvider;
    private readonly FrameworkOptions _frameworkOptions;
    private readonly ILogger _logger;
    private readonly string? _sourcePort;
    private readonly ContextFactory<TCtx> _contextFactory;

    private DeserializeStep<TBatch, TCtx>? _deserializer;
    private Func<TBatch, TCtx, IEnumerable<DebatchedItem<TItem>>>? _debatch;
    private readonly List<(IExtractStep<TItem, TCtx>? PerItem, BatchExtractStep<TItem, TCtx>? Batch)> _extractors = [];
    private ValidateStep<TItem, TCtx>? _validator;
    private TransformStep<TItem, TOutput, TCtx>? _transformer;
    private SerializeStep<TOutput, TCtx>? _serializer;
    private SendStep<TCtx>? _sender;
    private BatchSendStep<CloudEvent, TCtx>? _batchSender;
    private IdempotencyCheckStep<TItem, TCtx>? _idempotencyChecker;
    private IdempotencyRecordStep<CloudEvent, TCtx>? _idempotencyRecorder;
    private BusinessIncidentRouteStep<CloudEvent, TCtx>? _businessIncidentRouter;
    private IFileAdapter? _claimStore;
    private ClaimCheckPolicy? _claimCheckPolicy;
    private ArchivePolicy? _archive;
    private int _degreeOfParallelism = 1;
    private Func<TItem, TCtx, string>? _eventKey;

    private DebatchingExtractorBuilder(string pipelineName, IServiceProvider serviceProvider,
        ContextFactory<TCtx> contextFactory, string? sourcePort)
    {
        ArgumentException.ThrowIfNullOrEmpty(pipelineName);
        ArgumentNullException.ThrowIfNull(serviceProvider);
        ArgumentNullException.ThrowIfNull(contextFactory);

        _pipelineName = pipelineName;
        _serviceProvider = serviceProvider;
        _contextFactory = contextFactory;
        _sourcePort = sourcePort;

        _logger = _serviceProvider.GetService<ILoggerFactory>()
                      ?.CreateLogger<DebatchingExtractor<TBatch, TItem, TOutput, TCtx>>() ??
                  throw new InvalidOperationException(
                      $"{nameof(ILoggerFactory)} is not registered in the service provider. Please register it using services.AddLogger()");

        _frameworkOptions = _serviceProvider.GetService<FrameworkOptions>()
                            ?? throw new InvalidOperationException(
                                $"{nameof(FrameworkOptions)} is not registered in the service provider. Please register it using services.{nameof(ServiceCollectionExtensions.AddIntropyFramework)}().");
    }

    /// <summary>Creates a builder.</summary>
    /// <param name="pipelineName">The name of the pipeline.</param>
    /// <param name="serviceProvider">The service provider required services are resolved from.</param>
    /// <param name="contextFactory">Creates each item's context, given a copy of the file's metadata
    /// with the item's added; usually the component's own context factory.</param>
    /// <returns>The builder.</returns>
    public static DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> Create(string pipelineName,
        IServiceProvider serviceProvider, ContextFactory<TCtx> contextFactory) =>
        new(pipelineName, serviceProvider, contextFactory, sourcePort: null);

    /// <summary>
    /// Creates a builder for the files of one source port. The hosting layer creates port builders
    /// when it composes a route: the pipeline stamps the port on every event it publishes and keeps
    /// its idempotency records per port, as
    /// <see cref="ExtractorBuilder{TInput,TOutput,TCtx}.Create(string, IServiceProvider, string)"/>'s does.
    /// </summary>
    internal static DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> Create(string pipelineName,
        IServiceProvider serviceProvider, ContextFactory<TCtx> contextFactory, string sourcePort)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourcePort);
        return new(pipelineName, serviceProvider, contextFactory, sourcePort);
    }

    /// <summary>Configures the deserializer, which reads the whole file.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithDeserializer(
        DeserializeStep<TBatch, TCtx> deserializer)
    {
        _deserializer = deserializer;
        return this;
    }

    /// <summary>Configures the deserializer by resolving the registered <typeparamref name="TStep"/>
    /// from the service provider.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithDeserializer<TStep>()
        where TStep : DeserializeStep<TBatch, TCtx>
        => WithDeserializer(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>
    /// Configures how the file is split into items, in file order.
    /// </summary>
    /// <param name="debatch">Splits the deserialized file into its items. An exception is one
    /// business incident for the whole file.</param>
    /// <returns>The builder for method chaining.</returns>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> Debatch(Func<TBatch, IEnumerable<TItem>> debatch)
    {
        ArgumentNullException.ThrowIfNull(debatch);
        return Debatch((batch, _) => debatch(batch).Select(item => new DebatchedItem<TItem>(item)));
    }

    /// <summary>
    /// Configures how the file is split into items, in file order, with a key and metadata for each
    /// item where the file has them.
    /// </summary>
    /// <remarks>
    /// A problem found while splitting that belongs to one item travels on the item itself, so the
    /// validator fails that item and the rest go on. An exception is one business incident for the
    /// whole file.
    /// </remarks>
    /// <param name="debatch">Splits the deserialized file, given the file's context, into its items.</param>
    /// <returns>The builder for method chaining.</returns>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> Debatch(
        Func<TBatch, TCtx, IEnumerable<DebatchedItem<TItem>>> debatch)
    {
        ArgumentNullException.ThrowIfNull(debatch);
        _debatch = debatch;
        return this;
    }

    /// <summary>Adds an extractor that runs per item. Extractors, per item and batch, run in the order
    /// they are added, after the split and before the validator.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithExtractor(IExtractStep<TItem, TCtx> extractor)
    {
        ArgumentNullException.ThrowIfNull(extractor);
        _extractors.Add((extractor, null));
        return this;
    }

    /// <summary>Adds an extractor that runs per item, resolved from the service provider.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithExtractor<TStep>()
        where TStep : class, IExtractStep<TItem, TCtx>
        => WithExtractor(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>Adds an extractor that runs once for all the file's items still succeeding, such as
    /// one lookup for every reference in the file. Extractors, per item and batch, run in the order
    /// they are added.</summary>
    /// <remarks>Use a <see cref="TechnicalBatchExtractStep{TInput,TCtx}"/> for a lookup against a
    /// service you run, so an outage keeps the file without raising an incident per item.</remarks>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithBatchExtractor(
        BatchExtractStep<TItem, TCtx> extractor)
    {
        ArgumentNullException.ThrowIfNull(extractor);
        _extractors.Add((null, extractor));
        return this;
    }

    /// <summary>Adds a batch extractor resolved from the service provider.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithBatchExtractor<TStep>()
        where TStep : BatchExtractStep<TItem, TCtx>
        => WithBatchExtractor(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>Configures the validator, which checks each item after the extractors.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithValidator(ValidateStep<TItem, TCtx> validator)
    {
        _validator = validator;
        return this;
    }

    /// <summary>Configures the validator by resolving the registered <typeparamref name="TStep"/>.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithValidator<TStep>()
        where TStep : ValidateStep<TItem, TCtx>
        => WithValidator(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>Configures the transformer, from an item to its published payload.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithTransformer(
        TransformStep<TItem, TOutput, TCtx> transformer)
    {
        _transformer = transformer;
        return this;
    }

    /// <summary>Configures the transformer by resolving the registered <typeparamref name="TStep"/>.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithTransformer<TStep>()
        where TStep : TransformStep<TItem, TOutput, TCtx>
        => WithTransformer(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>Configures the serializer, from an item's payload to its CloudEvent. The event's id is
    /// set by the extractor after the serializer runs (<see cref="DebatchContextKeys.EventId"/>).</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithSerializer(
        SerializeStep<TOutput, TCtx> serializer)
    {
        _serializer = serializer;
        return this;
    }

    /// <summary>Configures the serializer by resolving the registered <typeparamref name="TStep"/>.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithSerializer<TStep>()
        where TStep : SerializeStep<TOutput, TCtx>
        => WithSerializer(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>Configures a sender that publishes each item's event on its own. Replaces any sender
    /// configured before, per item or batch.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithSender(SendStep<TCtx> sender)
    {
        ArgumentNullException.ThrowIfNull(sender);
        _sender = sender;
        _batchSender = null;
        return this;
    }

    /// <summary>Configures a per-item sender resolved by its concrete type from the service provider.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithSender<TStep>()
        where TStep : SendStep<TCtx>
        => WithSender(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>Configures the per-item sender registered as <see cref="SendStep{TCtx}"/> in the
    /// service provider.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithSenderFromServices() =>
        WithSender(ExtractorEdges.SenderFromServices<TCtx>(_serviceProvider));

    /// <summary>Publishes each item's event to a Dapr pub/sub topic, as
    /// <see cref="ExtractorBuilder{TInput,TOutput,TCtx}.WithDaprTopicPublisher"/> does.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithDaprTopicPublisher(string pubSubName,
        string topicName, Uri source, string type) =>
        WithSender(ExtractorEdges.TopicPublisher<TCtx>(_serviceProvider, pubSubName, topicName, source, type));

    /// <summary>Sends each item's event to a Dapr service by service invocation, as
    /// <see cref="ExtractorBuilder{TInput,TOutput,TCtx}.WithDaprServiceInvoker"/> does.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithDaprServiceInvoker(string appId, Uri source,
        string type, Func<IServiceProvider, HttpClient> httpClientFactory) =>
        WithSender(ExtractorEdges.ServiceInvoker<TCtx>(_serviceProvider, appId, source, type, httpClientFactory));

    /// <summary>Configures a sender that publishes every item's event in one call. Replaces any sender
    /// configured before, per item or batch.</summary>
    /// <remarks>
    /// The events reach the batch sender with their id, source port and item's trace context
    /// (<c>traceparent</c>) already set, and claim-checked when the claim check is on. Derive it from
    /// <see cref="CloudEventBatchSendStep{TCtx}"/>, so a failed call keeps the file without raising
    /// an incident per item and the claim check can measure its envelope.
    /// </remarks>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithBatchSender(
        BatchSendStep<CloudEvent, TCtx> sender)
    {
        ArgumentNullException.ThrowIfNull(sender);
        _batchSender = sender;
        _sender = null;
        return this;
    }

    /// <summary>Publishes the items' events to a Dapr pub/sub topic in bulk calls of at most
    /// <paramref name="maxBulkBytes"/> each (<see cref="DaprBulkPublisher{TCtx}"/>). Replaces any
    /// sender configured before.</summary>
    /// <param name="pubSubName">The name of the Dapr pub/sub component.</param>
    /// <param name="topicName">The topic to publish to.</param>
    /// <param name="source">The CloudEvent source URI identifying where the data came from.</param>
    /// <param name="type">The fallback CloudEvent type, used when the serialize step set none.</param>
    /// <param name="maxBulkBytes">The most bytes one call carries, counting each event's encoded size
    /// plus <see cref="DaprBulkPublisher.EntryAllowance"/>; it is also passed to the component as
    /// <c>maxBulkPubBytes</c>. Keep it within the broker's batch size.</param>
    /// <returns>The builder, for chaining.</returns>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithDaprBulkPublisher(string pubSubName,
        string topicName, Uri source, string type, int maxBulkBytes = DaprBulkPublisher.DefaultMaxBulkBytes) =>
        WithBatchSender(ExtractorEdges.BulkPublisher<TCtx>(_serviceProvider, pubSubName, topicName, source, type,
            maxBulkBytes));

    /// <summary>Configures a batch sender resolved by its concrete type from the service provider.</summary>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithBatchSender<TStep>()
        where TStep : BatchSendStep<CloudEvent, TCtx>
        => WithBatchSender(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>
    /// Configures business incident routing, per item: each item that fails raises its own incident,
    /// named by its index, key and the file's item count. A file that fails before it is split raises
    /// one incident for the file.
    /// </summary>
    /// <param name="messageIdExtractor">The id of the item an incident is about, given the item's
    /// context (or the file's, for a file-level incident). Keep it stable across runs.</param>
    /// <param name="subjectExtractor">The subject of an incident, given the same context.</param>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException"><see cref="IBusinessIncidentServiceClient"/> is not
    /// registered.</exception>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithBusinessIncidents(
        Func<TCtx, string> messageIdExtractor, Func<TCtx, string> subjectExtractor)
    {
        _businessIncidentRouter = ExtractorEdges.IncidentRouter(_serviceProvider, _frameworkOptions,
            messageIdExtractor, subjectExtractor);
        return this;
    }

    /// <summary>
    /// Configures idempotency per item, as
    /// <see cref="ExtractorBuilder{TInput,TOutput,TCtx}.WithIdempotency"/> does: an item already
    /// published is a duplicate, and the rest of the file goes on.
    /// </summary>
    /// <exception cref="InvalidOperationException"><see cref="IIdempotencyServiceClient"/> is not
    /// registered.</exception>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithIdempotency(
        Func<TItem, TCtx, string> idExtractor,
        Func<TItem, TCtx, DateTimeOffset> dateExtractor,
        Func<TItem, string>? hashGenerator = null,
        IdempotencyScope scope = IdempotencyScope.Route)
    {
        (_idempotencyChecker, _idempotencyRecorder) = ExtractorEdges.Idempotency(_serviceProvider,
            _frameworkOptions, _sourcePort, idExtractor, dateExtractor, hashGenerator, scope);
        return this;
    }

    /// <summary>How many items the per-item steps process at once; 1 by default. At 1 the items are
    /// also published in file order, though an item that fails does not stop the items after it.</summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="degreeOfParallelism"/> is below 1.</exception>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithParallelism(int degreeOfParallelism)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(degreeOfParallelism, 1);
        _degreeOfParallelism = degreeOfParallelism;
        return this;
    }

    /// <summary>
    /// Derives each item's event id from a business key instead of its place in the file: the same
    /// key, in any file, gives the same id. Without it the id is derived from the file's name and
    /// content and the item's position, so a source delivering the same file twice publishes its
    /// items twice, with different ids.
    /// </summary>
    /// <param name="key">The item's business key, given the item and its context.</param>
    /// <returns>The builder for method chaining.</returns>
    public DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithEventId(Func<TItem, TCtx, string> key)
    {
        ArgumentNullException.ThrowIfNull(key);
        _eventKey = key;
        return this;
    }

    /// <summary>Configures the claim check, as
    /// <see cref="ExtractorBuilder{TInput,TOutput,TCtx}.WithClaimCheck"/> does. Set by the hosting
    /// layer; it cannot be combined with a batch sender yet.</summary>
    internal DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithClaimCheck(IFileAdapter store,
        ClaimCheckPolicy policy)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(policy);
        ClaimWriter.RequireComponentCanName(_frameworkOptions);
        _claimStore = store;
        _claimCheckPolicy = policy;
        return this;
    }

    /// <summary>Configures the archive. Set by the hosting layer. The file is archived, at most once,
    /// however many of its items raise incidents.</summary>
    internal DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx> WithArchive(ArchivePolicy? policy)
    {
        _archive = policy;
        return this;
    }

    /// <summary>Builds the <see cref="DebatchingExtractor{TBatch,TItem,TOutput,TCtx}"/>.</summary>
    /// <exception cref="InvalidOperationException">A required step is not configured, or the claim
    /// check is combined with a batch sender that declares no envelope.</exception>
    public DebatchingExtractor<TBatch, TItem, TOutput, TCtx> Build()
    {
        if (_deserializer == null)
            throw new InvalidOperationException("Deserialize step must be configured using WithDeserializer()");
        if (_debatch == null)
            throw new InvalidOperationException("How the file is split must be configured using Debatch()");
        if (_validator == null)
            throw new InvalidOperationException("Validate step must be configured using WithValidator()");
        if (_transformer == null)
            throw new InvalidOperationException("Transform step must be configured using WithTransformer()");
        if (_serializer == null)
            throw new InvalidOperationException("Serialize step must be configured using WithSerializer()");
        if (_sender == null && _batchSender == null)
            throw new InvalidOperationException(
                "Sender step must be configured using WithDaprTopicPublisher(), WithDaprServiceInvoker(), WithSender(), WithSenderFromServices() or WithBatchSender()");
        if (_businessIncidentRouter == null)
            throw new InvalidOperationException(
                "Business incident route step must be configured using WithBusinessIncidents()");
        var batchClaimCheck = _batchSender is null
            ? null
            : ExtractorEdges.BatchClaimCheck(_batchSender, _claimStore, _claimCheckPolicy, _frameworkOptions);

        return new DebatchingExtractor<TBatch, TItem, TOutput, TCtx>(
            _pipelineName,
            _logger,
            _frameworkOptions.ComponentName,
            _sourcePort,
            _contextFactory,
            _deserializer,
            _debatch,
            _extractors,
            _validator,
            _idempotencyChecker,
            _transformer,
            _serializer,
            _sender is null
                ? null
                : ExtractorEdges.ClaimChecked(_sender, _claimStore, _claimCheckPolicy, _frameworkOptions),
            _batchSender,
            batchClaimCheck,
            _idempotencyRecorder,
            _businessIncidentRouter,
            _archive,
            _degreeOfParallelism,
            _eventKey);
    }
}
