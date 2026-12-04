using CloudNative.CloudEvents;
using Dapr.Client;
using Intropy.Framework.Adapters.File;
using Intropy.Framework.Blocks.Extractor.Steps;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.Shared.Steps;
using Intropy.Framework.Blocks.Shared.Steps.External;
using Intropy.Contracts.BusinessIncidentService;
using Intropy.Contracts.IdempotencyService;
using Intropy.Framework.Core.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Blocks.Extractor;

/// <summary>
/// A pipeline template used for extractor components. It follows these steps:
/// <list type="number">
///   <item>Deserialize: deserializes the raw bytes into a POCO</item>
///   <item>Extract(s) (optional): enrich the POCO with information from other sources</item>
///   <item>Validate: validates the POCO, including what the extract steps added</item>
///   <item>Idempotency check (optional): checks so that the same data has not been processed already</item>
///   <item>Transform: transforms the input POCO into an output POCO</item>
///   <item>Serialize: serializes the output POCO into string</item>
///   <item>Send: sends the string data to the destination</item>
///   <item>Record idempotency (optional): records that the data has been processed</item>
///   <item>Route business incidents: routes any business incidents that occurred during the execution</item>
/// </list>
/// Idempotency is optional: without <see cref="WithIdempotency"/> the check and record steps are
/// skipped, and every item that reaches the pipeline is published.
/// </summary>
/// <typeparam name="TInput"></typeparam>
/// <typeparam name="TOutput"></typeparam>
/// <typeparam name="TCtx"></typeparam>
public class ExtractorBuilder<TInput, TOutput, TCtx> where TCtx : Context
{
    private readonly string _pipelineName;
    private readonly IServiceProvider _serviceProvider;
    private readonly FrameworkOptions _frameworkOptions;
    private readonly ILogger _logger;
    private readonly string? _sourcePort;

    private DeserializeStep<TInput, TCtx>? _deserializer;
    private ValidateStep<TInput, TCtx>? _validator;
    private readonly List<IExtractStep<TInput, TCtx>> _extractors = new();
    private TransformStep<TInput, TOutput, TCtx>? _transformer;
    private SerializeStep<TOutput, TCtx>? _serializer;
    private SendStep<TCtx>? _sender;
    private IFileAdapter? _claimStore;
    private ClaimCheckPolicy? _claimCheckPolicy;
    private IdempotencyCheckStep<TInput, TCtx>? _idempotencyChecker;
    private IdempotencyRecordStep<CloudEvent, TCtx>? _idempotencyRecorder;
    private BusinessIncidentRouteStep<CloudEvent, TCtx>? _businessIncidentRouter;
    private ArchivePolicy? _archive;

    /// <summary>
    /// Creates a new instance of <see>
    ///     <cref>Extractor{TInput,TOutput,TCtx}</cref>
    /// </see>
    /// </summary>
    /// <param name="pipelineName">The name of the pipeline.</param>
    /// <param name="serviceProvider">An instance of <see cref="IServiceProvider"/> to get required services from DI</param>
    /// <param name="sourcePort">The source port of a pipeline for one port, or null.</param>
    /// <exception cref="ArgumentException">Thrown if <b>pipelineName</b> is null or empty</exception>
    /// <exception cref="ArgumentNullException">Thrown if any required parameters are null</exception>
    /// <exception cref="InvalidOperationException">Thrown if any required services are not registered in DI</exception>
    private ExtractorBuilder(string pipelineName, IServiceProvider serviceProvider, string? sourcePort)
    {
        ArgumentException.ThrowIfNullOrEmpty(pipelineName);
        ArgumentNullException.ThrowIfNull(serviceProvider);

        _pipelineName = pipelineName;
        _serviceProvider = serviceProvider;
        _sourcePort = sourcePort;

        _logger = _serviceProvider.GetService<ILoggerFactory>()
                      ?.CreateLogger<Extractor<TInput, TOutput, TCtx>>() ??
                  throw new InvalidOperationException(
                      $"{nameof(ILoggerFactory)} is not registered in the service provider. Please register it using services.AddLogger()");

        _frameworkOptions = _serviceProvider.GetService<FrameworkOptions>()
                            ?? throw new InvalidOperationException(
                                $"{nameof(FrameworkOptions)} is not registered in the service provider. Please register it using services.{nameof(ServiceCollectionExtensions.AddIntropyFramework)}().");
    }

    /// <summary>
    /// Creates a new instance of <see cref="ExtractorBuilder{TInput,TOutput,TCtx}"/>
    /// </summary>
    /// <param name="pipelineName">The name of the pipeline.</param>
    /// <param name="serviceProvider">An instance of <see cref="IServiceProvider"/> used to get required services from DI.</param>
    /// <returns></returns>
    public static ExtractorBuilder<TInput, TOutput, TCtx> Create(string pipelineName,
        IServiceProvider serviceProvider)
    {
        return new ExtractorBuilder<TInput, TOutput, TCtx>(pipelineName, serviceProvider, sourcePort: null);
    }

    /// <summary>
    /// Creates a builder for the files of one source port of an extractor that sweeps several, each
    /// through its route's pipeline. The hosting layer creates port builders when it composes a
    /// route; components configure them.
    /// </summary>
    /// <remarks>
    /// The port is stamped on every CloudEvent the pipeline sends, as the
    /// <see cref="CloudEventExtensionKeys.SourcePort"/> extension, and scopes the pipeline's
    /// idempotency records (see
    /// <see cref="WithIdempotency(Func{TInput, TCtx, string}, Func{TInput, TCtx, DateTimeOffset}, Func{TInput, string}?, IdempotencyScope)"/>).
    /// Internal: the port is the hosting layer's decision, not the component's — a component
    /// declares its source ports and routes to the hosting layer, which builds each route's builder
    /// with the port it swept. Use <see cref="Create(string, IServiceProvider)"/> for a pipeline
    /// without a port.
    /// </remarks>
    /// <param name="pipelineName">The name of the pipeline.</param>
    /// <param name="serviceProvider">An instance of <see cref="IServiceProvider"/> used to get required services from DI.</param>
    /// <param name="sourcePort">The source port the pipeline's files are swept from.</param>
    /// <returns>The builder.</returns>
    internal static ExtractorBuilder<TInput, TOutput, TCtx> Create(string pipelineName,
        IServiceProvider serviceProvider, string sourcePort)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourcePort);
        return new ExtractorBuilder<TInput, TOutput, TCtx>(pipelineName, serviceProvider, sourcePort);
    }

    /// <summary>
    /// Configures deserialization using a custom deserializer.
    /// This step processes the raw byte input to deserialize it into the input POCO type.
    /// </summary>
    /// <param name="deserializer">The <see cref="DeserializeStep{T,TCtx}"/> that converts bytes to TInput.</param>
    /// <returns>The builder for method chaining.</returns>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithDeserializer(
        DeserializeStep<TInput, TCtx> deserializer)
    {
        _deserializer = deserializer;
        return this;
    }

    /// <summary>
    /// Configures deserialization by resolving the registered <typeparamref name="TStep"/> from the
    /// service provider.
    /// This step processes the raw byte input to deserialize it into the input POCO type.
    /// </summary>
    /// <remarks>
    /// Register the step against its concrete type, e.g. <c>services.AddScoped&lt;MyDeserializer&gt;()</c>.
    /// The step is resolved once, when this method is called, in the scope the pipeline is built in,
    /// which is each file's own scope for a hosted extractor — so a scoped registration exercises
    /// its per-file lifetime.
    /// </remarks>
    /// <typeparam name="TStep">The concrete <see cref="DeserializeStep{T,TCtx}"/> to resolve from DI.</typeparam>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when no <typeparamref name="TStep"/> is registered in the service provider.</exception>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithDeserializer<TStep>()
        where TStep : DeserializeStep<TInput, TCtx>
        => WithDeserializer(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>
    /// Configures input validation using a custom validator.
    /// </summary>
    /// <remarks>
    /// The validator runs after the extract steps, whatever order the builder calls are made in, so
    /// it can check what they looked up.
    /// </remarks>
    /// <param name="validator">The <see cref="ValidateStep{T,TCtx}"/> that validates TInput</param>
    /// <returns>The builder for method chaining.</returns>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithValidator(ValidateStep<TInput, TCtx> validator)
    {
        _validator = validator;
        return this;
    }

    /// <summary>
    /// Configures input validation by resolving the registered <typeparamref name="TStep"/> from
    /// the service provider.
    /// </summary>
    /// <remarks>
    /// Register the step against its concrete type, e.g. <c>services.AddScoped&lt;MyValidator&gt;()</c>.
    /// The step is resolved once, when this method is called, in the scope the pipeline is built in,
    /// which is each file's own scope for a hosted extractor — so a scoped registration exercises
    /// its per-file lifetime.
    /// </remarks>
    /// <typeparam name="TStep">The concrete <see cref="ValidateStep{T,TCtx}"/> to resolve from DI.</typeparam>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when no <typeparamref name="TStep"/> is registered in the service provider.</exception>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithValidator<TStep>()
        where TStep : ValidateStep<TInput, TCtx>
        => WithValidator(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>
    /// Configures transformation using a custom transformer step.
    /// This step transforms the validated input into the output type.
    /// </summary>
    /// <param name="transformer">The <see cref="TransformStep{TInput,TOutput,TCtx}"/> that converts TInput to TOutput.</param>
    /// <returns>The builder for method chaining.</returns>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithTransformer(
        TransformStep<TInput, TOutput, TCtx> transformer)
    {
        _transformer = transformer;
        return this;
    }

    /// <summary>
    /// Configures transformation by resolving the registered <typeparamref name="TStep"/> from the
    /// service provider.
    /// This step transforms the validated input into the output type.
    /// </summary>
    /// <remarks>
    /// Register the step against its concrete type, e.g. <c>services.AddScoped&lt;MyTransformer&gt;()</c>.
    /// The step is resolved once, when this method is called, in the scope the pipeline is built in,
    /// which is each file's own scope for a hosted extractor — so a scoped registration exercises
    /// its per-file lifetime.
    /// </remarks>
    /// <typeparam name="TStep">The concrete <see cref="TransformStep{TInput,TOutput,TCtx}"/> to resolve from DI.</typeparam>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when no <typeparamref name="TStep"/> is registered in the service provider.</exception>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithTransformer<TStep>()
        where TStep : TransformStep<TInput, TOutput, TCtx>
        => WithTransformer(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>
    /// Configures serialization using a custom serializer step.
    /// This step serializes the transformed output into a string.
    /// </summary>
    /// <param name="serializer">The <see cref="SerializeStep{T,TCtx}"/> that converts TOutput to string.</param>
    /// <returns>The builder for method chaining.</returns>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithSerializer(
        SerializeStep<TOutput, TCtx> serializer)
    {
        _serializer = serializer;
        return this;
    }

    /// <summary>
    /// Configures serialization by resolving the registered <typeparamref name="TStep"/> from the
    /// service provider.
    /// This step serializes the transformed output into a string.
    /// </summary>
    /// <remarks>
    /// Register the step against its concrete type, e.g. <c>services.AddSingleton&lt;MySerializer&gt;()</c>.
    /// The step is resolved once, when this method is called, in the scope the pipeline is built in,
    /// which is each file's own scope for a hosted extractor — so a scoped registration exercises
    /// its per-file lifetime.
    /// </remarks>
    /// <typeparam name="TStep">The concrete <see cref="SerializeStep{T,TCtx}"/> to resolve from DI.</typeparam>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when no <typeparamref name="TStep"/> is registered in the service provider.</exception>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithSerializer<TStep>()
        where TStep : SerializeStep<TOutput, TCtx>
        => WithSerializer(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>
    /// Adds extractors to the pipeline. Multiple extractors can be added and will be executed in order.
    /// </summary>
    /// <remarks>
    /// Extract steps run after the deserializer and before the validator, whatever order the
    /// builder calls are made in.
    /// </remarks>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithExtractor(IExtractStep<TInput, TCtx> extractor)
    {
        ArgumentNullException.ThrowIfNull(extractor);
        _extractors.Add(extractor);
        return this;
    }

    /// <summary>
    /// Adds an extractor resolved from the service provider to the pipeline. Multiple extractors
    /// can be added and will be executed in order.
    /// </summary>
    /// <remarks>
    /// Register the step against its concrete type, e.g. <c>services.AddScoped&lt;MyEnrichment&gt;()</c>.
    /// The step is resolved once, when this method is called, in the scope the pipeline is built in,
    /// which is each file's own scope for a hosted extractor — so a scoped registration exercises
    /// its per-file lifetime.
    /// </remarks>
    /// <typeparam name="TStep">The concrete <see cref="ExtractStep{TInput,TCtx}"/> or <see cref="TechnicalExtractStep{TInput,TCtx}"/> to resolve from DI.</typeparam>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when no <typeparamref name="TStep"/> is registered in the service provider.</exception>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithExtractor<TStep>()
        where TStep : class, IExtractStep<TInput, TCtx>
        => WithExtractor(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>
    /// Configures sending using a custom sender.
    /// </summary>
    /// <param name="sender">The <see cref="SendStep{TCtx}"/> that sends the processed data to the destination.</param>
    /// <returns>The builder for method chaining.</returns>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithSender(SendStep<TCtx> sender)
    {
        _sender = sender;
        return this;
    }

    /// <summary>
    /// Configures sending by resolving the registered <typeparamref name="TStep"/> from the service
    /// provider. Use this when the sender is registered in DI by its concrete type, so the "which
    /// sender?" decision lives in service registration alongside the other external edges, and
    /// tests can replace the registration with a fake. Unlike <see cref="WithSenderFromServices"/>,
    /// which resolves the abstract <see cref="SendStep{TCtx}"/>, this resolves the concrete type —
    /// both can coexist.
    /// </summary>
    /// <remarks>
    /// Register the sender against its concrete type, e.g. <c>services.AddSingleton&lt;MySender&gt;()</c>.
    /// The sender is resolved once, when this method is called, in the scope the pipeline is built
    /// in; register it as a singleton (or transient) rather than scoped.
    /// </remarks>
    /// <typeparam name="TStep">The concrete <see cref="SendStep{TCtx}"/> to resolve from DI.</typeparam>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when no <typeparamref name="TStep"/> is registered in the service provider.</exception>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithSender<TStep>()
        where TStep : SendStep<TCtx>
        => WithSender(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>
    /// Configures sending by resolving the registered <see cref="SendStep{TCtx}"/> from the service provider.
    /// Use this when the sender is registered in DI, so the "which sender?" decision lives in service
    /// registration alongside the other external edges, and tests can replace the registration with a fake.
    /// </summary>
    /// <remarks>
    /// Register the sender against the abstract base type, e.g.
    /// <c>services.AddSingleton&lt;SendStep&lt;MyContext&gt;&gt;(sp =&gt; new DaprTopicPublisher&lt;MyContext&gt;(...))</c>.
    /// The sender is resolved once, when this method is called; register it as a singleton (or transient) rather than scoped.
    /// </remarks>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when no <see cref="SendStep{TCtx}"/> is registered in the service provider.</exception>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithSenderFromServices()
    {
        _sender = _serviceProvider.GetService<SendStep<TCtx>>()
                  ?? throw new InvalidOperationException(
                      $"{nameof(SendStep<TCtx>)}<{typeof(TCtx).Name}> is not registered in the service provider. " +
                      $"Please register it using services.AddSingleton<{nameof(SendStep<TCtx>)}<{typeof(TCtx).Name}>>(...) " +
                      $"with a sender implementation (e.g. {nameof(DaprTopicPublisher<TCtx>)}).");
        return this;
    }

    /// <summary>
    /// Configures sending CloudEvents to a Dapr pub/sub topic.
    /// This is the recommended way to configure sending for extractors.
    /// The publisher will set the source on the CloudEvent from the configured value, apply the
    /// configured type as a fallback when the serialize step did not set one, serialize the event
    /// to JSON, and publish it to the specified topic.
    /// </summary>
    /// <param name="pubSubName">The name of the Dapr pub/sub component (e.g., "pubsub").</param>
    /// <param name="topicName">The topic to publish to (e.g., "customers").</param>
    /// <param name="source">The CloudEvent source URI identifying where the data came from (e.g., "urn:company:system:salesforce").</param>
    /// <param name="type">The fallback CloudEvent type identifying the kind of event (e.g., "com.company.customer.extracted"). Applies only when the serialize step did not set a type (e.g. via a type extractor on <see cref="CloudEventSerializeStep{TOutput,TCtx}"/>).</param>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when <see cref="DaprClient"/> is not registered in the service provider.</exception>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithDaprTopicPublisher(
        string pubSubName,
        string topicName,
        Uri source,
        string type)
    {
        ArgumentException.ThrowIfNullOrEmpty(pubSubName);
        ArgumentException.ThrowIfNullOrEmpty(topicName);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentException.ThrowIfNullOrEmpty(type);

        var daprClient = _serviceProvider.GetService<DaprClient>()
                         ?? throw new InvalidOperationException(
                             $"{nameof(DaprClient)} is not registered in the service provider. Please register it using services.AddDaprClient().");

        _sender = new DaprTopicPublisher<TCtx>(daprClient, pubSubName, topicName, source, type);
        return this;
    }

    /// <summary>
    /// Configures sending CloudEvents to a Dapr service using service invocation.
    /// The publisher will set the source on the CloudEvent from the configured value, apply the
    /// configured type as a fallback when the serialize step did not set one, serialize the event
    /// to JSON, and invoke the target service's "ingest" endpoint with the CloudEvent as the request body.
    /// </summary>
    /// <param name="appId">The Dapr app ID of the target service.</param>
    /// <param name="source">The CloudEvent source URI identifying where the data came from (e.g., "urn:company:system:salesforce").</param>
    /// <param name="type">The fallback CloudEvent type identifying the kind of event (e.g., "com.company.customer.extracted"). Applies only when the serialize step did not set a type (e.g. via a type extractor on <see cref="CloudEventSerializeStep{TOutput,TCtx}"/>).</param>
    /// <param name="httpClientFactory">
    /// Factory that produces the <see cref="HttpClient"/> used to send the request through the Dapr sidecar.
    /// Receives the configured <see cref="IServiceProvider"/> so the factory can resolve dependencies from DI
    /// (e.g. <c>sp =&gt; sp.GetRequiredService&lt;IHttpClientFactory&gt;().CreateClient("dapr-invoke")</c>).
    /// The returned <see cref="HttpClient"/>'s lifetime is owned by the caller — the framework will not dispose it.
    /// For a Dapr-routed client, the factory can return <c>DaprClient.CreateInvokeHttpClient(appId)</c> from a
    /// host-managed singleton.
    /// </param>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when <see cref="DaprClient"/> is not registered in the service provider.</exception>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithDaprServiceInvoker(
        string appId,
        Uri source,
        string type,
        Func<IServiceProvider, HttpClient> httpClientFactory)
    {
        ArgumentException.ThrowIfNullOrEmpty(appId);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentException.ThrowIfNullOrEmpty(type);
        ArgumentNullException.ThrowIfNull(httpClientFactory);

        var daprClient = _serviceProvider.GetService<DaprClient>()
                         ?? throw new InvalidOperationException(
                             $"{nameof(DaprClient)} is not registered in the service provider. Please register it using services.AddDaprClient().");

        var httpClient = httpClientFactory(_serviceProvider);
        _sender = new DaprServiceInvoker<TCtx>(daprClient, httpClient, appId, source, type);
        return this;
    }

    /// <summary>
    /// Configures automatic business incident routing using dependency injection to resolve the <see cref="IBusinessIncidentServiceClient"/>.
    /// </summary>
    /// <param name="messageIdExtractor">Function to extract the messageId that should be used for business incidents.
    /// This ID should be representative of the current instance of the message being processed, and should be consistent across retries.</param>
    /// <param name="subjectExtractor">Function to extract the subject that should be used for business incidents.
    /// This should be an ID that one can use in discussion with a process owner.</param>
    /// <returns></returns>
    /// <exception cref="InvalidOperationException">Thrown when <see cref="IBusinessIncidentServiceClient"/> is not registered in the service provider.</exception>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithBusinessIncidents(
        Func<TCtx, string> messageIdExtractor, Func<TCtx, string> subjectExtractor)
    {
        var businessIncidentServiceClient = _serviceProvider.GetService<IBusinessIncidentServiceClient>() ??
                                            throw new InvalidOperationException(
                                                $"{nameof(IBusinessIncidentServiceClient)} is not registered in the service provider. Please register it using services.AddBusinessIncidentServiceClient() or register your own implementation.");

        _businessIncidentRouter =
            new ExternalBusinessIncidentRouter<CloudEvent, TCtx>(businessIncidentServiceClient,
                _frameworkOptions, messageIdExtractor, subjectExtractor, defaultValueFactory: () => new CloudEvent());

        return this;
    }

    /// <summary>
    /// Configures automatic idempotency handling using dependency injection to resolve the <see cref="IIdempotencyServiceClient"/>.
    /// This method configures both the check and recording steps. Optional: without it, both steps
    /// are skipped and no <see cref="IIdempotencyServiceClient"/> needs to be registered.
    /// </summary>
    /// <remarks>
    /// In an extractor that routes several source ports, <paramref name="scope"/> decides whether the
    /// port's idempotency records are its own (<see cref="IdempotencyScope.Route"/>, the default: the
    /// id is <c>{source port}:{id}</c>) or shared with every port (<see cref="IdempotencyScope.Entity"/>:
    /// the id alone, so a record seen on one port is a duplicate on every other). An extractor with
    /// one pipeline for its source (no routes) is always keyed on the id alone.
    /// </remarks>
    /// <param name="idExtractor">Function to extract the unique ID from the payload.</param>
    /// <param name="dateExtractor">Function to extract the event date from the payload.</param>
    /// <param name="hashGenerator">Optional function to generate a hash of the payload. If not provided, uses a default implementation (JSON serialization + SHA256).</param>
    /// <param name="scope">Which records this port's idempotency is checked against.</param>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when <see cref="IIdempotencyServiceClient"/> is not registered in the service provider.</exception>
    /// <exception cref="ArgumentNullException">Thrown when any of the required parameters are null.</exception>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithIdempotency(
        Func<TInput, TCtx, string> idExtractor,
        Func<TInput, TCtx, DateTimeOffset> dateExtractor,
        Func<TInput, string>? hashGenerator = null,
        IdempotencyScope scope = IdempotencyScope.Route)
    {
        ArgumentNullException.ThrowIfNull(idExtractor);
        ArgumentNullException.ThrowIfNull(dateExtractor);
        if (scope == IdempotencyScope.Route && _sourcePort is { } port)
        {
            var recordId = idExtractor;
            idExtractor = (input, context) => $"{port}:{recordId(input, context)}";
        }

        var client = _serviceProvider.GetService<IIdempotencyServiceClient>()
                     ?? throw new InvalidOperationException(
                         $"{nameof(IIdempotencyServiceClient)} is not registered in the service provider. Please register it using services.AddPipelineIdempotencyService() or register your own implementation.");

        // Create the checker step
        var checker =
            new ExternalIdempotencyChecker<TInput, TCtx>(client, _frameworkOptions, idExtractor, dateExtractor,
                hashGenerator);

        // Create the finalizer step
        var recorder = new ExternalIdempotencyRecorder<CloudEvent, TCtx>(client, _frameworkOptions);

        // Configure both steps
        _idempotencyChecker = checker;
        _idempotencyRecorder = recorder;
        return this;
    }

    /// <summary>
    /// Configures idempotency keyed on the range a polled source read, from the context metadata
    /// (<see cref="SourceContextKeys.IdempotencyKey"/>) instead of the payload: use it for an extractor
    /// whose source is a database query with a delta (or another source with a cursor). A run that
    /// publishes the same range again after a failure is cancelled as a duplicate.
    /// </summary>
    /// <remarks>
    /// The key already names the source port, so it is never prefixed with it
    /// (<see cref="IdempotencyScope.Entity"/>). The date is when the source was read
    /// (<see cref="SourceContextKeys.ReceivedAt"/>). The hash is constant unless
    /// <paramref name="hashGenerator"/> is given, so the range alone decides. An item without the key
    /// (from a full export, which needs no idempotency) fails the check.
    /// </remarks>
    /// <param name="hashGenerator">Optional hash of the payload, to also tell apart re-reads of the
    /// same range whose content changed.</param>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when <see cref="IIdempotencyServiceClient"/> is not registered in the service provider.</exception>
    public ExtractorBuilder<TInput, TOutput, TCtx> WithSourceIdempotency(Func<TInput, string>? hashGenerator = null) =>
        WithIdempotency((_, context) => SourceIdempotency.Id(context), (_, context) => SourceIdempotency.Date(context),
            hashGenerator ?? (_ => SourceIdempotency.RangeHash), IdempotencyScope.Entity);

    /// <summary>
    /// Configures the claim check: a payload too large for the broker is written to
    /// <paramref name="store"/> before the event is published, and the event carries a pointer to it
    /// (<c>dataref</c>) instead of the payload. Optional; without it every payload rides inside its
    /// envelope, as before.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Internal because the claim check has one control surface, and it is configuration: the
    /// hosting layer calls this from the registered claim store (<c>AddClaimStore</c>) and the
    /// component's <c>ClaimCheckMode</c> / <c>ClaimCheckThresholdBytes</c>. A pipeline cannot
    /// configure its own, which is what makes <see cref="ClaimCheckMode.Never"/> a rollback an
    /// operator can actually reach for: a threshold is the broker's maximum message size, and a
    /// rollback code could veto would not be one.
    /// </para>
    /// <para>
    /// Consumers resolve the pointer on their own, from the claim store registered on them — there
    /// is nothing to configure in their pipelines. They do need that store configured, reachable and
    /// pointed at the same storage <em>before</em> this extractor starts claim-checking: an event
    /// whose payload a consumer cannot fetch fails until the consumer catches up.
    /// </para>
    /// <para>
    /// The sender has to declare the envelope attributes it supplies
    /// (<see cref="SendStep{TCtx}.EnvelopeDefaults"/>), because the claim check encodes the envelope
    /// to measure it and encoding refuses one missing its source or type. The built-in senders do,
    /// however they are configured — including resolved from DI. A custom sender that declares none
    /// is rejected when the extractor is built.
    /// </para>
    /// <para>
    /// Constrains the pipeline's CloudEvent ids: the id names its payload in the store, so it must be
    /// one or more letters, digits, <c>.</c>, <c>-</c> or <c>_</c>, and neither <c>.</c> nor
    /// <c>..</c>. The GUIDs <see cref="CloudEventSerializeStep{TOutput,TCtx}"/> mints qualify; a
    /// custom serialize step setting <c>urn:uuid:…</c> or <c>order:42</c> does not. The id is
    /// checked on every event that carries data, before its size is considered, so a pipeline with
    /// an unusable id scheme fails on its first event rather than on the first one large enough to
    /// be claim-checked.
    /// </para>
    /// </remarks>
    /// <param name="store">The claim store to write payloads to.</param>
    /// <param name="policy">When a payload is claim-checked: above a threshold, or always.</param>
    /// <returns>The builder for method chaining.</returns>
    internal ExtractorBuilder<TInput, TOutput, TCtx> WithClaimCheck(IFileAdapter store, ClaimCheckPolicy policy)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(policy);
        // The component name is half of every claim key and is known now, so an unusable one fails
        // when the pipeline is composed rather than on the first payload large enough to be filed.
        ClaimWriter.RequireComponentCanName(_frameworkOptions);
        _claimStore = store;
        _claimCheckPolicy = policy;
        return this;
    }

    /// <summary>
    /// Configures the archive: the received payload is copied to the archive store on receipt, on a
    /// business incident, or both, as <paramref name="policy"/> says. Optional; without it nothing is
    /// archived.
    /// </summary>
    /// <remarks>
    /// Internal for the same reason as the claim check: archiving has one control surface, and it is
    /// configuration. The hosting layer calls this from the registered archive store
    /// (<c>AddArchiveStore</c>) and the component's <c>Archive</c> settings.
    /// </remarks>
    /// <param name="policy">The archive, or <see langword="null"/> for none.</param>
    /// <returns>The builder for method chaining.</returns>
    internal ExtractorBuilder<TInput, TOutput, TCtx> WithArchive(ArchivePolicy? policy)
    {
        _archive = policy;
        return this;
    }

    /// <summary>
    /// Builds the <see cref="Extractor{TInput,TOutput,TContext}"/>.
    /// </summary>
    /// <returns>A configured instance of <see cref="Extractor{TInput,TOutput,TContext}"/></returns>
    /// <exception cref="InvalidOperationException">Thrown when any of the steps are not configured.</exception>
    public Extractor<TInput, TOutput, TCtx> Build()
    {
        // Validate all required steps are configured. Idempotency is optional and its steps are
        // skipped at runtime when not configured (see Extractor using AddOptionalStep).
        if (_deserializer == null)
            throw new InvalidOperationException("Deserialize step must be configured using WithDeserialization()");

        if (_validator == null)
            throw new InvalidOperationException("Validate step must be configured using WithValidation()");

        if (_transformer == null)
            throw new InvalidOperationException("Transform step must be configured using WithTransformation()");

        if (_serializer == null)
            throw new InvalidOperationException("Serialize step must be configured using WithSerialization()");

        if (_sender == null)
            throw new InvalidOperationException(
                "Sender step must be configured using WithDaprTopicPublisher(), WithDaprServiceInvoker(), WithSender() or WithSenderFromServices()");

        if (_businessIncidentRouter == null)
            throw new InvalidOperationException(
                "Business incident route step must be configured using WithBusinessIncidents()");

        // Composed inside the source-port stamp so the port extension is on the envelope before it is
        // measured: it is part of what the broker is handed, so it is part of what counts towards the
        // threshold.
        var sender = ClaimChecked(_sender);

        return new Extractor<TInput, TOutput, TCtx>(
            _pipelineName,
            _logger,
            _deserializer,
            _extractors,
            _validator,
            _transformer,
            _serializer,
            _sourcePort is null ? sender : new SourcePortStamp<TCtx>(sender, _sourcePort),
            _idempotencyChecker,
            _idempotencyRecorder,
            _businessIncidentRouter,
            _archive
        );
    }

    /// <summary><paramref name="sender"/> wrapped in the configured claim check, or unchanged when
    /// none is configured.</summary>
    /// <exception cref="InvalidOperationException">A claim check is configured on a sender that
    /// declares no envelope attributes. It fails here rather than at the first oversized payload,
    /// which could be days into a deployment.</exception>
    private SendStep<TCtx> ClaimChecked(SendStep<TCtx> sender)
    {
        if (_claimStore is null || _claimCheckPolicy is null)
            return sender;

        if (sender.EnvelopeDefaults is not { } envelope)
            throw new InvalidOperationException(
                $"WithClaimCheck() cannot be used with {sender.GetType().Name}: the claim check measures the " +
                "encoded envelope to decide, and encoding needs the source and type the send step supplies, " +
                $"but {nameof(SendStep<TCtx>)}.{nameof(SendStep<TCtx>.EnvelopeDefaults)} is null. The built-in " +
                "senders declare theirs; override it on a custom sender to make it claim-checkable.");

        return new ClaimCheckSend<TCtx>(sender, _claimStore, _claimCheckPolicy, _frameworkOptions, envelope);
    }
}
