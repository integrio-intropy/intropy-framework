using System.Globalization;
using Intropy.Framework.Blocks.Loader.Steps;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.Shared.Steps;
using Intropy.Framework.Blocks.Shared.Steps.External;
using Intropy.Contracts.BusinessIncidentService;
using Intropy.Contracts.IdempotencyService;
using Intropy.Framework.Core.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Blocks.Loader;

/// <summary>
/// A fluent builder for creating Loader pipelines. It follows these steps:
/// <list type="number">
///   <item>Deserialize: deserializes the CloudEvent data into a POCO, extracts CloudEvent metadata to context</item>
///   <item>Extract: extracts data from the input</item>
///   <item>Validate: validates the POCO</item>
///   <item>Idempotency check (optional): checks so that the same data has not been processed already</item>
///   <item>Transform: transforms the input POCO into an output POCO</item>
///   <item>Serialize: converts the output POCO into the bytes that are sent</item>
///   <item>Send: sends the bytes to the external system</item>
///   <item>Record idempotency (optional): records that the data has been processed</item>
///   <item>Send receipt (optional): sends a receipt after a successful load</item>
///   <item>Route business incidents: routes any business incidents that occurred during the execution</item>
/// </list>
/// Idempotency is optional: without <see cref="WithIdempotency"/> the check and record steps are
/// skipped, and every message that reaches the pipeline is loaded.
/// </summary>
/// <typeparam name="TInput">The input type (deserialized from CloudEvent.Data)</typeparam>
/// <typeparam name="TOutput">The output type of the transform, serialized before it is sent</typeparam>
/// <typeparam name="TCtx">The context type</typeparam>
public class LoaderBuilder<TInput, TOutput, TCtx> where TCtx : Context
{

    private readonly string _pipelineName;
    private readonly IServiceProvider _serviceProvider;
    private readonly FrameworkOptions _frameworkOptions;
    private readonly ILogger _logger;

    private DeserializeStep<TInput, TCtx>? _deserializer;
    private readonly List<IExtractStep<TInput, TCtx>> _extractors = new();
    private ValidateStep<TInput, TCtx>? _validator;
    private TransformStep<TInput, TOutput, TCtx>? _transformer;
    private SerializeStep<TOutput, TCtx>? _serializer;
    private SendStep<TCtx>? _sender;
    private IdempotencyCheckStep<TInput, TCtx>? _idempotencyChecker;
    private IdempotencyRecordStep<byte[], TCtx>? _idempotencyRecorder;
    private BusinessIncidentRouteStep<byte[], TCtx>? _businessIncidentRouter;
    private ArchivePolicy? _archive;

    // Optional receipt sender
    private SendReceiptStep<byte[], TCtx>? _receiptSender;

    // The CloudEvent type of the route this pipeline serves in a routing loader; null otherwise.
    private readonly string? _routeEventType;

    /// <summary>
    /// Creates a new instance of <see>
    ///     <cref>LoaderBuilder{TInput,TOutput,TCtx}</cref>
    /// </see>
    /// </summary>
    /// <param name="pipelineName">The name of the pipeline.</param>
    /// <param name="serviceProvider">An instance of <see cref="IServiceProvider"/> to get required services from DI</param>
    /// <param name="routeEventType">The CloudEvent type of the route this pipeline serves in a routing loader; null otherwise.</param>
    /// <exception cref="ArgumentException">Thrown if <b>pipelineName</b> is null or empty</exception>
    /// <exception cref="ArgumentNullException">Thrown if any required parameters are null</exception>
    /// <exception cref="InvalidOperationException">Thrown if any required services are not registered in DI</exception>
    private LoaderBuilder(string pipelineName, IServiceProvider serviceProvider, string? routeEventType)
    {
        ArgumentException.ThrowIfNullOrEmpty(pipelineName);
        ArgumentNullException.ThrowIfNull(serviceProvider);

        _pipelineName = pipelineName;
        _serviceProvider = serviceProvider;
        _routeEventType = routeEventType;

        _logger = _serviceProvider.GetService<ILoggerFactory>()
                      ?.CreateLogger<Loader<TInput, TOutput, TCtx>>() ??
                  throw new InvalidOperationException(
                      $"{nameof(ILoggerFactory)} is not registered in the service provider. Please register it using services.AddLogger()");

        _frameworkOptions = _serviceProvider.GetService<FrameworkOptions>()
                            ?? throw new InvalidOperationException(
                                $"{nameof(FrameworkOptions)} is not registered in the service provider. Please register it using services.{nameof(ServiceCollectionExtensions.AddIntropyFramework)}().");
    }

    /// <summary>
    /// Creates a new instance of <see cref="LoaderBuilder{TInput,TOutput,TCtx}"/>
    /// </summary>
    /// <param name="pipelineName">The name of the pipeline.</param>
    /// <param name="serviceProvider">An instance of <see cref="IServiceProvider"/> used to get required services from DI.</param>
    /// <returns></returns>
    public static LoaderBuilder<TInput, TOutput, TCtx> Create(string pipelineName,
        IServiceProvider serviceProvider)
    {
        return new LoaderBuilder<TInput, TOutput, TCtx>(pipelineName, serviceProvider, routeEventType: null);
    }

    /// <summary>
    /// Creates a new instance of <see cref="LoaderBuilder{TInput,TOutput,TCtx}"/> for one route of a
    /// loader that routes several CloudEvent types to their own pipelines.
    /// </summary>
    /// <remarks>
    /// The route's event type scopes its idempotency records (see
    /// <see cref="WithIdempotency(Func{TInput, string}?, IdempotencyScope, Func{TInput, TCtx, string}?)"/>). The hosting layer
    /// creates route builders; components configure them.
    /// </remarks>
    /// <param name="pipelineName">The name of the pipeline.</param>
    /// <param name="serviceProvider">An instance of <see cref="IServiceProvider"/> used to get required services from DI.</param>
    /// <param name="routeEventType">The CloudEvent type the route handles.</param>
    /// <returns></returns>
    public static LoaderBuilder<TInput, TOutput, TCtx> Create(string pipelineName,
        IServiceProvider serviceProvider, string routeEventType)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(routeEventType);
        return new LoaderBuilder<TInput, TOutput, TCtx>(pipelineName, serviceProvider, routeEventType);
    }

    /// <summary>
    /// Configures deserialization using a custom deserializer.
    /// This step converts the message's payload bytes into TInput. The message's own attributes are
    /// already on the context by then (see <see cref="CloudEventContextKeys"/>).
    /// </summary>
    /// <param name="deserializer">The <see cref="DeserializeStep{T,TCtx}"/> that converts the payload
    /// to TInput.</param>
    /// <returns>The builder for method chaining.</returns>
    public LoaderBuilder<TInput, TOutput, TCtx> WithDeserializer(
        DeserializeStep<TInput, TCtx> deserializer)
    {
        _deserializer = deserializer;
        return this;
    }

    /// <summary>
    /// Configures deserialization by resolving the registered <typeparamref name="TStep"/> from the
    /// service provider.
    /// This step converts the message's payload bytes into TInput. The message's own attributes are
    /// already on the context by then (see <see cref="CloudEventContextKeys"/>).
    /// </summary>
    /// <remarks>
    /// Register the step against its concrete type, e.g. <c>services.AddScoped&lt;MyDeserializer&gt;()</c>.
    /// The step is resolved once, when this method is called, in the scope the pipeline is built in,
    /// which is each message's own scope for a hosted loader — so a scoped registration exercises
    /// its per-message lifetime. In a routing loader, each route builds its own pipeline, so one
    /// route's generic resolution does not clash with another route's step type.
    /// </remarks>
    /// <typeparam name="TStep">The concrete <see cref="DeserializeStep{T,TCtx}"/> to resolve from DI.</typeparam>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when no <typeparamref name="TStep"/> is registered in the service provider.</exception>
    public LoaderBuilder<TInput, TOutput, TCtx> WithDeserializer<TStep>()
        where TStep : DeserializeStep<TInput, TCtx>
        => WithDeserializer(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>
    /// Adds extractors to the pipeline. Multiple extractors can be added and will be executed in order.
    /// </summary>
    public LoaderBuilder<TInput, TOutput, TCtx> WithExtractor(IExtractStep<TInput, TCtx> extractor)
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
    /// which is each message's own scope for a hosted loader — so a scoped registration exercises
    /// its per-message lifetime. In a routing loader, each route builds its own pipeline, so one
    /// route's generic resolution does not clash with another route's step type.
    /// </remarks>
    /// <typeparam name="TStep">The concrete <see cref="ExtractStep{TInput,TCtx}"/> or <see cref="TechnicalExtractStep{TInput,TCtx}"/> to resolve from DI.</typeparam>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when no <typeparamref name="TStep"/> is registered in the service provider.</exception>
    public LoaderBuilder<TInput, TOutput, TCtx> WithExtractor<TStep>()
        where TStep : class, IExtractStep<TInput, TCtx>
        => WithExtractor(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>
    /// Configures input validation using a custom validator.
    /// </summary>
    /// <param name="validator">The <see cref="ValidateStep{T,TCtx}"/> that validates TInput</param>
    /// <returns>The builder for method chaining.</returns>
    public LoaderBuilder<TInput, TOutput, TCtx> WithValidator(ValidateStep<TInput, TCtx> validator)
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
    /// which is each message's own scope for a hosted loader — so a scoped registration exercises
    /// its per-message lifetime. In a routing loader, each route builds its own pipeline, so one
    /// route's generic resolution does not clash with another route's step type.
    /// </remarks>
    /// <typeparam name="TStep">The concrete <see cref="ValidateStep{T,TCtx}"/> to resolve from DI.</typeparam>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when no <typeparamref name="TStep"/> is registered in the service provider.</exception>
    public LoaderBuilder<TInput, TOutput, TCtx> WithValidator<TStep>()
        where TStep : ValidateStep<TInput, TCtx>
        => WithValidator(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>
    /// Configures transformation using a custom transformer step.
    /// This step transforms the validated input into the output type.
    /// </summary>
    /// <param name="transformer">The <see cref="TransformStep{TInput,TOutput,TCtx}"/> that converts TInput to TOutput.</param>
    /// <returns>The builder for method chaining.</returns>
    public LoaderBuilder<TInput, TOutput, TCtx> WithTransformer(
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
    /// which is each message's own scope for a hosted loader — so a scoped registration exercises
    /// its per-message lifetime. In a routing loader, each route builds its own pipeline, so one
    /// route's generic resolution does not clash with another route's step type.
    /// </remarks>
    /// <typeparam name="TStep">The concrete <see cref="TransformStep{TInput,TOutput,TCtx}"/> to resolve from DI.</typeparam>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when no <typeparamref name="TStep"/> is registered in the service provider.</exception>
    public LoaderBuilder<TInput, TOutput, TCtx> WithTransformer<TStep>()
        where TStep : TransformStep<TInput, TOutput, TCtx>
        => WithTransformer(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>
    /// Configures serialization using a custom serializer.
    /// This step converts the transformed output into the bytes the sender writes as they are.
    /// </summary>
    /// <param name="serializer">The <see cref="SerializeStep{T,TCtx}"/> that converts TOutput to bytes.
    /// Use <see cref="PassThroughSerializer{TCtx}"/> when the transform already produces the bytes.</param>
    /// <returns>The builder for method chaining.</returns>
    public LoaderBuilder<TInput, TOutput, TCtx> WithSerializer(SerializeStep<TOutput, TCtx> serializer)
    {
        _serializer = serializer;
        return this;
    }

    /// <summary>
    /// Configures serialization by resolving the registered <typeparamref name="TStep"/> from the
    /// service provider.
    /// This step converts the transformed output into the bytes the sender writes as they are.
    /// </summary>
    /// <remarks>
    /// Register the step against its concrete type, e.g. <c>services.AddScoped&lt;MySerializer&gt;()</c>.
    /// The step is resolved once, when this method is called, in the scope the pipeline is built in,
    /// which is each message's own scope for a hosted loader — so a scoped registration exercises
    /// its per-message lifetime. In a routing loader, each route builds its own pipeline, so one
    /// route's generic resolution does not clash with another route's step type.
    /// </remarks>
    /// <typeparam name="TStep">The concrete <see cref="SerializeStep{T,TCtx}"/> to resolve from DI.</typeparam>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when no <typeparamref name="TStep"/> is registered in the service provider.</exception>
    public LoaderBuilder<TInput, TOutput, TCtx> WithSerializer<TStep>()
        where TStep : SerializeStep<TOutput, TCtx>
        => WithSerializer(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>
    /// Configures sending using a custom sender.
    /// This step sends the serialized bytes to the external system.
    /// </summary>
    /// <param name="sender">The <see cref="SendStep{TCtx}"/> that sends the bytes to the external system.</param>
    /// <returns>The builder for method chaining.</returns>
    public LoaderBuilder<TInput, TOutput, TCtx> WithSender(SendStep<TCtx> sender)
    {
        _sender = sender;
        return this;
    }

    /// <summary>
    /// Configures sending by resolving the registered <typeparamref name="TStep"/> from the service
    /// provider. Use this when the sender is registered in DI by its concrete type, so the "which
    /// sender?" decision lives in service registration alongside the other external edges, and
    /// tests can replace the registration with a fake. Unlike <see cref="WithSenderFromServices"/>,
    /// which resolves the abstract <see cref="SendStep{TCtx}"/>, this resolves the concrete
    /// type — both can coexist.
    /// </summary>
    /// <remarks>
    /// Register the sender against its concrete type, e.g. <c>services.AddSingleton&lt;MySender&gt;()</c>.
    /// The sender is resolved once, when this method is called, in the scope the pipeline is built
    /// in; register it as a singleton (or transient) rather than scoped. In a routing loader, each
    /// route builds its own pipeline, so one route's generic resolution does not clash with another
    /// route's sender type.
    /// </remarks>
    /// <typeparam name="TStep">The concrete <see cref="SendStep{TCtx}"/> to resolve from DI.</typeparam>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when no <typeparamref name="TStep"/> is registered in the service provider.</exception>
    public LoaderBuilder<TInput, TOutput, TCtx> WithSender<TStep>()
        where TStep : SendStep<TCtx>
        => WithSender(StepFromServices.Resolve<TStep>(_serviceProvider));

    /// <summary>
    /// Configures sending by resolving the registered <see cref="SendStep{TCtx}"/> from the service provider.
    /// Use this when the sender is registered in DI, so the "which sender?" decision lives in service
    /// registration alongside the other external edges, and tests can replace the registration with a fake.
    /// </summary>
    /// <remarks>
    /// Register the sender against the abstract base type, e.g.
    /// <c>services.AddSingleton&lt;SendStep&lt;MyContext&gt;&gt;(sp =&gt; new MySender(...))</c>.
    /// The sender is resolved once, when this method is called; register it as a singleton (or transient) rather than scoped.
    /// </remarks>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when no <see cref="SendStep{TCtx}"/> is registered in the service provider.</exception>
    public LoaderBuilder<TInput, TOutput, TCtx> WithSenderFromServices()
    {
        _sender = _serviceProvider.GetService<SendStep<TCtx>>()
                  ?? throw new InvalidOperationException(
                      $"{nameof(SendStep<TCtx>)}<{typeof(TCtx).Name}> is not registered in the service provider. " +
                      $"Please register it using services.AddSingleton<{nameof(SendStep<TCtx>)}<{typeof(TCtx).Name}>>(...) " +
                      "with a sender implementation.");
        return this;
    }

    /// <summary>
    /// Configures an optional receipt sender that runs after a successful load and, when idempotency
    /// is configured, after its record.
    /// The receipt sender receives the bytes that were sent and can publish a receipt in any format
    /// (e.g., CloudEvent to a Dapr topic, HTTP call, etc.).
    /// </summary>
    /// <param name="receiptSender">The <see cref="SendReceiptStep{T,TCtx}"/> that sends the receipt. A
    /// failed receipt is a technical failure.</param>
    /// <returns>The builder for method chaining.</returns>
    public LoaderBuilder<TInput, TOutput, TCtx> WithReceiptSender(
        SendReceiptStep<byte[], TCtx> receiptSender)
    {
        ArgumentNullException.ThrowIfNull(receiptSender);
        _receiptSender = receiptSender;
        return this;
    }

    /// <summary>
    /// Configures automatic business incident routing using dependency injection to resolve the <see cref="IBusinessIncidentServiceClient"/>.
    /// </summary>
    /// <param name="messageIdExtractor">Function to extract the messageId that should be used for business incidents.
    /// This ID should be representative of the current instance of the message being processed, and should be consistent across retries.</param>
    /// <param name="subjectExtractor">Function to extract the subject that should be used for business incidents.
    /// This should be an ID that one can use in discussion with a process owner.</param>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when <see cref="IBusinessIncidentServiceClient"/> is not registered in the service provider.</exception>
    public LoaderBuilder<TInput, TOutput, TCtx> WithBusinessIncidents(
        Func<TCtx, string> messageIdExtractor, Func<TCtx, string> subjectExtractor)
    {
        var businessIncidentServiceClient = _serviceProvider.GetService<IBusinessIncidentServiceClient>() ??
                                            throw new InvalidOperationException(
                                                $"{nameof(IBusinessIncidentServiceClient)} is not registered in the service provider. Please register it using services.AddBusinessIncidentServiceClient() or register your own implementation.");

        _businessIncidentRouter =
            new ExternalBusinessIncidentRouter<byte[], TCtx>(businessIncidentServiceClient,
                _frameworkOptions, messageIdExtractor, subjectExtractor, defaultValueFactory: () => []);

        return this;
    }

    /// <summary>
    /// Configures automatic idempotency handling using CloudEvent metadata from context.
    /// Uses CloudEvent.Subject as the ID, unless <paramref name="idExtractor"/> is given, and
    /// CloudEvent.Time as the date.
    /// The hash is generated from the TInput payload. Optional: without it, the check and record
    /// steps are skipped, no <see cref="IIdempotencyServiceClient"/> needs to be registered, and the
    /// framework reads no subject or time from the message.
    /// </summary>
    /// <remarks>
    /// In a loader that routes several event types, <paramref name="scope"/> decides whether this
    /// route's idempotency records are its own (<see cref="IdempotencyScope.Route"/>, the default:
    /// the id is <c>{event type}:{id}</c>) or shared with every route over the same id
    /// (<see cref="IdempotencyScope.Entity"/>: the id alone, so an event older than one
    /// already processed for the entity, of any type, is ignored). A loader without routes is
    /// always keyed on the id alone.
    /// </remarks>
    /// <param name="hashGenerator">Optional function to generate a hash of the payload. If not provided, the payload's
    /// <see cref="Intropy.Framework.Core.Pipeline.Abstractions.IHashable.GetHashString"/> when it implements
    /// <see cref="Intropy.Framework.Core.Pipeline.Abstractions.IHashable"/>, otherwise its JSON serialization,
    /// is hashed with SHA-256.</param>
    /// <param name="scope">Which records this route's idempotency is checked against.</param>
    /// <param name="idExtractor">Optional function that returns the idempotency ID from the deserialized
    /// payload and the context (which carries the CloudEvent attributes, see <see cref="CloudEventContextKeys"/>).
    /// If not provided, CloudEvent.Subject is used. The scope prefix applies either way.</param>
    /// <returns>The builder for method chaining.</returns>
    /// <exception cref="InvalidOperationException">Thrown when <see cref="IIdempotencyServiceClient"/> is not registered in the service provider.</exception>
    public LoaderBuilder<TInput, TOutput, TCtx> WithIdempotency(
        Func<TInput, string>? hashGenerator = null, IdempotencyScope scope = IdempotencyScope.Route,
        Func<TInput, TCtx, string>? idExtractor = null)
    {
        // Guard the caller's id before it is prefixed: "{event type}:" alone would pass the checker's own empty check
        if (idExtractor is { } customId)
        {
            idExtractor = (input, context) => customId(input, context) is { Length: > 0 } id
                ? id
                : throw new InvalidOperationException("The idempotency ID extractor passed to WithIdempotency returned an empty ID.");
        }
        else
        {
            idExtractor = SubjectExtractor;
        }

        if (scope == IdempotencyScope.Route && _routeEventType is { } eventType)
        {
            var recordId = idExtractor;
            idExtractor = (input, context) => $"{eventType}:{recordId(input, context)}";
        }

        var client = _serviceProvider.GetService<IIdempotencyServiceClient>()
                     ?? throw new InvalidOperationException(
                         $"{nameof(IIdempotencyServiceClient)} is not registered in the service provider. Please register it using services.AddPipelineIdempotencyService() or register your own implementation.");

        var checker = new ExternalIdempotencyChecker<TInput, TCtx>(
            client, _frameworkOptions, idExtractor, DateExtractor, hashGenerator);
        var recorder = new ExternalIdempotencyRecorder<byte[], TCtx>(client, _frameworkOptions);

        _idempotencyChecker = checker;
        _idempotencyRecorder = recorder;
        return this;

        DateTimeOffset DateExtractor(TInput _, TCtx context)
        {
            if (!context.Metadata.TryGetValue(CloudEventContextKeys.Time, out var timeStr) || string.IsNullOrEmpty(timeStr)) throw new InvalidOperationException($"Missing required CloudEvent.Time in context (key: '{CloudEventContextKeys.Time}'). " + "The host stamps it from the message before any step runs, so the message it delivered carried no time; a standalone caller gets it from the CloudEvent overload of Loader.Execute.");

            if (!DateTimeOffset.TryParse(timeStr, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var eventDate)) throw new InvalidOperationException($"Invalid RFC 3339 date format in CloudEvent.Time: '{timeStr}'");

            return eventDate;
        }

        // Define the default id extractor, which reads CloudEvent metadata from context
        string SubjectExtractor(TInput _, TCtx context)
        {
            if (!context.Metadata.TryGetValue(CloudEventContextKeys.Subject, out var id) || string.IsNullOrEmpty(id)) throw new InvalidOperationException($"Missing required CloudEvent.Subject in context (key: '{CloudEventContextKeys.Subject}'). " + "The host stamps it from the message before any step runs, so the message it delivered carried no subject; a standalone caller gets it from the CloudEvent overload of Loader.Execute.");
            return id;
        }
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
    internal LoaderBuilder<TInput, TOutput, TCtx> WithArchive(ArchivePolicy? policy)
    {
        _archive = policy;
        return this;
    }

    /// <summary>
    /// Builds the <see cref="Loader{TInput,TOutput,TContext}"/>.
    /// </summary>
    /// <returns>A configured instance of <see cref="Loader{TInput,TOutput,TContext}"/></returns>
    /// <exception cref="InvalidOperationException">Thrown when any of the steps are not configured.</exception>
    public Loader<TInput, TOutput, TCtx> Build()
    {
        // Validate all required steps are configured. Idempotency is optional and its steps are
        // skipped at runtime when not configured (see Loader using AddOptionalStep).
        if (_deserializer == null)
            throw new InvalidOperationException("Deserialize step must be configured using WithDeserializer()");

        if (_validator == null)
            throw new InvalidOperationException("Validate step must be configured using WithValidator()");

        if (_transformer == null)
            throw new InvalidOperationException("Transform step must be configured using WithTransformer()");

        if (_serializer == null)
            throw new InvalidOperationException(
                "Serialize step must be configured using WithSerializer(); use PassThroughSerializer when the transform already produces the bytes");

        if (_sender == null)
            throw new InvalidOperationException(
                "Sender step must be configured using WithSender() or WithSenderFromServices()");

        if (_businessIncidentRouter == null)
            throw new InvalidOperationException(
                "Business incident route step must be configured using WithBusinessIncidents()");

        return new Loader<TInput, TOutput, TCtx>(
            _pipelineName,
            _logger,
            _deserializer,
            _extractors,
            _validator,
            _transformer,
            _serializer,
            _sender,
            _idempotencyChecker,
            _idempotencyRecorder,
            _businessIncidentRouter,
            _receiptSender,
            _archive
        );
    }
}
