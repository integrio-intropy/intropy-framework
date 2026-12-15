using CloudNative.CloudEvents;
using Dapr.Client;
using Intropy.Contracts.BusinessIncidentService;
using Intropy.Contracts.IdempotencyService;
using Intropy.Framework.Adapters.File;
using Intropy.Framework.Blocks.Extractor.Steps;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.Shared.Steps;
using Intropy.Framework.Blocks.Shared.Steps.External;
using Intropy.Framework.Core.Configuration;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Microsoft.Extensions.DependencyInjection;

namespace Intropy.Framework.Blocks.Extractor;

/// <summary>
/// The external edges of an extractor's pipeline — its senders, incident router, idempotency and
/// claim check — built the same way for every extractor builder.
/// </summary>
internal static class ExtractorEdges
{
    internal static SendStep<TCtx> SenderFromServices<TCtx>(IServiceProvider services) where TCtx : Context =>
        services.GetService<SendStep<TCtx>>()
        ?? throw new InvalidOperationException(
            $"{nameof(SendStep<TCtx>)}<{typeof(TCtx).Name}> is not registered in the service provider. " +
            $"Please register it using services.AddSingleton<{nameof(SendStep<TCtx>)}<{typeof(TCtx).Name}>>(...) " +
            $"with a sender implementation (e.g. {nameof(DaprTopicPublisher<TCtx>)}).");

    internal static SendStep<TCtx> TopicPublisher<TCtx>(IServiceProvider services, string pubSubName,
        string topicName, Uri source, string type) where TCtx : Context
    {
        ArgumentException.ThrowIfNullOrEmpty(pubSubName);
        ArgumentException.ThrowIfNullOrEmpty(topicName);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentException.ThrowIfNullOrEmpty(type);
        return new DaprTopicPublisher<TCtx>(DaprClientFrom(services), pubSubName, topicName, source, type);
    }

    internal static SendStep<TCtx> ServiceInvoker<TCtx>(IServiceProvider services, string appId, Uri source,
        string type, Func<IServiceProvider, HttpClient> httpClientFactory) where TCtx : Context
    {
        ArgumentException.ThrowIfNullOrEmpty(appId);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentException.ThrowIfNullOrEmpty(type);
        ArgumentNullException.ThrowIfNull(httpClientFactory);
        var daprClient = DaprClientFrom(services);
        return new DaprServiceInvoker<TCtx>(daprClient, httpClientFactory(services), appId, source, type);
    }

    internal static BusinessIncidentRouteStep<CloudEvent, TCtx> IncidentRouter<TCtx>(IServiceProvider services,
        FrameworkOptions options, Func<TCtx, string> messageIdExtractor, Func<TCtx, string> subjectExtractor)
        where TCtx : Context
    {
        var client = services.GetService<IBusinessIncidentServiceClient>() ??
                     throw new InvalidOperationException(
                         $"{nameof(IBusinessIncidentServiceClient)} is not registered in the service provider. Please register it using services.AddBusinessIncidentServiceClient() or register your own implementation.");
        return new ExternalBusinessIncidentRouter<CloudEvent, TCtx>(client, options, messageIdExtractor,
            subjectExtractor, defaultValueFactory: () => new CloudEvent());
    }

    internal static (IdempotencyCheckStep<TInput, TCtx> Checker, IdempotencyRecordStep<CloudEvent, TCtx> Recorder)
        Idempotency<TInput, TCtx>(IServiceProvider services, FrameworkOptions options, string? sourcePort,
            Func<TInput, TCtx, string> idExtractor, Func<TInput, TCtx, DateTimeOffset> dateExtractor,
            Func<TInput, string>? hashGenerator, IdempotencyScope scope) where TCtx : Context
    {
        ArgumentNullException.ThrowIfNull(idExtractor);
        ArgumentNullException.ThrowIfNull(dateExtractor);
        if (scope == IdempotencyScope.Route && sourcePort is { } port)
        {
            var recordId = idExtractor;
            idExtractor = (input, context) => $"{port}:{recordId(input, context)}";
        }

        var client = services.GetService<IIdempotencyServiceClient>()
                     ?? throw new InvalidOperationException(
                         $"{nameof(IIdempotencyServiceClient)} is not registered in the service provider. Please register it using services.AddPipelineIdempotencyService() or register your own implementation.");

        return (new ExternalIdempotencyChecker<TInput, TCtx>(client, options, idExtractor, dateExtractor, hashGenerator),
            new ExternalIdempotencyRecorder<CloudEvent, TCtx>(client, options));
    }

    /// <summary><paramref name="sender"/> wrapped in the claim check, or unchanged when none is
    /// configured.</summary>
    /// <exception cref="InvalidOperationException">A claim check is configured on a sender that
    /// declares no envelope attributes. It fails here rather than at the first oversized payload,
    /// which could be days into a deployment.</exception>
    internal static SendStep<TCtx> ClaimChecked<TCtx>(SendStep<TCtx> sender, IFileAdapter? store,
        ClaimCheckPolicy? policy, FrameworkOptions options) where TCtx : Context
    {
        if (store is null || policy is null)
            return sender;

        if (sender.EnvelopeDefaults is not { } envelope)
            throw new InvalidOperationException(
                $"WithClaimCheck() cannot be used with {sender.GetType().Name}: the claim check measures the " +
                "encoded envelope to decide, and encoding needs the source and type the send step supplies, " +
                $"but {nameof(SendStep<TCtx>)}.{nameof(SendStep<TCtx>.EnvelopeDefaults)} is null. The built-in " +
                "senders declare theirs; override it on a custom sender to make it claim-checkable.");

        return new ClaimCheckSend<TCtx>(sender, store, policy, options, envelope);
    }

    /// <summary>The claim check of a batch sender's items, run on each item before the batch call;
    /// <see langword="null"/> when the claim check is off.</summary>
    /// <exception cref="InvalidOperationException">The claim check is on and the batch sender declares
    /// no envelope to measure.</exception>
    internal static SendStep<TCtx>? BatchClaimCheck<TCtx>(BatchSendStep<CloudEvent, TCtx> sender,
        IFileAdapter? store, ClaimCheckPolicy? policy, FrameworkOptions options) where TCtx : Context
    {
        if (store is null || policy is null)
            return null;

        if ((sender as CloudEventBatchSendStep<TCtx>)?.EnvelopeDefaults is not { } envelope)
            throw new InvalidOperationException(
                $"The claim check cannot be used with {sender.GetType().Name}: the claim check measures the " +
                "encoded envelope to decide, and encoding needs the source and type the send step supplies. " +
                $"Derive the batch sender from {nameof(CloudEventBatchSendStep<TCtx>)} and override " +
                $"{nameof(CloudEventBatchSendStep<TCtx>.EnvelopeDefaults)}, as {nameof(DaprBulkPublisher<TCtx>)} " +
                "does, or set ClaimCheckMode to Never for this component.");

        return new ClaimCheckSend<TCtx>(new ClaimCheckOnly<TCtx>(), store, policy, options, envelope);
    }

    /// <summary>A Dapr bulk publisher, taking the client from the services.</summary>
    internal static DaprBulkPublisher<TCtx> BulkPublisher<TCtx>(IServiceProvider services, string pubSubName,
        string topicName, Uri source, string type, int maxBulkBytes) where TCtx : Context
    {
        ArgumentException.ThrowIfNullOrEmpty(pubSubName);
        ArgumentException.ThrowIfNullOrEmpty(topicName);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentException.ThrowIfNullOrEmpty(type);
        return new DaprBulkPublisher<TCtx>(DaprClientFrom(services), pubSubName, topicName, source, type,
            maxBulkBytes);
    }

    /// <summary>The end of a batch sender's per-item claim check: the item passes on to the batch
    /// call, so the step is traced as the claim check rather than a send.</summary>
    private sealed class ClaimCheckOnly<TCtx> : SendStep<TCtx> where TCtx : Context
    {
        public override string StepName => "ClaimCheck";

        public override Task<(TechnicalStepResult<CloudEvent> Result, TCtx Context)> ExecuteAsync(CloudEvent input,
            TCtx context, CancellationToken ct) =>
            Task.FromResult<(TechnicalStepResult<CloudEvent>, TCtx)>(
                (new TechnicalStepResult<CloudEvent>.Success(input), context));
    }

    private static DaprClient DaprClientFrom(IServiceProvider services) =>
        services.GetService<DaprClient>()
        ?? throw new InvalidOperationException(
            $"{nameof(DaprClient)} is not registered in the service provider. Please register it using services.AddDaprClient().");
}
