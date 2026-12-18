using System.Diagnostics;
using Intropy.Framework.Blocks.TransactionalIntegration;
using Intropy.Framework.Hosting.Jobs;
using Intropy.Framework.Hosting.Messaging;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Hosting.TransactionalIntegration;

/// <summary>
/// The send side of a Transactional Integration: serves the Dapr gRPC app callback through which
/// the sidecar pushes the integration's queue, for as long as the host runs, and hands each message
/// to its send route (<see cref="RoutingMessageHandler"/>). Internal queue probes are acknowledged
/// without a send route and reported to the <see cref="InternalQueueReadinessGate"/>. When the job
/// runs on triggers, the same callback serves them.
/// </summary>
/// <remarks>
/// A process that runs its job once drains the send side before it exits (see
/// <see cref="DrainAsync"/>): it keeps consuming until the queue has been idle for
/// <see cref="TransactionalIntegrationOptions.IdleTimeout"/>, then stops. On stop, messages in flight
/// get <see cref="TransactionalIntegrationOptions.PostIdleGracePeriod"/> to finish before they are
/// interrupted and left for redelivery; only then does the callback stop listening.
/// </remarks>
/// <param name="handler">Sends each consumed message through its send route.</param>
/// <param name="options">Configuration options for the integration.</param>
/// <param name="componentName">The component name, for logs, spans and metrics.</param>
/// <param name="readinessGate">Receives the probes the send side consumes.</param>
/// <param name="loggerFactory">Creates the send side's and the consumer's loggers.</param>
/// <param name="timeProvider">Time source for the idle clock. Defaults to
/// <see cref="TimeProvider.System"/>. Override in tests to control time.</param>
/// <param name="triggers">The job's triggers when it runs on triggers; <see langword="null"/> when
/// it runs once.</param>
internal sealed class SendSideService(
    RoutingMessageHandler handler,
    TransactionalIntegrationOptions options,
    string componentName,
    InternalQueueReadinessGate readinessGate,
    ILoggerFactory loggerFactory,
    TimeProvider? timeProvider = null,
    JobTriggers? triggers = null) : IHostedService, IDrainBeforeExit, IAsyncDisposable
{
    private readonly ILogger _logger = loggerFactory.CreateLogger<SendSideService>();
    private readonly SemaphoreSlim _stopping = new(1, 1);
    private SubscriptionHost? _subscription;
    private bool _stopped;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _subscription = await SubscriptionHost.StartAsync(
            new MessageConsumerSettings(options.DaprPubSubName, options.DaprTopicName,
                options.MaxMessageProcessingTime, options.PostIdleGracePeriod),
            HandleAsync, options.CallbackPort, componentName, loggerFactory,
            timeProvider: timeProvider, triggers: triggers, cancellationToken: cancellationToken);
        _logger.LogInformation("Serving the Dapr app callback on port {Port} for topic {Topic} on {PubSub}",
            _subscription.Port, options.DaprTopicName, options.DaprPubSubName);
        if (triggers is not null)
            _logger.LogInformation(
                "The send side consumes for as long as the host runs; IdleTimeout does not apply when the job runs on triggers");
    }

    /// <summary>
    /// Consumes until the queue has been idle for <see cref="TransactionalIntegrationOptions.IdleTimeout"/>,
    /// then stops the send side. The idle window opens when the drain starts, so a run longer than
    /// the idle timeout cannot make the queue look idle already.
    /// </summary>
    /// <param name="ct">Cancelled when the host is stopping: the send side stops without waiting
    /// for the queue to go idle.</param>
    public async Task DrainAsync(CancellationToken ct)
    {
        if (_subscription is null)
            return;

        try
        {
            _subscription.InFlight.RestartIdleClock();
            await new IdleTimeoutMonitor(_subscription.InFlight, options.IdleTimeout, _logger, timeProvider)
                .WaitForIdleTimeoutAsync(ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            _logger.LogInformation("The host is stopping; the send side stops without waiting for the queue to go idle");
        }

        await StopSubscriptionAsync();
    }

    public Task StopAsync(CancellationToken cancellationToken) => StopSubscriptionAsync();

    public async ValueTask DisposeAsync()
    {
        if (_subscription is not null)
            await _subscription.DisposeAsync();
        _stopping.Dispose();
    }

    private async Task<HandledMessage> HandleAsync(IncomingMessage message, Activity? activity,
        CancellationToken interrupt, CancellationToken cancellationToken)
    {
        // A probe carries nothing to send: acknowledge it, and let the gate decide whether it
        // proves readiness for the run in progress.
        if (message.Type == InternalQueueMessageTypes.Probe)
        {
            readinessGate.Delivered(message.MessageId);
            return new HandledMessage(new PipelineOutcome(MessageOutcome.Probe));
        }

        return await handler.HandleAsync(message, activity, interrupt, cancellationToken);
    }

    /// <summary>Drains the messages in flight, then stops the callback. Runs once, whether the
    /// drain or the host stops the send side first.</summary>
    private async Task StopSubscriptionAsync()
    {
        await _stopping.WaitAsync();
        try
        {
            if (_stopped || _subscription is null)
                return;
            _stopped = true;

            var unfinished = await _subscription.StopAsync(CancellationToken.None);
            if (unfinished > 0)
                _logger.LogWarning(
                    "{Count} message(s) of {Component} were still in flight when the send side stopped; left for redelivery",
                    unfinished, componentName);
        }
        finally
        {
            _stopping.Release();
        }
    }
}
