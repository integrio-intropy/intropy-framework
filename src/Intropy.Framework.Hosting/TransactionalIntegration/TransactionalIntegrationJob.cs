using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Hosting.Jobs;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Hosting.TransactionalIntegration;

/// <summary>
/// The Transactional Integration's job: one run sweeps the source, publishing each item to the
/// integration's queue through the receive pipeline. The send side (<see cref="SendSideService"/>)
/// consumes the queue through the send pipeline for as long as the host runs. The job's host owns
/// the process around it: the sidecar lifecycle, job tracing, and exit-code mapping.
/// </summary>
/// <typeparam name="TCtx">The integration's context type, shared by the receive and send pipelines.</typeparam>
public class TransactionalIntegrationJob<TCtx> : IJob where TCtx : Context
{
    private readonly TransactionalIntegrationReceiver<TCtx> _receiver;
    private readonly InternalQueueReadinessGate? _internalQueueReadinessGate;
    private readonly ILogger<TransactionalIntegrationJob<TCtx>> _logger;

    /// <summary>
    /// Creates a new instance of <see cref="TransactionalIntegrationJob{TCtx}"/>.
    /// </summary>
    /// <param name="receiver">The receive side: sweeps the integration's source through the
    /// receive pipeline, completing an item (delete or archive) only after it is on the queue.</param>
    /// <param name="loggerFactory">An instance of <see cref="ILoggerFactory"/>.</param>
    /// <param name="internalQueueReadinessGate">Holds the sweep back until the internal queue delivers.</param>
    internal TransactionalIntegrationJob(
        TransactionalIntegrationReceiver<TCtx> receiver,
        ILoggerFactory loggerFactory,
        InternalQueueReadinessGate? internalQueueReadinessGate = null)
    {
        _receiver = receiver;
        _internalQueueReadinessGate = internalQueueReadinessGate;
        _logger = loggerFactory.CreateLogger<TransactionalIntegrationJob<TCtx>>();
    }

    /// <summary>
    /// Runs the job once: waits until the internal queue delivers (see
    /// <see cref="InternalQueueReadinessGate"/>), then sweeps the source. When the internal queue never
    /// delivers, no item is touched and the run fails as an infrastructure failure.
    /// </summary>
    /// <returns>Items published (and completed) as <c>Processed</c>, items left in place as
    /// <c>Failed</c>, and duplicates as <c>Skipped</c>.</returns>
    public async Task<RunSummary> ExecuteAsync(CancellationToken ct)
    {
        // An item is completed once its publish succeeds: sweep only once a publish is known to
        // reach the queue.
        if (_internalQueueReadinessGate?.CreateCheck() is { } readinessCheck)
            await readinessCheck.WaitAsync(ct);
        else
            _logger.LogWarning("Internal queue readiness is not checked: the registered enqueuer does not implement IInternalQueueProbe. " +
                "It must ensure successful publishes reach durable storage before source files are completed.");

        _logger.LogInformation("Starting source item processing");
        var summary = await _receiver.SweepAsync(ct);
        _logger.LogInformation("Source item processing completed");
        return summary;
    }
}
