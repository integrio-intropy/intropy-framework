using Intropy.Framework.Hosting.Messaging;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Hosting.Jobs;

/// <summary>
/// Runs a job each time its Dapr input binding triggers it, for as long as the host runs (see
/// <see cref="JobMode.Triggered"/>). The triggers arrive on the Dapr app callback: this service
/// serves it, unless the component's subscription already does (a Transactional Integration).
/// </summary>
/// <remarks>
/// On start the job is resolved once, so a job that cannot be composed stops the host before the
/// first trigger; only then are the triggers opened. No sidecar wait is needed: a trigger comes from the sidecar. On stop, the service
/// stops accepting triggers, and cancels and awaits the run in progress.
/// </remarks>
internal sealed class TriggeredJobService(
    JobRun run,
    JobRegistration registration,
    JobTriggers triggers,
    bool servesCallback,
    ILoggerFactory loggerFactory) : IHostedService, IAsyncDisposable
{
    private readonly ILogger _logger = loggerFactory.CreateLogger<TriggeredJobService>();
    private MessageCallbackServer? _server;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await run.ValidateAsync();

        var options = registration.Options;
        _logger.LogInformation(
            "Job {JobName} runs each time input binding {Binding} triggers it; SidecarTimeout, SidecarShutdown and SidecarShutdownTimeout do not apply",
            options.JobName, options.TriggerBinding);

        if (servesCallback)
        {
            _server = new MessageCallbackServer(consumer: null, bulkConsumer: null, options.CallbackPort,
                loggerFactory, triggers);
            var port = await _server.StartAsync(cancellationToken);
            _logger.LogInformation("Serving the Dapr app callback on port {Port} for the triggers of job {JobName}",
                port, options.JobName);
        }

        triggers.Open();
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        try
        {
            await triggers.StopAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _logger.LogWarning("Job {JobName} did not stop within the host's shutdown timeout",
                registration.Options.JobName);
        }

        if (_server is not null)
            await _server.StopAsync(cancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        if (_server is not null)
            await _server.DisposeAsync();
    }
}
