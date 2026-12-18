using Intropy.Framework.Hosting.Jobs;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Hosting;

/// <summary>
/// Runs a component's host as the process's whole lifetime.
/// </summary>
public static class ComponentHostExtensions
{
    /// <summary>
    /// Runs the component registered on <paramref name="host"/> and returns the process exit code.
    /// Return it from <c>Main</c>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A job (<c>AddJob</c>, <c>AddExtractor</c> or <c>AddTransactionalIntegration</c>) runs once:
    /// the host starts, the job runs, and the host stops. The exit code is the run's (see
    /// <see cref="JobExitCodes"/>). Any other component (a loader or a gateway) runs until the
    /// host is asked to stop, and the exit code is <see cref="Environment.ExitCode"/>.
    /// </para>
    /// <para>
    /// Starting the host runs its hosted services, which is where OpenTelemetry's hosting
    /// integration creates the tracer, meter and logger providers. The host is always disposed
    /// before this returns, which shuts those providers down and flushes their exporters.
    /// </para>
    /// <para>
    /// The component stops when <paramref name="ct"/> is cancelled or when the host is asked to
    /// stop (for example on SIGTERM). A job cancelled that way exits with
    /// <see cref="JobExitCodes.Success"/>.
    /// </para>
    /// </remarks>
    /// <param name="host">The component's host.</param>
    /// <param name="ct">Stops the component.</param>
    /// <returns>The exit code, or <see cref="JobExitCodes.InfrastructureFailure"/> when the host
    /// could not be configured or started.</returns>
    public static async Task<int> RunComponentAsync(this IHost host, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(host);

        try
        {
            JobRunner? runner;
            ILogger logger;
            IHostApplicationLifetime lifetime;
            try
            {
                runner = host.Services.GetService<JobRunner>();
                if (runner is not null)
                    await runner.ValidateAsync();
                logger = host.Services.GetRequiredService<ILoggerFactory>()
                    .CreateLogger(typeof(ComponentHostExtensions).FullName!);
                lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
            }
            catch (Exception e)
            {
                // A misconfigured host still leaves through the exit-code contract, not an
                // unhandled exception. With no logging providers built, the console is the record.
                await Console.Error.WriteLineAsync($"error: the component host is not configured correctly: {e.Message}");
                return JobExitCodes.InfrastructureFailure;
            }

            try
            {
                await host.StartAsync(ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                logger.LogInformation("The host was cancelled before it started");
                return JobExitCodes.Success;
            }
            catch (Exception e)
            {
                logger.LogError(e, "The host failed to start");
                return JobExitCodes.InfrastructureFailure;
            }

            if (runner is null)
            {
                try
                {
                    // Stops the host once it is asked to stop, or once ct is cancelled.
                    await host.WaitForShutdownAsync(ct);
                }
                catch (Exception e)
                {
                    logger.LogWarning(e, "The host failed to stop cleanly");
                }
                return Environment.ExitCode;
            }

            try
            {
                using var jobCts = CancellationTokenSource.CreateLinkedTokenSource(ct, lifetime.ApplicationStopping);
                return await runner.RunAsync(jobCts.Token);
            }
            finally
            {
                // Bounded by the host's own ShutdownTimeout. A failed stop must not mask the run's
                // outcome; disposal below still flushes telemetry.
                try
                {
                    await host.StopAsync(CancellationToken.None);
                }
                catch (Exception e)
                {
                    logger.LogWarning(e, "The host failed to stop cleanly");
                }
            }
        }
        finally
        {
            // Shuts down the telemetry providers, flushing what the component produced.
            if (host is IAsyncDisposable asyncDisposable)
                await asyncDisposable.DisposeAsync();
            else
                host.Dispose();
        }
    }
}
