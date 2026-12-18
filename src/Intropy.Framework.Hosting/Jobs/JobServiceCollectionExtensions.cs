using Dapr.Client;
using Intropy.Framework.Core.Configuration;
using Intropy.Framework.Hosting.Common;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Hosting.Jobs;

/// <summary>
/// Extension methods for registering a job in the service collection.
/// </summary>
public static class JobServiceCollectionExtensions
{
    /// <summary>
    /// Adds a job to the service collection. The deployment decides how it runs, with the
    /// <c>INTROPY_JOB_MODE</c> environment variable: <c>once</c> (the default) runs it once and
    /// exits, <c>triggered</c> runs it each time its Dapr input binding
    /// (<see cref="JobOptions.TriggerBinding"/>) triggers it, until the host stops. Each run resolves <typeparamref name="TJob"/> in a new
    /// DI scope, so the job and its scoped dependencies belong to one run. <typeparamref name="TJob"/>
    /// is registered as scoped if not already registered, so an explicit registration takes
    /// precedence; a singleton registration makes the job one instance shared by every run.
    /// </summary>
    /// <typeparam name="TJob">The <see cref="IJob"/> implementation to host.</typeparam>
    /// <param name="services">The service collection to add services to.</param>
    /// <param name="configureOptions">Optional job options. The job name defaults to the
    /// component name registered with <c>AddIntropyFramework</c>.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddJob<TJob>(
        this IServiceCollection services, Action<JobOptions>? configureOptions = null)
        where TJob : class, IJob
    {
        ArgumentNullException.ThrowIfNull(services);

        // Multiple runners resolve ambiguous options and sidecar lifecycles; one process is one
        // job. The guard also rejects a second job across component kinds (an extractor and a
        // transactional integration on one provider both land here).
        ComponentRegistration.EnsureNoOther(services, "job");

        var options = new JobOptions();
        if (JobOptions.ParseMode(Environment.GetEnvironmentVariable(JobOptions.ModeEnvironmentVariable)) is { } mode)
            options.Mode = mode;
        if (JobOptions.ParseSidecarShutdown(
                Environment.GetEnvironmentVariable(JobOptions.SidecarShutdownEnvironmentVariable)) is { } shutdown)
            options.SidecarShutdown = shutdown;
        if (JobOptions.ParseSidecarTimeout(
                Environment.GetEnvironmentVariable(JobOptions.SidecarTimeoutEnvironmentVariable)) is { } timeout)
            options.SidecarTimeout = timeout;
        configureOptions?.Invoke(options);
        ComponentRegistration.EnsureValidCallbackPort(options.CallbackPort, nameof(JobOptions), nameof(configureOptions));
        // A component whose subscription serves the callback registers the marker first, and its
        // subscription's options decide the port.
        var subscriptionServesCallback = services.Any(d => d.ServiceType == typeof(TriggersServedBySubscription));
        if (subscriptionServesCallback && options.CallbackPort is not null)
            throw new ArgumentException(
                $"{nameof(JobOptions)}.{nameof(JobOptions.CallbackPort)} does not apply to a component whose subscription " +
                "serves the app callback. Set the subscription's CallbackPort (TransactionalIntegrationOptions.CallbackPort) instead.",
                nameof(configureOptions));

        // The component name is only known once the provider is built (FrameworkOptions is
        // options-bound), so the job name and the names defaulted from it are resolved then — in
        // a new instance, never by mutating the configured one.
        services.AddSingleton(sp =>
        {
            var jobName = !string.IsNullOrEmpty(options.JobName)
                ? options.JobName
                : sp.GetService<FrameworkOptions>()?.ComponentName is { Length: > 0 } componentName
                    ? componentName
                    : throw new InvalidOperationException(
                        "JobName is not configured and no component name is registered. Call AddIntropyFramework or set JobName.");
            return options.Named(jobName);
        });

        services.TryAddScoped<TJob>();
        services.AddScoped<IJob>(sp => sp.GetRequiredService<TJob>());
        services.AddSingleton(sp => new JobRegistration(typeof(TJob), sp.GetRequiredService<JobOptions>()));
        services.AddSingleton(sp => new JobRun(
            sp.GetRequiredService<IServiceScopeFactory>(),
            sp.GetRequiredService<JobRegistration>(),
            sp.GetRequiredService<ILoggerFactory>()));

        if (options.Mode == JobMode.Once)
        {
            services.AddSingleton<JobRunner>(sp => new JobRunner(
                sp.GetRequiredService<DaprClient>(),
                sp.GetRequiredService<JobRun>(),
                sp.GetRequiredService<JobRegistration>(),
                sp.GetRequiredService<ILoggerFactory>(),
                sp.GetServices<IDrainBeforeExit>()));
            return services;
        }

        services.AddSingleton(sp =>
        {
            var registration = sp.GetRequiredService<JobRegistration>();
            var run = sp.GetRequiredService<JobRun>();
            return new JobTriggers(
                [new JobTrigger(registration.Options.TriggerBinding, registration.Options.JobName, run.ExecuteAsync)],
                sp.GetRequiredService<ILoggerFactory>().CreateLogger<JobTriggers>());
        });
        // The subscription's callback serves the triggers too, when there is one.
        services.AddHostedService(sp => new TriggeredJobService(
            sp.GetRequiredService<JobRun>(),
            sp.GetRequiredService<JobRegistration>(),
            sp.GetRequiredService<JobTriggers>(),
            !subscriptionServesCallback,
            sp.GetRequiredService<ILoggerFactory>()));

        return services;
    }
}
