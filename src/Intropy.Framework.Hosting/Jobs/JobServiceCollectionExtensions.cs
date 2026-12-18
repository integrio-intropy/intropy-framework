using Dapr.Client;
using Intropy.Framework.Core.Configuration;
using Intropy.Framework.Hosting.Common;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Hosting.Jobs;

/// <summary>
/// Extension methods for configuring run-to-completion job hosting in the service collection.
/// </summary>
public static class JobServiceCollectionExtensions
{
    /// <summary>
    /// Adds a job to the service collection. Each run resolves <typeparamref name="TJob"/> in a new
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
        if (JobOptions.ParseSidecarShutdown(
                Environment.GetEnvironmentVariable(JobOptions.SidecarShutdownEnvironmentVariable)) is { } shutdown)
            options.SidecarShutdown = shutdown;
        if (JobOptions.ParseSidecarTimeout(
                Environment.GetEnvironmentVariable(JobOptions.SidecarTimeoutEnvironmentVariable)) is { } timeout)
            options.SidecarTimeout = timeout;
        configureOptions?.Invoke(options);

        // The component name is only known once the provider is built (FrameworkOptions is
        // options-bound), so the default job name is resolved then — in a new instance, never
        // by mutating the configured one: the registered options are fixed once resolved.
        services.AddSingleton(sp =>
        {
            if (!string.IsNullOrEmpty(options.JobName))
                return options;
            return sp.GetService<FrameworkOptions>()?.ComponentName is { Length: > 0 } componentName
                ? new JobOptions
                {
                    JobName = componentName,
                    SidecarTimeout = options.SidecarTimeout,
                    SidecarShutdownTimeout = options.SidecarShutdownTimeout,
                    SidecarShutdown = options.SidecarShutdown,
                }
                : throw new InvalidOperationException(
                    "JobName is not configured and no component name is registered. Call AddIntropyFramework or set JobName.");
        });

        services.TryAddScoped<TJob>();
        services.AddScoped<IJob>(sp => sp.GetRequiredService<TJob>());
        services.AddSingleton(sp => new JobRegistration(typeof(TJob), sp.GetRequiredService<JobOptions>()));

        services.AddSingleton<JobRunner>(sp => new JobRunner(
            sp.GetRequiredService<DaprClient>(),
            sp.GetRequiredService<IServiceScopeFactory>(),
            sp.GetRequiredService<JobRegistration>(),
            sp.GetRequiredService<ILoggerFactory>(),
            sp.GetServices<IDrainBeforeExit>()));

        return services;
    }
}
