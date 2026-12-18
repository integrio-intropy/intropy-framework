using Microsoft.Extensions.DependencyInjection;

namespace Intropy.Framework.Hosting.Jobs;

/// <summary>
/// A job registered on the provider: the type each run resolves, and the job's options.
/// </summary>
/// <param name="JobType">The <see cref="IJob"/> implementation, resolved in each run's scope.</param>
/// <param name="Options">The job's options.</param>
internal sealed record JobRegistration(Type JobType, JobOptions Options)
{
    /// <summary>Resolves the job from a run's scope.</summary>
    internal IJob Resolve(IServiceProvider scope) => (IJob)scope.GetRequiredService(JobType);
}
