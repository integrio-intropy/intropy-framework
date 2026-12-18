namespace Intropy.Framework.Hosting.Jobs;

/// <summary>
/// How a process runs its job. The deployment sets it with the <c>INTROPY_JOB_MODE</c>
/// environment variable.
/// </summary>
internal enum JobMode
{
    /// <summary>The process runs the job once and exits with its outcome (<c>once</c>, the
    /// default). Something outside the process schedules it, such as a Kubernetes CronJob.</summary>
    Once,

    /// <summary>The process runs until it is stopped, and runs the job each time a Dapr input
    /// binding triggers it (<c>triggered</c>).</summary>
    Triggered,
}
