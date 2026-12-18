namespace Intropy.Framework.Hosting.Jobs;

/// <summary>
/// Registered by a component whose subscription serves the Dapr app callback for the host's whole
/// lifetime: that callback then serves the job's triggers as well.
/// </summary>
internal sealed class TriggersServedBySubscription;
