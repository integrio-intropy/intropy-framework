using Intropy.Framework.Hosting.Sweeps;

namespace Intropy.Framework.Adapters.ServiceBus;

/// <summary>
/// A source port that is a Service Bus queue or subscription: each run receives its messages and
/// hands each to the component's pipeline as one item, and completes a message once its item is
/// consumed or a duplicate. Register the port's source with
/// <see cref="ServiceBusSourceServiceCollectionExtensions.AddServiceBusSource(Microsoft.Extensions.DependencyInjection.IServiceCollection, string, Microsoft.Extensions.Configuration.IConfigurationSection)"/>;
/// in the system's topology it is an external port (<c>PortRef.DefineExternal</c>).
/// </summary>
/// <param name="Name">The port name, as declared in the system's topology.</param>
public sealed record ServiceBusSourcePort(string Name) : SourcePort(Name)
{
    /// <inheritdoc />
    public override ISourceSweep CreateSweep(SourceSweepContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        return new ServiceBusSweep(context, Name);
    }
}
