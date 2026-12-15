namespace Intropy.Framework.Adapters.ServiceBus;

/// <summary>
/// A Service Bus source port's settings, bound from the port's section, <c>Ports:&lt;port&gt;</c>.
/// The port reads a queue, or a topic's subscription; the queue or the subscription, with its
/// filter, is someone else's to create: the source only receives from it.
/// </summary>
public sealed class ServiceBusSourceOptions
{
    /// <summary>The kind of a Service Bus port.</summary>
    public const string ServiceBusKind = "ServiceBus";

    /// <summary>The port's kind: <c>ServiceBus</c>.</summary>
    public string Kind { get; init; } = ServiceBusKind;

    /// <summary>The namespace, such as <c>contoso.servicebus.windows.net</c>. The source signs in with
    /// the <c>TokenCredential</c> registered in the container, else <c>DefaultAzureCredential</c> (the
    /// workload's identity), which needs the Azure Service Bus Data Receiver role on the queue or
    /// subscription. Set this or <see cref="ConnectionString"/>, not both.</summary>
    public string? FullyQualifiedNamespace { get; init; }

    /// <summary>A connection string instead of an identity, such as a local emulator's. A secret:
    /// never logged; set it through the environment, never in a file in a repository. Set this or
    /// <see cref="FullyQualifiedNamespace"/>, not both.</summary>
    public string? ConnectionString { get; init; }

    /// <summary>The queue to read. Set this, or <see cref="TopicName"/> and
    /// <see cref="SubscriptionName"/>.</summary>
    public string? QueueName { get; init; }

    /// <summary>The topic whose subscription <see cref="SubscriptionName"/> is read.</summary>
    public string? TopicName { get; init; }

    /// <summary>The subscription to read, on <see cref="TopicName"/>.</summary>
    public string? SubscriptionName { get; init; }

    /// <summary>How many messages one receive asks for. Each is locked from the moment it is
    /// received, and the messages of a batch are handled one after another. Default: 20.</summary>
    public int ReceiveBatchSize { get; init; } = 20;

    /// <summary>How long one receive waits for a message; a receive that gets none ends the run.
    /// Default: five seconds.</summary>
    public TimeSpan MaxWaitTime { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>The most messages one run handles; the rest wait for the next run. Default: 1000.</summary>
    public int MaxMessagesPerRun { get; init; } = 1000;

    /// <summary>A message whose lock runs out sooner than this when its turn comes has its lock
    /// renewed before it is handled, so a batch's last messages get the full lock duration
    /// too. Zero never renews. Default: 30 seconds.</summary>
    public TimeSpan LockRenewalThreshold { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Whether the port reads a queue rather than a topic's subscription.</summary>
    internal bool IsQueue => !string.IsNullOrWhiteSpace(QueueName);

    /// <summary>The queue or the topic: the span's <c>messaging.destination.name</c>.</summary>
    internal string DestinationName => IsQueue ? QueueName! : TopicName!;

    /// <summary>The namespace's host name, from <see cref="FullyQualifiedNamespace"/> or the
    /// connection string's endpoint: the span's <c>server.address</c>.</summary>
    internal string? ServerAddress { get; init; }
}
