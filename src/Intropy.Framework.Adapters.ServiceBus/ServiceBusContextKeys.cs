namespace Intropy.Framework.Adapters.ServiceBus;

/// <summary>
/// Context metadata a Service Bus source sets on each message, next to the source port and the
/// pickup time every source sets. The framework's <c>source_item</c> is the message id too, which the
/// archive names the received copy by, and <c>source_idempotency_key</c> is
/// <c>{port}:{message id}</c>.
/// </summary>
public static class ServiceBusContextKeys
{
    /// <summary>What every key of a Service Bus source starts with.</summary>
    public const string Prefix = "servicebus.";

    /// <summary>The message id, the same on every delivery of the message; <c>seq:&lt;sequence
    /// number&gt;</c> for a message its sender gave none.</summary>
    public const string MessageId = Prefix + "messageId";

    /// <summary>The sequence number Service Bus gave the message: unique and increasing in its
    /// queue or topic.</summary>
    public const string SequenceNumber = Prefix + "sequenceNumber";

    /// <summary>When Service Bus accepted the message, as ISO 8601.</summary>
    public const string EnqueuedTime = Prefix + "enqueuedTime";

    /// <summary>How many times Service Bus has delivered the message, this time included.</summary>
    public const string DeliveryCount = Prefix + "deliveryCount";

    /// <summary>The message's subject (its label), when the sender set one.</summary>
    public const string Subject = Prefix + "subject";

    /// <summary>The message's correlation id, when the sender set one.</summary>
    public const string CorrelationId = Prefix + "correlationId";

    /// <summary>The key of the application property <paramref name="name"/>, spelt as the sender
    /// spelt it: <c>servicebus.properties.&lt;name&gt;</c>.</summary>
    /// <param name="name">The application property's name.</param>
    /// <returns>The context key.</returns>
    public static string Property(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        return $"{Prefix}properties.{name}";
    }
}
