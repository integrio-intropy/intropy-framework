using System.Globalization;
using Azure.Messaging.ServiceBus;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Hosting.Sweeps;

namespace Intropy.Framework.Adapters.ServiceBus;

/// <summary>
/// One received Service Bus message, handed to the component inside its own dependency-injection
/// scope: its body is the content, and what Service Bus knows about it is in the context metadata
/// (<see cref="ServiceBusContextKeys"/>).
/// </summary>
public sealed class ServiceBusItem : SweptItem
{
    internal ServiceBusItem(ServiceBusReceivedMessage message, string port, IServiceProvider services)
        : base(IdOf(message), port, services)
    {
        Message = message;
        var metadata = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            [ServiceBusContextKeys.MessageId] = Id,
            [ServiceBusContextKeys.SequenceNumber] = message.SequenceNumber.ToString(CultureInfo.InvariantCulture),
            [ServiceBusContextKeys.EnqueuedTime] = message.EnqueuedTime.ToString("O", CultureInfo.InvariantCulture),
            [ServiceBusContextKeys.DeliveryCount] = message.DeliveryCount.ToString(CultureInfo.InvariantCulture),
            // The sequence number: Service Bus gives every message its own, the same on every
            // delivery, so WithSourceIdempotency drops one published before (a run that crashed
            // between publishing and completing). The message id is the sender's, and need not be
            // unique (a business key on every update, say).
            [SourceContextKeys.IdempotencyKey] =
                string.Create(CultureInfo.InvariantCulture, $"{port}:{message.SequenceNumber}")
        };
        if (!string.IsNullOrEmpty(message.Subject))
            metadata[ServiceBusContextKeys.Subject] = message.Subject;
        if (!string.IsNullOrEmpty(message.CorrelationId))
            metadata[ServiceBusContextKeys.CorrelationId] = message.CorrelationId;
        foreach (var (name, value) in message.ApplicationProperties)
        {
            // A property without a name has no key: it is left out rather than failing a message
            // whose body is fine on every delivery.
            if (value is not null && !string.IsNullOrWhiteSpace(name))
                metadata[ServiceBusContextKeys.Property(name)] = Format(value);
        }

        Metadata = metadata;
    }

    /// <summary>The received message, locked until the sweep completes it or its lock runs out.</summary>
    public ServiceBusReceivedMessage Message { get; }

    /// <summary>The message's id, sequence number, enqueued time, delivery count, subject,
    /// correlation id and application properties (<see cref="ServiceBusContextKeys"/>), and its
    /// idempotency key (<see cref="SourceContextKeys.IdempotencyKey"/>): the port and the sequence
    /// number.</summary>
    public override IReadOnlyDictionary<string, string> Metadata { get; }

    /// <inheritdoc />
    protected override string Kind => "message";

    /// <summary>The message's delivery count: 1 on its first delivery.</summary>
    protected override long? Attempt => Message.DeliveryCount;

    /// <summary>Reads the message's body.</summary>
    /// <param name="ct">Not used: the body was received with the message.</param>
    public override Task<byte[]> ReadAsync(CancellationToken ct = default) =>
        Task.FromResult(Message.Body.ToArray());

    /// <summary>The message's identity: its message id, which a sender may leave out, else its
    /// sequence number (<c>seq:&lt;n&gt;</c>). Both stay the same on every delivery.</summary>
    internal static string IdOf(ServiceBusReceivedMessage message) =>
        string.IsNullOrWhiteSpace(message.MessageId)
            ? string.Create(CultureInfo.InvariantCulture, $"seq:{message.SequenceNumber}")
            : message.MessageId;

    // Times as ISO 8601, like the enqueued time; binary as base64; anything else as invariant text.
    private static string Format(object value) => value switch
    {
        DateTimeOffset time => time.ToString("O", CultureInfo.InvariantCulture),
        DateTime time => time.ToString("O", CultureInfo.InvariantCulture),
        byte[] bytes => Convert.ToBase64String(bytes),
        _ => Convert.ToString(value, CultureInfo.InvariantCulture) ?? ""
    };
}
