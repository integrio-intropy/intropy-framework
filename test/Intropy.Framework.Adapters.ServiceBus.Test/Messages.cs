using Azure.Messaging.ServiceBus;

namespace Intropy.Framework.Adapters.ServiceBus.Test;

internal static class Messages
{
    public static readonly DateTimeOffset Now = new(2026, 12, 15, 9, 0, 0, TimeSpan.Zero);

    // Service Bus gives every message of an entity its own sequence number.
    private static long _sequenceNumber = 1000;

    public static ServiceBusReceivedMessage Received(string? id, string body = "[]",
        TimeSpan? lockedFor = null, IDictionary<string, object>? properties = null,
        string? subject = null, string? correlationId = null, int deliveryCount = 1, long? sequenceNumber = null) =>
        ServiceBusModelFactory.ServiceBusReceivedMessage(
            body: BinaryData.FromString(body),
            messageId: id,
            subject: subject,
            correlationId: correlationId,
            properties: properties,
            sequenceNumber: sequenceNumber ?? Interlocked.Increment(ref _sequenceNumber),
            deliveryCount: deliveryCount,
            enqueuedTime: Now.AddMinutes(-1),
            lockedUntil: Now + (lockedFor ?? TimeSpan.FromMinutes(1)));
}
