using Azure.Messaging.ServiceBus;

namespace Intropy.Framework.Adapters.ServiceBus.Test;

/// <summary>A queue or subscription in memory, received from in peek-lock: what a component's own
/// tests register, keyed by the port name, in place of the real receiver.</summary>
internal sealed class FakeReceiver : ServiceBusReceiver
{
    private readonly Queue<ServiceBusReceivedMessage> _waiting = new();

    public List<string> Completed { get; } = [];

    public List<string> Renewed { get; } = [];

    /// <summary>The messages whose lock cannot be renewed, and why.</summary>
    public Dictionary<string, ServiceBusFailureReason> RenewFailures { get; } = [];

    /// <summary>How many messages each receive asked for.</summary>
    public List<int> BatchSizes { get; } = [];

    public Exception? CompletionFailure { get; set; }

    public int Waiting => _waiting.Count;

    public FakeReceiver Add(params ServiceBusReceivedMessage[] messages)
    {
        foreach (var message in messages)
            _waiting.Enqueue(message);
        return this;
    }

    public override Task<IReadOnlyList<ServiceBusReceivedMessage>> ReceiveMessagesAsync(int maxMessages,
        TimeSpan? maxWaitTime = null, CancellationToken cancellationToken = default)
    {
        BatchSizes.Add(maxMessages);
        var batch = new List<ServiceBusReceivedMessage>();
        while (batch.Count < maxMessages && _waiting.TryDequeue(out var message))
            batch.Add(message);
        return Task.FromResult<IReadOnlyList<ServiceBusReceivedMessage>>(batch);
    }

    public override Task CompleteMessageAsync(ServiceBusReceivedMessage message,
        CancellationToken cancellationToken = default)
    {
        if (CompletionFailure is { } failure)
            throw failure;
        Completed.Add(message.MessageId);
        return Task.CompletedTask;
    }

    public override Task RenewMessageLockAsync(ServiceBusReceivedMessage message,
        CancellationToken cancellationToken = default)
    {
        if (RenewFailures.TryGetValue(message.MessageId, out var reason))
            throw new ServiceBusException("The lock could not be renewed.", reason);
        Renewed.Add(message.MessageId);
        return Task.CompletedTask;
    }
}
