using System.Runtime.CompilerServices;
using Azure.Messaging.ServiceBus;
using Intropy.Framework.Hosting.Sweeps;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Adapters.ServiceBus;

/// <summary>
/// One run's sweep of a Service Bus queue or subscription: receives messages in peek-lock mode, a
/// batch at a time, until the entity is empty or the run has handled
/// <see cref="ServiceBusSourceOptions.MaxMessagesPerRun"/>, and completes each message once its item
/// is consumed or a duplicate.
/// </summary>
/// <remarks>
/// <para>
/// A message whose item fails or is interrupted is not completed, nor abandoned: its lock runs out,
/// Service Bus delivers it again (counting the delivery) and dead-letters it at the entity's maximum
/// delivery count. Abandoning it would hand it straight back to the same run. A crash after the
/// pipeline published but before completion handles the message again on the next run, with the same
/// sequence number.
/// </para>
/// <para>
/// A message is locked from the moment it is received, and the messages of a batch are handled one
/// after another: before one is handled, a lock that runs out within
/// <see cref="ServiceBusSourceOptions.LockRenewalThreshold"/> is renewed. A message whose lock is
/// lost, or cannot be renewed now, fails its item without being handled, so the run counts it as
/// failed, and Service Bus delivers it again. Handling that outlasts the lock still fails the
/// completion, and the message is delivered again.
/// </para>
/// <para>
/// A message that failed in this run and comes back to it once its lock has run out (a long run) is
/// not handled again: the next run handles it. Receiving it still counts a delivery.
/// </para>
/// <para>Every other rule is the framework's (<see cref="SourceSweep{TEntry, TItem}"/>).</para>
/// </remarks>
internal sealed partial class ServiceBusSweep(SourceSweepContext context, string port)
    : SourceSweep<ServiceBusReceivedMessage, ServiceBusItem>(context, port)
{
    private readonly ILogger _logger = context.LoggerFactory.CreateLogger<ServiceBusSweep>();

    // By sequence number, unique in the entity and the same on every delivery: the messages whose
    // lock could not be renewed, which fail their item, and the messages that failed in this run.
    private readonly Dictionary<long, ServiceBusException> _lockFailures = [];
    private readonly HashSet<long> _failed = [];

    private ServiceBusReceiver Receiver => Context.Services.GetRequiredKeyedService<ServiceBusReceiver>(Port);

    private ServiceBusSourceOptions Options => Context.Services.GetRequiredKeyedService<ServiceBusSourceOptions>(Port);

    private TimeProvider Time => Context.Services.GetService<TimeProvider>() ?? TimeProvider.System;

    /// <summary>Checks that the port's Service Bus source is registered.</summary>
    /// <param name="ct">The host's cancellation token.</param>
    /// <exception cref="InvalidOperationException">No Service Bus source is registered for the port.</exception>
    public override Task ValidateAsync(CancellationToken ct)
    {
        if (Context.Services.GetKeyedService<ServiceBusSourceOptions>(Port) is null)
            throw new InvalidOperationException(
                $"Component '{Context.ComponentName}': no Service Bus source is registered for the source port " +
                $"'{Port}'. Register it with AddServiceBusSource(\"{Port}\", ...), or AddServiceBusSourcePort, " +
                "which also declares the port.");
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    protected override async IAsyncEnumerable<ServiceBusReceivedMessage> ListAsync(
        [EnumeratorCancellation] CancellationToken ct)
    {
        var options = Options;
        var receiver = Receiver;
        for (var received = 0; received < options.MaxMessagesPerRun;)
        {
            var batch = await receiver.ReceiveMessagesAsync(
                Math.Min(options.ReceiveBatchSize, options.MaxMessagesPerRun - received), options.MaxWaitTime, ct);
            if (batch.Count == 0)
                yield break;

            foreach (var message in batch)
            {
                received++;
                if (_failed.Contains(message.SequenceNumber))
                {
                    LogFailedMessageReturned(_logger, ServiceBusItem.IdOf(message), Port, Context.ComponentName);
                    continue;
                }

                if (await LockFailureAsync(receiver, message, options, ct) is { } failure)
                    _lockFailures[message.SequenceNumber] = failure;
                yield return message;
            }
        }
    }

    /// <inheritdoc />
    protected override string IdOf(ServiceBusReceivedMessage entry) => ServiceBusItem.IdOf(entry);

    /// <inheritdoc />
    /// <remarks>A message whose lock could not be renewed fails here, before it is handled.</remarks>
    protected override ServiceBusItem CreateItem(ServiceBusReceivedMessage entry, IServiceProvider scope)
    {
        if (_lockFailures.Remove(entry.SequenceNumber, out var failure))
            throw new InvalidOperationException(
                $"The lock on message {ServiceBusItem.IdOf(entry)} from source port '{Port}' could not be renewed " +
                $"({failure.Reason}), so it is not handled; Service Bus delivers it again.", failure);
        return new ServiceBusItem(entry, Port, scope);
    }

    /// <summary>Remembers a message that failed, so this run does not handle it again.</summary>
    protected override void OnItemSwept(ServiceBusReceivedMessage entry, SweepOutcome outcome)
    {
        _lockFailures.Remove(entry.SequenceNumber);
        if (outcome is SweepOutcome.Failed)
            _failed.Add(entry.SequenceNumber);
    }

    /// <summary>Completes the message, so Service Bus removes it from the entity. Not cancellable: the
    /// item is handled, and a message left locked is delivered again.</summary>
    protected override Task CompleteAsync(ServiceBusItem item, SweepOutcome outcome) =>
        Receiver.CompleteMessageAsync(item.Message, CancellationToken.None);

    /// <summary>The message's id, delivery count and entity, and the namespace, as the span's
    /// <c>messaging.*</c> and <c>server.address</c> tags, and its id as the logging scope's
    /// <c>MessageId</c>.</summary>
    protected override SweepItemTelemetry TelemetryOf(ServiceBusReceivedMessage entry)
    {
        var options = Options;
        var id = ServiceBusItem.IdOf(entry);
        var tags = new Dictionary<string, object?>
        {
            ["messaging.system"] = "servicebus",
            ["messaging.operation.type"] = "process",
            ["messaging.message.id"] = id,
            ["messaging.destination.name"] = options.DestinationName,
            ["messaging.servicebus.message.delivery_count"] = entry.DeliveryCount,
            ["server.address"] = options.ServerAddress
        };
        if (!options.IsQueue)
            tags["messaging.destination.subscription.name"] = options.SubscriptionName;
        return new SweepItemTelemetry
        {
            SpanTags = tags,
            LogScope = new Dictionary<string, object> { ["MessageId"] = id }
        };
    }

    // Renews a lock that runs out before the message can be handled; the failure when it cannot be.
    private async Task<ServiceBusException?> LockFailureAsync(ServiceBusReceiver receiver,
        ServiceBusReceivedMessage message, ServiceBusSourceOptions options, CancellationToken ct)
    {
        if (options.LockRenewalThreshold <= TimeSpan.Zero
            || message.LockedUntil - Time.GetUtcNow() >= options.LockRenewalThreshold)
            return null;
        try
        {
            await receiver.RenewMessageLockAsync(message, ct);
            return null;
        }
        catch (ServiceBusException e)
        {
            // Lost, or not renewable now (Service Bus busy or unreachable): either way the message
            // is not handled with a lock that may run out. Its item fails, so the run says so.
            return e;
        }
    }

    [LoggerMessage(Level = LogLevel.Information,
        Message = "Message {MessageId} from {SourcePort} of {Component} failed earlier in this run and was received again; it is left for the next run")]
    private static partial void LogFailedMessageReturned(ILogger logger, string messageId, string sourcePort,
        string component);
}
