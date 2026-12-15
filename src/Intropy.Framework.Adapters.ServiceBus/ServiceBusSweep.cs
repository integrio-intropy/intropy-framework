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
/// message id.
/// </para>
/// <para>
/// A message is locked from the moment it is received, and the messages of a batch are handled one
/// after another: before one is handled, a lock that runs out within
/// <see cref="ServiceBusSourceOptions.LockRenewalThreshold"/> is renewed. A message whose lock is
/// lost, or cannot be renewed now, is skipped: Service Bus delivers it again. Handling that outlasts the lock still
/// fails the completion, and the message is delivered again.
/// </para>
/// <para>Every other rule is the framework's (<see cref="SourceSweep{TEntry, TItem}"/>).</para>
/// </remarks>
internal sealed partial class ServiceBusSweep(SourceSweepContext context, string port)
    : SourceSweep<ServiceBusReceivedMessage, ServiceBusItem>(context, port)
{
    private readonly ILogger _logger = context.LoggerFactory.CreateLogger<ServiceBusSweep>();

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
                if (await LockHeldAsync(receiver, message, options, ct))
                    yield return message;
            }
        }
    }

    /// <inheritdoc />
    protected override string IdOf(ServiceBusReceivedMessage entry) => ServiceBusItem.IdOf(entry);

    /// <inheritdoc />
    protected override ServiceBusItem CreateItem(ServiceBusReceivedMessage entry, IServiceProvider scope) =>
        new(entry, Port, scope);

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

    // Renews a lock that runs out before the message can be handled; false when it is already lost.
    private async Task<bool> LockHeldAsync(ServiceBusReceiver receiver, ServiceBusReceivedMessage message,
        ServiceBusSourceOptions options, CancellationToken ct)
    {
        if (options.LockRenewalThreshold <= TimeSpan.Zero
            || message.LockedUntil - Time.GetUtcNow() >= options.LockRenewalThreshold)
            return true;
        try
        {
            await receiver.RenewMessageLockAsync(message, ct);
            return true;
        }
        catch (ServiceBusException e)
        {
            // Lost, or not renewable now (Service Bus busy or unreachable): either way the message
            // is not handled with a lock that may run out, and Service Bus delivers it again.
            LogLockNotRenewed(_logger, e, ServiceBusItem.IdOf(message), Port, Context.ComponentName, e.Reason);
            return false;
        }
    }

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "The lock on message {MessageId} from {SourcePort} of {Component} could not be renewed ({Reason}); it is skipped, and Service Bus delivers it again")]
    private static partial void LogLockNotRenewed(ILogger logger, Exception exception, string messageId, string sourcePort,
        string component, ServiceBusFailureReason reason);
}
