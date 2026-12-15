# Service Bus Source

`Intropy.Framework.Adapters.ServiceBus` reads an Azure Service Bus queue, or a topic's subscription,
as a component's source port. It is the messaging counterpart of a file source port: the component
runs as a job, each run receives the waiting messages in peek-lock, and each message goes through
the component's pipeline as **one item**, exactly like a swept file: into a Transactional
Integration's queue or through an extractor. A message is completed once its item is consumed or a
duplicate; otherwise Service Bus delivers it again.

```bash
dotnet add package Intropy.Framework.Adapters.ServiceBus
```

Only components that read Service Bus reference this package. It is the only package that
references `Azure.Messaging.ServiceBus` and `Azure.Identity`; Core, Blocks, Adapters and Hosting
stay free of them.

Use it to take messages another system publishes on a Service Bus it owns: a subscription (with its
filter) or a queue someone else creates, read by a job that runs to completion on a schedule, with
no Dapr component or subscription for it. Dapr's Service Bus input binding reads a queue, not a
topic's subscription. The component's extractor then publishes each message as a CloudEvent on
the system's own topic, where loaders subscribe as they do to any other.

## Registering the port

```csharp
using Intropy.Framework.Adapters.ServiceBus;

services.AddServiceBusSourcePort("product-availability", configuration);
```

`AddServiceBusSourcePort` reads `Ports:<port>`, registers the source, and declares the port as the
component's single source port (a `ServiceBusSourcePort`), like `AddSourcePort(port, configuration)`
does for a file port. When the port is declared elsewhere (the sources of a component with routes),
register only the source and declare the port as a `ServiceBusSourcePort`:

```csharp
services.AddServiceBusSource("product-availability",
    configuration.GetSection("Ports:product-availability"));
services.AddExtractor(
    sources => sources.Port(new ServiceBusSourcePort("product-availability")),
    routes => routes.On<byte[], byte[]>(["product-availability"], ConfigurePipeline));
```

A port declared by name alone (`sources.Port("product-availability")`) is a file port. Routes,
pipelines and the job are unchanged.

## Configuration

The port's section holds only what differs between environments:

```json
"Ports": {
  "product-availability": {
    "Kind": "ServiceBus",
    "FullyQualifiedNamespace": "contoso.servicebus.windows.net",
    "TopicName": "productavailability",
    "SubscriptionName": "stock-status-extractor"
  }
}
```

| Setting | Meaning |
|---|---|
| `Kind` | `ServiceBus`. |
| `FullyQualifiedNamespace` | The namespace. The source signs in with the `TokenCredential` registered in the container, else `DefaultAzureCredential` (the workload's identity), which needs the **Azure Service Bus Data Receiver** role on the queue or subscription. |
| `ConnectionString` | Instead of the namespace, such as a local emulator's. A secret: never logged; set it through the environment (`Ports__<port>__ConnectionString`). |
| `QueueName` | The queue to read. |
| `TopicName`, `SubscriptionName` | Instead of a queue: the subscription to read, on its topic. |
| `ReceiveBatchSize` | How many messages one receive asks for. Default 20. |
| `MaxWaitTime` | How long one receive waits for a message; a receive that gets none ends the run. Default `00:00:05`. |
| `MaxMessagesPerRun` | The most messages one run handles; the rest wait for the next run. Default 1000. |
| `LockRenewalThreshold` | A message whose lock runs out sooner than this when its turn comes has its lock renewed first. `00:00:00` never renews. Default `00:00:30`. |

Set the namespace or the connection string, and the queue or the topic and subscription: anything
else, an unknown setting, or a value that does not parse fails the component at start-up, naming the
setting and never its value. A blank value is not set, so it keeps its default.

The queue or the subscription, with its filter and its maximum delivery count, is someone else's to
create: the source only receives from it. Declare the port with `PortRef.DefineExternal` in the
system's topology. The topology mints a cursor store for every component that reads an external
port and the host passes it as `Ports__<port>__CursorStore`; the source accepts it and does not use
it, because Service Bus keeps its own place.

## Behaviour

| | |
|---|---|
| Receive | Peek-lock, no prefetch: a batch of up to `ReceiveBatchSize` at a time, until a receive gets nothing or the run reaches `MaxMessagesPerRun` |
| Order | The order Service Bus delivers in, with no guarantee (no sessions): a message delivered again may come after newer ones |
| After `Consumed` or `Duplicate` | The message is completed, and Service Bus removes it |
| After a failure or an interruption | Nothing: the lock runs out, Service Bus delivers the message again, counting the delivery, and dead-letters it at the entity's maximum delivery count |
| A failed message back in the same run | Not handled again: once its lock runs out, a long run may receive it again, but the next run handles it. Receiving it still counts a delivery |
| A business incident | The item is consumed (the incident is delivered), so the message is completed |
| Crash after publishing, before completion | The next run handles the message again, with the same sequence number and so the same idempotency key: `WithSourceIdempotency` drops it |
| Duplicates | Checked by sequence number, which Service Bus gives every message and keeps on every delivery. The message id is the sender's and need not be unique (a business key on every update, say), so it is not used: a sender's resend of the same message has a new sequence number, and the entity's duplicate detection is what drops it |
| Item id | The message id; `seq:<sequence number>` for a message its sender gave none |

A failed message is not abandoned: an abandoned message goes straight back to the entity, and the
same run would receive it again at once, counting a delivery each time, until it is dead-lettered. Nothing raises a business incident for a
dead-lettered message, which has failed technically on every delivery: alert on the entity's
dead-letter count.

### Locks

A message is locked from the moment it is received, and the messages of a batch are handled one
after another, so the last of a batch has the least time left. Before a message is handled, a lock
that runs out within `LockRenewalThreshold` is renewed. A message whose lock is lost, or cannot be
renewed now (Service Bus busy or unreachable), fails its item without being handled: the run counts
it as failed, so it does not end as a clean run, and Service Bus delivers it again. So the limit is one item: handling that outlasts the lock fails the completion, and the
message is delivered again; keep an item's handling well within the entity's lock duration. With a
lock duration of 30 seconds or less, the default threshold renews every message before it is
handled; lower it to save the round trip.

A run stopped by the host leaves the messages it received but did not handle locked until their
locks run out; the next run receives them then.

## Context and payload

The message's context metadata has `source_port`, `source_item` (the message id, which the archive
names the received copy by) and `received_at` (as for files, but no `file_name`),
`source_idempotency_key` (`<port>:<sequence number>`, which `WithSourceIdempotency` reads), and from
the message (`ServiceBusContextKeys`):

| Key | Value |
|---|---|
| `servicebus.messageId` | The message id, or `seq:<sequence number>` |
| `servicebus.sequenceNumber` | Its sequence number |
| `servicebus.enqueuedTime` | When Service Bus accepted it (ISO 8601) |
| `servicebus.deliveryCount` | How many times it has been delivered, this time included |
| `servicebus.subject`, `servicebus.correlationId` | When the sender set them |
| `servicebus.properties.<name>` | Each application property, spelt as the sender spelt it: a time as ISO 8601, binary as base64, anything else as invariant text. A property with a blank name is left out |

The payload is the message's body (`byte[]`), untouched; the component's deserialize step reads it.

`received_at` is when this run picked the message up, so a message delivered again gets a new one,
as a file left for the next run does; `servicebus.enqueuedTime` stays the same.

Each message is its own trace, as a swept file is. Its span has `messaging.system` (`servicebus`),
`messaging.operation.type` (`process`), `messaging.message.id`, `messaging.destination.name`,
`messaging.destination.subscription.name` (for a subscription),
`messaging.servicebus.message.delivery_count` and `server.address` (the namespace); its completion
is settled as a `message`, with its delivery count as `intropy.item.attempt`.

## Testing a component

The port's `ServiceBusReceiver` is registered keyed by the port name. A component's tests register
their own after the source, a class derived from `ServiceBusReceiver` that overrides
`ReceiveMessagesAsync`, `CompleteMessageAsync` and `RenewMessageLockAsync`, and build messages with
`ServiceBusModelFactory.ServiceBusReceivedMessage`:

```csharp
services.AddServiceBusSourcePort("product-availability", configuration);
services.AddKeyedSingleton<ServiceBusReceiver>("product-availability", fakeReceiver);
```

The real `ServiceBusClient` and `ServiceBusReceiver` are only asynchronously disposable: a test that
resolves them disposes its provider with `await using`.

## See also

- [File Adapters](file-adapters.md)
- [SQL Source](sql-source.md)
- [Extractor](../blocks/extractor.md)
