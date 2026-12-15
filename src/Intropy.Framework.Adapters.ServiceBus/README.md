# Intropy.Framework.Adapters.ServiceBus

An Azure Service Bus source port for the [Intropy.Framework](https://github.com/integrio-intropy/intropy-framework)
pipeline framework: each run of a job receives a queue's or a subscription's messages in peek-lock,
hands each to the component's pipeline as one item, and completes it once handled.

## Install

```bash
dotnet add package Intropy.Framework.Adapters.ServiceBus
```

## Usage

```csharp
using Intropy.Framework.Adapters.ServiceBus;

services.AddServiceBusSourcePort("orders", configuration);
```

```json
"Ports": { "orders": {
  "Kind": "ServiceBus",
  "FullyQualifiedNamespace": "contoso.servicebus.windows.net",
  "TopicName": "orders",
  "SubscriptionName": "orders-extractor"
}}
```

The source signs in with the workload's identity (`DefaultAzureCredential`), which needs the Azure
Service Bus Data Receiver role; a local emulator uses `ConnectionString` instead, set through the
environment. Read a queue with `QueueName`.

See [Service Bus Source](https://github.com/integrio-intropy/intropy-framework/blob/main/docs/adapters/servicebus-source.md)
for locks, redelivery, context metadata and configuration.

## License

MIT. See the [repository](https://github.com/integrio-intropy/intropy-framework) for source and documentation.
