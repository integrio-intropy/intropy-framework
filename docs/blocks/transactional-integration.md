# Transactional Integration

> A two-pipeline system that reads source items, publishes them to Dapr pub/sub, and processes them through a send pipeline.

## How it works

```mermaid
graph LR
    subgraph Receive side
        SW[Sweep: list + read] --> E[Enqueue]
        E --> C[Delete / archive]
    end

    E -->|Dapr pub/sub| D[(Topic)]

    subgraph Send Pipeline
        D --> DS[Deserialize]
        DS --> EX[Extract]
        EX --> IC[Idempotency Check]
        IC --> V[Validate]
        V --> T[Transform]
        T --> S[Serialize]
        S --> SD[Send]
        SD --> IR[Idempotency Record]
    end
```

The Transactional Integration (TI) follows a classic reliable messaging pattern: receive a message from the source, publish it to an internal queue, then process it from that queue. The queue acts as a safety net — if processing fails, the message stays on the queue and can be retried without having to re-fetch it from the source system.

This matters because source systems are often unreliable or have side effects on read (e.g., SFTP servers where you delete the file after reading, APIs with pagination cursors that expire). By immediately enqueuing the raw data and completing the source transaction (deleting the file, acknowledging the read), you decouple the reliability of receiving from the reliability of processing. The source is only touched once, and all retries happen against the internal queue.

In practice, this means the TI has two pipelines connected by Dapr pub/sub:

- The **receive side** is owned by the framework: it sweeps the source, publishes each file to a Dapr topic, then cleans up the source (e.g., deletes the file).
- The **send pipeline** subscribes to the topic and processes each message through deserialization, validation, transformation, serialization, and sending to the destination.

If the send pipeline fails for a message, the message remains on the topic for automatic retry. The source system is not involved in retries.

That covers a business failure too. The send step is a `BusinessStep`, so an unreachable destination
raises an incident a process owner can act on — and because business failures are retriable unless
the step says otherwise, the message is still on the topic when the destination comes back. A step
that returns `Failure(incident, Retriable: false)` says the destination rejected the *data*, which
no retry changes, and that message is acknowledged once its incident is routed. See
[Result Types](../concepts/result-types.md).

## Lifecycle

The integration has two halves with different lifetimes:

- **The send side** serves the Dapr app callback for as long as the host runs: the sidecar pushes
  the integration's queue to it, and each message goes through the send pipeline.
- **The job** does the receive side. Each run probes the internal queue, then sweeps the source
  (`FileSweep`): each file is read, published through the receive pipeline, and only then deleted
  or archived.

The deployment decides how the job runs, with `INTROPY_JOB_MODE` (see
[Run modes](https://github.com/integrio-intropy/intropy-framework/blob/main/src/Intropy.Framework.Hosting/README.md#run-modes) in the Hosting README):

- **Run once** (`once`, the default, as a Kubernetes CronJob): the host starts the send side, waits
  for the Dapr sidecar, runs the job once, then drains the send side — it consumes until the queue
  has been idle for `IdleTimeout` and gives messages in flight `PostIdleGracePeriod` — and shuts the
  sidecar down.
- **Run on triggers** (`triggered`, as a Kubernetes Deployment): the send side consumes all the
  time, and each event of the job's input binding (by default `{component}-trigger`) runs the job.
  The same callback serves the queue and the trigger.

```csharp
// Starts the host, runs the component, then stops and disposes the host (flushing telemetry).
return await app.RunComponentAsync(ct); // run once: 0 completed or cancelled; 1 the run failed; 2 sidecar or internal queue unavailable, or the host failed to start
```

!!! danger "Migrating: the send side and the run summary"
    The send side no longer runs inside the job: it lives as long as the host, and a run-once
    process drains it after the run. A run's summary counts source files only, and a file or
    message that failed no longer fails the run (exit 0): alert on `intropy.sweep.items` and
    `messaging.client.consumed.messages` instead. The job span no longer carries
    `intropy.messages.processed`, `.failed` and `.skipped`. `RunToCompletionAsync` is replaced by
    `RunComponentAsync`.

## Configuration

`TransactionalIntegrationOptions` controls the lifecycle behavior:

The swept port is registered on its own, with its file adapter configured under `Ports:<port>`:

```csharp
builder.Services.AddSourcePort("order-source", builder.Configuration); // optional third argument: FileCompletion.Archive("archive")
```

```csharp
builder.Services.AddTransactionalIntegration(opts =>
{
    opts.DaprPubSubName = "orders-bus";      // default: INTROPY_PUBSUB_NAME
    opts.DaprTopicName = "orders";           // default: INTROPY_TOPIC_NAME
    opts.IdleTimeout = TimeSpan.FromSeconds(5);      // default: 5 seconds
    opts.PostIdleGracePeriod = TimeSpan.FromSeconds(45); // default: 45 seconds
    opts.MaxMessageProcessingTime = TimeSpan.FromSeconds(40); // default: 40 seconds
}, job =>
{
    job.JobName = "order-processor";         // default: the component name (the trace activity name)
    job.SidecarTimeout = TimeSpan.FromSeconds(60);   // default: 60 seconds, or INTROPY_JOB_SIDECAR_TIMEOUT_SECONDS
});
```

| Option | Description |
|--------|-------------|
| `DaprPubSubName` | Name of the Dapr pub/sub component |
| `DaprTopicName` | Topic to publish/subscribe to |
| `IdleTimeout` | Run once: how long the queue must be idle after the run before the send side stops. Does not apply when the job runs on triggers |
| `PostIdleGracePeriod` | How long messages in flight get to finish when the send side stops |
| `MaxMessageProcessingTime` | Maximum time a single message can take before timeout |

The optional second delegate configures the shared `JobOptions`: `JobName`, `TriggerBinding`, `SidecarTimeout`, and `SidecarShutdownTimeout`.

Pipelines use the base `Context` by default. To use your own context type in both pipelines, pass a
`ContextFactory<TCtx>`, the same factory shape extractors use:

```csharp
builder.Services.AddTransactionalIntegration<OrderContext>(
    (metadata, isRetry) => new OrderContext(metadata, isRetry),
    opts => { /* as above */ });
```

The factory is called once per source file (metadata holds `file_name`, `source_item`, `source_port` and `received_at`) and once per message
(metadata holds what the receive side propagated, plus the message id; `isRetry` is set on
redelivery). Register `ISendPipeline<OrderContext>`; the receive side is registered for you.

## Receive side

The receive side needs no component code. The lifecycle sweeps the source with `FileSweep` (from
`Intropy.Framework.Adapters`): it lists the keyed `IFileAdapter`, reads each file into a
`SourceItem` (`Id` plus raw `byte[]` data), runs the receive pipeline in the file's own scope, and
completes the file only after the pipeline succeeded. A file that cannot be read or published stays
for the next run; it is counted as failed but does not fail the run. Each file gets a fresh `Context` with the file name in
its metadata under `SourceContextKeys.FileName` (`"file_name"`), the port it was swept from under
`SourceContextKeys.SourcePort` (`"source_port"`), and when the sweep picked it up under
`SourceContextKeys.ReceivedAt` (`"received_at"`, a UTC ISO 8601 round-trip timestamp, stamped
before the file is read). The item's identity in its source is also under
`SourceContextKeys.SourceItem` (`"source_item"`), set for every kind of source: for a file, its name.
All of them travel with the message, so send-side steps can read them.
Because a redelivery restores the metadata the file was published with, `received_at` is the same
on every delivery of a message — unlike the time at send. It is not carried across a re-sweep: a
file that failed before reaching the queue stays in the source and is stamped afresh next run. The framework also records the port as a CloudEvent extension of its own
(`intropysourceport`), set from the sweep rather than from the metadata.
[Send routes](#several-source-ports-and-send-routes) match on it, so a step that changes the
metadata cannot misroute a file.

`AddTransactionalIntegration` registers the receive pipeline. Its one step is a
`DaprTopicEnqueuer<TCtx>`, which publishes each item to `DaprPubSubName` / `DaprTopicName` as a
structured CloudEvent (`application/cloudevents+json`). The envelope carries `Context.Metadata` and
the current W3C trace parent, so the send pipeline's context and trace continue from the file.

Both are registered only when absent:

```csharp
// Replace the publisher, e.g. with the testing fake:
services.AddSingleton<EnqueueStep<Context>>(new FakeEnqueueStep<Context>(frameworkOptions));

// Or replace the whole receive pipeline:
services.AddReceivePipeline<Context>("order-receive",
    (pipelineBuilder, sp) => pipelineBuilder.WithEnqueuer(sp.GetRequiredService<EnqueueStep<Context>>()));
```

## Send pipeline

The send pipeline has six required steps plus optional extractors. See [Getting Started](../getting-started.md) for a complete example.

Pipeline flow: `ReadOnlyMemory<byte>` → Deserialize → Extract(s) → Idempotency Check → Validate → Transform → Serialize → Send → Idempotency Record → Business Incident Route

### Registration

```csharp
builder.Services.AddSendPipeline<Order, Invoice, Context>("order-send",
    (pipelineBuilder, sp) => pipelineBuilder
        .WithDeserializer(new OrderDeserializer())
        .WithExtractor(new EnrichWithCustomerData())  // optional, can call multiple times
        .WithValidator(new OrderValidator())
        .WithIdempotency(
            sp.GetRequiredService<IIdempotencyServiceClient>(),
            order => order.OrderId,
            order => order.CreatedAt)
        .WithTransformer(new OrderToInvoiceTransformer())
        .WithSerializer(new InvoiceSerializer())
        .WithSender(new InvoiceApiSender())
        .WithBusinessIncidents(
            sp.GetRequiredService<IBusinessIncidentServiceClient>(),
            ctx => ctx.Metadata["message_id"]));
```

An extract step's failures are business incidents. For a lookup against a service the system runs
itself, such as an internal API or a state store, derive from `TechnicalExtractStep` instead: a
failure is then a `TechnicalFailure`, the message remains on the topic for retry and is
dead-lettered at the broker's delivery limit, and no business incident is routed. Both kinds can be
added with `WithExtractor` and run in the order they are added. See
[Loader: TechnicalExtractStep](loader.md#technicalextractstep-optional) for an example.

## Claim check

Brokers cap message size — Azure Service Bus Standard at 256 KB, for example — and a source file
larger than that cap cannot ride inside its message. With a *claim store* registered, the receive
side writes an oversized payload to the store and publishes a pointer to it instead (the CloudEvents
standard `dataref` attribute); the send side fetches the payload back before the send pipeline runs.
No send pipeline sees the mechanism: its input is the payload either way.

The store is registered on its own, with its adapter configured under `ClaimStore` — the same
settings a port takes (`Kind`, `DaprBindingName`, `BasePath`), validated the same way:

```csharp
builder.Services.AddClaimStore(builder.Configuration);
builder.Services.AddTransactionalIntegration(opts =>
{
    opts.ClaimCheckMode = ClaimCheckMode.Auto;   // default
    opts.ClaimCheckThresholdBytes = 230_000;     // required in Auto
});
```

The two calls stay separate on purpose, including in the configuration-bound overload. Which store a
component writes to is a deployment decision, as a port's adapter is, and registering a store is what
makes claim-checking possible at all; the mode only decides whether the component uses it.

| Option | Description |
|--------|-------------|
| `ClaimCheckMode` | `Auto` claim-checks above the threshold, `Always` claim-checks everything, `Never` claim-checks nothing |
| `ClaimCheckThresholdBytes` | The largest encoded message published inline. Required in `Auto`, ignored otherwise |

Without a claim store registered every payload rides inline whatever the mode, and a message that
arrives carrying a pointer fails with a technical error naming the missing store.

Set the threshold 1–2 KB below the broker's limit rather than at it. The measurement is taken before
the trace context is attached, and Dapr adds attributes of its own (`topic`, `pubsubname`, `traceid`)
when it forwards the event, so the message the broker is handed is always somewhat larger than what
the threshold was compared against.

The claim key is `{component}/{yyyy}/{MM}/{dd}/{messageId}`, so both the component name and the
message id must be one or more letters, digits, `.`, `-` or `_` — and neither `.` nor `..`. The
framework mints the message id itself, so only the component name is yours to get right; a claim
check refuses either by name, on the first item rather than on the first oversized one. The same
constraint applies to the [Extractor](extractor.md#claim-check), where the id comes from the
serialize step and so is also yours.

A payload is written before its pointer is published, so a crash can orphan a payload but never
leave a pointer to one that was never written.

### How large a payload can get

The claim check covers payloads between the broker's limit and about 4 MB. The Dapr sidecar caps
request size at 4 MB by default, and that cap applies both to reading the source file and to writing
the claim through its binding, so it — not the broker — is the real ceiling. Raise it with the
`dapr.io/max-body-size` annotation if the integration carries files larger than that.

### Retention

The framework never deletes a claimed payload. Keys are partitioned by date
(`{component}/{yyyy}/{MM}/{dd}/{messageId}`) so a storage lifecycle policy can expire them, and
configuring that policy is the platform's job.

Give it a retention longer than the dead-letter retention plus any window in which a dead-lettered
message might be resubmitted. A payload expired while its message is still resubmittable makes that
message fail with `FileNotFoundException` on every redelivery, with no way to recover it.

### Rolling out and back

Roll out in this order: deploy the store and the consumers that can resolve pointers first, then
enable writing. A publisher that claim-checks before its consumers can resolve produces messages that
fail until the consumers catch up.

Roll back in the reverse order, which is why `Never` is a mode rather than an absence of a store:

1. Set `ClaimCheckMode` to `Never`. New payloads stay inline immediately.
2. Leave the store registered until the queue has drained every pointer already on it. The send side
   resolves a pointer whenever a message carries one, whatever the mode.
3. Remove the store.

Removing the store first fails the messages still carrying pointers; they redeliver, dead-letter, and
their payloads are stranded.

## Archive

With an archive store registered (`AddArchiveStore`), the send side copies the dequeued message to
the archive before an incident on it is routed, and names the copy on the incident (`dataref`). In
`OnReceipt` mode every message is archived as the send pipeline starts. The receive side archives
nothing: the send side receives exactly the bytes it enqueued. Only send routes archive; a send
pipeline the caller registers with `AddSendPipeline` is built outside the framework's reach. See
[Archive](../concepts/archive.md).

## Several source ports and send routes

One integration can sweep several source ports and send each port's files through the send
pipeline for its data: for example orders and invoices from the same partner, delivered to
different folders. Each port carries one kind of data, in one format. Declare the ports as
**sources** and the send pipelines as **routes**:

```csharp
builder.Services.AddTransactionalIntegration(
    new TransactionalIntegrationDefinition<Context>(),
    sources => sources
        .Port("orders-in")
        .Port("invoices-in", FileCompletion.Archive("processed")),
    routes => routes
        .On<OrderFile, Order>(["orders-in"], (send, sp) => send
            .WithDeserializer(new OrderDeserializer())
            /* validator, transformer, serializer, sender as for any send pipeline */)
        .On<InvoiceFile, Invoice>(["invoices-in"], (send, sp) => send
            .WithDeserializer(new InvoiceDeserializer())
            /* ... */));
```

The definition holds what belongs to the whole integration: the pub/sub and topic, the context
factory, the options and the runner settings. Leave its `SourcePort` and `Completion` unset; the
sources declare them. Each port's file adapter is registered keyed by the port name, as for a
single port (for example `services.AddFileAdapter("orders-in", configuration.GetSection("Ports:orders-in"))`).
Don't call `AddSourcePort` or register an `ISendPipeline`: the sources and routes declare both.
`Port(name, completion)` declares a file port; a source of another kind is declared with `Port(sourcePort)`, and
routes match on its port name the same way. A
configuration-bound overload, `AddTransactionalIntegration(configuration, factory, sources, routes)`,
binds the definition's values the same way as for a single port.

Each route's send pipeline is typed on its own data (`On<TInput, TOutput>`) and configured exactly
like `AddSendPipeline`'s; only the context type is shared by the whole integration.

### How a file finds its route

A route names the ports whose files it handles: `["orders-in"]`, or several ports that carry the
same data, `["orders-se", "orders-no"]`. Ports match exactly, and each port is handled by exactly
one route. When every port carries the same data, declare one route for all of them with
`OnAny`:

```csharp
sources => sources.Port("orders-se").Port("orders-no"),
routes => routes.OnAny<OrderFile, Order>((send, sp) => send /* ... */)
```

An integration has either one `OnAny` route or routes by port, not both.

### What is checked at startup

Registration fails if:

- no source or no route is declared;
- a route names a port that is not declared as a source;
- a declared port is handled by no route, or by more than one;
- an `OnAny` route is combined with routes by port;
- the definition sets `SourcePort` or `Completion`, or a source port is already registered.

Every route's send pipeline is built once at startup, so a route that cannot be composed fails the
run before any file is touched, naming the route. The receive pipeline is built once there too, so a
configuration it cannot be built from — a claim store registered in `Auto` with no
`ClaimCheckThresholdBytes`, say — is reported at the same point, before the sidecar is waited for and
the internal queue is probed.

Because every port has a route, every swept file reaches a send pipeline. A message that reaches
the send side from a port no route handles, because the routes changed while it was queued, is left
for redelivery and counted as failed. It is never acknowledged silently.

### Sweeping and failures

The ports are swept one after another, in the order they are declared, within one run. If listing
or sweeping one port fails, the other ports are still swept. The run then fails, and the error names
every port that failed. Each port's spans and `intropy.sweep.items` metrics carry its name in
`intropy.source.port`.

### Idempotency

Idempotency is configured per route, in its send pipeline. Records are scoped by component, so when
two routes can produce the same id for different things (order `123` and invoice `123`), include
the port or the kind of data in the id. `WithIdempotency` passes the context, which holds the port:

```csharp
.WithIdempotency(sp.GetRequiredService<IIdempotencyServiceClient>(),
    (invoice, ctx) => $"{ctx.Metadata[SourceContextKeys.SourcePort]}:{invoice.Number}",
    (invoice, ctx) => invoice.IssuedAt)
```

Leave the port out when several ports deliver copies of the same feed and a record should be
processed once, whichever port it arrived on.

The date is the third argument. Take it from the payload when the document carries a meaningful
one, as above. When it does not — or when the field's meaning in the source system is unclear —
use the receive side's `received_at` instead of the current time, which would differ on every
retry and redelivery of the same file:

```csharp
    (_, ctx) => DateTimeOffset.Parse(ctx.Metadata[SourceContextKeys.ReceivedAt],
        CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind)
```

### One integration or several?

One integration with several ports runs on one schedule, in one process, and each run reports one
outcome. That suits data that belongs to one business flow. Use separate integrations when the sources
need their own schedules, scale independently, or have different owners.

If you move a running single-port integration to sources and routes, drain its queue first.
Messages enqueued by older framework versions don't carry the port extension, so no
route matches them and they end up in the dead-letter queue.

## Context propagation

The TI automatically propagates `Context.Metadata` and W3C trace context through Dapr CloudEvent extensions. When the send pipeline receives a message, the metadata and trace parent from the receive pipeline are restored automatically. The receive side publishes under a `send {topic}` producer span, and the send side processes each message under a `process {topic}` consumer span that continues it, so one file is one trace from the source to the send pipeline. Each consumer span is also linked to the span of the run that consumed it. Any metadata you set in the receive pipeline (like file names or batch IDs) is available in the send pipeline.

## Related

- [Getting Started](../getting-started.md) — complete working example
- [Builders API Reference](../core/builders.md) — exact builder method signatures
- [File Adapters](../adapters/file-adapters.md) — SFTP, SMB, local, and Azure Blob Storage adapters
