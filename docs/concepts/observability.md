# Observability

> Every step and pipeline gets automatic OpenTelemetry tracing with result classification.

## How it works

```mermaid
graph TD
    P["Pipeline.MyPipeline"] --> S1["Step.Deserialize"]
    P --> S2["Step.Validate"]
    P --> S3["Step.Transform"]
    P --> F["Finalizer.RouteBusinessIncidents"]
```

The framework creates OpenTelemetry `Activity` spans at two levels: one for the entire pipeline and one for each individual step. Spans are created automatically — you don't need to add any tracing code to your step implementations.

## Pipeline-level tracing

Wrap any pipeline with `PipelineTracing.ExecuteWithTracing` to create a parent span:

```csharp
var (result, context) = await PipelineTracing.ExecuteWithTracing(
    pipeline: () => Pipeline.Start(input, ctx)
        .AddStep(step1)
        .AddStep(step2)
        .AddFinalizer(finalizer),
    pipelineName: "order-pipeline",
    logger: logger);
```

The pipeline span:

- Name: `Pipeline.{pipelineName}`
- Tag: `pipeline.name` = the pipeline name
- Status: `Ok` on success/cancelled/business failure, `Error` on technical failure
- Logs technical failures via the provided `ILogger`

The Block pipelines (`SendPipeline`, `ReceivePipeline`, `Extractor`) use `ExecuteWithTracing` internally — you get pipeline-level tracing automatically.

### Detached traces

By default, the pipeline span is a child of the current activity. Set `detachTrace: true` to create a new root span linked to the parent instead:

```csharp
var (result, context) = await PipelineTracing.ExecuteWithTracing(
    pipeline: () => myPipeline(),
    pipelineName: "order-pipeline",
    logger: logger,
    detachTrace: true);
```

This is useful when you want a separate trace for each pipeline execution while preserving the causal link to the parent.

### Driving a pipeline span yourself

`ExecuteWithTracing` starts and ends its span within one call. A pipeline whose run pauses between
steps — the Bulk Loader stops every message's chain at each batch step and resumes it afterwards —
needs the span to stay open across the pause. For that, `PipelineTracing` exposes the same parts
separately:

- `StartPipelineActivity(pipelineName, parent)` starts the `Pipeline.{pipelineName}` span, under
  `parent` when one is given and under the current activity otherwise. The caller disposes it.
- `Complete(activity, result, logger)` records the result exactly as `ExecuteWithTracing` does.
- `Fail(activity, exception, pipelineName, logger)` records an exception that escaped the pipeline.

Run each part of the chain with the span as `Activity.Current`, so its step spans land under it.
`StepTracing.SetResult(activity, result)` tags a span the way a step's own span is tagged, for a
step that runs outside a `Step` but should read like one.

## Step-level tracing

Every step creates its own `Activity` span inside `ExecuteAsyncInternal`, which wraps your `ExecuteAsync` method. This happens automatically for all step types.

### Step spans

- Name: `Step.{StepName}`
- Tags:
    - `step.name` = the step's `StepName` property
    - `step.result` = one of `success`, `cancelled`, `business_failure`, `technical_failure`
    - `step.business_failure_message` = description (on business failure)
    - `step.technical_failure_message` = description (on technical failure)
    - `step.cancel_reason` = why the step cancelled the item (on `cancelled`, when the step gave a reason)
- Status: `Ok` for all results except `technical_failure`, which sets `Error`

### Finalizer spans

- Name: `Finalizer.{FinalizerName}`
- Tags:
    - `finalizer.name` = the finalizer's `FinalizerName` property
    - `finalizer.triggers` = the configured trigger flags (e.g., `OnSuccess, OnBusinessFailure`)
    - `finalizer.output_result` = the result type after finalizer execution
- Status: same as step spans

## Exception handling and tracing

When an uncaught exception occurs in a step:

1. The span status is set to `Error`
2. The exception is added to the span via `AddException`
3. The exception is converted to the appropriate failure type:
    - `Step` and `TechnicalStep`: becomes `TechnicalFailure`
    - `BusinessStep`: becomes `BusinessIncident`

This means you can find failed steps in your tracing backend by filtering on `status = Error` or by looking at the `step.result` tag.

## Activity sources

The framework uses a separate `ActivitySource` for each package, versioned with the package:

| ActivitySource | Spans |
|----------------|-------|
| `Intropy.Framework.Core` | Pipelines and steps |
| `Intropy.Framework.Blocks` | Block-level operations |
| `Intropy.Framework.Adapters` | File adapter operations, named `{operation} {binding}` (see [File Adapters](../adapters/file-adapters.md#tracing)) |
| `Intropy.Framework.Hosting` | Run-to-completion jobs, one trace per swept file, and consumed messages |

### Collecting the telemetry

Configure OpenTelemetry in the component with
[Intropy.Telemetry](https://github.com/integrio-intropy/intropy-telemetry): `Intropy.Telemetry.ConsoleApp`
for a run-to-completion job, `Intropy.Telemetry.AspNetCore` for a component that serves HTTP. It
already listens to `Intropy.*`, which covers every framework source, in both its `Open` and `Strict`
modes. It does not subscribe to any meters, so add the framework's:

```csharp
builder.Services.AddIntropyFramework(o =>
{
    o.ComponentName = "order-processor";
    o.ServiceNamespace = "integrio";
});

builder.Services.AddOpenTelemetry(config => // Intropy.Telemetry.ConsoleApp
{
    config.ServiceName = "order-processor"; // the component name
    config.ServiceNamespace = "integrio";
    config.Environment = builder.Environment.EnvironmentName;
    config.ConfigureMetrics = metrics => metrics.AddMeter(IntropyTelemetry.Meters);
});
```

Use the component name as the service name. Traces then identify the component through the
resource's `service.name`, so the framework does not repeat it on its spans. Its metrics do carry
`intropy.component.name`, because many metric backends expose resource attributes only through a
separate join.

Without Intropy.Telemetry, subscribe to the framework's sources and meters yourself with the
`IntropyTelemetry.ActivitySources` and `IntropyTelemetry.Meters` wildcards:

```csharp
builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing.AddSource(IntropyTelemetry.ActivitySources))
    .WithMetrics(metrics => metrics.AddMeter(IntropyTelemetry.Meters));
```

### Messaging spans

A Transactional Integration traces its queue hop with the OpenTelemetry messaging conventions.
The receive side publishes each file under a `send {topic}` span (kind `Producer`), and that span's
context travels with the message. An Extractor's `WithDaprTopicPublisher` publishes the same way. The send side processes each message under a `process {topic}`
span (kind `Consumer`) that continues it. When a message carries no trace context, its consumer
span starts a new trace instead. Both carry `messaging.system`, `messaging.destination.name`,
`messaging.operation.type` and `messaging.message.id`. A failure sets `error.type` and `Error`
status. Each consumer span links to the job span of the run that consumed it. The job span is
tagged with the run's message counts: `intropy.messages.processed`, `intropy.messages.failed` (left
for redelivery) and `intropy.messages.skipped` (duplicates, and messages a step
cancelled).

### Completion span

When the host completes a unit of work, it writes one `Item.Settled` span. The name is the same whatever the component is or how it's configured (archive, incident routing), so a monitoring tool's completion rule can wait for `Item.Settled` instead of a component-specific span such as `Step.Send`. A unit is one of these:

- a consumed message
- a swept file, polled row or message (from a Service Bus source port)
- a gateway request

A kind of source written outside the framework names its kind by overriding `SweptItem.Kind`, else it is `item`, and its delivery attempt by overriding `SweptItem.Attempt`. The span is written by the same rule that completes the unit. A unit gets no completion span if it isn't completed: left for redelivery, left for the next run, interrupted, or answered `503`. It stays open until a completion rule times out.

| Unit (`intropy.item.kind`) | Completed when | `intropy.item.outcome` |
|---|---|---|
| `message` | acknowledged (`SUCCESS`) | `completed`; `rejected` when a business incident was routed for it; `duplicate`; `cancelled`; `unrouted` when the loader drops unrouted messages |
| `file`, `row` | completed in its source (deleted, archived, cursor committed) | `completed`, `rejected`, `duplicate` or `cancelled` |
| `message` (swept) | completed in its source (a Service Bus message completed) | `completed`, `rejected`, `duplicate` or `cancelled` |
| `request` | answered for good | `completed` (`202`), `duplicate` (`200`), `cancelled` (`200`), or `rejected` (`422`, or `413` for a body over the limit) |

- **Parent:** the span is a child of the unit's own root span: the consumer `process {topic}` span, the swept item's `process {port}` span, or the gateway request's span. That root span always exists, even for an unrouted message, which has no pipeline span.
- **Status:** always `Ok`. A business rejection is completed, because it is acknowledged and routed to the incident service, and business incidents stay out of error alerting.
- **Attempt:** a message's completion span also carries `intropy.item.attempt`, the delivery attempt that completed it, counted from 1. For a consumed message it is the message's `retrycount` extension plus one; for a swept message, the delivery count its source reports (a Service Bus message's). A kind of source written outside the framework reports it by overriding `SweptItem.Attempt`. Files and rows have none.
- **Cancelled results:** a pipeline that ends `Cancelled` is completed, and its outcome says which step stopped it. `duplicate` is the idempotency check and nothing else. `cancelled` is any other step that stopped the item on purpose, without a business incident.
- **Cancel reason:** a step can say why it cancelled: `new BusinessStepResult<T>.Cancelled("test order")`. The host puts the reason in `intropy.cancel_reason`, on the completion span and on the unit's root span, so a monitoring tool can show and search it. The attribute is absent when the step gave no reason. Keep the reason short and free of payload data. It is not a metric attribute.

An extractor and the loaders that consume its events share a trace, because the trace context travels with the event. So one trace can hold several completion spans, one per service. Scope a completion rule to the service whose completion it waits for: the extractor's own service for "the extractor is done", and the loader's service for "the whole flow is done".

### Bulk loader traces

A Bulk Loader processes many messages in one batch, but traces each message the way a
single-message Loader would: in its producer's trace. Each batch step — a batch lookup
(`Step.BatchExtract`) or the batch send (`Step.BatchSend`), each one call that carries them all — is
traced once in a trace of its own, and the two are linked both ways.

```
message trace (one per message, continuing its producer's trace)
└─ process {topic}                     Consumer; outcome and route, as for a single message
   └─ Pipeline.{pipeline}              one per message, open from its first step to its last
      ├─ Step.Deserialize
      ├─ Step.BatchExtract             the batch call's start and end, this message's verdict,
      │                                linked to the batch call (intropy.link.kind = batch)
      ├─ Step.Validate … Step.Transform
      ├─ Step.BatchSend                likewise, for the batch send
      ├─ Step.IdempotencyRecord, Step.Send (receipt)
      └─ Finalizer.RouteBusinessIncidents

batch step trace (one per batch step, per batch)
└─ Step.BatchExtract / Step.BatchSend  root; messaging.batch.message_count,
   │                                   intropy.batch.succeeded_count, intropy.batch.failed_count;
   │                                   linked to each message's pipeline span (intropy.link.kind = message)
   └─ the external call (HttpClient or gRPC client spans)
```

A pipeline without batch extractors has no `Step.BatchExtract` spans, and one with a per-message
sender has a `Step.Send` per message instead of `Step.BatchSend`. A message that fails before a batch
step — invalid, a duplicate, rejected by the lookup — has no span for it and is not linked from its
trace. A message that cannot be prepared at all, such as one with a claim pointer that cannot be
resolved, has only its `process` span, with `Error` status.

The `BulkLoader` traces itself without the host too. `Execute(batch, parents)` takes a parent per
message, and `Execute(batch)` traces every message under the current activity. Either way, each
message has its own pipeline span.

Sampling: message spans follow their producer's sampling decision. A batch step's span starts a
new trace, so it is sampled at the root rate. With parent-based "always on" sampling (Aspire's
default) it is always recorded. With ratio-based root sampling, a message's trace can link to a
batch call that was not recorded. Each message's own span for it still carries the batch call's
timing, its size and the message's verdict.

An exporter caps the links one span keeps (OpenTelemetry's default is 128), so a batch step of a
large batch links to only its first messages. Each message's link to the batch call is always kept.

## Metrics

The `Intropy.Framework.Hosting` meter reports what scheduled jobs are usually alerted on:

| Instrument | Type | Unit | Tags |
|------------|------|------|------|
| `intropy.job.runs` | Counter | `{run}` | `intropy.job.name`, `process.exit.code` |
| `intropy.job.duration` | Histogram | `s` | `intropy.job.name`, `process.exit.code` |
| `intropy.sweep.items` | Counter | `{item}` | `intropy.component.name`, `intropy.source.port`, `intropy.sweep.outcome` |
| `intropy.sweep.reads` | Counter | `{read}` | `intropy.component.name`, `intropy.source.port`, `intropy.sweep.read.result` (`pages`, `empty`, `not_ready`) |
| `messaging.client.consumed.messages` | Counter | `{message}` | `messaging.system`, `messaging.operation.name`, `messaging.destination.name`, `intropy.component.name`, `intropy.message.outcome`, `error.type` |
| `messaging.process.duration` | Histogram | `s` | Same as `messaging.client.consumed.messages` |
| `intropy.gateway.requests` | Counter | `{request}` | `intropy.component.name`, `intropy.source.port`, `intropy.gateway.outcome` |
| `intropy.gateway.duration` | Histogram | `s` | Same as `intropy.gateway.requests` |

`intropy.sweep.items` counts every swept item, files and polled rows alike.

The outcome tags use the [completion span](#completion-span)'s words for a completed unit, so a
metric and a trace agree on how a unit ended. The same tags are on the unit's root span.

| Outcome | `intropy.message.outcome` | `intropy.sweep.outcome` | `intropy.gateway.outcome` |
|---|---|---|---|
| `completed`: handled (published, loaded, sent) | yes | yes | yes (`202`) |
| `rejected`: a business incident was routed for it, or the gateway refused it (`422`) | yes | yes | yes |
| `duplicate`: an idempotent duplicate, stopped by the idempotency check | yes | yes | yes (`200`) |
| `cancelled`: stopped by another step on purpose, without a business incident | yes | yes | yes (`200`) |
| `unrouted`: no route handles the message | yes | | |
| `too_large`: the body is over the limit (`413`); the completion span says `rejected` | | | yes |
| `failed`: left for redelivery, the next run or the caller; on messages `error.type` says why | yes | yes | yes (`500`) |
| `unavailable`: answered `503`, for the caller to resend | | | yes |
| `interrupted`: left for redelivery or the next run because the host is stopping, which is not a failure; on messages also one delivered after stopping began | yes | yes | |
| `probe`: a Transactional Integration's internal queue probe | yes | | |

When a component routes its messages, the span and both messaging metrics also carry the route in
`intropy.loader.route`: a loader's event type, or a Transactional Integration's send route (its
ports, for example `orders-se+orders-no`). A component with several source
ports sweeps them one after another in one run, so `intropy.source.port` on
`intropy.sweep.items` tells the ports apart. An extractor's routes show in `pipeline.name`
(`{component}.Process.{route}`, for example `orders-extractor.Process.orders-se+orders-no`). A run that never started, because the sidecar didn't come up,
is counted with exit code `2`. Job durations use buckets from 1 second to 1 hour. Message
durations use the buckets that the messaging conventions advise.

### Run-to-completion jobs

A job's process exits as soon as the job ends. Telemetry that is still buffered in the
exporter when the process exits is lost. The job's own span is always in the last batch, and
metrics are exported only periodically (every 60 seconds by default), so a short job exports none
unless it flushes on exit. Run
the job with `RunToCompletionAsync()` on the host: it starts the host (the OpenTelemetry hosting
integration creates its providers in a hosted service) and disposes it afterwards, which flushes
the exporters.

```csharp
return await app.RunToCompletionAsync();
```

If you build a bare `ServiceProvider` instead of a host, nothing starts or disposes the providers
for you. With Intropy.Telemetry, wrap the run in its `OpenTelemetryScope`. It creates the providers
and flushes them when it is disposed:

```csharp
await using var provider = services.BuildServiceProvider();
int exitCode;
using (new OpenTelemetryScope(provider))
    exitCode = await provider.GetRequiredService<JobRunner>().RunAsync(ct);
return exitCode;
```

Without Intropy.Telemetry, dispose the tracer, meter and logger providers before returning.

In Intropy.Telemetry's `Strict` mode, the Dapr gRPC and HttpClient client spans are dropped. The
framework's own send and process spans still carry the trace context across the queue, so a file's
trace stays connected.

## Practical implications

- You don't need to add tracing code to your steps — the framework handles it.
- Use `StepName` and `FinalizerName` properties to give your steps meaningful names that appear in traces.
- Technical failures show as `Error` status in your tracing backend; business failures show as `Ok` status with a `step.result = business_failure` tag. This distinction lets you set up different alerting rules for each.
- The `pipeline.name` tag on the root span lets you filter and group traces by integration pipeline.

## Related

- [Pipeline Execution](pipeline-execution.md) — how steps chain together
- [Pipeline](../core/pipeline.md) — `PipelineTracing.ExecuteWithTracing` signature
