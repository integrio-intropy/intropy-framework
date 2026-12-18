# Loader

> A standalone pipeline that receives a message's payload, transforms it, and loads it into an external system.

## How it works

```mermaid
graph LR
    A[Payload bytes] --> B[Deserialize]
    B --> C["Extract(s)"]
    C --> D[Validate]
    D --> E["Idempotency Check (optional)"]
    E --> F[Transform]
    F --> S[Serialize]
    S --> G[Send]
    G --> H["Idempotency Record (optional)"]
    H --> I["Send Receipt (optional)"]
    I --> J[Business Incident Route]
```


The Loader is a standalone pipeline for loading canonical data into a target system. It takes the message's **payload bytes** as input, deserializes them, optionally enriches the result via extract steps, validates it, transforms it to the target model, serializes that to the bytes to send, and sends them to the external system. The output is a `StepResult<byte[]>`.

The message's own attributes — id, subject, time, source, type, data content type — travel on the context, not through the pipeline. Whoever runs the pipeline puts them there first: the hosting layer projects them from each delivery, and the `CloudEvent` overload of `Execute` does it for a standalone caller.

You can call the Loader's `Execute` method directly — there is no lifecycle manager or message subscription involved. The Loader handles its own OpenTelemetry tracing, idempotency (optional), and business incident routing. By default an execution continues the ambient trace, which is what a host sets up per message; pass `detachTrace: true` to start its own instead.

The Loader is the natural counterpart to the Extractor: where the Extractor reads from a source and publishes CloudEvents, the Loader subscribes to CloudEvents and writes to a target. Together they form the two halves of a Golden Record pipeline.

!!! note "Step namespace"
    The Loader has its own step abstractions in
    `Intropy.Framework.Blocks.Loader.Steps`. Make sure you import from
    this namespace — other blocks have separate step types with the same names.

## Pipeline flow

The pipeline executes in this order:

1. **Deserialize** (`ReadOnlyMemory<byte> → TInput`) — Deserialize the payload bytes into a typed object
2. **Extract** (`TInput → TInput`) — Enrich with additional data (optional, multiple allowed)
3. **Validate** (`TInput → TInput`) — Validate the enriched object
4. **Idempotency Check** (`TInput → TInput`) — Check if this message was already processed (uses `Subject` and `Time` from the context; optional, configured with `WithIdempotency`)
5. **Transform** (`TInput → TOutput`) — Convert to the target system's model
6. **Serialize** (`TOutput → byte[]`) — Write the target model as the bytes to send
7. **Send** (`byte[] → byte[]`) — Send the bytes to the external system
8. **Idempotency Record** — Record that this CloudEvent was processed (optional, configured with `WithIdempotency`)
9. **Send Receipt** (`byte[] → byte[]`) — Send a receipt after a successful load (optional step)
10. **Business Incident Route** — Route any business incidents (finalizer)

The steps split the work the same way as a Transactional Integration's send pipeline: Transform shapes the payload, Serialize owns its wire format (encoding, declaration, line endings), and Send resolves the destination from the context and its configuration and writes the bytes as they are.

!!! danger "Migrating from a typed SendStep"
    Before 2.1.0-beta.18 the Loader's sender was `SendStep<TOutput, TCtx>` and did its own
    serialization. Move that serialization into a `SerializeStep<TOutput, TCtx>`, change the sender
    to `SendStep<TCtx>` (it receives `byte[]`), and add `.WithSerializer(...)` to the builder. A
    loader whose transform already produces the bytes uses `new PassThroughSerializer<TCtx>()`.
    A `SendReceiptStep` is now `SendReceiptStep<byte[], TCtx>`.

Each pipeline execution is traced via `PipelineTracing.ExecuteWithTracing`, continuing the caller's trace unless `detachTrace: true` asks for a new root span linked to it.

## CloudEvent metadata on the context

The message's attributes are stamped onto the context **before any step runs** — by the hosting layer for a consumed message, or by the `CloudEvent` overload of `Execute` for a standalone caller. They are available to every step, deserialization included, via `context.Metadata`. Use the `CloudEventContextKeys` constants rather than the literal strings:

| Context key | CloudEvent property | Example value |
|-------------|-------------------|---------------|
| `cloudevent.id` | `Id` | `"abc-123"` |
| `cloudevent.subject` | `Subject` | `"CUST-001"` |
| `cloudevent.time` | `Time` | `"2025-01-15T10:30:00.0000000Z"` |
| `cloudevent.source` | `Source` | `"urn:company:system:crm"` |
| `cloudevent.type` | `Type` | `"com.company.customer.extracted"` |
| `cloudevent.datacontenttype` | `DataContentType` | `"application/json"` |

When idempotency is configured, the checker uses `cloudevent.subject` as the ID and `cloudevent.time` as the date, so both must be on the context — which means both must be set on the incoming message. An attribute the message does not carry is left off the context rather than written empty, so a missing one fails where it is required instead of silently keying a record on nothing.

## Implementing steps

### DeserializeStep

Extends `BusinessStep<ReadOnlyMemory<byte>, TInput, TCtx>`. It receives the bytes of the message's `data` member exactly as the publisher encoded them:

```csharp
using Intropy.Framework.Blocks.Loader.Steps;

public class CustomerDeserializer : DeserializeStep<CustomerRecord, Context>
{
    // The framework publishes camelCase payloads.
    private static readonly JsonSerializerOptions s_options = new(JsonSerializerDefaults.Web);

    public override Task<(BusinessStepResult<CustomerRecord> Result, Context Context)> ExecuteAsync(
        ReadOnlyMemory<byte> input, Context context, CancellationToken ct)
    {
        var record = JsonSerializer.Deserialize<CustomerRecord>(input.Span, s_options)!;
        return Task.FromResult<(BusinessStepResult<CustomerRecord>, Context)>(
            (new BusinessStepResult<CustomerRecord>.Success(record), context));
    }
}
```

Need the message's id, subject or content type? Read them from `context.Metadata` with the
[`CloudEventContextKeys`](#cloudevent-metadata-on-the-context) constants — they are there before this
step runs.

!!! danger "Migrating from the CloudEvent-based DeserializeStep"
    The pipeline's input changed from `CloudEvent` to the payload bytes. Three things to check:

    1. **Override `ExecuteAsync`, not `DeserializeAsync`.** The sealed template is gone and you
       get the `CancellationToken` back. The compiler catches this.
    2. **Read attributes from the context.** Anything you took off the `CloudEvent` — `Id`,
       `Subject`, `Type`, `Source`, `DataContentType` — is now `context.Metadata[CloudEventContextKeys.*]`.
       The compiler catches this too.
    3. **Check what your publisher sets as `Data`.** This one has *no* compile-time signal. The
       payload now arrives verbatim, with nothing unwrapped. If the publisher assigns
       pre-serialized text (`Data = JsonSerializer.Serialize(order)`) it is publishing a JSON
       **string**, and your deserializer will throw a `JsonException` on the opening `"`. Fix the
       publisher to assign the object (`Data = order`), as the
       [Extractor](extractor.md#serializestep) docs now show.

    Verbatim bytes are what let a payload carried inline and one fetched from a claim store be the
    same bytes.

### ExtractStep (optional)

Extends `BusinessStep<TInput, TInput, TCtx>`. Enriches the data with information from external sources. You can add multiple extract steps — they run in the order they are registered, before validation:

```csharp
public class EnrichWithAddress : ExtractStep<CustomerRecord, Context>
{
    private readonly IAddressService _addressService;

    public EnrichWithAddress(IAddressService addressService) => _addressService = addressService;

    public override async Task<(BusinessStepResult<CustomerRecord> Result, Context Context)> ExecuteAsync(
        CustomerRecord input, Context context)
    {
        var address = await _addressService.LookupAsync(input.Id);
        var enriched = input with { Address = address };
        return (new BusinessStepResult<CustomerRecord>.Success(enriched), context);
    }
}
```

### TechnicalExtractStep (optional)

Extends `TechnicalStep<TInput, TInput, TCtx>`. An extract step for a lookup against a service the system runs itself, such as an internal API or a state store. When that service is down, times out or answers with an error, the fault is ours to fix, not a problem with the data. So a failure is a `TechnicalFailure`, and no business incident is routed. An exception the step doesn't catch is a technical failure too.

```csharp
public class LookupRoute : TechnicalExtractStep<CustomerRecord, Context>
{
    private readonly IRoutingClient _routing;

    public LookupRoute(IRoutingClient routing) => _routing = routing;

    public override async Task<(TechnicalStepResult<CustomerRecord> Result, Context Context)> ExecuteAsync(
        CustomerRecord input, Context context, CancellationToken ct)
    {
        var route = await _routing.GetRouteAsync(input.Id, ct); // throws when the service is down
        return (new TechnicalStepResult<CustomerRecord>.Success(input with { Route = route }), context);
    }
}
```

Add it with `WithExtractor`, as you would an `ExtractStep`. Both kinds can be mixed, and they run in the order they are added. Pick the base class by what a failure means:

| A failed lookup means | Use |
|---|---|
| Something is wrong with the data, such as a reference the source doesn't know | `ExtractStep`, or return the input unchanged and let the validator fail it |
| A service we run is unavailable or answers with an error | `TechnicalExtractStep` |

On a technical failure the message is left for redelivery, and the broker dead-letters it once its delivery limit is reached. The [Bulk Loader](bulk-loader.md) takes the same step per message, and only that message fails.

### ValidateStep

Extends `BusinessStep<T, T, TCtx>`. Same type in and out. Runs after extract steps, so you can validate enriched data:

```csharp
public class CustomerValidator : ValidateStep<CustomerRecord, Context>
{
    public override Task<(BusinessStepResult<CustomerRecord> Result, Context Context)> ExecuteAsync(
        CustomerRecord input, Context context)
    {
        if (string.IsNullOrEmpty(input.Name))
        {
            var incident = new BusinessIncident(
                "Customer name is required",
                DateTimeOffset.UtcNow,
                new Dictionary<string, string> { ["customerId"] = input.Id });
            return Task.FromResult<(BusinessStepResult<CustomerRecord>, Context)>(
                (new BusinessStepResult<CustomerRecord>.Failure(incident), context));
        }

        return Task.FromResult<(BusinessStepResult<CustomerRecord>, Context)>(
            (new BusinessStepResult<CustomerRecord>.Success(input), context));
    }
}
```

### TransformStep

Extends `TechnicalStep<TInput, TOutput, TCtx>`. Converts from the canonical model to the target system's model:

```csharp
public class CustomerTransformer : TransformStep<CustomerRecord, CrmContact, Context>
{
    public override Task<(TechnicalStepResult<CrmContact> Result, Context Context)> ExecuteAsync(
        CustomerRecord input, Context context)
    {
        var contact = new CrmContact(
            ExternalId: int.Parse(input.Id),
            FullName: input.Name);

        return Task.FromResult<(TechnicalStepResult<CrmContact>, Context)>(
            (new TechnicalStepResult<CrmContact>.Success(contact), context));
    }
}
```

### SerializeStep

Extends `TechnicalStep<T, byte[], TCtx>`. Writes the transformed output as the bytes the sender writes as they are, so the step owns the encoding of text formats. A failed serialization is a technical failure: writing a document the transform has already built does not depend on the business data.

```csharp
public class CrmContactSerializer : SerializeStep<CrmContact, Context>
{
    private static readonly JsonSerializerOptions s_options = new(JsonSerializerDefaults.Web);

    public override Task<(TechnicalStepResult<byte[]> Result, Context Context)> ExecuteAsync(
        CrmContact input, Context context, CancellationToken ct) =>
        Task.FromResult<(TechnicalStepResult<byte[]>, Context)>(
            (new TechnicalStepResult<byte[]>.Success(JsonSerializer.SerializeToUtf8Bytes(input, s_options)), context));
}
```

When the transform already produces the bytes (`TOutput` is `byte[]`), use the built-in `PassThroughSerializer<TCtx>`, which returns its input untouched.

### SendStep

Extends `BusinessStep<byte[], byte[], TCtx>`. Resolves the destination from the context and its own configuration, and sends the serialized bytes as they are. What it returns is what the later steps (idempotency record, receipt sender) receive — usually the bytes it was given.

A failed send is a **business failure**, as in a Transactional Integration's send step: the record did not reach the system it was meant for, which is what a business incident reports. How the message continues depends on the failure:

| The send | Result | The message |
|---|---|---|
| Throws (the destination is down, a timeout, a 5xx) | Retriable `BusinessFailure`, described as an unhandled exception in the `Send` step | The incident is routed and the message is left for redelivery |
| Returns `BusinessStepResult<byte[]>.Failure(incident)` | Retriable `BusinessFailure` | The incident is routed and the message is left for redelivery |
| Returns `BusinessStepResult<byte[]>.Failure(incident, Retriable: false)` | `RoutedIncident` | The incident is routed and the message is acknowledged |

Return a non-retriable failure when the destination rejects the data itself, so a redelivery would fail the same way. Override `ExceptionsAreRetriable` to make every uncaught exception terminal. See [Classifying a business failure](../concepts/step-types.md#classifying-a-business-failure).

```csharp
public class CrmApiSender(HttpClient httpClient) : SendStep<Context>
{
    public override async Task<(BusinessStepResult<byte[]> Result, Context Context)> ExecuteAsync(
        byte[] input, Context context, CancellationToken ct)
    {
        var content = new ByteArrayContent(input);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        var response = await httpClient.PostAsync("/api/contacts", content, ct);

        // The CRM rejected the contact itself: sending it again would fail the same way.
        if (response.StatusCode == HttpStatusCode.UnprocessableEntity)
        {
            var incident = new BusinessIncidentData
            {
                Description = $"The CRM rejected the contact: {await response.Content.ReadAsStringAsync(ct)}"
            };
            return (new BusinessStepResult<byte[]>.Failure(incident, Retriable: false), context);
        }

        // Anything else that failed is left to throw: a retriable business failure.
        response.EnsureSuccessStatusCode();
        return (new BusinessStepResult<byte[]>.Success(input), context);
    }
}
```

## Idempotency

Idempotency is optional. Without `WithIdempotency` the check and record steps are skipped: every message that reaches the pipeline is loaded, no `IIdempotencyServiceClient` needs to be registered, the framework reads no subject or time from the message, and the result is never `Cancelled`. Leave it out only when the target tolerates a message loaded twice — delivery is at-least-once.

The Loader's idempotency strategy is based on the message's metadata on the context, which means you don't need to provide ID or date extractors like you do with the Extractor or Send Pipeline.

The idempotency checker extracts:

- **ID** from `cloudevent.subject` (stamped on the context before any step runs), or from your own ID extractor
- **Date** from `cloudevent.time` (stamped on the context before any step runs)
- **Hash** from the deserialized `TInput` payload

If either is missing from the context, or your ID extractor returns an empty ID, the pipeline fails with a `TechnicalFailure`.

### Custom idempotency ID

When the subject isn't the right key, pass an `idExtractor` to `WithIdempotency()`. It gets the deserialized `TInput` and the context, so it can read the payload or any CloudEvent attribute or extension on the context:

```csharp
// Key on a field in the payload
.WithIdempotency(idExtractor: (record, _) => record.CustomerId)

// Key on a CloudEvent extension attribute
.WithIdempotency(idExtractor: (_, ctx) => ctx.Metadata[CloudEventContextKeys.Extension("orderid")])
```

The route scope still applies: on a routed loader with the default `IdempotencyScope.Route`, the ID becomes `{event type}:{your id}`.

### Hash generation

The hash is generated in one of three ways (in priority order):

1. **Custom hash generator** — a `Func<TInput, string>` passed to `WithIdempotency()`, used directly as the hash value
2. **`IHashable` interface** — if `TInput` implements `IHashable`, `GetHashString()` is called and SHA256-hashed
3. **Default JSON serialization** — the input is JSON-serialized and the result is SHA256-hashed

For production use, prefer option 1 or 2 for predictable, stable hashes. The default JSON serialization (option 3) is sensitive to serializer settings and property ordering, which can produce different hashes for semantically identical objects:

```csharp
// Option 1: Custom hash generator
.WithIdempotency(hashGenerator: record => $"{record.Id}|{record.Name}")

// Option 2: IHashable interface
public class CustomerRecord : IHashable
{
    public required string Id { get; init; }
    public required string Name { get; init; }
    public string GetHashString() => $"{Id}|{Name}";
}
```

## Receipt sending (optional)

After the data is loaded into the external system, the Loader can optionally send a receipt. This is useful for notifying downstream systems that a record was successfully loaded.

The receipt sender is a `SendReceiptStep<byte[], TCtx>` that runs after the send step, and after idempotency is recorded when it is configured. Because it's a pipeline step (not a finalizer), it only executes on success — if any earlier step fails, the receipt is not sent.

Unlike the send, a failed receipt is a **technical failure**: the record was loaded, so there is nothing wrong with the data to raise a business incident about, only a notification that did not go out. The message is left for redelivery. When idempotency is configured the load is already recorded by then, so the redelivered message is cancelled as a duplicate and the receipt is not sent again.

```csharp
.WithReceiptSender(new LoadReceiptPublisher(daprClient))
```

The receipt sender receives the bytes the send step returned — the serialized output that was sent. Business keys for the receipt are on the context (the CloudEvent attributes, or keys your own steps put there).

```csharp
public class LoadReceiptPublisher(DaprClient daprClient) : SendReceiptStep<byte[], Context>
{
    public override async Task<(TechnicalStepResult<byte[]> Result, Context Context)> ExecuteAsync(
        byte[] input, Context context, CancellationToken ct)
    {
        var cloudEvent = new CloudEvent
        {
            Subject = context.Metadata[CloudEventContextKeys.Subject],
            Time = DateTimeOffset.UtcNow,
            Source = new Uri("urn:company:system:loader"),
            Type = "com.company.contact.loaded",
            Data = input,
            DataContentType = "application/json"
        };

        await daprClient.PublishEventAsync("pubsub", "load-receipts", cloudEvent, ct);

        return (new TechnicalStepResult<byte[]>.Success(input), context);
    }
}
```

## Building a Loader

The `LoaderBuilder` uses `IServiceProvider` to resolve infrastructure services internally. You pass the service provider at creation time:

```csharp
var loader = LoaderBuilder<CustomerRecord, CrmContact, Context>
    .Create("customer-loader", serviceProvider)
    .WithDeserializer(new CustomerDeserializer())
    .WithExtractor(new EnrichWithAddress(addressService))
    .WithValidator(new CustomerValidator())
    .WithIdempotency()
    .WithTransformer(new CustomerTransformer())
    .WithSerializer(new CrmContactSerializer())
    .WithSender(new CrmApiSender(httpClient))
    .WithBusinessIncidents(ctx => ctx.Metadata[CloudEventContextKeys.Id])
    // Optional receipt sending:
    .WithReceiptSender(new LoadReceiptPublisher(daprClient))
    .Build();
```

All builder methods except `WithExtractor`, `WithIdempotency` and `WithReceiptSender` are required. The builder throws `InvalidOperationException` on `Build()` if any required step is missing.

### DI requirements

The builder resolves these services from the `IServiceProvider`:

| Service | Required by | Registration |
|---------|------------|--------------|
| `ILoggerFactory` | Always | `builder.Services.AddLogging()` |
| `FrameworkOptions` | Always | `services.AddIntropyFramework(...)` |
| `IIdempotencyServiceClient` | `WithIdempotency` | Your idempotency service registration |
| `IBusinessIncidentServiceClient` | `WithBusinessIncidents` | Your business incident service registration |

## Executing the Loader

`Execute` has two overloads. The primary one takes the payload bytes and a context that **already
carries** the message's attributes — this is what the hosting layer calls, because a consumed
message's payload does not always travel inside the message that names it:

```csharp
var context = new Context(new Dictionary<string, string>
{
    [CloudEventContextKeys.Subject] = "CUST-001",
    [CloudEventContextKeys.Time] = DateTimeOffset.UtcNow.ToString("O")
});

var (result, outputContext) = await loader.Execute(payloadBytes, context);
```

The second takes a whole `CloudEvent`, projects its attributes onto the context and runs its
payload through the pipeline — a convenience for standalone callers and tests:

```csharp
var context = new Context(new Dictionary<string, string>());

var (result, outputContext) = await loader.Execute(cloudEvent, context);

switch (result)
{
    case StepResult<CrmContact>.Success success:
        // success.Value is the sent object
        break;
    case StepResult<CrmContact>.Duplicate:
        // Idempotency check found this was already processed (only with WithIdempotency)
        break;
    case StepResult<CrmContact>.Cancelled cancelled:
        // A step stopped the item on purpose; cancelled.Reason says why, when the step said
        break;
    case StepResult<CrmContact>.BusinessFailure bf:
        // bf.Value is a BusinessIncident (routed automatically by the finalizer)
        break;
    case StepResult<CrmContact>.TechnicalFailure tf:
        // tf.Value is a TechnicalFailure
        break;
}
```

## Claim check

A payload too large for the broker does not ride inside its message. The publisher writes it to a
*claim store* and publishes a pointer instead (the CloudEvents standard `dataref` attribute); the
loader fetches the payload back before the pipeline runs. Register the store and there is nothing
else to configure:

```csharp
builder.Services.AddClaimStore(builder.Configuration);
```

The pipeline never sees the mechanism — its input is the payload either way, so no `DeserializeStep`
and no component code changes. Resolution happens after the message has been routed, so a message no
route handles never pays for a fetch, and it happens before the idempotency check, so a duplicate
still fetches its payload before being cancelled.

Unlike the publishing side, a loader has no claim-check *mode*: it resolves a pointer whenever a
message carries one. That is deliberate, and it is what lets a publisher roll back to
`ClaimCheckMode.Never` while the pointers already on the queue keep draining.

!!! warning "Upgrade and configure the consumers first"

    A loader consuming a claim-checked topic needs the claim store registered, reachable, and
    pointed at the same storage the publisher writes to — *before* that publisher turns its claim
    check on. A pointer arriving at a loader with no store fails with a technical error naming the
    missing store, and the message is redelivered until it dead-letters. Deploy consumers first,
    then enable writing; roll back in the reverse order.

A fetch that fails — a missing payload, an unreachable store — is a technical failure, never a
business one: the message is left for redelivery and the broker dead-letters it once redelivery
gives up. A `dataref` that is not a well-formed claim key is refused without the store being read at
all, because the file adapters join a key onto the store's base path without normalising it.

## Archive

With an archive store registered (`AddArchiveStore`), the loader copies the event's data (after a
claim-checked payload is resolved) to the archive before an incident on it is routed, and names the
copy on the incident (`dataref`). In `OnReceipt` mode every event is archived on receipt. See
[Archive](../concepts/archive.md).

## Related

- [Bulk Loader](bulk-loader.md) — the same pipeline for messages that arrive in batches
- [Extractor](extractor.md) — the counterpart that publishes CloudEvents from a source system
- [Transactional Integration](transactional-integration.md) — the two-pipeline alternative with receive and send
- [Result Types](../concepts/result-types.md) — understanding the four result variants
