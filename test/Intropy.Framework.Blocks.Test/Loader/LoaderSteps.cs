using System.Text;
using System.Text.Json;
using Intropy.Contracts.BusinessIncidentService;
using Intropy.Framework.Blocks.Loader.Steps;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Core.Pipeline.Abstractions.Failures;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;

namespace Intropy.Framework.Blocks.Test.Loader;

public sealed class LoaderCustomerIn
{
    public required string CustomerId { get; init; }
    public required string Name { get; init; }
}

public sealed class LoaderCustomerOut
{
    public required int CustomerId { get; init; }
    public required string Name { get; init; }
}

public sealed class CustomerDeserializer : DeserializeStep<LoaderCustomerIn, Context>
{
    // The framework publishes camelCase payloads.
    private static readonly JsonSerializerOptions s_options = new(JsonSerializerDefaults.Web);

    public override Task<(BusinessStepResult<LoaderCustomerIn> Result, Context Context)> ExecuteAsync(
        ReadOnlyMemory<byte> input, Context context, CancellationToken ct)
    {
        if (input.IsEmpty)
        {
            var bi = new BusinessIncidentData
            {
                Description = "The message carried no payload", Context = new Dictionary<string, string>()
            };
            return Task.FromResult<(BusinessStepResult<LoaderCustomerIn>, Context)>(
                (new BusinessStepResult<LoaderCustomerIn>.Failure(bi, Retriable: false), context));
        }

        var jsonString = Encoding.UTF8.GetString(input.Span);
        var obj = JsonSerializer.Deserialize<LoaderCustomerIn>(input.Span, s_options);
        if (obj == null)
        {
            var bi = new BusinessIncidentData{
                Description = "Failed to deserialize the payload",
                Context = new Dictionary<string, string> { { "data", jsonString } }
            };
            return Task.FromResult<(BusinessStepResult<LoaderCustomerIn>, Context)>(
                (new BusinessStepResult<LoaderCustomerIn>.Failure(bi, Retriable: false), context));
        }

        return Task.FromResult<(BusinessStepResult<LoaderCustomerIn>, Context)>(
            (new BusinessStepResult<LoaderCustomerIn>.Success(obj), context));
    }
}

/// <summary>A validator whose rejections are terminal: malformed data has to be fixed in the
/// source system, so retrying the same item would only re-raise the same incident.</summary>
public sealed class CustomerValidator : ValidateStep<LoaderCustomerIn, Context>
{
    public override Task<(BusinessStepResult<LoaderCustomerIn> Result, Context Context)> ExecuteAsync(
        LoaderCustomerIn input, Context context, CancellationToken ct)
    {
        var parsedOk = int.TryParse(input.CustomerId, out _);
        if (!parsedOk)
        {
            var bi = new BusinessIncidentData
            {
                Description = "Invalid customer ID",
                Context = new Dictionary<string, string> { { "customerId", input.CustomerId } }
            };
            return Task.FromResult<(BusinessStepResult<LoaderCustomerIn>, Context)>(
                (new BusinessStepResult<LoaderCustomerIn>.Failure(bi, Retriable: false), context));
        }

        if (string.IsNullOrEmpty(input.Name))
        {
            var bi = new BusinessIncidentData
            {
                Description = "Customer name cannot be empty",
                Context = new Dictionary<string, string> { { "customerId", input.CustomerId } }
            };
            return Task.FromResult<(BusinessStepResult<LoaderCustomerIn>, Context)>(
                (new BusinessStepResult<LoaderCustomerIn>.Failure(bi, Retriable: false), context));
        }

        return Task.FromResult<(BusinessStepResult<LoaderCustomerIn>, Context)>(
            (new BusinessStepResult<LoaderCustomerIn>.Success(input), context));
    }
}

public sealed class CustomerNameNormalizer : ExtractStep<LoaderCustomerIn, Context>
{
    public override Task<(BusinessStepResult<LoaderCustomerIn> Result, Context Context)> ExecuteAsync(
        LoaderCustomerIn input, Context context, CancellationToken ct)
    {
        var normalized = new LoaderCustomerIn
        {
            CustomerId = input.CustomerId,
            Name = input.Name.Trim().ToUpperInvariant()
        };

        return Task.FromResult<(BusinessStepResult<LoaderCustomerIn>, Context)>(
            (new BusinessStepResult<LoaderCustomerIn>.Success(normalized), context));
    }
}

/// <summary>Looks the customer up in a service we run ourselves; when it is down, that is ours to fix.</summary>
public sealed class CustomerDirectoryLookup(bool available = true) : TechnicalExtractStep<LoaderCustomerIn, Context>
{
    public int Calls { get; private set; }

    public override Task<(TechnicalStepResult<LoaderCustomerIn> Result, Context Context)> ExecuteAsync(
        LoaderCustomerIn input, Context context, CancellationToken ct)
    {
        Calls++;
        TechnicalStepResult<LoaderCustomerIn> result = available
            ? new TechnicalStepResult<LoaderCustomerIn>.Success(new LoaderCustomerIn
            {
                CustomerId = input.CustomerId,
                Name = $"{input.Name} (directory)"
            })
            : new TechnicalStepResult<LoaderCustomerIn>.Failure(new TechnicalFailure("The customer directory is unavailable"));
        return Task.FromResult((result, context));
    }
}

public sealed class CustomerTransformer : TransformStep<LoaderCustomerIn, LoaderCustomerOut, Context>
{
    public override Task<(TechnicalStepResult<LoaderCustomerOut> Result, Context Context)> ExecuteAsync(
        LoaderCustomerIn input, Context context, CancellationToken ct)
    {
        var output = new LoaderCustomerOut
        {
            CustomerId = int.Parse(input.CustomerId),
            Name = input.Name
        };

        return Task.FromResult<(TechnicalStepResult<LoaderCustomerOut>, Context)>(
            (new TechnicalStepResult<LoaderCustomerOut>.Success(output), context));
    }
}

/// <summary>Writes the output customer as camelCase JSON, the bytes the senders receive.</summary>
public sealed class CustomerSerializer : SerializeStep<LoaderCustomerOut, Context>
{
    private static readonly JsonSerializerOptions s_options = new(JsonSerializerDefaults.Web);

    public override Task<(TechnicalStepResult<byte[]> Result, Context Context)> ExecuteAsync(
        LoaderCustomerOut input, Context context, CancellationToken ct) =>
        Task.FromResult<(TechnicalStepResult<byte[]>, Context)>(
            (new TechnicalStepResult<byte[]>.Success(JsonSerializer.SerializeToUtf8Bytes(input, s_options)), context));

    /// <summary>Reads back what <see cref="CustomerSerializer"/> wrote.</summary>
    public static LoaderCustomerOut Read(byte[] bytes) =>
        JsonSerializer.Deserialize<LoaderCustomerOut>(bytes, s_options)!;
}

public sealed class CustomerSender : SendStep<Context>
{
    public int SentCount { get; private set; }

    public List<byte[]> SentPayloads { get; } = [];

    public override Task<(BusinessStepResult<byte[]> Result, Context Context)> ExecuteAsync(
        byte[] input, Context context, CancellationToken ct)
    {
        // Simulate successful send
        SentCount++;
        SentPayloads.Add(input);
        return Task.FromResult<(BusinessStepResult<byte[]>, Context)>(
            (new BusinessStepResult<byte[]>.Success(input), context));
    }
}

public sealed class FailingSerializer : SerializeStep<LoaderCustomerOut, Context>
{
    public override Task<(TechnicalStepResult<byte[]> Result, Context Context)> ExecuteAsync(
        LoaderCustomerOut input, Context context, CancellationToken ct) =>
        throw new InvalidOperationException("Simulated serialize failure");
}

public sealed class FailingSender : SendStep<Context>
{
    public override Task<(BusinessStepResult<byte[]> Result, Context Context)> ExecuteAsync(
        byte[] input, Context context, CancellationToken ct)
    {
        throw new InvalidOperationException("Simulated send failure");
    }
}

/// <summary>Throws for one customer and sends the others, so a batch can mix a failed send with
/// successful ones.</summary>
public sealed class FailingSenderFor(int customerId) : SendStep<Context>
{
    public List<int> Sent { get; } = [];

    public override Task<(BusinessStepResult<byte[]> Result, Context Context)> ExecuteAsync(
        byte[] input, Context context, CancellationToken ct)
    {
        var customer = CustomerSerializer.Read(input);
        if (customer.CustomerId == customerId)
            throw new HttpRequestException("Destination unreachable");
        lock (Sent) Sent.Add(customer.CustomerId);
        return Task.FromResult<(BusinessStepResult<byte[]>, Context)>(
            (new BusinessStepResult<byte[]>.Success(input), context));
    }
}

/// <summary>Rejects every item with a business failure of its own, retriable or not.</summary>
public sealed class RejectingSender(bool retriable) : SendStep<Context>
{
    public override Task<(BusinessStepResult<byte[]> Result, Context Context)> ExecuteAsync(
        byte[] input, Context context, CancellationToken ct) =>
        Task.FromResult<(BusinessStepResult<byte[]>, Context)>(
            (new BusinessStepResult<byte[]>.Failure(
                new BusinessIncidentData { Description = "The destination rejected the customer" }, retriable), context));
}

public sealed class ReceiptSender : SendReceiptStep<byte[], Context>
{
    public List<byte[]> SentReceipts { get; } = new();

    public override Task<(TechnicalStepResult<byte[]> Result, Context Context)> ExecuteAsync(
        byte[] input, Context context, CancellationToken ct)
    {
        SentReceipts.Add(input);
        return Task.FromResult<(TechnicalStepResult<byte[]>, Context)>(
            (new TechnicalStepResult<byte[]>.Success(input), context));
    }
}

public sealed class FailingReceiptSender : SendReceiptStep<byte[], Context>
{
    public override Task<(TechnicalStepResult<byte[]> Result, Context Context)> ExecuteAsync(
        byte[] input, Context context, CancellationToken ct)
    {
        throw new InvalidOperationException("Simulated receipt publish failure");
    }
}
