using CloudNative.CloudEvents;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Core.Pipeline.Abstractions.Steps;

namespace Intropy.Framework.Blocks.Extractor.Steps;

/// <summary>
/// Stamps a debatched item's event with what the extractor, not the serializer, decides: the item's
/// stable id (<see cref="DebatchContextKeys.EventId"/>), and the source port when the pipeline has
/// one. Runs after the serializer and before the send, so a claim check measures the envelope as it
/// is published.
/// </summary>
internal sealed class ItemEnvelopeStamp<TCtx>(string? sourcePort) : TechnicalStep<CloudEvent, CloudEvent, TCtx>
    where TCtx : Context
{
    private static readonly CloudEventAttribute PortAttribute =
        CloudEventAttribute.CreateExtension(CloudEventExtensionKeys.SourcePort, CloudEventAttributeType.String);

    public override string StepName => "StampEnvelope";

    public override Task<(TechnicalStepResult<CloudEvent> Result, TCtx Context)> ExecuteAsync(CloudEvent input,
        TCtx context, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(context);
        input.Id = context.Metadata[DebatchContextKeys.EventId];
        if (sourcePort is not null)
            input[PortAttribute] = sourcePort;
        return Task.FromResult<(TechnicalStepResult<CloudEvent>, TCtx)>(
            (new TechnicalStepResult<CloudEvent>.Success(input), context));
    }
}
