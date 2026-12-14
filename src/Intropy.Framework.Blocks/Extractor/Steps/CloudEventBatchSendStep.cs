using CloudNative.CloudEvents;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.Shared.Steps;

namespace Intropy.Framework.Blocks.Extractor.Steps;

/// <summary>
/// A batch sender of CloudEvents for a debatching extractor
/// (<see cref="DebatchingExtractorBuilder{TBatch,TItem,TOutput,TCtx}.WithBatchSender(BatchSendStep{CloudEvent,TCtx})"/>):
/// one call publishes the events of every item still succeeding. Like
/// <see cref="TechnicalBatchSendStep{T,TCtx}"/>, a call that throws is a technical failure of every
/// item in it, so a broker outage keeps the file without raising an incident per item.
/// </summary>
/// <remarks>
/// Derive from it rather than from <see cref="BatchSendStep{T,TCtx}"/> to make a batch sender
/// claim-checkable: declare the envelope it completes in <see cref="EnvelopeDefaults"/>, as
/// <see cref="SendStep{TCtx}.EnvelopeDefaults"/> does for a per-item sender.
/// </remarks>
/// <typeparam name="TCtx">The type of the context.</typeparam>
public abstract class CloudEventBatchSendStep<TCtx> : TechnicalBatchSendStep<CloudEvent, TCtx> where TCtx : Context
{
    /// <summary>
    /// The source and fallback type this sender stamps on every event it publishes, or
    /// <see langword="null"/> when it stamps none. The claim check needs them to complete the
    /// envelope before it measures it, so a batch sender that returns <see langword="null"/> cannot
    /// be combined with the claim check.
    /// </summary>
    protected internal virtual (Uri Source, string Type)? EnvelopeDefaults => null;
}
