using CloudNative.CloudEvents;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;

namespace Intropy.Framework.Blocks.Extractor;

/// <summary>
/// What one run of a <see cref="DebatchingExtractor{TBatch,TItem,TOutput,TCtx}"/> over a file did:
/// the file's outcome, folded from its items', and each item's own.
/// </summary>
/// <param name="Result">The file's outcome. A success carries the events published. Any item not
/// done (a technical failure, or a business failure to be tried again) makes it a technical failure,
/// so the file is kept and run again; see the extractor's remarks for the whole fold.</param>
/// <param name="Context">The file's context.</param>
/// <param name="Items">Each item's result and context, in file order; empty when the file failed
/// before it was split.</param>
/// <typeparam name="TCtx">The context type.</typeparam>
public sealed record DebatchingExtractorResult<TCtx>(
    StepResult<IReadOnlyList<CloudEvent>> Result,
    TCtx Context,
    IReadOnlyList<(StepResult<CloudEvent> Result, TCtx Context)> Items)
    where TCtx : Context;
