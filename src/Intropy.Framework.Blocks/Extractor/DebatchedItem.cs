namespace Intropy.Framework.Blocks.Extractor;

/// <summary>
/// One item a <see cref="DebatchingExtractor{TBatch,TItem,TOutput,TCtx}"/> split a file into, with
/// what it knows about the item beyond its value.
/// </summary>
/// <remarks>
/// A problem found while splitting that belongs to one item, such as a segment that does not parse,
/// travels on <paramref name="Value"/> itself (an errors list on the item type, say), so the
/// validator fails that item and the rest go on.
/// </remarks>
/// <param name="Value">The item.</param>
/// <param name="Key">A name for the item a person can find it by in the file, such as a message
/// reference; put on the item's context and on its incidents. Optional.</param>
/// <param name="Metadata">Entries added to the item's context over the file's. Optional.</param>
/// <typeparam name="TItem">The item type.</typeparam>
public sealed record DebatchedItem<TItem>(
    TItem Value,
    string? Key = null,
    IReadOnlyDictionary<string, string>? Metadata = null);
