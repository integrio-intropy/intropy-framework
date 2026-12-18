namespace Intropy.Framework.Blocks.Extractor;

/// <summary>
/// Context metadata keys a <see cref="DebatchingExtractor{TBatch,TItem,TOutput,TCtx}"/> puts on each
/// item's context. The item's incidents carry the index, key and count too.
/// </summary>
public static class DebatchContextKeys
{
    /// <summary>The item's position in the file, from 0.</summary>
    public const string ItemIndex = "debatch_item_index";

    /// <summary>The item's key (<see cref="DebatchedItem{TItem}.Key"/>), when it has one.</summary>
    public const string ItemKey = "debatch_item_key";

    /// <summary>How many items the file was split into.</summary>
    public const string ItemCount = "debatch_item_count";

    /// <summary>The id the item's CloudEvent is published with: the same on every run of the same
    /// file, so a consumer can tell a republished item from a new one.</summary>
    public const string EventId = "debatch_event_id";
}
