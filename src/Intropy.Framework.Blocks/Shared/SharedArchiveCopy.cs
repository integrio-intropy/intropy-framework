namespace Intropy.Framework.Blocks.Shared;

/// <summary>
/// The archive copy of one received payload that several items were split from, such as the items
/// of one debatched file: written at most once, by the first item that raises an incident, and
/// reused by the rest. Every item then names the same copy.
/// </summary>
/// <remarks>
/// The copy is written under the received payload's own context, so its key is the payload's, not
/// any one item's. A write that fails is not remembered: the item that asked gets the failure (and
/// becomes a technical failure, so the payload is kept), and the next item tries again.
/// </remarks>
internal sealed class SharedArchiveCopy(ArchivePolicy policy, Context received, ReadOnlyMemory<byte> payload)
    : IDisposable
{
    private readonly SemaphoreSlim _gate = new(1, 1);
    private string? _key;

    internal ArchivePolicy Policy => policy;

    internal ReadOnlyMemory<byte> Payload => payload;

    /// <summary>The copy's key, written now if no item has written it yet. Also puts the key on
    /// <paramref name="item"/> (<see cref="ArchiveContextKeys.Ref"/>).</summary>
    internal async Task<string> KeyFor(Context item, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(item);
        string key;
        await _gate.WaitAsync(ct);
        try
        {
            if (_key is { } written)
            {
                key = written;
                ArchiveWriter.Tag(System.Diagnostics.Activity.Current, policy, key);
            }
            else
            {
                key = _key = await ArchiveWriter.WriteAsync(policy, received, payload, ct);
            }
        }
        finally
        {
            _gate.Release();
        }

        item.Metadata[ArchiveContextKeys.Ref] = key;
        return key;
    }

    /// <inheritdoc/>
    public void Dispose() => _gate.Dispose();
}
