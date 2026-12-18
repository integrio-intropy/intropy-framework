using System.Text;

namespace Intropy.Framework.Hosting.Sweeps;

/// <summary>
/// One item a source port's sweep hands to the component, inside the item's own
/// dependency-injection scope: a file, for a file source (<see cref="FileSweeps.SweptFile"/>).
/// The component handles every kind of item the same way; only the source knows what it is.
/// </summary>
public abstract class SweptItem
{
    private static readonly IReadOnlyDictionary<string, string> NoMetadata = new Dictionary<string, string>();

    /// <summary>Creates an item.</summary>
    /// <param name="id">The item's identity in its source: a file's name.</param>
    /// <param name="port">The source port the item was swept from.</param>
    /// <param name="services">The item's own scope.</param>
    /// <exception cref="ArgumentException"><paramref name="id"/> or <paramref name="port"/> is empty.</exception>
    protected SweptItem(string id, string port, IServiceProvider services)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id);
        ArgumentException.ThrowIfNullOrWhiteSpace(port);
        ArgumentNullException.ThrowIfNull(services);
        Id = id;
        Port = port;
        Services = services;
    }

    /// <summary>The item's identity in its source, for logs, errors and incidents: a file's name.</summary>
    public string Id { get; }

    /// <summary>The source port the item was swept from.</summary>
    public string Port { get; }

    /// <summary>The item's own scope: resolve per-item services (such as the pipeline) here.</summary>
    public IServiceProvider Services { get; }

    /// <summary>What the source records about the item in the pipeline context's metadata, such as
    /// a file's name. The framework adds the source port and the pickup time itself.</summary>
    public virtual IReadOnlyDictionary<string, string> Metadata => NoMetadata;

    /// <summary>What the item is, for its completion span's <c>intropy.item.kind</c>: <c>file</c>,
    /// <c>row</c>, <c>message</c>; <c>item</c> for a source that does not say. A kind of source
    /// written outside the framework overrides it with what its items are, such as <c>message</c> for
    /// a queue's messages, so its completions are counted with the framework's own.</summary>
    protected internal virtual string Kind => "item";

    /// <summary>The delivery attempt this is, counted from 1, for its completion span's
    /// <c>intropy.item.attempt</c>: a source that counts deliveries, such as a queue's delivery
    /// count, overrides it. Null, the default, for an item that is not delivered again (a file, a
    /// row), and the span then has no attempt.</summary>
    protected internal virtual long? Attempt => null;

    /// <summary>Set by the component's handler when it routed a business incident for the item
    /// instead of handling it, so its completion span says <c>rejected</c>.</summary>
    internal bool IncidentRouted { get; set; }

    /// <summary>Set by the component's handler when a pipeline step cancelled the item and said
    /// why, so the item's spans carry the reason.</summary>
    internal string? CancelReason { get; set; }

    /// <summary>Reads the item's content.</summary>
    /// <param name="ct">A cancellation token forwarded to the source.</param>
    public abstract Task<byte[]> ReadAsync(CancellationToken ct = default);

    /// <summary>Reads the item's content as text, decoded with <paramref name="encoding"/> from
    /// the bytes <see cref="ReadAsync"/> returns; empty content reads as <see cref="string.Empty"/>.</summary>
    /// <param name="encoding">The encoding to use to decode the binary content.</param>
    /// <param name="ct">A cancellation token forwarded to the source.</param>
    public async Task<string> ReadTextAsync(Encoding encoding, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(encoding);
        return encoding.GetString(await ReadAsync(ct));
    }
}
