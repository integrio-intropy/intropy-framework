using System.Security.Cryptography;
using System.Text;

namespace Intropy.Framework.Blocks.Extractor;

/// <summary>
/// The stable CloudEvent ids of debatched items: name-based UUIDs (version 8, SHA-256, as RFC 9562
/// describes), so the same name always gives the same id and different names practically never the
/// same one. The ids are letters, digits and dashes, so a claim check can name its payload by them.
/// </summary>
internal static class EventIds
{
    private const char Separator = '\u001f';

    /// <summary>The id of the item at <paramref name="index"/> of a file: the same on every run of
    /// the same file, and different for a file with other content or another name, so a source that
    /// delivers the same file twice publishes its items twice.</summary>
    internal static string ForPosition(string component, string? port, string? fileName, string contentHash,
        int index) =>
        For(string.Join(Separator, "position", component, port ?? "", fileName ?? "", contentHash,
            index.ToString(System.Globalization.CultureInfo.InvariantCulture)));

    /// <summary>The id of an item named by a business key: the same wherever and whenever the key is
    /// seen by this component and port.</summary>
    internal static string ForKey(string component, string? port, string key) =>
        For(string.Join(Separator, "key", component, port ?? "", key));

    /// <summary>The SHA-256 hash of <paramref name="content"/>, as lowercase hex.</summary>
    internal static string HashOf(ReadOnlySpan<byte> content) =>
        Convert.ToHexStringLower(SHA256.HashData(content));

    private static string For(string name)
    {
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(Encoding.UTF8.GetBytes(name), hash);
        var bytes = hash[..16];
        bytes[6] = (byte)((bytes[6] & 0x0F) | 0x80); // version 8
        bytes[8] = (byte)((bytes[8] & 0x3F) | 0x80); // RFC 9562 variant
        return new Guid(bytes, bigEndian: true).ToString("D");
    }
}
