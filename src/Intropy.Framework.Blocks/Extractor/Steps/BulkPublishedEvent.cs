using System.Text.Json;
using System.Text.Json.Serialization;

namespace Intropy.Framework.Blocks.Extractor.Steps;

/// <summary>
/// One CloudEvent as the Dapr SDK's bulk publish sends it: the event's structured-mode JSON, whole.
/// </summary>
/// <remarks>
/// <para>
/// The SDK serializes each bulk entry itself, and gives it the content type
/// <c>application/cloudevents+json</c> only when it is a <see cref="Dapr.CloudEvent"/>; anything
/// else goes as <c>application/json</c> or <c>application/octet-stream</c>. The entries are published
/// raw, so the sidecar does not touch them, but it passes that content type on to the component: Azure
/// Service Bus, for one, sets it on the message, and it is how a consumer that does not use Dapr
/// tells a structured CloudEvent from plain JSON. (RabbitMQ sends every message as
/// <c>text/plain</c>, and a Dapr subscriber reads any content type but a binary one as a
/// CloudEvent.)
/// </para>
/// <para>
/// <see cref="Dapr.CloudEvent"/> has no place for the data, the extensions or, written as-is, the
/// time, so this subclass carries every attribute the formatter wrote except the three the base
/// always writes (source, type, subject) as extension data. The broker then gets the same event a
/// per-item publisher sends.
/// </para>
/// <para>
/// The base's nullable attributes (id, specversion, time, traceparent, tracestate) are left unset,
/// so it omits them and the extension data writes them exactly as the formatter did.
/// </para>
/// </remarks>
internal sealed class BulkPublishedEvent : Dapr.CloudEvent
{
    private const string SourceKey = "source";
    private const string TypeKey = "type";
    private const string SubjectKey = "subject";

    /// <summary>Every attribute but source, type and subject, as the formatter wrote it.</summary>
    [JsonExtensionData]
    public Dictionary<string, JsonElement> Attributes { get; init; } = [];

    /// <summary>Reads an event's structured-mode JSON into the shape the SDK sends whole.</summary>
    /// <param name="structured">The event, encoded by the CloudEvents formatter.</param>
    /// <returns>The entry to bulk publish.</returns>
    internal static BulkPublishedEvent From(ReadOnlyMemory<byte> structured)
    {
        using var document = JsonDocument.Parse(structured);
        var root = document.RootElement;
        var attributes = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
        foreach (var property in root.EnumerateObject())
            if (property.Name is not (SourceKey or TypeKey or SubjectKey))
                attributes[property.Name] = property.Value.Clone();

        return new BulkPublishedEvent
        {
            Source = new Uri(root.GetProperty(SourceKey).GetString()!, UriKind.RelativeOrAbsolute),
            Type = root.GetProperty(TypeKey).GetString()!,
            Subject = root.GetProperty(SubjectKey).GetString()!,
            Attributes = attributes,
        };
    }
}
