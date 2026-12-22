using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Text.RegularExpressions;
using Dapr.Client;
using Intropy.Framework.Adapters.Common;

namespace Intropy.Framework.Adapters.File;

/// <summary>
/// The shared Dapr-binding implementation behind <see cref="LocalFileAdapter"/>,
/// <see cref="SftpAdapter"/>, <see cref="SmbAdapter"/>, and <see cref="AzureBlobStorageAdapter"/>: the binding operation
/// constants, the span around each Dapr call (named <c>{operation} {binding}</c>, with the
/// binding, path and size as attributes), regex filtering, and the shared
/// request/response flow. Each adapter supplies only what genuinely varies: the file-name
/// metadata key, path combination, list-request building/list-response parsing, and any extra
/// per-operation metadata.
/// </summary>
/// <remarks>
/// <para>
/// The class is deliberately a dead end for consumers: it has an internal constructor and the
/// members the framework adapters override are internal, so a custom adapter cannot derive from
/// it. Custom adapters implement <see cref="IFileAdapter"/> directly (or plug in through the
/// <c>AddFileAdapter</c> factory overload).
/// </para>
/// </remarks>
public abstract class DaprBindingFileAdapter : IFileAdapter
{
    internal const string ListOperation = "list";
    internal const string GetOperation = "get";
    internal const string CreateOperation = "create";
    internal const string DeleteOperation = "delete";

    /// <summary>The response metadata key under which a binding names the server it reached. Part of
    /// the Intropy file binding contract; Dapr's own bindings do not send it.</summary>
    internal const string ServerAddressMetadataKey = "serverAddress";

    private readonly FileAdapterOptions _options;

    internal DaprBindingFileAdapter(DaprClient daprClient, FileAdapterOptions options)
    {
        DaprClient = daprClient ?? throw new ArgumentNullException(nameof(daprClient));
        _options = options ?? throw new ArgumentNullException(nameof(options));
    }

    /// <summary>The Dapr client every binding call goes through.</summary>
    internal DaprClient DaprClient { get; }

    /// <summary>The adapter's configured binding name, base path, and optional listing regex.</summary>
    internal FileAdapterOptions Options => _options;

    /// <summary>The adapter's kind on its spans (<c>intropy.file.adapter</c>): <c>local</c>,
    /// <c>sftp</c>, <c>smb</c> or <c>azure_blob</c>.</summary>
    internal abstract string AdapterKind { get; }

    /// <summary>The metadata key carrying the file path in get/create/delete requests, and the
    /// base path in <see cref="LocalFileAdapter"/>/<see cref="SftpAdapter"/>/<see cref="SmbAdapter"/> list requests.</summary>
    internal abstract string FileNameMetadataKey { get; }

    /// <summary>Joins a base path and a file name with the adapter's own semantics
    /// (the repository's Unix-style path, <see cref="Path.Combine(string, string)"/>, or a
    /// normalized blob name).</summary>
    internal abstract string CombinePath(string basePath, string fileName);

    /// <summary>Builds the list request. The default puts the configured base path under
    /// <see cref="FileNameMetadataKey"/>; adapters whose binding takes the prefix in the request
    /// body override this.</summary>
    internal virtual BindingRequest BuildListRequest() =>
        new(_options.DaprBindingName, ListOperation)
            { Metadata = { [FileNameMetadataKey] = _options.BasePath } };

    /// <summary>Parses a list response into files, with what the binding reports about them (no
    /// regex filtering yet).</summary>
    internal abstract List<FileEntry> ParseListResponse(BindingResponse response);

    /// <summary>Adds adapter-specific metadata to a get request, beyond the file path.</summary>
    internal virtual void AddGetMetadata(Dictionary<string, string> metadata)
    {
    }

    /// <summary>Adds adapter-specific metadata to a delete request, beyond the file path.</summary>
    internal virtual void AddDeleteMetadata(Dictionary<string, string> metadata)
    {
    }

    /// <summary>Whether a failed create still left <paramref name="content"/> at
    /// <paramref name="path"/>, so the write is done. The default is no: bindings that overwrite
    /// never refuse a write because the file is there.</summary>
    internal virtual Task<bool> IsAlreadyWrittenAsync(string path, byte[] content, Activity? activity,
        CancellationToken ct) =>
        Task.FromResult(false);

    /// <inheritdoc/>
    public Task<List<FileEntry>> ListAsync(CancellationToken ct = default) =>
        TraceAsync(ListOperation, async activity =>
        {
            activity?.SetTag("file.directory", _options.BasePath);
            var response = await InvokeAsync(BuildListRequest(), activity, ct);

            var files = ParseListResponse(response);
            activity?.SetTag("intropy.file.listed", files.Count);

            if (_options.FileNameRegex is not null)
                files = FilterFiles(files, _options.FileNameRegex);
            // Listed but filtered out is the usual answer to "why wasn't my file picked up?".
            activity?.SetTag("intropy.file.matched", files.Count);

            return files;
        }, ct);

    /// <inheritdoc/>
    public async Task<byte[]> GetContentAsync(string fileName, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(fileName);

        return await TraceAsync(GetOperation, async activity =>
        {
            var request = BuildPathRequest(GetOperation, _options.BasePath, fileName, activity);
            AddGetMetadata(request.Metadata);
            var response = await InvokeAsync(request, activity, ct);
            var content = Unwrap(response.Data);
            activity?.SetTag("file.size", content.Length);
            return content;
        }, ct);
    }

    /// <inheritdoc/>
    public async Task WriteAsync(string fileName, byte[] content, string? basePathOverride = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(fileName);
        ArgumentNullException.ThrowIfNull(content);

        await TraceAsync(CreateOperation, async activity =>
        {
            var request = BuildPathRequest(CreateOperation, basePathOverride ?? _options.BasePath, fileName, activity);
            request.Data = content;
            activity?.SetTag("file.size", content.Length);
            try
            {
                await InvokeAsync(request, activity, ct);
            }
            catch (Exception) when (!ct.IsCancellationRequested)
            {
                // A retried write whose first attempt landed: the file is there, with this content.
                if (!await IsAlreadyWrittenAsync(request.Metadata[FileNameMetadataKey], content, activity, ct))
                    throw;
                activity?.SetTag("intropy.file.already_written", true);
            }
            return true;
        }, ct);
    }

    /// <inheritdoc/>
    public async Task DeleteAsync(string fileName, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(fileName);

        await TraceAsync(DeleteOperation, async activity =>
        {
            var request = BuildPathRequest(DeleteOperation, _options.BasePath, fileName, activity);
            AddDeleteMetadata(request.Metadata);
            await InvokeAsync(request, activity, ct);
            return true;
        }, ct);
    }

    /// <summary>Runs one binding operation inside its span, <c>{operation} {binding}</c>, and marks
    /// the span as failed when it throws.</summary>
    internal async Task<T> TraceAsync<T>(string operation, Func<Activity?, Task<T>> invoke, CancellationToken ct)
    {
        using var activity = ActivitySourceProvider.ActivitySource.StartActivity($"{operation} {_options.DaprBindingName}");
        activity?.SetTag("intropy.file.adapter", AdapterKind);
        activity?.SetTag("intropy.file.binding", _options.DaprBindingName);
        activity?.SetTag("intropy.file.operation", operation);

        try
        {
            return await invoke(activity);
        }
        catch (Exception e)
        {
            RecordFailure(activity, e, ct);
            throw;
        }
    }

    /// <summary>Calls the binding, and tags the span with the server it reached when the binding says
    /// so (<c>server.address</c>). The address lives in the Dapr component, so only the binding knows
    /// it. No other response metadata reaches the span.</summary>
    internal async Task<BindingResponse> InvokeAsync(BindingRequest request, Activity? activity, CancellationToken ct)
    {
        var response = await DaprClient.InvokeBindingAsync(request, ct);
        if (response?.Metadata is { } metadata
            && metadata.TryGetValue(ServerAddressMetadataKey, out var address)
            && !string.IsNullOrWhiteSpace(address))
            activity?.SetTag("server.address", address);
        return response!;
    }

    internal BindingRequest BuildPathRequest(string operation, string basePath, string fileName, Activity? activity)
    {
        var path = CombinePath(basePath, fileName);
        activity?.SetTag("file.name", fileName);
        activity?.SetTag("file.path", path);
        return new BindingRequest(_options.DaprBindingName, operation) { Metadata = { [FileNameMetadataKey] = path } };
    }

    /// <summary>Marks the operation's span as failed. A cancellation the caller requested is a
    /// clean stop, not a failure of the operation, and leaves the span as it is.</summary>
    private static void RecordFailure(Activity? activity, Exception e, CancellationToken ct)
    {
        if (activity is null || (e is OperationCanceledException && ct.IsCancellationRequested))
            return;

        activity.AddException(e);
        activity.SetTag("error.type", e.GetType().FullName);
        activity.SetStatus(ActivityStatusCode.Error, e.Message);
    }

    /// <summary>The array behind the response's protobuf <c>ByteString</c>, which spans exactly the
    /// file, rather than a copy of it: for a large file that copy is the size of the file again.
    /// Copies only when the memory is not a whole array. The same rule as
    /// <c>Intropy.Framework.Core.Common.PayloadBytes</c>, which this package does not reference.</summary>
    private static byte[] Unwrap(ReadOnlyMemory<byte> data) =>
        MemoryMarshal.TryGetArray(data, out var segment)
        && segment.Array is { } array
        && segment.Offset == 0
        && segment.Count == array.Length
            ? array
            : data.ToArray();

    private static List<FileEntry> FilterFiles(List<FileEntry> files, Regex regex) =>
        files.Where(file => regex.IsMatch(file.Name)).ToList();
}
