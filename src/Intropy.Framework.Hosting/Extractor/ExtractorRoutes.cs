using Intropy.Framework.Blocks.Extractor;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Hosting.Sweeps;

namespace Intropy.Framework.Hosting.Extractor;

/// <summary>
/// The routes of an extractor: which pipeline an item goes through, by the source port the framework
/// swept it from. Each port carries one kind of data, and each route's pipeline is typed on its own
/// data; the context type is the extractor's. The counterpart of a Transactional Integration's send
/// routes.
/// </summary>
/// <remarks>
/// <code>
/// routes =&gt; routes
///     .On&lt;OrderFile, OrderPublished&gt;(["orders-se", "orders-no"], (builder, sp) =&gt; builder...)
///     .On&lt;InvoiceFile, InvoicePublished&gt;(["invoices-in"], (builder, sp) =&gt; builder...)
/// </code>
/// <para>
/// Each source port is handled by exactly one route. An extractor either has one route for every
/// port (<see cref="OnAny{TInput,TOutput}"/> or <see cref="OnAnyBatch{TBatch,TItem,TOutput}"/>) or
/// routes by port, not both; the registration rejects the mix, a port routed twice, and a port no
/// route handles. A route publishes one event per file (<c>On</c>) or splits each file into items
/// and publishes one event per item (<c>OnBatch</c>).
/// </para>
/// <para>
/// Each route's pipeline is built for one port at a time: it stamps the port on every event it
/// publishes (the <see cref="CloudEventExtensionKeys.SourcePort"/> extension) and keeps its
/// idempotency records per port unless it shares them
/// (<see cref="ExtractorBuilder{TInput,TOutput,TCtx}.WithIdempotency"/>).
/// </para>
/// </remarks>
/// <typeparam name="TCtx">The extractor's context type.</typeparam>
public sealed class ExtractorRoutes<TCtx> where TCtx : Context
{
    private readonly List<ExtractorRoute<TCtx>> _routes = [];

    /// <summary>Runs the items of <paramref name="ports"/> through a pipeline.</summary>
    /// <param name="ports">The source ports whose items this route handles, matched exactly on
    /// what the framework records from the sweep.</param>
    /// <param name="configurePipeline">Configures the route's pipeline builder, given the item's
    /// scope — the same shape as <c>AddExtractor</c>'s.</param>
    /// <typeparam name="TInput">The route's deserialized input.</typeparam>
    /// <typeparam name="TOutput">The route's published payload.</typeparam>
    /// <returns>The routes, for chaining.</returns>
    /// <exception cref="ArgumentException">No port is given, or a port is null or whitespace.</exception>
    public ExtractorRoutes<TCtx> On<TInput, TOutput>(
        string[] ports,
        Func<ExtractorBuilder<TInput, TOutput, TCtx>, IServiceProvider, ExtractorBuilder<TInput, TOutput, TCtx>> configurePipeline)
    {
        ArgumentNullException.ThrowIfNull(ports);
        if (ports.Length == 0)
            throw new ArgumentException("A route names at least one source port; use OnAny for every port.",
                nameof(ports));
        ArgumentNullException.ThrowIfNull(configurePipeline);

        _routes.Add(new DeclaredExtractorRoute<TInput, TOutput, TCtx>(new PortMatch(ports), configurePipeline));
        return this;
    }

    /// <summary>Runs every item, from any source port, through one pipeline: the same data,
    /// received in several places.</summary>
    /// <param name="configurePipeline">Configures the pipeline builder, given the item's scope — the
    /// same shape as <c>AddExtractor</c>'s.</param>
    /// <typeparam name="TInput">The deserialized input.</typeparam>
    /// <typeparam name="TOutput">The published payload.</typeparam>
    /// <returns>The routes, for chaining.</returns>
    public ExtractorRoutes<TCtx> OnAny<TInput, TOutput>(
        Func<ExtractorBuilder<TInput, TOutput, TCtx>, IServiceProvider, ExtractorBuilder<TInput, TOutput, TCtx>> configurePipeline)
    {
        ArgumentNullException.ThrowIfNull(configurePipeline);
        _routes.Add(new DeclaredExtractorRoute<TInput, TOutput, TCtx>(null, configurePipeline));
        return this;
    }

    /// <summary>
    /// Splits each file of <paramref name="ports"/> into items and publishes one event per item
    /// (<see cref="DebatchingExtractor{TBatch,TItem,TOutput,TCtx}"/>). The same port rules apply as
    /// for <see cref="On{TInput,TOutput}"/>, and the two can be mixed for different ports.
    /// </summary>
    /// <remarks>
    /// The items' results fold into the file's: a file with an item not done — a technical failure,
    /// or a business failure to be tried again — is kept for the next run, and its items are published
    /// again with the same event ids. A file whose items are all done is completed.
    /// </remarks>
    /// <param name="ports">The source ports whose files this route handles.</param>
    /// <param name="configurePipeline">Configures the route's pipeline builder, given the file's
    /// scope.</param>
    /// <typeparam name="TBatch">The file, deserialized.</typeparam>
    /// <typeparam name="TItem">One item of the file.</typeparam>
    /// <typeparam name="TOutput">The published payload of one item.</typeparam>
    /// <returns>The routes, for chaining.</returns>
    /// <exception cref="ArgumentException">No port is given, or a port is null or whitespace.</exception>
    public ExtractorRoutes<TCtx> OnBatch<TBatch, TItem, TOutput>(
        string[] ports,
        Func<DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx>, IServiceProvider,
            DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx>> configurePipeline)
    {
        ArgumentNullException.ThrowIfNull(ports);
        if (ports.Length == 0)
            throw new ArgumentException("A route names at least one source port; use OnAnyBatch for every port.",
                nameof(ports));
        ArgumentNullException.ThrowIfNull(configurePipeline);

        _routes.Add(new DeclaredBatchExtractorRoute<TBatch, TItem, TOutput, TCtx>(new PortMatch(ports),
            configurePipeline));
        return this;
    }

    /// <summary>Splits every file, from any source port, into items and publishes one event per item,
    /// through one pipeline (see <see cref="OnBatch{TBatch,TItem,TOutput}"/>).</summary>
    /// <param name="configurePipeline">Configures the pipeline builder, given the file's scope.</param>
    /// <typeparam name="TBatch">The file, deserialized.</typeparam>
    /// <typeparam name="TItem">One item of the file.</typeparam>
    /// <typeparam name="TOutput">The published payload of one item.</typeparam>
    /// <returns>The routes, for chaining.</returns>
    public ExtractorRoutes<TCtx> OnAnyBatch<TBatch, TItem, TOutput>(
        Func<DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx>, IServiceProvider,
            DebatchingExtractorBuilder<TBatch, TItem, TOutput, TCtx>> configurePipeline)
    {
        ArgumentNullException.ThrowIfNull(configurePipeline);
        _routes.Add(new DeclaredBatchExtractorRoute<TBatch, TItem, TOutput, TCtx>(null, configurePipeline));
        return this;
    }

    /// <summary>The declared routes, in declaration order.</summary>
    internal IReadOnlyList<ExtractorRoute<TCtx>> Routes => _routes;
}
