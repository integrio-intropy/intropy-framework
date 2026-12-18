using Intropy.Framework.Blocks.Extractor;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Core.Configuration;
using Intropy.Framework.Hosting.Common;
using Intropy.Framework.Hosting.Sweeps;
using Intropy.Framework.Hosting.Jobs;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Hosting.Extractor;

/// <summary>
/// Registers an extractor: the pipeline, built per item with
/// <see cref="ExtractorBuilder{TInput,TOutput,TCtx}"/>, and the job that runs each source item
/// through it, run by <see cref="ComponentHostExtensions.RunComponentAsync"/> once or on triggers.
/// </summary>
public static class ExtractorServiceCollectionExtensions
{
    /// <summary>
    /// Registers one extractor component for sweep processing, run as a job by
    /// <see cref="ComponentHostExtensions.RunComponentAsync"/>. Only one extractor component may be
    /// registered per service provider.
    /// </summary>
    /// <remarks>
    /// The pipeline is built in each item's own scope, so steps resolved from the provider passed to
    /// <paramref name="configurePipeline"/> may be scoped. Before any item is listed, the job builds
    /// the pipeline once, so a missing registration fails the run once. Caller-owned: the component
    /// identity (<c>AddIntropyFramework</c>), logging, <c>DaprClient</c>, the platform-service
    /// clients, the process steps, and the source port (<c>AddSourcePort</c>).
    /// </remarks>
    /// <typeparam name="TInput">The deserialized input.</typeparam>
    /// <typeparam name="TOutput">The published payload.</typeparam>
    /// <typeparam name="TCtx">The pipeline context.</typeparam>
    /// <param name="services">The service collection to add services to.</param>
    /// <param name="configurePipeline">Configures the pipeline builder, given the item's scope.</param>
    /// <param name="contextFactory">Creates the context for each source item.</param>
    /// <param name="configureJob">Optional runner settings: the job name (default: the component
    /// name) and the sidecar timeouts.</param>
    /// <param name="configureOptions">Optional extractor settings: the claim check. Applied over
    /// anything configuration supplied.</param>
    public static IServiceCollection AddExtractor<TInput, TOutput, TCtx>(
        this IServiceCollection services,
        Func<ExtractorBuilder<TInput, TOutput, TCtx>, IServiceProvider, ExtractorBuilder<TInput, TOutput, TCtx>> configurePipeline,
        ContextFactory<TCtx> contextFactory,
        Action<JobOptions>? configureJob = null,
        Action<ExtractorOptions>? configureOptions = null) where TCtx : Context
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configurePipeline);
        ArgumentNullException.ThrowIfNull(contextFactory);
        ComponentRegistration.EnsureNoOther(services, "extractor");
        return AddExtractorCore(services, configurePipeline, contextFactory, configureJob, configureOptions);
    }

    /// <summary>
    /// Registers one extractor component whose pipelines use the base <see cref="Context"/>. See
    /// <see cref="AddExtractor{TInput,TOutput,TCtx}(IServiceCollection,
    /// Func{ExtractorBuilder{TInput,TOutput,TCtx}, IServiceProvider, ExtractorBuilder{TInput,TOutput,TCtx}},
    /// ContextFactory{TCtx}, Action{JobOptions}?, Action{ExtractorOptions}?)"/>; the context factory — plain
    /// <see cref="Context"/> records for each source item — is provided for you.
    /// </summary>
    /// <typeparam name="TInput">The deserialized input.</typeparam>
    /// <typeparam name="TOutput">The published payload.</typeparam>
    /// <param name="services">The service collection to add services to.</param>
    /// <param name="configurePipeline">Configures the pipeline builder, given the item's scope.</param>
    /// <param name="configureJob">Optional runner settings: the job name (default: the component
    /// name) and the sidecar timeouts.</param>
    /// <param name="configureOptions">Optional extractor settings: the claim check. Applied over
    /// anything configuration supplied.</param>
    public static IServiceCollection AddExtractor<TInput, TOutput>(
        this IServiceCollection services,
        Func<ExtractorBuilder<TInput, TOutput, Context>, IServiceProvider, ExtractorBuilder<TInput, TOutput, Context>> configurePipeline,
        Action<JobOptions>? configureJob = null,
        Action<ExtractorOptions>? configureOptions = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configurePipeline);
        ComponentRegistration.EnsureNoOther(services, "extractor");
        return AddExtractorCore(services, configurePipeline,
            static (metadata, isRetry) => new Context(metadata, isRetry), configureJob, configureOptions);
    }

    /// <typeparam name="TInput">The deserialized input.</typeparam>
    /// <typeparam name="TOutput">The published payload.</typeparam>
    /// <typeparam name="TCtx">The pipeline context.</typeparam>
    /// <param name="services">The service collection to add services to.</param>
    /// <param name="configuration">The section holding the extractor's values — its
    /// <c>SourcePort</c> key names the port to sweep. Each value only sets what the definition does
    /// not; the factory's definition wins for everything it sets.</param>
    /// <param name="factory">Builds the definition the code owns — the pipeline, the context
    /// factory — and overrides anything configuration set. Leave a member unset (null) to let the
    /// configuration provide it.</param>
    /// <returns>The service collection, for chaining.</returns>
    /// <exception cref="InvalidOperationException">The definition is incomplete after both
    /// configuration and the factory have run, or an extractor is already registered.</exception>
    public static IServiceCollection AddExtractor<TInput, TOutput, TCtx>(this IServiceCollection services,
        IConfiguration configuration, Func<ExtractorDefinition<TInput, TOutput, TCtx>> factory)
        where TCtx : Context =>
        services.AddExtractor(ExtractorDefinition<TInput, TOutput, TCtx>.BoundTo(configuration, factory));

    /// <summary>
    /// Registers one extractor component described by a <paramref name="definition"/>: the pipeline,
    /// the source port, the context factory and the runner settings in one object, validated at
    /// registration so a misconfigured component fails at startup with the member that is wrong —
    /// not on the first item. See <see cref="ExtractorDefinition{TInput,TOutput,TCtx}"/>.
    /// </summary>
    /// <remarks>
    /// The pipeline is built in each item's own scope, so steps resolved from the provider passed to
    /// the definition's <see cref="ExtractorDefinition{TInput,TOutput,TCtx}.Pipeline"/> may be
    /// scoped. Before any item is listed, the job builds the pipeline once, so a missing
    /// registration fails the run once. Caller-owned: the component identity
    /// (<c>AddIntropyFramework</c>), logging, <c>DaprClient</c>, and the platform-service clients.
    /// Only one extractor component may be registered per service provider.
    /// </remarks>
    /// <typeparam name="TInput">The deserialized input.</typeparam>
    /// <typeparam name="TOutput">The published payload.</typeparam>
    /// <typeparam name="TCtx">The pipeline context.</typeparam>
    /// <param name="services">The service collection to add services to.</param>
    /// <param name="definition">The extractor description, validated at registration.</param>
    /// <exception cref="InvalidOperationException">The definition is incomplete, or an extractor is
    /// already registered.</exception>
    public static IServiceCollection AddExtractor<TInput, TOutput, TCtx>(
        this IServiceCollection services, ExtractorDefinition<TInput, TOutput, TCtx> definition) where TCtx : Context
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(definition);
        // Validate everything before any registration: a rejected definition leaves no marker behind.
        var pipeline = definition.Validate();
        var contextFactory = definition.ResolveContextFactory();
        ComponentRegistration.EnsureNoOther(services, "extractor");
        if (definition.Source is { } source)
            services.AddSourcePort(source);
        else if (definition.SourcePort is { } port)
            services.AddSourcePort(port, definition.Completion);
        return AddExtractorCore(services, pipeline, contextFactory, definition.ConfigureJob,
            definition.Configure);
    }

    /// <summary>
    /// Registers one extractor component with routes: <paramref name="configureSources"/> declares
    /// the source ports it sweeps, and <paramref name="configureRoutes"/> which pipeline each port's
    /// items go through. Validated at registration, so a misdeclared extractor fails at startup.
    /// </summary>
    /// <remarks>
    /// The ports are swept one after another, in declaration order; a port that fails does not stop
    /// the others, but the run still fails. Each route's pipeline is built for one port at a time, in
    /// each item's own scope: it stamps the port on every event it publishes (the
    /// <see cref="CloudEventExtensionKeys.SourcePort"/> extension) and keeps its idempotency records
    /// per port unless it shares them (<see cref="IdempotencyScope"/>). Before any item is listed,
    /// the job builds each port's pipeline once, so a missing registration fails the run once.
    /// Caller-owned: the component identity (<c>AddIntropyFramework</c>), logging, <c>DaprClient</c>,
    /// the platform-service clients, the process steps, and whatever each port's kind of source
    /// needs (a file port's file adapter, keyed by the port name). Do not call <c>AddSourcePort</c>: the sources declare the ports. Only one extractor
    /// component may be registered per service provider.
    /// </remarks>
    /// <typeparam name="TCtx">The context type shared by every route's pipeline.</typeparam>
    /// <param name="services">The service collection to add services to.</param>
    /// <param name="configureSources">Declares the source ports and their completions.</param>
    /// <param name="configureRoutes">Declares the routes.</param>
    /// <param name="contextFactory">Creates the context for each source item.</param>
    /// <param name="configureJob">Optional runner settings: the job name (default: the component
    /// name) and the sidecar timeouts.</param>
    /// <returns>The service collection, for chaining.</returns>
    /// <exception cref="InvalidOperationException">No source or route is declared; a route for every
    /// item is combined with other routes; a route names an undeclared port, a port is routed twice
    /// or not at all; a source port or an extractor is already registered.</exception>
    /// <param name="configureOptions">Optional extractor settings: the claim check. Applied over
    /// anything configuration supplied.</param>
    public static IServiceCollection AddExtractor<TCtx>(this IServiceCollection services,
        Action<Sources> configureSources, Action<ExtractorRoutes<TCtx>> configureRoutes,
        ContextFactory<TCtx> contextFactory, Action<JobOptions>? configureJob = null,
        Action<ExtractorOptions>? configureOptions = null) where TCtx : Context
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configureSources);
        ArgumentNullException.ThrowIfNull(configureRoutes);
        ArgumentNullException.ThrowIfNull(contextFactory);
        // Everything that can fail runs before any registration: a rejected declaration leaves nothing behind.
        var sources = new Sources();
        configureSources(sources);
        var routes = new ExtractorRoutes<TCtx>();
        configureRoutes(routes);
        sources.EnsureRoutedBy([.. routes.Routes.Select(r => r.Match)], "Extractor");
        ComponentRegistration.EnsureSingleKind(services, "extractor");
        SourcePortServiceCollectionExtensions.AddSourcePorts(services, sources.Ports);
        ComponentRegistration.MarkRegistered(services, "extractor");

        // Startup guarantees exactly one route per port.
        var declared = routes.Routes.ToList();
        return AddJob(services, port => declared.Single(r => r.Match is null || r.Match.Matches(port.Name)),
            contextFactory, configureJob, configureOptions);
    }

    /// <summary>
    /// Registers one extractor component with routes, whose pipelines use the base
    /// <see cref="Context"/>. See
    /// <see cref="AddExtractor{TCtx}(IServiceCollection, Action{Sources}, Action{ExtractorRoutes{TCtx}}, ContextFactory{TCtx}, Action{JobOptions}?, Action{ExtractorOptions}?)"/>;
    /// the context factory — plain <see cref="Context"/> records for each source item — is provided
    /// for you.
    /// </summary>
    /// <param name="services">The service collection to add services to.</param>
    /// <param name="configureSources">Declares the source ports and their completions.</param>
    /// <param name="configureRoutes">Declares the routes.</param>
    /// <param name="configureJob">Optional runner settings: the job name (default: the component
    /// name) and the sidecar timeouts.</param>
    /// <returns>The service collection, for chaining.</returns>
    /// <param name="configureOptions">Optional extractor settings: the claim check. Applied over
    /// anything configuration supplied.</param>
    public static IServiceCollection AddExtractor(this IServiceCollection services,
        Action<Sources> configureSources, Action<ExtractorRoutes<Context>> configureRoutes,
        Action<JobOptions>? configureJob = null, Action<ExtractorOptions>? configureOptions = null) =>
        services.AddExtractor(configureSources, configureRoutes,
            static (metadata, isRetry) => new Context(metadata, isRetry), configureJob, configureOptions);

    // Without routes: the one registered pipeline handles every item.
    private static IServiceCollection AddExtractorCore<TInput, TOutput, TCtx>(
        IServiceCollection services,
        Func<ExtractorBuilder<TInput, TOutput, TCtx>, IServiceProvider, ExtractorBuilder<TInput, TOutput, TCtx>> configurePipeline,
        ContextFactory<TCtx> contextFactory,
        Action<JobOptions>? configureJob,
        Action<ExtractorOptions>? configureOptions) where TCtx : Context
    {
        services.AddScoped(provider => BuildPipeline(provider, configurePipeline));
        var route = new RegisteredExtractorRoute<TInput, TOutput, TCtx>();
        return AddJob(services, _ => route, contextFactory, configureJob, configureOptions);
    }

    private static IServiceCollection AddJob<TCtx>(IServiceCollection services,
        Func<SourcePort, ExtractorRoute<TCtx>> routeFor, ContextFactory<TCtx> contextFactory,
        Action<JobOptions>? configureJob, Action<ExtractorOptions>? configureOptions) where TCtx : Context
    {
        // Resolved and validated here, at registration, so a threshold that could never be met fails
        // before the job exists rather than on the first oversized payload.
        var options = new ExtractorOptions();
        configureOptions?.Invoke(options);
        options.EnsureValidClaimCheckThreshold(nameof(configureOptions));
        services.AddSingleton(options);

        services.AddScoped(provider => new ExtractorJob<TCtx>(provider,
            provider.GetRequiredService<FrameworkOptions>(), routeFor, contextFactory,
            provider.GetRequiredService<ILoggerFactory>()));
        services.AddJob<ExtractorJob<TCtx>>(configureJob);
        return services;
    }

    private static Extractor<TInput, TOutput, TCtx> BuildPipeline<TInput, TOutput, TCtx>(IServiceProvider provider,
        Func<ExtractorBuilder<TInput, TOutput, TCtx>, IServiceProvider, ExtractorBuilder<TInput, TOutput, TCtx>> configurePipeline)
        where TCtx : Context
    {
        var componentName = provider.GetService<FrameworkOptions>()?.ComponentName ??
            throw new InvalidOperationException(
                "Extractor composition failed: no component identity is registered. Call AddIntropyFramework.");
        try
        {
            var builder = ExtractorBuilder<TInput, TOutput, TCtx>.Create($"{componentName}.Process", provider);
            // The claim check and the archive go on after the component's own configuration: they
            // are the deployment's decision, not the pipeline's, and a component never mentions them.
            return ExtractorClaimCheck.Apply(configurePipeline(builder, provider), provider)
                .WithArchive(ArchiveStoreServiceCollectionExtensions.PolicyFor(provider))
                .Build();
        }
        catch (InvalidOperationException error)
        {
            throw new InvalidOperationException($"Extractor '{componentName}' composition failed: {error.Message}", error);
        }
    }
}
