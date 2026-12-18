using System.Globalization;
using Azure.Core;
using Azure.Identity;
using Azure.Messaging.ServiceBus;
using Intropy.Framework.Adapters.File;
using Intropy.Framework.Hosting.Sweeps;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Intropy.Framework.Adapters.ServiceBus;

/// <summary>
/// Registers a Service Bus queue or subscription as a source port: each run of the component (a job)
/// receives its messages and hands each to the component's pipeline as one item, the way a file
/// port hands over each file.
/// </summary>
public static class ServiceBusSourceServiceCollectionExtensions
{
    private static readonly string[] Settings =
    [
        nameof(ServiceBusSourceOptions.Kind), nameof(ServiceBusSourceOptions.FullyQualifiedNamespace),
        nameof(ServiceBusSourceOptions.ConnectionString), nameof(ServiceBusSourceOptions.QueueName),
        nameof(ServiceBusSourceOptions.TopicName), nameof(ServiceBusSourceOptions.SubscriptionName),
        nameof(ServiceBusSourceOptions.ReceiveBatchSize), nameof(ServiceBusSourceOptions.MaxWaitTime),
        nameof(ServiceBusSourceOptions.MaxMessagesPerRun), nameof(ServiceBusSourceOptions.LockRenewalThreshold)
    ];

    /// <summary>
    /// Registers the Service Bus source of <paramref name="port"/>, configured from
    /// <paramref name="section"/> (conventionally <c>Ports:&lt;port&gt;</c>) and keyed by the port
    /// name: the Service Bus counterpart of a port's file adapter. Declare the port as a
    /// <see cref="ServiceBusSourcePort"/> (the sources' <c>Port(new ServiceBusSourcePort(port))</c>),
    /// or use <see cref="AddServiceBusSourcePort"/>, which does both.
    /// </summary>
    /// <example>
    /// <code>
    /// services.AddServiceBusSource("orders", configuration.GetSection("Ports:orders"));
    /// </code>
    /// </example>
    /// <param name="services">The service collection to add services to.</param>
    /// <param name="port">The port name, as declared in the system's topology.</param>
    /// <param name="section">The port's settings (<see cref="ServiceBusSourceOptions"/>).</param>
    /// <returns>The service collection.</returns>
    /// <exception cref="InvalidOperationException">The settings are invalid, or a Service Bus source
    /// is already registered for the port.</exception>
    public static IServiceCollection AddServiceBusSource(this IServiceCollection services, string port,
        IConfigurationSection section)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(port);
        ArgumentNullException.ThrowIfNull(section);
        return services.AddServiceBusSource(port, Bind(section, port));
    }

    /// <summary>Registers the Service Bus source of <paramref name="port"/> with options given in
    /// code. See <see cref="AddServiceBusSource(IServiceCollection, string, IConfigurationSection)"/>.</summary>
    /// <remarks>
    /// The port's <see cref="ServiceBusReceiver"/> is registered keyed by the port name, and its
    /// client is created on first use: building the service provider connects to nothing. A test
    /// replaces the receiver by registering its own, keyed by the port name, after this call.
    /// </remarks>
    /// <param name="services">The service collection to add services to.</param>
    /// <param name="port">The port name, as declared in the system's topology.</param>
    /// <param name="options">The port's settings.</param>
    /// <returns>The service collection.</returns>
    /// <exception cref="InvalidOperationException">The settings are invalid, or a Service Bus source
    /// is already registered for the port.</exception>
    public static IServiceCollection AddServiceBusSource(this IServiceCollection services, string port,
        ServiceBusSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(port);
        ArgumentNullException.ThrowIfNull(options);

        var location = $"Service Bus source port '{port}'";
        options = Validated(options, location);
        if (services.Any(d => d.ServiceType == typeof(ServiceBusSourceOptions) && Equals(d.ServiceKey, port)))
            throw Invalid(location, "A Service Bus source is already registered for this port.");

        services.AddKeyedSingleton(port, options);
        services.AddKeyedSingleton(port, (provider, _) => string.IsNullOrWhiteSpace(options.ConnectionString)
            ? new ServiceBusClient(options.FullyQualifiedNamespace,
                provider.GetService<TokenCredential>() ?? new DefaultAzureCredential())
            : new ServiceBusClient(options.ConnectionString));
        services.AddKeyedSingleton(port, (provider, _) =>
        {
            var client = provider.GetRequiredKeyedService<ServiceBusClient>(port);
            // Peek-lock, and no prefetch: only the messages a run asks for are locked.
            var receiverOptions = new ServiceBusReceiverOptions
            {
                ReceiveMode = ServiceBusReceiveMode.PeekLock,
                PrefetchCount = 0
            };
            return options.IsQueue
                ? client.CreateReceiver(options.QueueName, receiverOptions)
                : client.CreateReceiver(options.TopicName, options.SubscriptionName, receiverOptions);
        });
        return services;
    }

    /// <summary>
    /// Registers the Service Bus source of <paramref name="port"/> from <c>Ports:&lt;port&gt;</c> and
    /// declares the port as the component's single source port (a <see cref="ServiceBusSourcePort"/>):
    /// the Service Bus counterpart of <c>AddSourcePort(port, configuration)</c>.
    /// </summary>
    /// <param name="services">The service collection to add services to.</param>
    /// <param name="port">The port name, as declared in the system's topology.</param>
    /// <param name="configuration">The component's configuration.</param>
    /// <returns>The service collection.</returns>
    /// <exception cref="InvalidOperationException">The settings are invalid, or a source port is
    /// already declared.</exception>
    public static IServiceCollection AddServiceBusSourcePort(this IServiceCollection services, string port,
        IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        services.AddServiceBusSource(port,
            configuration.GetSection($"{PortServiceCollectionExtensions.PortsSectionName}:{port}"));
        return services.AddSourcePort(new ServiceBusSourcePort(port));
    }

    // Never put configuration values or binder exceptions in diagnostics: the connection string is a
    // secret.
    private static ServiceBusSourceOptions Bind(IConfigurationSection section, string port)
    {
        var location = $"{section.Path} (Service Bus source port '{port}')";
        if (!section.Exists() || section.Value is not null)
            throw Invalid(location,
                "Not configured. Set Kind to ServiceBus, the FullyQualifiedNamespace (or ConnectionString), " +
                "and the QueueName or the TopicName and SubscriptionName.");
        foreach (var child in section.GetChildren())
        {
            // The host's settings are accepted and not used: a Service Bus entity keeps its own
            // place, so the cursor store the topology mints for an external port stays empty.
            if ((!Settings.Contains(child.Key, StringComparer.OrdinalIgnoreCase)
                 && !PortServiceCollectionExtensions.HostSettings.Contains(child.Key))
                || child.GetChildren().Any())
                throw Invalid(location, $"Unknown or non-scalar setting '{child.Key}'.");
        }

        var defaults = new ServiceBusSourceOptions();
        return new ServiceBusSourceOptions
        {
            Kind = section[nameof(ServiceBusSourceOptions.Kind)] ?? "",
            FullyQualifiedNamespace = Text(section, nameof(ServiceBusSourceOptions.FullyQualifiedNamespace)),
            ConnectionString = Text(section, nameof(ServiceBusSourceOptions.ConnectionString)),
            QueueName = Text(section, nameof(ServiceBusSourceOptions.QueueName)),
            TopicName = Text(section, nameof(ServiceBusSourceOptions.TopicName)),
            SubscriptionName = Text(section, nameof(ServiceBusSourceOptions.SubscriptionName)),
            ReceiveBatchSize = Integer(section, nameof(ServiceBusSourceOptions.ReceiveBatchSize),
                defaults.ReceiveBatchSize, location),
            MaxWaitTime = Duration(section, nameof(ServiceBusSourceOptions.MaxWaitTime), defaults.MaxWaitTime,
                location),
            MaxMessagesPerRun = Integer(section, nameof(ServiceBusSourceOptions.MaxMessagesPerRun),
                defaults.MaxMessagesPerRun, location),
            LockRenewalThreshold = Duration(section, nameof(ServiceBusSourceOptions.LockRenewalThreshold),
                defaults.LockRenewalThreshold, location)
        };
    }

    // A blank value (an empty environment variable, say) is not set.
    private static string? Text(IConfigurationSection section, string key) =>
        string.IsNullOrWhiteSpace(section[key]) ? null : section[key]!.Trim();

    private static int Integer(IConfigurationSection section, string key, int fallback, string location)
    {
        // A blank value is not set, as for text.
        if (section[key] is not { } text || string.IsNullOrWhiteSpace(text))
            return fallback;
        return int.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value
            : throw Invalid(location, $"{key} must be a whole number.");
    }

    private static TimeSpan Duration(IConfigurationSection section, string key, TimeSpan fallback, string location)
    {
        // A blank value is not set, as for text.
        if (section[key] is not { } text || string.IsNullOrWhiteSpace(text))
            return fallback;
        return TimeSpan.TryParse(text, CultureInfo.InvariantCulture, out var value)
            ? value
            : throw Invalid(location, $"{key} must be a time span, such as 00:00:05.");
    }

    // Checks the options and returns them with what is derived from them.
    private static ServiceBusSourceOptions Validated(ServiceBusSourceOptions options, string location)
    {
        if (!string.Equals(options.Kind?.Trim(), ServiceBusSourceOptions.ServiceBusKind,
                StringComparison.OrdinalIgnoreCase))
            throw Invalid(location, "Kind must be ServiceBus.");

        var hasNamespace = !string.IsNullOrWhiteSpace(options.FullyQualifiedNamespace);
        var hasConnectionString = !string.IsNullOrWhiteSpace(options.ConnectionString);
        if (hasNamespace == hasConnectionString)
            throw Invalid(location, "Set either FullyQualifiedNamespace (signing in with an identity) or " +
                "ConnectionString, not both and not neither.");

        var hasQueue = !string.IsNullOrWhiteSpace(options.QueueName);
        var hasTopic = !string.IsNullOrWhiteSpace(options.TopicName);
        var hasSubscription = !string.IsNullOrWhiteSpace(options.SubscriptionName);
        if (hasQueue ? hasTopic || hasSubscription : !(hasTopic && hasSubscription))
            throw Invalid(location, "Set either QueueName, or TopicName and SubscriptionName.");

        if (options.ReceiveBatchSize < 1)
            throw Invalid(location, "ReceiveBatchSize must be at least 1.");
        if (options.MaxMessagesPerRun < 1)
            throw Invalid(location, "MaxMessagesPerRun must be at least 1.");
        if (options.MaxWaitTime <= TimeSpan.Zero)
            throw Invalid(location, "MaxWaitTime must be positive.");
        if (options.LockRenewalThreshold < TimeSpan.Zero)
            throw Invalid(location, "LockRenewalThreshold must not be negative.");

        string serverAddress;
        if (hasConnectionString)
        {
            try
            {
                serverAddress = ServiceBusConnectionStringProperties.Parse(options.ConnectionString!.Trim())
                    .FullyQualifiedNamespace ?? throw new FormatException();
            }
            catch (Exception e) when (e is FormatException or ArgumentException)
            {
                // The parser's message may quote the connection string, a secret.
                throw Invalid(location, "ConnectionString is not a Service Bus connection string.");
            }
        }
        else
            serverAddress = options.FullyQualifiedNamespace!.Trim();

        // Checked trimmed, so used trimmed: options given in code may carry spaces that
        // configuration's would have lost.
        return new ServiceBusSourceOptions
        {
            Kind = ServiceBusSourceOptions.ServiceBusKind,
            FullyQualifiedNamespace = hasNamespace ? options.FullyQualifiedNamespace!.Trim() : null,
            ConnectionString = hasConnectionString ? options.ConnectionString!.Trim() : null,
            QueueName = hasQueue ? options.QueueName!.Trim() : null,
            TopicName = hasQueue ? null : options.TopicName!.Trim(),
            SubscriptionName = hasQueue ? null : options.SubscriptionName!.Trim(),
            ReceiveBatchSize = options.ReceiveBatchSize,
            MaxWaitTime = options.MaxWaitTime,
            MaxMessagesPerRun = options.MaxMessagesPerRun,
            LockRenewalThreshold = options.LockRenewalThreshold,
            ServerAddress = serverAddress
        };
    }

    private static InvalidOperationException Invalid(string location, string reason) =>
        new($"{location}: {reason}");
}
