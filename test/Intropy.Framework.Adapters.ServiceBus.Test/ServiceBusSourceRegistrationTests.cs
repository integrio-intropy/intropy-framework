using Azure.Messaging.ServiceBus;
using Intropy.Framework.Hosting.Sweeps;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Intropy.Framework.Adapters.ServiceBus.Test;

public class ServiceBusSourceRegistrationTests
{
    private const string Secret = "c2VjcmV0LWtleQ==";
    private const string ConnectionString =
        "Endpoint=sb://example.servicebus.windows.net/;SharedAccessKeyName=Root;SharedAccessKey=" + Secret;

    private readonly Dictionary<string, string?> _settings = new()
    {
        ["Ports:orders:Kind"] = "ServiceBus",
        ["Ports:orders:FullyQualifiedNamespace"] = "example.servicebus.windows.net",
        ["Ports:orders:TopicName"] = "orders",
        ["Ports:orders:SubscriptionName"] = "loader",
    };

    [Fact]
    public void AddServiceBusSourcePort_RegistersTheSource_AndDeclaresThePort()
    {
        var services = new ServiceCollection();

        services.AddServiceBusSourcePort("orders", Configuration());

        using var provider = services.BuildServiceProvider();
        var port = Assert.IsType<ServiceBusSourcePort>(Assert.Single(provider.GetServices<SourcePort>()));
        Assert.Equal("orders", port.Name);
        var options = provider.GetRequiredKeyedService<ServiceBusSourceOptions>("orders");
        Assert.Equal("orders", options.TopicName);
        Assert.Equal("loader", options.SubscriptionName);
    }

    [Fact]
    public void UnsetSettings_KeepTheirDefaults()
    {
        using var provider = Register();
        var options = provider.GetRequiredKeyedService<ServiceBusSourceOptions>("orders");

        Assert.Equal(20, options.ReceiveBatchSize);
        Assert.Equal(TimeSpan.FromSeconds(5), options.MaxWaitTime);
        Assert.Equal(1000, options.MaxMessagesPerRun);
        Assert.Equal(TimeSpan.FromSeconds(30), options.LockRenewalThreshold);
    }

    [Fact]
    public async Task ASubscription_IsReceivedFromItsTopic()
    {
        UseConnectionString();

        await using var provider = Register();

        Assert.Equal("orders/Subscriptions/loader", provider.GetRequiredKeyedService<ServiceBusReceiver>("orders").EntityPath);
    }

    [Fact]
    public async Task AQueue_IsReceivedFromItself()
    {
        UseConnectionString();
        _settings.Remove("Ports:orders:TopicName");
        _settings.Remove("Ports:orders:SubscriptionName");
        _settings["Ports:orders:QueueName"] = "orders-in";

        await using var provider = Register();

        var receiver = provider.GetRequiredKeyedService<ServiceBusReceiver>("orders");
        Assert.Equal("orders-in", receiver.EntityPath);
        Assert.Equal(ServiceBusReceiveMode.PeekLock, receiver.ReceiveMode);
        Assert.Equal(0, receiver.PrefetchCount);
    }

    [Fact]
    public async Task ABlankSetting_IsNotSet()
    {
        UseConnectionString();
        _settings["Ports:orders:QueueName"] = "";

        await using var provider = Register();

        Assert.Equal("orders/Subscriptions/loader", provider.GetRequiredKeyedService<ServiceBusReceiver>("orders").EntityPath);
        Assert.Null(provider.GetRequiredKeyedService<ServiceBusSourceOptions>("orders").QueueName);
    }

    [Theory]
    [InlineData("ReceiveBatchSize")]
    [InlineData("MaxMessagesPerRun")]
    [InlineData("MaxWaitTime")]
    [InlineData("LockRenewalThreshold")]
    public void ABlankNumberOrDuration_KeepsItsDefault(string setting)
    {
        _settings[$"Ports:orders:{setting}"] = " ";

        using var provider = Register();

        var options = provider.GetRequiredKeyedService<ServiceBusSourceOptions>("orders");
        var defaults = new ServiceBusSourceOptions();
        Assert.Equal(defaults.ReceiveBatchSize, options.ReceiveBatchSize);
        Assert.Equal(defaults.MaxMessagesPerRun, options.MaxMessagesPerRun);
        Assert.Equal(defaults.MaxWaitTime, options.MaxWaitTime);
        Assert.Equal(defaults.LockRenewalThreshold, options.LockRenewalThreshold);
    }

    [Theory]
    [InlineData("RootPath")]
    [InlineData("CursorStore")]
    public void EverySettingTheHostWrites_IsAccepted(string setting)
    {
        _settings[$"Ports:orders:{setting}"] = "host-value";

        using var provider = Register();
        Assert.NotNull(provider.GetRequiredKeyedService<ServiceBusSourceOptions>("orders"));
    }

    [Theory]
    [InlineData("Ports:orders:Topic", "orders")]
    [InlineData("Ports:orders:Retry:Count", "3")]
    public void AnUnknownOrNonScalarSetting_IsRejected(string key, string value)
    {
        _settings[key] = value;

        var error = Assert.Throws<InvalidOperationException>(() => Register());

        Assert.Contains("Ports:orders (Service Bus source port 'orders')", error.Message, StringComparison.Ordinal);
        Assert.Contains("setting", error.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("Kind", "Sql")]
    [InlineData("ReceiveBatchSize", "twenty")]
    [InlineData("ReceiveBatchSize", "0")]
    [InlineData("MaxMessagesPerRun", "0")]
    [InlineData("MaxWaitTime", "soon")]
    [InlineData("MaxWaitTime", "00:00:00")]
    [InlineData("LockRenewalThreshold", "-00:00:01")]
    [InlineData("ConnectionString", "SharedAccessKeyName=Root;SharedAccessKey=" + Secret)]
    public void AnInvalidSetting_IsRejected_WithoutEchoingTheConnectionString(string key, string value)
    {
        UseConnectionString();
        _settings[$"Ports:orders:{key}"] = value;

        var error = Assert.Throws<InvalidOperationException>(() => Register().Dispose());

        Assert.Contains("'orders'", error.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(Secret, error.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(value, error.Message.Replace("'orders'", "", StringComparison.Ordinal), StringComparison.Ordinal);
    }

    [Fact]
    public void BothANamespaceAndAConnectionString_AreRejected()
    {
        _settings["Ports:orders:ConnectionString"] = ConnectionString;

        var error = Assert.Throws<InvalidOperationException>(() => Register());

        Assert.Contains("FullyQualifiedNamespace", error.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(Secret, error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void NeitherANamespaceNorAConnectionString_IsRejected()
    {
        _settings.Remove("Ports:orders:FullyQualifiedNamespace");

        Assert.Throws<InvalidOperationException>(() => Register());
    }

    [Theory]
    [InlineData(null, null, null)]
    [InlineData("", " ", "")]
    [InlineData(null, "orders", null)]
    [InlineData(null, null, "loader")]
    [InlineData("orders-in", "orders", "loader")]
    [InlineData("orders-in", null, "loader")]
    public void TheEntity_IsAQueue_OrATopicAndASubscription(string? queue, string? topic, string? subscription)
    {
        _settings["Ports:orders:QueueName"] = queue;
        _settings["Ports:orders:TopicName"] = topic;
        _settings["Ports:orders:SubscriptionName"] = subscription;

        var error = Assert.Throws<InvalidOperationException>(() => Register());

        Assert.Contains("QueueName", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void AnUnconfiguredPort_IsRejected_SayingWhatToSet()
    {
        var services = new ServiceCollection();

        var error = Assert.Throws<InvalidOperationException>(() =>
            services.AddServiceBusSourcePort("payments", Configuration()));

        Assert.Contains("Ports:payments", error.Message, StringComparison.Ordinal);
        Assert.Contains("Kind to ServiceBus", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ASecondSourceForThePort_IsRejected()
    {
        var services = new ServiceCollection();
        services.AddServiceBusSource("orders", Configuration().GetSection("Ports:orders"));

        var error = Assert.Throws<InvalidOperationException>(() =>
            services.AddServiceBusSource("orders", Configuration().GetSection("Ports:orders")));

        Assert.Contains("already registered", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void OptionsGivenInCode_AreValidatedLikeConfiguredOnes()
    {
        var services = new ServiceCollection();

        Assert.Throws<InvalidOperationException>(() => services.AddServiceBusSource("orders",
            new ServiceBusSourceOptions { FullyQualifiedNamespace = "example.servicebus.windows.net", QueueName = "q", ReceiveBatchSize = 0 }));
        services.AddServiceBusSource("orders",
            new ServiceBusSourceOptions { FullyQualifiedNamespace = "example.servicebus.windows.net", QueueName = "q" });
    }

    [Fact]
    public void OptionsGivenInCode_AreUsedTrimmed()
    {
        var services = new ServiceCollection();
        services.AddServiceBusSource("orders", new ServiceBusSourceOptions
        {
            FullyQualifiedNamespace = " example.servicebus.windows.net ",
            TopicName = " orders ",
            SubscriptionName = " loader "
        });

        using var provider = services.BuildServiceProvider();

        var options = provider.GetRequiredKeyedService<ServiceBusSourceOptions>("orders");
        Assert.Equal("example.servicebus.windows.net", options.FullyQualifiedNamespace);
        Assert.Equal("orders", options.TopicName);
        Assert.Equal("loader", options.SubscriptionName);
    }

    private void UseConnectionString()
    {
        _settings.Remove("Ports:orders:FullyQualifiedNamespace");
        _settings["Ports:orders:ConnectionString"] = ConnectionString;
    }

    private IConfiguration Configuration() => new ConfigurationBuilder().AddInMemoryCollection(_settings).Build();

    private ServiceProvider Register()
    {
        var services = new ServiceCollection();
        services.AddServiceBusSource("orders", Configuration().GetSection("Ports:orders"));
        return services.BuildServiceProvider();
    }
}
