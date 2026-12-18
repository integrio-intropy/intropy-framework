using Intropy.Framework.Testing.Topics;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Blocks.TransactionalIntegration.Receive.Steps;
using Intropy.Framework.Core.Configuration;
using Dapr.Client;
using Intropy.Framework.Adapters.File;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.TransactionalIntegration.Receive;
using Intropy.Framework.Blocks.TransactionalIntegration.Send;
using Intropy.Framework.Hosting.Jobs;
using Intropy.Framework.Hosting.TransactionalIntegration;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Logging;
using NSubstitute;

namespace Intropy.Framework.Hosting.Test.TransactionalIntegration;

public class ServiceCollectionExtensionsTests
{
    [Fact]
    public void AddTransactionalIntegration_ShouldThrowArgumentNullException_WhenServicesIsNull()
    {
        // Verifies that null service collection is rejected
        IServiceCollection? services = null;

        var exception = Assert.Throws<ArgumentNullException>(() =>
            services!.AddTransactionalIntegration(_ => { }));

        Assert.Equal("services", exception.ParamName);
    }

    [Fact]
    public void AddTransactionalIntegration_DefaultsUnsetNames_ToTheInternalQueueTheTopologyGenerates()
    {
        var services = GetServices();

        services.AddTransactionalIntegration(_ => { });

        var options = services.BuildServiceProvider().GetRequiredService<TransactionalIntegrationOptions>();
        Assert.Equal("order-flow-queue-pubsub", options.DaprPubSubName);
        Assert.Equal("internal-orders-integration", options.DaprTopicName);
        // Both shapes read the defaults.
        Assert.Equal("order-flow-queue-pubsub", options.Subscription.PubSubName);
        Assert.Equal("internal-orders-integration", options.Subscription.TopicName);
    }

    [Fact]
    public void AddTransactionalIntegration_DefaultsOnlyTheUnsetName()
    {
        var services = GetServices();

        services.AddTransactionalIntegration(options => options.DaprTopicName = "test-topic");

        var options = services.BuildServiceProvider().GetRequiredService<TransactionalIntegrationOptions>();
        Assert.Equal("order-flow-queue-pubsub", options.DaprPubSubName);
        Assert.Equal("test-topic", options.DaprTopicName);
    }

    [Fact]
    public void AddTransactionalIntegration_TakesTheTopicTheDeploymentNames_NotOneDerivedFromTheComponentName()
    {
        // The topology names the internal queue's topic; the framework takes it as given.
        var services = new ServiceCollection();
        services.AddSingleton(_ => new DaprClientBuilder().Build());
        services.AddIntropyFramework(options =>
        {
            options.ComponentName = "int1055.order-sync";
            options.ServiceNamespace = "example";
            options.PubSubName = "order-flow-queue-pubsub";
            options.TopicName = "internal-int1055-order-sync";
        });

        services.AddTransactionalIntegration(_ => { });

        var options = services.BuildServiceProvider().GetRequiredService<TransactionalIntegrationOptions>();
        Assert.Equal("internal-int1055-order-sync", options.DaprTopicName);
    }

    [Fact]
    public void AddTransactionalIntegration_Throws_WhenTheTopicAndTheFrameworkTopicAreBothUnset()
    {
        // Without the topic the deployment names there is nothing to default to: a derived name
        // could miss the Subscription the topology renders.
        var services = new ServiceCollection();
        services.AddSingleton(_ => new DaprClientBuilder().Build());
        services.AddIntropyFramework(options =>
        {
            options.ComponentName = "orders-integration";
            options.ServiceNamespace = "example";
            options.PubSubName = "order-flow-queue-pubsub";
        });

        services.AddTransactionalIntegration(_ => { });

        var provider = services.BuildServiceProvider();
        var exception = Assert.Throws<InvalidOperationException>(
            () => provider.GetRequiredService<TransactionalIntegrationOptions>());
        Assert.Contains("INTROPY_TOPIC_NAME", exception.Message);
    }

    [Fact]
    public void AddTransactionalIntegration_Throws_WhenThePubSubAndTheFrameworkPubSubAreBothUnset()
    {
        // The default pub/sub is the one the deployment names for the component: without it there is
        // nothing to default to, and guessing would publish through a component the deployment does not render.
        var services = new ServiceCollection();
        services.AddSingleton(_ => new DaprClientBuilder().Build());
        services.AddIntropyFramework(options =>
        {
            options.ComponentName = "orders-integration";
            options.ServiceNamespace = "example";
        });

        services.AddTransactionalIntegration(_ => { });

        var provider = services.BuildServiceProvider();
        var exception = Assert.Throws<InvalidOperationException>(
            () => provider.GetRequiredService<TransactionalIntegrationOptions>());
        Assert.Contains("INTROPY_PUBSUB_NAME", exception.Message);
    }

    [Fact]
    public void AddTransactionalIntegration_NeedsNoFrameworkNames_WhenThePubSubAndTopicAreSet()
    {
        var services = new ServiceCollection();
        services.AddSingleton(_ => new DaprClientBuilder().Build());
        services.AddIntropyFramework(options =>
        {
            options.ComponentName = "orders-integration";
            options.ServiceNamespace = "example";
        });

        services.AddTransactionalIntegration(options =>
        {
            options.DaprPubSubName = "orders-bus";
            options.DaprTopicName = "orders";
        });

        var options = services.BuildServiceProvider().GetRequiredService<TransactionalIntegrationOptions>();
        Assert.Equal("orders-bus", options.DaprPubSubName);
        Assert.Equal("orders", options.DaprTopicName);
    }

    [Fact]
    public void AddTransactionalIntegration_ShouldRegisterOptions_WithConfiguredValues()
    {
        // Verifies that options are registered with the configured values
        var services = GetServices();

        services.AddTransactionalIntegration(options =>
        {
            options.DaprPubSubName = "my-pubsub";
            options.DaprTopicName = "my-topic";
            options.IdleTimeout = TimeSpan.FromSeconds(10);
            options.PostIdleGracePeriod = TimeSpan.FromSeconds(30);
            options.MaxMessageProcessingTime = TimeSpan.FromSeconds(20);
        });

        var provider = services.BuildServiceProvider();
        var registeredOptions = provider.GetRequiredService<TransactionalIntegrationOptions>();

        Assert.Equal("my-pubsub", registeredOptions.DaprPubSubName);
        Assert.Equal("my-topic", registeredOptions.DaprTopicName);
        Assert.Equal(TimeSpan.FromSeconds(10), registeredOptions.IdleTimeout);
        Assert.Equal(TimeSpan.FromSeconds(30), registeredOptions.PostIdleGracePeriod);
        Assert.Equal(TimeSpan.FromSeconds(20), registeredOptions.MaxMessageProcessingTime);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(65536)]
    public void AddTransactionalIntegration_WithAnInvalidCallbackPort_FailsAtRegistration(int port)
    {
        var services = GetServices();

        Assert.Throws<ArgumentOutOfRangeException>(() => services.AddTransactionalIntegration(options =>
        {
            options.DaprPubSubName = "test-pubsub";
            options.DaprTopicName = "test-topic";
            options.CallbackPort = port;
        }));
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    [InlineData(-10000L)]
    [InlineData(long.MaxValue)]
    [InlineData(42949672950000L)]
    public void InvalidInternalQueueReadyTimeout_FailsAtRegistrationInBothShapes(long ticks)
    {
        var timeout = TimeSpan.FromTicks(ticks);
        var byOptions = GetServices();
        var optionsError = Assert.Throws<ArgumentOutOfRangeException>(() =>
            byOptions.AddTransactionalIntegration(options => options.InternalQueueReadyTimeout = timeout));
        Assert.Contains("TransactionalIntegrationOptions.InternalQueueReadyTimeout", optionsError.Message);
        // A rejected registration must not prevent a corrected retry.
        byOptions.AddTransactionalIntegration(options => options.InternalQueueReadyTimeout = TimeSpan.FromSeconds(1));

        var byDefinition = GetServices();
        var definitionError = Assert.Throws<ArgumentOutOfRangeException>(() =>
            byDefinition.AddTransactionalIntegration(new TransactionalIntegrationDefinition<Context>
            {
                Configure = options => options.InternalQueueReadyTimeout = timeout
            }));
        Assert.Contains("TransactionalIntegrationOptions.InternalQueueReadyTimeout", definitionError.Message);
        byDefinition.AddTransactionalIntegration(new TransactionalIntegrationDefinition<Context>());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(int.MinValue)]
    public void InvalidClaimCheckThreshold_FailsAtRegistrationInBothShapes(int thresholdBytes)
    {
        var byOptions = GetServices();
        var optionsError = Assert.Throws<ArgumentOutOfRangeException>(() =>
            byOptions.AddTransactionalIntegration(options => options.ClaimCheckThresholdBytes = thresholdBytes));
        Assert.Contains("TransactionalIntegrationOptions.ClaimCheckThresholdBytes", optionsError.Message,
            StringComparison.Ordinal);
        // A rejected registration must not prevent a corrected retry.
        byOptions.AddTransactionalIntegration(options => options.ClaimCheckThresholdBytes = 262_144);

        var byDefinition = GetServices();
        var definitionError = Assert.Throws<ArgumentOutOfRangeException>(() =>
            byDefinition.AddTransactionalIntegration(new TransactionalIntegrationDefinition<Context>
            {
                Configure = options => options.ClaimCheckThresholdBytes = thresholdBytes
            }));
        Assert.Contains("TransactionalIntegrationOptions.ClaimCheckThresholdBytes", definitionError.Message,
            StringComparison.Ordinal);
        byDefinition.AddTransactionalIntegration(new TransactionalIntegrationDefinition<Context>());
    }

    [Fact]
    public void AnUnsetClaimCheckThreshold_IsAccepted_BecauseTheModeDecidesWhetherOneIsNeeded()
    {
        // Only the range is checked at registration; whether a threshold is required depends on the
        // mode and on a claim store, which may be registered either side of the integration.
        var services = GetServices();

        services.AddTransactionalIntegration(options => options.ClaimCheckThresholdBytes = null);

        Assert.Null(services.BuildServiceProvider()
            .GetRequiredService<TransactionalIntegrationOptions>().ClaimCheckThresholdBytes);
    }

    [Fact]
    public void ValidClaimCheckThreshold_FlowsThroughConfiguration()
    {
        var services = GetServices();
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["ClaimCheckThresholdBytes"] = "262144" })
            .Build();

        services.AddTransactionalIntegration(configuration, () => new TransactionalIntegrationDefinition<Context>());

        using var provider = services.BuildServiceProvider();
        Assert.Equal(262_144,
            provider.GetRequiredService<TransactionalIntegrationOptions>().ClaimCheckThresholdBytes);
    }

    [Fact]
    public void ValidInternalQueueReadyTimeout_FlowsThroughConfiguration()
    {
        var services = GetServices();
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["InternalQueueReadyTimeout"] = "00:00:07" })
            .Build();

        services.AddTransactionalIntegration(configuration, () => new TransactionalIntegrationDefinition<Context>());

        using var provider = services.BuildServiceProvider();
        Assert.Equal(TimeSpan.FromSeconds(7),
            provider.GetRequiredService<TransactionalIntegrationOptions>().InternalQueueReadyTimeout);
    }

    [Fact]
    public void AddTransactionalIntegration_ShouldRegisterLifecycle_WhenAllDependenciesArePresent()
    {
        // Verifies that lifecycle is successfully registered when all dependencies exist
        var services = GetServices();
        services.AddSingleton(Substitute.For<IFileAdapter>());
        services.AddSingleton(Substitute.For<ILoggerFactory>());
        services.AddSingleton(Substitute.For<ISendPipeline<Context>>());
        services.AddSingleton(Substitute.For<IReceivePipeline<Context>>());

        services.AddTransactionalIntegration(options =>
        {
            options.DaprPubSubName = "test-pubsub";
            options.DaprTopicName = "test-topic";
        });

        var provider = services.BuildServiceProvider();
        var lifecycle = provider.GetRequiredService<TransactionalIntegrationJob<Context>>();

        Assert.NotNull(lifecycle);
    }

    [Fact]
    public void AddTransactionalIntegration_ShouldHostTheLifecycleOnTheJobRunner()
    {
        // Verifies that the lifecycle is the integration's job and the shared runner hosts it
        var services = GetServices();
        services.AddSingleton(Substitute.For<IFileAdapter>());
        services.AddSingleton(Substitute.For<ILoggerFactory>());
        services.AddSingleton(Substitute.For<ISendPipeline<Context>>());
        services.AddSingleton(Substitute.For<IReceivePipeline<Context>>());

        services.AddTransactionalIntegration(options =>
        {
            options.DaprPubSubName = "test-pubsub";
            options.DaprTopicName = "test-topic";
        });

        var provider = services.BuildServiceProvider();

        Assert.NotNull(provider.GetRequiredService<JobRunner>());
        Assert.Same(provider.GetRequiredService<TransactionalIntegrationJob<Context>>(),
            provider.GetRequiredService<IJob>());
        Assert.Equal("orders-integration", provider.GetRequiredService<JobOptions>().JobName);
    }

    [Fact]
    public void AddTransactionalIntegration_HostsTheSendSideForTheHostsLifetime_AndDrainsItBeforeExit()
    {
        var services = GetServices();
        services.AddLogging();
        services.AddSingleton(Substitute.For<ISendPipeline<Context>>());
        services.AddSingleton(Substitute.For<IReceivePipeline<Context>>());

        services.AddTransactionalIntegration(options =>
        {
            options.DaprPubSubName = "test-pubsub";
            options.DaprTopicName = "test-topic";
            options.PostIdleGracePeriod = TimeSpan.FromMinutes(2);
        });

        var provider = services.BuildServiceProvider();
        var sendSide = provider.GetRequiredService<SendSideService>();
        Assert.Contains(sendSide, provider.GetServices<IHostedService>());
        Assert.Same(sendSide, Assert.Single(provider.GetServices<IDrainBeforeExit>()));
        // The host waits for the send side's grace period when it stops.
        Assert.True(provider.GetRequiredService<IOptions<HostOptions>>().Value.ShutdownTimeout >= TimeSpan.FromMinutes(2));
    }

    [Fact]
    public void AddTransactionalIntegration_RejectsAJobCallbackPort_BecauseTheSendSideServesTheCallback()
    {
        var services = GetServices();

        var error = Assert.Throws<ArgumentException>(() => services.AddTransactionalIntegration(options =>
        {
            options.DaprPubSubName = "test-pubsub";
            options.DaprTopicName = "test-topic";
        }, job => job.CallbackPort = 9000));

        Assert.Contains("TransactionalIntegrationOptions.CallbackPort", error.Message);
    }

    [Fact]
    public void AddTransactionalIntegration_AppliesRunnerSettings()
    {
        // Verifies that the job name and sidecar timeouts are configurable through the runner options
        var services = GetServices();

        services.AddTransactionalIntegration(options =>
        {
            options.DaprPubSubName = "test-pubsub";
            options.DaprTopicName = "test-topic";
        }, job =>
        {
            job.JobName = "orders-ti";
            job.SidecarTimeout = TimeSpan.FromSeconds(5);
        });

        var jobOptions = services.BuildServiceProvider().GetRequiredService<JobOptions>();
        Assert.Equal("orders-ti", jobOptions.JobName);
        Assert.Equal(TimeSpan.FromSeconds(5), jobOptions.SidecarTimeout);
    }

    [Fact]
    public async Task AddTransactionalIntegration_RegistersAReceivePipelineThatPublishesThroughTheRegisteredEnqueueStep()
    {
        // Verifies that the receive side needs no component code: the default receive pipeline
        // publishes through the registered EnqueueStep, which is how tests swap in a fake
        var services = GetServices();
        services.AddLogging();
        var fake = new FakeEnqueueStep<Context>(new FrameworkOptions { ComponentName = "orders-integration", ServiceNamespace = "example" });
        services.AddSingleton<EnqueueStep<Context>>(fake);
        services.AddTransactionalIntegration(options =>
        {
            options.DaprPubSubName = "test-pubsub";
            options.DaprTopicName = "test-topic";
        });
        var provider = services.BuildServiceProvider();

        var pipeline = provider.GetRequiredService<IReceivePipeline<Context>>();
        var (result, _) = await pipeline.Execute(new SourceItem("order-1.json", "{}"u8.ToArray()),
            new Context(new Dictionary<string, string>()));

        Assert.IsType<StepResult<SourceItem>.Success>(result);
        Assert.Equal("order-1.json", Assert.Single(fake.Captured).Item.Id);
    }

    [Fact]
    public void AddTransactionalIntegration_DefaultsTheEnqueueStepToTheDaprTopicEnqueuer()
    {
        var services = GetServices();
        services.AddTransactionalIntegration(options =>
        {
            options.DaprPubSubName = "test-pubsub";
            options.DaprTopicName = "test-topic";
        });

        var provider = services.BuildServiceProvider();

        Assert.IsType<DaprTopicEnqueuer<Context>>(provider.GetRequiredService<EnqueueStep<Context>>());
    }

    [Fact]
    public void AddTransactionalIntegration_KeepsAReceivePipelineTheComponentRegistered()
    {
        var services = GetServices();
        var custom = Substitute.For<IReceivePipeline<Context>>();
        services.AddSingleton(custom);
        services.AddTransactionalIntegration(options =>
        {
            options.DaprPubSubName = "test-pubsub";
            options.DaprTopicName = "test-topic";
        });

        var provider = services.BuildServiceProvider();

        Assert.Same(custom, provider.GetRequiredService<IReceivePipeline<Context>>());
    }

    [Fact]
    public void AddTransactionalIntegration_ShouldReturnServiceCollection_ForMethodChaining()
    {
        // Verifies that the method returns the service collection for fluent API
        var services = GetServices();

        var result = services.AddTransactionalIntegration(options =>
        {
            options.DaprPubSubName = "test-pubsub";
            options.DaprTopicName = "test-topic";
        });

        Assert.Same(services, result);
    }

    private static ServiceCollection GetServices()
    {
        var services = new ServiceCollection();
        services.AddSingleton(_ => new DaprClientBuilder().Build());
        services.AddIntropyFramework(options =>
        {
            options.ComponentName = "orders-integration";
            options.ServiceNamespace = "example";
            options.PubSubName = "order-flow-queue-pubsub";
            options.TopicName = "internal-orders-integration";
        });
        return services;
    }
}
