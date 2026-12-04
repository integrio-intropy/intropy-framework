using System.Net;
using CloudNative.CloudEvents;
using Dapr.Client;
using Intropy.Contracts.BusinessIncidentService;
using Intropy.Contracts.IdempotencyService;
using Intropy.Framework.Blocks.Extractor;
using Intropy.Framework.Blocks.Extractor.Steps;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.Shared.Steps;
using Intropy.Framework.Core.Configuration;
using Intropy.Framework.Core.Pipeline.Abstractions.Failures;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Action = Intropy.Contracts.IdempotencyService.Action;

namespace Intropy.Framework.Blocks.Test.Extractor;

public class ExtractorTests
{
    private const string ContextKeyCustomerId = "customer-id";

    private readonly IIdempotencyServiceClient _idempotencyServiceClient;
    private readonly IBusinessIncidentServiceClient _businessIncidentServiceClient;
    private readonly IServiceCollection _serviceCollection;
    private readonly HttpClient _serviceInvocationClient;

    public ExtractorTests()
    {
        _idempotencyServiceClient = Substitute.For<IIdempotencyServiceClient>();
        _businessIncidentServiceClient = Substitute.For<IBusinessIncidentServiceClient>();
        var daprClient = Substitute.For<DaprClient>();

        _idempotencyServiceClient.GetStatusAsync(Arg.Any<MessageInfo>())
            .ReturnsForAnyArgs(Task.FromResult(new StatusResponse(Action.Proceed, Reason.NoPreviousData)));

        // Set up DaprClient for service invocation
        daprClient.CreateInvokeMethodRequest(Arg.Any<HttpMethod>(), Arg.Any<string>(), Arg.Any<string>())
            .ReturnsForAnyArgs(_ => new HttpRequestMessage());

        _serviceInvocationClient = Substitute.For<HttpClient>();
        _serviceInvocationClient.SendAsync(Arg.Any<HttpRequestMessage>(), Arg.Any<CancellationToken>())
            .ReturnsForAnyArgs(Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)));

        _serviceCollection = new ServiceCollection();
        _serviceCollection.AddSingleton(_idempotencyServiceClient);
        _serviceCollection.AddSingleton(_businessIncidentServiceClient);
        _serviceCollection.AddSingleton(daprClient);
        _serviceCollection.AddIntropyFramework(conf =>
        {
            conf.ComponentName = "Test";
            conf.ServiceNamespace = "Org";
        });

        var mockLoggerFactory = Substitute.For<ILoggerFactory>();
        var mockLogger = Substitute.For<ILogger>();
        mockLoggerFactory.CreateLogger(Arg.Any<string>()).Returns(mockLogger);
        _serviceCollection.AddSingleton(mockLoggerFactory);
    }

    [Fact]
    public async Task Execute_WithValidInput_ProcessesSuccessfully()
    {
        // Arrange
        const string customerId = "1337";
        var context = GetInitialContext(customerId);
        var pipeline = GetPipelineBuilder(_serviceCollection.BuildServiceProvider()).Build();

        // Act    
        var (result, finalContext) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes(customerId), context);

        // Assert 
        await _idempotencyServiceClient.ReceivedWithAnyArgs(1).GetStatusAsync(Arg.Any<MessageInfo>());
        await _idempotencyServiceClient.ReceivedWithAnyArgs(1).CommitAsync(Arg.Any<MessageInfo>());
        await _businessIncidentServiceClient.DidNotReceiveWithAnyArgs().Trigger(Arg.Any<Uri>(), Arg.Any<string>(),
            Arg.Any<string>(), Arg.Any<BusinessIncidentData>(), Arg.Any<string?>());
        Assert.IsType<StepResult<CloudEvent>.Success>(result);
        AssertIdempotencyContextExists(finalContext);
    }

    [Fact]
    public async Task Execute_WithDuplicateMessage_SkipsProcessing()
    {
        // Arrange
        const string customerId = "1337";
        var context = GetInitialContext(customerId);
        _idempotencyServiceClient.GetStatusAsync(Arg.Any<MessageInfo>())
            .ReturnsForAnyArgs(Task.FromResult(new StatusResponse(Action.Ignore, Reason.SameData)));

        var pipeline = GetPipelineBuilder(_serviceCollection.BuildServiceProvider()).Build();

        // Act    
        var (result, _) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes(customerId), context);

        // Assert 
        await _idempotencyServiceClient.ReceivedWithAnyArgs(1).GetStatusAsync(Arg.Any<MessageInfo>());
        await _idempotencyServiceClient.DidNotReceiveWithAnyArgs().CommitAsync(Arg.Any<MessageInfo>());
        await _businessIncidentServiceClient.DidNotReceiveWithAnyArgs().Trigger(Arg.Any<Uri>(), Arg.Any<string>(),
            Arg.Any<string>(), Arg.Any<BusinessIncidentData>(), Arg.Any<string?>());
        Assert.IsType<StepResult<CloudEvent>.Cancelled>(result);
    }

    [Fact]
    public async Task Execute_WithInvalidInput_RoutesBusinessIncident()
    {
        // Arrange
        const string
            customerId =
                "abc"; // string that should fail validation                                                                                     
        var context = GetInitialContext(customerId);
        _businessIncidentServiceClient.Trigger(Arg.Any<Uri>(), Arg.Any<string>(),
                Arg.Any<string>(), Arg.Any<BusinessIncidentData>(), Arg.Any<string?>())
            .ReturnsForAnyArgs(Task.CompletedTask);

        var pipeline = GetPipelineBuilder(_serviceCollection.BuildServiceProvider()).Build();

        // Act    
        var (result, _) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes(customerId), context);

        // Assert 
        await _idempotencyServiceClient.DidNotReceiveWithAnyArgs().CommitAsync(Arg.Any<MessageInfo>());
        await _businessIncidentServiceClient.ReceivedWithAnyArgs().Trigger(Arg.Any<Uri>(),
            Arg.Is<string>(x => x.Equals(customerId, StringComparison.Ordinal)),
            Arg.Is<string>(x => x.Equals(customerId, StringComparison.Ordinal)),
            Arg.Any<BusinessIncidentData>(), Arg.Any<string?>());
        Assert.IsType<StepResult<CloudEvent>.RoutedIncident>(result);
    }

    [Fact]
    public async Task Execute_WithInvalidInput_ResultsInTechnicalFailure_WhenBusinessIncidentServiceClientThrows()
    {
        // Arrange
        const string
            customerId =
                "abc"; // string that should fail validation                                                                                     
        var context = GetInitialContext(customerId);
        _businessIncidentServiceClient.Trigger(Arg.Any<Uri>(), Arg.Any<string>(),
                Arg.Any<string>(), Arg.Any<BusinessIncidentData>(), Arg.Any<string?>())
            .ThrowsAsyncForAnyArgs(new BusinessIncidentServiceException("", new HttpRequestException()));

        var pipeline = GetPipelineBuilder(_serviceCollection.BuildServiceProvider()).Build();

        // Act    
        var (result, _) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes(customerId), context);

        // Assert 
        await _idempotencyServiceClient.DidNotReceiveWithAnyArgs().CommitAsync(Arg.Any<MessageInfo>());
        await _businessIncidentServiceClient.ReceivedWithAnyArgs().Trigger(Arg.Any<Uri>(), Arg.Any<string>(),
            Arg.Any<string>(), Arg.Any<BusinessIncidentData>(), Arg.Any<string?>());
        Assert.IsType<StepResult<CloudEvent>.TechnicalFailure>(result);
    }

    [Fact]
    public async Task Execute_WithCustomHashFunction_UsesCustomHash()
    {
        // Arrange
        const string customHash = "custom-hash-123";
        const string customerId = "1337";
        var context = GetInitialContext(customerId);

        var pipeline = GetPipelineBuilder(_serviceCollection.BuildServiceProvider())
            .WithIdempotency(
                (input, _) => input.CustomerId,
                (input, _) => input.EventDate,
                _ => customHash)
            .Build();

        // Act
        var (result, finalContext) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes(customerId), context);

        // Assert                       
        Assert.IsType<StepResult<CloudEvent>.Success>(result);
        Assert.Equal(customHash, finalContext.Metadata[IdempotencyContextKeys.Hash]);
    }

    [Fact]
    public async Task Execute_WithCloudEventSerializeStep_ProducesEquivalentEnvelope()
    {
        // Arrange - register the reusable step through the existing WithSerializer overload
        const string customerId = "1337";
        var context = GetInitialContext(customerId);

        var pipeline = GetPipelineBuilder(_serviceCollection.BuildServiceProvider())
            .WithSerializer(new CloudEventSerializeStep<CustomerOut, Context>(
                subject: c => c.CustomerId.ToString(),
                time: _ => DateTimeOffset.UtcNow))
            .Build();

        // Act
        var (result, _) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes(customerId), context);

        // Assert - envelope equivalent to the hand-rolled CustomerSerializer: same Subject
        // and Data, a fresh parseable Id, a set Time, and the default DataContentType
        var success = Assert.IsType<StepResult<CloudEvent>.Success>(result);
        var cloudEvent = success.Value;
        Assert.Equal(customerId, cloudEvent.Subject);
        Assert.Equal("application/json", cloudEvent.DataContentType);
        Assert.NotNull(cloudEvent.Time);
        Assert.NotEqual(default, cloudEvent.Time.Value);
        Assert.True(Guid.TryParse(cloudEvent.Id, out _));
        var data = Assert.IsType<CustomerOut>(cloudEvent.Data);
        Assert.Equal(1337, data.CustomerId);
    }

    [Fact]
    public async Task Execute_WithNoExtractSteps_ProcessesSuccessfully()
    {
        // Arrange
        const string customerId = "1337";
        var context = GetInitialContext(customerId);

        var pipeline = GetPipelineBuilderWithoutExtractors(_serviceCollection.BuildServiceProvider()).Build();

        // Act
        var (result, _) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes(customerId), context);

        // Assert 
        Assert.IsType<StepResult<CloudEvent>.Success>(result);
    }

    [Fact]
    public async Task Execute_WithoutIdempotency_PublishesAndNeverCallsTheIdempotencyService()
    {
        // Arrange
        const string customerId = "1337";
        var pipeline = GetPipelineBuilder(_serviceCollection.BuildServiceProvider(), withIdempotency: false).Build();

        // Act - the same item twice: without idempotency neither is a duplicate
        var (first, firstContext) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes(customerId),
            GetInitialContext(customerId));
        var (second, _) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes(customerId),
            GetInitialContext(customerId));

        // Assert
        Assert.Empty(_idempotencyServiceClient.ReceivedCalls());
        Assert.IsType<StepResult<CloudEvent>.Success>(first);
        Assert.IsType<StepResult<CloudEvent>.Success>(second);
        await _serviceInvocationClient.ReceivedWithAnyArgs(2)
            .SendAsync(Arg.Any<HttpRequestMessage>(), Arg.Any<CancellationToken>());
        Assert.False(firstContext.Metadata.ContainsKey(IdempotencyContextKeys.Id));
        Assert.False(firstContext.Metadata.ContainsKey(IdempotencyContextKeys.Hash));
    }

    [Fact]
    public async Task Execute_WithoutIdempotency_StillRoutesBusinessIncidents()
    {
        // Arrange
        const string customerId = "abc"; // fails validation
        _businessIncidentServiceClient.Trigger(Arg.Any<Uri>(), Arg.Any<string>(),
                Arg.Any<string>(), Arg.Any<BusinessIncidentData>(), Arg.Any<string?>())
            .ReturnsForAnyArgs(Task.CompletedTask);
        var pipeline = GetPipelineBuilder(_serviceCollection.BuildServiceProvider(), withIdempotency: false).Build();

        // Act
        var (result, _) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes(customerId),
            GetInitialContext(customerId));

        // Assert
        Assert.Empty(_idempotencyServiceClient.ReceivedCalls());
        await _businessIncidentServiceClient.ReceivedWithAnyArgs(1).Trigger(Arg.Any<Uri>(), Arg.Any<string>(),
            Arg.Any<string>(), Arg.Any<BusinessIncidentData>(), Arg.Any<string?>());
        Assert.IsType<StepResult<CloudEvent>.RoutedIncident>(result);
    }

    [Fact]
    public async Task Execute_WithoutIdempotency_RunsWithNoIdempotencyServiceClientRegistered()
    {
        // Arrange
        const string customerId = "1337";
        _serviceCollection.RemoveAll<IIdempotencyServiceClient>();
        var pipeline = GetPipelineBuilder(_serviceCollection.BuildServiceProvider(), withIdempotency: false).Build();

        // Act
        var (result, _) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes(customerId),
            GetInitialContext(customerId));

        // Assert
        Assert.IsType<StepResult<CloudEvent>.Success>(result);
    }

    [Fact]
    public async Task Execute_RunsExtractStepsBeforeTheValidator_WhateverOrderTheBuilderCallsAreMadeIn()
    {
        // Arrange - the validator is configured before the extract steps
        var steps = new List<string>();
        var pipeline = ExtractorBuilder<CustomerIn, CustomerOut, Context>.Create("Test", _serviceCollection.BuildServiceProvider())
            .WithDeserializer(new CustomerDeserializer())
            .WithValidator(new RequiresRouteValidator(steps))
            .WithExtractor(new RouteLookup(steps, "first", found: true))
            .WithExtractor(new RouteLookup(steps, "second", found: true))
            .WithTransformer(new CustomerTransformer())
            .WithSerializer(new CustomerSerializer())
            .WithDaprServiceInvoker(
                appId: "reconciler",
                source: new Uri("urn:test:crm"),
                type: "com.test.customer.extracted",
                httpClientFactory: _ => _serviceInvocationClient)
            .WithBusinessIncidents(context => context.Metadata[ContextKeyCustomerId],
                context => context.Metadata[ContextKeyCustomerId])
            .Build();

        // Act
        var (result, _) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes("1337"), GetInitialContext("1337"));

        // Assert
        Assert.Equal(["Extract first", "Extract second", "Validate"], steps);
        Assert.IsType<StepResult<CloudEvent>.Success>(result);
    }

    [Fact]
    public async Task Execute_WhenALookupFindsNothing_TheValidatorRoutesTheIncident()
    {
        // Arrange - the lookup succeeds but adds nothing; the validator decides that is an error
        var steps = new List<string>();
        _businessIncidentServiceClient.Trigger(Arg.Any<Uri>(), Arg.Any<string>(),
                Arg.Any<string>(), Arg.Any<BusinessIncidentData>(), Arg.Any<string?>())
            .ReturnsForAnyArgs(Task.CompletedTask);
        var pipeline = ExtractorBuilder<CustomerIn, CustomerOut, Context>.Create("Test", _serviceCollection.BuildServiceProvider())
            .WithDeserializer(new CustomerDeserializer())
            .WithExtractor(new RouteLookup(steps, "partner", found: false))
            .WithValidator(new RequiresRouteValidator(steps))
            .WithTransformer(new CustomerTransformer())
            .WithSerializer(new CustomerSerializer())
            .WithDaprServiceInvoker(
                appId: "reconciler",
                source: new Uri("urn:test:crm"),
                type: "com.test.customer.extracted",
                httpClientFactory: _ => _serviceInvocationClient)
            .WithBusinessIncidents(context => context.Metadata[ContextKeyCustomerId],
                context => context.Metadata[ContextKeyCustomerId])
            .Build();

        // Act
        var (result, _) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes("1337"), GetInitialContext("1337"));

        // Assert
        Assert.Equal(["Extract partner", "Validate"], steps);
        await _businessIncidentServiceClient.Received(1).Trigger(Arg.Any<Uri>(), Arg.Any<string>(), Arg.Any<string>(),
            Arg.Is<BusinessIncidentData>(incident => incident.Description == "No route for the customer"),
            Arg.Any<string?>());
        Assert.IsType<StepResult<CloudEvent>.RoutedIncident>(result);
    }

    /// <summary>Looks up a route and adds it to the input's enrichments, if one is found.</summary>
    private sealed class RouteLookup(List<string> steps, string name, bool found) : ExtractStep<CustomerIn, Context>
    {
        public override Task<(BusinessStepResult<CustomerIn> Result, Context Context)> ExecuteAsync(
            CustomerIn input, Context context, CancellationToken ct)
        {
            steps.Add($"Extract {name}");
            if (found)
                input.Enrichments.Add($"route:{name}");
            return Task.FromResult<(BusinessStepResult<CustomerIn>, Context)>(
                (new BusinessStepResult<CustomerIn>.Success(input), context));
        }
    }

    /// <summary>Fails an input that no lookup found a route for.</summary>
    private sealed class RequiresRouteValidator(List<string> steps) : ValidateStep<CustomerIn, Context>
    {
        public override Task<(BusinessStepResult<CustomerIn> Result, Context Context)> ExecuteAsync(
            CustomerIn input, Context context, CancellationToken ct)
        {
            steps.Add("Validate");
            BusinessStepResult<CustomerIn> result = input.Enrichments.Any(e => e.StartsWith("route:", StringComparison.Ordinal))
                ? new BusinessStepResult<CustomerIn>.Success(input)
                : new BusinessStepResult<CustomerIn>.Failure(
                    new BusinessIncidentData { Description = "No route for the customer" }, Retriable: false);
            return Task.FromResult<(BusinessStepResult<CustomerIn>, Context)>((result, context));
        }
    }

    [Fact]
    public async Task Execute_WhenATechnicalExtractStepFails_IsATechnicalFailureAndNoIncidentIsRouted()
    {
        // Arrange - the route service is down: an outage of our own, not a problem with the data
        var steps = new List<string>();
        var pipeline = BuildWithExtractors(steps, new RouteService(steps, "routing", available: false));

        // Act
        var (result, _) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes("1337"), GetInitialContext("1337"));

        // Assert - the validator never runs, nothing is sent and no business incident is routed
        var failure = Assert.IsType<StepResult<CloudEvent>.TechnicalFailure>(result);
        Assert.Equal("The route service is unavailable", failure.Value.Description);
        Assert.Equal(["Extract routing"], steps);
        await _businessIncidentServiceClient.DidNotReceiveWithAnyArgs().Trigger(Arg.Any<Uri>(), Arg.Any<string>(),
            Arg.Any<string>(), Arg.Any<BusinessIncidentData>(), Arg.Any<string?>());
        await _serviceInvocationClient.DidNotReceiveWithAnyArgs().SendAsync(Arg.Any<HttpRequestMessage>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Execute_WhenATechnicalExtractStepThrows_IsATechnicalFailure()
    {
        // Arrange
        var steps = new List<string>();
        var pipeline = BuildWithExtractors(steps, new ThrowingRouteService());

        // Act
        var (result, _) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes("1337"), GetInitialContext("1337"));

        // Assert
        var failure = Assert.IsType<StepResult<CloudEvent>.TechnicalFailure>(result);
        Assert.IsType<HttpRequestException>(failure.Value.Exception);
        Assert.Equal(["Extract"], failure.Value.ErrorMessageArgs);
        await _businessIncidentServiceClient.DidNotReceiveWithAnyArgs().Trigger(Arg.Any<Uri>(), Arg.Any<string>(),
            Arg.Any<string>(), Arg.Any<BusinessIncidentData>(), Arg.Any<string?>());
    }

    [Fact]
    public async Task Execute_RunsBusinessAndTechnicalExtractStepsInTheOrderAdded()
    {
        // Arrange
        var steps = new List<string>();
        var pipeline = BuildWithExtractors(steps,
            new RouteLookup(steps, "partner", found: false),
            new RouteService(steps, "routing", available: true),
            new RouteLookup(steps, "fallback", found: false));

        // Act
        var (result, _) = await pipeline.Execute(System.Text.Encoding.UTF8.GetBytes("1337"), GetInitialContext("1337"));

        // Assert - the route the technical step found reaches the validator
        Assert.Equal(["Extract partner", "Extract routing", "Extract fallback", "Validate"], steps);
        Assert.IsType<StepResult<CloudEvent>.Success>(result);
    }

    private Extractor<CustomerIn, CustomerOut, Context> BuildWithExtractors(List<string> steps,
        params IExtractStep<CustomerIn, Context>[] extractors)
    {
        var builder = ExtractorBuilder<CustomerIn, CustomerOut, Context>.Create("Test", _serviceCollection.BuildServiceProvider())
            .WithDeserializer(new CustomerDeserializer())
            .WithValidator(new RequiresRouteValidator(steps))
            .WithTransformer(new CustomerTransformer())
            .WithSerializer(new CustomerSerializer())
            .WithDaprServiceInvoker(
                appId: "reconciler",
                source: new Uri("urn:test:crm"),
                type: "com.test.customer.extracted",
                httpClientFactory: _ => _serviceInvocationClient)
            .WithBusinessIncidents(context => context.Metadata[ContextKeyCustomerId],
                context => context.Metadata[ContextKeyCustomerId]);
        foreach (var extractor in extractors)
            builder.WithExtractor(extractor);
        return builder.Build();
    }

    /// <summary>Looks up a route in a service we run ourselves: when it is down, that is ours to fix.</summary>
    private sealed class RouteService(List<string> steps, string name, bool available)
        : TechnicalExtractStep<CustomerIn, Context>
    {
        public override Task<(TechnicalStepResult<CustomerIn> Result, Context Context)> ExecuteAsync(
            CustomerIn input, Context context, CancellationToken ct)
        {
            steps.Add($"Extract {name}");
            if (!available)
                return Task.FromResult<(TechnicalStepResult<CustomerIn>, Context)>(
                    (new TechnicalStepResult<CustomerIn>.Failure(new TechnicalFailure("The route service is unavailable")),
                        context));
            input.Enrichments.Add($"route:{name}");
            return Task.FromResult<(TechnicalStepResult<CustomerIn>, Context)>(
                (new TechnicalStepResult<CustomerIn>.Success(input), context));
        }
    }

    /// <summary>A route service call that fails with an exception the step does not catch.</summary>
    private sealed class ThrowingRouteService : TechnicalExtractStep<CustomerIn, Context>
    {
        public override Task<(TechnicalStepResult<CustomerIn> Result, Context Context)> ExecuteAsync(
            CustomerIn input, Context context, CancellationToken ct) =>
            throw new HttpRequestException("Service unavailable", null, HttpStatusCode.ServiceUnavailable);
    }

    private static Context GetInitialContext(string customerId)
    {
        var metadata = new Dictionary<string, string> { { ContextKeyCustomerId, customerId } };
        return new Context(metadata);
    }

    private ExtractorBuilder<CustomerIn, CustomerOut, Context> GetPipelineBuilder(
        IServiceProvider serviceProvider, bool withIdempotency = true)
    {
        var builder = ExtractorBuilder<CustomerIn, CustomerOut, Context>.Create("Test", serviceProvider)
            .WithDeserializer(new CustomerDeserializer());
        if (withIdempotency)
            builder.WithIdempotency(
                (input, _) => input.CustomerId,
                (input, _) => input.EventDate);
        return builder
            .WithExtractor(new CustomerExtractor())
            .WithValidator(new CustomerValidator())
            .WithTransformer(new CustomerTransformer())
            .WithSerializer(new CustomerSerializer())
            .WithDaprServiceInvoker(
                appId: "reconciler",
                source: new Uri("urn:test:crm"),
                type: "com.test.customer.extracted",
                httpClientFactory: _ => _serviceInvocationClient)
            .WithBusinessIncidents(context => context.Metadata[ContextKeyCustomerId],
                context => context.Metadata[ContextKeyCustomerId]);
    }

    private ExtractorBuilder<CustomerIn, CustomerOut, Context> GetPipelineBuilderWithoutExtractors(
        IServiceProvider serviceProvider)
    {
        return ExtractorBuilder<CustomerIn, CustomerOut, Context>.Create("Test", serviceProvider)
            .WithDeserializer(new CustomerDeserializer())
            .WithIdempotency(
                (input, _) => input.CustomerId,
                (input, _) => input.EventDate)
            // No extractors - they will be added by individual tests
            .WithValidator(new CustomerValidator())
            .WithTransformer(new CustomerTransformer())
            .WithSerializer(new CustomerSerializer())
            .WithDaprServiceInvoker(
                appId: "reconciler",
                source: new Uri("urn:test:crm"),
                type: "com.test.customer.extracted",
                httpClientFactory: _ => _serviceInvocationClient)
            .WithBusinessIncidents(context => context.Metadata[ContextKeyCustomerId],
                context => context.Metadata[ContextKeyCustomerId]);
    }

    private sealed class StubHttpMessageHandler : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
            CancellationToken cancellationToken)
            => Task.FromResult(new HttpResponseMessage(System.Net.HttpStatusCode.OK));
    }

    private static void AssertIdempotencyContextExists(Context context)
    {
        Assert.True(context.Metadata.ContainsKey(IdempotencyContextKeys.Id));
        Assert.True(context.Metadata.ContainsKey(IdempotencyContextKeys.Date));
        Assert.True(context.Metadata.ContainsKey(IdempotencyContextKeys.Hash));
    }
}
