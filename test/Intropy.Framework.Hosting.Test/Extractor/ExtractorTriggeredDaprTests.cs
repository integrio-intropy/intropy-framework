using System.Globalization;
using System.Net;
using System.Text;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using Intropy.Framework.Hosting.Test.Loader;
using Intropy.Framework.Hosting.Test.Messaging;
using Intropy.Framework.Testing.Delivery;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Intropy.Framework.Hosting.Test.Extractor;

/// <summary>
/// An extractor deployed to run on triggers: the same registration as a run-once extractor, with
/// <c>INTROPY_JOB_MODE=triggered</c>, triggered by a real Dapr sidecar's cron input binding.
/// </summary>
[Trait("Category", "Integration")]
[Collection(ProcessStateCollection.Name)]
public class ExtractorTriggeredDaprTests
{
    private const string ValidInput = """{"Id":"input-42","Version":"2026-01-15T09:30:00+00:00","Valid":true}""";

    private static string Trigger(string name) => $"""
        apiVersion: dapr.io/v1alpha1
        kind: Component
        metadata:
          name: {name}
        spec:
          type: bindings.cron
          version: v1
          metadata:
            - name: schedule
              value: "@every 1s"
            - name: direction
              value: input
        """;

    [Fact]
    public async Task ACronBinding_SweepsTheSource_OnEachTrigger()
    {
        var appPort = AppCallbackDelivery.AvailablePort();
        var fakes = new ExtractorSweepTestProcess.SweepFakes();
        fakes.Files.AddFile("order-1.json", ValidInput);
        Environment.SetEnvironmentVariable("INTROPY_JOB_MODE", "triggered");
        Environment.SetEnvironmentVariable("APP_PORT", appPort.ToString(CultureInfo.InvariantCulture));
        IContainer? daprd = null;
        try
        {
            using var host = new HostBuilder().ConfigureServices(services =>
            {
                foreach (var service in fakes.CreateServices())
                    services.Add(service);
            }).Build();
            var component = host.RunComponentAsync();
            using (var client = new AppCallbackClient(appPort))
                await client.WaitUntilListeningAsync();

            daprd = new ContainerBuilder("daprio/daprd:1.18.1")
                .WithExtraHost("host.docker.internal", "host-gateway")
                .WithResourceMapping(Encoding.UTF8.GetBytes(Trigger("orders-extractor-trigger")), "/resources/trigger.yaml")
                .WithCommand("./daprd", "--app-id", "orders-extractor",
                    "--app-port", appPort.ToString(CultureInfo.InvariantCulture),
                    "--app-protocol", "grpc", "--app-channel-address", "host.docker.internal",
                    "--dapr-http-port", "3500", "--resources-path", "/resources")
                .WithPortBinding(3500, true)
                .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(request => request
                    .ForPort(3500).ForPath("/v1.0/healthz").ForStatusCode(HttpStatusCode.NoContent)))
                .Build();
            await daprd.StartAsync();

            await WaitUntilAsync(() => fakes.Topic.Events.Count == 1 && fakes.Files.Files.Count == 0);
            fakes.Files.AddFile("order-2.json", ValidInput);
            await WaitUntilAsync(() => fakes.Topic.Events.Count == 2 && fakes.Files.Files.Count == 0);
            host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();

            Assert.Equal(0, await component.WaitAsync(TimeSpan.FromSeconds(30)));
        }
        finally
        {
            Environment.SetEnvironmentVariable("INTROPY_JOB_MODE", null);
            Environment.SetEnvironmentVariable("APP_PORT", null);
            if (daprd is not null)
                await daprd.DisposeAsync();
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "The condition was not met in time");
            await Task.Delay(100);
        }
    }
}
