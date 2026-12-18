using Dapr.Client;
using Intropy.Framework.Hosting.Jobs;
using Intropy.Framework.Hosting.Test.Loader;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Intropy.Framework.Hosting.Test.Jobs;

/// <summary>INTROPY_JOB_MODE is process-wide, so these run one at a time.</summary>
[Collection(ProcessStateCollection.Name)]
public class JobModeConfigurationTests
{
    private const string Variable = "INTROPY_JOB_MODE";

    [Theory]
    [InlineData(null, null)]
    [InlineData("", null)]
    [InlineData("once", "Once")]
    [InlineData(" Triggered ", "Triggered")]
    [InlineData("TRIGGERED", "Triggered")]
    public void Parse_AcceptsOnceAndTriggered(string? value, string? expected)
    {
        Assert.Equal(expected, JobOptions.ParseMode(value)?.ToString());
    }

    [Theory]
    [InlineData("cron")]
    [InlineData("cronjob")]
    [InlineData("scheduler")]
    public void Parse_RejectsAnythingElse_NamingTheVariable(string value)
    {
        var e = Assert.Throws<InvalidOperationException>(() => JobOptions.ParseMode(value));
        Assert.Contains(Variable, e.Message);
    }

    [Fact]
    public void WithoutTheVariable_TheJobRunsOnce()
    {
        var provider = Register(null);

        Assert.NotNull(provider.GetService<JobRunner>());
        Assert.Null(provider.GetService<JobTriggers>());
        Assert.DoesNotContain(provider.GetServices<IHostedService>(), s => s is TriggeredJobService);
    }

    [Fact]
    public void Triggered_RunsTheJobOnItsTrigger_InsteadOfOnce()
    {
        var provider = Register("triggered");

        Assert.Null(provider.GetService<JobRunner>());
        Assert.Equal(["test-job-trigger"], provider.GetRequiredService<JobTriggers>().BindingNames);
        Assert.Contains(provider.GetServices<IHostedService>(), s => s is TriggeredJobService);
    }

    [Fact]
    public void Triggered_TakesTheTriggerBindingSetInCode()
    {
        var provider = Register("triggered", o => o.TriggerBinding = "nightly");

        Assert.Equal(["nightly"], provider.GetRequiredService<JobTriggers>().BindingNames);
    }

    [Fact]
    public void AddJob_FailsOnAnInvalidValue()
    {
        Assert.Throws<InvalidOperationException>(() => Register("sometimes"));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(65536)]
    public void AddJob_FailsOnAnInvalidCallbackPort(int port)
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => Register(null, o => o.CallbackPort = port));
    }

    private static ServiceProvider Register(string? value, Action<JobOptions>? configure = null)
    {
        Environment.SetEnvironmentVariable(Variable, value);
        try
        {
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton(_ => new DaprClientBuilder().Build());
            services.AddJob<ServiceCollectionExtensionsTests.TestJob>(o =>
            {
                o.JobName = "test-job";
                configure?.Invoke(o);
            });
            return services.BuildServiceProvider();
        }
        finally
        {
            Environment.SetEnvironmentVariable(Variable, null);
        }
    }
}
