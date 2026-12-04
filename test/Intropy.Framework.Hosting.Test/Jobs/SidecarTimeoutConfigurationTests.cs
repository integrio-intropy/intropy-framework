using Dapr.Client;
using Intropy.Framework.Hosting.Jobs;
using Intropy.Framework.Hosting.Test.Loader;
using Microsoft.Extensions.DependencyInjection;

namespace Intropy.Framework.Hosting.Test.Jobs;

/// <summary>INTROPY_JOB_SIDECAR_TIMEOUT_SECONDS is process-wide, so these run one at a time.</summary>
[Collection(ProcessStateCollection.Name)]
public class SidecarTimeoutConfigurationTests
{
    private const string Variable = "INTROPY_JOB_SIDECAR_TIMEOUT_SECONDS";

    [Theory]
    [InlineData(null, null)]
    [InlineData("", null)]
    [InlineData("  ", null)]
    [InlineData("90", 90)]
    [InlineData(" 120 ", 120)]
    [InlineData("1", 1)]
    public void Parse_AcceptsPositiveWholeSeconds(string? value, int? expectedSeconds)
    {
        var expected = expectedSeconds is { } s ? TimeSpan.FromSeconds(s) : (TimeSpan?)null;

        Assert.Equal(expected, JobOptions.ParseSidecarTimeout(value));
    }

    [Theory]
    [InlineData("0")]
    [InlineData("-5")]
    [InlineData("1.5")]
    [InlineData("00:01:30")]
    [InlineData("90s")]
    [InlineData("+90")]
    public void Parse_RejectsAnythingElse_NamingTheVariable(string value)
    {
        var e = Assert.Throws<InvalidOperationException>(() => JobOptions.ParseSidecarTimeout(value));
        Assert.Contains(Variable, e.Message);
    }

    [Fact]
    public void AddJob_TakesTheDeploymentsSetting()
    {
        var options = Resolve("90");

        Assert.Equal(TimeSpan.FromSeconds(90), options.SidecarTimeout);
    }

    [Fact]
    public void AddJob_DefaultsTo60Seconds_WithoutTheVariable()
    {
        var options = Resolve(null);

        Assert.Equal(TimeSpan.FromSeconds(60), options.SidecarTimeout);
    }

    [Fact]
    public void AddJob_CodeWinsOverTheVariable()
    {
        var options = Resolve("90", o => o.SidecarTimeout = TimeSpan.FromSeconds(15));

        Assert.Equal(TimeSpan.FromSeconds(15), options.SidecarTimeout);
    }

    [Fact]
    public void AddJob_FailsOnAnInvalidValue()
    {
        Assert.Throws<InvalidOperationException>(() => Resolve("soon"));
    }

    private static JobOptions Resolve(string? value, Action<JobOptions>? configure = null)
    {
        Environment.SetEnvironmentVariable(Variable, value);
        try
        {
            var services = new ServiceCollection();
            services.AddSingleton(_ => new DaprClientBuilder().Build());
            services.AddJob<ServiceCollectionExtensionsTests.TestJob>(o =>
            {
                o.JobName = "test-job";
                configure?.Invoke(o);
            });
            return services.BuildServiceProvider().GetRequiredService<JobOptions>();
        }
        finally
        {
            Environment.SetEnvironmentVariable(Variable, null);
        }
    }
}
