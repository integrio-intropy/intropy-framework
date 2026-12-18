using Intropy.Framework.Blocks.Extractor.Steps;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.Shared.Batching;
using Intropy.Framework.Blocks.Shared.Steps;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Core.Pipeline.Core;
using Microsoft.Extensions.Logging.Abstractions;

namespace Intropy.Framework.Blocks.Test.Shared.Batching;

file sealed class AppendExtractor(string suffix) : ExtractStep<string, Context>
{
    public override Task<(BusinessStepResult<string> Result, Context Context)> ExecuteAsync(
        string input, Context context, CancellationToken ct) =>
        Task.FromResult<(BusinessStepResult<string>, Context)>(
            (new BusinessStepResult<string>.Success(input + suffix), context));
}

file sealed class AppendBatchExtractor(string suffix) : BatchExtractStep<string, Context>
{
    public int Calls { get; private set; }

    public override Task<IReadOnlyList<StepResult<string>>> ExecuteBatchAsync(
        IReadOnlyList<(string Value, Context Context)> entries, CancellationToken ct)
    {
        Calls++;
        return Task.FromResult<IReadOnlyList<StepResult<string>>>(
            [.. entries.Select(e => (StepResult<string>)new StepResult<string>.Success(e.Value + suffix))]);
    }
}

public class ExtractorChainTests
{
    [Fact]
    public async Task PerItemAndBatchExtractors_RunInTheOrderAdded()
    {
        var batch1 = new AppendBatchExtractor("[B1]");
        var batch2 = new AppendBatchExtractor("[B2]");
        var chain = new ExtractorChain<string, Context>(
        [
            (new AppendExtractor("[p1]"), null),
            (new AppendExtractor("[p2]"), null),
            (null, batch1),
            (new AppendExtractor("[p3]"), null),
            (null, batch2),
            (new AppendExtractor("[p4]"), null)
        ]);

        using var run = ItemRunner.Start("Test", NullLogger.Instance, 2, 2);
        var started = await run.PerItemAsync(["a", "b"], (item, _, token) =>
            Pipeline.Start(item, new Context([]), token).AddExtractSteps(chain.Leading), CancellationToken.None);
        var extracted = await chain.RunBatchesAsync(run, started, CancellationToken.None);

        Assert.Equal(["a[p1][p2][B1][p3][B2][p4]", "b[p1][p2][B1][p3][B2][p4]"],
            extracted.Select(e => Assert.IsType<StepResult<string>.Success>(e.Result).Value));
        Assert.Equal(1, batch1.Calls);
        Assert.Equal(1, batch2.Calls);
    }

    [Fact]
    public void WithoutBatchExtractors_EveryExtractorLeads()
    {
        var chain = new ExtractorChain<string, Context>(
            [(new AppendExtractor("1"), null), (new AppendExtractor("2"), null)]);

        Assert.Equal(2, chain.Leading.Count);
    }
}
