using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Core.Pipeline.Abstractions.Steps;

namespace Intropy.Framework.Core.Test.Pipeline.Core;

using Intropy.Framework.Core.Pipeline.Core;

/// <summary>
/// A cancellation keeps what it says through the rest of the pipeline: the step's reason, and
/// whether it is a duplicate.
/// </summary>
public class PipelineCancellationTests
{
    [Fact]
    public async Task ABusinessStepsReason_ReachesThePipelinesResult_ThroughLaterSteps()
    {
        var later = new Length();

        var (result, _, _) = await Pipeline.Start("order", "ctx")
            .AddStep(new CancelsBusiness("test order"))
            .AddStep(later);

        var cancelled = Assert.IsType<StepResult<int>.Cancelled>(result);
        Assert.Equal("test order", cancelled.Reason);
        Assert.False(later.Ran);
    }

    [Fact]
    public async Task ATechnicalStepsReason_ReachesThePipelinesResult()
    {
        var (result, _, _) = await Pipeline.Start("order", "ctx")
            .AddStep(new CancelsTechnical("not for this system"))
            .AddStep(new Length());

        Assert.Equal("not for this system", Assert.IsType<StepResult<int>.Cancelled>(result).Reason);
    }

    [Fact]
    public async Task ACancellationWithoutAReason_HasNone()
    {
        var (result, _, _) = await Pipeline.Start("order", "ctx").AddStep(new CancelsBusiness(null));

        Assert.Null(Assert.IsType<StepResult<string>.Cancelled>(result).Reason);
    }

    [Fact]
    public async Task ADuplicate_StaysADuplicate_ThroughLaterSteps()
    {
        var input = Task.FromResult<(StepResult<string>, string, CancellationToken)>(
            (new StepResult<string>.Duplicate("same data"), "ctx", CancellationToken.None));

        var (result, _, _) = await input.AddStep(new Length());

        Assert.Equal("same data", Assert.IsType<StepResult<int>.Duplicate>(result).Reason);
    }

    [Fact]
    public void ADuplicate_IsACancellation()
    {
        StepResult<string> result = new StepResult<string>.Duplicate();

        Assert.IsAssignableFrom<StepResult<string>.Cancelled>(result);
    }

    private sealed class CancelsBusiness(string? reason) : BusinessStep<string, string, string>
    {
        public override string StepName => "Validate";

        public override Task<(BusinessStepResult<string> Result, string Context)> ExecuteAsync(string input,
            string context, CancellationToken ct) =>
            Task.FromResult<(BusinessStepResult<string>, string)>(
                (new BusinessStepResult<string>.Cancelled(reason), context));
    }

    private sealed class CancelsTechnical(string? reason) : TechnicalStep<string, string, string>
    {
        public override string StepName => "Filter";

        public override Task<(TechnicalStepResult<string> Result, string Context)> ExecuteAsync(string input,
            string context, CancellationToken ct) =>
            Task.FromResult<(TechnicalStepResult<string>, string)>(
                (new TechnicalStepResult<string>.Cancelled(reason), context));
    }

    private sealed class Length : TechnicalStep<string, int, string>
    {
        public bool Ran { get; private set; }

        public override string StepName => "Length";

        public override Task<(TechnicalStepResult<int> Result, string Context)> ExecuteAsync(string input,
            string context, CancellationToken ct)
        {
            Ran = true;
            return Task.FromResult<(TechnicalStepResult<int>, string)>(
                (new TechnicalStepResult<int>.Success(input.Length), context));
        }
    }
}
