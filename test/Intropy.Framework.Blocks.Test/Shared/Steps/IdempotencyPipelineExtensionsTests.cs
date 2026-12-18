using Intropy.Framework.Blocks.Shared.Steps;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Intropy.Framework.Core.Pipeline.Core;

namespace Intropy.Framework.Blocks.Test.Shared.Steps;

/// <summary>
/// Only the idempotency check's own cancellation is a duplicate; a cancellation from an earlier
/// step is that step's decision and stays one.
/// </summary>
public class IdempotencyPipelineExtensionsTests
{
    [Fact]
    public async Task ACancellationByTheCheck_IsADuplicate_WhateverCheckItIs()
    {
        var (result, _, _) = await Pipeline.Start("order", "ctx")
            .AddIdempotencyCheck(new Check(new TechnicalStepResult<string>.Cancelled("same data")));

        Assert.Equal("same data", Assert.IsType<StepResult<string>.Duplicate>(result).Reason);
    }

    [Fact]
    public async Task ACancellationByAnEarlierStep_PassesThroughUnchanged_AndTheCheckDoesNotRun()
    {
        var check = new Check(new TechnicalStepResult<string>.Cancelled());
        var input = Task.FromResult<(StepResult<string>, string, CancellationToken)>(
            (new StepResult<string>.Cancelled("test order"), "ctx", CancellationToken.None));

        var (result, _, _) = await input.AddIdempotencyCheck(check);

        Assert.Equal("test order", Assert.IsType<StepResult<string>.Cancelled>(result).Reason);
        Assert.False(check.Ran);
    }

    [Fact]
    public async Task AnItemTheCheckLetsThrough_Continues()
    {
        var (result, _, _) = await Pipeline.Start("order", "ctx")
            .AddIdempotencyCheck(new Check(new TechnicalStepResult<string>.Success("order")));

        Assert.Equal("order", Assert.IsType<StepResult<string>.Success>(result).Value);
    }

    [Fact]
    public async Task WithoutACheck_TheInputPassesThrough()
    {
        var (result, _, _) = await Pipeline.Start("order", "ctx").AddIdempotencyCheck(null);

        Assert.IsType<StepResult<string>.Success>(result);
    }

    private sealed class Check(TechnicalStepResult<string> answer) : IdempotencyCheckStep<string, string>
    {
        public bool Ran { get; private set; }

        public override Task<(TechnicalStepResult<string> Result, string Context)> ExecuteAsync(string input,
            string context, CancellationToken ct)
        {
            Ran = true;
            return Task.FromResult((answer, context));
        }
    }
}
