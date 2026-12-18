using System.Diagnostics;
using Intropy.Framework.Blocks.Shared;
using Intropy.Framework.Blocks.Shared.Batching;
using Intropy.Framework.Blocks.Shared.Steps;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;
using Microsoft.Extensions.Logging.Abstractions;

namespace Intropy.Framework.Blocks.Test.Shared.Batching;

file sealed class UpperCaseBatch : BatchStep<string, Context>
{
    public override string StepName => "Upper";

    public override Task<IReadOnlyList<StepResult<string>>> ExecuteBatchAsync(
        IReadOnlyList<(string Value, Context Context)> entries, CancellationToken ct) =>
        Task.FromResult<IReadOnlyList<StepResult<string>>>(
            [.. entries.Select(e => (StepResult<string>)new StepResult<string>.Success(e.Value.ToUpperInvariant()))]);
}

public sealed class ItemRunnerTests : IDisposable
{
    private readonly List<Activity> _stopped = [];
    private readonly ActivityListener _listener;
    private readonly ActivityTraceId[] _traces = [ActivityTraceId.CreateRandom(), ActivityTraceId.CreateRandom()];

    public ItemRunnerTests()
    {
        _listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name.StartsWith("Intropy.Framework.", StringComparison.Ordinal),
            Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
                _traces.Contains(options.TraceId) ||
                (options.Links?.Any(l => _traces.Contains(l.Context.TraceId)) ?? false)
                    ? ActivitySamplingResult.AllDataAndRecorded
                    : ActivitySamplingResult.None,
            ActivityStopped = activity =>
            {
                lock (_stopped) _stopped.Add(activity);
            }
        };
        ActivitySource.AddActivityListener(_listener);
    }

    private ActivityContext[] Parents =>
        [.. _traces.Select(t => new ActivityContext(t, ActivitySpanId.CreateRandom(), ActivityTraceFlags.Recorded))];

    private List<Activity> Pipelines()
    {
        lock (_stopped) return [.. _stopped.Where(s => s.DisplayName == "Pipeline.Test")];
    }

    [Fact]
    public async Task Complete_EndsEachItemSpanUnderItsOwnParent()
    {
        var parents = Parents;
        using (var run = ItemRunner.Start("Test", NullLogger.Instance, 2, 2, parents))
        {
            var results = await run.PerItemAsync(["a", "b"], (item, _, _) =>
                Task.FromResult<StepResult<string>>(new StepResult<string>.Success(item)), CancellationToken.None);
            for (var i = 0; i < results.Length; i++)
                run.Complete(i, results[i]);
        }

        var spans = Pipelines();
        Assert.Equal(2, spans.Count);
        for (var i = 0; i < parents.Length; i++)
        {
            var span = Assert.Single(spans, s => s.TraceId == parents[i].TraceId);
            Assert.Equal(parents[i].SpanId, span.ParentSpanId);
        }
    }

    [Fact]
    public async Task PerItemAsync_SetsTheItemSpanAsCurrent_AndDisposeRestoresTheCaller()
    {
        using var caller = new Activity("caller").Start();
        var seen = new Activity?[2];
        using (var run = ItemRunner.Start("Test", NullLogger.Instance, 2, 2, Parents))
        {
            Assert.Same(caller, Activity.Current);
            await run.PerItemAsync(["a", "b"], (item, i, _) =>
            {
                seen[i] = Activity.Current;
                return Task.FromResult(item);
            }, CancellationToken.None);
            Assert.Same(run.Spans[0], seen[0]);
            Assert.Same(run.Spans[1], seen[1]);
        }

        Assert.Same(caller, Activity.Current);
    }

    [Fact]
    public async Task AStretchThrowing_FailsThatItemsSpan_AndFailOpenEndsTheRest()
    {
        using (var run = ItemRunner.Start("Test", NullLogger.Instance, 1, 2, Parents))
        {
            var e = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                run.PerItemAsync(["a", "b"], (item, i, _) =>
                    i == 0 ? throw new InvalidOperationException("boom") : Task.FromResult(item),
                    CancellationToken.None));
            run.FailOpen(e);
        }

        Assert.All(Pipelines(), s => Assert.Equal(ActivityStatusCode.Error, s.Status));
    }

    [Fact]
    public async Task BatchAsync_GivesEachSucceedingItemTheBatchStepsVerdict()
    {
        using var run = ItemRunner.Start("Test", NullLogger.Instance, 2, 3, Parents.Append(default).ToArray());
        var failure = new StepResult<string>.Cancelled();
        (StepResult<string>, Context, CancellationToken)[] items =
        [
            (new StepResult<string>.Success("a"), new Context([]), CancellationToken.None),
            (failure, new Context([]), CancellationToken.None),
            (new StepResult<string>.Success("c"), new Context([]), CancellationToken.None)
        ];

        var output = await run.BatchAsync(items, new UpperCaseBatch(), CancellationToken.None);

        Assert.Equal("A", Assert.IsType<StepResult<string>.Success>(output[0].Result).Value);
        Assert.Same(failure, output[1].Result);
        Assert.Equal("C", Assert.IsType<StepResult<string>.Success>(output[2].Result).Value);
    }

    [Fact]
    public void Start_RejectsAParentCountThatDoesNotMatch() =>
        Assert.Throws<ArgumentException>(() => ItemRunner.Start("Test", NullLogger.Instance, 1, 3, Parents));

    public void Dispose() => _listener.Dispose();
}
