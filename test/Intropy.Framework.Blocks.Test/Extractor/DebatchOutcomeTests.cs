using CloudNative.CloudEvents;
using Intropy.Contracts.BusinessIncidentService;
using Intropy.Framework.Blocks.Extractor;
using Intropy.Framework.Core.Pipeline.Abstractions.Failures;
using Intropy.Framework.Core.Pipeline.Abstractions.Results;

namespace Intropy.Framework.Blocks.Test.Extractor;

public class DebatchOutcomeTests
{
    // One letter per item: P published, D duplicate, I routed incident, N a business failure not to be
    // tried again, R a business failure to be tried again, T technical failure, A aborted.
    private static StepResult<CloudEvent> Item(char kind) => kind switch
    {
        'P' => new StepResult<CloudEvent>.Success(new CloudEvent { Id = "e" }),
        'D' => new StepResult<CloudEvent>.Cancelled(),
        'I' => new StepResult<CloudEvent>.RoutedIncident(new CloudEvent(), "rejected"),
        'N' => new StepResult<CloudEvent>.BusinessFailure(new BusinessIncidentData { Description = "rejected" }, false),
        'R' => new StepResult<CloudEvent>.BusinessFailure(new BusinessIncidentData { Description = "down" }),
        'T' => new StepResult<CloudEvent>.TechnicalFailure(new TechnicalFailure("down")),
        'A' => new StepResult<CloudEvent>.Aborted(),
        _ => throw new ArgumentOutOfRangeException(nameof(kind))
    };

    [Theory]
    [InlineData("", "Success")]
    [InlineData("PPP", "Success")]
    [InlineData("PDP", "Success")]
    [InlineData("DDD", "Cancelled")]
    [InlineData("PIP", "RoutedIncident")]
    [InlineData("PNP", "RoutedIncident")]
    [InlineData("DII", "RoutedIncident")]
    [InlineData("PTP", "TechnicalFailure")]
    [InlineData("PRP", "TechnicalFailure")]
    [InlineData("ITD", "TechnicalFailure")]
    [InlineData("PAP", "Aborted")]
    [InlineData("TAI", "Aborted")]
    public void Fold_GivesTheFileOneOutcome(string items, string expected)
    {
        var result = DebatchOutcome.Fold([.. items.Select(Item)]);

        Assert.Equal(expected, result.GetType().Name);
    }

    [Fact]
    public void Fold_ASuccessCarriesThePublishedEvents_NotTheIncidents()
    {
        var published = new CloudEvent { Id = "a" };
        var result = DebatchOutcome.Fold(
        [
            new StepResult<CloudEvent>.Success(published),
            new StepResult<CloudEvent>.RoutedIncident(new CloudEvent(), "rejected")
        ]);

        var routed = Assert.IsType<StepResult<IReadOnlyList<CloudEvent>>.RoutedIncident>(result);
        Assert.Same(published, Assert.Single(routed.Value));
        Assert.Equal("1 of 2 items raised business incidents", routed.Description);
    }

    [Fact]
    public void Fold_ATechnicalFailureSaysHowManyItemsAreNotDone_AndTheFirstReason()
    {
        var result = DebatchOutcome.Fold([.. "PTR".Select(Item)]);

        var failure = Assert.IsType<StepResult<IReadOnlyList<CloudEvent>>.TechnicalFailure>(result);
        Assert.Equal("2 of 3 items are not done, so the file is kept: down", failure.Value.Description);
    }
}
