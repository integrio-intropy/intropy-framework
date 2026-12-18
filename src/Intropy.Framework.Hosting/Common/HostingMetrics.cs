using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using Intropy.Framework.Hosting.Jobs;
using Intropy.Framework.Hosting.Sweeps;
using Intropy.Framework.Hosting.Messaging;

namespace Intropy.Framework.Hosting.Common;

/// <summary>
/// The Hosting package's metrics: one run-to-completion job run, one swept item, one consumed
/// message and one gateway request at a time. Subscribe with <c>AddMeter(IntropyTelemetry.Meters)</c>.
/// </summary>
internal static class HostingMetrics
{
    internal const string MeterName = "Intropy.Framework.Hosting";

    private static readonly string? Version = typeof(HostingMetrics).Assembly
        .GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion.Split('+')[0];

    private static readonly Meter Meter = new(MeterName, Version);

    // A job runs for seconds to an hour; the default buckets stop at 10 seconds.
    private static readonly double[] JobDurationBuckets = [1, 5, 10, 30, 60, 120, 300, 600, 1800, 3600];

    // The OpenTelemetry messaging conventions' advised boundaries.
    private static readonly double[] MessageDurationBuckets =
        [0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10];

    private static readonly Counter<long> JobRuns = Meter.CreateCounter<long>(
        "intropy.job.runs", "{run}", "Job runs, by outcome.");

    private static readonly Histogram<double> JobDuration = Meter.CreateHistogram(
        "intropy.job.duration", "s", "Duration of job runs, by outcome. Waiting for the Dapr sidecar and shutting it down are not included.",
        advice: new InstrumentAdvice<double> { HistogramBucketBoundaries = JobDurationBuckets });

    private static readonly Counter<long> Triggers = Meter.CreateCounter<long>(
        "intropy.job.triggers", "{trigger}",
        "Triggers that reached a job, by whether they started a run or were skipped.");

    private static readonly Counter<long> SweptItems = Meter.CreateCounter<long>(
        "intropy.sweep.items", "{item}", "Source items swept, of every kind of source (files included), by outcome.");

    private static readonly Counter<long> PolledReads = Meter.CreateCounter<long>(
        "intropy.sweep.reads", "{read}",
        "Reads of polled source ports (such as a database query), by result: pages, empty or not_ready. Their items are counted on intropy.sweep.items.");

    private static readonly Counter<long> ConsumedMessages = Meter.CreateCounter<long>(
        "messaging.client.consumed.messages", "{message}",
        "Messages the sidecar delivered to a subscribing block, by outcome.");

    private static readonly Histogram<double> ProcessDuration = Meter.CreateHistogram(
        "messaging.process.duration", "s",
        "Duration of processing one message through a Transactional Integration's send pipeline or a loader route.",
        advice: new InstrumentAdvice<double> { HistogramBucketBoundaries = MessageDurationBuckets });

    // A bulk delivery is processed as one unit, so it has no per-message duration: its messages are
    // counted on messaging.client.consumed.messages, and the batch's time is recorded here, once.
    private static readonly Histogram<double> BatchProcessDuration = Meter.CreateHistogram(
        "intropy.messaging.batch.process.duration", "s",
        "Duration of processing one bulk delivery through a bulk loader route.",
        advice: new InstrumentAdvice<double> { HistogramBucketBoundaries = MessageDurationBuckets });

    private static readonly Counter<long> GatewayRequests = Meter.CreateCounter<long>(
        "intropy.gateway.requests", "{request}", "Requests a gateway received, by outcome.");

    private static readonly Histogram<double> GatewayDuration = Meter.CreateHistogram(
        "intropy.gateway.duration", "s",
        "Duration of handling one gateway request, from the first byte read to the outcome.",
        advice: new InstrumentAdvice<double> { HistogramBucketBoundaries = MessageDurationBuckets });

    private static readonly ConcurrentDictionary<InFlightRegistration, byte> InFlightRegistrations = new();

    static HostingMetrics() =>
        Meter.CreateObservableUpDownCounter("intropy.messaging.active_messages", ObserveActiveMessages, "{message}",
            "Messages a subscribing block is processing.");

    /// <summary>Counts a job run and, when it started, records its duration. A run the Dapr sidecar
    /// never let start has no duration.</summary>
    internal static void RecordJobRun(string jobName, JobOutcome outcome, TimeSpan? duration = null)
    {
        var tags = new TagList
        {
            { "intropy.job.name", jobName },
            { "intropy.job.outcome", outcome.ToTagValue() }
        };
        JobRuns.Add(1, tags);
        if (duration is { } elapsed)
            JobDuration.Record(elapsed.TotalSeconds, tags);
    }

    /// <summary>Counts a trigger that reached a job: <paramref name="started"/> when it started a
    /// run, otherwise skipped.</summary>
    internal static void RecordJobTrigger(string jobName, bool started) =>
        Triggers.Add(1, new TagList
        {
            { "intropy.job.name", jobName },
            { "intropy.job.trigger.result", started ? "started" : "skipped" }
        });

    internal static void RecordGatewayRequest(string componentName, string sourcePort, string outcome,
        TimeSpan duration)
    {
        var tags = new TagList
        {
            { "intropy.component.name", componentName },
            { "intropy.source.port", sourcePort },
            { "intropy.gateway.outcome", outcome }
        };
        GatewayRequests.Add(1, tags);
        GatewayDuration.Record(duration.TotalSeconds, tags);
    }

    /// <summary>Records one swept item of any kind of source, files included.</summary>
    /// <param name="componentName">The component sweeping the item.</param>
    /// <param name="sourcePort">The port the item was swept from.</param>
    /// <param name="outcome">The item's final outcome, as <see cref="OutcomeName(SweepOutcome, bool)"/>
    /// names it.</param>
    internal static void RecordSweptItem(string componentName, string sourcePort, string outcome) =>
        SweptItems.Add(1, new TagList
        {
            { "intropy.component.name", componentName },
            { "intropy.source.port", sourcePort },
            { "intropy.sweep.outcome", outcome }
        });

    /// <summary>Records one read of a polled source port.</summary>
    /// <param name="componentName">The component reading the port.</param>
    /// <param name="sourcePort">The port read.</param>
    /// <param name="result">What the read found: <c>pages</c>, <c>empty</c> or <c>not_ready</c>.</param>
    internal static void RecordPolledRead(string componentName, string sourcePort, string result) =>
        PolledReads.Add(1, new TagList
        {
            { "intropy.component.name", componentName },
            { "intropy.source.port", sourcePort },
            { "intropy.sweep.read.result", result }
        });

    /// <summary>Records one message delivered to a subscribing block.</summary>
    /// <param name="componentName">The component consuming the message.</param>
    /// <param name="pubSubName">The pub/sub component the message was delivered from.</param>
    /// <param name="topic">The topic the message was delivered from.</param>
    /// <param name="outcome">As <see cref="OutcomeName(PipelineOutcome)"/> names it:
    /// <c>completed</c>, <c>rejected</c> (a business incident was routed for it), <c>duplicate</c>,
    /// <c>unrouted</c> (no route handles it: a loader's event type, or a Transactional
    /// Integration's file), <c>failed</c>, <c>interrupted</c> (by the host stopping, or delivered
    /// after stopping began: left for redelivery, but not a failure) or <c>probe</c>.</param>
    /// <param name="errorType">Set when the message failed, or was unrouted and left for
    /// redelivery.</param>
    /// <param name="duration">How long processing took; <see langword="null"/> when the message
    /// was not processed, so it stays out of <c>messaging.process.duration</c>.</param>
    /// <param name="route">The loader route that handled the message, if any.</param>
    internal static void RecordConsumedMessage(string componentName, string pubSubName, string topic, string outcome,
        string? errorType, TimeSpan? duration, string? route = null)
    {
        var tags = new TagList
        {
            { MessagingAttributes.System, MessagingAttributes.DaprSystem },
            { MessagingAttributes.OperationName, MessagingAttributes.Process },
            { MessagingAttributes.DestinationName, topic },
            { MessagingAttributes.PubSubName, pubSubName },
            { MessagingAttributes.ComponentName, componentName },
            { MessagingAttributes.MessageOutcome, outcome }
        };
        if (errorType is not null)
            tags.Add(MessagingAttributes.ErrorType, errorType);
        if (route is not null)
            tags.Add(MessagingAttributes.LoaderRoute, route);
        ConsumedMessages.Add(1, tags);
        if (duration is { } elapsed)
            ProcessDuration.Record(elapsed.TotalSeconds, tags);
    }

    /// <summary>Records how long one bulk delivery took to process, on
    /// <c>intropy.messaging.batch.process.duration</c>. Its messages are counted one by one through
    /// <see cref="RecordConsumedMessage"/>, without a duration of their own.</summary>
    internal static void RecordBatchProcessDuration(string componentName, string pubSubName, string topic,
        string? route, TimeSpan duration)
    {
        var tags = new TagList
        {
            { MessagingAttributes.System, MessagingAttributes.DaprSystem },
            { MessagingAttributes.OperationName, MessagingAttributes.Process },
            { MessagingAttributes.DestinationName, topic },
            { MessagingAttributes.PubSubName, pubSubName },
            { MessagingAttributes.ComponentName, componentName }
        };
        if (route is not null)
            tags.Add(MessagingAttributes.LoaderRoute, route);
        BatchProcessDuration.Record(duration.TotalSeconds, tags);
    }

    /// <summary>Reports <paramref name="count"/> as a subscribing block's messages in flight, on
    /// <c>intropy.messaging.active_messages</c>, until the returned registration is disposed.</summary>
    internal static IDisposable TrackActiveMessages(string componentName, string pubSubName, string topic,
        Func<int> count)
    {
        var tags = new TagList
        {
            { MessagingAttributes.System, MessagingAttributes.DaprSystem },
            { MessagingAttributes.ComponentName, componentName }
        };
        // A consumer that takes whatever its Subscription delivers has no single topic to name.
        if (topic.Length > 0)
            tags.Add(MessagingAttributes.DestinationName, topic);
        if (pubSubName.Length > 0)
            tags.Add(MessagingAttributes.PubSubName, pubSubName);
        var registration = new InFlightRegistration(tags, count);
        InFlightRegistrations.TryAdd(registration, 0);
        return registration;
    }

    private static IEnumerable<Measurement<int>> ObserveActiveMessages() =>
        InFlightRegistrations.Keys.Select(r => new Measurement<int>(r.Count(), r.Tags));

    /// <summary>Names how a message ended (<c>intropy.message.outcome</c>), in the completion
    /// span's words when it was completed (<see cref="OutcomeNames"/>).</summary>
    internal static string OutcomeName(PipelineOutcome outcome) => outcome.Outcome switch
    {
        MessageOutcome.Processed when outcome.Rejected => OutcomeNames.Rejected,
        MessageOutcome.Processed => OutcomeNames.Completed,
        MessageOutcome.Skipped => OutcomeNames.Duplicate,
        MessageOutcome.Interrupted => OutcomeNames.Interrupted,
        MessageOutcome.Unrouted => OutcomeNames.Unrouted,
        MessageOutcome.Probe => OutcomeNames.Probe,
        _ => OutcomeNames.Failed
    };

    /// <summary>Names how a swept item ended (<c>intropy.sweep.outcome</c>), in the completion
    /// span's words when it was completed (<see cref="OutcomeNames"/>).</summary>
    /// <param name="outcome">The item's final outcome.</param>
    /// <param name="incidentRouted">Whether a business incident was routed for a consumed item.</param>
    internal static string OutcomeName(SweepOutcome outcome, bool incidentRouted) => outcome switch
    {
        SweepOutcome.Consumed when incidentRouted => OutcomeNames.Rejected,
        SweepOutcome.Consumed => OutcomeNames.Completed,
        SweepOutcome.Duplicate => OutcomeNames.Duplicate,
        SweepOutcome.Aborted => OutcomeNames.Interrupted,
        _ => OutcomeNames.Failed
    };

    private sealed class InFlightRegistration(TagList tags, Func<int> count) : IDisposable
    {
        internal TagList Tags => tags;

        internal int Count() => count();

        public void Dispose() => InFlightRegistrations.TryRemove(this, out _);
    }
}
