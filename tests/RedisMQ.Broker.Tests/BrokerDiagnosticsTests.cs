using System.Diagnostics;
using System.Diagnostics.Metrics;
using RedisMQ.Broker.Diagnostics;
using Xunit;

namespace RedisMQ.Broker.Tests;

// Observability Task 1: the dependency-free diagnostics core — instance attribution,
// shared gauge aggregation, and the log-sink contract that must never throw into the
// broker's hot path.
[Collection("ActivitySource")]
public sealed class BrokerDiagnosticsTests
{
    [Fact]
    public void Counter_carries_the_instance_tag()
    {
        using var diag = new BrokerDiagnostics("inst1");
        using var meter = new MeterCollector();
        diag.Count(diag.ReaperSweeps, new TagList());

        var record = Assert.Single(
            meter.For("redismq.reaper.sweeps"),
            r => r.Tags["broker.instance"] is "inst1");
        Assert.Equal(1, record.LongValue);
        Assert.Equal("inst1", record.Tags["broker.instance"]);
    }

    [Fact]
    public void Gauge_callbacks_with_identical_tags_sum_instead_of_replacing()
    {
        using var diag = new BrokerDiagnostics("inst-gauge");
        using var meter = new MeterCollector();
        using var first = diag.RegisterObservableGauge(
            "test.gauge", "{item}", "test", () => [new Measurement<long>(1,
                new TagList { { "vhost", "/" }, { "queue", "q" } })]);
        using var second = diag.RegisterObservableGauge(
            "test.gauge", "{item}", "test", () => [new Measurement<long>(2,
                new TagList { { "vhost", "/" }, { "queue", "q" } })]);

        var record = Assert.Single(meter.ObserveGauges("test.gauge"));
        Assert.Equal(3, record.LongValue);
        Assert.Equal("inst-gauge", record.Tags["broker.instance"]);
    }

    [Fact]
    public void Observable_gauge_handle_dispose_is_idempotent()
    {
        using var diag = new BrokerDiagnostics("inst-gauge-dispose");
        var handle = diag.RegisterObservableGauge(
            "test.gauge.dispose", "{item}", "test", () => []);

        handle.Dispose();
        handle.Dispose();
    }

    [Fact]
    public void Failing_gauge_callback_is_isolated_and_instance_tag_cannot_be_spoofed()
    {
        using var diag = new BrokerDiagnostics("inst-fault");
        using var meter = new MeterCollector();
        using var broken = diag.RegisterObservableGauge(
            "test.fault", "{item}", "test",
            () => throw new InvalidOperationException("bad gauge source"));
        using var healthy = diag.RegisterObservableGauge(
            "test.fault", "{item}", "test", () => [new Measurement<long>(7,
                new TagList
                {
                    { "queue", "q" },
                    { "broker.instance", "spoofed" },
                })]);

        var record = Assert.Single(meter.ObserveGauges("test.fault"));
        Assert.Equal(7, record.LongValue);
        Assert.Equal("inst-fault", record.Tags["broker.instance"]);
        Assert.Equal("q", record.Tags["queue"]);
    }

    [Fact]
    public void Disabled_sink_receives_no_entries()
    {
        var sink = new RecordingLogSink { Enabled = false };
        using var diag = new BrokerDiagnostics("inst-log", sink);
        diag.WriteLog(BrokerLogLevel.Warning, BrokerLogEvent.ReaperFailed, "ignored");

        Assert.Empty(sink.Entries);
    }

    [Fact]
    public void Null_sink_is_disabled_and_ignores_entries()
    {
        var sink = NullBrokerLogSink.Instance;

        Assert.False(sink.IsEnabled(BrokerLogLevel.Error));
        sink.Log(new BrokerLogEntry(
            BrokerLogLevel.Error, BrokerLogEvent.ReaperFailed, "ignored"));
    }

    [Fact]
    public void Sink_exception_is_swallowed()
    {
        var sink = new RecordingLogSink { ThrowOnLog = true };
        using var diag = new BrokerDiagnostics("inst-throw", sink);

        var thrown = Record.Exception(() =>
            diag.WriteLog(BrokerLogLevel.Error, BrokerLogEvent.ReaperFailed, "boom"));

        Assert.Null(thrown);
    }

    [Fact]
    public void Unsampled_publish_and_delivery_spans_return_null()
    {
        using var diag = new BrokerDiagnostics("inst-unsampled");
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == diag.ActivitySource.Name,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.None,
        };
        ActivitySource.AddActivityListener(listener);

        Assert.Null(diag.StartPublishActivity("/", "ex", "rk", 1));
        Assert.Null(diag.StartDeliverActivity("/", "q", 1, false, 1));
    }

    [Fact]
    public void Two_instances_remain_separately_attributable()
    {
        using var first = new BrokerDiagnostics("a");
        using var second = new BrokerDiagnostics("b");
        using var meter = new MeterCollector();
        first.Count(first.ReaperSweeps, new TagList());
        second.Count(second.ReaperSweeps, new TagList());

        // The listener is process-wide, so other tests' sweeps can arrive concurrently;
        // attribute to this test's instances instead of counting every record.
        List<MeasurementRecord> own = [.. meter.For("redismq.reaper.sweeps")
            .Where(r => r.Tags["broker.instance"] is "a" or "b")];
        Assert.Equal(2, own.Count);
        Assert.Contains(own, r => r.Tags["broker.instance"] is "a");
        Assert.Contains(own, r => r.Tags["broker.instance"] is "b");
    }

    [Fact]
    public void Dispose_is_idempotent()
    {
        var diag = new BrokerDiagnostics("dispose");
        diag.Dispose();
        diag.Dispose();
    }
}
