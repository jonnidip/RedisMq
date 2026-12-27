using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Server;
using Xunit;

namespace RedisMQ.Broker.Tests;

// Observability Task 3: connection, channel, authentication, vhost and permission
// instrumentation — counted once per event, attributed to the instance, with no
// credentials in any log entry.
public sealed class ConnectionDiagnosticsTests
{
    [Fact]
    public async Task Connection_and_channel_lifecycle_are_counted_and_gauged()
    {
        using var diag = new BrokerDiagnostics("conn1");
        using var meter = new MeterCollector();
        await using var harness = DiagnosticsWireHarness.Start(diagnostics: diag);
        await harness.HandshakeAsync();
        await harness.OpenChannelAsync();

        Assert.Equal(1, Single(meter, "redismq.connections.opened", "conn1").LongValue);
        Assert.Equal(1, Single(meter, "redismq.connections.authenticated", "conn1").LongValue);
        Assert.Equal(1, Single(meter, "redismq.channels.opened", "conn1").LongValue);
        Assert.Equal(1, Gauge(meter, "redismq.connections.active", "conn1"));
        Assert.Equal(1, Gauge(meter, "redismq.channels.active", "conn1"));

        await harness.CloseChannelAsync(1);
        await harness.CloseConnectionAsync();

        await WaitUntilAsync(
            () => meter.For("redismq.channels.closed").Any(r => r.Tags["broker.instance"] is "conn1"),
            "the channel close was not observed");
        await WaitUntilAsync(
            () => meter.For("redismq.connections.closed").Any(r => r.Tags["broker.instance"] is "conn1"),
            "the connection close was not observed");

        MeasurementRecord closed = Assert.Single(
            meter.For("redismq.channels.closed"),
            r => r.Tags["broker.instance"] is "conn1");
        Assert.Equal("client", closed.Tags["reason"]);
        Assert.Equal("client", Assert.Single(
            meter.For("redismq.connections.closed"),
            r => r.Tags["broker.instance"] is "conn1").Tags["reason"]);

        await WaitUntilAsync(
            () => Gauge(meter, "redismq.connections.active", "conn1") == 0,
            "the active connection gauge did not fall");
        Assert.Equal(0, Gauge(meter, "redismq.connections.active", "conn1"));
    }

    [Fact]
    public async Task Authentication_failure_classifies_reason_and_never_logs_the_password()
    {
        var sink = new RecordingLogSink();
        using var diag = new BrokerDiagnostics("auth1", sink);
        using var meter = new MeterCollector();
        await using var harness = DiagnosticsWireHarness.Start(diagnostics: diag);
        await Assert.ThrowsAnyAsync<Exception>(() => harness.HandshakeAsync("guest", "wrong-secret"));

        MeasurementRecord failure = Assert.Single(
            meter.For("redismq.auth.failures"),
            r => r.Tags["broker.instance"] is "auth1");
        Assert.Equal("bad_credentials", failure.Tags["reason"]);
        BrokerLogEntry entry = Assert.Single(
            sink.Entries,
            e => e.Event == BrokerLogEvent.AuthenticationFailed);
        Assert.Equal(BrokerLogLevel.Warning, entry.Level);
        Assert.DoesNotContain("wrong-secret", entry.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("guest", entry.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Channel_open_and_close_emit_debug_logs_with_vhost_and_reason()
    {
        var sink = new RecordingLogSink();
        using var diag = new BrokerDiagnostics("chanlog", sink);
        await using var harness = DiagnosticsWireHarness.Start(diagnostics: diag);
        await harness.HandshakeAsync();
        await harness.OpenChannelAsync();
        await harness.CloseChannelAsync(1);
        await WaitUntilAsync(
            () => sink.Entries.Any(e => e.Event == BrokerLogEvent.ChannelClosed),
            "the channel close debug log was not observed");

        BrokerLogEntry opened = Assert.Single(
            sink.Entries, e => e.Event == BrokerLogEvent.ChannelOpened);
        Assert.Equal(BrokerLogLevel.Debug, opened.Level);
        Assert.Equal("channel opened", opened.Message);
        Assert.Contains(opened.Data!, pair => pair.Key == "vhost" && Equals(pair.Value, "/"));
        Assert.Contains(opened.Data!, pair => pair.Key == "channel" && Equals(pair.Value, (ushort)1));

        BrokerLogEntry closed = Assert.Single(
            sink.Entries, e => e.Event == BrokerLogEvent.ChannelClosed);
        Assert.Equal(BrokerLogLevel.Debug, closed.Level);
        Assert.Equal("channel closed", closed.Message);
        Assert.Contains(closed.Data!, pair => pair.Key == "vhost" && Equals(pair.Value, "/"));
        Assert.Contains(closed.Data!, pair => pair.Key == "reason" && Equals(pair.Value, "client"));
    }

    [Fact]
    public async Task Channel_debug_logs_are_suppressed_while_the_sink_is_disabled()
    {
        var sink = new RecordingLogSink { Enabled = false };
        using var diag = new BrokerDiagnostics("chanlog-off", sink);
        await using var harness = DiagnosticsWireHarness.Start(diagnostics: diag);
        await harness.HandshakeAsync();
        await harness.OpenChannelAsync(1);
        await harness.CloseChannelAsync(1);

        Assert.Empty(sink.Entries);

        sink.Enabled = true;
        await harness.OpenChannelAsync(2);
        await harness.CloseChannelAsync(2);
        await WaitUntilAsync(
            () => sink.Entries.Any(e => e.Event == BrokerLogEvent.ChannelClosed),
            "the channel close debug log was not observed after enabling the sink");

        BrokerLogEntry opened = Assert.Single(
            sink.Entries, e => e.Event == BrokerLogEvent.ChannelOpened);
        Assert.Contains(opened.Data!, pair => pair.Key == "channel" && Equals(pair.Value, (ushort)2));
    }

    [Fact]
    public async Task Consumer_ack_timeout_logs_warning_with_channel_and_age()
    {
        var sink = new RecordingLogSink();
        using var diag = new BrokerDiagnostics("ack-timeout-log", sink);
        BrokerServerOptions options = DiagnosticsWireHarness.NewOptions();
        options.ConsumerTimeout = TimeSpan.FromMilliseconds(100);
        await using var harness = DiagnosticsWireHarness.Start(options: options, diagnostics: diag);
        await harness.HandshakeAsync();
        await harness.OpenChannelAsync(1);
        await harness.DeclareQueueAsync(1, "q");
        await harness.PublishAsync(1, "", "q", body: "held");
        await harness.BasicConsumeAsync(1, "q", consumerTag: "ct");
        _ = await harness.ReadDeliveryAsync(1);

        var close = await harness.ReadMethodOnChannelAsync(1, 20, 40);
        Assert.Equal((ushort)406, (ushort)(short)close.Get("reply-code")!);
        BrokerLogEntry entry = Assert.Single(
            sink.Entries,
            e => e.Event == BrokerLogEvent.ChannelClosed && e.Level == BrokerLogLevel.Warning);
        Assert.Equal("channel closed: delivery acknowledgement timed out", entry.Message);
        Assert.Contains(entry.Data!, pair => pair.Key == "channel" && Equals(pair.Value, (ushort)1));
        Assert.Contains(
            entry.Data!,
            pair => pair.Key == "age_ms" && pair.Value is long age && age >= 0);
    }

    [Fact]
    public async Task Vhost_refusals_emit_warning_logs_with_the_vhost()
    {
        var sink = new RecordingLogSink();
        using var diag = new BrokerDiagnostics("vhost-log", sink);
        await using (var unknown = DiagnosticsWireHarness.Start(diagnostics: diag))
        {
            await unknown.AuthenticateAsync();
            await Assert.ThrowsAnyAsync<Exception>(() => unknown.OpenVhostAsync("/missing"));
        }

        await using (var denied = DiagnosticsWireHarness.Start(
            options: Options(user: new BrokerUser("u", "p")),
            diagnostics: diag))
        {
            await denied.AuthenticateAsync("u", "p");
            await Assert.ThrowsAnyAsync<Exception>(() => denied.OpenVhostAsync("/"));
        }

        BrokerLogEntry[] entries =
            [.. sink.Entries.Where(e => e.Event == BrokerLogEvent.VhostAccessDenied)];
        Assert.Equal(2, entries.Length);
        Assert.All(entries, entry =>
        {
            Assert.Equal(BrokerLogLevel.Warning, entry.Level);
            Assert.Equal("virtual host refused", entry.Message);
        });
        Assert.Contains(
            entries,
            entry => entry.Data!.Any(pair => pair.Key == "vhost" && Equals(pair.Value, "/missing")));
        Assert.Contains(
            entries,
            entry => entry.Data!.Any(pair => pair.Key == "vhost" && Equals(pair.Value, "/")));
    }

    [Fact]
    public async Task Vhost_refusal_counts_unknown_and_denied()
    {
        using var diag = new BrokerDiagnostics("vhost1");
        using var meter = new MeterCollector();
        await using var unknown = DiagnosticsWireHarness.Start(diagnostics: diag);
        await unknown.AuthenticateAsync();
        await Assert.ThrowsAnyAsync<Exception>(() => unknown.OpenVhostAsync("/missing"));

        await using var denied = DiagnosticsWireHarness.Start(
            options: Options(user: new BrokerUser("u", "p")),
            diagnostics: diag);
        await denied.AuthenticateAsync("u", "p");
        await Assert.ThrowsAnyAsync<Exception>(() => denied.OpenVhostAsync("/"));

        string[] reasons = [.. meter.For("redismq.vhost.refusals")
            .Where(r => r.Tags["broker.instance"] is "vhost1")
            .Select(r => (string)r.Tags["reason"]!)];
        Assert.Contains("unknown", reasons);
        Assert.Contains("denied", reasons);
    }

    [Fact]
    public async Task Permission_denials_are_tagged_by_operation()
    {
        using var diag = new BrokerDiagnostics("perm1");
        using var meter = new MeterCollector();
        await using var harness = DiagnosticsWireHarness.Start(
            options: Options(user: new BrokerUser("u", "p",
                Permissions: [new BrokerPermission("/", "allowed.*", "allowed.*", "allowed.*")])),
            diagnostics: diag);
        await harness.HandshakeAsync("u", "p");
        await harness.OpenChannelAsync();

        await harness.SendQueueDeclareAsync(1, "denied");
        _ = await harness.ReadMethodOnChannelAsync(1, 20, 40); // channel.close (configure)
        await harness.RetireMourningChannelAsync(1);
        await harness.OpenChannelAsync(1);
        await harness.PublishAsync(1, "", "denied");
        _ = await harness.ReadMethodOnChannelAsync(1, 20, 40); // channel.close (write)
        await harness.RetireMourningChannelAsync(1);
        await harness.OpenChannelAsync(1);
        await harness.SendBasicGetAsync(1, "denied");
        _ = await harness.ReadMethodOnChannelAsync(1, 20, 40); // channel.close (read)

        string[] operations = [.. meter.For("redismq.permission.denials")
            .Where(r => r.Tags["broker.instance"] is "perm1")
            .Select(r => (string)r.Tags["operation"]!)];
        Assert.Contains("configure", operations);
        Assert.Contains("write", operations);
        Assert.Contains("read", operations);
    }

    [Fact]
    public async Task Permission_denials_emit_warning_logs_with_operation_kind_and_name()
    {
        var sink = new RecordingLogSink();
        using var diag = new BrokerDiagnostics("perm-log", sink);
        await using var harness = DiagnosticsWireHarness.Start(
            options: Options(user: new BrokerUser("u", "p",
                Permissions: [new BrokerPermission("/", "allowed.*", "allowed.*", "allowed.*")])),
            diagnostics: diag);
        await harness.HandshakeAsync("u", "p");
        await harness.OpenChannelAsync();

        await harness.SendQueueDeclareAsync(1, "denied");
        _ = await harness.ReadMethodOnChannelAsync(1, 20, 40); // channel.close (configure)
        await harness.RetireMourningChannelAsync(1);
        await harness.OpenChannelAsync(1);
        await harness.PublishAsync(1, "", "denied");
        _ = await harness.ReadMethodOnChannelAsync(1, 20, 40); // channel.close (write)
        await harness.RetireMourningChannelAsync(1);
        await harness.OpenChannelAsync(1);
        await harness.SendBasicGetAsync(1, "denied");
        _ = await harness.ReadMethodOnChannelAsync(1, 20, 40); // channel.close (read)

        BrokerLogEntry[] entries =
            [.. sink.Entries.Where(e => e.Event == BrokerLogEvent.PermissionDenied)];
        Assert.Equal(3, entries.Length);
        Assert.All(entries, entry =>
        {
            Assert.Equal(BrokerLogLevel.Warning, entry.Level);
            Assert.Equal("permission denied", entry.Message);
            Assert.Contains(entry.Data!, pair => pair.Key == "name" && Equals(pair.Value, "denied"));
        });

        AssertPermission(entries, "configure", "queue");
        AssertPermission(entries, "write", "exchange");
        AssertPermission(entries, "read", "queue");

        static void AssertPermission(BrokerLogEntry[] entries, string operation, string kind)
        {
            BrokerLogEntry entry = Assert.Single(
                entries,
                e => e.Data!.Any(pair => pair.Key == "operation" && Equals(pair.Value, operation)));
            Assert.Contains(
                entry.Data!, pair => pair.Key == "kind" && Equals(pair.Value, kind));
        }
    }

    private static MeasurementRecord Single(MeterCollector meter, string instrument, string instance) =>
        Assert.Single(
            meter.For(instrument),
            r => r.Tags["broker.instance"] is string value && value == instance);

    private static long Gauge(MeterCollector meter, string instrument, string instance) =>
        meter.ObserveGauges(instrument)
            .Where(r => r.Tags["broker.instance"] is string value && value == instance)
            .Select(r => r.LongValue)
            .DefaultIfEmpty(0)
            .Sum();

    private static BrokerServerOptions Options(BrokerUser user) => new()
    {
        Users = [user],
        Vhosts = ["/"],
        FrameMax = 131072,
        Heartbeat = 60,
    };

    private static async Task WaitUntilAsync(Func<bool> condition, string message)
    {
        DateTime deadline = DateTime.UtcNow.AddSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            if (condition())
            {
                return;
            }

            await Task.Delay(10, TestContext.Current.CancellationToken);
        }

        Assert.Fail(message);
    }
}
