using System.Globalization;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Server;
using RedisMQ.Broker.Transport;
using Xunit;

namespace RedisMQ.Broker.Tests;

public sealed class TlsCertificateReloadDiagnosticsTests
{
    [Fact]
    public async Task Reload_success_is_counted_and_logged()
    {
        using var certs = new TestCertificates();
        var sink = new RecordingLogSink();
        using var diag = new BrokerDiagnostics("reload-ok", sink);
        using var meter = new MeterCollector();
        await using var listener = new TlsSocketListener(ServerOptions(certs), diag);

        certs.ReplaceServerPfx();
        listener.ReloadCertificate();

        MeasurementRecord reload = Assert.Single(
            meter.For("redismq.tls.certificate.reloads"),
            r => r.Tags["broker.instance"] is "reload-ok" && (string?)r.Tags["result"] == "success");
        Assert.Equal(1, reload.LongValue);

        BrokerLogEntry entry = Assert.Single(
            sink.Entries, e => e.Event == BrokerLogEvent.TlsCertificateReloaded);
        Assert.Equal(BrokerLogLevel.Information, entry.Level);
        string thumbprint = Assert.IsType<string>(
            entry.Data!.Single(d => d.Key == "thumbprint").Value);
        string notAfter = Assert.IsType<string>(
            entry.Data!.Single(d => d.Key == "notAfter").Value);
        Assert.False(string.IsNullOrWhiteSpace(thumbprint));
        Assert.True(DateTime.TryParse(
            notAfter, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out _));
        Assert.DoesNotContain(entry.Data!, d =>
            d.Value?.ToString()?.Contains(certs.ServerPfxPath, StringComparison.Ordinal) == true);
        Assert.DoesNotContain(entry.Data!, d =>
            d.Value?.ToString()?.Contains(TestCertificates.Password, StringComparison.Ordinal) == true);
    }

    [Fact]
    public async Task Reload_failure_is_counted_and_logged_once_per_stamp()
    {
        using var certs = new TestCertificates();
        var sink = new RecordingLogSink();
        using var diag = new BrokerDiagnostics("reload-fail", sink);
        using var meter = new MeterCollector();
        await using var listener = new TlsSocketListener(ServerOptions(certs), diag);

        certs.CorruptServerPfx();
        Assert.Throws<BrokerConfigurationException>(() => listener.ReloadCertificate());
        Assert.Throws<BrokerConfigurationException>(() => listener.ReloadCertificate());

        int failures = meter.For("redismq.tls.certificate.reloads").Count(
            r => r.Tags["broker.instance"] is "reload-fail"
                && (string?)r.Tags["result"] == "failure");
        Assert.Equal(2, failures);

        BrokerLogEntry entry = Assert.Single(
            sink.Entries, e => e.Event == BrokerLogEvent.TlsCertificateReloadFailed);
        Assert.Equal(BrokerLogLevel.Warning, entry.Level);
        Assert.Equal("BrokerConfigurationException",
            entry.Data!.Single(d => d.Key == "exception").Value);
    }

    [Fact]
    public async Task Disabled_log_does_not_consume_the_failed_stamp()
    {
        using var certs = new TestCertificates();
        var sink = new RecordingLogSink { Enabled = false };
        using var diag = new BrokerDiagnostics("reload-disabled", sink);
        await using var listener = new TlsSocketListener(ServerOptions(certs), diag);

        // A disabled sink must neither receive nor "spend" the one-shot failure log:
        // the stamp stays unconsumed so the next failure after enabling still logs.
        certs.CorruptServerPfx();
        Assert.Throws<BrokerConfigurationException>(() => listener.ReloadCertificate());
        Assert.Throws<BrokerConfigurationException>(() => listener.ReloadCertificate());
        Assert.DoesNotContain(sink.Entries, e => e.Event == BrokerLogEvent.TlsCertificateReloadFailed);

        sink.Enabled = true;
        Assert.Throws<BrokerConfigurationException>(() => listener.ReloadCertificate());
        Assert.Single(sink.Entries, e => e.Event == BrokerLogEvent.TlsCertificateReloadFailed);

        Assert.Throws<BrokerConfigurationException>(() => listener.ReloadCertificate());
        Assert.Single(sink.Entries, e => e.Event == BrokerLogEvent.TlsCertificateReloadFailed);
    }

    [Fact]
    public async Task Manual_reload_always_reloads_even_when_the_stamp_is_unchanged()
    {
        using var certs = new TestCertificates();
        using var diag = new BrokerDiagnostics("reload-manual");
        using var meter = new MeterCollector();
        await using var listener = new TlsSocketListener(ServerOptions(certs), diag);

        listener.ReloadCertificate();
        listener.ReloadCertificate();

        Assert.Equal(2, meter.For("redismq.tls.certificate.reloads").Count(
            r => r.Tags["broker.instance"] is "reload-manual"
                && (string?)r.Tags["result"] == "success"));
    }

    private static BrokerTlsOptions ServerOptions(TestCertificates certs) => new()
    {
        Enabled = true,
        Port = 0,
        CertificatePath = certs.ServerPfxPath,
        CertificatePassword = TestCertificates.Password,
        HandshakeTimeout = TimeSpan.FromSeconds(5),
        CertificateReloadInterval = TimeSpan.Zero,
    };
}
