using System.Net;
using System.Text;
using System.Text.Json;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Management;
using Xunit;

namespace RedisMQ.Management.Tests;

public sealed class ManagementServerTests
{
    private static CancellationToken Cancellation => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Requests_without_the_api_key_are_rejected()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient(apiKey: null);

        using HttpResponseMessage response = await client.GetAsync("v1/health", Cancellation);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
        Assert.Contains(
            "Bearer",
            response.Headers.WwwAuthenticate.ToString(),
            StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task A_wrong_api_key_is_rejected()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient(apiKey: "wrong-key-0123456789");

        using HttpResponseMessage response = await client.GetAsync("v1/health", Cancellation);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
    }

    [Fact]
    public async Task Health_reports_live_state_and_counts()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.GetAsync("v1/health", Cancellation);
        using JsonDocument body =
            await TestManagementHost.ReadJsonAsync(response, Cancellation);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.True(body.RootElement.GetProperty("live").GetBoolean());
        Assert.Equal(0, body.RootElement.GetProperty("activeConnections").GetInt32());
        Assert.Equal(0, body.RootElement.GetProperty("activeChannels").GetInt32());
    }

    [Fact]
    public async Task An_unknown_route_is_not_found()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.GetAsync("v1/missing", Cancellation);

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
    }

    [Fact]
    public async Task A_wrong_method_is_refused_with_allow()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.PostAsync(
            "v1/users",
            TestManagementHost.Json("{}"),
            Cancellation);

        Assert.Equal(HttpStatusCode.MethodNotAllowed, response.StatusCode);
        Assert.Contains("GET", response.Content.Headers.Allow);
        Assert.Contains("HEAD", response.Content.Headers.Allow);
        Assert.Contains("PUT", response.Content.Headers.Allow);
        Assert.Contains("DELETE", response.Content.Headers.Allow);
    }

    [Fact]
    public async Task Head_health_is_served_without_a_body()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.SendAsync(
            new HttpRequestMessage(HttpMethod.Head, "v1/health"),
            Cancellation);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Empty(await response.Content.ReadAsByteArrayAsync(Cancellation));
    }

    [Fact]
    public async Task A_wrong_key_mutates_nothing()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient(apiKey: "wrong-key-0123456789");

        using HttpResponseMessage response = await client.PutAsync(
            "v1/vhosts",
            TestManagementHost.Json("""{"name":"team"}"""),
            Cancellation);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
        Assert.Equal(["/"], host.Broker.Accounts.Vhosts);
    }

    [Fact]
    public async Task A_chunked_oversized_body_is_refused()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync(
            options => options.MaxRequestBodyBytes = 32);
        using HttpClient client = host.CreateClient();

        string name = new('t', 64);
        using var request = new HttpRequestMessage(HttpMethod.Put, "v1/vhosts")
        {
            Content = new StreamContent(new MemoryStream(
                Encoding.UTF8.GetBytes(JsonSerializer.Serialize(new { name })))),
        };
        request.Headers.TransferEncodingChunked = true;

        using HttpResponseMessage response = await client.SendAsync(request, Cancellation);

        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
        Assert.Equal(["/"], host.Broker.Accounts.Vhosts);
    }

    [Fact]
    public async Task Authenticated_responses_are_not_cacheable()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();
        using HttpClient anonymous = host.CreateClient(apiKey: null);

        using HttpResponseMessage ok = await client.GetAsync("v1/health", Cancellation);
        using HttpResponseMessage denied = await anonymous.GetAsync("v1/health", Cancellation);

        Assert.Equal(HttpStatusCode.OK, ok.StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, denied.StatusCode);
        Assert.Contains(
            "no-store",
            ok.Headers.CacheControl?.ToString() ?? string.Empty,
            StringComparison.OrdinalIgnoreCase);
        Assert.Contains(
            "no-store",
            denied.Headers.CacheControl?.ToString() ?? string.Empty,
            StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task A_wrong_method_on_the_vhost_route_lists_the_real_methods()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.SendAsync(
            new HttpRequestMessage(HttpMethod.Patch, "v1/vhosts"),
            Cancellation);

        Assert.Equal(HttpStatusCode.MethodNotAllowed, response.StatusCode);
        Assert.Equal(
            ["GET", "HEAD", "PUT", "DELETE"],
            response.Content.Headers.Allow);
    }

    [Fact]
    public async Task Concurrent_stop_calls_leave_the_server_restartable()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();

        await Task.WhenAll(
            host.Management.StopAsync(Cancellation),
            host.Management.StopAsync(Cancellation));

        await host.Management.StartAsync(Cancellation);
        using HttpClient client = host.CreateClient();
        using HttpResponseMessage response = await client.GetAsync("v1/health", Cancellation);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    [Fact]
    public async Task A_stopped_server_can_start_again()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();

        await host.Management.StopAsync(Cancellation);
        await host.Management.StartAsync(Cancellation);

        using HttpClient client = host.CreateClient();
        using HttpResponseMessage response = await client.GetAsync("v1/health", Cancellation);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    [Fact]
    public async Task A_second_start_is_refused()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => host.Management.StartAsync(Cancellation));
    }

    [Fact]
    public async Task A_disposed_server_cannot_start_again()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();

        await host.Management.DisposeAsync();

        await Assert.ThrowsAsync<ObjectDisposedException>(
            () => host.Management.StartAsync(Cancellation));
    }

    [Fact]
    public async Task An_empty_bearer_token_is_rejected()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync();
        using HttpClient client = host.CreateClient(apiKey: null);
        client.DefaultRequestHeaders.TryAddWithoutValidation("Authorization", "Bearer    ");

        using HttpResponseMessage response = await client.GetAsync("v1/health", Cancellation);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
    }

    [Fact]
    public async Task Handler_failure_returns_generic_500_and_logs_the_exception()
    {
        var sink = new ListLogSink();
        using var diagnostics = new BrokerDiagnostics("mgmt-500", sink);
        await using TestManagementHost host = await TestManagementHost.StartAsync(
            engine: new StubRouteEngine(
                health: () => throw new InvalidOperationException("health secret-token")),
            diagnostics: diagnostics);
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.GetAsync("v1/health", Cancellation);
        using JsonDocument body = await TestManagementHost.ReadJsonAsync(response, Cancellation);

        Assert.Equal(HttpStatusCode.InternalServerError, response.StatusCode);
        Assert.Equal("server_error", body.RootElement.GetProperty("error").GetString());
        Assert.Equal(
            "The management request failed.",
            body.RootElement.GetProperty("message").GetString());
        Assert.DoesNotContain(
            "health secret-token", body.RootElement.GetRawText(), StringComparison.Ordinal);
        Assert.DoesNotContain(
            "InvalidOperationException", body.RootElement.GetRawText(), StringComparison.Ordinal);

        BrokerLogEntry entry = Assert.Single(
            sink.Entries, e => e.Event == BrokerLogEvent.ManagementRequestFailed);
        Assert.Equal(BrokerLogLevel.Error, entry.Level);
        Assert.Equal("management request failed", entry.Message);
        Assert.IsType<InvalidOperationException>(entry.Exception);
        Assert.Equal("health secret-token", entry.Exception!.Message);
    }

    [Fact]
    public async Task Handler_failure_returns_500_when_the_log_sink_throws()
    {
        var sink = new ThrowingLogSink();
        using var diagnostics = new BrokerDiagnostics("mgmt-500-throw", sink);
        await using TestManagementHost host = await TestManagementHost.StartAsync(
            engine: new StubRouteEngine(
                health: () => throw new InvalidOperationException("health boom")),
            diagnostics: diagnostics);
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.GetAsync("v1/health", Cancellation);

        Assert.Equal(HttpStatusCode.InternalServerError, response.StatusCode);
        Assert.Equal(1, sink.FailureCalls);
    }

    [Fact]
    public async Task Stop_waits_for_an_in_flight_handler_to_unwind()
    {
        var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim(false);
        var engine = new StubRouteEngine(health: () =>
        {
            entered.TrySetResult(true);
            release.Wait();
            return new EngineHealth("custom", false, null, 0, 0, 0, null, null, null);
        });
        await using TestManagementHost host = await TestManagementHost.StartAsync(engine: engine);
        using HttpClient client = host.CreateClient();

        Task<HttpResponseMessage> request = client.GetAsync("v1/health", Cancellation);
        Task stop = Task.CompletedTask;
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5), Cancellation);
            stop = host.Management.StopAsync(Cancellation);

            await Task.Delay(150, Cancellation);
            Assert.False(stop.IsCompleted, "StopAsync returned before the in-flight handler finished");
        }
        finally
        {
            release.Set();
        }

        await stop.WaitAsync(TimeSpan.FromSeconds(5), Cancellation);
        try
        {
            using HttpResponseMessage ignored = await request.WaitAsync(
                TimeSpan.FromSeconds(5), Cancellation);
        }
        catch (Exception)
        {
            // The stopped listener may abort the request while its handler unwinds.
        }
    }

    [Fact]
    public async Task An_oversized_body_is_refused_before_parsing()
    {
        await using TestManagementHost host = await TestManagementHost.StartAsync(
            options => options.MaxRequestBodyBytes = 32);
        using HttpClient client = host.CreateClient();

        string name = new('t', 64);
        using HttpResponseMessage response = await client.PutAsync(
            "v1/vhosts",
            TestManagementHost.Json(JsonSerializer.Serialize(new { name })),
            Cancellation);

        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
        Assert.Equal(["/"], host.Broker.Accounts.Vhosts);
    }

    private sealed class ListLogSink : IBrokerLogSink
    {
        private readonly object _lock = new();
        private readonly List<BrokerLogEntry> _entries = [];

        public IReadOnlyList<BrokerLogEntry> Entries
        {
            get
            {
                lock (_lock)
                {
                    return [.. _entries];
                }
            }
        }

        public bool IsEnabled(BrokerLogLevel level) => true;

        public void Log(in BrokerLogEntry entry)
        {
            lock (_lock)
            {
                _entries.Add(entry);
            }
        }
    }

    private sealed class ThrowingLogSink : IBrokerLogSink
    {
        public int FailureCalls { get; private set; }

        public bool IsEnabled(BrokerLogLevel level) => true;

        public void Log(in BrokerLogEntry entry)
        {
            if (entry.Event == BrokerLogEvent.ManagementRequestFailed)
            {
                FailureCalls++;
                throw new InvalidOperationException("sink failed");
            }
        }
    }
}
