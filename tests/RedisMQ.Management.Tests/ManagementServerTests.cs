using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Text;
using System.Text.Json;
using RedisMQ.Broker.Diagnostics;
using Xunit;

namespace RedisMQ.Management.Tests;

public sealed class ManagementServerTests
{
    private static CancellationToken Cancellation => TestContext.Current.CancellationToken;

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    [Fact]
    public async Task Requests_without_the_api_key_are_rejected()
    {
        await using var host = await TestManagementHost.StartAsync();
        using var client = host.CreateClient(apiKey: null);

        using var response = await client.GetAsync("v1/health", Cancellation);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
        Assert.Contains(
            "Bearer",
            response.Headers.WwwAuthenticate.ToString(),
            StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task A_wrong_api_key_is_rejected()
    {
        await using var host = await TestManagementHost.StartAsync();
        using var client = host.CreateClient(apiKey: "wrong-key-0123456789");

        using var response = await client.GetAsync("v1/health", Cancellation);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
    }

    [Fact]
    public async Task Health_reports_live_state_and_counts()
    {
        await using var host = await TestManagementHost.StartAsync();
        using var client = host.CreateClient();

        using var response = await client.GetAsync("v1/health", Cancellation);
        using var body =
            await TestManagementHost.ReadJsonAsync(response, Cancellation);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.True(body.RootElement.GetProperty("live").GetBoolean());
        Assert.Equal(0, body.RootElement.GetProperty("activeConnections").GetInt32());
        Assert.Equal(0, body.RootElement.GetProperty("activeChannels").GetInt32());
    }

    [Fact]
    public async Task An_unknown_route_is_not_found()
    {
        await using var host = await TestManagementHost.StartAsync();
        using var client = host.CreateClient();

        using var response = await client.GetAsync("v1/missing", Cancellation);

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
    }

    [Fact]
    public async Task A_wrong_method_is_refused_with_allow()
    {
        await using var host = await TestManagementHost.StartAsync();
        using var client = host.CreateClient();

        using var response = await client.PostAsync(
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
        await using var host = await TestManagementHost.StartAsync();
        using var client = host.CreateClient();

        using var response = await client.SendAsync(
            new HttpRequestMessage(HttpMethod.Head, "v1/health"),
            Cancellation);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Empty(await response.Content.ReadAsByteArrayAsync(Cancellation));
    }

    [Fact]
    public async Task Stop_waits_for_completed_in_flight_requests()
    {
        await using var host = await TestManagementHost.StartAsync();
        var inFlight = Assert.IsType<HashSet<Task>>(
            typeof(BrokerManagementServer).GetField(
                "_inFlight", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(host.Management));
        inFlight.Add(Task.CompletedTask);

        await host.Management.StopAsync(Cancellation);
    }

    [Fact]
    public async Task Accept_loop_returns_when_listener_is_stopped_or_disposed()
    {
        var stoppedHost = await TestManagementHost.StartAsync();
        await stoppedHost.Management.StopAsync(Cancellation);
        var acceptLoop = typeof(BrokerManagementServer).GetMethod(
            "AcceptLoopAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        await (Task)acceptLoop.Invoke(
            stoppedHost.Management, [CancellationToken.None])!;
        await stoppedHost.DisposeAsync();

        var disposedHost = await TestManagementHost.StartAsync();
        await disposedHost.Management.DisposeAsync();
        await (Task)acceptLoop.Invoke(
            disposedHost.Management, [CancellationToken.None])!;
        await disposedHost.DisposeAsync();
    }

    [Fact]
    public async Task Try_write_error_swallows_already_closed_response_failures()
    {
        var port = FreePort();
        var prefix = $"http://127.0.0.1:{port}/";
        using var listener = new HttpListener();
        listener.Prefixes.Add(prefix);
        listener.Start();
        using var client = new HttpClient { BaseAddress = new Uri(prefix) };
        var request = client.GetAsync("", Cancellation);
        var context = await listener.GetContextAsync().WaitAsync(
            TimeSpan.FromSeconds(5), Cancellation);
        context.Response.Close();
        using var response = await request;
        var tryWriteError = typeof(BrokerManagementServer).GetMethod(
            "TryWriteErrorAsync", BindingFlags.Static | BindingFlags.NonPublic)!;

        await (Task)tryWriteError.Invoke(null, [context, 500, "failure", "response already closed"])!;
        await (Task)tryWriteError.Invoke(null, [null, 500, "failure", "missing context"])!;
    }

    [Fact]
    public async Task A_wrong_key_mutates_nothing()
    {
        await using var host = await TestManagementHost.StartAsync();
        using var client = host.CreateClient(apiKey: "wrong-key-0123456789");

        using var response = await client.PutAsync(
            "v1/vhosts",
            TestManagementHost.Json("""{"name":"team"}"""),
            Cancellation);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
        Assert.Equal(["/"], host.Broker.Accounts.Vhosts);
    }

    [Fact]
    public async Task A_chunked_oversized_body_is_refused()
    {
        await using var host = await TestManagementHost.StartAsync(
            options => options.MaxRequestBodyBytes = 32);
        using var client = host.CreateClient();

        string name = new('t', 64);
        using var request = new HttpRequestMessage(HttpMethod.Put, "v1/vhosts")
        {
            Content = new StreamContent(new MemoryStream(
                Encoding.UTF8.GetBytes(JsonSerializer.Serialize(new { name })))),
        };
        request.Headers.TransferEncodingChunked = true;

        using var response = await client.SendAsync(request, Cancellation);

        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
        Assert.Equal(["/"], host.Broker.Accounts.Vhosts);
    }

    [Fact]
    public async Task Authenticated_responses_are_not_cacheable()
    {
        await using var host = await TestManagementHost.StartAsync();
        using var client = host.CreateClient();
        using var anonymous = host.CreateClient(apiKey: null);

        using var ok = await client.GetAsync("v1/health", Cancellation);
        using var denied = await anonymous.GetAsync("v1/health", Cancellation);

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
        await using var host = await TestManagementHost.StartAsync();
        using var client = host.CreateClient();

        using var response = await client.SendAsync(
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
        await using var host = await TestManagementHost.StartAsync();

        await Task.WhenAll(
            host.Management.StopAsync(Cancellation),
            host.Management.StopAsync(Cancellation));

        await host.Management.StartAsync(Cancellation);
        using var client = host.CreateClient();
        using var response = await client.GetAsync("v1/health", Cancellation);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    [Fact]
    public async Task A_stopped_server_can_start_again()
    {
        await using var host = await TestManagementHost.StartAsync();

        await host.Management.StopAsync(Cancellation);
        await host.Management.StartAsync(Cancellation);

        using var client = host.CreateClient();
        using var response = await client.GetAsync("v1/health", Cancellation);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    [Fact]
    public async Task A_second_start_is_refused()
    {
        await using var host = await TestManagementHost.StartAsync();

        await Assert.ThrowsAsync<InvalidOperationException>(
            () => host.Management.StartAsync(Cancellation));
    }

    [Fact]
    public async Task A_disposed_server_cannot_start_again()
    {
        await using var host = await TestManagementHost.StartAsync();

        await host.Management.DisposeAsync();

        await Assert.ThrowsAsync<ObjectDisposedException>(
            () => host.Management.StartAsync(Cancellation));
    }

    [Fact]
    public async Task An_empty_bearer_token_is_rejected()
    {
        await using var host = await TestManagementHost.StartAsync();
        using var client = host.CreateClient(apiKey: null);
        client.DefaultRequestHeaders.TryAddWithoutValidation("Authorization", "Bearer    ");

        using var response = await client.GetAsync("v1/health", Cancellation);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
    }

    [Fact]
    public async Task Handler_failure_returns_generic_500_and_logs_the_exception()
    {
        var sink = new ListLogSink();
        using var diagnostics = new BrokerDiagnostics("mgmt-500", sink);
        await using var host = await TestManagementHost.StartAsync(
            engine: new StubRouteEngine(
                health: () => throw new InvalidOperationException("health secret-token")),
            diagnostics: diagnostics);
        using var client = host.CreateClient();

        using var response = await client.GetAsync("v1/health", Cancellation);
        using var body = await TestManagementHost.ReadJsonAsync(response, Cancellation);

        Assert.Equal(HttpStatusCode.InternalServerError, response.StatusCode);
        Assert.Equal("server_error", body.RootElement.GetProperty("error").GetString());
        Assert.Equal(
            "The management request failed.",
            body.RootElement.GetProperty("message").GetString());
        Assert.DoesNotContain(
            "health secret-token", body.RootElement.GetRawText(), StringComparison.Ordinal);
        Assert.DoesNotContain(
            "InvalidOperationException", body.RootElement.GetRawText(), StringComparison.Ordinal);

        var entry = Assert.Single(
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
        await using var host = await TestManagementHost.StartAsync(
            engine: new StubRouteEngine(
                health: () => throw new InvalidOperationException("health boom")),
            diagnostics: diagnostics);
        using var client = host.CreateClient();

        using var response = await client.GetAsync("v1/health", Cancellation);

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
        await using var host = await TestManagementHost.StartAsync(engine: engine);
        using var client = host.CreateClient();

        var request = client.GetAsync("v1/health", Cancellation);
        var stop = Task.CompletedTask;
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
            using var ignored = await request.WaitAsync(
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
        await using var host = await TestManagementHost.StartAsync(
            options => options.MaxRequestBodyBytes = 32);
        using var client = host.CreateClient();

        string name = new('t', 64);
        using var response = await client.PutAsync(
            "v1/vhosts",
            TestManagementHost.Json(JsonSerializer.Serialize(new { name })),
            Cancellation);

        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
        Assert.Equal(["/"], host.Broker.Accounts.Vhosts);
    }

    [Fact]
    public async Task An_oversized_user_body_is_refused_before_parsing()
    {
        await using var host = await TestManagementHost.StartAsync(
            options => options.MaxRequestBodyBytes = 32);
        using var client = host.CreateClient();

        string body = JsonSerializer.Serialize(new
        {
            name = new string('u', 64),
            password = "secret",
            permissions = new[]
            {
                new { vhost = "/", configure = ".*", write = ".*", read = ".*" },
            },
        });
        using var response = await client.PutAsync(
            "v1/users",
            TestManagementHost.Json(body),
            Cancellation);

        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
        Assert.Null(host.Broker.Accounts.FindUser(new string('u', 64)));
    }

    [Fact]
    public async Task Stopping_the_listener_underneath_the_accept_loop_ends_it_cleanly()
    {
        await using var host = await TestManagementHost.StartAsync();
        var flags = System.Reflection.BindingFlags.Instance
            | System.Reflection.BindingFlags.NonPublic;
        var listener = (HttpListener)typeof(BrokerManagementServer)
            .GetField("_listener", flags)!.GetValue(host.Management)!;
        var loop = (Task)typeof(BrokerManagementServer)
            .GetField("_acceptLoop", flags)!.GetValue(host.Management)!;

        listener.Stop();

        await loop.WaitAsync(TimeSpan.FromSeconds(5), Cancellation);
        Assert.True(loop.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task Stop_after_the_listener_was_closed_absorbs_object_disposed()
    {
        await using var host = await TestManagementHost.StartAsync();
        var listenerField = typeof(BrokerManagementServer).GetField(
            "_listener",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic);
        Assert.NotNull(listenerField);
        ((HttpListener)listenerField.GetValue(host.Management)!).Close();

        await host.Management.StopAsync(Cancellation);
    }

    [Fact]
    public async Task Cancelled_stop_returns_while_an_in_flight_handler_still_unwinds()
    {
        await using var host = await TestManagementHost.StartAsync();
        var stuck = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var flags = System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic;
        var gate = (Lock)typeof(BrokerManagementServer).GetField("_gate", flags)!.GetValue(host.Management)!;
        var inFlight = (HashSet<Task>)typeof(BrokerManagementServer)
            .GetField("_inFlight", flags)!.GetValue(host.Management)!;
        lock (gate)
        {
            inFlight.Add(stuck.Task);
        }

        try
        {
            using var stopCts = new CancellationTokenSource();
            var stop = host.Management.StopAsync(stopCts.Token);
            await Task.Delay(100, Cancellation);
            Assert.False(stop.IsCompleted, "StopAsync returned before the in-flight handler finished");

            await stopCts.CancelAsync();
            await stop.WaitAsync(TimeSpan.FromSeconds(5), Cancellation);
        }
        finally
        {
            stuck.TrySetResult(true);
        }
    }

    [Fact]
    public async Task A_unicode_whitespace_bearer_token_is_rejected()
    {
        await using var host = await TestManagementHost.StartAsync();
        var prefix = new Uri(host.Prefix);
        using var tcp = new System.Net.Sockets.TcpClient();
        await tcp.ConnectAsync(prefix.Host, prefix.Port, Cancellation);
        await using var stream = tcp.GetStream();
        var request = $"GET /v1/health HTTP/1.1\r\n"
            + $"Host: {prefix.Authority}\r\n"
            + "Authorization: Bearer \u00A0\r\n"
            + "Connection: close\r\n\r\n";
        await stream.WriteAsync(System.Text.Encoding.Latin1.GetBytes(request), Cancellation);
        await stream.FlushAsync(Cancellation);
        using var reader = new StreamReader(stream, System.Text.Encoding.Latin1);
        var response = await reader.ReadToEndAsync(Cancellation);

        Assert.Contains("401", response.Split('\n')[0]);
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
