using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using RedisMQ.Broker.Server;

namespace RedisMQ.Management;

/// <summary>
/// The optional HTTP management transport over the broker's live account store and
/// health snapshot. Every request presents the configured bearer key; responses never
/// carry credentials. The listener owns only its own lifecycle: the host starts and
/// stops the broker and this server together.
/// </summary>
public sealed class BrokerManagementServer : IAsyncDisposable
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    /// <summary>The methods each known path accepts. An unknown path is 404; a known
    /// path with the wrong method is 405 with the allowed set in <c>Allow</c>.</summary>
    private static readonly Dictionary<string, string[]> Routes = new(StringComparer.Ordinal)
    {
        ["/v1/health"] = ["GET"],
        ["/v1/users"] = ["PUT"],
    };

    private readonly AmqpBrokerServer _broker;
    private readonly HttpListener _listener = new();
    private readonly string _prefix;
    private readonly byte[] _keyHash;
    private readonly object _gate = new();
    private readonly HashSet<Task> _inFlight = [];
    private CancellationTokenSource? _stopping;
    private Task _acceptLoop = Task.CompletedTask;
    private bool _started;
    private bool _disposed;

    /// <summary>Validates the options immediately, so a bad endpoint or key fails where
    /// the host configures the server rather than on the first request.</summary>
    public BrokerManagementServer(AmqpBrokerServer broker, BrokerManagementOptions options)
    {
        ArgumentNullException.ThrowIfNull(broker);
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _broker = broker;
        _prefix = options.NormalizedPrefix;
        _keyHash = SHA256.HashData(Encoding.UTF8.GetBytes(options.ApiKey));
        _listener.Prefixes.Add(_prefix);
    }

    /// <summary>The normalized prefix the listener binds.</summary>
    public string Prefix => _prefix;

    /// <summary>Starts listening. Returns once the accept loop is armed; a second call
    /// is a programming error, not a no-op.</summary>
    public Task StartAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        if (_started)
        {
            throw new InvalidOperationException("The management server is already started");
        }

        _listener.Start();
        _started = true;
        _stopping = new CancellationTokenSource();
        _acceptLoop = AcceptLoopAsync(_stopping.Token);
        return Task.CompletedTask;
    }

    /// <summary>Cancels accepting, stops the listener and waits for accepted requests.
    /// Safe to call when not started, and safe to call twice.</summary>
    public async Task StopAsync(CancellationToken cancellationToken = default)
    {
        if (!_started)
        {
            return;
        }

        _started = false;
        CancellationTokenSource? stopping = _stopping;
        _stopping = null;
        stopping?.Cancel();

        try
        {
            _listener.Stop();
        }
        catch (ObjectDisposedException)
        {
            // Already closed by a concurrent dispose; the accept loop is ending anyway.
        }

        await _acceptLoop.ConfigureAwait(false);

        Task[] inFlight;
        lock (_gate)
        {
            inFlight = [.. _inFlight];
        }

        if (inFlight.Length > 0)
        {
            try
            {
                await Task.WhenAll(inFlight).WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // The caller stopped waiting; the loops already ended.
            }
        }

        stopping?.Dispose();
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        await StopAsync().ConfigureAwait(false);
        _listener.Close();
    }

    private async Task AcceptLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            HttpListenerContext context;
            try
            {
                context = await _listener.GetContextAsync().ConfigureAwait(false);
            }
            catch (Exception) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (HttpListenerException)
            {
                return;
            }
            catch (ObjectDisposedException)
            {
                return;
            }
            catch (InvalidOperationException)
            {
                return;
            }

            Task handling = HandleContextAsync(context);
            lock (_gate)
            {
                _inFlight.Add(handling);
            }

            _ = handling.ContinueWith(
                completed =>
                {
                    lock (_gate)
                    {
                        _inFlight.Remove(completed);
                    }
                },
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }
    }

    /// <summary>One request: authenticate before routing, map the path and method,
    /// then answer. Every failure leaves the store untouched and returns JSON, never a
    /// stack trace.</summary>
    private async Task HandleContextAsync(HttpListenerContext context)
    {
        try
        {
            if (!IsAuthorized(context.Request))
            {
                context.Response.AddHeader("WWW-Authenticate", "Bearer");
                await WriteErrorAsync(
                    context,
                    401,
                    "unauthorized",
                    "A valid bearer API key is required.").ConfigureAwait(false);
                return;
            }

            string path = context.Request.Url?.AbsolutePath.TrimEnd('/') ?? string.Empty;
            string method = context.Request.HttpMethod;

            if (!Routes.TryGetValue(path, out string[]? allowed))
            {
                await WriteErrorAsync(
                    context,
                    404,
                    "not_found",
                    "Unknown management route.").ConfigureAwait(false);
                return;
            }

            if (!allowed.Contains(method, StringComparer.Ordinal))
            {
                context.Response.AddHeader("Allow", string.Join(", ", allowed));
                await WriteErrorAsync(
                    context,
                    405,
                    "method_not_allowed",
                    "This route does not accept that method.").ConfigureAwait(false);
                return;
            }

            if (path == "/v1/health")
            {
                await WriteJsonAsync(context, 200, _broker.GetHealth()).ConfigureAwait(false);
                return;
            }

            await WriteErrorAsync(
                context,
                501,
                "not_implemented",
                "This route is not implemented yet.").ConfigureAwait(false);
        }
        catch (Exception)
        {
            await TryWriteErrorAsync(
                context,
                500,
                "server_error",
                "The management request failed.").ConfigureAwait(false);
        }
    }

    private bool IsAuthorized(HttpListenerRequest request)
    {
        string? header = request.Headers["Authorization"];
        if (header is null
            || !header.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        string presented = header["Bearer ".Length..].Trim();
        if (presented.Length == 0)
        {
            return false;
        }

        byte[] presentedHash = SHA256.HashData(Encoding.UTF8.GetBytes(presented));
        return CryptographicOperations.FixedTimeEquals(_keyHash, presentedHash);
    }

    private static async Task WriteJsonAsync(
        HttpListenerContext context,
        int status,
        object payload)
    {
        byte[] body = JsonSerializer.SerializeToUtf8Bytes(payload, payload.GetType(), Json);
        HttpListenerResponse response = context.Response;
        response.StatusCode = status;
        response.ContentType = "application/json; charset=utf-8";
        response.ContentLength64 = body.Length;
        try
        {
            await response.OutputStream.WriteAsync(body).ConfigureAwait(false);
        }
        finally
        {
            response.Close();
        }
    }

    private static Task WriteErrorAsync(
        HttpListenerContext context,
        int status,
        string code,
        string message) =>
        WriteJsonAsync(context, status, new ErrorBody(code, message));

    private static async Task TryWriteErrorAsync(
        HttpListenerContext context,
        int status,
        string code,
        string message)
    {
        try
        {
            await WriteErrorAsync(context, status, code, message).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The response is already closed or its client gone; nothing to report.
            try
            {
                context.Response.Close();
            }
            catch
            {
                // Closing an already-closed response is the expected outcome here.
            }
        }
    }

    private sealed record ErrorBody(string Error, string Message);
}
