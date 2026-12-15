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
        ["/v1/health"] = ["GET", "HEAD"],
        ["/v1/vhosts"] = ["GET", "HEAD", "PUT", "DELETE"],
        ["/v1/users"] = ["GET", "HEAD", "PUT", "DELETE"],
    };

    private readonly AmqpBrokerServer _broker;
    private readonly HttpListener _listener = new();
    private readonly string _prefix;
    private readonly int _bodyLimit;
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
        _bodyLimit = options.MaxRequestBodyBytes;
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

            if (path == "/v1/vhosts")
            {
                await HandleVhostsAsync(context, method).ConfigureAwait(false);
                return;
            }

            if (path == "/v1/users")
            {
                await HandleUsersAsync(context, method).ConfigureAwait(false);
                return;
            }

            await WriteErrorAsync(
                context,
                404,
                "not_found",
                "Unknown management route.").ConfigureAwait(false);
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

    /// <summary>Vhost collection: list, add (PUT with a JSON <c>name</c>) and remove
    /// (DELETE with a <c>name</c> query value). A name travels in the body or query, so
    /// a vhost containing '/' never has to become a path segment.</summary>
    private async Task HandleVhostsAsync(HttpListenerContext context, string method)
    {
        if (method is "GET" or "HEAD")
        {
            await WriteJsonAsync(
                context,
                200,
                new VhostList([.. _broker.Accounts.Vhosts])).ConfigureAwait(false);
            return;
        }

        if (method == "PUT")
        {
            string? name = await ReadNameAsync(context, "PUT /v1/vhosts")
                .ConfigureAwait(false);
            if (name is null)
            {
                return;
            }

            try
            {
                bool added = _broker.Accounts.AddVhost(name);
                await WriteJsonAsync(
                    context,
                    added ? 201 : 200,
                    new VhostMutation(name, added)).ConfigureAwait(false);
            }
            catch (BrokerConfigurationException exception)
            {
                await WriteErrorAsync(context, 400, "invalid_vhost", exception.Message)
                    .ConfigureAwait(false);
            }

            return;
        }

        string? vhost = context.Request.QueryString["name"];
        if (string.IsNullOrEmpty(vhost))
        {
            await WriteErrorAsync(
                context,
                400,
                "invalid_request",
                "DELETE /v1/vhosts requires a 'name' query value.").ConfigureAwait(false);
            return;
        }

        try
        {
            if (!_broker.Accounts.RemoveVhost(vhost))
            {
                await WriteErrorAsync(
                    context,
                    404,
                    "unknown_vhost",
                    $"Vhost '{vhost}' is not openable.").ConfigureAwait(false);
                return;
            }
        }
        catch (InvalidOperationException exception)
        {
            await WriteErrorAsync(context, 409, "vhost_not_empty", exception.Message)
                .ConfigureAwait(false);
            return;
        }

        WriteEmpty(context, 204);
    }

    /// <summary>User collection: list, fetch one, create or replace (PUT) and remove
    /// (DELETE). Responses project only the name and permissions; the credential form
    /// never leaves the store.</summary>
    private async Task HandleUsersAsync(HttpListenerContext context, string method)
    {
        if (method is "GET" or "HEAD")
        {
            string? name = context.Request.QueryString["name"];
            if (string.IsNullOrEmpty(name))
            {
                await WriteJsonAsync(
                    context,
                    200,
                    new UserList([.. _broker.Accounts.Users.Select(Project)])).ConfigureAwait(false);
                return;
            }

            BrokerUser? user = _broker.Accounts.FindUser(name);
            if (user is null)
            {
                await WriteErrorAsync(
                    context,
                    404,
                    "unknown_user",
                    $"User '{name}' does not exist.").ConfigureAwait(false);
                return;
            }

            await WriteJsonAsync(context, 200, Project(user)).ConfigureAwait(false);
            return;
        }

        if (method == "PUT")
        {
            UserRequest? request = await ReadUserAsync(context).ConfigureAwait(false);
            if (request is null)
            {
                return;
            }

            if (string.IsNullOrEmpty(request.Name))
            {
                await WriteErrorAsync(
                    context,
                    400,
                    "invalid_request",
                    "PUT /v1/users requires a non-empty 'name'.").ConfigureAwait(false);
                return;
            }

            string? permissionError = ValidatePermissions(request.Permissions);
            if (permissionError is not null)
            {
                await WriteErrorAsync(context, 400, "invalid_user", permissionError)
                    .ConfigureAwait(false);
                return;
            }

            IReadOnlyList<BrokerPermission>? permissions = request.Permissions?
                .Select(permission => permission!)
                .ToArray();
            var user = new BrokerUser(
                request.Name,
                request.Password,
                request.PasswordHash,
                permissions);
            bool existed = _broker.Accounts.FindUser(request.Name) is not null;
            try
            {
                _broker.Accounts.SetUser(user);
            }
            catch (Exception exception)
                when (exception is BrokerConfigurationException or ArgumentException)
            {
                await WriteErrorAsync(context, 400, "invalid_user", exception.Message)
                    .ConfigureAwait(false);
                return;
            }

            await WriteJsonAsync(
                context,
                existed ? 200 : 201,
                Project(user)).ConfigureAwait(false);
            return;
        }

        string? deleteName = context.Request.QueryString["name"];
        if (string.IsNullOrEmpty(deleteName))
        {
            await WriteErrorAsync(
                context,
                400,
                "invalid_request",
                "DELETE /v1/users requires a 'name' query value.").ConfigureAwait(false);
            return;
        }

        if (!_broker.Accounts.RemoveUser(deleteName))
        {
            await WriteErrorAsync(
                context,
                404,
                "unknown_user",
                $"User '{deleteName}' does not exist.").ConfigureAwait(false);
            return;
        }

        WriteEmpty(context, 204);
    }

    /// <summary>Reads a bounded JSON user request. A body that is missing, malformed
    /// or over the configured cap writes its own 400 and returns null.</summary>
    private async Task<UserRequest?> ReadUserAsync(HttpListenerContext context)
    {
        byte[]? body = await ReadBodyAsync(context).ConfigureAwait(false);
        if (body is null)
        {
            return null;
        }

        try
        {
            UserRequest? request = JsonSerializer.Deserialize<UserRequest>(body, Json);
            if (request is not null)
            {
                return request;
            }
        }
        catch (JsonException)
        {
            // Falls through to the single 400 response below.
        }

        await WriteErrorAsync(
            context,
            400,
            "invalid_request",
            "PUT /v1/users requires a JSON user object.").ConfigureAwait(false);
        return null;
    }

    private static UserView Project(BrokerUser user) =>
        new(user.Name, user.Permissions is null ? [] : [.. user.Permissions]);

    /// <summary>Rejects permission objects the JSON deserializer can fill with null
    /// fields: a null element, a missing/empty vhost, or a missing pattern. Without
    /// this, a null pattern reaches the regex compiler as an unhandled 500 and a null
    /// vhost installs an unusable account.</summary>
    private static string? ValidatePermissions(IReadOnlyList<BrokerPermission?>? permissions)
    {
        if (permissions is null)
        {
            return null;
        }

        for (int index = 0; index < permissions.Count; index++)
        {
            BrokerPermission? permission = permissions[index];
            if (permission is null)
            {
                return $"Permission {index} must be a JSON object.";
            }

            if (string.IsNullOrEmpty(permission.Vhost))
            {
                return $"Permission {index} requires a non-empty 'vhost'.";
            }

            if (permission.Configure is null
                || permission.Write is null
                || permission.Read is null)
            {
                return $"Permission {index} requires 'configure', 'write' and 'read' patterns.";
            }
        }

        return null;
    }

    /// <summary>Reads a bounded JSON body and returns its string <c>name</c>. A body
    /// that is missing, malformed or over the configured cap writes its own 400 and
    /// returns null.</summary>
    private async Task<string?> ReadNameAsync(HttpListenerContext context, string request)
    {
        byte[]? body = await ReadBodyAsync(context).ConfigureAwait(false);
        if (body is null)
        {
            return null;
        }

        try
        {
            using JsonDocument document = JsonDocument.Parse(body);
            if (document.RootElement.ValueKind == JsonValueKind.Object
                && document.RootElement.TryGetProperty("name", out JsonElement name)
                && name.ValueKind == JsonValueKind.String)
            {
                return name.GetString();
            }
        }
        catch (JsonException)
        {
            // Falls through to the single 400 response below.
        }

        await WriteErrorAsync(
            context,
            400,
            "invalid_request",
            $"{request} requires a JSON object with a string 'name'.").ConfigureAwait(false);
        return null;
    }

    private async Task<byte[]?> ReadBodyAsync(HttpListenerContext context)
    {
        if (context.Request.ContentLength64 > _bodyLimit)
        {
            await WriteErrorAsync(
                context,
                413,
                "body_too_large",
                $"Request bodies are limited to {_bodyLimit} bytes.").ConfigureAwait(false);
            return null;
        }

        using var buffer = new MemoryStream();
        byte[] chunk = new byte[8192];
        int read;
        while ((read = await context.Request.InputStream
            .ReadAsync(chunk)
            .ConfigureAwait(false)) > 0)
        {
            if (buffer.Length + read > _bodyLimit)
            {
                await WriteErrorAsync(
                    context,
                    413,
                    "body_too_large",
                    $"Request bodies are limited to {_bodyLimit} bytes.").ConfigureAwait(false);
                return null;
            }

            buffer.Write(chunk, 0, read);
        }

        return buffer.ToArray();
    }

    private static void WriteEmpty(HttpListenerContext context, int status)
    {
        context.Response.StatusCode = status;
        context.Response.Close();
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
        bool headOnly = context.Request.HttpMethod == "HEAD";
        HttpListenerResponse response = context.Response;
        response.StatusCode = status;
        response.ContentType = "application/json; charset=utf-8";
        response.ContentLength64 = headOnly ? 0 : body.Length;
        try
        {
            if (!headOnly)
            {
                await response.OutputStream.WriteAsync(body).ConfigureAwait(false);
            }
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

    private sealed record VhostList(IReadOnlyList<string> Vhosts);

    private sealed record VhostMutation(string Name, bool Added);

    private sealed record UserList(IReadOnlyList<UserView> Users);

    private sealed record UserView(string Name, IReadOnlyList<BrokerPermission> Permissions);

    /// <summary>The PUT body: exactly one credential form plus the permission triples.
    /// Neither credential field is ever echoed back.</summary>
    private sealed record UserRequest(
        string? Name,
        string? Password,
        string? PasswordHash,
        IReadOnlyList<BrokerPermission?>? Permissions);
}
