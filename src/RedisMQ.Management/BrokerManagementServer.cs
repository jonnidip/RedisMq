using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using RedisMQ.Broker.Diagnostics;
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

    /// <summary>Each known path's methods and handlers. One table drives dispatch and
    /// the <c>Allow</c> header, so a method cannot be advertised without a handler or
    /// routed without being advertised. An unknown path is 404; a known path with the
    /// wrong method is 405.</summary>
    private readonly Dictionary<string, Endpoint> _routes = new(StringComparer.Ordinal);

    private readonly AmqpBrokerServer _broker;
    private readonly HttpListener _listener = new();
    private readonly string _prefix;
    private readonly int _bodyLimit;
    private readonly byte[] _keyHash;
    private readonly Lock _gate = new();
    private readonly HashSet<Task> _inFlight = [];
    private readonly SemaphoreSlim _lifecycle = new(1, 1);
    private CancellationTokenSource? _stopping;
    private Task _acceptLoop = Task.CompletedTask;
    private bool _started;
    private int _disposed;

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

        Map("/v1/health", ("GET", GetHealthAsync), ("HEAD", GetHealthAsync));
        Map(
            "/v1/vhosts",
            ("GET", ListVhostsAsync),
            ("HEAD", ListVhostsAsync),
            ("PUT", PutVhostAsync),
            ("DELETE", DeleteVhostAsync));
        Map(
            "/v1/users",
            ("GET", ListUsersAsync),
            ("HEAD", ListUsersAsync),
            ("PUT", PutUserAsync),
            ("DELETE", DeleteUserAsync));
    }

    /// <summary>The normalized prefix the listener binds.</summary>
    public string Prefix => _prefix;

    /// <summary>Starts listening. Returns once the accept loop is armed; a second call
    /// is a programming error, not a no-op. Lifecycle transitions are serialized, so a
    /// start racing a stop cannot leave a stopped listener marked as running.</summary>
    public async Task StartAsync(CancellationToken cancellationToken = default)
    {
        await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (_started)
            {
                throw new InvalidOperationException(
                    "The management server is already started");
            }

            _listener.Start();
            _started = true;
            _stopping = new CancellationTokenSource();
            _acceptLoop = AcceptLoopAsync(_stopping.Token);
        }
        finally
        {
            _lifecycle.Release();
        }
    }

    /// <summary>Cancels accepting, stops the listener (which aborts accepted requests)
    /// and waits for their handlers to unwind. Safe to call when not started, and safe
    /// to call twice: a concurrent caller waits for the in-progress stop to finish.</summary>
    public async Task StopAsync(CancellationToken cancellationToken = default)
    {
        CancellationTokenSource? stopping = null;
        await _lifecycle.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (!_started)
            {
                return;
            }

            _started = false;
            stopping = _stopping;
            _stopping = null;
            if (stopping is not null)
            {
                await stopping.CancelAsync().ConfigureAwait(false);
            }

            try
            {
                _listener.Stop();
            }
            catch (ObjectDisposedException)
            {
                // Already closed by dispose; the accept loop is ending anyway.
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
                    await Task.WhenAll(inFlight).WaitAsync(cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    // The caller stopped waiting; the loops already ended.
                }
            }
        }
        finally
        {
            stopping?.Dispose();
            _lifecycle.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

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

            var handling = HandleContextAsync(context);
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

    /// <summary>Registers one path's methods and handlers. Dispatch and <c>Allow</c>
    /// read the same entry, so the two can never drift.</summary>
    private void Map(
        string path,
        params (string Method, Func<HttpListenerContext, Task> Handler)[] handlers)
    {
        var byMethod = new Dictionary<string, Func<HttpListenerContext, Task>>(
            handlers.Length,
            StringComparer.Ordinal);
        foreach (var (method, handler) in handlers)
        {
            byMethod.Add(method, handler);
        }

        _routes.Add(path, new Endpoint([.. handlers.Select(entry => entry.Method)], byMethod));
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

            var path = context.Request.Url?.AbsolutePath.TrimEnd('/') ?? string.Empty;
            var method = context.Request.HttpMethod;

            if (!_routes.TryGetValue(path, out var endpoint))
            {
                await WriteErrorAsync(
                    context,
                    404,
                    "not_found",
                    "Unknown management route.").ConfigureAwait(false);
                return;
            }

            if (!endpoint.Handlers.TryGetValue(
                    method,
                    out var handler))
            {
                context.Response.AddHeader("Allow", string.Join(", ", endpoint.Methods));
                await WriteErrorAsync(
                    context,
                    405,
                    "method_not_allowed",
                    "This route does not accept that method.").ConfigureAwait(false);
                return;
            }

            await handler(context).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            LogFailure(exception);
            await TryWriteErrorAsync(
                context,
                500,
                "server_error",
                "The management request failed.").ConfigureAwait(false);
        }
    }

    /// <summary>Reports an unexpected request failure through the host's broker log.
    /// The request path, body and Authorization header are never included; the
    /// exception type and message are enough to diagnose the fault.</summary>
    private void LogFailure(Exception exception)
    {
        var sink = _broker.Diagnostics.Log;
        if (!sink.IsEnabled(BrokerLogLevel.Error))
        {
            return;
        }

        try
        {
            var entry = new BrokerLogEntry(
                BrokerLogLevel.Error,
                BrokerLogEvent.ManagementRequestFailed,
                "management request failed",
                exception);
            sink.Log(in entry);
        }
        catch
        {
            // A broken host sink must not change the response.
        }
    }

    private Task GetHealthAsync(HttpListenerContext context) =>
        WriteJsonAsync(context, 200, _broker.GetHealth());

    /// <summary>Every openable vhost.</summary>
    private Task ListVhostsAsync(HttpListenerContext context) =>
        WriteJsonAsync(context, 200, new VhostList([.. _broker.Accounts.Vhosts]));

    /// <summary>Adds a vhost named in the JSON body. A name travels in the body or
    /// query, never a path segment, so a vhost containing '/' round-trips.</summary>
    private async Task PutVhostAsync(HttpListenerContext context)
    {
        var name = await ReadNameAsync(context, "PUT /v1/vhosts")
            .ConfigureAwait(false);
        if (name is null)
        {
            return;
        }

        try
        {
            var added = _broker.Accounts.AddVhost(name);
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
    }

    /// <summary>Removes the vhost named in the <c>name</c> query value; a vhost that
    /// still holds topology is 409 and stays open.</summary>
    private async Task DeleteVhostAsync(HttpListenerContext context)
    {
        var vhost = context.Request.QueryString["name"];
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

    /// <summary>Every user, or one when <c>?name=</c> is present. Responses project only
    /// the name and permissions; the credential form never leaves the store.</summary>
    private async Task ListUsersAsync(HttpListenerContext context)
    {
        var name = context.Request.QueryString["name"];
        if (string.IsNullOrEmpty(name))
        {
            await WriteJsonAsync(
                context,
                200,
                new UserList([.. _broker.Accounts.Users.Select(Project)])).ConfigureAwait(false);
            return;
        }

        var user = _broker.Accounts.FindUser(name);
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
    }

    /// <summary>Creates or replaces a user. PUT is a full replace and always carries a
    /// credential, so changing permissions also sets the password.</summary>
    private async Task PutUserAsync(HttpListenerContext context)
    {
        var request = await ReadUserAsync(context).ConfigureAwait(false);
        if (request is null)
        {
            return;
        }

        if (!await ValidateUserRequestAsync(context, request).ConfigureAwait(false))
        {
            return;
        }

        var name = request.Name!;
        var permissions = ProjectPermissions(request.Permissions);
        var existing = _broker.Accounts.FindUser(name);
        var (password, passwordHash) = ResolveCredentials(request, existing);
        var user = new BrokerUser(
            name,
            password,
            passwordHash,
            permissions);

        if (!await TrySetUserAsync(context, user).ConfigureAwait(false))
        {
            return;
        }

        await WriteJsonAsync(
            context,
            existing is null ? 201 : 200,
            Project(user)).ConfigureAwait(false);
    }

    private async Task<bool> ValidateUserRequestAsync(
        HttpListenerContext context,
        UserRequest request)
    {
        if (string.IsNullOrEmpty(request.Name))
        {
            await WriteErrorAsync(
                context,
                400,
                "invalid_request",
                "PUT /v1/users requires a non-empty 'name'.").ConfigureAwait(false);
            return false;
        }

        var permissionError = ValidatePermissions(request.Permissions);
        if (permissionError is not null)
        {
            await WriteErrorAsync(context, 400, "invalid_user", permissionError)
                .ConfigureAwait(false);
            return false;
        }

        return true;
    }

    private static IReadOnlyList<BrokerPermission>? ProjectPermissions(
        IReadOnlyList<BrokerPermission?>? permissions) =>
        permissions?
            .Select(permission => permission!)
            .ToArray();

    private static (string? Password, string? PasswordHash) ResolveCredentials(
        UserRequest request,
        BrokerUser? existing)
    {
        // PUT is a full replace, but a replacement that omits both credential forms
        // keeps the stored one: changing permissions must not silently rotate a
        // password. Creating a user still requires a credential (SetUser refuses it).
        //
        // Note: System.Text.Json deserializes missing string? properties as empty
        // strings rather than null, so normalize empty strings to null before the
        // null checks below.
        var password = string.IsNullOrEmpty(request.Password) ? null : request.Password;
        var passwordHash = string.IsNullOrEmpty(request.PasswordHash) ? null : request.PasswordHash;
        if (existing is not null && password is null && passwordHash is null)
        {
            password = existing.Password;
            passwordHash = existing.PasswordHash;
        }

        return (password, passwordHash);
    }

    private async Task<bool> TrySetUserAsync(HttpListenerContext context, BrokerUser user)
    {
        try
        {
            _broker.Accounts.SetUser(user);
            return true;
        }
        catch (Exception exception)
            when (exception is BrokerConfigurationException or ArgumentException)
        {
            await WriteErrorAsync(context, 400, "invalid_user", exception.Message)
                .ConfigureAwait(false);
            return false;
        }
    }

    /// <summary>Removes the user named in the <c>name</c> query value.</summary>
    private async Task DeleteUserAsync(HttpListenerContext context)
    {
        var name = context.Request.QueryString["name"];
        if (string.IsNullOrEmpty(name))
        {
            await WriteErrorAsync(
                context,
                400,
                "invalid_request",
                "DELETE /v1/users requires a 'name' query value.").ConfigureAwait(false);
            return;
        }

        if (!_broker.Accounts.RemoveUser(name))
        {
            await WriteErrorAsync(
                context,
                404,
                "unknown_user",
                $"User '{name}' does not exist.").ConfigureAwait(false);
            return;
        }

        WriteEmpty(context, 204);
    }

    /// <summary>Reads a bounded JSON user request. A body that is missing, malformed
    /// or over the configured cap writes its own 400 and returns null.</summary>
    private async Task<UserRequest?> ReadUserAsync(HttpListenerContext context)
    {
        var body = await ReadBodyAsync(context).ConfigureAwait(false);
        if (body is null)
        {
            return null;
        }

        try
        {
            var request = JsonSerializer.Deserialize<UserRequest>(body, Json);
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

        for (var index = 0; index < permissions.Count; index++)
        {
            var permission = permissions[index];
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
        var body = await ReadBodyAsync(context).ConfigureAwait(false);
        if (body is null)
        {
            return null;
        }

        try
        {
            using var document = JsonDocument.Parse(body);
            if (document.RootElement.ValueKind == JsonValueKind.Object
                && document.RootElement.TryGetProperty("name", out var name)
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
        var chunk = new byte[8192];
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
        context.Response.AddHeader("Cache-Control", "no-store");
        context.Response.Close();
    }

    private bool IsAuthorized(HttpListenerRequest request)
    {
        var header = request.Headers["Authorization"];
        if (header is null
            || !header.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        var presented = header["Bearer ".Length..].Trim();
        if (presented.Length == 0)
        {
            return false;
        }

        var presentedHash = SHA256.HashData(Encoding.UTF8.GetBytes(presented));
        return CryptographicOperations.FixedTimeEquals(_keyHash, presentedHash);
    }

    private static async Task WriteJsonAsync(
        HttpListenerContext context,
        int status,
        object payload)
    {
        var body = JsonSerializer.SerializeToUtf8Bytes(payload, payload.GetType(), Json);
        var headOnly = context.Request.HttpMethod == "HEAD";
        var response = context.Response;
        response.StatusCode = status;
        response.ContentType = "application/json; charset=utf-8";
        response.AddHeader("Cache-Control", "no-store");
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

    private sealed record Endpoint(
        IReadOnlyList<string> Methods,
        IReadOnlyDictionary<string, Func<HttpListenerContext, Task>> Handlers);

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
