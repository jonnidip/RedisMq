using RedisMQ.Broker.Memory;

namespace RedisMQ.Broker.Server;

/// <summary>
/// The broker's live account directory: users, vhosts and per-vhost permissions that
/// may be changed while the broker serves. <see cref="WireConnection"/> reads the
/// directory on every authentication and <c>connection.open</c>, so an add, replace or
/// remove takes effect for new connections without a restart. Existing connections
/// keep the principal and vhost they authenticated with, exactly like a permission
/// change on a running RabbitMQ node: it governs the next login, not traffic already
/// in flight.
/// <para>
/// The directory is the programmatic management surface. It is deliberately
/// transport-agnostic: an embedder can front it with HTTP, a CLI or an operator tool,
/// and the broker's own libraries gain no web dependency. Every mutation validates the
/// same rules startup applies (exactly one credential form, well-formed PBKDF2 hash,
/// compilable permission regexes, safe vhost names) and throws
/// <see cref="BrokerConfigurationException"/> rather than installing an unusable
/// account.
/// </para>
/// <para>
/// Vhost removal goes through the engine's <see cref="IVhostLifecycle"/> and is
/// refused while the vhost still holds queues, bindings or user-declared exchanges.
/// The refusal leaves both the directory and the engine untouched.
/// </para>
/// </summary>
public sealed class BrokerAccountStore
{
    private const int MaxVhostNameBytes = 249; // RabbitMQ's vhost-name limit

    private readonly object _gate = new();
    private readonly List<string> _vhosts;
    private readonly Dictionary<string, BrokerUser> _users = new(StringComparer.Ordinal);
    private readonly IVhostLifecycle? _lifecycle;

    /// <summary>Copies the startup directory and validates it. Configured vhosts are
    /// recorded only: the engine was built with the same list, so their built-in
    /// exchanges already exist.</summary>
    public BrokerAccountStore(
        IReadOnlyList<string> vhosts,
        IReadOnlyList<BrokerUser> users,
        IVhostLifecycle? lifecycle = null)
    {
        ArgumentNullException.ThrowIfNull(vhosts);
        ArgumentNullException.ThrowIfNull(users);
        _lifecycle = lifecycle;
        _vhosts = [];

        foreach (string vhost in vhosts)
        {
            ValidateVhostName(vhost);
            if (!_vhosts.Contains(vhost, StringComparer.Ordinal))
            {
                _vhosts.Add(vhost);
            }
        }

        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (BrokerUser user in users)
        {
            ArgumentNullException.ThrowIfNull(user);
            if (!names.Add(user.Name))
            {
                throw new BrokerConfigurationException($"Duplicate broker user '{user.Name}'");
            }

            BrokerServerOptions.ValidateUser(user);
            _users[user.Name] = Copy(user);
        }
    }

    /// <summary>A stable snapshot of the openable vhosts, in the order they were
    /// configured or added. The returned list is a copy; mutating it does not affect
    /// the directory.</summary>
    public IReadOnlyList<string> Vhosts
    {
        get
        {
            lock (_gate)
            {
                return [.. _vhosts];
            }
        }
    }

    /// <summary>A stable, name-ordered snapshot of the accounts. Credentials are
    /// included because this is the trusted in-process directory; callers exposing it
    /// must project only the fields they intend to publish.</summary>
    public IReadOnlyList<BrokerUser> Users
    {
        get
        {
            lock (_gate)
            {
                return [.. _users.Values
                    .OrderBy(user => user.Name, StringComparer.Ordinal)
                    .Select(Copy)];
            }
        }
    }

    /// <summary>True when the vhost is currently openable.</summary>
    public bool HasVhost(string vhost)
    {
        lock (_gate)
        {
            return _vhosts.Contains(vhost, StringComparer.Ordinal);
        }
    }

    /// <summary>The account, or null when no user has that name. The returned record is
    /// a copy, so a caller cannot mutate the live directory through a permission
    /// list.</summary>
    public BrokerUser? FindUser(string name)
    {
        lock (_gate)
        {
            return _users.TryGetValue(name, out BrokerUser? user) ? Copy(user) : null;
        }
    }

    /// <summary>Adds or replaces an account by name (PUT semantics). Validation is the
    /// startup contract; a refused update leaves the prior record in place.</summary>
    public void SetUser(BrokerUser user)
    {
        BrokerServerOptions.ValidateUser(user);
        BrokerUser copy = Copy(user);
        lock (_gate)
        {
            _users[copy.Name] = copy;
        }
    }

    /// <summary>Removes an account. Returns false when it did not exist. A connection
    /// already authenticated as that user is not torn down; the next login is
    /// refused.</summary>
    public bool RemoveUser(string name)
    {
        lock (_gate)
        {
            return _users.Remove(name);
        }
    }

    /// <summary>Makes a vhost openable and asks the engine to predeclare its built-in
    /// exchanges. Returns false when it was already openable (no second declare).</summary>
    public bool AddVhost(string vhost)
    {
        ValidateVhostName(vhost);
        lock (_gate)
        {
            if (_vhosts.Contains(vhost, StringComparer.Ordinal))
            {
                return false;
            }

            // The engine call runs first: a failure must not leave the directory
            // advertising a vhost whose topology was never created.
            _lifecycle?.AddVhost(vhost);
            _vhosts.Add(vhost);
            return true;
        }
    }

    /// <summary>Removes an empty vhost. Returns false when it was not openable. The
    /// engine refuses (throws <see cref="InvalidOperationException"/>) while the vhost
    /// still holds queues, bindings or user-declared exchanges; in that case the
    /// directory is not changed.</summary>
    public bool RemoveVhost(string vhost)
    {
        lock (_gate)
        {
            if (!_vhosts.Contains(vhost, StringComparer.Ordinal))
            {
                return false;
            }

            _lifecycle?.RemoveVhost(vhost);
            _vhosts.Remove(vhost);
            return true;
        }
    }

    private static BrokerUser Copy(BrokerUser user) => user with
    {
        Permissions = user.Permissions is null ? null : [.. user.Permissions],
    };

    /// <summary>RabbitMQ-compatible safety rules: a vhost name is non-empty, at most
    /// 249 bytes, contains no control characters, and avoids the braces the Redis
    /// key layout reserves for hash tags.</summary>
    internal static void ValidateVhostName(string vhost)
    {
        if (string.IsNullOrEmpty(vhost))
        {
            throw new BrokerConfigurationException("Vhost names must not be empty");
        }

        if (System.Text.Encoding.UTF8.GetByteCount(vhost) > MaxVhostNameBytes)
        {
            throw new BrokerConfigurationException(
                $"Vhost name '{vhost}' exceeds {MaxVhostNameBytes} bytes");
        }

        foreach (char character in vhost)
        {
            if (char.IsControl(character) || character is '{' or '}')
            {
                throw new BrokerConfigurationException(
                    $"Vhost name '{vhost}' contains a reserved character");
            }
        }
    }
}