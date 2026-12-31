using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Transport;

namespace RedisMQ.Broker.Server;

/// <summary>One per-vhost permission triple: regexes matching the configure, write
/// and read names the account may touch. An empty pattern matches only the empty
/// name (effectively deny); <c>.*</c> grants everything.</summary>
public sealed record BrokerPermission(string Vhost, string Configure, string Write, string Read);

/// <summary>
/// One broker-side SASL account: the PLAIN username plus exactly one credential form
/// (a development-only plaintext password or a PBKDF2 hash) and the per-vhost
/// permissions. Null or empty permissions deny every vhost; a vhost the list does not
/// mention is not openable at all.
/// </summary>
public sealed record BrokerUser(
    string Name,
    string? Password = null,
    string? PasswordHash = null,
    IReadOnlyList<BrokerPermission>? Permissions = null)
{
    /// <summary>The explicit full-access helper for tests and samples: configure,
    /// write and read everything on each named vhost.</summary>
    public static BrokerUser FullAccess(string name, string password, params string[] vhosts)
    {
        ArgumentNullException.ThrowIfNull(vhosts);
        return new BrokerUser(
            name,
            password,
            Permissions: [.. vhosts.Select(vhost => new BrokerPermission(vhost, ".*", ".*", ".*"))]);
    }
}

/// <summary>
/// Broker-wide settings: the TCP port for the Task-8 listener, the virtual hosts the
/// server makes openable, the PLAIN users, and the Tune-slots offered at handshake
/// (RabbitMQ defaults: 131072 frame-max, 60 s heartbeat). Heartbeat 0 in the options
/// means "no heartbeats offered"; a client TuneOk of 0 always disables them.
/// </summary>
public sealed class BrokerServerOptions
{
    public int Port { get; set; }

    public string[] Vhosts { get; set; } = ["/"];

    public IReadOnlyList<BrokerUser> Users { get; set; } = [];

    /// <summary>The frame-max the broker offers at connection.tune. The negotiated
    /// frame-max is a u32 quantity on the wire (long-uint; RabbitMQ offers 131072), so
    /// this is a uint rather than the brief's "ushort" placeholder — a ushort cannot
    /// even hold 131072 (pinned by the Task-2 frame codec tests).</summary>
    public uint FrameMax { get; set; } = 131072;

    /// <summary>The channel-max the broker offers at connection.tune: the maximum
    /// number of channels that may be open on one connection. 0 means no limit.
    /// RabbitMQ's default is 2047; values above 32767 cannot be carried by this
    /// server's signed-short tune codec.</summary>
    public ushort ChannelMax { get; set; } = 2047;

    /// <summary>The heartbeat the broker offers at connection.tune, in seconds.</summary>
    public ushort Heartbeat { get; set; } = 60;

    /// <summary>How long a fresh connection may stay silent before it completes the
    /// AMQP handshake (protocol header through connection.open-ok). A peer that stalls
    /// there holds a socket and a read buffer without ever authenticating, so the
    /// server drops it like a heartbeat-silent connection: no close frame. Zero or a
    /// negative value disables the check.</summary>
    public TimeSpan HandshakeTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>The maximum number of simultaneously accepted connections per server.
    /// Zero means unlimited. A connection above the cap is accepted and closed at once
    /// (RabbitMQ's refusal shape: no AMQP handshake), and its slot is free for the next
    /// peer as soon as an existing connection ends.</summary>
    public int MaxConnections { get; set; }

    /// <summary>The largest content body (bytes) a publish, return or delivery may
    /// carry. Defaults to <see cref="ChannelContext.MaxBodySize"/> (128 MiB, RabbitMQ's
    /// max_message_size default). A declared body above it closes the connection with
    /// 501 content-too-large; the AMQP 4.4-style soft channel close at the configured
    /// limit is a documented deviation, kept because the wire contract pins the hard
    /// close.</summary>
    public long MaxMessageSize { get; set; } = ChannelContext.MaxBodySize;

    /// <summary>How long a consumer may hold an unacknowledged delivery before the
    /// broker closes its channel with 406 precondition-failed (RabbitMQ's
    /// consumer_timeout): the connection survives, the delivery requeues. Defaults to
    /// 30 minutes; zero or a negative value disables the check.</summary>
    public TimeSpan ConsumerTimeout { get; set; } = TimeSpan.FromMinutes(30);

    /// <summary>TCP listener settings: listen backlog and accepted-socket options.
    /// Never null; the defaults match RabbitMQ's <c>tcp_listen_options</c>.</summary>
    public BrokerSocketOptions Socket { get; set; } = new();

    /// <summary>The number of publisher confirmations that may be outstanding on a
    /// connection before the frame pump blocks (deliberate backpressure, never a
    /// drop or an invented nack).</summary>
    public int ConfirmQueueCapacity { get; set; } = 4096;

    /// <summary>How long the confirm loop waits for a publish's durability receipts
    /// before answering basic.nack.</summary>
    public TimeSpan ConfirmTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>How often the server sweeps expired messages and idle queues. The
    /// reaper is one shared loop for every listener; zero disables it.</summary>
    public TimeSpan ReaperInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>The TLS listener settings; null or disabled means no TLS listener.</summary>
    public BrokerTlsOptions? Tls { get; set; }

    /// <summary>
    /// Validates the account list at startup: every user names exactly one credential
    /// form, every PBKDF2 hash is well formed, every permission regex compiles, and no
    /// two users share a name. Throws <see cref="BrokerConfigurationException"/> when
    /// the broker cannot safely start.
    /// </summary>
    public void Validate()
    {
        ValidateUsers();
        ValidateTuneLimits();
        ValidateConnectionLimits();
        ValidateMessageSize();
        ValidateTlsHandshakeTimeout();
    }

    private void ValidateUsers()
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var user in Users)
        {
            ArgumentNullException.ThrowIfNull(user);
            if (!names.Add(user.Name))
            {
                throw new BrokerConfigurationException($"Duplicate broker user '{user.Name}'");
            }

            ValidateUser(user);
        }
    }

    private void ValidateTuneLimits()
    {
        // The tune offer is only as good as these values: frame-max is a u32 on the
        // wire and below frame_min_size the offer is protocol-invalid; channel-max is
        // carried as a signed short, so anything above 32767 would go out negative and
        // a client could never open a channel within the advertised limit.
        if (FrameMax < AmqpFrame.FrameMinSize || FrameMax > int.MaxValue)
        {
            throw new BrokerConfigurationException(
                $"Broker:FrameMax must be {AmqpFrame.FrameMinSize}..{int.MaxValue} "
                + "(the offer is a u32 on the wire, below the protocol minimum it is invalid)");
        }

        if (ChannelMax > short.MaxValue)
        {
            throw new BrokerConfigurationException(
                "Broker:ChannelMax must be 0..32767 "
                + "(the tune codec carries channel-max as a signed short)");
        }
    }

    private void ValidateConnectionLimits()
    {
        if (MaxConnections < 0)
        {
            throw new BrokerConfigurationException(
                "Broker:MaxConnections must be 0 (unlimited) or greater");
        }

        if (Socket is null)
        {
            throw new BrokerConfigurationException("Broker:Socket must not be null");
        }

        if (Socket.Backlog < 1)
        {
            throw new BrokerConfigurationException(
                "Broker:Socket:Backlog must be at least 1 pending connection");
        }
    }

    private void ValidateMessageSize()
    {
        // 512 MiB is RabbitMQ's absolute content ceiling; above it no client can have a
        // legitimate message, and the assembler's MemoryStream must stay bounded.
        if (MaxMessageSize < 1 || MaxMessageSize > 536_870_912)
        {
            throw new BrokerConfigurationException(
                "Broker:MaxMessageSize must be 1..536870912 bytes (512 MiB ceiling)");
        }
    }

    private void ValidateTlsHandshakeTimeout()
    {
        // Zero would cancel every handshake immediately and a negative value makes
        // CancellationTokenSource.CancelAfter throw from the accept loop; either is a
        // configuration mistake, not a runtime condition to tolerate.
        if (Tls is { Enabled: true } tls && tls.HandshakeTimeout <= TimeSpan.Zero)
        {
            throw new BrokerConfigurationException(
                "Broker:Tls:HandshakeTimeout must be greater than zero");
        }
    }

    /// <summary>The per-account half of <see cref="Validate"/>: exactly one credential
    /// form, a well-formed PBKDF2 hash when hashed, a non-empty name, and a permission
    /// list whose every regex compiles. The runtime account directory calls this for
    /// every add or replace, so a live management call cannot install an account the
    /// broker would have refused at startup.</summary>
    internal static void ValidateUser(BrokerUser user)
    {
        ArgumentNullException.ThrowIfNull(user);
        if (string.IsNullOrEmpty(user.Name))
        {
            throw new BrokerConfigurationException("Broker user names must not be empty");
        }

        var hasPassword = user.Password is not null;
        var hasHash = user.PasswordHash is not null;
        if (hasPassword == hasHash)
        {
            throw new BrokerConfigurationException(
                $"Broker user '{user.Name}' must set exactly one of Password or PasswordHash");
        }

        if (hasHash && !BrokerPassword.IsWellFormed(user.PasswordHash!))
        {
            throw new BrokerConfigurationException(
                $"Broker user '{user.Name}' has a malformed PasswordHash " +
                "(expected pbkdf2-sha256$<iterations>$<base64 salt>$<base64 hash>)");
        }

        // Compiles every permission triple; it throws BrokerConfigurationException
        // for an invalid pattern, which is exactly the startup contract.
        _ = new BrokerPrincipal(user.Name, user.Permissions ?? []);
    }
}
