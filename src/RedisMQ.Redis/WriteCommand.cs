using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Memory;

namespace RedisMQ.Redis;

/// <summary>
/// One mutating operation carried by the drainer channel. The protocol thread
/// enqueues these (synchronously, no Redis call); a single background drainer
/// writes them to Redis Streams. Each command carries enough payload to replay
/// against <see cref="Memory.InMemoryEngine"/> on startup and to append to Redis.
/// </summary>
public sealed record WriteCommand
{
    public WriteCommandKind Kind { get; init; }

    // Topology payload (DeclareExchange / DeclareQueue / Bind / Unbind).
    public string? Vhost { get; init; }
    public string? Name { get; init; }
    public string? Exchange { get; init; }
    public string? Queue { get; init; }
    public string? RoutingKey { get; init; }
    public bool Durable { get; init; }
    public bool Exclusive { get; init; }
    public bool AutoDelete { get; init; }
    public bool Internal { get; init; }
    public string? Type { get; init; }
    public int? MaxLength { get; init; }
    public int? ExpiresMs { get; init; }
    public string? DeadLetterExchange { get; init; }
    public string? DeadLetterRoutingKey { get; init; }
    public int? DeliveryLimit { get; init; }
    public QueueOverflow? Overflow { get; init; }

    /// <summary>Binding arguments (headers exchanges match on them). Encoded as the
    /// AMQP field-table wire form so arbitrary <see cref="FieldValue"/> payloads
    /// round-trip byte-exactly.</summary>
    public FieldTable? Arguments { get; init; }

    // Consumer payload (RegisterConsumer / UnregisterConsumer).
    public string? ConsumerTag { get; init; }

    // Enqueue / Requeue payload.
    public ulong EnvelopeId { get; init; }
    public byte[]? Body { get; init; }
    public ContentProperties? Properties { get; init; }
    public DateTimeOffset? ExpiresAt { get; init; }
    public int DeliveryCount { get; init; }
    public bool Redelivered { get; init; }

    /// <summary>Envelope ids a <see cref="WriteCommandKind.Remove"/> command drops.</summary>
    public ulong[]? EnvelopeIds { get; init; }

    /// <summary>Redis stream ids a <see cref="WriteCommandKind.RemoveStreamIds"/> command deletes.</summary>
    public string[]? StreamIds { get; init; }

    /// <summary>The ordered child commands of a <see cref="WriteCommandKind.Delta"/> batch.
    /// Never serialized: one drainer iteration applies the whole batch.</summary>
    public IReadOnlyList<WriteCommand>? Batch { get; init; }

    /// <summary>Completes when the drainer has written (or failed to write) this
    /// command. Protocol-affine: never serialized and never replayed.</summary>
    public TaskCompletionSource<bool>? Completion { get; init; }

    /// <summary>True when the producer reserved one drainer slot for this command,
    /// so the drainer releases it when the command finishes. Never serialized.</summary>
    public bool ReservedDrainerSlot { get; init; }

    // ---------- factory methods ----------

    public static WriteCommand DeclareExchange(
        string vhost,
        string name,
        string type,
        bool durable = false,
        bool autoDelete = false,
        bool isInternal = false) => new()
    {
        Kind = WriteCommandKind.DeclareExchange,
        Vhost = vhost,
        Name = name,
        Type = type,
        Durable = durable,
        AutoDelete = autoDelete,
        Internal = isInternal,
    };

    public static WriteCommand DeclareQueue(
        string vhost,
        string name,
        bool durable,
        bool exclusive,
        bool autoDelete,
        int? maxLength = null,
        int? expiresMs = null,
        string? deadLetterExchange = null,
        string? deadLetterRoutingKey = null,
        int? deliveryLimit = null,
        QueueOverflow? overflow = null) => new()
    {
        Kind = WriteCommandKind.DeclareQueue,
        Vhost = vhost,
        Name = name,
        Durable = durable,
        Exclusive = exclusive,
        AutoDelete = autoDelete,
        MaxLength = maxLength,
        ExpiresMs = expiresMs,
        DeadLetterExchange = deadLetterExchange,
        DeadLetterRoutingKey = deadLetterRoutingKey,
        DeliveryLimit = deliveryLimit,
        Overflow = overflow,
    };

    public static WriteCommand Bind(string vhost, string exchange, string queue, string routingKey, FieldTable? arguments = null) => new()
    {
        Kind = WriteCommandKind.Bind,
        Vhost = vhost,
        Exchange = exchange,
        Queue = queue,
        RoutingKey = routingKey,
        Arguments = arguments,
    };

    public static WriteCommand Unbind(string vhost, string exchange, string queue, string routingKey) => new()
    {
        Kind = WriteCommandKind.Unbind,
        Vhost = vhost,
        Exchange = exchange,
        Queue = queue,
        RoutingKey = routingKey,
    };

    public static WriteCommand Enqueue(string vhost, string queue, ulong envelopeId, string exchange, string routingKey, byte[] body, ContentProperties? properties, DateTimeOffset? expiresAt = null, int deliveryCount = 0, bool redelivered = false) => new()
    {
        Kind = WriteCommandKind.Enqueue,
        Vhost = vhost,
        Queue = queue,
        EnvelopeId = envelopeId,
        Exchange = exchange,
        RoutingKey = routingKey,
        Body = body,
        Properties = properties,
        ExpiresAt = expiresAt,
        DeliveryCount = deliveryCount,
        Redelivered = redelivered,
    };

    /// <summary>Removes the queue stream entries whose envelope ids the drainer's
    /// stream-id map resolves.</summary>
    public static WriteCommand Remove(string vhost, string queue, params ulong[] envelopeIds) => new()
    {
        Kind = WriteCommandKind.Remove,
        Vhost = vhost,
        Queue = queue,
        EnvelopeIds = envelopeIds,
    };

    /// <summary>Removes exact stream ids: the settle path stashes ids before a
    /// requeue's XADD can overwrite the envelope-id map entry.</summary>
    public static WriteCommand RemoveStreamIds(string vhost, string queue, params string[] streamIds) => new()
    {
        Kind = WriteCommandKind.RemoveStreamIds,
        Vhost = vhost,
        Queue = queue,
        StreamIds = streamIds,
    };

    /// <summary>Reclaims idle pending entries from a consumer group's PEL using
    /// XCLAIM or XAUTOCLAIM, depending on the probed server capabilities.</summary>
    public static WriteCommand XClaim(string vhost, string queue, params string[] streamIds) => new()
    {
        Kind = WriteCommandKind.XClaim,
        Vhost = vhost,
        Queue = queue,
        StreamIds = streamIds,
    };

    /// <summary>One ordered batch the drainer applies in a single iteration.</summary>
    public static WriteCommand Delta(params WriteCommand[] batch) => new()
    {
        Kind = WriteCommandKind.Delta,
        Batch = batch,
    };

    public static WriteCommand RegisterConsumer(string vhost, string queue, string consumerTag) => new()
    {
        Kind = WriteCommandKind.RegisterConsumer,
        Vhost = vhost,
        Queue = queue,
        ConsumerTag = consumerTag,
    };

    public static WriteCommand UnregisterConsumer(string vhost, string queue, string consumerTag) => new()
    {
        Kind = WriteCommandKind.UnregisterConsumer,
        Vhost = vhost,
        Queue = queue,
        ConsumerTag = consumerTag,
    };

    public static WriteCommand DeleteQueue(string vhost, string queue) => new()
    {
        Kind = WriteCommandKind.DeleteQueue,
        Vhost = vhost,
        Queue = queue,
    };

    /// <summary>Ensures the queue stream has its consumer group (<c>XGROUP CREATE
    /// ... $ MKSTREAM</c>). Best-effort and idempotent; executed by the drainer so it
    /// never performs Redis I/O on the protocol thread. Never serialized or replayed.</summary>
    public static WriteCommand EnsureConsumerGroup(string vhost, string queue) => new()
    {
        Kind = WriteCommandKind.EnsureConsumerGroup,
        Vhost = vhost,
        Queue = queue,
    };

    /// <summary>Asks the drainer to rebuild the topology streams from memory. Never
    /// serialized or replayed.</summary>
    public static WriteCommand ResyncTopology() => new() { Kind = WriteCommandKind.ResyncTopology };

    // ---------- stream field serialization ----------

    /// <summary>Serializes this command to stream field/value pairs.</summary>
    public (string Field, string Value)[] ToStreamFields()
    {
        ThrowIfNotReplayable();
        var fields = CreateInitialFields();
        AddKindSpecificFields(fields);
        return fields.ToArray();
    }

    private void ThrowIfNotReplayable()
    {
        if (Kind is WriteCommandKind.Delta
            or WriteCommandKind.ResyncTopology
            or WriteCommandKind.EnsureConsumerGroup)
        {
            throw new InvalidOperationException($"{Kind} commands are not replayed");
        }
    }

    private List<(string Field, string Value)> CreateInitialFields()
    {
        var fields = new List<(string Field, string Value)>
        {
            (RedisKeys.TopologyField.Kind, Kind.ToString()),
        };

        if (Vhost is not null)
        {
            fields.Add((RedisKeys.TopologyField.Vhost, Vhost));
        }

        return fields;
    }

    private void AddKindSpecificFields(List<(string Field, string Value)> fields)
    {
        if (IsTopologyCommandKind())
        {
            AddTopologyCommandFields(fields);
        }
        else if (IsConsumerCommandKind())
        {
            AddConsumerCommandFields(fields);
        }
        else if (IsMessageCommandKind())
        {
            AddMessageCommandFields(fields);
        }
    }

    private bool IsTopologyCommandKind() =>
        Kind is WriteCommandKind.DeclareExchange
            or WriteCommandKind.DeclareQueue
            or WriteCommandKind.Bind
            or WriteCommandKind.Unbind;

    private bool IsConsumerCommandKind() =>
        Kind is WriteCommandKind.RegisterConsumer
            or WriteCommandKind.UnregisterConsumer
            or WriteCommandKind.DeleteQueue;

    private bool IsMessageCommandKind() =>
        Kind is WriteCommandKind.Enqueue
            or WriteCommandKind.Remove
            or WriteCommandKind.RemoveStreamIds
            or WriteCommandKind.XClaim;

    private void AddTopologyCommandFields(List<(string Field, string Value)> fields)
    {
        switch (Kind)
        {
            case WriteCommandKind.DeclareExchange:
                AddExchangeFields(fields);
                break;

            case WriteCommandKind.DeclareQueue:
                AddQueueFields(fields);
                break;

            case WriteCommandKind.Bind or WriteCommandKind.Unbind:
                AddBindingFields(fields);
                break;
        }
    }

    private void AddExchangeFields(List<(string Field, string Value)> fields)
    {
        fields.Add(("exchange", Name ?? string.Empty));
        fields.Add(("type", Type ?? string.Empty));
        fields.Add(("durable", Durable ? "1" : "0"));
        fields.Add(("auto-delete", AutoDelete ? "1" : "0"));
        fields.Add(("internal", Internal ? "1" : "0"));
    }

    private void AddConsumerCommandFields(List<(string Field, string Value)> fields)
    {
        switch (Kind)
        {
            case WriteCommandKind.RegisterConsumer or WriteCommandKind.UnregisterConsumer:
                fields.Add(("queue", Queue ?? string.Empty));
                fields.Add(("consumer-tag", ConsumerTag ?? string.Empty));
                break;

            case WriteCommandKind.DeleteQueue:
                fields.Add(("queue", Queue ?? string.Empty));
                break;
        }
    }

    private void AddBindingFields(List<(string Field, string Value)> fields)
    {
        fields.Add(("exchange", Exchange ?? string.Empty));
        fields.Add(("queue", Queue ?? string.Empty));
        fields.Add(("routing-key", RoutingKey ?? string.Empty));
        if (Arguments is { Count: > 0 })
        {
            fields.Add(("arguments", EncodeArguments(Arguments)));
        }
    }

    private void AddMessageCommandFields(List<(string Field, string Value)> fields)
    {
        switch (Kind)
        {
            case WriteCommandKind.Enqueue:
                AddEnqueueFields(fields);
                break;

            case WriteCommandKind.Remove:
                AddEnvelopeRemovalFields(fields);
                break;

            case WriteCommandKind.RemoveStreamIds:
            case WriteCommandKind.XClaim:
                AddStreamIdRemovalFields(fields);
                break;
        }
    }

    private void AddEnvelopeRemovalFields(List<(string Field, string Value)> fields)
    {
        fields.Add(("queue", Queue ?? string.Empty));
        fields.Add(("envelope-ids", string.Join(',', EnvelopeIds ?? [])));
    }

    private void AddStreamIdRemovalFields(List<(string Field, string Value)> fields)
    {
        fields.Add(("queue", Queue ?? string.Empty));
        fields.Add(("stream-ids", string.Join(',', StreamIds ?? [])));
    }

    private void AddEnqueueFields(List<(string Field, string Value)> fields)
    {
        fields.Add(("queue", Queue ?? string.Empty));
        fields.AddRange(StreamCodec.EncodeEnqueue(new EnvelopeRecord(
            EnvelopeId, Exchange ?? string.Empty, RoutingKey ?? string.Empty,
            Body ?? [], Properties ?? new ContentProperties(), ExpiresAt, DeliveryCount, Redelivered)));
    }

    private void AddQueueFields(List<(string Field, string Value)> fields)
    {
        fields.Add(("queue", Name ?? string.Empty));
        fields.Add(("durable", Durable ? "1" : "0"));
        fields.Add(("exclusive", Exclusive ? "1" : "0"));
        fields.Add(("auto-delete", AutoDelete ? "1" : "0"));
        AddQueueLimitAndDeadLetterFields(fields);

        if (Overflow == QueueOverflow.RejectPublish)
        {
            // The default (drop-head) stays omitted so existing topology
            // streams are byte-identical; replay normalizes absence to it.
            fields.Add(("x-overflow", "reject-publish"));
        }
    }

    private void AddQueueLimitAndDeadLetterFields(List<(string Field, string Value)> fields)
    {
        AddFieldIfPresent(fields, "x-max-length", MaxLength?.ToString());
        AddFieldIfPresent(fields, "x-expires", ExpiresMs?.ToString());
        AddFieldIfPresent(fields, "x-dead-letter-exchange", DeadLetterExchange);
        AddFieldIfPresent(fields, "x-dead-letter-routing-key", DeadLetterRoutingKey);
        AddFieldIfPresent(fields, "x-delivery-limit", DeliveryLimit?.ToString());
    }

    private static void AddFieldIfPresent(
        List<(string Field, string Value)> fields,
        string field,
        string? value)
    {
        if (value is not null)
        {
            fields.Add((field, value));
        }
    }

    /// <summary>Parses a topology-log flag. Writers store <c>"1"</c>/<c>"0"</c>;
    /// the older <c>"true"</c>/<c>"false"</c> spellings parse too.</summary>
    internal static bool ParseFlag(string? value) =>
        value == "1" || (bool.TryParse(value, out var parsed) && parsed);

    /// <summary>Deserializes a command from stream field/value pairs.</summary>
    public static WriteCommand FromStreamFields(WriteCommandKind kind, IReadOnlyList<(string Field, string Value)> fields)
    {
        var dict = fields.ToDictionary(kv => kv.Field, kv => kv.Value, StringComparer.Ordinal);
        var vhost = dict.GetValueOrDefault(RedisKeys.TopologyField.Vhost) ?? string.Empty;
        return DecodeCommand(kind, fields, vhost, dict);
    }

    private static WriteCommand DecodeCommand(
        WriteCommandKind kind,
        IReadOnlyList<(string Field, string Value)> fields,
        string vhost,
        IReadOnlyDictionary<string, string> dict)
    {
        if (kind == WriteCommandKind.Enqueue)
        {
            return DecodeEnqueue(vhost, fields, dict);
        }

        if (kind == WriteCommandKind.DeclareExchange)
        {
            return DecodeExchange(vhost, dict);
        }

        if (kind == WriteCommandKind.DeclareQueue)
        {
            return DecodeQueue(vhost, dict);
        }

        if (IsBindingKind(kind))
        {
            return DecodeBinding(vhost, kind, dict);
        }

        if (IsConsumerKind(kind))
        {
            return DecodeConsumer(vhost, kind, dict);
        }

        if (IsRemovalKind(kind))
        {
            return DecodeRemoval(vhost, kind, dict);
        }

        throw CreateUnsupportedReplayException(kind);
    }

    private static bool IsBindingKind(WriteCommandKind kind) =>
        kind is WriteCommandKind.Bind or WriteCommandKind.Unbind;

    private static bool IsConsumerKind(WriteCommandKind kind) =>
        kind is WriteCommandKind.RegisterConsumer
            or WriteCommandKind.UnregisterConsumer
            or WriteCommandKind.DeleteQueue;

    private static bool IsRemovalKind(WriteCommandKind kind) =>
        kind is WriteCommandKind.Remove
            or WriteCommandKind.RemoveStreamIds
            or WriteCommandKind.XClaim;

    private static InvalidOperationException CreateUnsupportedReplayException(WriteCommandKind kind) =>
        kind switch
        {
            WriteCommandKind.Delta => new InvalidOperationException("delta commands are not replayed"),
            WriteCommandKind.ResyncTopology => new InvalidOperationException("resync commands are not replayed"),
            WriteCommandKind.EnsureConsumerGroup => new InvalidOperationException("consumer-group commands are not replayed"),
            _ => new InvalidOperationException($"Unknown write command kind: {kind}"),
        };

    private static WriteCommand DecodeEnqueue(
        string vhost, IReadOnlyList<(string Field, string Value)> fields, IReadOnlyDictionary<string, string> dict)
    {
        var record = StreamCodec.DecodeEnqueue(fields);
        var queue = dict.GetValueOrDefault("queue") ?? string.Empty;
        return Enqueue(vhost, queue, record.EnvelopeId, record.Exchange, record.RoutingKey, record.Body,
            record.Properties, record.ExpiresAt, record.DeliveryCount, record.Redelivered);
    }

    private static WriteCommand DecodeExchange(string vhost, IReadOnlyDictionary<string, string> dict) =>
        DeclareExchange(
            vhost,
            dict.GetValueOrDefault("exchange") ?? string.Empty,
            dict.GetValueOrDefault("type") ?? string.Empty,
            ParseFlag(dict.GetValueOrDefault("durable")),
            ParseFlag(dict.GetValueOrDefault("auto-delete")),
            ParseFlag(dict.GetValueOrDefault("internal")));

    private static WriteCommand DecodeQueue(string vhost, IReadOnlyDictionary<string, string> dict) =>
        DeclareQueue(
            vhost,
            dict.GetValueOrDefault("queue") ?? string.Empty,
            ParseFlag(dict.GetValueOrDefault("durable")),
            ParseFlag(dict.GetValueOrDefault("exclusive")),
            ParseFlag(dict.GetValueOrDefault("auto-delete")),
            ParseOptionalInt(dict, "x-max-length"),
            ParseOptionalInt(dict, "x-expires"),
            dict.GetValueOrDefault("x-dead-letter-exchange"),
            dict.GetValueOrDefault("x-dead-letter-routing-key"),
            ParseOptionalInt(dict, "x-delivery-limit"),
            ParseQueueOverflow(dict.GetValueOrDefault("x-overflow")));

    private static WriteCommand DecodeBinding(
        string vhost, WriteCommandKind kind, IReadOnlyDictionary<string, string> dict) =>
        kind == WriteCommandKind.Bind
            ? Bind(
                vhost,
                dict.GetValueOrDefault("exchange") ?? string.Empty,
                dict.GetValueOrDefault("queue") ?? string.Empty,
                dict.GetValueOrDefault("routing-key") ?? string.Empty,
                DecodeArguments(dict.GetValueOrDefault("arguments")))
            : Unbind(
                vhost,
                dict.GetValueOrDefault("exchange") ?? string.Empty,
                dict.GetValueOrDefault("queue") ?? string.Empty,
                dict.GetValueOrDefault("routing-key") ?? string.Empty);

    private static WriteCommand DecodeConsumer(
        string vhost, WriteCommandKind kind, IReadOnlyDictionary<string, string> dict) =>
        kind switch
        {
            WriteCommandKind.RegisterConsumer => RegisterConsumer(
                vhost,
                dict.GetValueOrDefault("queue") ?? string.Empty,
                dict.GetValueOrDefault("consumer-tag") ?? string.Empty),
            WriteCommandKind.UnregisterConsumer => UnregisterConsumer(
                vhost,
                dict.GetValueOrDefault("queue") ?? string.Empty,
                dict.GetValueOrDefault("consumer-tag") ?? string.Empty),
            _ => DeleteQueue(vhost, dict.GetValueOrDefault("queue") ?? string.Empty),
        };

    private static WriteCommand DecodeRemoval(
        string vhost, WriteCommandKind kind, IReadOnlyDictionary<string, string> dict) =>
        kind switch
        {
            WriteCommandKind.Remove => Remove(
                vhost,
                dict.GetValueOrDefault("queue") ?? string.Empty,
                ParseEnvelopeIds(dict.GetValueOrDefault("envelope-ids"))),
            WriteCommandKind.RemoveStreamIds => RemoveStreamIds(
                vhost,
                dict.GetValueOrDefault("queue") ?? string.Empty,
                ParseStreamIds(dict.GetValueOrDefault("stream-ids"))),
            _ => XClaim(
                vhost,
                dict.GetValueOrDefault("queue") ?? string.Empty,
                ParseStreamIds(dict.GetValueOrDefault("stream-ids"))),
        };

    private static int? ParseOptionalInt(IReadOnlyDictionary<string, string> dict, string key) =>
        int.TryParse(dict.GetValueOrDefault(key), out var value) ? value : null;

    private static QueueOverflow? ParseQueueOverflow(string? value) =>
        value switch
        {
            "reject-publish" => QueueOverflow.RejectPublish,
            "drop-head" => QueueOverflow.DropHead,
            _ => null,
        };

    private static ulong[] ParseEnvelopeIds(string? encoded) =>
        string.IsNullOrEmpty(encoded)
            ? []
            : encoded.Split(',', StringSplitOptions.RemoveEmptyEntries)
                .Select(value => ulong.TryParse(value, out var id) ? id : 0UL)
                .Where(id => id != 0)
                .ToArray();

    private static string[] ParseStreamIds(string? encoded) =>
        string.IsNullOrEmpty(encoded)
            ? []
            : encoded.Split(',', StringSplitOptions.RemoveEmptyEntries);

    /// <summary>Encodes a field table in its AMQP 0-9-1 wire form (base64 for the
    /// stream value), so every FieldValue kind round-trips exactly.</summary>
    private static string EncodeArguments(FieldTable table)
    {
        var writer = new ByteWriter();
        writer.WriteFieldTable(table);
        return Convert.ToBase64String(writer.ToArray());
    }

    internal static FieldTable? DecodeArguments(string? encoded)
    {
        if (string.IsNullOrEmpty(encoded))
        {
            return null;
        }

        try
        {
            var reader = new ByteReader(Convert.FromBase64String(encoded));
            return reader.TryReadFieldTable(out var table) ? table : null;
        }
        catch (FormatException)
        {
            return null;
        }
    }
}

public enum WriteCommandKind
{
    DeclareExchange,
    DeclareQueue,
    Bind,
    Unbind,
    Enqueue,
    RegisterConsumer,
    UnregisterConsumer,
    DeleteQueue,
    Remove,
    RemoveStreamIds,
    XClaim,
    EnsureConsumerGroup,
    Delta,
    ResyncTopology,
}
