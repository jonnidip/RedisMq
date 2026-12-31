namespace RedisMQ.Broker.Codec;

/// <summary>
/// A parsed content header: the long-uint content it describes (class id, the unused
/// weight field, the total body size in bytes) plus the properties carried in the
/// property list.
/// </summary>
public sealed record ContentHeader(ushort ClassId, ushort Weight, long BodySize, ContentProperties Properties);

/// <summary>
/// The 0-9-1 basic-class content properties, declared in exact wire order: each nullable
/// field maps to one property-flag bit, and the record's parameter order is the order the
/// values travel on the wire (MSB-first flag word, first property at bit 15).
/// </summary>
public sealed record ContentProperties(
    string? ContentType = null,
    string? ContentEncoding = null,
    FieldTable? Headers = null,
    byte? DeliveryMode = null,
    byte? Priority = null,
    string? CorrelationId = null,
    string? ReplyTo = null,
    string? Expiration = null,
    string? MessageId = null,
    DateTimeOffset? Timestamp = null,
    string? Type = null,
    string? UserId = null,
    string? AppId = null,
    string? ClusterId = null);

/// <summary>
/// Codec for the basic-class (0-9-1 class 60) content header payload — this is the
/// payload content of a frame type 2, without the frame itself (see
/// <see cref="FrameWriter.WriteContentHeader"/> for the framing). The property list is
/// governed by the trailing stop-bit rule: a property-flag word holds the present
/// properties as bits, ordered from the most significant bit, and its least significant
/// bit marks whether another flag word (extension properties) follows. Standard basic
/// properties fill bits 15..2 of the first word, so a first word with a clear low bit is
/// a complete property list
/// </summary>
public static class ContentHeaderCodec
{
    private const ushort BasicClassId = 60;

    // Property-flag masks, first property (content-type) at the most significant bit.
    private const ushort FlagContentType = 0x8000;
    private const ushort FlagContentEncoding = 0x4000;
    private const ushort FlagHeaders = 0x2000;
    private const ushort FlagDeliveryMode = 0x1000;
    private const ushort FlagPriority = 0x0800;
    private const ushort FlagCorrelationId = 0x0400;
    private const ushort FlagReplyTo = 0x0200;
    private const ushort FlagExpiration = 0x0100;
    private const ushort FlagMessageId = 0x0080;
    private const ushort FlagTimestamp = 0x0040;
    private const ushort FlagType = 0x0020;
    private const ushort FlagUserId = 0x0010;
    private const ushort FlagAppId = 0x0008;
    private const ushort FlagClusterId = 0x0004;
    private const ushort FlagContinuation = 0x0001;

    /// <summary>Parses a basic-class content header payload, positioned at its class-id
    /// field and consuming all of it.</summary>
    public static ContentHeader Read(ref ByteReader reader)
    {
        var classId = reader.ReadUShort();
        if (classId != BasicClassId)
        {
            throw new AmqpDecodeException(
                $"Content class {classId} is not supported (only basic class {BasicClassId} carries content)");
        }

        var weight = reader.ReadUShort();
        var bodySize = reader.ReadLongLong();
        var flags = reader.ReadUShort();
        if ((flags & FlagContinuation) != 0)
        {
            throw new AmqpDecodeException(
                "Content header property flags use the continuation bit, so a second flag " +
                "word of extension properties follows; those are not part of the standard " +
                "basic property list this codec speaks");
        }

        var contentType = ReadShortstrIf(ref reader, flags, FlagContentType);
        var contentEncoding = ReadShortstrIf(ref reader, flags, FlagContentEncoding);
        var headers = ReadHeaders(ref reader, flags);
        var deliveryMode = ReadOctetIf(ref reader, flags, FlagDeliveryMode);
        var priority = ReadOctetIf(ref reader, flags, FlagPriority);
        var correlationId = ReadShortstrIf(ref reader, flags, FlagCorrelationId);
        var replyTo = ReadShortstrIf(ref reader, flags, FlagReplyTo);
        var expiration = ReadShortstrIf(ref reader, flags, FlagExpiration);
        var messageId = ReadShortstrIf(ref reader, flags, FlagMessageId);
        var timestamp = ReadTimestampIf(ref reader, flags, FlagTimestamp);
        var type = ReadShortstrIf(ref reader, flags, FlagType);
        var userId = ReadShortstrIf(ref reader, flags, FlagUserId);
        var appId = ReadShortstrIf(ref reader, flags, FlagAppId);
        var clusterId = ReadShortstrIf(ref reader, flags, FlagClusterId);

        return new ContentHeader(
            classId,
            weight,
            bodySize,
            new ContentProperties(
                contentType, contentEncoding, headers, deliveryMode, priority,
                correlationId, replyTo, expiration, messageId, timestamp,
                type, userId, appId, clusterId));
    }

    /// <summary>Writes the basic-class content header payload: class-id, the
    /// (always zero) weight field, the long-uint body size, then the property flag
    /// word with its values in wire order.</summary>
    public static void Write(ByteWriter writer, ushort classId, long bodySize, ContentProperties properties)
    {
        ArgumentNullException.ThrowIfNull(writer);
        ArgumentNullException.ThrowIfNull(properties);
        if (classId != BasicClassId)
        {
            throw new AmqpEncodeException(
                $"Content class {classId} is not supported (only basic class {BasicClassId} carries content)");
        }

        var flags = FlagsOf(properties);
        writer.WriteUShort(classId);
        writer.WriteUShort(0); // the weight field is unused and always zero in 0-9-1
        writer.WriteLongLong(bodySize);
        writer.WriteUShort(flags);

        WriteShortstrIfPresent(writer, properties.ContentType);
        WriteShortstrIfPresent(writer, properties.ContentEncoding);
        if (properties.Headers is not null)
        {
            writer.WriteFieldTable(properties.Headers);
        }

        WriteOctetIfPresent(writer, properties.DeliveryMode);
        WriteOctetIfPresent(writer, properties.Priority);
        WriteShortstrIfPresent(writer, properties.CorrelationId);
        WriteShortstrIfPresent(writer, properties.ReplyTo);
        WriteShortstrIfPresent(writer, properties.Expiration);
        WriteShortstrIfPresent(writer, properties.MessageId);
        if (properties.Timestamp is not null)
        {
            writer.WriteTimestamp(properties.Timestamp.Value);
        }

        WriteShortstrIfPresent(writer, properties.Type);
        WriteShortstrIfPresent(writer, properties.UserId);
        WriteShortstrIfPresent(writer, properties.AppId);
        WriteShortstrIfPresent(writer, properties.ClusterId);
    }

    private static bool FlagSet(ushort flags, ushort flag) => (flags & flag) != 0;

    private static string? ReadShortstrIf(ref ByteReader reader, ushort flags, ushort flag) =>
        FlagSet(flags, flag) ? reader.ReadShortstr() : null;

    private static byte? ReadOctetIf(ref ByteReader reader, ushort flags, ushort flag) =>
        FlagSet(flags, flag) ? reader.ReadOctet() : null;

    private static DateTimeOffset? ReadTimestampIf(ref ByteReader reader, ushort flags, ushort flag) =>
        FlagSet(flags, flag) ? reader.ReadTimestamp() : null;

    private static void WriteShortstrIfPresent(ByteWriter writer, string? value)
    {
        if (value is not null)
        {
            writer.WriteShortstr(value);
        }
    }

    private static void WriteOctetIfPresent(ByteWriter writer, byte? value)
    {
        if (value is not null)
        {
            writer.WriteOctet(value.Value);
        }
    }

    private static ushort FlagIfPresent(object? value, ushort flag) => value is null ? (ushort)0 : flag;

    private static ushort FlagsOf(ContentProperties properties) => (ushort)(
        FlagIfPresent(properties.ContentType, FlagContentType)
        | FlagIfPresent(properties.ContentEncoding, FlagContentEncoding)
        | FlagIfPresent(properties.Headers, FlagHeaders)
        | FlagIfPresent(properties.DeliveryMode, FlagDeliveryMode)
        | FlagIfPresent(properties.Priority, FlagPriority)
        | FlagIfPresent(properties.CorrelationId, FlagCorrelationId)
        | FlagIfPresent(properties.ReplyTo, FlagReplyTo)
        | FlagIfPresent(properties.Expiration, FlagExpiration)
        | FlagIfPresent(properties.MessageId, FlagMessageId)
        | FlagIfPresent(properties.Timestamp, FlagTimestamp)
        | FlagIfPresent(properties.Type, FlagType)
        | FlagIfPresent(properties.UserId, FlagUserId)
        | FlagIfPresent(properties.AppId, FlagAppId)
        | FlagIfPresent(properties.ClusterId, FlagClusterId));

    private static FieldTable? ReadHeaders(ref ByteReader reader, ushort flags)
    {
        if (!FlagSet(flags, FlagHeaders))
        {
            return null;
        }

        // The table was already framed (the whole content header arrived inside a
        // decoded frame), so a table that cannot be fully read is malformed content.
        if (!reader.TryReadFieldTable(out var table))
        {
            throw new AmqpDecodeException("Content header table value is truncated");
        }

        return table;
    }
}
