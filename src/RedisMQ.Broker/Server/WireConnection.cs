using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Threading.Channels;
using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Memory;
using RedisMQ.Broker.Protocol;
using RedisMQ.Broker.Transport;

namespace RedisMQ.Broker.Server;

/// <summary>
/// One AMQP 0-9-1 connection over a transport: the connection-level finite state
/// machine (protocol header → Start → StartOk/PLAIN → Tune → TuneOk → Open → OpenOk),
/// TuneOk negotiation, the M0 hard-error close paths, and the heartbeat watchdog.
///
/// Wire rules this class implements, for real clients and evil ones alike:
/// <list type="bullet">
/// <item>The connection starts by reading the 8-byte protocol header ("AMQP" + 0x00
/// 0x00 0x09 0x01); anything else gets the server's protocol header reply (so clients
/// detect a version mismatch) and a closed transport.</item>
/// <item>StartOk speaks SASL PLAIN only: the longstr response is "authzid NUL authcid
/// NUL password"; anything else closes with an access-refused reply carrying
/// RabbitMQ's wire wording.</item>
/// <item>TuneOk negotiation: frame-max is min(offer, client) with a TuneOk of 0
/// keeping the offer, but a TuneOk below <see cref="AmqpFrame.FrameMinSize"/> is
/// refused with not_allowed (RabbitMQ's rabbit_reader.erl semantics — never clamped
/// up, because a clamp could push the negotiated max above the client's own declared
/// value), channel-max is validated against the broker's offer then enforced as an
/// open-channel count (RabbitMQ's rule), and the heartbeat
/// is adopted verbatim — 0 disables it entirely. Like the RabbitMQ server, no second
/// Tune is sent after TuneOk.</item>
/// <item>Open names the vhost; an unknown one closes with invalid-path.</item>
/// <item>Hard wire errors (bad frame-end, oversize frame, unknown frame type, decoder
/// truncation) close the connection with frame-error or syntax-error reply-text
/// carrying the codec's message.</item>
/// <item>An undispatchable method closes the connection: a pair outside the registry
/// with syntax-error, a registry-resolvable method outside the M0 connection set with
/// not-implemented, and a handshake method out of state with unexpected-frame.</item>
/// <item>Every inbound frame of any type resets the heartbeat watchdog, per the
/// plan's heartbeat stewardship rule.</item>
/// <item>Per-batch decode-abort rule: each <c>ReadAsync</c> batch is fully decoded
/// before any of its frames is dispatched, and a hard decode error anywhere in the
/// batch aborts the whole batch — even an otherwise-legal method sharing the batch
/// is never answered. Whether a legal method and an illegal one share a batch is wire
/// scheduling, not protocol, so both outcomes are legal: the close as the first
/// server method (same batch) or tune-then-close (separate batches).</item>
/// <item>The caller's cancellation (server shutdown) ends the run without a close
/// frame — RabbitMQ-parity wire kill: the transport completes and the client sees
/// EOF, no diagnostic bytes leave the socket.</item>
/// </list>
/// <item>Channel-level dispatch lives in <see cref="ChannelContext"/> (Task 5): each
/// non-zero channel carries its own FSM — channel.open promotes the fresh
/// Starting channel to Running, soft errors send channel.close on that channel and
/// the channel mourns (traffic discarded, close-ok repeating, number retired on
/// close-ok), and hard errors close the connection. Before the connection is serving,
/// any frame on a non-zero channel is unexpected-frame with the reader's wording,
/// as is a heartbeat on a non-zero channel at any stage.</item>
/// </summary>
public sealed class WireConnection : IAsyncDisposable, IChannelDeliveryHost
{
    /// <summary>The channel-max the broker offers at connection.tune by default;
    /// the negotiated count is enforced against open channels.</summary>
    public const ushort DefaultChannelMax = 2047;

    private const string ProductVersion = "0.1.0-M0";

    /// <summary>Bytes of the AMQP 0-9-1 protocol header: "AMQP" + 0x00 0x00 0x09 0x01.</summary>
    private static readonly byte[] ProtocolHeaderBytes = "AMQP\x00\x00\x09\x01"u8.ToArray();

    private enum ConnectionState
    {
        AwaitStartOk,
        AwaitTuneOk,
        AwaitOpen,
        Serving,
        ClosingByServer, // this end sent connection.close and waits for close-ok
    }

    private readonly TransportSide _transport;
    private readonly BrokerServerOptions _options;
    private readonly CancellationTokenSource _stopCts = new();
    private readonly CancellationTokenSource _heartbeatCts = new();
    private readonly CancellationTokenSource _handshakeCts = new();
    private ITimer? _timer;
    private ITimer? _consumerTimeoutTimer;
    private int _consumerTimeoutTick; // reentrancy guard for the timer callback
    private readonly ConcurrentQueue<ChannelContext> _timedOutChannels = new(); // handed to the pump
    private HeartbeatWatchdog? _watchdog;
    private ConnectionState _state = ConnectionState.AwaitStartOk;
    private uint _frameMax; // the negotiated frame-max; starts at the broker's offer
    private ushort _channelMax; // the negotiated channel-max; starts at the broker's offer
    private string _vhost = string.Empty; // captured at connection.open for channel dispatch
    private BrokerPrincipal? _principal; // the authenticated account's resolved permissions
    private readonly ConcurrentDictionary<ushort, ChannelContext> _channels = new(); // Running and Mourning channels
    private bool _disposed;

    // The single ordered confirm pipeline (M4 Task 6): one bounded handoff queue plus
    // a slot gate whose permits are released only after each entry's outcome is
    // flushed, so "capacity" means outstanding confirms — not just queued ones.
    private Channel<PendingConfirm>? _confirmQueue;
    private SemaphoreSlim? _confirmSlots;
    private Task? _confirmLoop;
    private CancellationTokenSource? _confirmCts;
    private CancellationToken _runToken; // the RunAsync lifetime token, used by the blocking handoff

    private readonly string _connectionId;
    private readonly BrokerDiagnostics _diagnostics;
    private readonly BrokerRuntimeState _runtime;
    private readonly BrokerAccountStore _accounts;
    private readonly string _listenerKind;
    private string _closeReason = "server";

    public WireConnection(
        BrokerServerOptions options,
        IRouteEngine routes,
        TransportSide transport,
        string? connectionId = null,
        BrokerDiagnostics? diagnostics = null)
        : this(
            options,
            routes,
            transport,
            diagnostics ?? new BrokerDiagnostics(),
            new BrokerRuntimeState(),
            new BrokerAccountStore(options.Vhosts, options.Users, routes as IVhostLifecycle),
            "plaintext",
            connectionId)
    {
    }

    /// <summary>The server's constructor: it shares the one runtime the health snapshot
    /// reads, the server's live account directory, and names the listener kind
    /// (<c>plaintext</c>/<c>tls</c>) for the opened counter.</summary>
    internal WireConnection(
        BrokerServerOptions options,
        IRouteEngine routes,
        TransportSide transport,
        BrokerDiagnostics diagnostics,
        BrokerRuntimeState runtime,
        BrokerAccountStore accounts,
        string listenerKind,
        string? connectionId = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(routes);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(diagnostics);
        ArgumentNullException.ThrowIfNull(runtime);
        ArgumentNullException.ThrowIfNull(accounts);

        _options = options;
        _transport = transport;
        _diagnostics = diagnostics;
        _runtime = runtime;
        _accounts = accounts;
        _listenerKind = listenerKind;
        _connectionId = connectionId ?? Guid.NewGuid().ToString("N");
        _frameMax = options.FrameMax; // pre-TuneOk bound: the broker's own configured max
        _channelMax = options.ChannelMax; // pre-TuneOk bound: the broker's own offer
        // The topology engine backs Task 5's channel dispatch: every channel context
        // hands its declare/bind calls to it.
        Routes = routes;
    }

    /// <summary>The topology engine this connection was built against; channel
    /// declarations and bindings flow into it.</summary>
    public IRouteEngine Routes { get; }

    /// <summary>
    /// Runs the connection's whole lifecycle: protocol header, handshake, frame pump,
    /// the closing-wait, transport completion. Failures never escape: a hard wire
    /// error produces its close reply. The awaiter observes clean shutdown.
    /// </summary>
    public async Task RunAsync(CancellationToken cancellationToken = default)
    {
        // All pipe operations observe the caller's cancellation, our stop, the
        // heartbeat silence kill and the handshake deadline, so any of them ends the
        // loop deterministically. The handshake source is disarmed once Serving.
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken, _stopCts.Token, _heartbeatCts.Token, _handshakeCts.Token);
        var ct = linked.Token;
        _runToken = ct;
        if (_options.HandshakeTimeout > TimeSpan.Zero)
        {
            _handshakeCts.CancelAfter(_options.HandshakeTimeout);
        }
        // Opened/active are counted here rather than at accept time so the public
        // constructor path (a host-built connection with a private runtime) is
        // symmetric with the server path: every run opens and closes exactly one.
        _runtime.ConnectionStarted();
        _diagnostics.Count(
            _diagnostics.ConnectionsOpened,
            new TagList { { "listener", _listenerKind } });
        try
        {
            await RunSessionAsync(ct);
        }
        catch (Exception ex) when (IsHandledRunException(ex))
        {
            await HandleRunExceptionAsync(ex, cancellationToken, ct);
        }
        finally
        {
            await CleanupConnectionAsync();
        }
    }

    private static bool IsHandledRunException(Exception exception) =>
        exception is OperationCanceledException
            or AmqpProtocolException
            or AmqpDecodeException
            or AmqpEncodeException
            or IOException;

    private async Task RunSessionAsync(CancellationToken ct)
    {
        if (await RunHandshakeAsync(ct))
        {
            StartConsumerTimeoutMonitor();
            await RunFrameLoopAsync(ct);
        }

        // A server-initiated close waits for the client's close-ok (RabbitMQ's
        // closing state); a client-initiated close already sent ours.
        if (_state == ConnectionState.ClosingByServer)
        {
            await WaitForCloseOkAsync(ct);
        }
    }

    private async Task HandleRunExceptionAsync(
        Exception exception,
        CancellationToken cancellationToken,
        CancellationToken ct)
    {
        switch (exception)
        {
            case OperationCanceledException:
                // Stopped externally (server shutdown, transport completion), by a
                // heartbeat silence, or by the handshake deadline. Only external
                // cancellation is an error for the closed-reason tag.
                _closeReason = ClassifyCancellation(cancellationToken);
                break;

            case AmqpProtocolException protocol:
                // Frame-layer hard error: frame-error close carrying the decoder's message.
                await SendErrorCloseAsync(
                    AmqpConstants.FrameError, "FRAME_ERROR - " + protocol.Message, ct);
                break;

            case AmqpDecodeException decode:
                await SendErrorCloseAsync(
                    AmqpConstants.SyntaxError, "SYNTAX_ERROR - " + decode.Message, ct);
                break;

            case AmqpEncodeException encode:
                await SendErrorCloseAsync(
                    AmqpConstants.InternalError, "INTERNAL_ERROR - " + encode.Message, ct);
                break;

            case IOException:
                // Transport faulted mid-wait/write; nothing left to say on it.
                _closeReason = "error";
                break;
        }
    }

    private string ClassifyCancellation(CancellationToken cancellationToken)
    {
        if (_heartbeatCts.IsCancellationRequested && _watchdog?.TimedOut == true)
        {
            // Heartbeat silence: RabbitMQ closes the socket without a close frame.
            return "heartbeat";
        }

        if (_handshakeCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            // A peer that stalls anywhere before connection.open-ok (protocol header,
            // start-ok, tune-ok or open) holds a socket and a read buffer without ever
            // authenticating. Drop it like a heartbeat-silent connection: no close frame.
            return "handshake";
        }

        return cancellationToken.IsCancellationRequested ? _closeReason : "error";
    }

    private async Task SendErrorCloseAsync(ushort replyCode, string replyText, CancellationToken ct)
    {
        _closeReason = "error";
        await SendCloseReplyThenCompleteAsync(replyCode, replyText, ct);
    }

    private async Task CleanupConnectionAsync()
    {
        SweepClosedChannels();
        RecordConnectionClosed();
        await DisposeAsync();
    }

    private void SweepClosedChannels()
    {
        // Connection end sweeps the survivors: every live channel's consumers die
        // and requeue their unacked deliveries (RabbitMQ's connection-cleanup).
        foreach (var channel in _channels.Values)
        {
            channel.MarkClosed("connection");
        }

        if (_disposed)
        {
            return;
        }

        foreach (var channel in _channels.Values)
        {
            channel.TearDownActiveConsumers();
        }

        // Reconcile exclusive/auto-delete queue ownership on connection end.
        Routes.ReconcileConnection(_connectionId);
    }

    private void RecordConnectionClosed()
    {
        _runtime.ConnectionClosed();
        _diagnostics.Count(
            _diagnostics.ConnectionsClosed,
            new TagList { { "reason", _closeReason } });
        if (IsQuietCloseReason(_closeReason)
            || !_diagnostics.IsLogEnabled(BrokerLogLevel.Information))
        {
            return;
        }

        _diagnostics.WriteLog(
            BrokerLogLevel.Information,
            BrokerLogEvent.ConnectionClosed,
            "connection closed",
            data: [new KeyValuePair<string, object?>("reason", _closeReason)]);
    }

    private static bool IsQuietCloseReason(string reason) =>
        reason is "auth_refused" or "vhost_refused" or "heartbeat" or "error";

    /// <summary>Completes the transport and stops the timers. Concurrent calls are safe.</summary>
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _timer?.Dispose();
        _consumerTimeoutTimer?.Dispose();
        _handshakeCts.CancelAfter(Timeout.InfiniteTimeSpan);
        await _stopCts.CancelAsync();
        await _heartbeatCts.CancelAsync();

        await StopConfirmPipelineAsync();

        _writeGate.Dispose();
        await _transport.CompleteAsync();
    }

    private async Task StopConfirmPipelineAsync()
    {
        // Confirm loop: stop admitting, unblock a pump parked in EnqueueConfirm, then
        // let the loop observe cancellation before the transport goes away.
        if (_confirmCts is { } confirmCts)
        {
            await confirmCts.CancelAsync();
        }

        _confirmQueue?.Writer.TryComplete();
        ReleaseConfirmSlots();
        await ObserveConfirmLoopAsync();
        _confirmSlots?.Dispose();
        _confirmCts?.Dispose();
    }

    private void ReleaseConfirmSlots()
    {
        try
        {
            _confirmSlots?.Release(int.MaxValue / 2);
        }
        catch (Exception ex) when (ex is SemaphoreFullException or ObjectDisposedException)
        {
            // Already released or torn down: nothing left to unblock.
        }
    }

    private async Task ObserveConfirmLoopAsync()
    {
        if (_confirmLoop is { } loop)
        {
            try
            {
                await loop;
            }
            catch
            {
                // The loop guards its own cancellation; observe it only.
            }
        }
    }

    // ---------- handshake ----------

    /// <summary>Validates the protocol header and sends connection.start. Returns false
    /// when the transport closed or the header mismatched (after the version reply).</summary>
    private async Task<bool> RunHandshakeAsync(CancellationToken ct)
    {
        const int headerLength = 8;
        while (true)
        {
            var read = await _transport.Reader.ReadAsync(ct);
            var buffer = read.Buffer;
            if (buffer.Length < headerLength)
            {
                if (read.IsCompleted)
                {
                    return false; // peer vanished without a full header
                }

                _transport.Reader.AdvanceTo(buffer.Start, buffer.End);
                continue;
            }

            Span<byte> header = stackalloc byte[headerLength];
            buffer.Slice(0, headerLength).CopyTo(header);
            var matches = header.SequenceEqual(ProtocolHeaderBytes);
            _transport.Reader.AdvanceTo(matches ? buffer.Slice(0, headerLength).End : buffer.End);
            if (!matches)
            {
                // RabbitMQ-style mismatch reply: the protocol header this server speaks.
                // The bytes stay readable on the pair before the transport completes.
                await WriteAsync(ProtocolHeaderBytes, ct);
                return false;
            }

            break;
        }

        await SendMethodAsync(Method(method =>
        {
            method.Set("version-major", (byte)0);
            method.Set("version-minor", (byte)9);
            method.Set("server-properties", ServerProperties());
            method.Set("mechanisms", Encoding.UTF8.GetBytes("PLAIN"));
            // The pinned codegen fixture declares locales longstr, and longstr is a
            // byte[] in the codec, so the "en_US" string goes out as its bytes.
            method.Set("locales", Encoding.UTF8.GetBytes("en_US"));
        }, "connection.start"), ct);
        return true;
    }

    private FieldTable ServerProperties() => new(
    [
        new("product", FieldValue.From("RedisMQ")),
        new("version", FieldValue.From(ProductVersion)),
        new("platform", FieldValue.From($".NET {Environment.Version}")),
        new("capabilities", FieldValue.From(new FieldTable(
        [
            // The truth about the M0 dialect surface.
            new("authentication_failure_close", FieldValue.From(true)),
            new("exchange_exchange_bindings", FieldValue.From(true)),
            new("basic.nack", FieldValue.From(true)),
            new("publisher_confirms", FieldValue.From(true)),
        ]))),
    ]);

    // ---------- frame pump ----------

    /// <summary>The read/pump loop: decode frames, dispatch, restart the watchdog.
    /// Returns when the transport ends, the watchdog kills, or the FSM asked to stop.</summary>
    private async Task RunFrameLoopAsync(CancellationToken ct)
    {
        while (true)
        {
            // Timeout closes run on the pump between reads: every channel state
            // transition stays single-threaded with the frame dispatch.
            await ProcessTimedOutChannelsAsync(ct);

            var read = await _transport.Reader.ReadAsync(ct);
            if (read.IsCanceled)
            {
                if (read.IsCompleted)
                {
                    return;
                }

                continue; // woken by the timeout monitor; data already buffered stays in the pipe
            }

            var buffer = read.Buffer;
            if (buffer.IsEmpty && read.IsCompleted)
            {
                return; // peer half-closed: drain done, clean end
            }

            var frames = new List<AmqpFrame>();
            FrameDecoder.ReadFrames(ref buffer, frames, _frameMax); // hard errors throw up to RunAsync
            _transport.Reader.AdvanceTo(buffer.Start, buffer.End);

            foreach (var frame in frames)
            {
                _watchdog?.OnFrameReceived(); // any inbound frame resets the watchdog
                if (!await HandleFrameAsync(frame, ct))
                {
                    return;
                }
            }

            if (read.IsCompleted)
            {
                return; // EOF after processing everything buffered
            }
        }
    }

    /// <summary>Dispatches one decoded frame. Returns false to end the connection run.</summary>
    private async Task<bool> HandleFrameAsync(AmqpFrame frame, CancellationToken ct)
    {
        switch (frame.Type)
        {
            case AmqpFrame.FrameHeartbeat:
                // Channel 0 heartbeats are bookkeeping everywhere. A heartbeat on a
                // non-zero channel is an unexpected_frame with the reader's own
                // wording, in any state (rabbit_reader has no clause that accepts one).
                return frame.Channel == 0
                       || await CloseConnectionAsync(
                                            AmqpConstants.UnexpectedFrame,
                                            UnexpectedFrameText(frame.Type, frame.Payload.Span),
                                            0,
                                            0,
                                            ct);
            case AmqpFrame.FrameMethod:
                return await HandleMethodFrameAsync(frame, ct);
            case AmqpFrame.FrameHeader:
            case AmqpFrame.FrameBody:
                return await HandleContentFrameAsync(frame, ct);
            default:
                // Unreachable: FrameDecoder rejects unknown frame types earlier.
                return false;
        }
    }

    /// <summary>The reader-wording unexpected-frame text for a pre-serving or
    /// stray frame: "type {N}, {all|first 16} octets = {~tp binary}".</summary>
    private static string UnexpectedFrameText(byte frameType, ReadOnlySpan<byte> payload)
    {
        if (payload.Length == 0)
        {
            return $"UNEXPECTED_FRAME - type {frameType}, all octets = <<>>";
        }

        var shown = Math.Min(payload.Length, 16);
        var snippet = new StringBuilder(shown * 6 + 4);
        snippet.Append("<<");
        for (var index = 0; index < shown; index++)
        {
            if (index > 0)
            {
                snippet.Append(',');
            }

            snippet.Append(payload[index]);
        }

        snippet.Append(">>");
        var phrase = payload.Length <= 16 ? "all octets" : "first 16 octets";
        return $"UNEXPECTED_FRAME - type {frameType}, {phrase} = {snippet}";
    }

    /// <summary>Content frames: before the connection serves, any content frame is
    /// unexpected-frame with the reader's wording; content on the connection channel
    /// stays the accepted-and-ignored M0 ruling; a content frame on a channel number
    /// with no context (never opened, or retired) closes the CONNECTION hard — no
    /// context is born for stray content; every other non-zero channel runs its own
    /// assembler via <see cref="ChannelContext.OnContent"/> — a stray content frame
    /// or wrong-phase sequence dies with the assembler's wording, a soft
    /// unexpected-frame channel close (see the Task 6 report's D1 divergence note),
    /// and mourning channels discard their traffic.</summary>
    private async Task<bool> HandleContentFrameAsync(AmqpFrame frame, CancellationToken ct)
    {
        if (_state != ConnectionState.Serving)
        {
            return await CloseConnectionAsync(
                AmqpConstants.UnexpectedFrame,
                UnexpectedFrameText(frame.Type, frame.Payload.Span),
                0, 0, ct);
        }

        if (frame.Channel == 0)
        {
            // Content on the connection channel stays the accepted-and-ignored M0
            // soft path (a ruling from the earlier tasks' FSM review).
            return true;
        }

        var known = _channels.TryGetValue(frame.Channel, out var found) ? found : null;
        if (known is not null && known.IsMourning)
        {
            return true; // the mourning catch-all discards content with no reply
        }

        if (known is null)
        {
            // A channel number with no context — never opened, or retired after a
            // completed channel lifecycle — gets NO context born for a stray content
            // frame: the connection itself closes hard, the Task 4/5 wire truth this
            // edge always carried (the assembler's no-assembly wording, pending
            // method ids none: 0,0). The run-aware partition pinned in the Task 6
            // fix report: only an OPEN RUNNING channel strays channel-level (D1).
            return await CloseConnectionAsync(
                AmqpConstants.UnexpectedFrame,
                "UNEXPECTED_FRAME - expected method frame, got non method frame instead",
                0, 0, ct);
        }

        // The context exists: the assembler is owned entirely by the channel —
        // running-idle stray content and mid-assembly intrusions go out as the
        // channel-level soft 505s pinned for Task 6 (see the Task 6 report's D1).
        return await DispatchChannelOutcomeAsync(frame.Channel, known, known.OnContent(frame), ct);
    }

    // ---------- connection-class method dispatch ----------

    private async Task<bool> HandleMethodFrameAsync(AmqpFrame frame, CancellationToken ct)
    {
        var payload = new ByteReader(frame.Payload.Span);
        var classId = payload.ReadUShort();
        var methodId = payload.ReadUShort();

        if (frame.Channel != 0)
        {
            return await HandleChannelMethodFrameAsync(frame, classId, methodId, ct);
        }

        var schema = MethodRegistry.Schema(classId, methodId);
        if (schema is null)
        {
            return await CloseUnknownMethodAsync(classId, methodId, ct);
        }

        var method = TryReadMethod(ref payload, schema, out var decodeError);
        if (method is null)
        {
            return await CloseConnectionAsync(
                AmqpConstants.SyntaxError, decodeError, classId, methodId, ct);
        }

        // Full-dispatch classification first, so a dialect method outside the M0
        // connection set is refused regardless of the current FSM stage.
        if (classId != 10 || !IsConnectionClassMethod(methodId))
        {
            return await CloseConnectionAsync(
                AmqpConstants.NotImplemented,
                $"NOT_IMPLEMENTED - {schema.Name} ({classId},{methodId}) is not part of the M0 connection method set",
                classId, methodId, ct);
        }

        // classId is 10 from here on (the classifier above rejects the rest).
        return await DispatchConnectionMethodAsync(methodId, method, schema, ct);
    }

    private async Task<bool> HandleChannelMethodFrameAsync(
        AmqpFrame frame,
        ushort classId,
        ushort methodId,
        CancellationToken ct)
    {
        if (_state != ConnectionState.Serving)
        {
            // rabbit_reader's catch-all: before the connection serves, any frame
            // on a non-zero channel is unexpected_frame with the reader's wording.
            return await CloseConnectionAsync(
                AmqpConstants.UnexpectedFrame,
                UnexpectedFrameText(frame.Type, frame.Payload.Span),
                0, 0, ct);
        }

        var channelSchema = MethodRegistry.Schema(classId, methodId);
        if (channelSchema is null)
        {
            return await CloseUnknownMethodAsync(classId, methodId, ct);
        }

        var payload = new ByteReader(frame.Payload.Span);
        _ = payload.ReadUShort();
        _ = payload.ReadUShort();
        var channelMethod = TryReadMethod(ref payload, channelSchema, out var decodeError);
        if (channelMethod is null)
        {
            return await CloseConnectionAsync(
                AmqpConstants.SyntaxError, decodeError, classId, methodId, ct);
        }

        return await DispatchChannelMethodAsync(frame.Channel, channelMethod, ct);
    }

    private Task<bool> CloseUnknownMethodAsync(ushort classId, ushort methodId, CancellationToken ct) =>
        CloseConnectionAsync(
            AmqpConstants.SyntaxError,
            $"SYNTAX_ERROR - ({classId},{methodId}) is not a method of the AMQP 0-9-1 dialect",
            classId, methodId, ct);

    private static AmqpMethod? TryReadMethod(
        ref ByteReader payload,
        MethodSchema schema,
        out string decodeError)
    {
        try
        {
            decodeError = string.Empty;
            return MethodCodec.ReadMethod(ref payload, schema);
        }
        catch (AmqpDecodeException ex)
        {
            decodeError = $"SYNTAX_ERROR - malformed method payload for {schema.Name}: {ex.Message}";
            return null;
        }
    }

    private Task<bool> DispatchConnectionMethodAsync(
        ushort methodId,
        AmqpMethod method,
        MethodSchema schema,
        CancellationToken ct) =>
        _state switch
        {
            ConnectionState.AwaitStartOk => DispatchStartOkMethodAsync(methodId, method, schema, ct),
            ConnectionState.AwaitTuneOk => DispatchTuneOkMethodAsync(methodId, method, schema, ct),
            ConnectionState.AwaitOpen => DispatchOpenMethodAsync(methodId, method, schema, ct),
            ConnectionState.Serving => DispatchServingMethodAsync(methodId, method, schema, ct),
            // ClosingByServer: we already asked for the close; anything else ends
            // the connection without further replies.
            _ => Task.FromResult(false),
        };

    private Task<bool> DispatchStartOkMethodAsync(
        ushort methodId,
        AmqpMethod method,
        MethodSchema schema,
        CancellationToken ct) =>
        methodId switch
        {
            11 => OnStartOkAsync(method, ct), // connection.start-ok
            50 => OnClientCloseAsync(ct), // connection.close (10, 50)
            _ => UnexpectedMethodAsync(schema, ct),
        };

    private Task<bool> DispatchTuneOkMethodAsync(
        ushort methodId,
        AmqpMethod method,
        MethodSchema schema,
        CancellationToken ct) =>
        methodId switch
        {
            31 => OnTuneOkAsync(method, schema, ct), // connection.tune-ok
            50 => OnClientCloseAsync(ct),
            _ => UnexpectedMethodAsync(schema, ct),
        };

    private Task<bool> DispatchOpenMethodAsync(
        ushort methodId,
        AmqpMethod method,
        MethodSchema schema,
        CancellationToken ct) =>
        methodId switch
        {
            40 => OnOpenAsync(method, ct), // connection.open
            50 => OnClientCloseAsync(ct),
            _ => UnexpectedMethodAsync(schema, ct),
        };

    private Task<bool> DispatchServingMethodAsync(
        ushort methodId,
        AmqpMethod method,
        MethodSchema schema,
        CancellationToken ct) =>
        methodId switch
        {
            50 => OnClientCloseAsync(ct), // connection.close
            60 => Task.FromResult(true), // connection.blocked (10, 60): ledger-ruled no-op in M0
            61 => Task.FromResult(true), // connection.unblocked (10, 61): no-op
            _ => UnexpectedMethodAsync(schema, ct),
        };

    private static bool IsConnectionClassMethod(ushort methodId) => methodId is
        11 or // start-ok (10, 11)
        31 or // tune-ok (10, 31)
        40 or // open (10, 40)
        50 or // close (10, 50)
        51 or // close-ok (10, 51)
        60 or // blocked (10, 60)
        61;   // unblocked (10, 61)

    private Task<bool> UnexpectedMethodAsync(MethodSchema schema, CancellationToken ct) =>
        CloseConnectionAsync(
            AmqpConstants.UnexpectedFrame,
            $"UNEXPECTED_FRAME - {schema.Name} is not expected in state {_state}",
            schema.ClassId, schema.MethodId, ct);

    // ---------- channel-class method dispatch (Task 5) ----------

    /// <summary>Runs one Serving-state method through the channel's FSM. The syntax /
    /// codec checks were already applied by the caller; the per-channel semantics live
    /// entirely in <see cref="ChannelContext"/>.</summary>
    private async Task<bool> DispatchChannelMethodAsync(
        ushort channel,
        AmqpMethod method,
        CancellationToken ct)
    {
        // Channel-max enforcement (RabbitMQ's create_channel/2 rule): it limits the
        // number of simultaneously open channels, not the channel-number value. A
        // channel that has not opened yet counts as a fresh open; the refusal is the
        // same soft not-allowed close RabbitMQ sends, on the offending channel.
        if (method.ClassId == 20 && method.MethodId == 10 && _channelMax != 0)
        {
            var freshOpen = !_channels.TryGetValue(channel, out var existing) ||
                            existing.IsStarting;
            if (freshOpen)
            {
                var openCount = _channels.Values.Count(context => context.IsOpen);
                if (openCount >= _channelMax)
                {
                    var refused = GetOrCreateChannel(channel);
                    refused.Mourn();
                    return await SendChannelCloseAsync(
                        channel,
                        AmqpConstants.NotAllowed,
                        $"NOT_ALLOWED - number of channels opened ({openCount}) has reached the negotiated channel_max ({_channelMax})",
                        20, 10,
                        ct);
                }
            }
        }

        var context = GetOrCreateChannel(channel);
        return await DispatchChannelOutcomeAsync(channel, context, context.OnMethod(method), ct);
    }

    /// <summary>Carries one channel decision (from a method or a content frame) to the
    /// wire: replies and silences keep the pump alive, soft errors close AND mourn the
    /// channel, hard errors drop the number and close the connection, and a mandatory
    /// unroutable leaves the channel alive after writing the basic.return with its
    /// content back out (rabbit_channel's basic_return/5, re-chunked per frame-max
    /// exactly like the writer sends any other content).</summary>
    private async Task<bool> DispatchChannelOutcomeAsync(
        ushort channel,
        ChannelContext context,
        ChannelOutcome outcome,
        CancellationToken ct)
    {
        switch (outcome)
        {
            case ChannelOutcomeReply reply:
                return await HandleChannelReplyOutcomeAsync(context, channel, reply, ct);

            case ChannelOutcomeSilent silent:
                return await HandleChannelSilentOutcomeAsync(context, channel, silent);

            case ChannelOutcomeChain drain:
                // Consumer-path writes were scheduled on the channel's chain; the
                // connection runs the drain inline (the pump lifecycle continues
                // after dispatch — the chain keeps every write in schedule order).
                await context.RunWriterChainAsync(ct);
                return true;

            case ChannelOutcomeSoftError soft:
                return await HandleChannelSoftErrorOutcomeAsync(channel, context, soft, ct);

            case ChannelOutcomeHardError hard:
                return await HandleChannelHardErrorOutcomeAsync(channel, context, hard, ct);

            case ChannelOutcomeBasicReturn returned:
                await WriteReturnToWireAsync(channel, returned, ct);
                return true;

            default:
                // Unreachable: every concrete ChannelOutcome shape is handled above.
                return false;
        }
    }

    private async Task<bool> HandleChannelReplyOutcomeAsync(
        ChannelContext context,
        ushort channel,
        ChannelOutcomeReply reply,
        CancellationToken ct)
    {
        await SendMethodAsync(reply.Reply, channel, ct);
        if (reply.RetireAfter)
        {
            await RetireChannelAsync(context, channel, "client"); // close-ok retire with the consumer sweep
        }

        return true;
    }

    private async Task<bool> HandleChannelSilentOutcomeAsync(
        ChannelContext context,
        ushort channel,
        ChannelOutcomeSilent silent)
    {
        if (silent.RetireChannel)
        {
            await RetireChannelAsync(context, channel, "server"); // channel.close_ok performs channel_cleanup
        }

        return true;
    }

    private async Task<bool> HandleChannelSoftErrorOutcomeAsync(
        ushort channel,
        ChannelContext context,
        ChannelOutcomeSoftError soft,
        CancellationToken ct)
    {
        context.Mourn(); // the channel.close went out on this channel
        context.TearDownActiveConsumers(); // consumers die and requeue with the close
        return await SendChannelCloseAsync(channel, soft.Code, soft.Text, soft.ClassId, soft.MethodId, ct);
    }

    private async Task<bool> HandleChannelHardErrorOutcomeAsync(
        ushort channel,
        ChannelContext context,
        ChannelOutcomeHardError hard,
        CancellationToken ct)
    {
        context.TearDownActiveConsumers();
        context.MarkClosed("server");
        _channels.TryRemove(channel, out _);
        return await CloseConnectionAsync(hard.Code, hard.Text, hard.ClassId, hard.MethodId, ct);
    }

    /// <summary>Retires a channel number after its close-ok (or a silent
    /// retire-on-completion): the consumer sweep runs first, then the number frees.</summary>
    private Task RetireChannelAsync(ChannelContext context, ushort channel, string reason)
    {
        context.MarkClosed(reason);
        context.TearDownActiveConsumers();
        _channels.TryRemove(channel, out _);
        return Task.CompletedTask;
    }

    /// <summary>Returns the channel's FSM, lazily creating the fresh Starting-state
    /// context a never-opened channel number implies (so a stray method on one meets
    /// the "expected 'channel.open'" guard).</summary>
    private ChannelContext GetOrCreateChannel(ushort channel)
    {
        if (_channels.TryGetValue(channel, out var existing))
        {
            return existing;
        }

        // The connection is the channel's delivery host: every consumer-path write
        // (obligated by the queue pumps) funnels through this instance's gated writers.
        var fresh = new ChannelContext(
            channel, _vhost, Routes, this, _connectionId, _principal, _diagnostics, _runtime,
            _options.MaxMessageSize);
        _channels[channel] = fresh;
        return fresh;
    }

    // ---------- the ordered confirm pipeline (M4 Task 6) ----------

    /// <summary>Starts the connection's single confirm loop when it enters Serving.
    /// The bounded queue hands entries over in publish order; the slot gate makes a
    /// full pipeline block <see cref="EnqueueConfirm"/> (pump backpressure) until an
    /// earlier entry's outcome has been flushed.</summary>
    private void StartConfirmLoop()
    {
        if (_confirmQueue is not null)
        {
            return;
        }

        var capacity = Math.Max(1, _options.ConfirmQueueCapacity);
        _confirmCts = CancellationTokenSource.CreateLinkedTokenSource(_stopCts.Token);
        _confirmSlots = new SemaphoreSlim(capacity, int.MaxValue);
        _confirmQueue = Channel.CreateBounded<PendingConfirm>(new BoundedChannelOptions(capacity)
        {
            SingleReader = true,
            SingleWriter = false,
            FullMode = BoundedChannelFullMode.Wait,
        });
        _confirmLoop = RunConfirmLoopAsync(_confirmQueue.Reader, _confirmCts.Token);
    }

    /// <summary>Hands one publish outcome to the confirm loop. The deliberate blocking
    /// wait is the backpressure contract: when every slot is held the frame pump stops
    /// reading, so Redis receives no new publishes and no confirm is invented. Any entry
    /// the pipeline cannot admit has its <c>amqp.publish</c> span stopped as dropped, so
    /// no span outlives its connection.</summary>
    void IChannelDeliveryHost.EnqueueConfirm(PendingConfirm confirm)
    {
        ArgumentNullException.ThrowIfNull(confirm);

        var slots = _confirmSlots;
        var queue = _confirmQueue;
        if (slots is null || queue is null)
        {
            BrokerDiagnostics.StopActivity(confirm.Activity, "dropped");
            return;
        }

        try
        {
            slots.Wait(_runToken);
        }
        catch (OperationCanceledException)
        {
            BrokerDiagnostics.StopActivity(confirm.Activity, "dropped");
            return; // connection ending: no outcome can be observed
        }

        if (!queue.Writer.TryWrite(confirm))
        {
            slots.Release(); // loop gone (shutdown): do not leak the permit
            BrokerDiagnostics.StopActivity(confirm.Activity, "dropped");
        }
    }

    /// <summary>The confirm loop's per-entry result: the wire outcome it wrote, or
    /// <see cref="Dropped"/> when the channel had already retired (no metric, span
    /// stopped as dropped).</summary>
    private enum ConfirmOutcome
    {
        Ack,
        Nack,
        Timeout,
        Dropped,
    }

    private async Task RunConfirmLoopAsync(ChannelReader<PendingConfirm> reader, CancellationToken ct)
    {
        try
        {
            while (await reader.WaitToReadAsync(ct))
            {
                while (reader.TryRead(out var confirm))
                {
                    await ProcessConfirmEntryAsync(confirm, ct);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Connection teardown: pending outcomes are intentionally discarded.
        }
        finally
        {
            // Drain whatever was admitted but never processed: every owned span must be
            // stopped exactly once, even when the connection ends with work queued.
            DrainConfirmQueue(reader);
        }
    }

    private async Task ProcessConfirmEntryAsync(PendingConfirm confirm, CancellationToken ct)
    {
        var outcome = "dropped";
        try
        {
            var result = await ProcessConfirmAsync(confirm, ct);
            outcome = ConfirmOutcomeName(result);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch
        {
            // A dead transport/pump must never strand the stream's slots.
        }
        finally
        {
            BrokerDiagnostics.StopActivity(
                confirm.Activity,
                outcome,
                error: outcome is "nack" or "timeout");
            _confirmSlots?.Release();
        }
    }

    private static string ConfirmOutcomeName(ConfirmOutcome outcome) => outcome switch
    {
        ConfirmOutcome.Ack => "ack",
        ConfirmOutcome.Nack => "nack",
        ConfirmOutcome.Timeout => "timeout",
        _ => "dropped",
    };

    private void DrainConfirmQueue(ChannelReader<PendingConfirm> reader)
    {
        while (reader.TryRead(out var leftover))
        {
            BrokerDiagnostics.StopActivity(leftover.Activity, "dropped");
            _confirmSlots?.Release();
        }
    }

    /// <summary>Waits for every receipt in the entry, then writes the outcome in publish
    /// order: the mandatory return first, then basic.ack (all durable/empty) or
    /// basic.nack (any refusal, fault or timeout). Timeout is not cancellation: a
    /// timed-out XADD may still land, which is documented at-least-once behavior.
    /// Metrics/span tags are emitted only for a live channel; a retired one is dropped
    /// without inventing an outcome.</summary>
    private async Task<ConfirmOutcome> ProcessConfirmAsync(PendingConfirm confirm, CancellationToken ct)
    {
        var (ack, timedOut) = await AwaitConfirmReceiptsAsync(confirm, ct);

        // Liveness: channels are retired and re-created under the same number, so the
        // entry is only valid for the same live context it was created on.
        if (!IsConfirmChannelLive(confirm))
        {
            return ConfirmOutcome.Dropped;
        }

        var outcome = timedOut
            ? ConfirmOutcome.Timeout
            : ack ? ConfirmOutcome.Ack : ConfirmOutcome.Nack;
        RecordConfirmOutcome(confirm, outcome);

        if (confirm.ReturnFirst is { } returned)
        {
            confirm.Channel.ScheduleConfirmReturn(returned);
        }

        confirm.Channel.ScheduleConfirmResult(confirm.Sequence, ack);
        await confirm.Channel.FlushWriterChainAsync(ct);
        return outcome;
    }

    private async Task<(bool Ack, bool TimedOut)> AwaitConfirmReceiptsAsync(
        PendingConfirm confirm,
        CancellationToken ct)
    {
        try
        {
            if (confirm.Receipts.Count == 0)
            {
                return (true, false); // nothing to persist (unroutable): it is handled by turn order
            }

            var pending = new Task<bool>[confirm.Receipts.Count];
            for (var index = 0; index < pending.Length; index++)
            {
                pending[index] = confirm.Receipts[index].Durable.AsTask();
            }

            var results = await Task.WhenAll(pending).WaitAsync(_options.ConfirmTimeout, ct);
            return (Array.TrueForAll(results, static durable => durable), false);
        }
        catch (TimeoutException)
        {
            return (false, true);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw; // teardown: discard rather than answer
        }
        catch
        {
            return (false, false); // faulted receipt: never a false ack
        }
    }

    private bool IsConfirmChannelLive(PendingConfirm confirm) =>
        _channels.TryGetValue(confirm.ChannelNumber, out var current)
        && ReferenceEquals(current, confirm.Channel)
        && current.IsOpen;

    private void RecordConfirmOutcome(PendingConfirm confirm, ConfirmOutcome outcome)
    {
        var outcomeName = ConfirmMetricOutcomeName(outcome);

        _diagnostics.Count(
            _diagnostics.Confirms,
            new TagList { { "outcome", outcomeName } });
        MeasureConfirmDuration(confirm, outcomeName);
        WriteConfirmFailureLog(confirm, outcome);
    }

    private static string ConfirmMetricOutcomeName(ConfirmOutcome outcome) => outcome switch
    {
        ConfirmOutcome.Ack => "ack",
        ConfirmOutcome.Timeout => "timeout",
        _ => "nack",
    };

    private void MeasureConfirmDuration(PendingConfirm confirm, string outcomeName)
    {
        if (confirm.StartedTimestamp != 0)
        {
            _diagnostics.Measure(
                _diagnostics.ConfirmDuration,
                Stopwatch.GetElapsedTime(confirm.StartedTimestamp).TotalSeconds,
                new TagList { { "outcome", outcomeName } });
        }
    }

    private void WriteConfirmFailureLog(PendingConfirm confirm, ConfirmOutcome outcome)
    {
        if (!IsConfirmFailure(outcome)
            || !_diagnostics.IsLogEnabled(BrokerLogLevel.Warning))
        {
            return;
        }

        var timedOut = outcome == ConfirmOutcome.Timeout;
        _diagnostics.WriteLog(
            BrokerLogLevel.Warning,
            timedOut ? BrokerLogEvent.ConfirmTimeout : BrokerLogEvent.ConfirmNack,
            timedOut ? "publish confirm timed out" : "publish confirm refused",
            data:
            [
                new KeyValuePair<string, object?>("sequence", confirm.Sequence),
                new KeyValuePair<string, object?>("channel", confirm.ChannelNumber),
            ]);
    }

    private static bool IsConfirmFailure(ConfirmOutcome outcome) =>
        outcome is ConfirmOutcome.Nack or ConfirmOutcome.Timeout;

    /// <summary>Sends the server's channel.close for a soft error; the channel stays
    /// mourning until close-ok arrives (discarding traffic in between).</summary>
    private async Task<bool> SendChannelCloseAsync(
        ushort channel,
        ushort replyCode,
        string replyText,
        ushort classId,
        ushort methodId,
        CancellationToken ct)
    {
        await SendMethodAsync(Method(close =>
        {
            close.Set("reply-code", (short)replyCode);
            close.Set("reply-text", replyText);
            close.Set("class-id", (short)classId);
            close.Set("method-id", (short)methodId);
        }, "channel.close"), channel, ct);
        return true; // the connection lives on; the channel mourns
    }

    // ---------- handshake steps ----------

    private async Task<bool> OnStartOkAsync(AmqpMethod method, CancellationToken ct)
    {
        var mechanism = (string)(method.Get("mechanism") ?? string.Empty);
        var response = Cast<byte[]>(method.Get("response"), "response", "connection.start-ok");

        // PLAIN only. A non-PLAIN mechanism or a non-three-part PLAIN response is
        // "malformed"; a name no configured user has is "unknown_user"; a known name
        // that fails verification is "bad_credentials".
        var (user, failure) = ResolvePlainCredentials(mechanism, response);

        if (user is null)
        {
            RecordAuthenticationFailure(failure);
            // RabbitMQ's exact wire wording for a refused PLAIN login. The message never
            // carries the username, password or mechanism input.
            return await CloseConnectionAsync(
                AmqpConstants.AccessRefused,
                "ACCESS_REFUSED - Login was refused using authentication mechanism PLAIN. For details see the broker logfile.",
                10, 11, ct,
                reason: "auth_refused");
        }

        _principal = new BrokerPrincipal(user.Name, user.Permissions ?? []);

        await SendMethodAsync(Method(tune =>
        {
            tune.Set("channel-max", (short)_options.ChannelMax);
            tune.Set("frame-max", (int)_options.FrameMax);
            tune.Set("heartbeat", (short)_options.Heartbeat);
        }, "connection.tune"), ct);
        _state = ConnectionState.AwaitTuneOk;
        return true;
    }

    private (BrokerUser? User, string? Failure) ResolvePlainCredentials(string mechanism, byte[] response)
    {
        if (!string.Equals(mechanism, "PLAIN", StringComparison.Ordinal))
        {
            return (null, "malformed");
        }

        if (ParsePlainResponse(response) is not { } presented)
        {
            return (null, "malformed");
        }

        var named = FindUserNamed(presented.Username);
        if (named is null)
        {
            return (null, "unknown_user");
        }

        if (!BrokerPassword.Verify(presented.Password, named))
        {
            return (null, "bad_credentials");
        }

        return (named, null);
    }

    private void RecordAuthenticationFailure(string? failure)
    {
        _diagnostics.Count(
            _diagnostics.AuthFailures,
            new TagList { { "reason", failure } });
        if (_diagnostics.IsLogEnabled(BrokerLogLevel.Warning))
        {
            _diagnostics.WriteLog(
                BrokerLogLevel.Warning,
                BrokerLogEvent.AuthenticationFailed,
                "authentication failed",
                data: [new KeyValuePair<string, object?>("reason", failure)]);
        }
    }

    private static (string Username, string Password)? ParsePlainResponse(byte[] response)
    {
        // PLAIN: authzid NUL authcid NUL password; the authzid is unused but must be
        // present for a well-formed response (three NUL-separated parts).
        var parts = Encoding.UTF8.GetString(response).Split('\0');
        return parts.Length != 3 ? null : (parts[1], parts[2]);
    }

    private BrokerUser? FindUserNamed(string username) => _accounts.FindUser(username);

    private async Task<bool> OnTuneOkAsync(AmqpMethod method, MethodSchema schema, CancellationToken ct)
    {
        var channelMax = Unbox<short>(method, schema, "channel-max");
        var frameMax = Unbox<int>(method, schema, "frame-max");
        var heartbeat = Unbox<short>(method, schema, "heartbeat");
        if (!await EnsureTuneOkNonNegativeAsync(channelMax, frameMax, heartbeat, schema, ct))
        {
            return false;
        }

        if (!await EnsureFrameMaxAllowedAsync(frameMax, schema, ct))
        {
            return false;
        }

        // Frame-max: adopt min(offer, client), with 0 keeping the offer. A TuneOk
        // below the 4096 frame-min-size is refused outright — RabbitMQ's
        // rabbit_reader.erl semantics (protocol-error not_allowed). It is never
        // clamped UP: a clamp would push the negotiated max above the client's own
        // declared cap (a buffer-overflow hazard for a conforming client), the
        // post-review ruling that replaced the brief's floor-clamp (Task 4 report).
        _frameMax = NegotiateFrameMax(frameMax);

        // Heartbeat: the TuneOk value is the negotiated one, verbatim (the RabbitMQ
        // server adopts the client's TuneOk heartbeat without re-sending Tune). 0
        // disables heartbeats, and no watchdog is started at all.
        ApplyTuneOkHeartbeat(heartbeat);

        var negotiatedChannelMax = (ushort)channelMax;
        if (!await EnsureChannelMaxAllowedAsync(negotiatedChannelMax, schema, ct))
        {
            return false;
        }

        // Channel-max: RabbitMQ's validate_negotiated_integer_value rule - a finite
        // server offer refuses both a client 0 ("no limit") and any client value above
        // the offer. A client value at or below the offer is adopted verbatim, so the
        // connection enforces exactly the limit the client asked for.
        _channelMax = NegotiateChannelMax(negotiatedChannelMax);

        _state = ConnectionState.AwaitOpen;
        return true;
    }

    private Task<bool> EnsureTuneOkNonNegativeAsync(
        short channelMax,
        int frameMax,
        short heartbeat,
        MethodSchema schema,
        CancellationToken ct)
    {
        if (channelMax < 0 || frameMax < 0 || heartbeat < 0)
        {
            return CloseConnectionAsync(
                AmqpConstants.SyntaxError,
                $"SYNTAX_ERROR - {schema.Name} values must be non-negative",
                schema.ClassId, schema.MethodId, ct);
        }

        return Task.FromResult(true);
    }

    private Task<bool> EnsureFrameMaxAllowedAsync(int frameMax, MethodSchema schema, CancellationToken ct)
    {
        if (frameMax != 0 && frameMax < AmqpFrame.FrameMinSize)
        {
            return CloseConnectionAsync(
                AmqpConstants.NotAllowed,
                "NOT_ALLOWED - frame_max value specified in TuneOk < 4096",
                schema.ClassId, schema.MethodId, ct);
        }

        return Task.FromResult(true);
    }

    private uint NegotiateFrameMax(int frameMax) =>
        frameMax == 0
            ? _options.FrameMax
            : Math.Min(_options.FrameMax, (uint)frameMax);

    private void ApplyTuneOkHeartbeat(short heartbeat)
    {
        var heartbeatSeconds = (ushort)heartbeat;
        if (heartbeatSeconds > 0)
        {
            StartWatchdog(heartbeatSeconds);
        }
    }

    private Task<bool> EnsureChannelMaxAllowedAsync(
        ushort negotiatedChannelMax,
        MethodSchema schema,
        CancellationToken ct)
    {
        if (_options.ChannelMax != 0 &&
            (negotiatedChannelMax == 0 || negotiatedChannelMax > _options.ChannelMax))
        {
            var clientDetail = negotiatedChannelMax == 0 ? " (no limit)" : string.Empty;
            return CloseConnectionAsync(
                AmqpConstants.NotAllowed,
                $"NOT_ALLOWED - negotiated channel-max = {negotiatedChannelMax}{clientDetail} is higher than the maximum allowed value ({_options.ChannelMax})",
                schema.ClassId, schema.MethodId, ct);
        }

        return Task.FromResult(true);
    }

    private ushort NegotiateChannelMax(ushort negotiatedChannelMax) =>
        negotiatedChannelMax == 0 ? _options.ChannelMax : negotiatedChannelMax;

    private async Task<bool> OnOpenAsync(AmqpMethod method, CancellationToken ct)
    {
        var vhost = (string)(method.Get("virtual-host") ?? string.Empty);
        if (!_accounts.HasVhost(vhost))
        {
            RecordVhostRefusal(vhost, "unknown");
            return await CloseConnectionAsync(
                AmqpConstants.InvalidPath,
                $"INVALID_PATH - invalid virtual host '{vhost}'",
                10, 40, ct,
                reason: "vhost_refused");
        }

        // Default-deny: a vhost is openable only when the account has a permission
        // entry for it (a deny-all entry is still a listed, openable vhost).
        if (_principal is null || !_principal.IsKnownVhost(vhost))
        {
            RecordVhostRefusal(vhost, "denied");
            return await CloseConnectionAsync(
                AmqpConstants.AccessRefused,
                DescribeVhostDenial(vhost),
                10, 40, ct,
                reason: "vhost_refused");
        }

        await SendMethodAsync(Method(openOk =>
        {
            openOk.Set("known-hosts", "");
        }, "connection.open-ok"), 0, ct);
        _vhost = vhost; // channel dispatch binds declarations to the connection's vhost
        _state = ConnectionState.Serving;
        _handshakeCts.CancelAfter(Timeout.InfiniteTimeSpan); // authenticated: disarm the deadline
        _diagnostics.Count(_diagnostics.ConnectionsAuthenticated, new TagList());
        StartConfirmLoop(); // the one ordered confirm pipeline for this connection
        return true;
    }

    private void RecordVhostRefusal(string vhost, string reason)
    {
        _diagnostics.Count(
            _diagnostics.VhostRefusals,
            new TagList { { "reason", reason } });
        if (_diagnostics.IsLogEnabled(BrokerLogLevel.Warning))
        {
            _diagnostics.WriteLog(
                BrokerLogLevel.Warning,
                BrokerLogEvent.VhostAccessDenied,
                "virtual host refused",
                data: [new KeyValuePair<string, object?>("vhost", vhost)]);
        }
    }

    private string DescribeVhostDenial(string vhost) =>
        _principal is null
            ? $"ACCESS_REFUSED - access to vhost '{vhost}' refused"
            : $"ACCESS_REFUSED - access to vhost '{vhost}' refused for user '{_principal.Name}'";

    /// <summary>Client-initiated connection.close: reply close-ok and finish.</summary>
    private async Task<bool> OnClientCloseAsync(CancellationToken ct)
    {
        _closeReason = "client";
        await SendMethodAsync(Method(null, "connection.close-ok"), ct);
        return false;
    }

    // ---------- server-initiated close ----------

    /// <summary>Sends connection.close and ends the frame pump when the caller asked
    /// for a graceful path (the closing-wait then runs after the pump returns).</summary>
    private async Task<bool> CloseConnectionAsync(
        ushort replyCode,
        string replyText,
        ushort classId,
        ushort methodId,
        CancellationToken ct,
        string reason = "server")
    {
        _closeReason = reason;
        _state = ConnectionState.ClosingByServer;
        await SendMethodAsync(Method(close =>
        {
            close.Set("reply-code", (short)replyCode);
            close.Set("reply-text", replyText);
            close.Set("class-id", (short)classId);
            close.Set("method-id", (short)methodId);
        }, "connection.close"), ct);
        return false; // the frame pump ends; close-wait runs out of RunAsync
    }

    /// <summary>The closing tail used by hard-error paths (which blew out of the frame
    /// pump's exception surface, so the graceful pump path is unavailable): send
    /// connection.close, then wait for the client's close-ok or a dead transport.</summary>
    private async Task SendCloseReplyThenCompleteAsync(ushort replyCode, string replyText, CancellationToken ct)
    {
        try
        {
            await SendMethodAsync(Method(close =>
            {
                close.Set("reply-code", (short)replyCode);
                close.Set("reply-text", replyText);
                close.Set("class-id", (short)0);
                close.Set("method-id", (short)0);
            }, "connection.close"), ct);

            _state = ConnectionState.ClosingByServer;

            await WaitForCloseOkAsync(ct);
        }
        catch (OperationCanceledException)
        {
            // Stopped mid-reply: fall through to transport completion.
        }
        catch (Exception)
        {
            // The peer is going away mid-close; the transport completes anyway.
        }
    }

    /// <summary>Closing state: read the wire until connection.close-ok, EOF, or a
    /// broken frame ends it. Any other method completes the transport outright.</summary>
    private async Task WaitForCloseOkAsync(CancellationToken ct)
    {
        while (true)
        {
            var read = await _transport.Reader.ReadAsync(ct);
            var buffer = read.Buffer;
            if (buffer.IsEmpty && read.IsCompleted)
            {
                return; // peer gave up: fine, the close was delivered
            }

            var frames = TryReadCloseFrames(ref buffer);
            if (frames is null)
            {
                return; // garbage while closing: complete the transport
            }

            if (ShouldStopWaitingForCloseOk(frames))
            {
                return;
            }

            if (read.IsCompleted)
            {
                return;
            }
        }
    }

    private List<AmqpFrame>? TryReadCloseFrames(ref ReadOnlySequence<byte> buffer)
    {
        var frames = new List<AmqpFrame>();
        try
        {
            FrameDecoder.ReadFrames(ref buffer, frames, _frameMax);
            _transport.Reader.AdvanceTo(buffer.Start, buffer.End);
            return frames;
        }
        catch (AmqpProtocolException)
        {
            return null;
        }
    }

    private bool ShouldStopWaitingForCloseOk(List<AmqpFrame> frames)
    {
        foreach (var frame in frames)
        {
            _watchdog?.OnFrameReceived(); // any inbound frame resets the watchdog
            if (frame.Type == AmqpFrame.FrameHeartbeat)
            {
                continue; // ignored like anywhere else
            }

            if (frame.Type != AmqpFrame.FrameMethod || frame.Channel != 0)
            {
                return true; // only a channel-0 close-ok is meaningful now
            }

            var payload = new ByteReader(frame.Payload.Span);
            _ = payload.ReadUShort();
            _ = payload.ReadUShort();
            // close-ok acknowledges; anything else is already a lost cause here.
            return true;
        }

        return false;
    }

    // ---------- heartbeat watchdog ----------

    /// <summary>Arms the watchdog for the negotiated heartbeat: silence kill at twice
    /// the interval, checked by a timer at quarter-period granularity (bounded to sane
    /// min/max at the real-timer level, since the pure watchdog stays fake-clock-able).</summary>
    private void StartWatchdog(ushort negotiatedHeartbeatSeconds)
    {
        var interval = TimeSpan.FromSeconds(negotiatedHeartbeatSeconds);
        var watchdog = new HeartbeatWatchdog(interval, OnHeartbeatTimeout);
        _watchdog = watchdog;

        var period = TimeSpan.FromMilliseconds(Math.Clamp(interval.TotalMilliseconds / 4, 250, 5_000));
        _timer = new Timer(_ => watchdog.Check(), null, period, period);
    }

    private void OnHeartbeatTimeout(HeartbeatWatchdog watchdog)
    {
        if (_disposed)
        {
            return;
        }

        // The loop's exit strategy: cancels a pending ReadAsync without writing
        // anything (a peer stalling for 2x is a socket-level death in RabbitMQ too).
        _heartbeatCts.Cancel();
    }

    // ---------- consumer acknowledgement timeout ----------

    /// <summary>Arms the acknowledgement-timeout monitor. It runs on its own timer
    /// rather than the heartbeat's: a client may negotiate the heartbeat away with
    /// tune-ok 0, and the timeout applies regardless. Zero (or negative) disables it.</summary>
    private void StartConsumerTimeoutMonitor()
    {
        if (_options.ConsumerTimeout <= TimeSpan.Zero)
        {
            return;
        }

        var period = TimeSpan.FromMilliseconds(Math.Clamp(
            _options.ConsumerTimeout.TotalMilliseconds / 4, 50, 30_000));
        _consumerTimeoutTimer = new Timer(_ => CheckConsumerTimeouts(), null, period, period);
    }

    /// <summary>One monitor tick: probe each channel for an unacknowledged delivery
    /// that has aged past the timeout, hand it to the pump and wake a blocked read.
    /// The tick touches no channel state — the pump owns the close (and the lock-guarded
    /// claim before it). Reentrancy-guarded because the probe is off the pump.</summary>
    private void CheckConsumerTimeouts()
    {
        if (_disposed || Interlocked.Exchange(ref _consumerTimeoutTick, 1) == 1)
        {
            return;
        }

        try
        {
            var woke = false;
            foreach (var entry in _channels)
            {
                if (entry.Value.HasExpiredUnacked(_options.ConsumerTimeout))
                {
                    _timedOutChannels.Enqueue(entry.Value);
                    woke = true;
                }
            }

            if (woke)
            {
                _transport.Reader.CancelPendingRead();
            }
        }
        finally
        {
            Interlocked.Exchange(ref _consumerTimeoutTick, 0);
        }
    }

    /// <summary>Pump-side handler for claimed channels. The claim re-checks the ledger
    /// under <c>_deliveryLock</c> (an ack that got there first keeps the channel open);
    /// retirement and reopening happen on this same thread, so a claimed channel can
    /// never be stale by the time its 406 goes out. The connection keeps serving: only
    /// the offending channel dies, and the client's close-ok retires it as usual.</summary>
    private async Task ProcessTimedOutChannelsAsync(CancellationToken ct)
    {
        while (_timedOutChannels.TryDequeue(out var channel))
        {
            if (!channel.TryClaimConsumerTimeout(_options.ConsumerTimeout, out var age))
            {
                continue; // acked, already closing, or retired before the pump got here
            }

            if (!_channels.TryGetValue(channel.ChannelNumber, out var current)
                || !ReferenceEquals(current, channel))
            {
                continue;
            }

            channel.Mourn();
            channel.TearDownActiveConsumers();
            if (_diagnostics.IsLogEnabled(BrokerLogLevel.Warning))
            {
                _diagnostics.WriteLog(
                    BrokerLogLevel.Warning,
                    BrokerLogEvent.ChannelClosed,
                    "channel closed: delivery acknowledgement timed out",
                    data:
                    [
                        new KeyValuePair<string, object?>("channel", channel.ChannelNumber),
                        new KeyValuePair<string, object?>("age_ms", (long)age.TotalMilliseconds),
                    ]);
            }

            await SendChannelCloseAsync(
                channel.ChannelNumber,
                AmqpConstants.PreconditionFailed,
                $"PRECONDITION_FAILED - delivery acknowledgement on channel {channel.ChannelNumber} timed out. "
                + $"Timeout value used: {(long)_options.ConsumerTimeout.TotalMilliseconds} ms",
                0,
                0,
                ct);
        }
    }

    // ---------- helpers ----------

    private static T Cast<T>(object? value, string field, string method) => value is T typed
        ? typed
        : throw new AmqpDecodeException($"Field '{field}' of {method} did not arrive as {typeof(T).Name}");

    private static T Unbox<T>(AmqpMethod method, MethodSchema schema, string field) =>
        method.Get(field) is T value
            ? value
            : throw new AmqpDecodeException($"Field '{field}' of {schema.Name} did not arrive as {typeof(T).Name}");

    private static AmqpMethod Method(Action<AmqpMethod>? setFields, string name)
    {
        if (!MethodRegistry.TryGetByName(name, out var schema))
        {
            throw new AmqpEncodeException($"Registry is missing {name} (Task 3 guarantee)");
        }

        var method = new AmqpMethod(schema!);
        setFields?.Invoke(method);
        return method;
    }

    /// <summary>Encodes and writes one method frame on channel 0 and flushes.</summary>
    private ValueTask SendMethodAsync(AmqpMethod method, CancellationToken ct) =>
        SendMethodAsync(method, 0, ct);

    /// <summary>Encodes and writes one method frame on the given channel and flushes.</summary>
    private async ValueTask SendMethodAsync(AmqpMethod method, ushort channel, CancellationToken ct)
    {
        // MethodCodec writes class-id + method-id + arguments; FrameWriter rebuilds the
        // frame from those parts, so the id prefix is sliced off once here.
        var payloadWriter = new ByteWriter();
        MethodCodec.WriteMethod(ref payloadWriter, method);
        var payload = payloadWriter.ToArray();

        var frameWriter = new ByteWriter();
        FrameWriter.WriteMethod(ref frameWriter, channel, method.ClassId, method.MethodId, payload.AsSpan(4));
        await WriteAsync(frameWriter.ToArray(), ct);
    }

    /// <summary>Writes bytes to the transport, serializing behind the connection-wide
    /// write gate (queue-pump deliveries and the frame pump write concurrently on
    /// M0), absorbing the transport's own death so shutdown paths never crash on a
    /// vanished peer.</summary>
    private readonly SemaphoreSlim _writeGate = new(1, 1);

    private async ValueTask WriteAsync(byte[] bytes, CancellationToken ct)
    {
        await _writeGate.WaitAsync(ct);
        try
        {
            var writer = _transport.Writer;
            var span = writer.GetSpan(bytes.Length);
            bytes.CopyTo(span);
            writer.Advance(bytes.Length);
            await writer.FlushAsync(ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw; // signaled shutdown: propagate to the loop's cancellation handlers
        }
        catch (Exception ex) when (ex is IOException or ObjectDisposedException or InvalidOperationException)
        {
            // The peer is gone or the pipe was completed underneath us; the connection
            // is dead either way, and no further bytes need to get out.
        }
        finally
        {
            _writeGate.Release();
        }
    }

    // ---------- IChannelDeliveryHost: the queue pumps' write surface ----------

    ValueTask IChannelDeliveryHost.WriteMethodToWireAsync(ushort channel, AmqpMethod method, CancellationToken ct) =>
        SendMethodAsync(method, channel, ct);

    /// <summary>Header + body re-chunked per the negotiated frame-max, one gated write.</summary>
    async ValueTask IChannelDeliveryHost.WriteContentToWireAsync(
        ushort channel, ContentProperties properties, byte[] body, CancellationToken ct)
    {
        var frame = new ByteWriter();
        FrameWriter.WriteContentHeader(ref frame, channel, classId: 60, body.LongLength, properties);
        FrameWriter.WriteBody(ref frame, channel, body, _frameMax);
        await WriteAsync(frame.ToArray(), ct);
    }

    /// <summary>Method + header + body re-chunked per the negotiated frame-max, one
    /// gated write: a mandatory return's frames never interleave with anything else.</summary>
    private async ValueTask WriteReturnToWireAsync(
        ushort channel, ChannelOutcomeBasicReturn returned, CancellationToken ct)
    {
        var payloadWriter = new ByteWriter();
        MethodCodec.WriteMethod(ref payloadWriter, returned.ReturnMethod);
        var payload = payloadWriter.ToArray();

        var frame = new ByteWriter();
        FrameWriter.WriteMethod(ref frame, channel, returned.ReturnMethod.ClassId, returned.ReturnMethod.MethodId, payload.AsSpan(4));
        FrameWriter.WriteContentHeader(ref frame, channel, classId: 60, returned.Body.LongLength, returned.Properties);
        FrameWriter.WriteBody(ref frame, channel, returned.Body, _frameMax);
        await WriteAsync(frame.ToArray(), ct);
    }

    ValueTask IChannelDeliveryHost.WriteReturnToWireAsync(
        ushort channel, ChannelOutcomeBasicReturn returned, CancellationToken ct) =>
        WriteReturnToWireAsync(channel, returned, ct);

    /// <summary>Method + header + body re-chunked per the negotiated frame-max, one
    /// gated write: a deliver's frames never interleave with anything else.</summary>
    async ValueTask IChannelDeliveryHost.WriteDeliveryToWireAsync(
        ushort channel, AmqpMethod deliver, ContentProperties properties, byte[] body, CancellationToken ct)
    {
        var payloadWriter = new ByteWriter();
        MethodCodec.WriteMethod(ref payloadWriter, deliver);
        var payload = payloadWriter.ToArray();

        var frame = new ByteWriter();
        FrameWriter.WriteMethod(ref frame, channel, deliver.ClassId, deliver.MethodId, payload.AsSpan(4));
        FrameWriter.WriteContentHeader(ref frame, channel, classId: 60, body.LongLength, properties);
        FrameWriter.WriteBody(ref frame, channel, body, _frameMax);
        await WriteAsync(frame.ToArray(), ct);
    }
}