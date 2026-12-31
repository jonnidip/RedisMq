namespace RedisMQ.Broker.Server;

using System;
using System.Diagnostics;
using System.IO;
using Codec;
using Diagnostics;
using Memory;
using Protocol;

/// <summary>
/// What a channel <see cref="ChannelContext.OnMethod"/> / content dispatch decision
/// instructs <see cref="WireConnection"/> to do on the wire. The reply/silent shapes
/// keep the frame pump alive; the two error shapes fan out to map_exception's two
/// destinations (rabbit_binary_generator.erl): a soft code closes the channel
/// (channel.close on that channel, the channel starts mourning), a hard code closes
/// the connection (connection.close on channel 0 — every code M0 raises is hard.
/// </summary>
public abstract record ChannelOutcome;

/// <summary>Sends the method on the channel that produced it; <paramref name="retireAfter"/>
/// performs the channel-number cleanup (close-ok accounting) after the reply.</summary>
public sealed record ChannelOutcomeReply(AmqpMethod Reply, bool RetireAfter = false) : ChannelOutcome;

/// <summary>No bytes on the wire at all — the silent completions (a landed publish, a
/// dropped unroutable, the mourning catch-all's discard and the close-ok of a completed
/// close); <paramref name="retireChannel"/> frees the channel number for a fresh
/// channel.open.</summary>
public sealed record ChannelOutcomeSilent(bool RetireChannel = false) : ChannelOutcome;

/// <summary>Soft error: channel.close carrying the fields on the offending channel;
/// the channel lives on in the mourning state. The M0 soft codes are 403/404/405/406
/// plus the assembler's 505 sequence violations — the map_exception decision (soft ⇒
/// channel close) is RabbitMQ's rabbit_binary_generator.erl.</summary>
public sealed record ChannelOutcomeSoftError(ushort Code, string Text, ushort ClassId, ushort MethodId) : ChannelOutcome;

/// <summary>Hard error: connection.close on channel 0, reply class/method of the failed
/// method for method-bodied errors (0,0 for FSM/reader ones). The M0 hard codes are
/// 501/502/503/504/540, the assembler 505 pin (report deviation D1), and the oversize
/// body's 311 (report deviation D2 — the committed fixture actually classifies both
/// 505 and 311 differently, see the Task 6 report).</summary>
public sealed record ChannelOutcomeHardError(ushort Code, string Text, ushort ClassId, ushort MethodId) : ChannelOutcome;

/// <summary>A mandatory publish routed to nothing: basic.return (reply-code 312
/// NO_ROUTE, carrying the publishing exchange and routing key) followed by the full
/// returned content — the rabbit_channel basic_return/5 shape, re-chunked by the
/// writer per the negotiated frame-max (WireConnection writes it out).</summary>
public sealed record ChannelOutcomeBasicReturn(AmqpMethod ReturnMethod, ContentProperties Properties, byte[] Body) : ChannelOutcome;

/// <summary>The channel decision scheduled consumer-path writes on its serialized
/// writer chain (replies like consume-ok/qos-ok/cancel-ok/get-ok, recover's
/// post-flush requeue plan, etc.) and the caller must drain it — WireConnection runs
/// the chain right after dispatch, before reading more frames, so the chain's write
/// order is the wire order.</summary>
public sealed record ChannelOutcomeChain : ChannelOutcome
{
    /// <summary>The singleton shape: the drain target is the same channel's chain.</summary>
    public static readonly ChannelOutcomeChain Instance = new();

    private ChannelOutcomeChain()
    {
    }
}

/// <summary>
/// One AMQP channel's finite state machine, following rabbit_channel.erl: a fresh
/// channel number starts <c>Starting</c> where only channel.open is legal; open
/// promotes it to <c>Running</c>; a soft error sent channel.close turns it into
/// <c>Mourning</c>, where traffic is discarded, repeated channel.close re-answers
/// close-ok, and channel.close-ok retires the number; a hard error closes the whole
/// connection.
///
/// Wire rules M0 implements (with the RabbitMQ master sources as reference):
/// <list type="bullet">
/// <item>channel.open in Starting → open-ok with an empty channel-id; in Running →
/// hard channel_error "second 'channel.open' seen". Any other method in Starting →
/// hard channel_error "expected 'channel.open'" (reply class/method 0,0).</item>
/// <item>The M0 channel method set is channel.open/flow/close/close-ok, the exchange,
/// queue and bind/unbind trio; anything else returns the not-implemented close that
/// Task 4 established for dialect methods (RabbitMQ's own catch-all is command_invalid
/// 503 — recorded as an M0 deviation in the report).</item>
/// <item>channel.flow(true) replies flow-ok(true); flow(false) is the RabbitMQ
/// not_implemented "active=false" hard error.</item>
/// <item>exchange.declare: type check first ("unknown exchange type"), then the
/// default-exchange refusal, then equivalence in the order type → durable →
/// auto-delete → internal, then creation with the amq.-prefix refusal applied only on
/// creation (predeclared amq.direct can be redeclared). Passive declares skip the
/// type check, still refuse "", and demand existence.</item>
/// <item>queue.declare: the amq.-prefix refusal runs before existence (unlike the
/// exchange order); the empty name generates an <c>amq.gen-</c> server-name;
/// equivalence runs exclusive-access first (resource_locked) then durable then
/// auto-delete; every successful declare — passive and nowait included — updates the
/// most-recently-declared-queue hint.</item>
/// <item>queue.bind/queue.unbind run the "" shortcuts first (queue and, when both are
/// empty, the routing key expand to the most recently declared queue or the
/// "no previously declared queue" not-found), the default-exchange refusal before any
/// resource lookup, then exchange and queue existence in that order. queue.bind honors
/// nowait; queue.unbind has no nowait and always replies.</item>
/// <item>M0 refuses non-empty declare/bind arguments outright with not-implemented
/// (RabbitMQ validates and accepts arguments — deviation recorded in the report).</item>
/// <item>basic.publish opens the channel's content assembly (rabbit_command_assembler):
/// header → N body frames per channel; a method frame or wrong-kind content frame
/// mid-assembly closes the CHANNEL with unexpected-frame carrying the assembler's
/// wording (the pending basic.publish (60,40) ids, or (0,0) with none). THE PIN
/// DIVERGENCE: RabbitMQ's own frame-error classification makes UNEXPECTED-FRAME 505
/// hard (connection close); the M0 plan pins channel-level (report deviation D1) —
/// but the wording strings are the 4.x assembler's, verbatim.</item>
/// <item>Declared bodies over the 134,217,728-byte cap close the CONNECTION at header
/// arrival with content-too-large (the M0 brief's hard 311 pin; report deviation D2 —
/// the committed fixture classifies 311 as soft, and RabbitMQ 4.4 actually runs a
/// two-tier rule: a soft 406 at the configured cap with body discard, a hard 501
/// frame_error above its 536,870,912-byte absolute ceiling). Overshooting one frame's
/// remaining declared bytes, or an empty body frame with bytes still owed, are the
/// assembler's hard frame_error closes with its wordings.</item>
/// <item>Assembly completion dispatches the publish in rabbit_channel's order:
/// immediate=true → hard not_implemented "immediate=true"; then the exchange
/// lookup_or_die (not-found 404 when absent — the content must be complete before
/// this runs); the default exchange routes to the queue NAMED by the routing key
/// (rabbit_exchange's special clause — no binding table, absent queue = unroutable,
/// never a not-found); every routed queue is enqueued (`IRouteEngine.Enqueue`) under
/// one insertion order; unroutable + mandatory → basic.return 312 NO_ROUTE with the
/// full content back on the channel, else a silent drop. basic.publish itself never
/// replies on success.</item>
/// </list>
/// Activity such as consume, acks, confirms, and tx is Task 7+; publishing rides the
/// assembler above and the engine hand-off.
/// </summary>
public sealed class ChannelContext
{
    private const string DirectType = "direct";

    /// <summary>The exchange types M3 routes (AMQP 0-9-1 standard set).</summary>
    private static bool IsKnownExchangeType(string type) =>
        type is DirectType or "fanout" or "topic" or "headers";

    private enum ChannelState
    {
        Starting, // the number exists on the connection but saw no channel.open yet
        Running,
        Mourning, // the server sent channel.close; traffic is discarded until close-ok
    }

    /// <summary>The per-channel content assembly phase (rabbit_command_assembler):
    /// a content-bearing method parks the channel in ExpectHeader, body frames run
    /// ExpectBody, and completion — or a violation — returns everything to
    /// ExpectMethod.</summary>
    internal enum ContentPhase
    {
        ExpectMethod,
        ExpectHeader,
        ExpectBody,
    }

    /// <summary>
    /// The M0 hard body cap — RabbitMQ's configured per-message maximum (the server's
    /// default 134217728). A declared body above it dead-ends the publish at header
    /// arrival with the hard content-too-large close the brief pins (see the Task 6
    /// report deviation D2 for what RabbitMQ 4.4 really does).
    /// </summary>
    public const long MaxBodySize = 134_217_728;

    private readonly IRouteEngine _engine;
    private readonly IChannelDeliveryHost _host;
    private readonly ushort _channel;
    private readonly string _vhost;
    private ChannelState _state = ChannelState.Starting;

    /// <summary>RabbitMQ's most_recently_declared_queue "" shortcut target; empty
    /// string means "no successful declare happened on this channel yet".</summary>
    private string _mostRecentlyDeclaredQueue = string.Empty;
    private ContentPhase _pendingContentPhase = ContentPhase.ExpectMethod;

    // The open content sequence (rabbit_command_assembler state): the pending
    // content-bearing method, its declared header, and the body bytes arrived so far.
    private AmqpMethod? _pendingPublish;
    private ContentHeader? _pendingHeader;
    private MemoryStream? _pendingBody;

    // Task 7 — the channel-level consume accounting. All of it mutates under
    // _deliveryLock (the ladder: it is always INSIDE the engine's gate on the pump
    // claim path, and the handler paths release it before they touch the engine).
    private readonly object _deliveryLock = new();
    private bool _consumerTimeoutClaimed; // set under _deliveryLock: the 406 close was claimed once
    private readonly Dictionary<long, Unacked> _unacked = []; // delivery-tag → unsettled entry
    private long _nextDeliveryTag; // 0 = none assigned yet: tags ascend 1, 2, 3 per channel
    private long _outstandingBytes; // Σ unacked body lengths for the bytes gate
    private int _prefetchCount; // 0 = unlimited (basic.qos) — global=true is demoted per the ledger ruling
    private long _prefetchSize; // 0 = unlimited; the RedisMQ bytes-gate extension
    private readonly Dictionary<string, string> _consumerQueues = []; // tag → queue name
    private readonly Dictionary<string, ConsumerEntry> _consumerEntries = []; // tag → the engine-registered consumer
    private ulong _serverConsumerTags; // amq.ctag-N counter
    private bool _consumersTornDown;

    // Task 8/M2 — publisher confirms: confirm.select enables confirms on this channel;
    // _confirmSequence is the monotonic confirm sequence; _pendingConfirmSequence is the
    // sequence assigned to the in-flight publish (null when no publish is pending or
    // confirm mode is off).
    private bool _confirmMode; // publisher confirms enabled via confirm.select
    private long _confirmSequence; // monotonic confirm sequence, ascends 1, 2, 3 per channel
    private long? _pendingConfirmSequence; // sequence assigned to the in-flight publish
    // All writes to _tx and to the ledger entries it references happen on the
    // connection's frame-loop task, which also runs dispatch, recover and teardown.
    // The ledger itself is additionally guarded by _deliveryLock for the delivery
    // pump; _tx needs no separate lock because those paths are serialized.
    private TransactionState? _tx; // non-null = tx.select active on this channel

    /// <summary>RabbitMQ caps one transaction at 10000 buffered publishes; the 10001st
    /// basic.publish is refused with the pinned 406.</summary>
    private const int MaxTxMessages = 10_000;
    private bool _flowActive = true; // channel.flow active state; false pauses delivery

    // Task 7 — the per-channel serialized writer chain: consumer-path replies and
    // deliveries are scheduled here (never written inline), so a queue-pump claim can
    // never put a deliver ahead of a reply the channel already promised. The single
    // drainer (_writerGate) runs jobs strictly in schedule order.
    private readonly SemaphoreSlim _writerGate = new(1, 1);
    private readonly Lock _writerLock = new();
    private readonly Queue<WriterJob> _writerJobs = [];

    private readonly string _connectionId;
    private readonly BrokerPrincipal? _principal; // null = internal test channel, full access
    private readonly BrokerDiagnostics _diagnostics;
    private readonly BrokerRuntimeState _runtime;
    private readonly long _maxMessageSize;
    private bool _openedCounted;
    private bool _closed;

    internal ChannelContext(
        ushort channel,
        string vhost,
        IRouteEngine engine,
        IChannelDeliveryHost host,
        string? connectionId = null,
        BrokerPrincipal? principal = null,
        BrokerDiagnostics? diagnostics = null,
        BrokerRuntimeState? runtime = null,
        long maxMessageSize = MaxBodySize)
    {
        _channel = channel;
        _vhost = vhost;
        _engine = engine;
        _host = host;
        _connectionId = connectionId ?? Guid.NewGuid().ToString("N");
        _principal = principal;
        _diagnostics = diagnostics ?? new BrokerDiagnostics();
        _runtime = runtime ?? new BrokerRuntimeState();
        _maxMessageSize = maxMessageSize;
    }

    public bool IsMourning => _state == ChannelState.Mourning;

    /// <summary>True while the channel has not seen a successful channel.open yet;
    /// the connection uses this to distinguish a fresh open from a second one.</summary>
    internal bool IsStarting => _state == ChannelState.Starting;

    /// <summary>The channel's content assembler phase; content dispatch consults it,
    /// and a method frame arriving out of phase dies with the assembler's wording.</summary>
    internal ContentPhase PendingContentPhase => _pendingContentPhase;

    /// <summary>Enters the mourning state after a soft error's channel.close is (or is
    /// being) sent: traffic is discarded, close re-answered, close-ok retires.</summary>
    internal void Mourn() => _state = ChannelState.Mourning;

    internal ushort ChannelNumber => _channel;

    /// <summary>Claims the acknowledgement-timeout close for this channel, at most once.
    /// True when the oldest unacknowledged delivery has been held longer than
    /// <paramref name="timeout"/>; <paramref name="age"/> then reports how long. The
    /// ledger check and the claim share <c>_deliveryLock</c>, so an ack that won the
    /// lock leaves the channel open and a claim can never fire twice.</summary>
    internal bool TryClaimConsumerTimeout(TimeSpan timeout, out TimeSpan age)
    {
        age = TimeSpan.Zero;
        lock (_deliveryLock)
        {
            if (!IsOpen || _consumersTornDown || _consumerTimeoutClaimed || _unacked.Count == 0)
            {
                return false;
            }

            var oldest = long.MaxValue;
            foreach (var entry in _unacked.Values)
            {
                oldest = Math.Min(oldest, entry.DeliveredAt);
            }

            age = Stopwatch.GetElapsedTime(oldest);
            if (age < timeout)
            {
                return false;
            }

            _consumerTimeoutClaimed = true;
            return true;
        }
    }

    /// <summary>Cheap outside-the-pump probe for the timeout monitor: true while the
    /// channel could be closed for an aged unacknowledged delivery. The pump re-runs
    /// the claim under the lock before acting, so a stale true is harmless.</summary>
    internal bool HasExpiredUnacked(TimeSpan timeout)
    {
        lock (_deliveryLock)
        {
            if (!IsOpen || _consumersTornDown || _consumerTimeoutClaimed || _unacked.Count == 0)
            {
                return false;
            }

            var oldest = long.MaxValue;
            foreach (var entry in _unacked.Values)
            {
                oldest = Math.Min(oldest, entry.DeliveredAt);
            }

            return Stopwatch.GetElapsedTime(oldest) >= timeout;
        }
    }

    /// <summary>Records the channel's end exactly once. Only a channel that actually
    /// opened contributes to the opened/active/closed counters; a lazily created
    /// context for a stray frame on a never-opened number is simply marked closed.</summary>
    internal void MarkClosed(string reason)
    {
        if (_closed)
        {
            return;
        }

        _closed = true;
        if (!_openedCounted)
        {
            return;
        }

        _runtime.ChannelClosed();
        _diagnostics.Count(
            _diagnostics.ChannelsClosed,
            new TagList { { "vhost", _vhost }, { "reason", reason } });
        if (_diagnostics.IsLogEnabled(BrokerLogLevel.Debug))
        {
            _diagnostics.WriteLog(
                BrokerLogLevel.Debug,
                BrokerLogEvent.ChannelClosed,
                "channel closed",
                data:
                [
                    new KeyValuePair<string, object?>("vhost", _vhost),
                    new KeyValuePair<string, object?>("reason", reason),
                ]);
        }
    }

    /// <summary>Dispatches one fully-decoded method by the channel's current state.</summary>
    public ChannelOutcome OnMethod(AmqpMethod method) => _state switch
    {
        ChannelState.Starting => OnStarting(method),
        ChannelState.Mourning => OnMourning(method),
        _ => OnRunning(method),
    };

    // ---------- Starting: only channel.open ----------

    private ChannelOutcome OnStarting(AmqpMethod method)
    {
        if (method is { ClassId: 20, MethodId: 10 })
        {
            _state = ChannelState.Running;
            if (!_openedCounted)
            {
                _openedCounted = true;
                _runtime.ChannelOpened();
                _diagnostics.Count(
                    _diagnostics.ChannelsOpened,
                    new TagList { { "vhost", _vhost } });
                if (_diagnostics.IsLogEnabled(BrokerLogLevel.Debug))
                {
                    _diagnostics.WriteLog(
                        BrokerLogLevel.Debug,
                        BrokerLogEvent.ChannelOpened,
                        "channel opened",
                        data:
                        [
                            new KeyValuePair<string, object?>("vhost", _vhost),
                            new KeyValuePair<string, object?>("channel", _channel),
                        ]);
                }
            }

            return new ChannelOutcomeReply(NewMethod("channel.open-ok", openOk =>
                openOk.Set("channel-id", Array.Empty<byte>()))); // RabbitMQ sends an empty binary
        }

        return new ChannelOutcomeHardError(
            AmqpConstants.ChannelError,
            "CHANNEL_ERROR - expected 'channel.open'",
            0, 0);
    }

    // ---------- Mourning: discard unless channel traffic ----------

    private ChannelOutcome OnMourning(AmqpMethod method)
    {
        if (method.ClassId != 20)
        {
            return new ChannelOutcomeSilent(); // the closing catch-all: no reply at all
        }

        return method.MethodId switch
        {
            40 => new ChannelOutcomeReply(NewMethod("channel.close-ok")), // close while closing: close-ok again, still mourning
            41 => new ChannelOutcomeSilent(RetireChannel: true),          // close-ok performs the cleanup
            _ => new ChannelOutcomeSilent(),
        };
    }

    // ---------- Running ----------

    private ChannelOutcome OnRunning(AmqpMethod method)
    {
        // rabbit_command_assembler: while content is owed (header or body), ANY method
        // frame is an unexpected_frame with the pending publish's ids. The intercept
        // runs before state dispatch so not-implemented or declare logic can hijack it.
        var pendingFrameOutcome = UnexpectedPendingFrame();
        if (pendingFrameOutcome is not null)
        {
            return pendingFrameOutcome;
        }

        return DispatchRunningMethod(method);
    }

    private ChannelOutcome DispatchRunningMethod(AmqpMethod method) => method.ClassId switch
    {
        20 => OnRunningChannel(method),
        40 => OnRunningExchange(method),
        50 => OnRunningQueue(method),
        60 => OnRunningBasic(method),
        _ => DispatchRunningExtension(method),
    };

    private ChannelOutcome DispatchRunningExtension(AmqpMethod method) => method.ClassId switch
    {
        85 => OnRunningConfirm(method),
        90 => OnRunningTransaction(method),
        _ => UnimplementedMethod(method),
    };

    private ChannelOutcome OnRunningExchange(AmqpMethod method)
    {
        if (method.MethodId != 10)
        {
            return UnimplementedMethod(method);
        }

        return OnExchangeDeclare(method);
    }

    private ChannelOutcome OnRunningConfirm(AmqpMethod method)
    {
        if (method.MethodId != 10)
        {
            return UnimplementedMethod(method);
        }

        return OnConfirmSelect(method);
    }

    private ChannelOutcome OnRunningChannel(AmqpMethod method) => method.MethodId switch
    {
        10 => new ChannelOutcomeHardError( // rabbit_channel's second channel.open
                AmqpConstants.ChannelError,
                "CHANNEL_ERROR - second 'channel.open' seen",
                0, 0),
        20 => OnChannelFlow(method),
        40 => new ChannelOutcomeReply( // client-initiated close: close-ok retires the number
                NewMethod("channel.close-ok"), RetireAfter: true),
        _ => UnimplementedMethod(method),
    };

    private ChannelOutcome OnRunningQueue(AmqpMethod method) => method.MethodId switch
    {
        10 => OnQueueDeclare(method),
        20 => OnQueueBind(method),
        50 => OnQueueUnbind(method),
        _ => UnimplementedMethod(method),
    };

    private ChannelOutcome OnRunningBasic(AmqpMethod method) =>
        method.MethodId <= 40 ? OnRunningBasicSetup(method) : OnRunningBasicSettle(method);

    private ChannelOutcome OnRunningBasicSetup(AmqpMethod method) => method.MethodId switch
    {
        10 => OnBasicQos(method),
        20 => OnBasicConsume(method),
        30 => OnBasicCancel(method),
        40 => OnBasicPublish(method),
        _ => UnimplementedMethod(method),
    };

    private ChannelOutcome OnRunningBasicSettle(AmqpMethod method) => method.MethodId switch
    {
        70 => OnBasicGet(method),
        80 => OnBasicAck(method), // basic.ack: rabbit_channel collect_acks
        90 => OnBasicReject(method),
        _ => OnRunningBasicRecovery(method),
    };

    private ChannelOutcome OnRunningBasicRecovery(AmqpMethod method) => method.MethodId switch
    {
        110 => OnBasicRecover(method),
        120 => OnBasicNack(method), // (60,100) is recover-async: outside the M0 set
        _ => UnimplementedMethod(method),
    };

    private ChannelOutcome OnRunningTransaction(AmqpMethod method) => method.MethodId switch
    {
        10 => OnTxSelect(method), // tx.select: transactional channel mode
        20 => OnTxCommit(method),
        30 => OnTxRollback(method),
        _ => UnimplementedMethod(method),
    };

    private static ChannelOutcome UnimplementedMethod(AmqpMethod method) => new ChannelOutcomeHardError(
        AmqpConstants.NotImplemented,
        $"NOT_IMPLEMENTED - {method.Schema.Name} ({method.ClassId},{method.MethodId}) is not part of the M0 channel method set",
        method.ClassId, method.MethodId);

    private ChannelOutcome? UnexpectedPendingFrame()
    {
        if (_pendingContentPhase == ContentPhase.ExpectMethod)
        {
            return null;
        }

        return _pendingContentPhase switch
        {
            ContentPhase.ExpectBody => UnexpectedFrame(
                "UNEXPECTED_FRAME - expected content body, got non content body frame instead",
                _pendingPublish!.ClassId, _pendingPublish.MethodId),
            _ => UnexpectedFrame(
                $"UNEXPECTED_FRAME - expected content header for class {_pendingPublish!.ClassId}, " +
                "got non content header frame instead",
                _pendingPublish.ClassId, _pendingPublish.MethodId),
        };
    }

    // ---------- content assembly (basic.publish per rabbit_command_assembler) ----------

    /// <summary>Dispatches one content frame through the channel's open content
    /// sequence (or the idle assembler, where any content frame is the error).</summary>
    public ChannelOutcome OnContent(AmqpFrame frame) => _pendingContentPhase switch
    {
        ContentPhase.ExpectHeader => OnExpectedHeader(frame),
        ContentPhase.ExpectBody => OnExpectedBody(frame),
        _ => UnexpectedFrame(
            "UNEXPECTED_FRAME - expected method frame, got non method frame instead", 0, 0),
    };

    /// <summary>A content-bearing method opens the sequence: no bytes leave the wire;
    /// the header owes next, then the declared body bytes (rabbit's assembler parks
    /// the channel in the header phase — the method itself is still "in flight").</summary>
    private ChannelOutcome OnBasicPublish(AmqpMethod method)
    {
        if (_tx is not null && _tx.Publishes.Count >= MaxTxMessages)
        {
            return Soft(
                method,
                AmqpConstants.PreconditionFailed,
                $"PRECONDITION_FAILED - transaction has reached the maximum of {MaxTxMessages} uncommitted publishes");
        }

        _pendingPublish = method;
        _pendingContentPhase = ContentPhase.ExpectHeader;
        if (_confirmMode)
        {
            _pendingConfirmSequence = ++_confirmSequence;
        }
        return new ChannelOutcomeSilent();
    }

    private ChannelOutcome OnExpectedHeader(AmqpFrame frame)
    {
        if (frame.Type != AmqpFrame.FrameHeader)
        {
            return UnexpectedFrame(
                $"UNEXPECTED_FRAME - expected content header for class {_pendingPublish!.ClassId}, " +
                "got non content header frame instead",
                _pendingPublish.ClassId, _pendingPublish.MethodId);
        }

        // The codec throws AmqpDecodeException for a non-basic class header — the
        // Task 2 codec ruling — which surfaces as the connection's syntax-error
        // close (conceptually the assembler's "expected content header for class 60,
        // got one for class N instead" path; M0 leaves it at the codec boundary).
        var reader = new ByteReader(frame.Payload.Span);
        var header = ContentHeaderCodec.Read(ref reader);

        // The declared-size cap rides at header arrival — the assembler checks the
        if (header.BodySize > _maxMessageSize)
        {
            // RabbitMQ 4.4 splits this into a soft 406 at its configured max plus a
            // hard 501 above the 512MiB ceiling; the M0 brief pins the single hard
            // content-too-large connection close instead (report deviation D2). The
            // limit is configurable, the close shape is not.
            return new ChannelOutcomeHardError(
                AmqpConstants.ContentTooLarge,
                $"CONTENT_TOO_LARGE - content body size {header.BodySize} " +
                $"exceeds maximum allowed size {_maxMessageSize}",
                _pendingPublish!.ClassId, _pendingPublish.MethodId);
        }

        _pendingHeader = header;
        _pendingBody = new MemoryStream();
        if (header.BodySize == 0)
        {
            return FinishPublish(); // an empty declared body completes with the header
        }

        _pendingContentPhase = ContentPhase.ExpectBody;
        return new ChannelOutcomeSilent();
    }

    private ChannelOutcome OnExpectedBody(AmqpFrame frame)
    {
        if (frame.Type != AmqpFrame.FrameBody)
        {
            return UnexpectedFrame(
                "UNEXPECTED_FRAME - expected content body, got non content body frame instead",
                _pendingPublish!.ClassId, _pendingPublish.MethodId);
        }

        var declared = _pendingHeader!.BodySize;
        var accumulated = _pendingBody!.Length;

        // The assembler's own eagle-eye clauses — both hard frame_error closes, and
        // both with the source's wordings: an empty fragment while bytes are owed, or
        // a fragment that would overshoot the declared total.
        if (frame.Payload.Length == 0 && accumulated < declared)
        {
            return new ChannelOutcomeHardError(
                AmqpConstants.FrameError,
                "FRAME_ERROR - empty content body frame while content body is incomplete",
                _pendingPublish!.ClassId, _pendingPublish.MethodId);
        }

        if (accumulated + frame.Payload.Length > declared)
        {
            return new ChannelOutcomeHardError(
                AmqpConstants.FrameError,
                "FRAME_ERROR - content body frame exceeds remaining content size",
                _pendingPublish!.ClassId, _pendingPublish.MethodId);
        }

        _pendingBody!.Write(frame.Payload.Span);
        if (_pendingBody!.Length < declared)
        {
            return new ChannelOutcomeSilent();
        }

        return FinishPublish();
    }

    /// <summary>The content is whole: rabbit_channel's publish dispatch in order —
    /// immediate first, then lookup_or_die, then routing and the engine hand-off (or
    /// the mandatory/unroutable return). The pending sequence is already back in the
    /// expect-method state when any reply frame of this decision leaves the wire.
    /// Diagnostics count one publish outcome (and one size) per completed dispatch and
    /// own the <c>amqp.publish</c> span: inline for a non-confirm channel, handed to the
    /// confirm loop otherwise.</summary>
    private ChannelOutcome FinishPublish()
    {
        var method = _pendingPublish!;
        var header = _pendingHeader!;
        var body = _pendingBody!.ToArray();
        // Capture the confirm sequence before ResetPendingContent clears it.
        var pendingConfirmSequence = _pendingConfirmSequence;
        ResetPendingContent();

        var exchangeName = method.Get("exchange") as string ?? string.Empty;
        var routingKey = method.Get("routing-key") as string ?? string.Empty;

        var activity = _diagnostics.StartPublishActivity(
            _vhost, exchangeName, routingKey, body.Length);
        // A transactional publish counts its size at commit, when it is delivered;
        // a rolled-back batch must not leave a size measurement behind.
        MeasurePublishSize(body);

        var outcome = "error";
        ExchangeInfo? resolvedExchange = null;
        var recorded = false;
        var handedOff = false;
        var buffered = false;

        try
        {
            var refusal = ResolvePublishExchange(
                method, exchangeName, routingKey, ref outcome, out var exchange);
            if (refusal is not null)
            {
                return refusal;
            }

            var resolved = exchange!;
            resolvedExchange = resolved;
            var targets = ResolvePublishTargets(resolved, exchangeName, routingKey, header.Properties);

            // Transactional channel: the routing decision is frozen now, the copies land
            // only when tx.commit arrives. The span and the outcome measurement stay with
            // the buffered publish so a rollback leaves no trace.
            if (_tx is not null)
            {
                BufferTransactionalPublish(
                    header, body, targets, exchangeName, resolved.Type, routingKey, method, activity);
                buffered = true;
                return new ChannelOutcomeSilent();
            }

            var returnFirst = RoutePublishTargets(
                targets, method, exchangeName, routingKey, header, body, out var receipts, out outcome);

            if (!_confirmMode)
            {
                // Non-confirm channel: today's inline basic.return (or silence) and no confirms.
                return (ChannelOutcome?)returnFirst ?? new ChannelOutcomeSilent();
            }

            // One ordered outcome for every publish on a confirm-mode channel: the
            // connection's confirm loop awaits the receipts, then writes the return
            // (if any) followed by basic.ack/nack for this sequence. Record before the
            // hand-off so the span carries the dispatch outcome even if the loop stops it
            // immediately.
            RecordPublishOutcome(ref recorded, outcome, exchangeName, resolvedExchange, activity);
            var sequence = pendingConfirmSequence ?? ++_confirmSequence;
            _host.EnqueueConfirm(new PendingConfirm(
                this,
                _channel,
                sequence,
                receipts,
                returnFirst,
                StartedTimestamp: Stopwatch.GetTimestamp(),
                Activity: activity));
            handedOff = true;
            return new ChannelOutcomeSilent(); // basic.publish never replies on success
        }
        catch
        {
            outcome = "error";
            throw;
        }
        finally
        {
            CompletePublishDispatch(
                ref recorded, buffered, handedOff, outcome, exchangeName, resolvedExchange, activity);
        }
    }

    private IReadOnlyList<string> ResolvePublishTargets(
        ExchangeInfo exchange,
        string exchangeName,
        string routingKey,
        ContentProperties properties)
    {
        // rabbit_exchange's default-exchange clause: the queue resource NAMED by the
        // routing key, no binding table — an absent queue is unroutable, NOT a
        // not-found (verified in the source; see the Task 6 report).
        if (exchangeName.Length == 0)
        {
            return _engine.GetQueue(_vhost, routingKey) is null ? [] : [routingKey];
        }

        return _engine.RouteTo(exchange, properties, routingKey);
    }

    private void BufferTransactionalPublish(
        ContentHeader header,
        byte[] body,
        IReadOnlyList<string> targets,
        string exchangeName,
        string exchangeType,
        string routingKey,
        AmqpMethod method,
        Activity? activity)
    {
        _tx!.Publishes.Add(new TxPublish(
            header,
            body,
            targets,
            exchangeName,
            exchangeType,
            routingKey,
            Mandatory: method.Get("mandatory") is true,
            Activity: activity));
    }

    // One count (and one span tag) per dispatch, whatever path it takes.
    private void RecordPublishOutcome(
        ref bool recorded,
        string outcome,
        string exchangeName,
        ExchangeInfo? resolvedExchange,
        Activity? activity)
    {
        if (recorded)
        {
            return;
        }

        recorded = true;
        TagList tags = new() { { "vhost", _vhost }, { "outcome", outcome } };
        if (exchangeName.Length > 0)
        {
            tags.Add("exchange", exchangeName);
        }

        if (resolvedExchange is not null)
        {
            tags.Add("exchange_type", resolvedExchange.Type);
        }

        _diagnostics.Count(_diagnostics.Publishes, tags);
        activity?.SetTag("redismq.publish.outcome", outcome);
    }

    private void CompletePublishDispatch(
        ref bool recorded,
        bool buffered,
        bool handedOff,
        string outcome,
        string exchangeName,
        ExchangeInfo? resolvedExchange,
        Activity? activity)
    {
        if (!buffered)
        {
            RecordPublishOutcome(ref recorded, outcome, exchangeName, resolvedExchange, activity);
        }

        if (!handedOff && !buffered)
        {
            BrokerDiagnostics.StopActivity(
                activity, outcome, error: outcome is "refused" or "error");
        }
    }

    private ChannelOutcome? ResolvePublishExchange(AmqpMethod method, string exchangeName, string routingKey,
        ref string outcome, out ExchangeInfo? exchange)
    {
        // rabbit_channel: handle_method(#'basic.publish'{immediate = true}, ...)
        // exits protocol_error(not_implemented, "immediate=true") — hard, and it
        // receives the already-assembled content, before any exchange lookup.
        if (method.Get("immediate") is true)
        {
            outcome = "refused";
            exchange = null;
            return new ChannelOutcomeHardError(
                AmqpConstants.NotImplemented,
                "NOT_IMPLEMENTED - immediate=true",
                method.ClassId, method.MethodId);
        }

        // check_write_permitted runs before lookup_or_die. On the default exchange
        // the routing key names the queue the write is checked against.
        if (!CanWrite(exchangeName.Length == 0 ? routingKey : exchangeName))
        {
            outcome = "refused";
            exchange = null;
            return PermissionRefused("write", "exchange", exchangeName.Length == 0 ? routingKey : exchangeName, method);
        }

        // lookup_or_die happens after the full content assembly (it receives the
        // content), not-found being the ordinary soft 404.
        exchange = _engine.GetExchange(_vhost, exchangeName);
        if (exchange is null)
        {
            outcome = "refused";
            return NotFound(kind: "exchange", exchangeName, method);
        }

        return null;
    }

    private ChannelOutcomeBasicReturn? RoutePublishTargets(IReadOnlyList<string> targets, AmqpMethod method, string exchangeName,
        string routingKey, ContentHeader header, byte[] body, out List<EnqueueReceipt> receipts, out string outcome)
    {
        if (targets.Count == 0)
        {
            receipts = [];
            return ResolveUnroutablePublish(method, exchangeName, routingKey, header, body, out outcome);
        }

        return RouteToTargets(targets, header, body, exchangeName, routingKey, out receipts, out outcome);
    }

    private ChannelOutcomeBasicReturn? ResolveUnroutablePublish(AmqpMethod method, string exchangeName,
        string routingKey, ContentHeader header, byte[] body, out string outcome)
    {
        // process_routing_mandatory: mandatory + nothing routed → basic.return
        // (no_route) carrying the publishing origin and the full content back;
        // non-mandatory → messages_unroutable_dropped, just an ack. In confirm
        // mode the return rides the confirm loop so it stays ordered with the
        // ack for the same sequence; otherwise it goes out inline.
        if (method.Get("mandatory") is not true)
        {
            outcome = "unroutable";
            return null;
        }

        outcome = "mandatory_return";
        return new ChannelOutcomeBasicReturn(
            CreateBasicReturnMethod(exchangeName, routingKey),
            header.Properties,
            body);
    }

    private ChannelOutcomeBasicReturn? RouteToTargets(IReadOnlyList<string> targets, ContentHeader header, byte[] body,
        string exchangeName, string routingKey, out List<EnqueueReceipt> receipts, out string outcome)
    {
        receipts = [];
        foreach (var queue in targets)
        {
            // One engine entry per routed queue, in binding-insertion order; the
            // body ownership may move because the engine stores its own defensive copy.
            receipts.Add(_engine.Enqueue(_vhost, queue, header.Properties, body, exchangeName, routingKey));
        }

        outcome = ClassifyRouteOutcome(receipts);
        return null;
    }

    private static string ClassifyRouteOutcome(List<EnqueueReceipt> receipts)
    {
        // An engine refusal (drainer exhaustion, storage rejection) is reported
        // as EnvelopeId 0; an x-overflow=reject-publish verdict is reported by
        // Rejected. Either way the publish did not fully land even if other
        // queues accepted a copy.
        if (receipts.Exists(static receipt => receipt.Rejected))
        {
            return "rejected";
        }

        return receipts.Exists(static receipt => receipt.EnvelopeId == 0) ? "refused" : "routed";
    }

    private static AmqpMethod CreateBasicReturnMethod(string exchangeName, string routingKey) =>
        NewMethod("basic.return", basicReturn =>
        {
            basicReturn.Set("reply-code", (short)AmqpConstants.NoRoute); // NO_ROUTE
            basicReturn.Set("reply-text", "NO_ROUTE");
            basicReturn.Set("exchange", exchangeName);
            basicReturn.Set("routing-key", routingKey);
        });

    private void MeasurePublishSize(byte[] body)
    {
        if (_tx is null)
        {
            _diagnostics.Measure(
                _diagnostics.PublishSize,
                body.Length,
                new TagList { { "vhost", _vhost } });
        }
    }

    private void ResetPendingContent()
    {
        _pendingPublish = null;
        _pendingHeader = null;
        _pendingBody = null;
        _pendingContentPhase = ContentPhase.ExpectMethod;
        _pendingConfirmSequence = null;
    }

    /// <summary>The assembler's unexpected_frame shape: soft 505 on this channel (the
    /// M0 pin — see the class doc's D1 note for RabbitMQ's hard reality).</summary>
    private static ChannelOutcome UnexpectedFrame(string text, ushort classId, ushort methodId) =>
        new ChannelOutcomeSoftError(AmqpConstants.UnexpectedFrame, text, classId, methodId);

    private ChannelOutcome OnChannelFlow(AmqpMethod method)
    {
        var active = method.Get("active") is true;
        _flowActive = active;
        if (active)
        {
            // Deliveries were gated while flow was off: wake this channel's queues so
            // any messages that landed in the meantime are pumped out now.
            NudgeChannelQueues();
        }

        return new ChannelOutcomeReply(NewMethod("channel.flow-ok", flowOk =>
            flowOk.Set("active", _flowActive)));
    }

    // ---------- exchange.declare (rabbit_exchange order) ----------

    private readonly record struct ExchangeDeclareRequest(
        string Name,
        string Type,
        bool Passive,
        bool Durable,
        bool AutoDelete,
        bool Internal,
        bool NoWait,
        FieldTable Arguments)
    {
        public static ExchangeDeclareRequest Read(AmqpMethod method) => new(
            ReadStringField(method, "exchange"),
            ReadStringField(method, "type"),
            ReadBoolField(method, "passive"),
            ReadBoolField(method, "durable"),
            ReadBoolField(method, "auto-delete"),
            ReadBoolField(method, "internal"),
            ReadBoolField(method, "nowait"),
            ReadArgumentsField(method));
    }

    private ChannelOutcome OnExchangeDeclare(AmqpMethod method)
    {
        var request = ExchangeDeclareRequest.Read(method);
        if (!request.Passive && request.Arguments.Count > 0)
        {
            return NotSupportedArguments(method);
        }

        return request.Passive
            ? PassiveExchangeDeclare(method, request)
            : DeclareExchange(method, request);
    }

    private ChannelOutcome PassiveExchangeDeclare(AmqpMethod method, ExchangeDeclareRequest request)
    {
        // rabbit_channel's passive arm: default-exchange check, then existence;
        // no type check, no equivalence.
        if (request.Name.Length == 0)
        {
            return DefaultExchangeRefused(method);
        }

        if (!CanConfigure(request.Name))
        {
            return PermissionRefused("configure", "exchange", request.Name, method);
        }

        var existing = _engine.GetExchange(_vhost, request.Name);
        if (existing is null)
        {
            return NotFound(kind: "exchange", request.Name, method);
        }

        return DeclareOk(request.NoWait, "exchange.declare-ok", request.Name);
    }

    private ChannelOutcome DeclareExchange(AmqpMethod method, ExchangeDeclareRequest request)
    {
        // rabbit_exchange:check_type runs before everything else. M3 understands the
        // four standard types; 'direct' keeps exact-key routing, 'fanout' ignores the
        // key, 'topic' honours * / # and 'headers' matches the binding arguments.
        if (!IsKnownExchangeType(request.Type))
        {
            return Soft(method, AmqpConstants.PreconditionFailed, $"PRECONDITION_FAILED - unknown exchange type '{request.Type}'");
        }

        if (request.Name.Length == 0)
        {
            return DefaultExchangeRefused(method);
        }

        // check_configure_permitted runs before any existence/equivalence lookup.
        if (!CanConfigure(request.Name))
        {
            return PermissionRefused("configure", "exchange", request.Name, method);
        }

        var declared = _engine.GetExchange(_vhost, request.Name);
        if (declared is not null)
        {
            return DeclaredExchangeOutcome(method, request, declared);
        }

        // amq.* is reserved, but only on actual creation (predeclared amq.* is exempt).
        if (request.Name.StartsWith("amq.", StringComparison.Ordinal))
        {
            return Soft(
                method,
                AmqpConstants.AccessRefused,
                $"ACCESS_REFUSED - exchange name '{request.Name}' contains reserved prefix 'amq.*'");
        }

        // Creation-only compare-and-set: on the miss path the insert happens under the
        // engine's single lock, so a racing creator with different flags cannot
        // overwrite it — the loser sees the winner's record and re-runs the equivalence
        // ladder against it (last-write-wins is unreachable).
        var prior = _engine.DeclareExchange(new ExchangeInfo(
            _vhost, request.Name, request.Type, request.Durable, request.AutoDelete, request.Internal));
        if (prior is not null)
        {
            return DeclaredExchangeOutcome(method, request, prior);
        }

        return DeclareOk(request.NoWait, "exchange.declare-ok", request.Name);
    }

    /// <summary>The assert-equivalence ladder for a stored exchange, shared by the
    /// early-exists path and the declare race's loser: type → durable → auto-delete →
    /// internal (rabbit_exchange's assert_equivalence order), then declare-ok.</summary>
    private ChannelOutcome DeclaredExchangeOutcome(
        AmqpMethod method,
        ExchangeDeclareRequest request,
        ExchangeInfo declared)
    {
        if (declared.Type != request.Type)
        {
            return InequivalentExchange(method, request.Name, "type", request.Type, declared.Type);
        }

        if (declared.Durable != request.Durable)
        {
            return InequivalentExchange(method, request.Name, "durable", request.Durable, declared.Durable);
        }

        if (declared.AutoDelete != request.AutoDelete)
        {
            return InequivalentExchange(method, request.Name, "auto-delete", request.AutoDelete, declared.AutoDelete);
        }

        if (declared.Internal != request.Internal)
        {
            return InequivalentExchange(method, request.Name, "internal", request.Internal, declared.Internal);
        }

        return DeclareOk(request.NoWait, "exchange.declare-ok", request.Name);
    }

    private ChannelOutcome InequivalentExchange(AmqpMethod method, string name, string key, object received, object current) =>
        Soft(
            method,
            AmqpConstants.PreconditionFailed,
            $"PRECONDITION_FAILED - inequivalent arg '{key}' for exchange '{name}' in vhost '{_vhost}': " +
            $"received '{ErlangAtom(received)}' but current is '{ErlangAtom(current)}'");

    // ---------- queue.declare ----------

    private readonly record struct QueueDeclareRequest(
        string Name,
        bool Passive,
        bool Durable,
        bool Exclusive,
        bool AutoDelete,
        bool NoWait,
        FieldTable Arguments)
    {
        public static QueueDeclareRequest Read(AmqpMethod method) => new(
            ReadStringField(method, "queue"),
            ReadBoolField(method, "passive"),
            ReadBoolField(method, "durable"),
            ReadBoolField(method, "exclusive"),
            ReadBoolField(method, "auto-delete"),
            ReadBoolField(method, "nowait"),
            ReadArgumentsField(method));
    }

    private ChannelOutcome OnQueueDeclare(AmqpMethod method)
    {
        var request = QueueDeclareRequest.Read(method);

        // M4: queue.declare accepts x-max-length, x-expires, x-delivery-limit and the
        // two dead-letter arguments. Unknown arguments keep the M0 not_implemented
        // deviation; invalid values are the soft precondition failure RabbitMQ raises.
        QueueDeclareArguments parsed = default;
        if (!request.Passive && request.Arguments.Count > 0)
        {
            if (!TryReadQueueArguments(method, request.Name, request.Arguments, out parsed, out var failure))
            {
                return failure!;
            }
        }

        return request.Passive
            ? PassiveQueueDeclare(method, request)
            : DeclareQueue(method, request, parsed);
    }

    private ChannelOutcome PassiveQueueDeclare(AmqpMethod method, QueueDeclareRequest request)
    {
        // No "" shortcut on declares: an empty name looks up the empty queue and
        // reports the ordinary not-found ("/" vhost wording with '' quoted).
        if (!CanConfigure(request.Name))
        {
            return PermissionRefused("configure", "queue", request.Name, method);
        }

        var existing = _engine.GetQueue(_vhost, request.Name);
        if (existing is null)
        {
            return NotFound(kind: "queue", request.Name, method);
        }

        return DeclareOk(request.NoWait, "queue.declare-ok", request.Name, updateMrdq: request.Name);
    }

    private ChannelOutcome DeclareQueue(AmqpMethod method, QueueDeclareRequest request, QueueDeclareArguments parsed)
    {
        // The reserved-prefix check runs BEFORE any lookup for queues (unlike
        // exchanges, whose check sits on the creation path only).
        if (request.Name.Length > 0 && request.Name.StartsWith("amq.", StringComparison.Ordinal))
        {
            return Soft(
                method,
                AmqpConstants.AccessRefused,
                $"ACCESS_REFUSED - queue name '{request.Name}' contains reserved prefix 'amq.*'");
        }

        // Server-generated names bypass the reserved check the way RabbitMQ's
        // generation arm does (it is a sibling pendant of check_name).
        var actual = request.Name;
        if (actual.Length == 0)
        {
            actual = $"amq.gen-{Guid.NewGuid():N}"; // rabbit_guid's amq.gen + token
        }

        // A generated name is checked after generation, exactly like RabbitMQ's
        // check_configure_permitted(QueueName).
        if (!CanConfigure(actual))
        {
            return PermissionRefused("configure", "queue", actual, method);
        }

        var declared = _engine.GetQueue(_vhost, actual);
        if (declared is not null)
        {
            return DeclaredQueueOutcome(method, actual, declared, request, parsed);
        }

        // Creation-only compare-and-set (see the exchange arm): a racing creator's
        // record is returned rather than overwritten, and the loser runs the same
        // resource_locked-first ladder against the winner's record.
        var prior = _engine.DeclareQueue(new QueueInfo(
            _vhost,
            actual,
            request.Durable,
            request.Exclusive,
            request.AutoDelete,
            parsed.Expiration,
            parsed.MaxLength,
            parsed.DeadLetterExchange,
            parsed.DeadLetterRoutingKey,
            parsed.DeliveryLimit,
            parsed.Overflow ?? QueueOverflow.DropHead));
        if (prior is not null)
        {
            return DeclaredQueueOutcome(method, actual, prior, request, parsed);
        }

        // Track exclusive queue ownership for connection teardown reconciliation.
        if (request.Exclusive)
        {
            _engine.RegisterExclusiveQueueOwner(_vhost, actual, _connectionId);
        }

        return DeclareOk(request.NoWait, "queue.declare-ok", actual, updateMrdq: actual);
    }

    /// <summary>The assert-equivalence ladder for a stored queue, shared by the
    /// early-exists path and the declare race's loser: exclusive-access first
    /// (resource_locked in RabbitMQ), then durable, then auto-delete, then declare-ok.
    /// M0 compares flags verbatim — no exclusive-owner tracking — so a same-connection
    /// exclusive redeclare is refused the same way (deviation recorded in the report).</summary>
    private ChannelOutcome DeclaredQueueOutcome(
        AmqpMethod method,
        string name,
        QueueInfo declared,
        QueueDeclareRequest request,
        QueueDeclareArguments arguments)
    {
        var failure = CheckQueueBasicEquivalence(method, name, declared, request)
            ?? CheckQueueArgumentEquivalence(method, name, declared, arguments)
            ?? CheckQueuePolicyEquivalence(method, name, declared, arguments);
        if (failure is not null)
        {
            return failure;
        }

        return DeclareOk(request.NoWait, "queue.declare-ok", name, updateMrdq: name);
    }

    private ChannelOutcome? CheckQueueBasicEquivalence(
        AmqpMethod method,
        string name,
        QueueInfo declared,
        QueueDeclareRequest request)
    {
        if (declared.Exclusive != request.Exclusive)
        {
            return Soft(
                method,
                AmqpConstants.ResourceLocked,
                $"RESOURCE_LOCKED - cannot obtain exclusive access to locked queue '{name}' in vhost '{_vhost}'. " +
                "It could be originally declared on another connection or the exclusive property " +
                "value does not match that of the original declaration.");
        }

        if (declared.Durable != request.Durable)
        {
            return InequivalentQueue(method, name, "durable", request.Durable, declared.Durable);
        }

        if (declared.AutoDelete != request.AutoDelete)
        {
            return InequivalentQueue(method, name, "auto-delete", request.AutoDelete, declared.AutoDelete);
        }

        return null;
    }

    private ChannelOutcome? CheckQueueArgumentEquivalence(
        AmqpMethod method,
        string name,
        QueueInfo declared,
        QueueDeclareArguments arguments)
    {
        if (declared.Expiration != arguments.Expiration)
        {
            return InequivalentQueue(method, name, "x-expires", arguments.Expiration, declared.Expiration);
        }

        if (declared.MaxLength != arguments.MaxLength)
        {
            return InequivalentQueue(method, name, "x-max-length", arguments.MaxLength, declared.MaxLength);
        }

        if (declared.DeadLetterExchange != arguments.DeadLetterExchange)
        {
            return InequivalentQueue(
                method, name, "x-dead-letter-exchange",
                arguments.DeadLetterExchange, declared.DeadLetterExchange);
        }

        if (declared.DeadLetterRoutingKey != arguments.DeadLetterRoutingKey)
        {
            return InequivalentQueue(
                method, name, "x-dead-letter-routing-key",
                arguments.DeadLetterRoutingKey, declared.DeadLetterRoutingKey);
        }

        return null;
    }

    private ChannelOutcome? CheckQueuePolicyEquivalence(
        AmqpMethod method,
        string name,
        QueueInfo declared,
        QueueDeclareArguments arguments)
    {
        if (declared.DeliveryLimit != arguments.DeliveryLimit)
        {
            return InequivalentQueue(method, name, "x-delivery-limit", arguments.DeliveryLimit, declared.DeliveryLimit);
        }

        // x-overflow is normalized to the strategy (absent = drop-head), so an explicit
        // drop-head redeclare of a queue declared without the argument is equivalent.
        var receivedOverflow = arguments.Overflow ?? QueueOverflow.DropHead;
        if (declared.Overflow != receivedOverflow)
        {
            return InequivalentQueue(
                method, name, "x-overflow",
                OverflowName(receivedOverflow), OverflowName(declared.Overflow));
        }

        return null;
    }

    /// <summary>The parsed queue.declare arguments; default = "none supplied".</summary>
    private readonly record struct QueueDeclareArguments(
        TimeSpan? Expiration,
        int? MaxLength,
        string? DeadLetterExchange,
        string? DeadLetterRoutingKey,
        int? DeliveryLimit,
        QueueOverflow? Overflow);

    /// <summary>
    /// Validates and reads the v1 queue arguments. Unknown keys keep the M0
    /// not_implemented verdict; a non-integral or negative integral, or a
    /// non-string dead-letter name, is the soft PRECONDITION_FAILED naming the key.
    /// An explicitly empty dead-letter name stays <c>""</c> (the default exchange);
    /// only an absent key is <c>null</c> (no dead-lettering).
    /// </summary>
    private bool TryReadQueueArguments(
        AmqpMethod method,
        string queue,
        FieldTable arguments,
        out QueueDeclareArguments parsed,
        out ChannelOutcome? failure)
    {
        parsed = default;
        failure = null;
        TimeSpan? expiration = null;
        int? maxLength = null;
        int? deliveryLimit = null;
        string? deadLetterExchange = null;
        string? deadLetterRoutingKey = null;
        QueueOverflow? overflow = null;

        foreach (var (key, value) in arguments)
        {
            switch (key)
            {
                case "x-max-length":
                    if (!TryReadNonNegativeIntegral(value, out var maxLengthValue))
                    {
                        failure = InvalidQueueArgument(method, queue, key);
                        return false;
                    }

                    maxLength = (int)maxLengthValue;
                    break;

                case "x-expires":
                    if (!TryReadNonNegativeIntegral(value, out var expiresValue))
                    {
                        failure = InvalidQueueArgument(method, queue, key);
                        return false;
                    }

                    expiration = TimeSpan.FromMilliseconds(expiresValue);
                    break;

                case "x-delivery-limit":
                    if (!TryReadNonNegativeIntegral(value, out var deliveryLimitValue))
                    {
                        failure = InvalidQueueArgument(method, queue, key);
                        return false;
                    }

                    deliveryLimit = (int)deliveryLimitValue;
                    break;

                case "x-dead-letter-exchange":
                    if (!TryReadName(value, out deadLetterExchange))
                    {
                        failure = InvalidQueueArgument(method, queue, key);
                        return false;
                    }

                    break;

                case "x-dead-letter-routing-key":
                    if (!TryReadName(value, out deadLetterRoutingKey))
                    {
                        failure = InvalidQueueArgument(method, queue, key);
                        return false;
                    }

                    break;

                case "x-overflow":
                    if (!TryReadOverflow(value, out var overflowValue))
                    {
                        failure = InvalidQueueArgument(method, queue, key);
                        return false;
                    }

                    overflow = overflowValue;
                    break;

                default:
                    failure = NotSupportedArguments(method);
                    return false;
            }
        }

        parsed = new QueueDeclareArguments(
            expiration, maxLength, deadLetterExchange, deadLetterRoutingKey, deliveryLimit, overflow);
        return true;
    }

    /// <summary>Integral, non-negative, clamped to int (the engine's argument shape).</summary>
    private static bool TryReadNonNegativeIntegral(FieldValue value, out long result)
    {
        if (!TryReadIntegral(value, out result) || result < 0)
        {
            return false;
        }

        result = Math.Min(result, int.MaxValue);
        return true;
    }

    private static bool TryReadName(FieldValue value, out string? name)
    {
        if (value.Raw is string text)
        {
            name = text;
            return true;
        }

        name = null;
        return false;
    }

    /// <summary>The two classic-queue strategies; quorum-only keywords and unknown
    /// strings are invalid values (RabbitMQ's PRECONDITION_FAILED), not silently
    /// treated as the default.</summary>
    private static bool TryReadOverflow(FieldValue value, out QueueOverflow overflow)
    {
        switch (value.Raw)
        {
            case "drop-head":
                overflow = QueueOverflow.DropHead;
                return true;

            case "reject-publish":
                overflow = QueueOverflow.RejectPublish;
                return true;

            default:
                overflow = QueueOverflow.DropHead;
                return false;
        }
    }

    private static string OverflowName(QueueOverflow overflow) =>
        overflow == QueueOverflow.RejectPublish ? "reject-publish" : "drop-head";

    private ChannelOutcome InvalidQueueArgument(AmqpMethod method, string queue, string key) =>
        Soft(
            method,
            AmqpConstants.PreconditionFailed,
            $"PRECONDITION_FAILED - invalid arg '{key}' for queue '{queue}' in vhost '{_vhost}'");

    private ChannelOutcome InequivalentQueue(AmqpMethod method, string name, string key, object? received, object? current) =>
        Soft(
            method,
            AmqpConstants.PreconditionFailed,
            $"PRECONDITION_FAILED - inequivalent arg '{key}' for queue '{name}' in vhost '{_vhost}': " +
            $"received '{ErlangAtom(received)}' but current is '{ErlangAtom(current)}'");

    // ---------- queue.bind / queue.unbind ----------

    private ChannelOutcome OnQueueBind(AmqpMethod method) =>
        BindingAction(method, add: true);

    private ChannelOutcome OnQueueUnbind(AmqpMethod method) =>
        BindingAction(method, add: false);

    private readonly record struct BindingRequest(
        string Queue,
        string Exchange,
        string RoutingKey,
        FieldTable Arguments)
    {
        public static BindingRequest Read(AmqpMethod method) => new(
            ReadStringField(method, "queue"),
            ReadStringField(method, "exchange"),
            ReadStringField(method, "routing-key"),
            ReadArgumentsField(method));
    }

    private ChannelOutcome BindingAction(AmqpMethod method, bool add)
    {
        var request = BindingRequest.Read(method);
        // M3: queue.bind carries the binding arguments (headers exchanges match on
        // them); nothing is refused here.

        var nameFailure = ExpandBindingNames(method, request, out var queueName, out var key);
        if (nameFailure is not null)
        {
            return nameFailure;
        }

        // check_configure_permitted(queue) then check_write_permitted(exchange),
        // both before any resource lookup.
        if (!CanConfigure(queueName))
        {
            return PermissionRefused("configure", "queue", queueName, method);
        }

        // check_not_default_exchange: refused before any resource lookup — even when
        // the queue named does not exist either.
        if (request.Exchange.Length == 0)
        {
            return DefaultExchangeRefused(method);
        }

        if (!CanWrite(request.Exchange))
        {
            return PermissionRefused("write", "exchange", request.Exchange, method);
        }

        var source = _engine.GetExchange(_vhost, request.Exchange);
        if (source is null)
        {
            return NotFound(kind: "exchange", request.Exchange, method); // the exchange side resolves first
        }

        var destination = _engine.GetQueue(_vhost, queueName);
        if (destination is null)
        {
            return NotFound(kind: "queue", queueName, method);
        }

        ApplyBinding(add, request, queueName, key);
        return BindingReply(method, add);
    }

    private ChannelOutcome? ExpandBindingNames(
        AmqpMethod method,
        BindingRequest request,
        out string queueName,
        out string key)
    {
        // expand_shortcuts runs before any handle_method check in RabbitMQ: the ""
        // queue expands to the most recently declared queue or dies with
        // "no previously declared queue"; the routing key expands only when the
        // original queue name and key were both empty.
        queueName = request.Queue;
        if (queueName.Length == 0)
        {
            if (_mostRecentlyDeclaredQueue.Length == 0)
            {
                key = request.RoutingKey;
                return Soft(method, AmqpConstants.NotFound, "NOT_FOUND - no previously declared queue");
            }

            queueName = _mostRecentlyDeclaredQueue;
        }

        key = request.RoutingKey;
        if (request.Queue.Length == 0 && key.Length == 0)
        {
            key = _mostRecentlyDeclaredQueue; // reached only when the queue expansion succeeded
        }

        return null;
    }

    private void ApplyBinding(bool add, BindingRequest request, string queueName, string key)
    {
        if (add)
        {
            _engine.Bind(_vhost, request.Exchange, queueName, key, request.Arguments); // duplicates are a no-op
        }
        else
        {
            _engine.Unbind(_vhost, request.Exchange, queueName, key); // removing an absent binding is ok
        }
    }

    private ChannelOutcome BindingReply(AmqpMethod method, bool add)
    {
        // queue.bind honors nowait; queue.unbind has no nowait field and always answers.
        if (add && method.Get("nowait") is true)
        {
            return new ChannelOutcomeSilent();
        }

        return new ChannelOutcomeReply(NewMethod(add ? "queue.bind-ok" : "queue.unbind-ok"));
    }

    // ---------- basic.qos / basic.consume / basic.cancel / basic.get (Task 7) ----------

    private ChannelOutcome OnBasicQos(AmqpMethod method)
    {
        // The schema fixes the boxed shapes: prefetch-size Long → int, prefetch-count
        // Short → short. global=true is DEMOTED to the per-channel limit (RabbitMQ 4.4
        // path with the global_qos flag off — ledger correction): the flag is read and
        // ignored, and the limit is what actually gates.
        var size = method.Get("prefetch-size") as int? ?? 0;
        var count = method.Get("prefetch-count") as short? ?? 0;
        lock (_deliveryLock)
        {
            _prefetchSize = size;
            _prefetchCount = count;
        }

        // A raised (or cleared) limit frees credit the pump may have idled out on.
        NudgeChannelQueues();
        return ChainReply("basic.qos-ok");
    }

    /// <summary>The consume path: queue lookup (not-found), consumer-tag reuse
    /// (not_allowed — per-channel registry, rabbit_channel 1482 wording), the
    /// exclusive arbitration inside the engine's atomic RegisterConsumer, then the
    /// consume-ok for BOTH tag flavors when nowait=false (rabbit 1817-1818; the
    /// ledger correction of the plan-text quirk). Server-assigned tags are
    /// amq.ctag-N (the counter form of rabbit_guid's token). no-local is accepted
    /// and ignored (4.4's channel handler also pattern-drops it).</summary>
    private ChannelOutcome OnBasicConsume(AmqpMethod method)
    {
        var queue = ReadStringField(method, "queue");
        var requestedTag = ReadStringField(method, "consumer-tag");
        var noAck = ReadBoolField(method, "no-ack");
        var exclusive = ReadBoolField(method, "exclusive");
        var nowait = ReadBoolField(method, "nowait");

        var refusal = ValidateBasicConsume(method, queue, requestedTag);
        if (refusal is not null)
        {
            return refusal;
        }

        var tag = requestedTag;
        if (tag.Length == 0)
        {
            tag = $"amq.ctag-{++_serverConsumerTags:x}";
        }

        var entry = new ConsumerEntry(this, tag, queue, noAck, exclusive, deliveryEnabled: nowait);
        var registrationFailure = RegisterChannelConsumer(method, queue, entry);
        if (registrationFailure is not null)
        {
            return registrationFailure;
        }

        _consumerQueues[tag] = queue;
        _consumerEntries[tag] = entry;
        return CompleteBasicConsume(queue, tag, entry, nowait);
    }

    private ChannelOutcome? ValidateBasicConsume(AmqpMethod method, string queue, string requestedTag)
    {
        // check_read_permitted runs before the lookup_or_die.
        if (!CanRead(queue))
        {
            return PermissionRefused("read", "queue", queue, method);
        }

        // rabbit_channel's lookup_or_die runs before any consumer mapping work.
        if (_engine.GetQueue(_vhost, queue) is null)
        {
            return NotFound(kind: "queue", queue, method);
        }

        // The per-channel tag-reuse refusal; the exclusive arbitration (a softer
        // resource_locked) happens before it inside the engine only when both apply
        // would RabbitMQ's order differ — an edge M0 records as implementation note.
        if (requestedTag.Length > 0 && _consumerQueues.ContainsKey(requestedTag))
        {
            return Soft(
                method,
                AmqpConstants.NotAllowed,
                $"NOT_ALLOWED - attempt to reuse consumer tag '{requestedTag}'");
        }

        return null;
    }

    private ChannelOutcome? RegisterChannelConsumer(AmqpMethod method, string queue, ConsumerEntry entry)
    {
        switch (_engine.RegisterConsumer(_vhost, queue, entry))
        {
            case ConsumeRegisterOutcome.QueueNotFound:
                return NotFound(kind: "queue", queue, method);

            case ConsumeRegisterOutcome.ExclusiveHeld:
                return Soft(
                    method,
                    AmqpConstants.ResourceLocked,
                    $"RESOURCE_LOCKED - cannot obtain exclusive access to locked queue '{queue}' in vhost '{_vhost}'. " +
                    "It could be originally declared on another connection or the exclusive property " +
                    "value does not match that of the original declaration.");

            default:
                return null;
        }
    }

    private ChannelOutcome CompleteBasicConsume(string queue, string tag, ConsumerEntry entry, bool nowait)
    {
        if (nowait)
        {
            return new ChannelOutcomeSilent();
        }

        var reply = ChainReply("basic.consume-ok", ok => ok.Set("consumer-tag", tag));

        // AMQP requires consume-ok before any delivery for the new consumer. Registering
        // wakes the queue pump, which may claim and schedule a deliver before this method
        // returns, so the consumer stays gated until the consume-ok write has run. The
        // follow-up job is scheduled after the reply on the same serialized writer chain.
        ScheduleWriterJob(() =>
        {
            entry.EnableDelivery();
            _engine.Nudge(_vhost, queue);
            return ValueTask.CompletedTask;
        });

        return reply;
    }

    /// <summary>Cancel unregisters the consumer (unacked deliveries keep riding the
    /// ledger until acked/settled) and echoes cancel-ok for ANY tag — known or not
    /// (rabbit_channel 1541-1544 builds the OkMsg before the registry work). nowait
    /// gets silence.</summary>
    private ChannelOutcome OnBasicCancel(AmqpMethod method)
    {
        var tag = method.Get("consumer-tag") as string ?? string.Empty;
        var nowait = method.Get("nowait") is true;
        if (_consumerQueues.Remove(tag, out var queue))
        {
            _consumerEntries.Remove(tag);
            _engine.UnregisterConsumer(_vhost, queue, tag);
        }

        if (nowait)
        {
            return new ChannelOutcomeSilent();
        }

        return ChainReply("basic.cancel-ok", ok => ok.Set("consumer-tag", tag));
    }

    /// <summary>basic.get: the engine's atomic claim (existence → exclusive
    /// arbitration → head pop with the remaining count); the empty answer and the
    /// claimed get-ok + content both ride the writer chain. get is NEVER
    /// prefetch-refused (rabbit TODO 1594-1595), but its unacked entry counts
    /// toward the channel gate like any other delivery.</summary>
    private ChannelOutcome OnBasicGet(AmqpMethod method)
    {
        var queue = ReadStringField(method, "queue");
        var noAck = ReadBoolField(method, "no-ack");

        // check_read_permitted runs before the claim.
        if (!CanRead(queue))
        {
            return PermissionRefused("read", "queue", queue, method);
        }

        var outcome = _engine.TryClaimForGet(_vhost, queue, out var message, out var remaining);
        var claimFailure = BasicGetClaimFailure(method, queue, outcome);
        if (claimFailure is not null)
        {
            return claimFailure;
        }

        var claimed = message!;
        if (!TryRecordGetDelivery(queue, claimed, noAck, out var tag))
        {
            // The channel is already tearing down: return the claimed message instead
            // of handing it to a channel whose ledger sweep has already run.
            _engine.Requeue(_vhost, queue, claimed);
            return EmptyGetReply();
        }

        if (noAck)
        {
            // basic.get(autoAck:true) hands the message straight over, so the durable
            // copy settles now (outside _deliveryLock — same ladder concern as the
            // consumer path).
            _engine.Acknowledge(_vhost, queue, claimed);
        }

        RecordGetDeliveryDiagnostics(queue, noAck);
        var activity = _diagnostics.StartDeliverActivity(
            _vhost, queue, tag, claimed.Redelivered, claimed.Body.Length);
        ScheduleGetWrite(queue, tag, remaining, claimed, activity);
        return ChannelOutcomeChain.Instance;
    }

    private ChannelOutcome? BasicGetClaimFailure(AmqpMethod method, string queue, GetClaimOutcome outcome) => outcome switch
    {
        GetClaimOutcome.QueueNotFound => NotFound(kind: "queue", queue, method),
        GetClaimOutcome.ExclusiveHeld => Soft(
            method,
            AmqpConstants.ResourceLocked,
            $"RESOURCE_LOCKED - cannot obtain exclusive access to locked queue '{queue}' in vhost '{_vhost}'. " +
            "It could be originally declared on another connection or the exclusive property " +
            "value does not match that of the original declaration."),
        // cluster-id "" — M0 is not a cluster (the field is the legacy remnant).
        GetClaimOutcome.Empty => EmptyGetReply(),
        _ => null,
    };

    private ChannelOutcome EmptyGetReply() =>
        ChainReply("basic.get-empty", empty => empty.Set("cluster-id", string.Empty));

    private bool TryRecordGetDelivery(string queue, InMemoryMessage message, bool noAck, out long tag)
    {
        tag = 0;
        lock (_deliveryLock)
        {
            if (_consumersTornDown)
            {
                return false;
            }

            tag = ++_nextDeliveryTag;
            if (!noAck)
            {
                _unacked[tag] = new Unacked(tag, queue, message, Stopwatch.GetTimestamp());
                _outstandingBytes += message.Body.LongLength;
                // Claim the gauge in the same critical section that created the
                // ledger entry: teardown snapshots and settles under this lock, so
                // the increment can never outlive the entry it counts.
                _runtime.DeliveryClaimed(_vhost, queue);
            }

            return true;
        }
    }

    private void RecordGetDeliveryDiagnostics(string queue, bool noAck)
    {
        _diagnostics.Count(
            _diagnostics.Deliveries,
            new TagList
            {
                { "vhost", _vhost },
                { "queue", queue },
                { "auto_ack", noAck ? "true" : "false" },
            });
    }

    private void ScheduleGetWrite(string queue, long tag, int remaining, InMemoryMessage claimed, Activity? activity)
    {
        ScheduleWriterJob(
            () => WriteGetToWireAsync(queue, tag, remaining, claimed, activity),
            abandon: () => BrokerDiagnostics.StopActivity(activity, "abandoned"));
    }

    private async ValueTask WriteGetToWireAsync(
        string queue,
        long tag,
        int remaining,
        InMemoryMessage claimed,
        Activity? activity)
    {
        var failed = false;
        try
        {
            await _host.WriteMethodToWireAsync(_channel, NewMethod("basic.get-ok", ok =>
            {
                ok.Set("delivery-tag", tag);
                ok.Set("redelivered", claimed.Redelivered);
                ok.Set("message-count", remaining);
                ok.Set("exchange", claimed.Exchange);
                ok.Set("routing-key", claimed.RoutingKey);
            }), CancellationToken.None);
            await _host.WriteContentToWireAsync(_channel, claimed.Props, claimed.Body, CancellationToken.None);
        }
        catch (Exception ex)
        {
            failed = true;
            if (_diagnostics.IsLogEnabled(BrokerLogLevel.Warning))
            {
                _diagnostics.WriteLog(
                    BrokerLogLevel.Warning,
                    BrokerLogEvent.DeliveryFailed,
                    "get write failed",
                    ex,
                    new KeyValuePair<string, object?>("queue", queue));
            }

            throw;
        }
        finally
        {
            BrokerDiagnostics.StopActivity(
                activity, failed ? "error" : "delivered", error: failed);
        }
    }

    /// <summary>The settlement triple (ack / reject / nack): collect the ledger
    /// entries under _deliveryLock — and release it BEFORE touching the engine, per
    /// the lock ladder (the pump takes _deliveryLock inside the engine gate) — then
    /// ack's drop settles the bytes free, reject/nack's requeue returns entries to
    /// their queues' ready tails. ack(0, multiple=true) acks everything outstanding
    /// (collect_acks 2112-2115); a missing single tag is the soft
    /// "PRECONDITION_FAILED - unknown delivery tag N" (collect_acks 2139, ids 60/80).
    /// The requeued subset requeues in delivery-tag order so a multi-requeue keeps
    /// the tail order stable. Credit freed → the channel's consumer queues are
    /// nudged (a pump idled out on the gate re-spawns).</summary>
    private ChannelOutcome OnBasicAck(AmqpMethod method) =>
        SettleLedger(
            method,
            method.Get("delivery-tag") as long? ?? 0L,
            method.Get("multiple") is true,
            SettleAction.Ack,
            "ack");

    private ChannelOutcome OnBasicReject(AmqpMethod method) =>
        SettleLedger(
            method,
            method.Get("delivery-tag") as long? ?? 0L,
            multiple: false,
            method.Get("requeue") is true ? SettleAction.Requeue : SettleAction.Reject,
            "reject");

    private ChannelOutcome OnBasicNack(AmqpMethod method) =>
        SettleLedger(
            method,
            method.Get("delivery-tag") as long? ?? 0L,
            method.Get("multiple") is true,
            method.Get("requeue") is true ? SettleAction.Requeue : SettleAction.Reject,
            "nack");

    /// <summary>What a settle does to each ledger entry: ack drops it, reject drops
    /// it without requeue, requeue returns it to the queue tail.</summary>
    private enum SettleAction
    {
        Ack,
        Reject,
        Requeue,
    }

    private ChannelOutcome SettleLedger(
        AmqpMethod method,
        long tag,
        bool multiple,
        SettleAction action,
        string wireMethod)
    {
        List<Unacked> settled = [];
        lock (_deliveryLock)
        {
            if (!TryCollectSettled(method, tag, multiple, settled, out var failure))
            {
                return failure!;
            }

            // A transactional channel claims the tags now and settles them only at
            // commit: the ledger entries stay put (so teardown still requeues them and
            // rollback can release the claim), and no engine call, gauge change, nudge
            // or settlement metric happens here.
            if (_tx is not null)
            {
                return ClaimTransactionalSettles(_tx, method, tag, multiple, action, wireMethod, settled);
            }

            RemoveSettledEntries(settled);
        }

        ApplySettles(settled, action, wireMethod);
        return new ChannelOutcomeSilent();
    }

    private bool TryCollectSettled(
        AmqpMethod method,
        long tag,
        bool multiple,
        List<Unacked> settled,
        out ChannelOutcome? failure)
    {
        failure = null;
        if (multiple)
        {
            // collect_acks: tag 0 = the ledger's whole content; otherwise every
            // entry at or below the tag (existence of the tag itself is not owed).
            foreach (var (key, value) in _unacked)
            {
                if (tag == 0 || key <= tag)
                {
                    settled.Add(value);
                }
            }

            return true;
        }

        if (!_unacked.TryGetValue(tag, out var entry))
        {
            failure = Soft(
                method,
                AmqpConstants.PreconditionFailed,
                $"PRECONDITION_FAILED - unknown delivery tag {tag}");
            return false;
        }

        settled.Add(entry);
        return true;
    }

    private ChannelOutcome ClaimTransactionalSettles(
        TransactionState tx,
        AmqpMethod method,
        long tag,
        bool multiple,
        SettleAction action,
        string wireMethod,
        List<Unacked> settled)
    {
        List<Unacked> claimed = [];
        foreach (var entry in settled)
        {
            if (tx.ClaimedTags.Add(entry.Tag))
            {
                claimed.Add(entry);
            }
        }

        if (!multiple && claimed.Count == 0)
        {
            return Soft(
                method,
                AmqpConstants.PreconditionFailed,
                $"PRECONDITION_FAILED - unknown delivery tag {tag}");
        }

        if (claimed.Count > 0)
        {
            tx.SettleBatches.Add([.. claimed.Select(entry => new TxSettle(entry, action, wireMethod))]);
        }

        return new ChannelOutcomeSilent();
    }

    private void RemoveSettledEntries(List<Unacked> settled)
    {
        foreach (var entry in settled)
        {
            _unacked.Remove(entry.Tag);
        }

        foreach (var entry in settled)
        {
            _outstandingBytes -= entry.Message.Body.LongLength;
        }
    }

    /// <summary>The committed settlement work: sort by tag, run the engine verb, wake
    /// this channel's queues, then count the settlement and drop the unacked gauge once
    /// per entry. Callers have already removed the entries from the ledger.</summary>
    private void ApplySettles(IReadOnlyList<Unacked> entries, SettleAction action, string wireMethod)
    {
        List<Unacked> settled = [.. entries];
        // Requeues land tail-first in tag order. Every branch also tells the engine
        // so the durable mirror can settle the matching stream entries.
        settled.Sort((left, right) => left.Tag.CompareTo(right.Tag));
        switch (action)
        {
            case SettleAction.Requeue:
                foreach (var entry in settled)
                {
                    _engine.Requeue(_vhost, entry.Queue, entry.Message);
                }

                break;

            case SettleAction.Ack:
                foreach (var entry in settled)
                {
                    _engine.Acknowledge(_vhost, entry.Queue, entry.Message);
                }

                break;

            case SettleAction.Reject:
                foreach (var entry in settled)
                {
                    _engine.Reject(_vhost, entry.Queue, entry.Message);
                }

                break;
        }

        NudgeChannelQueues();

        // One settlement per ledger entry, tagged by the effective action and the wire
        // verb that asked for it; the unacked gauge falls by exactly one per entry.
        var kind = action.ToString().ToLowerInvariant();
        foreach (var entry in settled)
        {
            _diagnostics.Count(
                _diagnostics.Settlements,
                new TagList
                {
                    { "vhost", _vhost },
                    { "queue", entry.Queue },
                    { "kind", kind },
                    { "method", wireMethod },
                });
            _runtime.DeliverySettled(_vhost, entry.Queue);
        }
    }

    /// <summary>recover(requeue=true) requeues THIS channel's whole unacked set,
    /// clearing the ledger at the handler (the client must not ack those tags
    /// anymore — recover settles them), scheduling recover-ok's write and then the
    /// requeue plan as a chain job so recover-ok leaves the wire first. requeue=false
    /// is RabbitMQ's hard not_implemented "requeue=false" (rabbit 1635-1636; it
    /// applies to recover-async too).</summary>
    private ChannelOutcome OnBasicRecover(AmqpMethod method)
    {
        if (method.Get("requeue") is not true)
        {
            return new ChannelOutcomeHardError(
                AmqpConstants.NotImplemented,
                "NOT_IMPLEMENTED - requeue=false",
                method.ClassId, method.MethodId);
        }

        List<Unacked> plan;
        lock (_deliveryLock)
        {
            plan = [.. _unacked.Values];
            plan.Sort(static (left, right) => left.Tag.CompareTo(right.Tag));
            _unacked.Clear();
            _outstandingBytes = 0;
            // recover settles the whole ledger itself: any ack/nack buffered by an
            // open transaction refers to tags that no longer exist and must not be
            // applied (and settle the same message twice) at commit.
            _tx?.SettleBatches.Clear();
            _tx?.ClaimedTags.Clear();
        }

        // recover settles this channel's whole ledger without one of the three settle
        // verbs, so the gauge falls here but no `redismq.settlements` series is emitted.
        foreach (var entry in plan)
        {
            _runtime.DeliverySettled(_vhost, entry.Queue);
        }

        // recover-ok's write goes first, the requeue plan second: the chain keeps the
        // order, so the reply is on the wire before any redelivery of the requeued set.
        ScheduleWriterJob(() => _host.WriteMethodToWireAsync(_channel, NewMethod("basic.recover-ok"), CancellationToken.None));
        ScheduleWriterJob(async () =>
        {
            foreach (var entry in plan)
            {
                _engine.Requeue(_vhost, entry.Queue, entry.Message);
            }

            await Task.CompletedTask;
        });

        return ChannelOutcomeChain.Instance;
    }

    /// <summary>tx.select: switch this channel to transactional mode. RabbitMQ's
    /// clauses, in order: a confirm-mode channel refuses with
    /// "cannot switch from confirm to tx mode"; an already-transactional channel
    /// answers select-ok with the buffer preserved; otherwise a fresh buffer is
    /// installed.</summary>
    private ChannelOutcome OnTxSelect(AmqpMethod method)
    {
        if (_tx is not null)
        {
            return ChainReply("tx.select-ok");
        }

        if (_confirmMode)
        {
            return Soft(
                method,
                AmqpConstants.PreconditionFailed,
                "PRECONDITION_FAILED - cannot switch from confirm to tx mode");
        }

        _tx = new TransactionState();
        return ChainReply("tx.select-ok");
    }

    /// <summary>tx.commit: deliver the buffered publishes and settlements, then answer
    /// tx.commit-ok (RabbitMQ's tx.commit clauses, including the 406 for a channel
    /// that never selected transactional mode). The buffer becomes a fresh
    /// transaction — the channel stays transactional.</summary>
    private ChannelOutcome OnTxCommit(AmqpMethod method)
    {
        if (_tx is null)
        {
            return Soft(
                method,
                AmqpConstants.PreconditionFailed,
                "PRECONDITION_FAILED - channel is not transactional");
        }

        return CommitTransaction(method);
    }

    /// <summary>tx.rollback: discard the buffered publishes and settlements without
    /// applying them, then answer tx.rollback-ok. Buffered settlement targets were
    /// never removed from the unacked ledger, so they become settleable again.</summary>
    private ChannelOutcome OnTxRollback(AmqpMethod method)
    {
        if (_tx is null)
        {
            return Soft(
                method,
                AmqpConstants.PreconditionFailed,
                "PRECONDITION_FAILED - channel is not transactional");
        }

        return RollbackTransaction();
    }

    /// <summary>Applies a committed transaction: every buffered publish is delivered in
    /// call order (a copy that fails makes the whole commit a partial-completion 406),
    /// then the buffered settlements are applied. Mandatory-unroutable returns are
    /// scheduled before tx.commit-ok so the client sees them first.</summary>
    private ChannelOutcome CommitTransaction(AmqpMethod method)
    {
        var tx = _tx!;
        _tx = new TransactionState();
        var complete = true;
        List<ChannelOutcomeBasicReturn> returns = [];
        foreach (var publish in tx.Publishes)
        {
            complete &= DeliverTxPublish(publish, returns);
        }

        ApplyTxSettlements(tx);
        if (!complete)
        {
            return Soft(
                method,
                AmqpConstants.PreconditionFailed,
                "PRECONDITION_FAILED - partial tx completion");
        }

        foreach (var returned in returns)
        {
            ScheduleWriterJob(() => _host.WriteReturnToWireAsync(_channel, returned, CancellationToken.None));
        }

        return ChainReply("tx.commit-ok");
    }

    /// <summary>Delivers one buffered transactional publish: the non-transactional
    /// post-routing work replayed at commit time, with the publish outcome and span
    /// owned by this commit (never by the buffer time). Returns false when a copy
    /// could not land, which turns the commit into a 406.</summary>
    private bool DeliverTxPublish(TxPublish publish, List<ChannelOutcomeBasicReturn> returns)
    {
        var complete = DeliverTxTargets(publish, returns, out var outcome);
        RecordTxPublishOutcome(publish, outcome);
        return complete;
    }

    private bool DeliverTxTargets(TxPublish publish, List<ChannelOutcomeBasicReturn> returns, out string outcome)
    {
        if (publish.Targets.Count == 0)
        {
            outcome = AddUnroutableTxReturn(publish, returns);
            return true;
        }

        var rejected = false;
        var refused = false;
        foreach (var queue in publish.Targets)
        {
            EnqueueTxTarget(publish, queue, out var targetRejected, out var targetRefused);
            rejected |= targetRejected;
            refused |= targetRefused;
        }

        outcome = ClassifyTxPublishOutcome(rejected, refused);
        return !rejected && !refused;
    }

    private static string AddUnroutableTxReturn(TxPublish publish, List<ChannelOutcomeBasicReturn> returns)
    {
        if (!publish.Mandatory)
        {
            return "unroutable";
        }

        returns.Add(new ChannelOutcomeBasicReturn(
            CreateBasicReturnMethod(publish.ExchangeName, publish.RoutingKey),
            publish.Header.Properties,
            publish.Body));
        return "mandatory_return";
    }

    private void EnqueueTxTarget(TxPublish publish, string queue, out bool rejected, out bool refused)
    {
        rejected = false;
        refused = false;
        if (_engine.GetQueue(_vhost, queue) is null)
        {
            refused = true;
            return;
        }

        var receipt = _engine.Enqueue(
            _vhost, queue, publish.Header.Properties, publish.Body,
            publish.ExchangeName, publish.RoutingKey);
        rejected = receipt.Rejected;
        refused = receipt.EnvelopeId == 0;
    }

    private static string ClassifyTxPublishOutcome(bool rejected, bool refused) =>
        rejected ? "rejected" : refused ? "refused" : "routed";

    private void RecordTxPublishOutcome(TxPublish publish, string outcome)
    {
        TagList tags = new() { { "vhost", _vhost }, { "outcome", outcome } };
        if (publish.ExchangeName.Length > 0)
        {
            tags.Add("exchange", publish.ExchangeName);
        }

        tags.Add("exchange_type", publish.ExchangeType);
        _diagnostics.Count(_diagnostics.Publishes, tags);
        _diagnostics.Measure(
            _diagnostics.PublishSize,
            publish.Body.Length,
            new TagList { { "vhost", _vhost } });
        publish.Activity?.SetTag("redismq.publish.outcome", outcome);
        BrokerDiagnostics.StopActivity(
            publish.Activity, outcome, error: outcome is "refused" or "rejected" or "error");
    }

    /// <summary>Applies the committed settlement batches in call order. Their ledger
    /// entries were never removed while buffered, so removal, the unacked-byte total,
    /// the engine call and the settlement metric all happen now.</summary>
    private void ApplyTxSettlements(TransactionState tx)
    {
        foreach (var batch in tx.SettleBatches)
        {
            if (batch.Count == 0)
            {
                continue;
            }

            List<Unacked> entries = [];
            lock (_deliveryLock)
            {
                foreach (var item in batch)
                {
                    // Defensive: only serialized code removes ledger entries today
                    // (dispatch, recover, teardown), so a claimed tag is always
                    // present here. If a future remover breaks that invariant, a
                    // missing entry must not drive _outstandingBytes negative or
                    // settle the same message twice.
                    if (_unacked.Remove(item.Entry.Tag, out _))
                    {
                        _outstandingBytes -= item.Entry.Message.Body.LongLength;
                        entries.Add(item.Entry);
                    }
                }
            }

            if (entries.Count > 0)
            {
                ApplySettles(entries, batch[0].Action, batch[0].WireMethod);
            }
        }
    }

    private ChannelOutcome RollbackTransaction()
    {
        var tx = _tx!;
        _tx = new TransactionState();
        foreach (var publish in tx.Publishes)
        {
            BrokerDiagnostics.StopActivity(publish.Activity, "abandoned");
        }

        return ChainReply("tx.rollback-ok");
    }

    /// <summary>confirm.select: enable publisher confirms on this channel. Replies
    /// confirm.select-ok; subsequent publishes are confirmed with basic.ack (or
    /// basic.nack on failure) once the message has been handled. A transactional
    /// channel refuses the switch with RabbitMQ's pinned 406.</summary>
    private ChannelOutcome OnConfirmSelect(AmqpMethod method)
    {
        if (_tx is not null)
        {
            return Soft(
                method,
                AmqpConstants.PreconditionFailed,
                "PRECONDITION_FAILED - cannot switch from tx to confirm mode");
        }

        _confirmMode = true;
        return ChainReply("confirm.select-ok");
    }

    /// <summary>The close/retire sweep: every consumer leaves the engine and every
    /// unacked delivery requeues with the redelivered flag (RabbitMQ's
    /// channel-cleanup). Before-recovery call-site (mourn/hard close/retire/
    /// connection end) — safe concurrently with the pump: the ledger snapshot is
    /// taken under _deliveryLock, the engine calls run after it is released.</summary>
    internal void TearDownActiveConsumers()
    {
        if (_consumersTornDown)
        {
            return;
        }

        if (!TryBeginTeardown(out var consumers, out var plan, out var tx))
        {
            return;
        }

        StopAbandonedPublishActivities(tx);
        SettleUnackedGauges(plan);
        UnregisterConsumers(consumers);
        RequeueUnackedPlan(plan);
        // Anything still queued will never be written: the channel is gone. Stop the
        // activities those jobs carried so a retire cannot leak delivery spans.
        AbandonPendingWriterJobs();
    }

    private bool TryBeginTeardown(
        out List<(string Queue, string Tag)> consumers,
        out List<Unacked> plan,
        out TransactionState? tx)
    {
        consumers = [];
        plan = [];
        tx = null;
        lock (_deliveryLock)
        {
            // Double-check under the lock: a concurrent teardown may have won the race
            // between the fast-path read above and this acquisition.
            if (_consumersTornDown)
            {
                return false;
            }

            _consumersTornDown = true;
            consumers = _consumerQueues.Select(pair => (pair.Value, pair.Key)).ToList();
            plan = _unacked.Values.ToList();
            // Clear the ledger here so a late settle on the retired channel cannot
            // decrement the gauge a second time.
            _unacked.Clear();
            _outstandingBytes = 0;
            // The uncommitted transaction dies with the channel; its publish spans are
            // stopped below, once the lock is released.
            tx = _tx;
            _tx = null;
            return true;
        }
    }

    private static void StopAbandonedPublishActivities(TransactionState? tx)
    {
        if (tx is null)
        {
            return;
        }

        foreach (var publish in tx.Publishes)
        {
            BrokerDiagnostics.StopActivity(publish.Activity, "abandoned");
        }
    }

    private void SettleUnackedGauges(List<Unacked> plan)
    {
        foreach (var entry in plan)
        {
            _runtime.DeliverySettled(_vhost, entry.Queue);
        }
    }

    private void UnregisterConsumers(List<(string Queue, string Tag)> consumers)
    {
        foreach (var (queue, tag) in consumers)
        {
            _consumerQueues.Remove(tag);
            _consumerEntries.Remove(tag);
            _engine.UnregisterConsumer(_vhost, queue, tag);
        }
    }

    private void RequeueUnackedPlan(List<Unacked> plan)
    {
        plan.Sort((left, right) => left.Tag.CompareTo(right.Tag));
        foreach (var entry in plan)
        {
            _engine.Requeue(_vhost, entry.Queue, entry.Message);
        }
    }

    // ---------- the serialized writer chain (Task 7) ----------

    /// <summary>True while the channel is Running; the confirm loop discards entries
    /// for channels that mourned, retired or were replaced under the same number.</summary>
    internal bool IsOpen => _state == ChannelState.Running;

    /// <summary>Schedules the confirm outcome on the channel's writer chain, so an
    /// async confirm interleaves with deliveries and replies in schedule order.
    /// Publisher confirms reuse <c>basic.ack</c>/<c>basic.nack</c> server-to-client,
    /// exactly as RabbitMQ and the mainstream clients expect; the <c>confirm</c>
    /// class carries only select/select-ok.</summary>
    internal void ScheduleConfirmResult(long sequence, bool ack)
    {
        var method = ack
            ? NewMethod("basic.ack", confirm =>
            {
                confirm.Set("delivery-tag", sequence);
                confirm.Set("multiple", false);
            })
            : NewMethod("basic.nack", confirm =>
            {
                confirm.Set("delivery-tag", sequence);
                confirm.Set("multiple", false);
                confirm.Set("requeue", false);
            });

        ScheduleWriterJob(() => _host.WriteMethodToWireAsync(_channel, method, CancellationToken.None));
    }

    /// <summary>Schedules a mandatory-unroutable basic.return (with its content) on
    /// the same chain the confirm for that sequence rides.</summary>
    internal void ScheduleConfirmReturn(ChannelOutcomeBasicReturn returned) =>
        ScheduleWriterJob(() => _host.WriteReturnToWireAsync(_channel, returned, CancellationToken.None));

    /// <summary>Drains everything scheduled so far; the confirm loop calls this after
    /// scheduling its return/ack/nack pair.</summary>
    internal Task FlushWriterChainAsync(CancellationToken ct) => RunWriterChainAsync(ct);

    /// <summary>Schedules one job on the channel's writer chain: pure synchronous
    /// enqueue, safe under the engine gate and _deliveryLock alike (the drains run
    /// elsewhere, so nothing here ever awaits). <paramref name="abandon"/> runs when
    /// the job never starts (a cancelled drain or a sibling job's failure) and is how
    /// a queued deliver span is stopped instead of leaking.</summary>
    private void ScheduleWriterJob(Func<ValueTask> job, Action? abandon = null)
    {
        lock (_writerLock)
        {
            _writerJobs.Enqueue(new WriterJob(job, abandon));
        }
    }

    /// <summary>Drains the chain under the single-writer gate: every scheduled job
    /// runs, in schedule order, and late arrivals loop back in. Jobs are host writes
    /// or requeue plans — they surface cancellation and absorb transport death
    /// themselves, and the strict caller discipline (pump: gate released before the
    /// drain; frame pump: no engine lock held) keeps the writer-gate → engine-gate
    /// edge one-way. A batch cut short by cancellation or a throwing job abandons the
    /// jobs it never started, so their activities are stopped.</summary>
    internal async Task RunWriterChainAsync(CancellationToken ct)
    {
        while (true)
        {
            await _writerGate.WaitAsync(ct);
            List<WriterJob> batch;
            lock (_writerLock)
            {
                batch = [.. _writerJobs];
                _writerJobs.Clear();
            }

            if (batch.Count == 0)
            {
                _writerGate.Release();
                return;
            }

            var next = 0;
            try
            {
                while (next < batch.Count)
                {
                    var job = batch[next++];
                    await job.Run();
                }
            }
            finally
            {
                for (; next < batch.Count; next++)
                {
                    batch[next].Abandon?.Invoke();
                }

                _writerGate.Release();
            }
        }
    }

    /// <summary>Stops the jobs that will never run because the channel is going away.
    /// The writes themselves were already lost with the channel (unchanged behavior);
    /// this only stops the activities they carried.</summary>
    private void AbandonPendingWriterJobs()
    {
        List<WriterJob> pending;
        lock (_writerLock)
        {
            if (_writerJobs.Count == 0)
            {
                return;
            }

            pending = [.. _writerJobs];
            _writerJobs.Clear();
        }

        foreach (var job in pending)
        {
            job.Abandon?.Invoke();
        }
    }

    private readonly record struct WriterJob(Func<ValueTask> Run, Action? Abandon);

    /// <summary>The consumer-family reply: scheduled on the chain (a pump claim can
    /// never jump a promise the channel already made) with the drain marker that
    /// dispatches it.</summary>
    private ChannelOutcome ChainReply(string name, Action<AmqpMethod>? setFields = null)
    {
        var reply = NewMethod(name, setFields);
        ScheduleWriterJob(() => _host.WriteMethodToWireAsync(_channel, reply, CancellationToken.None));
        return ChannelOutcomeChain.Instance;
    }

    /// <summary>Credit frees on this channel (ack/nack/reject settle, qos raise): the
    /// queues this channel's consumers ride are nudged so an idled-out pump re-spawns.
    /// Ladder-safe: the snapshot is taken under _deliveryLock, the engine calls run
    /// after it is released.</summary>
    private void NudgeChannelQueues()
    {
        string[] queues;
        lock (_deliveryLock)
        {
            queues = [.. _consumerQueues.Values.Distinct()];
        }

        foreach (var queue in queues)
        {
            _engine.Nudge(_vhost, queue);
        }
    }

    /// <summary>The unacked-ledger entry: what a delivery-tag settles back to.</summary>
    private readonly record struct Unacked(
        long Tag,
        string Queue,
        InMemoryMessage Message,
        long DeliveredAt);

    /// <summary>One transactional channel's uncommitted work. Publishes are fully
    /// routed at publish time but land in their queues only at commit; settlement
    /// batches keep their original wire verb so the commit diagnostics match the
    /// client's call order. ClaimedTags is the client-visible removal from the unacked
    /// set — the entries themselves stay in the ledger until commit (or teardown).</summary>
    private sealed class TransactionState
    {
        public List<TxPublish> Publishes { get; } = [];

        public List<List<TxSettle>> SettleBatches { get; } = [];

        public HashSet<long> ClaimedTags { get; } = [];
    }

    /// <summary>A publish buffered until tx.commit: the assembled content, the frozen
    /// routing decision, the mandatory flag and the publish span the commit closes.</summary>
    private readonly record struct TxPublish(
        ContentHeader Header,
        byte[] Body,
        IReadOnlyList<string> Targets,
        string ExchangeName,
        string ExchangeType,
        string RoutingKey,
        bool Mandatory,
        Activity? Activity);

    /// <summary>One settlement collected while transactional: the ledger entry, the
    /// effective action and the wire verb that asked for it.</summary>
    private readonly record struct TxSettle(Unacked Entry, SettleAction Action, string WireMethod);

    /// <summary>
    /// The channel-side consumer the engine's pump serves: the deliver admission
    /// (credit gate → ledger → writer job) under _deliveryLock, synchronous by
    /// contract because the pump holds the engine gate across the call.
    /// </summary>
    private sealed class ConsumerEntry(
        ChannelContext owner,
        string consumerTag,
        string queueName,
        bool noAck,
        bool exclusive,
        bool deliveryEnabled) : IQueueConsumer
    {
        private bool _deliveryEnabled = deliveryEnabled;

        public string ConsumerTag => consumerTag;

        public bool IsExclusive => exclusive;

        /// <summary>Opens delivery after the consume-ok write has run. The writer chain
        /// calls this, so no deliver can be scheduled ahead of the acknowledgement.</summary>
        public void EnableDelivery() => Volatile.Write(ref _deliveryEnabled, true);

        public bool TryAdmitForDelivery(InMemoryMessage message)
        {
            long deliveryTag;
            var autoAck = false;
            lock (owner._deliveryLock)
            {
                if (!CanAdmitDelivery())
                {
                    return false;
                }

                if (!TryAdmitLedger(message, out deliveryTag, out autoAck))
                {
                    return false;
                }

                ScheduleDelivery(message, deliveryTag, autoAck);
            }

            if (autoAck)
            {
                // Auto-ack mirrors the settle: the durable copy is removed as soon as the
                // message is handed out. Outside _deliveryLock to keep the lock ladder
                // one-way (the pump holds the engine gate while taking _deliveryLock).
                owner._engine.Acknowledge(owner._vhost, queueName, message);
            }

            return true;
        }

        private bool CanAdmitDelivery() =>
            // Teardown sets this under the same lock before it snapshots and
            // settles the ledger; admitting afterwards would orphan the gauge
            // increment for a delivery nobody will ever settle. Flow control also
            // gates admission, and basic.consume is not acknowledged yet: the pump
            // may have woken on registration, but a delivery here would precede
            // consume-ok on the wire.
            !owner._consumersTornDown && owner._flowActive && Volatile.Read(ref _deliveryEnabled);

        private bool TryAdmitLedger(InMemoryMessage message, out long deliveryTag, out bool autoAck)
        {
            autoAck = noAck;
            if (noAck)
            {
                // Auto-ack consumers ride past the gate: no ledger, no credit.
                deliveryTag = ++owner._nextDeliveryTag;
                return true;
            }

            if (owner._prefetchCount > 0 && owner._unacked.Count >= owner._prefetchCount)
            {
                deliveryTag = 0;
                return false;
            }

            var bytes = message.Body.LongLength;
            if (owner._prefetchSize > 0 && owner._outstandingBytes + bytes > owner._prefetchSize)
            {
                deliveryTag = 0;
                return false;
            }

            deliveryTag = ++owner._nextDeliveryTag;
            owner._unacked[deliveryTag] = new Unacked(
                deliveryTag, queueName, message, Stopwatch.GetTimestamp());
            owner._outstandingBytes += bytes;
            // Same critical section as the ledger entry, so teardown's
            // snapshot+settle can never miss the increment.
            owner._runtime.DeliveryClaimed(owner._vhost, queueName);
            return true;
        }

        private void ScheduleDelivery(InMemoryMessage message, long deliveryTag, bool autoAck)
        {
            var deliver = NewMethod("basic.deliver", deliverRecord =>
            {
                deliverRecord.Set("consumer-tag", consumerTag);
                deliverRecord.Set("delivery-tag", deliveryTag);
                deliverRecord.Set("redelivered", message.Redelivered);
                deliverRecord.Set("exchange", message.Exchange);
                deliverRecord.Set("routing-key", message.RoutingKey);
            });

            owner._diagnostics.Count(
                owner._diagnostics.Deliveries,
                new TagList
                {
                    { "vhost", owner._vhost },
                    { "queue", queueName },
                    { "auto_ack", autoAck ? "true" : "false" },
                });
            var activity = owner._diagnostics.StartDeliverActivity(
                owner._vhost, queueName, deliveryTag, message.Redelivered, message.Body.Length);

            owner.ScheduleWriterJob(
                () => WriteDeliveryAsync(deliver, message, activity),
                abandon: () => BrokerDiagnostics.StopActivity(activity, "abandoned"));
        }

        private async ValueTask WriteDeliveryAsync(AmqpMethod deliver, InMemoryMessage message, Activity? activity)
        {
            var failed = false;
            try
            {
                await owner._host.WriteDeliveryToWireAsync(
                    owner._channel, deliver, message.Props, message.Body, CancellationToken.None);
            }
            catch (Exception ex)
            {
                failed = true;
                if (owner._diagnostics.IsLogEnabled(BrokerLogLevel.Warning))
                {
                    owner._diagnostics.WriteLog(
                        BrokerLogLevel.Warning,
                        BrokerLogEvent.DeliveryFailed,
                        "delivery write failed",
                        ex,
                        new KeyValuePair<string, object?>("queue", queueName));
                }

                throw;
            }
            finally
            {
                BrokerDiagnostics.StopActivity(
                    activity, failed ? "error" : "delivered", error: failed);
            }
        }

        /// <summary>The pump drain: outside the engine gate, tokenless (a cancelled
        /// transport surfaces through the write itself, and the pump catches).</summary>
        public Task DrainDeliveryWritesAsync() => owner.RunWriterChainAsync(CancellationToken.None);
    }




    private ChannelOutcome NotSupportedArguments(AmqpMethod method) =>
        new ChannelOutcomeHardError(
            AmqpConstants.NotImplemented,
            $"NOT_IMPLEMENTED - arguments are not supported in M0 for {method.Schema.Name}",
            method.ClassId, method.MethodId);

    private ChannelOutcome DefaultExchangeRefused(AmqpMethod method) =>
        Soft(method, AmqpConstants.AccessRefused, "ACCESS_REFUSED - operation not permitted on the default exchange");

    private ChannelOutcome NotFound(string kind, string name, AmqpMethod method) =>
        Soft(method, AmqpConstants.NotFound, $"NOT_FOUND - no {kind} '{name}' in vhost '{_vhost}'");

    // ---------- permissions (M4 Task 11) ----------
    // A null principal means an internal test channel with full access; production
    // channels always carry the authenticated account's principal.

    private bool CanConfigure(string name) => _principal is null || _principal.CanConfigure(_vhost, name);

    private bool CanWrite(string name) => _principal is null || _principal.CanWrite(_vhost, name);

    private bool CanRead(string name) => _principal is null || _principal.CanRead(_vhost, name);

    private ChannelOutcome PermissionRefused(
        string operation,
        string kind,
        string name,
        AmqpMethod method)
    {
        _diagnostics.Count(
            _diagnostics.PermissionDenials,
            new TagList { { "operation", operation } });
        if (_diagnostics.IsLogEnabled(BrokerLogLevel.Warning))
        {
            _diagnostics.WriteLog(
                BrokerLogLevel.Warning,
                BrokerLogEvent.PermissionDenied,
                "permission denied",
                data:
                [
                    new KeyValuePair<string, object?>("operation", operation),
                    new KeyValuePair<string, object?>("kind", kind),
                    new KeyValuePair<string, object?>("name", name),
                ]);
        }

        return Soft(
            method,
            AmqpConstants.AccessRefused,
            $"ACCESS_REFUSED - access to {kind} '{name}' in vhost '{_vhost}' refused for user '{_principal?.Name}'");
    }

    /// <summary>A successful declare-ok; <paramref name="updateMrdq"/> records the
    /// most-recently-declared-queue hint for every successful declare, nowait
    /// included (RabbitMQ's return_queue_declare_ok).</summary>
    private ChannelOutcome DeclareOk(bool nowait, string replyName, string name, string? updateMrdq = null)
    {
        if (updateMrdq is not null)
        {
            _mostRecentlyDeclaredQueue = updateMrdq;
        }

        if (nowait)
        {
            return new ChannelOutcomeSilent();
        }

        return new ChannelOutcomeReply(replyName == "queue.declare-ok"
            ? NewMethod(replyName, ok =>
            {
                ok.Set("queue", name);
                ok.Set("message-count", 0);
                ok.Set("consumer-count", 0);
            })
            : NewMethod(replyName));
    }

    private ChannelOutcome Soft(AmqpMethod method, ushort code, string text) =>
        new ChannelOutcomeSoftError(code, text, method.ClassId, method.MethodId);

    /// <summary>Renders values as Erlang writes them into an inequivalent-arg
    /// explanation: the booleans 'true'/'false', an absent argument 'undefined',
    /// and x-expires as its millisecond count.</summary>
    private static string ErlangAtom(object? value) => value switch
    {
        null => "undefined",
        bool boolean => boolean ? "true" : "false",
        TimeSpan span => ((long)span.TotalMilliseconds).ToString(System.Globalization.CultureInfo.InvariantCulture),
        _ => value.ToString() ?? "",
    };

    /// <summary>Reads an integral field value as a long; false for any
    /// non-integral letter or an out-of-range unsigned payload.</summary>
    private static bool TryReadIntegral(FieldValue value, out long result)
    {
        if (TryReadSignedIntegral(value.Raw, out result))
        {
            return true;
        }

        return TryReadUnsignedIntegral(value.Raw, out result);
    }

    private static bool TryReadSignedIntegral(object? raw, out long result)
    {
        switch (raw)
        {
            case sbyte sb: result = sb; return true;
            case byte b: result = b; return true;
            case short s: result = s; return true;
            case ushort us: result = us; return true;
            default: return TryReadWideSignedIntegral(raw, out result);
        }
    }

    private static bool TryReadWideSignedIntegral(object? raw, out long result)
    {
        switch (raw)
        {
            case int i: result = i; return true;
            case long l: result = l; return true;
            default: result = 0; return false;
        }
    }

    private static bool TryReadUnsignedIntegral(object? raw, out long result)
    {
        if (raw is ulong ul && ul <= long.MaxValue)
        {
            result = (long)ul;
            return true;
        }

        result = 0;
        return false;
    }

    private static string ReadStringField(AmqpMethod method, string name) =>
        method.Get(name) as string ?? string.Empty;

    private static bool ReadBoolField(AmqpMethod method, string name) =>
        method.Get(name) is true;

    private static FieldTable ReadArgumentsField(AmqpMethod method) =>
        method.Get("arguments") as FieldTable ?? new FieldTable();

    private static AmqpMethod NewMethod(string name, Action<AmqpMethod>? setFields = null)
    {
        if (!MethodRegistry.TryGetByName(name, out var schema))
        {
            throw new InvalidOperationException($"Registry is missing {name} (Task 3 guarantee)");
        }

        var method = new AmqpMethod(schema!);
        setFields?.Invoke(method);
        return method;
    }
}
