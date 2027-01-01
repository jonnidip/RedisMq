using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Reflection;
using System.Text;
using System.Threading.Channels;
using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Memory;
using RedisMQ.Broker.Protocol;
using RedisMQ.Broker.Server;
using RedisMQ.Broker.Transport;
using Xunit;

namespace RedisMQ.Broker.Tests;

// Connection FSM (Task 4): an "evil client" is driven with real raw frames over an
// in-proc TransportPair wired into AmqpBrokerServer. Frames are asserted after decoding
// the bytes the server actually wrote, so every test pins concrete wire semantics:
// handshake sequencing (Start/StartOk/PLAIN, Tune/TuneOk, Open/OpenOk), fold-back
// negotiation (min of offer and client, refused below the 4096 frame-min-size with
// not_allowed — never clamped up), the M0 close codes (access-refused, invalid-path,
// frame-error, syntax-error, not-allowed, not-implemented), client close + close-ok,
// and the heartbeat watchdog silence window (2x interval) with a fake clock.
//
// Per-batch decode-abort rule (the wire-order contract for injected hard errors): the
// server decodes each read batch BEFORE dispatching any of its frames, and a hard
// decode error anywhere in the batch aborts the whole batch — so a legal method
// sharing the batch is never answered. Whether a legal frame and an illegal one share
// a batch is wire scheduling, not protocol: same batch → the close is the first
// server method; separate batches → the legal method is answered (e.g. Tune) then the
// close arrives. The evil-client helpers therefore drain such replies.
// No mocks beyond the transport itself — the codec under test produces and consumes
// the same bytes on both ends, as pinned by Tasks 1-3.
public sealed class ConnectionFsmTests
{
    // ---------- (a) happy handshake: Start → StartOk-PLAIN → Tune/TuneOk → Open/OpenOk ----------

    [Fact]
    public async Task Happy_path_completes_the_full_handshake()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await client.SendAsync(ProtocolHeaderBytes);
            var start = await client.ReadMethodAsync(10, 10);
            Assert.Equal((byte)0, start.Get("version-major")); // AMQP 0-9-1
            Assert.Equal((byte)9, start.Get("version-minor"));
            var mechanisms = Assert.IsType<byte[]>(start.Get("mechanisms"));
            Assert.Equal("PLAIN", Encoding.UTF8.GetString(mechanisms));
            var locales = Assert.IsType<byte[]>(start.Get("locales"));
            Assert.Equal("en_US", Encoding.UTF8.GetString(locales));
            var serverProperties = Assert.IsType<FieldTable>(start.Get("server-properties"));
            Assert.Equal("RedisMQ", (string)serverProperties["product"].Raw!);

            await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
            var tune = await client.ReadMethodAsync(10, 30);
            Assert.Equal((short)WireConnection.DefaultChannelMax, tune.Get("channel-max"));
            Assert.Equal(131072, tune.Get("frame-max"));
            Assert.Equal((short)60, tune.Get("heartbeat"));

            await client.SendAsync(TuneOkFrame(2047, 131072, 60));
            await client.SendAsync(OpenFrame("/"));
            var openOk = await client.ReadMethodAsync(10, 41);
            Assert.Equal("", openOk.Get("known-hosts"));
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    // ---------- (b) bad password → connection.close(access-refused) ----------

    [Fact]
    public async Task Bad_password_closes_with_access_refused()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await client.SendAsync(ProtocolHeaderBytes);
            _ = await client.ReadMethodAsync(10, 10); // connection.start
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "wrongpassword")));

            (ushort code, string text) close = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.AccessRefused, close.code);
            Assert.StartsWith("ACCESS_REFUSED", close.text);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    // ---------- (c) unknown vhost → connection.close(invalid-path) ----------

    [Fact]
    public async Task Unknown_vhost_closes_with_invalid_path()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
            _ = await client.ReadMethodAsync(10, 30); // connection.tune
            await client.SendAsync(TuneOkFrame(2047, 131072, 60));
            await client.SendAsync(OpenFrame("/nope"));

            (ushort code, string text) close = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.InvalidPath, close.code);
            Assert.StartsWith("INVALID_PATH", close.text);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    // ---------- (d) malformed frame-end → close with frame-error ----------

    [Fact]
    public async Task Malformed_frame_end_closes_with_frame_error()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));

            var evil = TuneOkFrame(2047, 131072, 60);
            evil[^1] = 0x2E; // corrupt the frame-end octet (must be 0xCE)
            await client.SendAsync(evil);

            // Per-batch decode-abort (see the file header and the helper below):
            // the close arrives as the first server method when the corrupt frame
            // shares the start-ok's decode batch, or after the answered Tune when
            // the batches are separate. The close itself is the asserted contract.
            (ushort code, string text) close = await ReadCloseAllowingPriorTuneAsync(client);
            Assert.Equal(AmqpConstants.FrameError, close.code);
            Assert.StartsWith("FRAME_ERROR", close.text);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    // ---------- (e) frame larger than negotiated frame-max → close ----------

    [Fact]
    public async Task Oversized_frame_closes_with_frame_error()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));

            // Header-only oversized frame: declared payload 0x40000 > the 131072 offer.
            // The frame decoder rejects it from the size field alone, so no payload
            // bytes need to be sent (the server must never wait for or buffer them).
            var header = new ByteWriter();
            header.WriteOctet(AmqpFrame.FrameMethod);
            header.WriteUShort(0);
            header.WriteLong(0x40000);
            header.WriteOctet(AmqpFrame.FrameEnd);
            await client.SendAsync(header.ToArray());

            // Same per-batch decode-abort tolerance as scenario (d): the oversized
            // frame and the start-ok may share a decode batch (close first) or not
            // (tune-then-close).
            (ushort code, string text) close = await ReadCloseAllowingPriorTuneAsync(client);
            Assert.Equal(AmqpConstants.FrameError, close.code);
            Assert.StartsWith("FRAME_ERROR", close.text);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    // ---------- (f) unknown class/method → syntax-error; dialect method outside M0 → not-implemented ----------

    [Fact]
    public async Task Unknown_method_closes_with_syntax_error()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
            _ = await client.ReadMethodAsync(10, 30); // tune: the start-ok was itself legal
            await client.SendAsync(TuneOkFrame(2047, 131072, 60));
            await client.SendAsync(MethodFrame(0, classId: 999, methodId: 10, args: []));

            (ushort code, string text) close = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.SyntaxError, close.code);
            Assert.StartsWith("SYNTAX_ERROR", close.text);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Registered_method_outside_the_connection_set_closes_with_not_implemented()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
            _ = await client.ReadMethodAsync(10, 30); // tune: the start-ok was itself legal
            await client.SendAsync(TuneOkFrame(2047, 131072, 60));
            await client.SendAsync(MethodFrame(0, 90, 10, [])); // tx.select (90, 10)

            (ushort code, string text) close = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.NotImplemented, close.code);
            Assert.StartsWith("NOT_IMPLEMENTED", close.text);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    // ---------- TuneOk frame-max below the 4096 minimum → not_allowed (review ruling) ----------

    [Fact]
    public async Task TuneOk_frame_max_below_the_minimum_closes_with_not_allowed()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
            _ = await client.ReadMethodAsync(10, 30);
            await client.SendAsync(TuneOkFrame(2047, 2048, 60)); // declared 2048 < 4096

            (ushort code, string text) close = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.NotAllowed, close.code);
            Assert.StartsWith("NOT_ALLOWED", close.text);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task TuneOk_frame_max_exactly_the_minimum_is_accepted()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
            _ = await client.ReadMethodAsync(10, 30);

            // The boundary value itself is legal: min(131072 offer, 4096 client) is
            // adopted (nothing clamped, nothing refused); heartbeat 0 keeps the test
            // free of watchdog timing entirely.
            await client.SendAsync(TuneOkFrame(2047, AmqpFrame.FrameMinSize, 0));
            await client.SendAsync(OpenFrame("/"));
            _ = await client.ReadMethodAsync(10, 41); // connection.open-ok
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Theory]
    [InlineData((short)-1, 131072, (short)60)]
    [InlineData((short)2047, -1, (short)60)]
    [InlineData((short)2047, 131072, (short)-1)]
    public async Task TuneOk_negative_values_close_with_syntax_error(
        short channelMax,
        int frameMax,
        short heartbeat)
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
            _ = await client.ReadMethodAsync(10, 30);
            await client.SendAsync(TuneOkFrameRaw(channelMax, frameMax, heartbeat));

            var (code, text) = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.SyntaxError, code);
            Assert.Equal(
                "SYNTAX_ERROR - connection.tune-ok values must be non-negative",
                text);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    // ---------- (h) client connection.close → close-ok and drain ----------

    // ---------- channel-max negotiation (RabbitMQ validate_negotiated_integer_value) ----------

    [Fact]
    public async Task Tune_offers_the_configured_channel_max()
    {
        var options = NewOptions();
        options.ChannelMax = 7;
        var (server, client) = SpawnServer(options);
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
            var tune = await client.ReadMethodAsync(10, 30);
            Assert.Equal((short)7, tune.Get("channel-max"));
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task TuneOk_channel_max_above_the_offer_closes_with_not_allowed()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
            _ = await client.ReadMethodAsync(10, 30);
            await client.SendAsync(TuneOkFrame(2048, 131072, 0)); // offer is 2047

            (ushort code, string text) close = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.NotAllowed, close.code);
            Assert.Equal(
                "NOT_ALLOWED - negotiated channel-max = 2048 is higher than the maximum allowed value (2047)",
                close.text);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task TuneOk_zero_channel_max_is_above_a_finite_offer()
    {
        // RabbitMQ's rule: a server-side nonzero channel_max treats a client 0
        // ("no limit") as a negotiation failure, not as "adopt the offer".
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
            _ = await client.ReadMethodAsync(10, 30);
            await client.SendAsync(TuneOkFrame(0, 131072, 0));

            (ushort code, string text) close = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.NotAllowed, close.code);
            Assert.Equal(
                "NOT_ALLOWED - negotiated channel-max = 0 (no limit) is higher than the maximum allowed value (2047)",
                close.text);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task TuneOk_channel_max_below_the_offer_is_adopted()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
            _ = await client.ReadMethodAsync(10, 30);
            await client.SendAsync(TuneOkFrame(3, 131072, 0));
            await client.SendAsync(OpenFrame("/"));
            _ = await client.ReadMethodAsync(10, 41); // connection.open-ok
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task TuneOk_zero_channel_max_is_accepted_when_the_offer_has_no_limit()
    {
        var options = NewOptions();
        options.ChannelMax = 0; // broker imposes no limit
        var (server, client) = SpawnServer(options);
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
            _ = await client.ReadMethodAsync(10, 30);
            await client.SendAsync(TuneOkFrame(0, 131072, 0));
            await client.SendAsync(OpenFrame("/"));
            _ = await client.ReadMethodAsync(10, 41); // connection.open-ok
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Client_close_yields_close_ok_and_drain()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await HandshakeAsync(client, heartbeatTuneOk: 60);
            _ = await client.ReadMethodAsync(10, 41); // connection.open-ok

            await client.SendAsync(
                MethodFrame(0, 10, 50, CloseArgsBytes(200, "hello")));
            _ = await client.ReadMethodAsync(10, 51); // connection.close-ok

            // The drain: the transport ends cleanly, with no further frames shoved at
            // the client after close-ok.
            await client.CompleteWriterAsync();
            Assert.False(await client.PeekUnexpectedFrameAsync(TimeSpan.FromMilliseconds(200)));
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    // ---------- (g) TuneOk heartbeat 0 disables the watchdog ----------

    [Fact]
    public async Task TuneOk_heartbeat_zero_disables_the_watchdog()
    {
        var options = NewOptions();
        options.Heartbeat = 1; // advertised; any (buggy) watchdog would kill after ~2 s of silence
        var (server, client) = SpawnServer(options);
        try
        {
            await HandshakeAsync(client, heartbeatTuneOk: 0);
            _ = await client.ReadMethodAsync(); // connection.open-ok (tune's heartbeat checked inside)

            await Task.Delay(2_500, TestContext.Current.CancellationToken); // silence, well past the 2 s silence window of the offered 1 s

            // The connection must still be alive: the close is answered, not dropped.
            await client.SendAsync(
                MethodFrame(0, 10, 50, CloseArgsBytes(200, "keeping alive")));
            _ = await client.ReadMethodAsync(10, 51); // connection.close-ok
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    // ---------- server shutdown ends live connections promptly (review ruling) ----------

    [Fact]
    public async Task StopAsync_completes_promptly_and_the_client_sees_Eof()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10); // live connection mid-handshake

            // A heartbeat-0 idle connection used to make this hang forever (the stop
            // token was not threaded into the connection); WaitAsync bounds it.
            await server.StopAsync().WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

            // The wire-kill parity: the transport ends quietly, no close frame —
            // the client's read drains to EOF instead of hanging.
            Assert.True(
                await client.WaitForEofAsync(TimeSpan.FromSeconds(5)),
                "the transport must end with EOF once the server stops");
        }
        finally
        {
            await client.DisposeAsync(); // server already stopped; ShakeDown would no-op it
        }
    }

    // ---------- public constructor and protocol edge paths ----------

    [Fact]
    public async Task Public_constructor_drives_a_plaintext_connection_through_handshake_and_close()
    {
        var options = NewOptions();
        var engine = new InMemoryEngine(options.Vhosts);
        var pair = TransportPair.Create();
        var connection = new WireConnection(options, engine, pair.TransportServer, connectionId: "public-conn");
        var client = new WireClient(pair.TransportClient);
        try
        {
            var run = connection.RunAsync(TestContext.Current.CancellationToken);
            await HandshakeAsync(client, heartbeatTuneOk: 60);
            _ = await client.ReadMethodAsync(10, 41); // connection.open-ok

            await client.SendAsync(MethodFrame(0, 10, 50, CloseArgsBytes(200, "bye")));
            _ = await client.ReadMethodAsync(10, 51); // connection.close-ok
            await run.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

            Assert.Same(engine, connection.Routes);
        }
        finally
        {
            await client.DisposeAsync();
            await connection.DisposeAsync(); // second dispose is a no-op
        }
    }

    [Fact]
    public async Task Disposing_a_wire_connection_ends_its_run_with_the_error_reason()
    {
        var options = NewOptions();
        var engine = new InMemoryEngine(options.Vhosts);
        var pair = TransportPair.Create();
        var connection = new WireConnection(
            options, engine, pair.TransportServer, connectionId: "dispose-conn");
        var client = new WireClient(pair.TransportClient);
        try
        {
            var run = connection.RunAsync(TestContext.Current.CancellationToken);
            await HandshakeAsync(client, heartbeatTuneOk: 60);
            _ = await client.ReadMethodAsync(10, 41);

            // Disposing stops the connection without the caller's token being cancelled.
            await connection.DisposeAsync();
            await run.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            Assert.True(
                await client.WaitForEofAsync(TimeSpan.FromSeconds(3)),
                "disposing the connection should complete the transport");
        }
        finally
        {
            await client.DisposeAsync();
            await connection.DisposeAsync();
        }
    }

    [Fact]
    public async Task Dispatch_in_server_closing_state_rejects_another_connection_method()
    {
        var options = NewOptions();
        using var engine = new InMemoryEngine(options.Vhosts);
        var pair = TransportPair.Create();
        var connection = new WireConnection(options, engine, pair.TransportServer, "closing-dispatch");
        var stateField = typeof(WireConnection).GetField("_state", BindingFlags.Instance | BindingFlags.NonPublic)!;
        stateField.SetValue(connection, Enum.Parse(stateField.FieldType, "ClosingByServer"));
        var dispatch = typeof(WireConnection).GetMethod(
            "DispatchConnectionMethodAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var schema = Assert.IsType<MethodSchema>(MethodRegistry.Schema(10, 11));

        var result = (Task<bool>)dispatch.Invoke(
            connection,
            [(ushort)11, NewMethod("connection.start-ok"), schema, TestContext.Current.CancellationToken])!;

        Assert.False(await result);
        await connection.DisposeAsync();
        await pair.TransportClient.CompleteAsync();
    }

    [Fact]
    public void Method_factory_reports_a_missing_registry_entry()
    {
        var factory = typeof(WireConnection).GetMethod("Method", BindingFlags.Static | BindingFlags.NonPublic)!;

        var failure = Assert.Throws<TargetInvocationException>(
            () => factory.Invoke(null, [null, "missing.method"]));

        Assert.IsType<AmqpEncodeException>(failure.InnerException);
    }

    [Fact]
    public async Task Confirm_entry_swallows_a_write_failure_after_transport_shutdown()
    {
        var options = NewOptions();
        using var engine = new InMemoryEngine(options.Vhosts);
        var pair = TransportPair.Create();
        var connection = new WireConnection(options, engine, pair.TransportServer, "confirm-after-stop");
        var channel = new ChannelContext(1, "/", engine, connection);
        var channelState = typeof(ChannelContext).GetField(
            "_state", BindingFlags.Instance | BindingFlags.NonPublic)!;
        channelState.SetValue(channel, Enum.Parse(channelState.FieldType, "Running"));
        var channels = Assert.IsType<ConcurrentDictionary<ushort, ChannelContext>>(
            typeof(WireConnection).GetField("_channels", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(connection));
        Assert.True(channels.TryAdd(1, channel));
        await connection.DisposeAsync();
        var confirm = new PendingConfirm(channel, 1, 1, Array.Empty<EnqueueReceipt>(), null);
        var process = typeof(WireConnection).GetMethod(
            "ProcessConfirmEntryAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

        await (Task)process.Invoke(connection, [confirm, TestContext.Current.CancellationToken])!;

        await pair.TransportClient.CompleteAsync();
    }

    [Fact]
    public async Task Confirm_cleanup_observes_faulted_loop_and_releases_slots_best_effort()
    {
        var options = NewOptions();
        using var engine = new InMemoryEngine(options.Vhosts);
        var pair = TransportPair.Create();
        var connection = new WireConnection(options, engine, pair.TransportServer, "confirm-cleanup");
        var slots = new SemaphoreSlim(0, int.MaxValue);
        typeof(WireConnection).GetField("_confirmSlots", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(connection, slots);
        typeof(WireConnection).GetField("_confirmLoop", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(connection, Task.FromException(new InvalidOperationException("confirm loop failed")));
        var releaseSlots = typeof(WireConnection).GetMethod(
            "ReleaseConfirmSlots", BindingFlags.Instance | BindingFlags.NonPublic)!;
        releaseSlots.Invoke(connection, null);
        releaseSlots.Invoke(connection, null);
        releaseSlots.Invoke(connection, null);
        slots.Dispose();
        releaseSlots.Invoke(connection, null);
        var observeLoop = typeof(WireConnection).GetMethod(
            "ObserveConfirmLoopAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

        await (Task)observeLoop.Invoke(connection, null)!;
        await connection.DisposeAsync();
        await pair.TransportClient.CompleteAsync();
    }

    [Fact]
    public async Task Run_exception_maps_an_io_failure_to_error_close_reason()
    {
        var options = NewOptions();
        using var engine = new InMemoryEngine(options.Vhosts);
        var pair = TransportPair.Create();
        var connection = new WireConnection(options, engine, pair.TransportServer, "io-close-reason");
        var handleException = typeof(WireConnection).GetMethod(
            "HandleRunExceptionAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

        await (Task)handleException.Invoke(
            connection,
            [new IOException("transport failed"), CancellationToken.None, CancellationToken.None])!;

        Assert.Equal(
            "error",
            typeof(WireConnection).GetField("_closeReason", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(connection));
        await connection.DisposeAsync();
        await pair.TransportClient.CompleteAsync();
    }

    [Fact]
    public async Task Unknown_channel_outcome_is_rejected_without_writing()
    {
        var options = NewOptions();
        using var engine = new InMemoryEngine(options.Vhosts);
        var pair = TransportPair.Create();
        var connection = new WireConnection(options, engine, pair.TransportServer, "unknown-channel-outcome");
        var dispatch = typeof(WireConnection).GetMethod(
            "DispatchChannelOutcomeAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

        var result = (Task<bool>)dispatch.Invoke(
            connection, [(ushort)1, null, null, CancellationToken.None])!;

        Assert.False(await result);
        await connection.DisposeAsync();
        await pair.TransportClient.CompleteAsync();
    }

    [Fact]
    public async Task Frame_loop_returns_after_a_canceled_completed_read()
    {
        var options = NewOptions();
        using var engine = new InMemoryEngine(options.Vhosts);
        var transport = new TransportSide(
            new CanceledCompletedPipeReader(), PipeWriter.Create(Stream.Null));
        var connection = new WireConnection(options, engine, transport, "frame-loop-eof");
        var runFrameLoop = typeof(WireConnection).GetMethod(
            "RunFrameLoopAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

        await (Task)runFrameLoop.Invoke(connection, [TestContext.Current.CancellationToken])!;

        await connection.DisposeAsync();
    }

    [Fact]
    public async Task Close_wait_returns_when_a_completed_stream_contains_only_a_heartbeat()
    {
        var options = NewOptions();
        using var engine = new InMemoryEngine(options.Vhosts);
        var pipe = new Pipe();
        pipe.Writer.Write(new byte[] { AmqpFrame.FrameHeartbeat, 0, 0, 0, 0, 0, 0, AmqpFrame.FrameEnd });
        pipe.Writer.Complete();
        var transport = new TransportSide(pipe.Reader, PipeWriter.Create(Stream.Null));
        var connection = new WireConnection(options, engine, transport, "close-wait-heartbeat-eof");
        var waitForClose = typeof(WireConnection).GetMethod(
            "WaitForCloseOkAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

        await (Task)waitForClose.Invoke(connection, [TestContext.Current.CancellationToken])!;

        await connection.DisposeAsync();
    }

    [Fact]
    public async Task Unknown_frame_type_is_ignored_by_the_dispatch_fallback()
    {
        var options = NewOptions();
        using var engine = new InMemoryEngine(options.Vhosts);
        var pair = TransportPair.Create();
        var connection = new WireConnection(options, engine, pair.TransportServer, "unknown-frame-type");
        var handleFrame = typeof(WireConnection).GetMethod(
            "HandleFrameAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

        var result = (Task<bool>)handleFrame.Invoke(
            connection,
            [new AmqpFrame(99, 0, ReadOnlyMemory<byte>.Empty), TestContext.Current.CancellationToken])!;

        Assert.False(await result);
        await connection.DisposeAsync();
        await pair.TransportClient.CompleteAsync();
    }

    [Fact]
    public async Task Server_close_reply_stops_cleanly_when_cancelled_mid_write()
    {
        var options = NewOptions();
        using var engine = new InMemoryEngine(options.Vhosts);
        var pair = TransportPair.Create();
        var connection = new WireConnection(options, engine, pair.TransportServer, "close-cancelled");
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        var close = typeof(WireConnection).GetMethod(
            "SendCloseReplyThenCompleteAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

        await (Task)close.Invoke(
            connection,
            [AmqpConstants.InternalError, "cancelled", cancellation.Token])!;

        await connection.DisposeAsync();
        await pair.TransportClient.CompleteAsync();
    }

    [Fact]
    public async Task Mismatched_protocol_header_receives_the_server_header_and_closes()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await client.SendAsync("AMQP\x00\x00\x00\x00"u8.ToArray());

            var reply = await client.ReadRawAsync(ProtocolHeaderBytes.Length);
            Assert.Equal(ProtocolHeaderBytes, reply);
            Assert.True(
                await client.WaitForEofAsync(TimeSpan.FromSeconds(3)),
                "the mismatched header should end the transport after the version reply");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Peer_vanishing_mid_protocol_header_ends_the_connection_without_a_reply()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await client.SendAsync("AMQP"u8.ToArray());
            await client.CompleteWriterAsync();

            Assert.True(
                await client.WaitForEofAsync(TimeSpan.FromSeconds(3)),
                "a peer that closes after a partial header should end cleanly");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Theory]
    [InlineData("AMQPLAIN")]
    [InlineData("PLAIN")]
    public async Task Non_plain_or_malformed_start_ok_closes_with_access_refused(string mechanism)
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);

            var response = mechanism == "PLAIN"
                ? "not-a-three-part-plain-response"u8.ToArray()
                : PlainResponse("guest", "guest");
            await client.SendAsync(StartOkFrame(response, mechanism));

            (ushort code, string text) close = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.AccessRefused, close.code);
            Assert.Equal(
                "ACCESS_REFUSED - Login was refused using authentication mechanism PLAIN. For details see the broker logfile.",
                close.text);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Theory]
    [InlineData("AwaitStartOk")]
    [InlineData("AwaitTuneOk")]
    [InlineData("AwaitOpen")]
    [InlineData("Serving")]
    public async Task Connection_method_out_of_state_closes_with_unexpected_frame(string state)
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);

            string methodName;
            if (state == "AwaitStartOk")
            {
                await client.SendAsync(TuneOkFrame(2047, 131072, 0));
                methodName = "connection.tune-ok";
            }
            else
            {
                await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
                _ = await client.ReadMethodAsync(10, 30);
                if (state == "AwaitTuneOk")
                {
                    await client.SendAsync(OpenFrame("/"));
                    methodName = "connection.open";
                }
                else
                {
                    await client.SendAsync(TuneOkFrame(2047, 131072, 0));
                    if (state == "AwaitOpen")
                    {
                        await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
                        methodName = "connection.start-ok";
                    }
                    else
                    {
                        await client.SendAsync(OpenFrame("/"));
                        _ = await client.ReadMethodAsync(10, 41);
                        await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
                        methodName = "connection.start-ok";
                    }
                }
            }

            (ushort code, string text) close = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.UnexpectedFrame, close.code);
            Assert.Equal(
                $"UNEXPECTED_FRAME - {methodName} is not expected in state {state}",
                close.text);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Theory]
    [InlineData("AwaitStartOk")]
    [InlineData("AwaitTuneOk")]
    [InlineData("AwaitOpen")]
    public async Task Client_close_during_the_handshake_yields_close_ok(string state)
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            if (state != "AwaitStartOk")
            {
                await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
                _ = await client.ReadMethodAsync(10, 30);
            }

            if (state == "AwaitOpen")
            {
                await client.SendAsync(TuneOkFrame(2047, 131072, 0));
            }

            await client.SendAsync(MethodFrame(0, 10, 50, CloseArgsBytes(200, "bye")));
            _ = await client.ReadMethodAsync(10, 51); // connection.close-ok
            Assert.True(await client.WaitForEofAsync(TimeSpan.FromSeconds(3)));
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Theory]
    [InlineData((ushort)0, (ushort)10, (ushort)40, "connection.open")]
    [InlineData((ushort)1, (ushort)20, (ushort)10, "channel.open")]
    public async Task Malformed_method_payload_closes_with_syntax_error(
        ushort channel,
        ushort classId,
        ushort methodId,
        string methodName)
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await HandshakeAsync(client, heartbeatTuneOk: 60);
            _ = await client.ReadMethodAsync(10, 41);

            await client.SendAsync(MethodFrame(channel, classId, methodId, []));

            var (code, text) = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.SyntaxError, code);
            Assert.StartsWith(
                $"SYNTAX_ERROR - malformed method payload for {methodName}: ",
                text);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Blocked_unblocked_and_channel_zero_content_frames_are_ignored_while_serving()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await HandshakeAsync(client, heartbeatTuneOk: 60);
            _ = await client.ReadMethodAsync(10, 41);

            var blocked = NewMethod("connection.blocked");
            blocked.Set("reason", "busy");
            await client.SendAsync(MethodFrame(blocked));
            await client.SendAsync(MethodFrame(0, 10, 61, [])); // connection.unblocked
            await client.SendAsync(ContentHeaderFrameOn(0));

            // The connection is still serving: client close is answered normally.
            await client.SendAsync(MethodFrame(0, 10, 50, CloseArgsBytes(200, "bye")));
            _ = await client.ReadMethodAsync(10, 51);
            await client.CompleteWriterAsync();
            Assert.False(await client.PeekUnexpectedFrameAsync(TimeSpan.FromMilliseconds(200)));
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Server_close_wait_skips_heartbeats_and_completes_on_close_ok()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "wrongpassword")));
            (ushort code, string text) close = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.AccessRefused, close.code);
            Assert.StartsWith("ACCESS_REFUSED", close.text);

            await client.SendAsync(HeartbeatFrameOn(0));
            await client.SendAsync(MethodFrame(0, 10, 51, [])); // connection.close-ok

            Assert.True(
                await client.WaitForEofAsync(TimeSpan.FromSeconds(3)),
                "close-ok should finish the server-initiated close");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Server_close_wait_completes_on_a_garbage_frame()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "wrongpassword")));
            (ushort code, _) = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.AccessRefused, code);

            var garbage = ContentHeaderFrameOn(0);
            garbage[^1] = 0x2E; // corrupt the frame-end octet
            await client.SendAsync(garbage);

            Assert.True(
                await client.WaitForEofAsync(TimeSpan.FromSeconds(3)),
                "a malformed frame while closing should complete the transport");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Server_close_wait_completes_on_a_non_close_frame()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "wrongpassword")));
            (ushort code, _) = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.AccessRefused, code);

            await client.SendAsync(HeartbeatFrameOn(0));
            await client.SendAsync(ContentHeaderFrameOn(0));

            Assert.True(
                await client.WaitForEofAsync(TimeSpan.FromSeconds(3)),
                "only a channel-0 method frame is meaningful while closing");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Server_close_wait_completes_when_the_peer_closes_after_a_heartbeat()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "wrongpassword")));
            (ushort code, _) = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.AccessRefused, code);

            await client.SendAsync(HeartbeatFrameOn(0));
            await client.CompleteWriterAsync();

            Assert.True(
                await client.WaitForEofAsync(TimeSpan.FromSeconds(3)),
                "EOF after a heartbeat should complete the closing wait");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Silent_client_is_dropped_after_the_negotiated_heartbeat_silence_window()
    {
        var options = NewOptions();
        options.Heartbeat = 1;
        var (server, client) = SpawnServer(options);
        try
        {
            await SendHeaderAsync(client);
            _ = await client.ReadMethodAsync(10, 10);
            await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
            var tune = await client.ReadMethodAsync(10, 30);
            Assert.Equal((short)1, tune.Get("heartbeat"));
            await client.SendAsync(TuneOkFrame(2047, 131072, 1));
            await client.SendAsync(OpenFrame("/"));
            _ = await client.ReadMethodAsync(10, 41);

            Assert.True(
                await client.WaitForEofAsync(TimeSpan.FromSeconds(5)),
                "a silent client should be dropped at twice the negotiated heartbeat interval");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    // ---------- helpers ----------

    private sealed class CanceledCompletedPipeReader : PipeReader
    {
        private static readonly ReadResult Result = new(ReadOnlySequence<byte>.Empty, true, true);

        public override void AdvanceTo(SequencePosition consumed)
        {
        }

        public override void AdvanceTo(SequencePosition consumed, SequencePosition examined)
        {
        }

        public override void CancelPendingRead()
        {
        }

        public override void Complete(Exception? exception = null)
        {
        }

        public override ValueTask CompleteAsync(Exception? exception = null) => ValueTask.CompletedTask;

        public override ValueTask<ReadResult> ReadAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Result);

        public override bool TryRead(out ReadResult result)
        {
            result = Result;
            return true;
        }
    }

    private static BrokerServerOptions NewOptions() => new()
    {
        Users = [BrokerUser.FullAccess("guest", "guest", "/")],
        Vhosts = ["/"],
        FrameMax = 131072,
        Heartbeat = 60,
    };

    /// <summary>The full handshake tuned by the client: it must read the Tune itself,
    /// so the heartbeat field the server offered is verified on the way through.</summary>
    private static async Task HandshakeAsync(WireClient client, ushort heartbeatTuneOk)
    {
        await SendHeaderAsync(client);
        _ = await client.ReadMethodAsync(10, 10); // connection.start
        await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
        var tune = await client.ReadMethodAsync(10, 30);
        Assert.Equal((short)WireConnection.DefaultChannelMax, tune.Get("channel-max"));
        Assert.Equal(131072, tune.Get("frame-max"));
        if (heartbeatTuneOk == 0)
        {
            // The server still offers its configured heartbeat; only TuneOk opts out.
            Assert.Equal((short)1, tune.Get("heartbeat"));
        }
        else
        {
            Assert.Equal((short)heartbeatTuneOk, tune.Get("heartbeat"));
            Assert.Equal((short)60, tune.Get("heartbeat"));
        }

        await client.SendAsync(TuneOkFrame(2047, 131072, heartbeatTuneOk));
        await client.SendAsync(OpenFrame("/"));
    }

    // ---------- evil-client wire helpers (raw frames, codec-built payloads) ----------

    /// <summary>Bytes of the AMQP 0-9-1 protocol header: "AMQP" + 0x00 0x00 0x09 0x01.</summary>
    private static byte[] ProtocolHeaderBytes => "AMQP\x00\x00\x09\x01"u8.ToArray();

    private static Task SendHeaderAsync(WireClient client) => client.SendAsync(ProtocolHeaderBytes);

    private static byte[] PlainResponse(string username, string password)
    {
        // PLAIN: authzid NUL authcid NUL password (authzid empty for the broker).
        return Encoding.UTF8.GetBytes($"\0{username}\0{password}");
    }

    private static byte[] StartOkFrame(byte[] plainResponse, string mechanism = "PLAIN")
    {
        var clientProperties = new FieldTable(
        [
            new("product", FieldValue.From("evil-client")),
        ]);
        var method = NewMethod("connection.start-ok");
        method.Set("client-properties", clientProperties);
        method.Set("mechanism", mechanism);
        method.Set("response", plainResponse);
        method.Set("locale", "en_US");
        return MethodFrame(method);
    }

    private static byte[] TuneOkFrame(ushort channelMax, uint frameMax, ushort heartbeat) =>
        TuneOkFrameRaw((short)channelMax, (int)frameMax, (short)heartbeat);

    private static byte[] TuneOkFrameRaw(short channelMax, int frameMax, short heartbeat)
    {
        var method = NewMethod("connection.tune-ok");
        method.Set("channel-max", channelMax);
        method.Set("frame-max", frameMax);
        method.Set("heartbeat", heartbeat);
        return MethodFrame(method);
    }

    private static byte[] OpenFrame(string vhost)
    {
        var method = NewMethod("connection.open");
        method.Set("virtual-host", vhost);
        method.Set("capabilities", "");
        method.Set("insist", false);
        return MethodFrame(method);
    }

    private static byte[] MethodFrame(AmqpMethod method)
    {
        // The frame payload is class-id + method-id + arguments: MethodCodec writes the
        // whole payload (ids first), so the frame is assembled from the same bytes with
        // the id prefix sliced off under the caller's knobs.
        var payloadWriter = new ByteWriter();
        MethodCodec.WriteMethod(ref payloadWriter, method);
        var payload = payloadWriter.ToArray();
        var frame = new ByteWriter();
        FrameWriter.WriteMethod(ref frame, 0, method.ClassId, method.MethodId, payload.AsSpan(4));
        return frame.ToArray();
    }

    private static byte[] MethodFrame(ushort channel, ushort classId, ushort methodId, byte[] args)
    {
        var frame = new ByteWriter();
        FrameWriter.WriteMethod(ref frame, channel, classId, methodId, args);
        return frame.ToArray();
    }

    private static byte[] MethodFrameOn(ushort channel, AmqpMethod method)
    {
        var payloadWriter = new ByteWriter();
        MethodCodec.WriteMethod(ref payloadWriter, method);
        var payload = payloadWriter.ToArray();
        var frame = new ByteWriter();
        FrameWriter.WriteMethod(ref frame, channel, method.ClassId, method.MethodId, payload.AsSpan(4));
        return frame.ToArray();
    }

    private static AmqpMethod ChannelOpenFrame() => NewMethod("channel.open");

    private static AmqpMethod QueueDeclareFrame(
        ushort channel,
        string queue,
        bool passive = false,
        bool durable = false)
    {
        var method = NewMethod("queue.declare");
        method.Set("ticket", (short)0);
        method.Set("queue", queue);
        method.Set("passive", passive);
        method.Set("durable", durable);
        method.Set("exclusive", false);
        method.Set("auto-delete", false);
        method.Set("nowait", false);
        method.Set("arguments", new FieldTable());
        return method;
    }

    private static byte[] ContentHeaderFrameOn(ushort channel)
    {
        var frame = new ByteWriter();
        FrameWriter.WriteContentHeader(ref frame, channel, classId: 60, bodySize: 0, new ContentProperties());
        return frame.ToArray();
    }

    private static byte[] HeartbeatFrameOn(ushort channel)
    {
        var frame = new ByteWriter();
        frame.WriteOctet(AmqpFrame.FrameHeartbeat);
        frame.WriteUShort(channel);
        frame.WriteLong(0);
        frame.WriteOctet(AmqpFrame.FrameEnd);
        return frame.ToArray();
    }

    /// <summary>connection.close arguments from the registry's field order:
    /// reply-code(short), reply-text(shortstr), class-id(short), method-id(short).</summary>
    private static byte[] CloseArgsBytes(ushort replyCode, string replyText, ushort classId = 0, ushort methodId = 0)
    {
        var args = new ByteWriter();
        args.WriteShort((short)replyCode);
        args.WriteShortstr(replyText);
        args.WriteShort((short)classId);
        args.WriteShort((short)methodId);
        return args.ToArray();
    }

    private static AmqpMethod NewMethod(string name) => MethodRegistry.TryGetByName(name, out var schema)
            ? new AmqpMethod(schema!)
            : throw new InvalidOperationException($"Registry is missing {name} (Task 3 guarantee)");

    /// <summary>Reads the next method the server writes, asserting it is the
    /// connection.close hard-error/close reply (channel 0, class 10 method 50).</summary>
    private static async Task<(ushort Code, string Text)> ReadConnectionCloseAsync(WireClient client)
    {
        var close = await client.ReadMethodAsync(10, 50);
        return (
            (ushort)(short)close.Get("reply-code")!, // wire type is short-int, always positive here
            (string)close.Get("reply-text")!);
    }

    /// <summary>The connection.close for an injected hard error, draining at most one
    /// interleaved connection.tune: when the illegal frame is injected right after a
    /// legal method, the per-batch decode-abort rule (see the file header) lets wire
    /// scheduling — not protocol — decide whether that legal method is answered
    /// (tune, then close) or swallowed by the aborted batch (close as the first
    /// method). Used by the frame-error scenarios; sequences where the close is the
    /// direct reply keep the strict <see cref="ReadConnectionCloseAsync"/>.</summary>
    private static async Task<(ushort Code, string Text)> ReadCloseAllowingPriorTuneAsync(WireClient client)
    {
        var close = await client.ReadMethodAsync();
        if (close.ClassId == 10 && close.MethodId == 30)
        {
            close = await client.ReadMethodAsync(); // the schedule-coupled Tune; now expect the close
        }

        Assert.Equal((ushort)10, close.ClassId);
        Assert.Equal((ushort)50, close.MethodId);
        return (
            (ushort)(short)close.Get("reply-code")!,
            (string)close.Get("reply-text")!);
    }

    /// <summary>Stops the server and disposes the client, so a failing FSM scenario never
    /// dangles past the assertion.</summary>
    private static async Task ShakeDownAsync(AmqpBrokerServer server, WireClient client)
    {
        await client.DisposeAsync();
        await server.StopAsync();
    }

    // ---------- handshake timeout ----------

    [Fact]
    public async Task A_client_that_never_sends_the_header_is_closed_by_the_handshake_timeout()
    {
        var options = NewOptions();
        options.HandshakeTimeout = TimeSpan.FromMilliseconds(100);
        var (server, client) = SpawnServer(options);
        try
        {
            Assert.True(
                await client.WaitForEofAsync(TimeSpan.FromSeconds(3)),
                "the silent connection should be dropped by the handshake timeout");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task A_client_that_stalls_after_the_protocol_header_is_closed_by_the_handshake_timeout()
    {
        var options = NewOptions();
        options.HandshakeTimeout = TimeSpan.FromMilliseconds(100);
        var (server, client) = SpawnServer(options);
        try
        {
            await SendHeaderAsync(client);
            Assert.True(
                await client.WaitForEofAsync(TimeSpan.FromSeconds(3)),
                "the handshake deadline must cover start-ok through open-ok, not just the header");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task The_handshake_timeout_is_disarmed_once_the_connection_serves()
    {
        var options = NewOptions();
        options.HandshakeTimeout = TimeSpan.FromMilliseconds(200);
        var (server, client) = SpawnServer(options);
        try
        {
            await HandshakeAsync(client, heartbeatTuneOk: 60);
            _ = await client.ReadMethodAsync(10, 41); // connection.open-ok: now Serving
            Assert.False(
                await client.WaitForEofAsync(TimeSpan.FromMilliseconds(500)),
                "an authenticated connection must outlive the handshake deadline");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task A_client_that_completes_the_handshake_before_the_timeout_is_not_closed()
    {
        var options = NewOptions();
        options.HandshakeTimeout = TimeSpan.FromSeconds(5);
        var (server, client) = SpawnServer(options);
        try
        {
            await HandshakeAsync(client, heartbeatTuneOk: 60);
            Assert.False(await client.WaitForEofAsync(TimeSpan.FromMilliseconds(250)));
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    // ---------- connection cap ----------

    [Fact]
    public async Task A_connection_above_max_connections_is_refused_and_the_slot_is_released()
    {
        var options = NewOptions();
        options.MaxConnections = 1;
        var listener = new QueueConnectionListener();
        var server = new AmqpBrokerServer(options, new InMemoryEngine(options.Vhosts), listener);

        var firstPair = TransportPair.Create();
        var first = new WireClient(firstPair.TransportClient);
        var refusedPair = TransportPair.Create();
        var refused = new WireClient(refusedPair.TransportClient);
        var nextPair = TransportPair.Create();
        var next = new WireClient(nextPair.TransportClient);
        await server.StartAsync();
        try
        {
            listener.Enqueue(firstPair);
            await HandshakeAsync(first, heartbeatTuneOk: 60);

            listener.Enqueue(refusedPair);
            Assert.True(
                await refused.WaitForEofAsync(TimeSpan.FromSeconds(3)),
                "the connection above MaxConnections should be dropped");

            await first.DisposeAsync();
            await WaitUntilAsync(
                () => server.GetHealth().ActiveConnections == 0,
                TimeSpan.FromSeconds(3));

            listener.Enqueue(nextPair);
            await HandshakeAsync(next, heartbeatTuneOk: 60);
        }
        finally
        {
            await refused.DisposeAsync();
            await next.DisposeAsync();
            await server.StopAsync();
        }
    }

    [Fact]
    public async Task A_refused_connection_is_logged()
    {
        var options = NewOptions();
        options.MaxConnections = 1;
        var listener = new QueueConnectionListener();
        var sink = new ListLogSink();
        var server = new AmqpBrokerServer(
            options,
            new InMemoryEngine(options.Vhosts),
            listener,
            new BrokerDiagnostics(null, sink));

        var firstPair = TransportPair.Create();
        var first = new WireClient(firstPair.TransportClient);
        var refusedPair = TransportPair.Create();
        var refused = new WireClient(refusedPair.TransportClient);
        await server.StartAsync();
        try
        {
            listener.Enqueue(firstPair);
            await HandshakeAsync(first, heartbeatTuneOk: 60);
            listener.Enqueue(refusedPair);

            Assert.True(await refused.WaitForEofAsync(TimeSpan.FromSeconds(3)));
            Assert.Contains(sink.Entries, entry => entry.Event == BrokerLogEvent.ConnectionRefused);
        }
        finally
        {
            await first.DisposeAsync();
            await refused.DisposeAsync();
            await server.StopAsync();
        }
    }

    [Fact]
    public async Task Partial_protocol_header_split_across_reads_still_hands_off()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await client.SendAsync("AMQP"u8.ToArray());
            await Task.Delay(50, TestContext.Current.CancellationToken);
            await client.SendAsync([0x00, 0x00, 0x09, 0x01]);

            var start = await client.ReadMethodAsync(10, 10);
            Assert.Equal((byte)0, start.Get("version-major"));
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Oversized_queue_not_found_reply_text_closes_with_internal_error()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await HandshakeAsync(client, heartbeatTuneOk: 60);
            _ = await client.ReadMethodAsync(10, 41); // open-ok
            await client.SendAsync(MethodFrameOn(1, ChannelOpenFrame()));
            _ = await client.ReadMethodAsync(20, 11); // channel.open-ok

            var veryLongQueue = new string('q', 250);
            await client.SendAsync(MethodFrameOn(
                1, QueueDeclareFrame(1, veryLongQueue, passive: true)));

            (ushort code, string text) = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.InternalError, code);
            Assert.StartsWith("INTERNAL_ERROR - ", text);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Hard_error_close_wait_is_cancelled_when_the_server_stops()
    {
        var (server, client) = SpawnServer(NewOptions());
        try
        {
            await HandshakeAsync(client, heartbeatTuneOk: 60);
            _ = await client.ReadMethodAsync(10, 41);

            var garbage = ContentHeaderFrameOn(0);
            garbage[^1] = 0x2E; // corrupt the frame-end octet -> frame-error close
            await client.SendAsync(garbage);

            (ushort code, _) = await ReadConnectionCloseAsync(client);
            Assert.Equal(AmqpConstants.FrameError, code);

            await server.StopAsync();
            Assert.True(
                await client.WaitForEofAsync(TimeSpan.FromSeconds(3)),
                "stopping during the close wait should complete the transport");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Timed_out_channel_sweep_skips_unclaimed_and_retired_contexts()
    {
        var options = NewOptions();
        options.ConsumerTimeout = TimeSpan.FromMilliseconds(50);
        var pair = TransportPair.Create();
        var connection = new WireConnection(
            options, new InMemoryEngine(options.Vhosts), pair.TransportServer, "timeout-sweep");
        try
        {
            var getOrCreate = typeof(WireConnection).GetMethod(
                "GetOrCreateChannel", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var stale = (ChannelContext)getOrCreate.Invoke(connection, [(ushort)1])!;
            var timedOut = (ConcurrentQueue<ChannelContext>)typeof(WireConnection)
                .GetField("_timedOutChannels", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(connection)!;
            timedOut.Enqueue(stale); // still in Starting: the claim is refused

            var expired = (ChannelContext)getOrCreate.Invoke(connection, [(ushort)2])!;
            _ = expired.OnMethod(NewMethod("channel.open"));

            var message = new InMemoryMessage(
                new ContentProperties(), [0x01], string.Empty, "q", 1);
            var unackedType = typeof(ChannelContext).GetNestedType(
                "Unacked", BindingFlags.NonPublic)!;
            var deliveredAt = Stopwatch.GetTimestamp()
                - (long)(TimeSpan.FromSeconds(5).TotalSeconds * Stopwatch.Frequency);
            var entry = Activator.CreateInstance(
                unackedType, [1L, "q", message, deliveredAt])!;
            var unacked = (System.Collections.IDictionary)typeof(ChannelContext)
                .GetField("_unacked", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(expired)!;
            unacked.Add(1L, entry);
            Assert.True(expired.HasExpiredUnacked(options.ConsumerTimeout));

            // Retire the channel from the connection's map, leaving a queued context the
            // pump must discard after claiming it.
            var channels = typeof(WireConnection)
                .GetField("_channels", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(connection)!;
            var tryRemove = channels.GetType().GetMethod(
                "TryRemove", [typeof(ushort), typeof(ChannelContext).MakeByRefType()])!;
            Assert.Equal(true, tryRemove.Invoke(channels, [(ushort)2, null]));
            timedOut.Enqueue(expired);

            var process = typeof(WireConnection).GetMethod(
                "ProcessTimedOutChannelsAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
            await (Task)process.Invoke(connection, [CancellationToken.None])!;

            Assert.Empty(timedOut);
            var claimed = typeof(ChannelContext)
                .GetField("_consumerTimeoutClaimed", BindingFlags.Instance | BindingFlags.NonPublic)!;
            Assert.False((bool)claimed.GetValue(stale)!);
            Assert.True((bool)claimed.GetValue(expired)!);
        }
        finally
        {
            await connection.DisposeAsync();
        }
    }

    [Fact]
    public async Task Disposed_connection_skips_heartbeat_and_consumer_timeout_ticks()
    {
        var pair = TransportPair.Create();
        var connection = new WireConnection(
            NewOptions(), new InMemoryEngine(["/"]), pair.TransportServer, "callback-guard");
        try
        {
            var disposedField = typeof(WireConnection).GetField(
                "_disposed", BindingFlags.Instance | BindingFlags.NonPublic)!;
            disposedField.SetValue(connection, true);

            var onHeartbeat = typeof(WireConnection).GetMethod(
                "OnHeartbeatTimeout", BindingFlags.Instance | BindingFlags.NonPublic)!;
            onHeartbeat.Invoke(connection, [null]);

            var check = typeof(WireConnection).GetMethod(
                "CheckConsumerTimeouts", BindingFlags.Instance | BindingFlags.NonPublic)!;
            check.Invoke(connection, null); // disposed -> early return

            disposedField.SetValue(connection, false);
            var tickField = typeof(WireConnection).GetField(
                "_consumerTimeoutTick", BindingFlags.Instance | BindingFlags.NonPublic)!;
            tickField.SetValue(connection, 1);
            check.Invoke(connection, null); // re-entrant tick -> early return
            Assert.Equal(1, tickField.GetValue(connection));
        }
        finally
        {
            await connection.DisposeAsync();
        }
    }

    [Fact]
    public async Task Confirm_handoff_drops_when_the_pipeline_was_never_started()
    {
        var pair = TransportPair.Create();
        var connection = new WireConnection(
            NewOptions(), new InMemoryEngine(["/"]), pair.TransportServer, "confirm-none");
        try
        {
            using var activity = new Activity("publish-none");
            activity.Start();
            var host = (IChannelDeliveryHost)connection;

            host.EnqueueConfirm(new PendingConfirm(
                null!, 1, 0, Array.Empty<EnqueueReceipt>(), null, Activity: activity));

            Assert.Equal("dropped", activity.GetTagItem("redismq.outcome"));
        }
        finally
        {
            await connection.DisposeAsync();
        }
    }

    [Fact]
    public async Task Confirm_handoff_drops_on_cancel_and_completed_queue_without_leaking_slots()
    {
        var pair = TransportPair.Create();
        var connection = new WireConnection(
            NewOptions(), new InMemoryEngine(["/"]), pair.TransportServer, "confirm-drops");
        try
        {
            var flags = BindingFlags.Instance | BindingFlags.NonPublic;
            var startLoop = typeof(WireConnection).GetMethod("StartConfirmLoop", flags)!;
            startLoop.Invoke(connection, null);

            var slots = (SemaphoreSlim)typeof(WireConnection)
                .GetField("_confirmSlots", flags)!.GetValue(connection)!;
            var capacity = slots.CurrentCount;

            using var canceled = new CancellationTokenSource();
            canceled.Cancel();
            typeof(WireConnection).GetField("_runToken", flags)!
                .SetValue(connection, canceled.Token);

            var host = (IChannelDeliveryHost)connection;
            using var canceledActivity = new Activity("publish-cancelled");
            canceledActivity.Start();
            host.EnqueueConfirm(new PendingConfirm(
                null!, 1, 0, Array.Empty<EnqueueReceipt>(), null, Activity: canceledActivity));
            Assert.Equal("dropped", canceledActivity.GetTagItem("redismq.outcome"));
            Assert.Equal(capacity, slots.CurrentCount);

            startLoop.Invoke(connection, null); // second start is a no-op

            typeof(WireConnection).GetField("_runToken", flags)!
                .SetValue(connection, CancellationToken.None);
            var queue = (Channel<PendingConfirm>)typeof(WireConnection)
                .GetField("_confirmQueue", flags)!.GetValue(connection)!;
            Assert.True(queue.Writer.TryComplete());

            using var closedActivity = new Activity("publish-closed");
            closedActivity.Start();
            host.EnqueueConfirm(new PendingConfirm(
                null!, 1, 0, Array.Empty<EnqueueReceipt>(), null, Activity: closedActivity));
            Assert.Equal("dropped", closedActivity.GetTagItem("redismq.outcome"));
            Assert.Equal(capacity, slots.CurrentCount);
        }
        finally
        {
            await connection.DisposeAsync();
        }
    }

    [Fact]
    public async Task Delivery_write_on_a_completed_transport_is_absorbed()
    {
        var pair = TransportPair.Create();
        var connection = new WireConnection(
            NewOptions(), new InMemoryEngine(["/"]), pair.TransportServer, "write-closed");
        try
        {
            await pair.TransportServer.Writer.CompleteAsync();
            var host = (IChannelDeliveryHost)connection;

            await host.WriteMethodToWireAsync(
                0, NewMethod("connection.close-ok"), CancellationToken.None);
        }
        finally
        {
            await connection.DisposeAsync();
        }
    }

    [Fact]
    public async Task Delivery_write_propagates_cancellation_during_flush()
    {
        using var canceled = new CancellationTokenSource();
        var peer = new Pipe();
        var side = new TransportSide(peer.Reader, new CancelingFlushPipeWriter(canceled));
        var connection = new WireConnection(
            NewOptions(), new InMemoryEngine(["/"]), side, "write-canceled");
        try
        {
            var host = (IChannelDeliveryHost)connection;

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => host.WriteMethodToWireAsync(
                    0, NewMethod("connection.close-ok"), canceled.Token).AsTask());
            Assert.True(canceled.IsCancellationRequested);
        }
        finally
        {
            await connection.DisposeAsync();
        }
    }

    private sealed class CancelingFlushPipeWriter(CancellationTokenSource canceled) : PipeWriter
    {
        public override void Advance(int count)
        {
        }

        public override Memory<byte> GetMemory(int sizeHint = 0) => new byte[Math.Max(sizeHint, 64)];

        public override Span<byte> GetSpan(int sizeHint = 0) => new byte[Math.Max(sizeHint, 64)];

        public override ValueTask<FlushResult> FlushAsync(CancellationToken cancellationToken = default)
        {
            canceled.Cancel();
            return ValueTask.FromException<FlushResult>(new OperationCanceledException(canceled.Token));
        }

        public override void CancelPendingFlush()
        {
        }

        public override void Complete(Exception? exception = null)
        {
        }
    }

    // ---------- test-local pieces (the brief's injected surface) ----------

    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan window)
    {
        var deadline = Environment.TickCount64 + (long)window.TotalMilliseconds;
        while (!condition())
        {
            if (Environment.TickCount64 >= deadline)
            {
                throw new Xunit.Sdk.XunitException(
                    $"condition not met within {window}");
            }

            await Task.Delay(10);
        }
    }

    /// <summary>Hands pairs to the accept loop one at a time, so a test can control
    /// when the next connection arrives (needed to observe a freed slot).</summary>
    private sealed class QueueConnectionListener : IListenerTransport
    {
        private readonly System.Threading.Channels.Channel<TransportPair> _pairs =
            System.Threading.Channels.Channel.CreateUnbounded<TransportPair>();

        public void Enqueue(TransportPair pair) => _pairs.Writer.TryWrite(pair);

        public async ValueTask<TransportSide?> AcceptAsync(CancellationToken cancellationToken = default)
        {
            try
            {
                var pair = await _pairs.Reader.ReadAsync(cancellationToken);
                return pair.TransportServer;
            }
            catch (OperationCanceledException)
            {
                return null; // stopping
            }
        }
    }

    private sealed class ListLogSink : IBrokerLogSink
    {
        public List<BrokerLogEntry> Entries { get; } = [];

        public bool IsEnabled(BrokerLogLevel level) => true;

        public void Log(in BrokerLogEntry entry)
        {
            lock (Entries)
            {
                Entries.Add(entry);
            }
        }
    }

    private sealed class TransportPairConnectionListener(params TransportPair[] pairs) : IListenerTransport
    {
        private int _index;

        public ValueTask<TransportSide?> AcceptAsync(CancellationToken cancellationToken = default)
        {
            if (_index < pairs.Length)
            {
                return ValueTask.FromResult<TransportSide?>(pairs[_index++].TransportServer);
            }

            return ValueTask.FromResult<TransportSide?>(null); // listener closed
        }
    }

    private static (AmqpBrokerServer Server, WireClient Client) SpawnServer(BrokerServerOptions options)
    {
        var pair = TransportPair.Create();
        var server = new AmqpBrokerServer(options, new InMemoryEngine(options.Vhosts), new TransportPairConnectionListener(pair));
        server.StartAsync();
        return (server, new WireClient(pair.TransportClient));
    }

    /// <summary>
    /// The client half of a TransportPair: sends raw byte frames and decodes the real
    /// bytes the broker produces through the FrameDecoder, keeping undecodable partials
    /// across calls exactly as a real socket client would.
    /// </summary>
    private sealed class WireClient(TransportSide side) : IAsyncDisposable
    {
        private byte[] _buffer = new byte[4096]; // accumulating received bytes
        private int _length;
        private readonly Queue<AmqpFrame> _inbox = new();

        public async Task SendAsync(byte[] bytes)
        {
            var writer = side.Writer;
            var span = writer.GetSpan(bytes.Length);
            bytes.AsSpan().CopyTo(span);
            writer.Advance(bytes.Length);
            await writer.FlushAsync();
        }

        /// <summary>Reads a fixed count of raw bytes, bypassing AMQP frame
        /// decoding (needed for the protocol-header mismatch reply).</summary>
        public async Task<byte[]> ReadRawAsync(int count, int timeoutMs = 5_000)
        {
            using var cts = new CancellationTokenSource(timeoutMs);
            var result = new byte[count];
            var filled = 0;
            while (filled < count)
            {
                var read = await side.Reader.ReadAsync(cts.Token);
                var buffer = read.Buffer;
                var take = (int)Math.Min(buffer.Length, count - filled);
                if (take > 0)
                {
                    buffer.Slice(0, take).CopyTo(result.AsSpan(filled, take));
                    filled += take;
                    side.Reader.AdvanceTo(buffer.GetPosition(take));
                }
                else if (read.IsCompleted)
                {
                    throw new InvalidOperationException(
                        $"The broker closed the transport after {filled} of {count} bytes");
                }
                else
                {
                    side.Reader.AdvanceTo(buffer.Start, buffer.End);
                }
            }

            return result;
        }

        public async ValueTask CompleteWriterAsync() => await side.Writer.CompleteAsync();

        public ValueTask DisposeAsync() => side.CompleteAsync();

        /// <summary>Reads the next method frame of any (class, method) pair.</summary>
        public Task<AmqpMethod> ReadMethodAsync(int timeoutMs = 5_000) => ReadMethodAsync(0, 0, timeoutMs);

        /// <summary>
        /// Decodes frames from the transport until the next METHOD frame with the
        /// requested class/method id arrives; 0 means "any". Heartbeat frames are
        /// skipped. The discriminator is strict: a mismatched method frame is an
        /// error, never silently consumed.
        /// </summary>
        public async Task<AmqpMethod> ReadMethodAsync(ushort classId, ushort methodId, int timeoutMs = 5_000)
        {
            using var cts = new CancellationTokenSource(timeoutMs);
            while (true)
            {
                if (_inbox.Count == 0)
                {
                    await PumpAsync(cts.Token);
                    continue;
                }

                var frame = _inbox.Dequeue();
                if (frame.Type != AmqpFrame.FrameMethod)
                {
                    continue; // heartbeat frames etc. are skipped
                }

                var reader = new ByteReader(frame.Payload.Span);
                var actualClass = reader.ReadUShort();
                var actualMethod = reader.ReadUShort();
                if ((classId != 0 && actualClass != classId)
                    || (methodId != 0 && actualMethod != methodId))
                {
                    throw new InvalidOperationException(
                        $"Expected a method frame ({classId},{methodId}) but got ({actualClass},{actualMethod})");
                }

                return Decode(actualClass, actualMethod, ref reader);
            }
        }

        private async Task PumpAsync(CancellationToken ct)
        {
            ReadResult read;
            try
            {
                read = await side.Reader.ReadAsync(ct);
            }
            catch (OperationCanceledException)
            {
                throw new TimeoutException("No frame arrived from the broker in time");
            }

            if (read.Buffer.IsEmpty)
            {
                side.Reader.AdvanceTo(read.Buffer.Start, read.Buffer.End);
                if (read.IsCompleted)
                {
                    throw new InvalidOperationException("The broker closed the transport before answering");
                }

                return;
            }

            // Copy the bytes out BEFORE consuming them: advancing the reader first
            // would invalidate the sequence positions we are about to read from.
            CopyIn(read.Buffer);
            side.Reader.AdvanceTo(read.Buffer.End);
            DecodeAvailable();
        }

        private bool CopyIn(ReadOnlySequence<byte> bytes)
        {
            if (bytes.IsEmpty)
            {
                return false;
            }

            var needed = _length + bytes.Length;
            if (needed > _buffer.Length)
            {
                var grown = (int)Math.Max(needed, _buffer.Length * 2L);
                Array.Resize(ref _buffer, grown);
            }

            bytes.CopyTo(_buffer.AsSpan(_length, (int)bytes.Length));
            _length += (int)bytes.Length;
            return true;
        }

        /// <summary>Decodes complete frames out of the accumulated buffer, sliding any
        /// partial tail back to the front for the next pump.</summary>
        private void DecodeAvailable()
        {
            if (_length == 0)
            {
                return;
            }

            var buffer = new ReadOnlySequence<byte>(_buffer, 0, _length);
            var frames = new List<AmqpFrame>();
            _ = FrameDecoder.ReadFrames(ref buffer, frames, uint.MaxValue); // throws on hard wire errors
            var remaining = (int)buffer.Length;
            if (remaining > 0)
            {
                _buffer.AsSpan(_length - remaining, remaining).CopyTo(_buffer.AsSpan(0, remaining));
            }

            Array.Clear(_buffer, remaining, _length - remaining);
            _length = remaining;
            foreach (var frame in frames)
            {
                _inbox.Enqueue(frame);
            }
        }

        private static AmqpMethod Decode(ushort classId, ushort methodId, ref ByteReader reader)
        {
            var schema = MethodRegistry.Schema(classId, methodId)
                         ?? throw new InvalidOperationException($"Method ({classId},{methodId}) is not in the registry");
            return MethodCodec.ReadMethod(ref reader, schema);
        }

        /// <summary>True when at least a byte arrives inside the window: after close-ok
        /// the transport must end, not keep pushing unknown traffic.</summary>
        public async Task<bool> PeekUnexpectedFrameAsync(TimeSpan window)
        {
            ReadResult read;
            try
            {
                read = await side.Reader.ReadAsync(new CancellationTokenSource(window).Token);
            }
            catch (OperationCanceledException)
            {
                return false; // no bytes: the connection is shut down cleanly
            }

            side.Reader.AdvanceTo(read.Buffer.Start);
            return !read.Buffer.IsEmpty; // at least a byte arrived within the window
        }

        /// <summary>True when the transport drains to EOF inside the window: the
        /// server-completion (wire kill) assertion — on shutdown nothing further is
        /// written to the connection, so a quiet end is the only right outcome.</summary>
        public async Task<bool> WaitForEofAsync(TimeSpan window)
        {
            using var cts = new CancellationTokenSource(window);
            try
            {
                while (true)
                {
                    var read = await side.Reader.ReadAsync(cts.Token);
                    if (read.Buffer.IsEmpty && read.IsCompleted)
                    {
                        side.Reader.AdvanceTo(read.Buffer.Start, read.Buffer.End);
                        return true;
                    }

                    side.Reader.AdvanceTo(read.Buffer.End);
                }
            }
            catch (OperationCanceledException)
            {
                return false; // EOF never arrived within the window
            }
        }
    }
}

/// <summary>
/// Fake-clock heartbeat watchdog tests (brief Step 5): two watchdogs at 60 s and 120 s
/// survive 61 s of idle ticks but the 60 s one dies after 121 s of silence (kill at
/// 2x interval, no cross-trigger); the watchdog resets on any inbound frame signal;
/// and a disabled heartbeat never reaches the watchdog at all.
/// </summary>
public sealed class ConnectionFsmWatchdogTests
{
    private static readonly DateTimeOffset Epoch = new(2026, 10, 30, 12, 0, 0, TimeSpan.Zero);

    private sealed class FakeClock
    {
        public DateTimeOffset UtcNow { get; private set; } = Epoch;

        public void Advance(TimeSpan by) => UtcNow += by;
    }

    /// <summary>Watchdog wired to a fake clock through the virtual Now hook.</summary>
    private sealed class TestWatchdog(TimeSpan interval, FakeClock clock, Action<HeartbeatWatchdog>? onTimeout = null)
        : HeartbeatWatchdog(interval, onTimeout)
    {
        protected override DateTimeOffset Now => clock.UtcNow;
    }

    [Fact]
    public void Two_watchdogs_survive_61s_but_60s_dies_after_121s_of_silence()
    {
        var clock = new FakeClock();
        var watchdog60 = new TestWatchdog(TimeSpan.FromSeconds(60), clock);
        var watchdog120 = new TestWatchdog(TimeSpan.FromSeconds(120), clock);

        for (var tick = 1; tick <= 61; tick++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            watchdog60.Check();
            watchdog120.Check();
            Assert.False(watchdog60.TimedOut);
            Assert.False(watchdog120.TimedOut);
        }

        // Silence continues to 121 s: the kill fires when no frame arrived for 2x
        // interval (121 >= 2x60), while the 120 s watchdog (kill at 240 s) must not
        // cross-trigger.
        for (var tick = 62; tick <= 121; tick++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            watchdog60.Check();
            watchdog120.Check();
        }

        Assert.True(watchdog60.TimedOut);
        Assert.False(watchdog120.TimedOut, "the 120 s watchdog must not cross-trigger at 121 s");
    }

    [Fact]
    public void Watchdog_resets_on_any_inbound_frame_signal()
    {
        var clock = new FakeClock();
        var watchdog = new TestWatchdog(TimeSpan.FromSeconds(60), clock);

        // 119 s of silence: not yet at the 120 s kill.
        clock.Advance(TimeSpan.FromSeconds(119));
        watchdog.Check();
        Assert.False(watchdog.TimedOut);

        // The reset for "any inbound frame": the connection calls this single entry
        // point for every decoded frame, no matter the frame type.
        watchdog.OnFrameReceived();
        clock.Advance(TimeSpan.FromSeconds(119));
        watchdog.Check();
        Assert.False(watchdog.TimedOut);

        // Two intervals after the last frame: dead at 119 + 120 = 239.
        clock.Advance(TimeSpan.FromSeconds(1));
        watchdog.Check();
        Assert.True(watchdog.TimedOut);
    }

    [Fact]
    public void Watchdog_constructor_rejects_a_disabled_heartbeat()
    {
        // heartbeat 0 means "no watchdog at all"; a zero (or negative) interval must
        // never construct a silently useless one.
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new HeartbeatWatchdog(TimeSpan.Zero));
        Assert.Throws<ArgumentOutOfRangeException>(
            () => new HeartbeatWatchdog(TimeSpan.FromSeconds(-1)));
    }
}
