using System.Linq;
using System.Text;
using System.Threading.Tasks;
using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Memory;
using RedisMQ.Broker.Protocol;
using Xunit;

namespace RedisMQ.Broker.Tests;

// v1.1: x-overflow=reject-publish on classic queues. A bounded queue whose ready
// messages have reached x-max-length refuses new copies instead of evicting: with
// publisher confirms the publish is nacked, without confirms the copy is dropped
// silently. Unacked messages do not count toward the limit (RabbitMQ's ready-only
// rule), and a fan-out still lands the copy in every queue that has room.
public sealed class OverflowRejectPublishTests
{
    [Fact]
    public async Task Reject_publish_refuses_a_copy_once_ready_messages_reach_the_limit()
    {
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareQueue(new QueueInfo("/", "q", MaxLength: 2, Overflow: QueueOverflow.RejectPublish));

        Assert.False(engine.Enqueue("/", "q", new ContentProperties(), [1], "", "q").Rejected);
        Assert.False(engine.Enqueue("/", "q", new ContentProperties(), [2], "", "q").Rejected);

        EnqueueReceipt rejected = engine.Enqueue("/", "q", new ContentProperties(), [3], "", "q");
        Assert.True(rejected.Rejected);
        Assert.Equal(0UL, rejected.EnvelopeId);
        Assert.False(await rejected.Durable);

        Assert.Equal(new byte[] { 1, 2 }, engine.PeekQueue("q").Select(message => message.Body[0]));
    }

    [Fact]
    public async Task Reject_publish_counts_only_ready_messages()
    {
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareQueue(new QueueInfo("/", "q", MaxLength: 1, Overflow: QueueOverflow.RejectPublish));

        Assert.False(engine.Enqueue("/", "q", new ContentProperties(), [1], "", "q").Rejected);

        // Holding the only message unacked empties the ready buffer: a new copy fits.
        Assert.Equal(GetClaimOutcome.Claimed, engine.TryClaimForGet("/", "q", out InMemoryMessage? inFlight, out _));
        Assert.NotNull(inFlight);
        Assert.False(engine.Enqueue("/", "q", new ContentProperties(), [2], "", "q").Rejected);

        EnqueueReceipt rejected = engine.Enqueue("/", "q", new ContentProperties(), [3], "", "q");
        Assert.True(rejected.Rejected);
        Assert.False(await rejected.Durable);
    }

    [Fact]
    public async Task Reject_publish_with_zero_max_length_rejects_every_copy()
    {
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareQueue(new QueueInfo("/", "q", MaxLength: 0, Overflow: QueueOverflow.RejectPublish));

        EnqueueReceipt rejected = engine.Enqueue("/", "q", new ContentProperties(), [1], "", "q");
        Assert.True(rejected.Rejected);
        Assert.False(await rejected.Durable);
        Assert.Empty(engine.PeekQueue("q"));
    }

    [Fact]
    public void Reject_publish_without_a_max_length_never_rejects()
    {
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareQueue(new QueueInfo("/", "q", Overflow: QueueOverflow.RejectPublish));

        for (int i = 0; i < 5; i++)
        {
            Assert.False(engine.Enqueue("/", "q", new ContentProperties(), [(byte)i], "", "q").Rejected);
        }

        Assert.Equal(5, engine.PeekQueue("q").Count);
    }

    [Fact]
    public void Drop_head_remains_the_default_and_still_evicts()
    {
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareQueue(new QueueInfo("/", "q", MaxLength: 1));

        Assert.Equal(QueueOverflow.DropHead, engine.GetQueue("/", "q")!.Overflow);
        Assert.False(engine.Enqueue("/", "q", new ContentProperties(), [1], "", "q").Rejected);

        EnqueueReceipt second = engine.Enqueue("/", "q", new ContentProperties(), [2], "", "q");
        Assert.False(second.Rejected);
        Assert.Equal([1UL], second.DroppedEnvelopeIds);

        Assert.Equal(new byte[] { 2 }, engine.PeekQueue("q").Select(message => message.Body[0]));
    }

    [Fact]
    public async Task Declare_persists_x_overflow_over_the_wire()
    {
        var engine = new InMemoryEngine(["/"]);
        await using DiagnosticsWireHarness harness = DiagnosticsWireHarness.Start(engine: engine);
        try
        {
            await harness.HandshakeAsync();
            await harness.OpenChannelAsync();

            await harness.DeclareQueueAsync(1, "q", new FieldTable([
                new("x-max-length", FieldValue.From(1L)),
                new("x-overflow", FieldValue.From("reject-publish")),
            ]));

            QueueInfo stored = engine.GetQueue("/", "q")!;
            Assert.Equal(1, stored.MaxLength);
            Assert.Equal(QueueOverflow.RejectPublish, stored.Overflow);
        }
        finally
        {
            await harness.DisposeAsync();
        }
    }

    [Fact]
    public async Task Explicit_drop_head_redeclare_is_equivalent_to_an_absent_argument()
    {
        var engine = new InMemoryEngine(["/"]);
        await using DiagnosticsWireHarness harness = DiagnosticsWireHarness.Start(engine: engine);
        try
        {
            await harness.HandshakeAsync();
            await harness.OpenChannelAsync();

            await harness.DeclareQueueAsync(1, "q", new FieldTable([
                new("x-max-length", FieldValue.From(1L)),
            ]));
            await harness.DeclareQueueAsync(1, "q", new FieldTable([
                new("x-max-length", FieldValue.From(1L)),
                new("x-overflow", FieldValue.From("drop-head")),
            ]));

            Assert.Equal(QueueOverflow.DropHead, engine.GetQueue("/", "q")!.Overflow);
        }
        finally
        {
            await harness.DisposeAsync();
        }
    }

    [Fact]
    public async Task Redeclare_with_a_different_overflow_is_inequivalent()
    {
        var engine = new InMemoryEngine(["/"]);
        await using DiagnosticsWireHarness harness = DiagnosticsWireHarness.Start(engine: engine);
        try
        {
            await harness.HandshakeAsync();
            await harness.OpenChannelAsync();

            await harness.DeclareQueueAsync(1, "q", new FieldTable([
                new("x-max-length", FieldValue.From(1L)),
                new("x-overflow", FieldValue.From("reject-publish")),
            ]));

            await harness.Client.SendAsync(MethodFrame(
                1, QueueDeclare(1, "q", new FieldTable([
                    new("x-max-length", FieldValue.From(1L)),
                    new("x-overflow", FieldValue.From("drop-head")),
                ]))));

            AmqpMethod close = await harness.ReadMethodOnChannelAsync(1, 20, 40);
            Assert.Equal((short)AmqpConstants.PreconditionFailed, close.Get("reply-code"));
            Assert.Contains("inequivalent arg 'x-overflow'", (string)close.Get("reply-text")!);
        }
        finally
        {
            await harness.DisposeAsync();
        }
    }

    [Fact]
    public async Task Invalid_overflow_values_are_precondition_failures()
    {
        var engine = new InMemoryEngine(["/"]);
        await using DiagnosticsWireHarness harness = DiagnosticsWireHarness.Start(engine: engine);
        try
        {
            await harness.HandshakeAsync();
            await harness.OpenChannelAsync();

            (string Label, FieldValue Value)[] cases =
            [
                ("unknown keyword", FieldValue.From("grow")),
                ("quorum-only keyword", FieldValue.From("reject-publish-dlx")),
                ("non-string", FieldValue.From(1L)),
            ];

            foreach ((string _, FieldValue value) in cases)
            {
                await harness.Client.SendAsync(MethodFrame(
                    1, QueueDeclare(1, "q", new FieldTable([new("x-overflow", value)]))));

                AmqpMethod close = await harness.ReadMethodOnChannelAsync(1, 20, 40);
                Assert.Equal((short)AmqpConstants.PreconditionFailed, close.Get("reply-code"));
                Assert.Contains("invalid arg 'x-overflow'", (string)close.Get("reply-text")!);

                // The soft close retires the channel number; reopen for the next case.
                await harness.RetireMourningChannelAsync(1);
                await harness.OpenChannelAsync();
            }
        }
        finally
        {
            await harness.DisposeAsync();
        }
    }

    [Fact]
    public async Task Confirm_mode_nacks_a_rejected_publish_but_other_queues_keep_the_copy()
    {
        var engine = new InMemoryEngine(["/"]);
        await using DiagnosticsWireHarness harness = DiagnosticsWireHarness.Start(engine: engine);
        try
        {
            await harness.HandshakeAsync();
            await harness.OpenConfirmChannelAsync();
            await harness.DeclareExchangeAsync(1, "fx", "fanout");
            await harness.DeclareQueueAsync(1, "q-full", new FieldTable([
                new("x-max-length", FieldValue.From(1L)),
                new("x-overflow", FieldValue.From("reject-publish")),
            ]));
            await harness.DeclareQueueAsync(1, "q-room");
            await harness.BindAsync(1, "q-full", "fx", "");
            await harness.BindAsync(1, "q-room", "fx", "");

            await harness.PublishAsync(1, "fx", "", body: "one");
            AmqpMethod first = await harness.ReadMethodOnChannelAsync(1, 60, 80);
            Assert.Equal(1L, first.Get("delivery-tag"));

            await harness.PublishAsync(1, "fx", "", body: "two");
            AmqpMethod second = await harness.ReadMethodOnChannelAsync(1, 60, 120);
            Assert.Equal(2L, second.Get("delivery-tag"));
            Assert.False(second.Get("requeue") is true);

            // The full queue kept one copy; the queue with room kept both.
            Assert.Equal(["one"], engine.PeekQueue("q-full").Select(message => Encoding.UTF8.GetString(message.Body)));
            Assert.Equal(["one", "two"], engine.PeekQueue("q-room").Select(message => Encoding.UTF8.GetString(message.Body)));
        }
        finally
        {
            await harness.DisposeAsync();
        }
    }

    [Fact]
    public async Task Non_confirm_channel_drops_a_rejected_publish_silently()
    {
        var engine = new InMemoryEngine(["/"]);
        await using DiagnosticsWireHarness harness = DiagnosticsWireHarness.Start(engine: engine);
        try
        {
            await harness.HandshakeAsync();
            await harness.OpenChannelAsync();
            await harness.DeclareQueueAsync(1, "q", new FieldTable([
                new("x-max-length", FieldValue.From(1L)),
                new("x-overflow", FieldValue.From("reject-publish")),
            ]));

            await harness.PublishAsync(1, "", "q", body: "one");
            await harness.PublishAsync(1, "", "q", body: "two");

            // A passive redeclare is the first frame the broker owes us: a basic.nack
            // or basic.return would break the read and fail the test.
            await harness.DeclareQueueAsync(1, "q", passive: true);

            Assert.Equal(["one"], engine.PeekQueue("q").Select(message => Encoding.UTF8.GetString(message.Body)));
        }
        finally
        {
            await harness.DisposeAsync();
        }
    }

    private static byte[] MethodFrame(ushort channel, AmqpMethod method)
    {
        var payloadWriter = new ByteWriter();
        MethodCodec.WriteMethod(ref payloadWriter, method);
        byte[] payload = payloadWriter.ToArray();
        var frame = new ByteWriter();
        FrameWriter.WriteMethod(ref frame, channel, method.ClassId, method.MethodId, payload.AsSpan(4));
        return frame.ToArray();
    }

    private static AmqpMethod QueueDeclare(ushort channel, string queue, FieldTable arguments)
    {
        if (!MethodRegistry.TryGetByName("queue.declare", out MethodSchema? schema))
        {
            throw new System.InvalidOperationException("Registry is missing queue.declare");
        }

        var method = new AmqpMethod(schema!);
        method.Set("ticket", (short)0);
        method.Set("queue", queue);
        method.Set("passive", false);
        method.Set("durable", false);
        method.Set("exclusive", false);
        method.Set("auto-delete", false);
        method.Set("nowait", false);
        method.Set("arguments", arguments);
        return method;
    }
}
