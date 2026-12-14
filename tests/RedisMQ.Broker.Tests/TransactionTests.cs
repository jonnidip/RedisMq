using System;
using System.Buffers;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.IO.Pipelines;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Memory;
using RedisMQ.Broker.Protocol;
using RedisMQ.Broker.Server;
using RedisMQ.Broker.Transport;
using Xunit;

namespace RedisMQ.Broker.Tests;

// AMQP transactions (v1.1): tx.select / tx.commit / tx.rollback. The harness is the
// per-file raw-client copy the M0/M4 tests use (real InMemoryEngine behind an in-proc
// TransportPair). Every pinned text and field id was read out of RabbitMQ's
// rabbit_channel.erl (master, 4.x):
//
//   tx.select with confirm_enabled=true  -> 406 "cannot switch from confirm to tx mode"
//   tx.select twice                      -> select-ok, buffer preserved (idempotent)
//   tx.commit/rollback with tx=none      -> 406 "channel is not transactional"
//   confirm.select while transactional   -> 406 "cannot switch from tx to confirm mode"
//   basic.publish past MaxTxMessages     -> 406 "transaction has reached the maximum of
//                                           10000 uncommitted publishes"
//   commit delivery failure              -> 406 "partial tx completion"
//
// A transactional channel routes a publish at publish time but enqueues it only at
// commit; acknowledgements stay in the unacked ledger (marked claimed) until commit so
// channel death requeues them and rollback makes them ackable again.
public sealed class TransactionTests
{
    // ---------- tx.select / mode conflicts ----------

    [Fact]
    public async Task Select_replies_and_is_idempotent()
    {
        (AmqpBrokerServer server, WireClient client, InMemoryEngine engine) = SpawnServer();
        try
        {
            await OpenChannelAsync(client);
            await DeclareQueueAsync(client, 1, "q");

            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);

            // A second tx.select keeps the transaction (and anything buffered in it).
            await PublishAsync(client, 1, "", "q", body: "one");
            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);

            await client.SendAsync(MethodFrameOn(1, CommitFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 21);
            Assert.Equal(
                ["one"],
                engine.PeekQueue("q").Select(message => Encoding.UTF8.GetString(message.Body)));
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Select_after_confirm_select_is_refused()
    {
        (AmqpBrokerServer server, WireClient client, _) = SpawnServer();
        try
        {
            await OpenChannelAsync(client);
            await client.SendAsync(MethodFrameOn(1, ConfirmSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 85, 11);

            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));

            (ushort code, string text, ushort classId, ushort methodId) =
                await ReadChannelCloseAsync(client, 1);
            Assert.Equal(AmqpConstants.PreconditionFailed, code);
            Assert.Equal("PRECONDITION_FAILED - cannot switch from confirm to tx mode", text);
            Assert.Equal((ushort)90, classId);
            Assert.Equal((ushort)10, methodId);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Confirm_select_after_tx_select_is_refused()
    {
        (AmqpBrokerServer server, WireClient client, _) = SpawnServer();
        try
        {
            await OpenChannelAsync(client);
            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);

            await client.SendAsync(MethodFrameOn(1, ConfirmSelectFrame()));

            (ushort code, string text, ushort classId, ushort methodId) =
                await ReadChannelCloseAsync(client, 1);
            Assert.Equal(AmqpConstants.PreconditionFailed, code);
            Assert.Equal("PRECONDITION_FAILED - cannot switch from tx to confirm mode", text);
            Assert.Equal((ushort)85, classId);
            Assert.Equal((ushort)10, methodId);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Commit_and_rollback_on_a_plain_channel_are_refused()
    {
        (AmqpBrokerServer server, WireClient client, _) = SpawnServer();
        try
        {
            await OpenChannelAsync(client);

            await client.SendAsync(MethodFrameOn(1, CommitFrame()));
            (ushort code, string text, ushort classId, ushort methodId) =
                await ReadChannelCloseAsync(client, 1);
            Assert.Equal(AmqpConstants.PreconditionFailed, code);
            Assert.Equal("PRECONDITION_FAILED - channel is not transactional", text);
            Assert.Equal((ushort)90, classId);
            Assert.Equal((ushort)20, methodId);

            // The soft close only retires channel 1; channel 2 starts clean.
            await client.SendAsync(MethodFrameOn(2, ChannelOpenFrame()));
            _ = await client.ReadMethodOnChannelAsync(2, 20, 11);

            await client.SendAsync(MethodFrameOn(2, RollbackFrame()));
            (code, text, classId, methodId) = await ReadChannelCloseAsync(client, 2);
            Assert.Equal(AmqpConstants.PreconditionFailed, code);
            Assert.Equal("PRECONDITION_FAILED - channel is not transactional", text);
            Assert.Equal((ushort)90, classId);
            Assert.Equal((ushort)30, methodId);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    // ---------- buffered publishes: commit and rollback ----------

    [Fact]
    public async Task Commit_lands_publishes_in_order_and_rollback_discards_them()
    {
        (AmqpBrokerServer server, WireClient client, InMemoryEngine engine) = SpawnServer();
        try
        {
            await OpenChannelAsync(client);
            await DeclareQueueAsync(client, 1, "q");
            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);

            await PublishAsync(client, 1, "", "q", body: "one");
            await PublishAsync(client, 1, "", "q", body: "two");
            Assert.Empty(engine.PeekQueue("q"));

            await client.SendAsync(MethodFrameOn(1, CommitFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 21);
            Assert.Equal(
                ["one", "two"],
                engine.PeekQueue("q").Select(message => Encoding.UTF8.GetString(message.Body)));
            await PublishAsync(client, 1, "", "q", body: "three");
            await client.SendAsync(MethodFrameOn(1, RollbackFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 31);
            Assert.Equal(
                ["one", "two"],
                engine.PeekQueue("q").Select(message => Encoding.UTF8.GetString(message.Body)));
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Mandatory_unroutable_return_precedes_commit_ok()
    {
        (AmqpBrokerServer server, WireClient client, _) = SpawnServer();
        try
        {
            await OpenChannelAsync(client);
            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);

            await PublishAsync(client, 1, "", "missing", body: "lost", mandatory: true);

            // Nothing leaves the channel before commit: a sentinel declare-ok must be
            // the next method frame, proving the basic.return was buffered too.
            await DeclareQueueAsync(client, 1, "sentinel");

            await client.SendAsync(MethodFrameOn(1, CommitFrame()));
            AmqpMethod returned = await client.ReadMethodOnChannelAsync(1, 60, 50);
            Assert.Equal((short)AmqpConstants.NoRoute, (short)returned.Get("reply-code")!);
            Assert.Equal("missing", returned.Get("routing-key"));

            (ContentHeader header, byte[] body) = await client.ReadContentOnChannelAsync(1);
            Assert.Equal(4, header.BodySize);
            Assert.Equal("lost", Encoding.UTF8.GetString(body));

            _ = await client.ReadMethodOnChannelAsync(1, 90, 21);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Multiple_mandatory_returns_keep_publish_order()
    {
        (AmqpBrokerServer server, WireClient client, _) = SpawnServer();
        try
        {
            await OpenChannelAsync(client);
            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);

            await PublishAsync(client, 1, "", "missing-a", body: "a", mandatory: true);
            await PublishAsync(client, 1, "", "missing-b", body: "b", mandatory: true);

            await client.SendAsync(MethodFrameOn(1, CommitFrame()));

            AmqpMethod first = await client.ReadMethodOnChannelAsync(1, 60, 50);
            Assert.Equal("missing-a", first.Get("routing-key"));
            (_, byte[] firstBody) = await client.ReadContentOnChannelAsync(1);
            Assert.Equal("a", Encoding.UTF8.GetString(firstBody));

            AmqpMethod second = await client.ReadMethodOnChannelAsync(1, 60, 50);
            Assert.Equal("missing-b", second.Get("routing-key"));
            (_, byte[] secondBody) = await client.ReadContentOnChannelAsync(1);
            Assert.Equal("b", Encoding.UTF8.GetString(secondBody));

            _ = await client.ReadMethodOnChannelAsync(1, 90, 21);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Publish_cap_is_10000_uncommitted_messages()
    {
        (AmqpBrokerServer server, WireClient client, _) = SpawnServer();
        try
        {
            await OpenChannelAsync(client);
            await DeclareQueueAsync(client, 1, "q");
            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);

            // One concatenated buffer: 10,000 complete publish triples, then the
            // method frame that would be the 10,001st buffered publish.
            using var batch = new MemoryStream();
            for (int i = 0; i < 10_000; i++)
            {
                AppendPublish(batch, 1, "", "q", "m");
            }

            AppendFrame(batch, MethodFrameOn(1, PublishFrame(1, "", "q")));
            await client.SendAsync(batch.ToArray());

            (ushort code, string text, ushort classId, ushort methodId) =
                await ReadChannelCloseAsync(client, 1);
            Assert.Equal(AmqpConstants.PreconditionFailed, code);
            Assert.Equal(
                "PRECONDITION_FAILED - transaction has reached the maximum of 10000 uncommitted publishes",
                text);
            Assert.Equal((ushort)60, classId);
            Assert.Equal((ushort)40, methodId);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Commit_with_a_rejected_copy_closes_with_partial_tx_completion()
    {
        (AmqpBrokerServer server, WireClient client, _) = SpawnServer();
        try
        {
            await OpenChannelAsync(client);
            await DeclareQueueAsync(client, 1, "q", new FieldTable([
                new("x-max-length", FieldValue.From(1L)),
                new("x-overflow", FieldValue.From("reject-publish")),
            ]));

            await PublishAsync(client, 1, "", "q", body: "seed");
            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);

            await PublishAsync(client, 1, "", "q", body: "extra");
            await client.SendAsync(MethodFrameOn(1, CommitFrame()));

            (ushort code, string text, ushort classId, ushort methodId) =
                await ReadChannelCloseAsync(client, 1);
            Assert.Equal(AmqpConstants.PreconditionFailed, code);
            Assert.Equal("PRECONDITION_FAILED - partial tx completion", text);
            Assert.Equal((ushort)90, classId);
            Assert.Equal((ushort)20, methodId);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Partial_commit_keeps_copies_before_and_after_the_failure()
    {
        (AmqpBrokerServer server, WireClient client, InMemoryEngine engine) = SpawnServer();
        try
        {
            await OpenChannelAsync(client);
            await DeclareExchangeAsync(client, 1, "fan", "fanout");
            await DeclareQueueAsync(client, 1, "q-before");
            await DeclareQueueAsync(client, 1, "q-full", new FieldTable([
                new("x-max-length", FieldValue.From(1L)),
                new("x-overflow", FieldValue.From("reject-publish")),
            ]));
            await DeclareQueueAsync(client, 1, "q-after");
            await BindQueueAsync(client, 1, "q-before", "fan");
            await BindQueueAsync(client, 1, "q-full", "fan");
            await BindQueueAsync(client, 1, "q-after", "fan");

            // Fill the middle queue so only its copy is refused at commit.
            await PublishAsync(client, 1, "", "q-full", body: "seed");
            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);

            await PublishAsync(client, 1, "fan", "", body: "m");
            await client.SendAsync(MethodFrameOn(1, CommitFrame()));
            (ushort code, string text, _, _) = await ReadChannelCloseAsync(client, 1);
            Assert.Equal(AmqpConstants.PreconditionFailed, code);
            Assert.Equal("PRECONDITION_FAILED - partial tx completion", text);

            // A failing copy must not stop the rest of the batch: the target before it
            // and the target after it both landed.
            Assert.Equal(
                ["m"],
                engine.PeekQueue("q-before").Select(message => Encoding.UTF8.GetString(message.Body)));
            Assert.Equal(
                ["m"],
                engine.PeekQueue("q-after").Select(message => Encoding.UTF8.GetString(message.Body)));
            Assert.Equal(
                ["seed"],
                engine.PeekQueue("q-full").Select(message => Encoding.UTF8.GetString(message.Body)));
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Rolled_back_publishes_are_not_counted_as_published()
    {
        using var diag = new BrokerDiagnostics("tx-diag");
        using var meter = new MeterCollector();
        (AmqpBrokerServer server, WireClient client, _) = SpawnServer(diag);
        try
        {
            await OpenChannelAsync(client);
            await DeclareQueueAsync(client, 1, "q");
            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);

            await PublishAsync(client, 1, "", "q", body: "gone");
            await client.SendAsync(MethodFrameOn(1, RollbackFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 31);

            await PublishAsync(client, 1, "", "q", body: "kept");
            await client.SendAsync(MethodFrameOn(1, CommitFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 21);

            MeasurementRecord published = Assert.Single(
                meter.For("redismq.publishes"),
                record => record.Tags["broker.instance"] is "tx-diag");
            Assert.Equal("routed", published.Tags["outcome"]);
            Assert.Single(
                meter.For("redismq.publish.size"),
                record => record.Tags["broker.instance"] is "tx-diag");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    // ---------- buffered settlements: commit, rollback, recover ----------

    [Fact]
    public async Task Ack_is_buffered_until_commit()
    {
        using var diag = new BrokerDiagnostics("tx-settle");
        using var meter = new MeterCollector();
        (AmqpBrokerServer server, WireClient client, _) = SpawnServer(diag);
        try
        {
            await OpenChannelAsync(client);
            await DeclareQueueAsync(client, 1, "q");
            await PublishAsync(client, 1, "", "q", body: "m");

            (AmqpMethod getOk, _, byte[] body) = await BasicGetAsync(client, 1, "q");
            Assert.Equal(1L, getOk.Get("delivery-tag"));
            Assert.Equal("m", Encoding.UTF8.GetString(body));

            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);

            await client.SendAsync(MethodFrameOn(1, AckFrame(1)));

            // The ack leaves nothing on the wire and, crucially, no settlement metric.
            _ = await Assert.ThrowsAsync<TimeoutException>(
                () => client.ReadMethodOnChannelAsync(1, timeoutMs: 200));
            Assert.DoesNotContain(
                meter.For("redismq.settlements"),
                record => record.Tags["broker.instance"] is "tx-settle");

            await client.SendAsync(MethodFrameOn(1, CommitFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 21);
            Assert.Single(
                meter.For("redismq.settlements"),
                record => record.Tags["broker.instance"] is "tx-settle");

            await AssertGetEmptyAsync(client, 1, "q");

            // The commit removed the ledger entry: closing the channel must not
            // resurrect the settled message.
            await client.SendAsync(MethodFrameOn(1, ChannelCloseFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 20, 41);
            await client.SendAsync(MethodFrameOn(2, ChannelOpenFrame()));
            _ = await client.ReadMethodOnChannelAsync(2, 20, 11);
            await AssertGetEmptyAsync(client, 2, "q");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Ack_with_multiple_claims_every_tag_at_or_below_it()
    {
        using var diag = new BrokerDiagnostics("tx-multi-ack");
        using var meter = new MeterCollector();
        (AmqpBrokerServer server, WireClient client, InMemoryEngine engine) = SpawnServer(diag);
        try
        {
            await OpenChannelAsync(client);
            await DeclareQueueAsync(client, 1, "q");
            await PublishAsync(client, 1, "", "q", body: "one");
            await PublishAsync(client, 1, "", "q", body: "two");
            await PublishAsync(client, 1, "", "q", body: "three");
            _ = await BasicGetAsync(client, 1, "q");
            _ = await BasicGetAsync(client, 1, "q");
            _ = await BasicGetAsync(client, 1, "q");

            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);
            await client.SendAsync(MethodFrameOn(1, AckFrame(3, multiple: true)));

            Assert.DoesNotContain(
                meter.For("redismq.settlements"),
                record => record.Tags["broker.instance"] is "tx-multi-ack");

            await client.SendAsync(MethodFrameOn(1, CommitFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 21);

            Assert.Equal(
                3,
                meter.For("redismq.settlements").Count(
                    record => record.Tags["broker.instance"] is "tx-multi-ack"
                        && record.Tags["method"] is "ack"));
            Assert.Empty(engine.PeekQueue("q"));

            // Every claimed entry left the ledger at commit, so teardown cannot
            // resurrect any of the three messages.
            await client.SendAsync(MethodFrameOn(1, ChannelCloseFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 20, 41);
            await client.SendAsync(MethodFrameOn(2, ChannelOpenFrame()));
            _ = await client.ReadMethodOnChannelAsync(2, 20, 11);
            await AssertGetEmptyAsync(client, 2, "q");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Nack_with_multiple_requeues_every_claimed_tag_at_commit()
    {
        using var diag = new BrokerDiagnostics("tx-multi-nack");
        using var meter = new MeterCollector();
        (AmqpBrokerServer server, WireClient client, InMemoryEngine engine) = SpawnServer(diag);
        try
        {
            await OpenChannelAsync(client);
            await DeclareQueueAsync(client, 1, "q");
            await PublishAsync(client, 1, "", "q", body: "one");
            await PublishAsync(client, 1, "", "q", body: "two");
            await PublishAsync(client, 1, "", "q", body: "three");
            _ = await BasicGetAsync(client, 1, "q");
            _ = await BasicGetAsync(client, 1, "q");
            _ = await BasicGetAsync(client, 1, "q");

            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);
            await client.SendAsync(MethodFrameOn(1, NackFrame(3, multiple: true, requeue: true)));

            Assert.DoesNotContain(
                meter.For("redismq.settlements"),
                record => record.Tags["broker.instance"] is "tx-multi-nack");
            Assert.Empty(engine.PeekQueue("q"));

            await client.SendAsync(MethodFrameOn(1, CommitFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 21);

            Assert.Equal(
                3,
                meter.For("redismq.settlements").Count(
                    record => record.Tags["broker.instance"] is "tx-multi-nack"
                        && record.Tags["method"] is "nack"
                        && record.Tags["kind"] is "requeue"));

            foreach (string expected in new[] { "one", "two", "three" })
            {
                (AmqpMethod getOk, _, byte[] body) = await BasicGetAsync(client, 1, "q");
                Assert.Equal(true, getOk.Get("redelivered"));
                Assert.Equal(expected, Encoding.UTF8.GetString(body));
            }

            await AssertGetEmptyAsync(client, 1, "q");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Reject_is_buffered_until_commit()
    {
        using var diag = new BrokerDiagnostics("tx-reject");
        using var meter = new MeterCollector();
        (AmqpBrokerServer server, WireClient client, InMemoryEngine engine) = SpawnServer(diag);
        try
        {
            await OpenChannelAsync(client);
            await DeclareQueueAsync(client, 1, "q");
            await PublishAsync(client, 1, "", "q", body: "m");
            _ = await BasicGetAsync(client, 1, "q");

            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);
            await client.SendAsync(MethodFrameOn(1, RejectFrame(1, requeue: false)));

            Assert.DoesNotContain(
                meter.For("redismq.settlements"),
                record => record.Tags["broker.instance"] is "tx-reject");
            Assert.Empty(engine.PeekQueue("q"));

            await client.SendAsync(MethodFrameOn(1, CommitFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 21);

            Assert.Single(
                meter.For("redismq.settlements"),
                record => record.Tags["broker.instance"] is "tx-reject"
                    && record.Tags["method"] is "reject"
                    && record.Tags["kind"] is "reject");
            Assert.Empty(engine.PeekQueue("q"));
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Rollback_restores_the_delivery_to_the_unacked_set()
    {
        using var diag = new BrokerDiagnostics("tx-rollback");
        using var meter = new MeterCollector();
        (AmqpBrokerServer server, WireClient client, _) = SpawnServer(diag);
        try
        {
            await OpenChannelAsync(client);
            await DeclareQueueAsync(client, 1, "q");
            await PublishAsync(client, 1, "", "q", body: "m");
            _ = await BasicGetAsync(client, 1, "q");

            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);
            await client.SendAsync(MethodFrameOn(1, AckFrame(1)));

            await client.SendAsync(MethodFrameOn(1, RollbackFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 31);

            // Rollback released the claim: the same tag is settleable again, and the
            // re-ack is buffered into the fresh transaction (no close, no metric yet).
            await client.SendAsync(MethodFrameOn(1, AckFrame(1)));
            await DeclareQueueAsync(client, 1, "sentinel");
            Assert.DoesNotContain(
                meter.For("redismq.settlements"),
                record => record.Tags["broker.instance"] is "tx-rollback");

            await client.SendAsync(MethodFrameOn(1, CommitFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 21);
            Assert.Single(
                meter.For("redismq.settlements"),
                record => record.Tags["broker.instance"] is "tx-rollback");

            await AssertGetEmptyAsync(client, 1, "q");
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Ack_of_the_same_tag_twice_in_one_transaction_is_refused()
    {
        (AmqpBrokerServer server, WireClient client, _) = SpawnServer();
        try
        {
            await OpenChannelAsync(client);
            await DeclareQueueAsync(client, 1, "q");
            await PublishAsync(client, 1, "", "q", body: "m");
            _ = await BasicGetAsync(client, 1, "q");

            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);
            await client.SendAsync(MethodFrameOn(1, AckFrame(1)));
            await client.SendAsync(MethodFrameOn(1, AckFrame(1)));

            (ushort code, string text, ushort classId, ushort methodId) =
                await ReadChannelCloseAsync(client, 1);
            Assert.Equal(AmqpConstants.PreconditionFailed, code);
            Assert.Equal("PRECONDITION_FAILED - unknown delivery tag 1", text);
            Assert.Equal((ushort)60, classId);
            Assert.Equal((ushort)80, methodId);
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Nack_requeues_only_at_commit()
    {
        (AmqpBrokerServer server, WireClient client, _) = SpawnServer();
        try
        {
            await OpenChannelAsync(client);
            await DeclareQueueAsync(client, 1, "q");
            await PublishAsync(client, 1, "", "q", body: "m");
            _ = await BasicGetAsync(client, 1, "q");

            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);
            await client.SendAsync(MethodFrameOn(1, NackFrame(1, requeue: true)));

            // The message is still held: requeue waits for the commit.
            await AssertGetEmptyAsync(client, 1, "q");

            await client.SendAsync(MethodFrameOn(1, CommitFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 21);

            (AmqpMethod getOk, _, byte[] body) = await BasicGetAsync(client, 1, "q");
            Assert.Equal(true, getOk.Get("redelivered"));
            Assert.Equal("m", Encoding.UTF8.GetString(body));
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Channel_close_requeues_an_uncommitted_ack()
    {
        (AmqpBrokerServer server, WireClient client, InMemoryEngine engine) = SpawnServer();
        try
        {
            await OpenChannelAsync(client);
            await DeclareQueueAsync(client, 1, "q");
            await PublishAsync(client, 1, "", "q", body: "m");
            _ = await BasicGetAsync(client, 1, "q");

            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);
            await client.SendAsync(MethodFrameOn(1, AckFrame(1)));

            // The uncommitted ack never removed the ledger entry, so teardown
            // requeues it like any other unacked delivery.
            await client.SendAsync(MethodFrameOn(1, ChannelCloseFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 20, 41);
            await WaitUntilAsync(() => engine.PeekQueue("q").Count == 1, "channel teardown did not requeue the unacked delivery");

            await client.SendAsync(MethodFrameOn(2, ChannelOpenFrame()));
            _ = await client.ReadMethodOnChannelAsync(2, 20, 11);

            (AmqpMethod getOk, _, byte[] body) = await BasicGetAsync(client, 2, "q");
            Assert.Equal(true, getOk.Get("redelivered"));
            Assert.Equal("m", Encoding.UTF8.GetString(body));
            Assert.Empty(engine.PeekQueue("q"));
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    [Fact]
    public async Task Recover_in_tx_mode_clears_the_ack_buffer()
    {
        using var diag = new BrokerDiagnostics("tx-recover");
        using var meter = new MeterCollector();
        (AmqpBrokerServer server, WireClient client, InMemoryEngine engine) = SpawnServer(diag);
        try
        {
            await OpenChannelAsync(client);
            await DeclareQueueAsync(client, 1, "q");
            await PublishAsync(client, 1, "", "q", body: "m");
            _ = await BasicGetAsync(client, 1, "q");

            await client.SendAsync(MethodFrameOn(1, TxSelectFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 11);
            await client.SendAsync(MethodFrameOn(1, AckFrame(1)));

            // recover settles the ledger itself; the buffered ack must not survive
            // and settle the same message a second time at commit.
            await client.SendAsync(MethodFrameOn(1, RecoverFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 60, 111);
            await WaitUntilAsync(() => engine.PeekQueue("q").Count == 1, "recover did not requeue the delivery");

            await client.SendAsync(MethodFrameOn(1, CommitFrame()));
            _ = await client.ReadMethodOnChannelAsync(1, 90, 21);

            // A stale ack applied at commit would count a second settlement (and, on
            // the Redis mirror, settle the requeued envelope id).
            Assert.DoesNotContain(
                meter.For("redismq.settlements"),
                record => record.Tags["broker.instance"] is "tx-recover");

            (AmqpMethod getOk, _, byte[] body) = await BasicGetAsync(client, 1, "q");
            Assert.Equal(true, getOk.Get("redelivered"));
            Assert.Equal("m", Encoding.UTF8.GetString(body));
            Assert.Empty(engine.PeekQueue("q"));
        }
        finally
        {
            await ShakeDownAsync(server, client);
        }
    }

    // ---------- harness (the per-file M0 pattern mirrors PublishTests) ----------

    private static BrokerServerOptions NewOptions() => new()
    {
        Users = [BrokerUser.FullAccess("guest", "guest", "/")],
        Vhosts = ["/"],
        FrameMax = 131072,
        Heartbeat = 60,
    };

    private static async Task OpenChannelAsync(WireClient client)
    {
        await HandshakeAsync(client);
        _ = await client.ReadMethodAsync(10, 41);
        await client.SendAsync(MethodFrameOn(1, ChannelOpenFrame()));
        _ = await client.ReadMethodOnChannelAsync(1, 20, 11);
    }

    /// <summary>The tuned handshake the tests start from; heartbeats are disabled via
    /// TuneOk so no watchdog ever fires mid-scenario.</summary>
    private static async Task HandshakeAsync(WireClient client)
    {
        await SendHeaderAsync(client);
        _ = await client.ReadMethodAsync(10, 10); // connection.start
        await client.SendAsync(StartOkFrame(PlainResponse("guest", "guest")));
        _ = await client.ReadMethodAsync(10, 30); // connection.tune
        await client.SendAsync(TuneOkFrame(2047, 131072, 0));
        await client.SendAsync(OpenFrame("/"));
    }

    // ---------- evil-client wire helpers ----------

    /// <summary>Bytes of the AMQP 0-9-1 protocol header: "AMQP" + 0x00 0x00 0x09 0x01.</summary>
    private static byte[] ProtocolHeaderBytes => "AMQP\x00\x00\x09\x01"u8.ToArray();

    private static Task SendHeaderAsync(WireClient client) => client.SendAsync(ProtocolHeaderBytes);

    private static byte[] PlainResponse(string username, string password) =>
        // PLAIN: authzid NUL authcid NUL password.
        Encoding.UTF8.GetBytes($"\0{username}\0{password}");

    private static byte[] StartOkFrame(byte[] plainResponse)
    {
        AmqpMethod method = NewMethod("connection.start-ok");
        method.Set("client-properties", new FieldTable([new("product", FieldValue.From("evil-client"))]));
        method.Set("mechanism", "PLAIN");
        method.Set("response", plainResponse);
        method.Set("locale", "en_US");
        return MethodFrameOn(0, method);
    }

    private static byte[] TuneOkFrame(ushort channelMax, uint frameMax, ushort heartbeat)
    {
        AmqpMethod method = NewMethod("connection.tune-ok");
        method.Set("channel-max", (short)channelMax);
        method.Set("frame-max", (int)frameMax);
        method.Set("heartbeat", (short)heartbeat);
        return MethodFrameOn(0, method);
    }

    private static byte[] OpenFrame(string vhost)
    {
        AmqpMethod method = NewMethod("connection.open");
        method.Set("virtual-host", vhost);
        method.Set("capabilities", "");
        method.Set("insist", false);
        return MethodFrameOn(0, method);
    }

    private static AmqpMethod ChannelOpenFrame()
    {
        AmqpMethod method = NewMethod("channel.open");
        method.Set("out-of-band", "");
        return method;
    }

    private static AmqpMethod TxSelectFrame() => NewMethod("tx.select");

    private static AmqpMethod CommitFrame() => NewMethod("tx.commit");

    private static AmqpMethod RollbackFrame() => NewMethod("tx.rollback");

    private static AmqpMethod ConfirmSelectFrame()
    {
        AmqpMethod method = NewMethod("confirm.select");
        method.Set("nowait", false);
        return method;
    }

    private static AmqpMethod QueueDeclareFrame(
        ushort channel,
        string queue,
        bool durable = false,
        bool passive = false,
        FieldTable? arguments = null)
    {
        AmqpMethod method = NewMethod("queue.declare");
        method.Set("ticket", (short)0);
        method.Set("queue", queue);
        method.Set("passive", passive);
        method.Set("durable", durable);
        method.Set("exclusive", false);
        method.Set("auto-delete", false);
        method.Set("nowait", false);
        method.Set("arguments", arguments ?? new FieldTable());
        return method;
    }

    private static AmqpMethod ExchangeDeclareFrame(string exchange, string type)
    {
        AmqpMethod method = NewMethod("exchange.declare");
        method.Set("ticket", (short)0);
        method.Set("exchange", exchange);
        method.Set("type", type);
        method.Set("passive", false);
        method.Set("durable", false);
        method.Set("auto-delete", false);
        method.Set("internal", false);
        method.Set("nowait", false);
        method.Set("arguments", new FieldTable());
        return method;
    }

    private static AmqpMethod QueueBindFrame(string queue, string exchange, string routingKey)
    {
        AmqpMethod method = NewMethod("queue.bind");
        method.Set("ticket", (short)0);
        method.Set("queue", queue);
        method.Set("exchange", exchange);
        method.Set("routing-key", routingKey);
        method.Set("nowait", false);
        method.Set("arguments", new FieldTable());
        return method;
    }

    private static AmqpMethod PublishFrame(
        ushort channel,
        string exchange,
        string routingKey,
        bool mandatory = false,
        bool immediate = false)
    {
        AmqpMethod method = NewMethod("basic.publish");
        method.Set("ticket", (short)0);
        method.Set("exchange", exchange);
        method.Set("routing-key", routingKey);
        method.Set("mandatory", mandatory);
        method.Set("immediate", immediate);
        return method;
    }

    private static AmqpMethod GetFrame(ushort channel, string queue, bool noAck = false)
    {
        AmqpMethod method = NewMethod("basic.get");
        method.Set("ticket", (short)0);
        method.Set("queue", queue);
        method.Set("no-ack", noAck);
        return method;
    }

    private static AmqpMethod AckFrame(long deliveryTag, bool multiple = false)
    {
        AmqpMethod method = NewMethod("basic.ack");
        method.Set("delivery-tag", deliveryTag);
        method.Set("multiple", multiple);
        return method;
    }

    private static AmqpMethod NackFrame(long deliveryTag, bool multiple = false, bool requeue = true)
    {
        AmqpMethod method = NewMethod("basic.nack");
        method.Set("delivery-tag", deliveryTag);
        method.Set("multiple", multiple);
        method.Set("requeue", requeue);
        return method;
    }

    private static AmqpMethod RejectFrame(long deliveryTag, bool requeue)
    {
        AmqpMethod method = NewMethod("basic.reject");
        method.Set("delivery-tag", deliveryTag);
        method.Set("requeue", requeue);
        return method;
    }

    private static AmqpMethod RecoverFrame()
    {
        AmqpMethod method = NewMethod("basic.recover");
        method.Set("requeue", true);
        return method;
    }

    private static AmqpMethod ChannelCloseFrame()
    {
        AmqpMethod method = NewMethod("channel.close");
        method.Set("reply-code", (short)200);
        method.Set("reply-text", "");
        method.Set("class-id", (short)0);
        method.Set("method-id", (short)0);
        return method;
    }

    private static AmqpMethod NewMethod(string name) => MethodRegistry.TryGetByName(name, out var schema)
        ? new AmqpMethod(schema!)
        : throw new InvalidOperationException($"Registry is missing {name} (Task 3 guarantee)");

    /// <summary>Frames a method object on the given channel: the payload is class-id +
    /// method-id + arguments, sliced from MethodCodec's encoding.</summary>
    private static byte[] MethodFrameOn(ushort channel, AmqpMethod method)
    {
        var payloadWriter = new ByteWriter();
        MethodCodec.WriteMethod(ref payloadWriter, method);
        byte[] payload = payloadWriter.ToArray();
        var frame = new ByteWriter();
        FrameWriter.WriteMethod(ref frame, channel, method.ClassId, method.MethodId, payload.AsSpan(4));
        return frame.ToArray();
    }

    private static byte[] ContentHeaderFrameOn(ushort channel, long bodySize, ContentProperties properties)
    {
        var frame = new ByteWriter();
        FrameWriter.WriteContentHeader(ref frame, channel, classId: 60, bodySize, properties);
        return frame.ToArray();
    }

    private static byte[] BodyFrameOn(ushort channel, byte[] payload)
    {
        var frame = new ByteWriter();
        FrameWriter.WriteBody(ref frame, channel, payload, FrameMax);
        return frame.ToArray();
    }

    private const uint FrameMax = 131072;

    private static async Task DeclareQueueAsync(WireClient client, ushort channel, string queue, FieldTable? arguments = null)
    {
        await client.SendAsync(MethodFrameOn(channel, QueueDeclareFrame(channel, queue, arguments: arguments)));
        _ = await client.ReadMethodOnChannelAsync(channel, 50, 11);
    }

    private static async Task DeclareExchangeAsync(WireClient client, ushort channel, string exchange, string type)
    {
        await client.SendAsync(MethodFrameOn(channel, ExchangeDeclareFrame(exchange, type)));
        _ = await client.ReadMethodOnChannelAsync(channel, 40, 11);
    }

    private static async Task BindQueueAsync(WireClient client, ushort channel, string queue, string exchange)
    {
        await client.SendAsync(MethodFrameOn(channel, QueueBindFrame(queue, exchange, routingKey: string.Empty)));
        _ = await client.ReadMethodOnChannelAsync(channel, 50, 21);
    }

    private static async Task PublishAsync(
        WireClient client,
        ushort channel,
        string exchange,
        string routingKey,
        string body = "m",
        bool mandatory = false)
    {
        await client.SendAsync(MethodFrameOn(channel, PublishFrame(channel, exchange, routingKey, mandatory)));
        await client.SendAsync(ContentHeaderFrameOn(
            channel,
            bodySize: Encoding.UTF8.GetByteCount(body),
            properties: new ContentProperties(ContentType: "text/plain")));
        await client.SendAsync(BodyFrameOn(channel, Encoding.UTF8.GetBytes(body)));
    }

    private static void AppendPublish(
        MemoryStream batch, ushort channel, string exchange, string routingKey, string body)
    {
        AppendFrame(batch, MethodFrameOn(channel, PublishFrame(channel, exchange, routingKey)));
        AppendFrame(batch, ContentHeaderFrameOn(
            channel,
            bodySize: Encoding.UTF8.GetByteCount(body),
            properties: new ContentProperties(ContentType: "text/plain")));
        AppendFrame(batch, BodyFrameOn(channel, Encoding.UTF8.GetBytes(body)));
    }

    private static void AppendFrame(MemoryStream batch, byte[] frame) => batch.Write(frame, 0, frame.Length);

    private static async Task<(AmqpMethod GetOk, ContentHeader Header, byte[] Body)> BasicGetAsync(
        WireClient client, ushort channel, string queue)
    {
        await client.SendAsync(MethodFrameOn(channel, GetFrame(channel, queue)));
        AmqpMethod getOk = await client.ReadMethodOnChannelAsync(channel, 60, 71);
        (ContentHeader header, byte[] body) = await client.ReadContentOnChannelAsync(channel);
        return (getOk, header, body);
    }

    private static async Task AssertGetEmptyAsync(WireClient client, ushort channel, string queue)
    {
        await client.SendAsync(MethodFrameOn(channel, GetFrame(channel, queue)));
        AmqpMethod empty = await client.ReadMethodOnChannelAsync(channel, 60, 72);
        Assert.Equal(string.Empty, empty.Get("cluster-id"));
    }

    /// <summary>Polls a background condition the writer chain may complete just after
    /// the frame the test already read (teardown requeue, recover requeue).</summary>
    private static async Task WaitUntilAsync(Func<bool> condition, string message)
    {
        for (int attempt = 0; attempt < 200; attempt++)
        {
            if (condition())
            {
                return;
            }

            await Task.Delay(5);
        }

        throw new TimeoutException(message);
    }

    /// <summary>Reads the server's channel.close on the given channel (soft error
    /// close: class 20 method 40), returning all four fields.</summary>
    private static async Task<(ushort Code, string Text, ushort ClassId, ushort MethodId)> ReadChannelCloseAsync(
        WireClient client, ushort channel)
    {
        AmqpMethod close = await client.ReadMethodOnChannelAsync(channel, 20, 40);
        return (
            (ushort)(short)close.Get("reply-code")!, // wire type is short-int, always positive here
            (string)close.Get("reply-text")!,
            (ushort)(short)close.Get("class-id")!,
            (ushort)(short)close.Get("method-id")!);
    }

    /// <summary>Stops the server and disposes the client, so a failing scenario never
    /// dangles past the assertion.</summary>
    private static async Task ShakeDownAsync(AmqpBrokerServer server, WireClient client)
    {
        await client.DisposeAsync();
        await server.StopAsync();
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

    private static (AmqpBrokerServer Server, WireClient Client, InMemoryEngine Engine) SpawnServer(
        BrokerDiagnostics? diagnostics = null)
    {
        BrokerServerOptions options = NewOptions();
        var engine = new InMemoryEngine(options.Vhosts);
        var pair = TransportPair.Create();
        var server = new AmqpBrokerServer(
            options, engine, new TransportPairConnectionListener(pair), diagnostics);
        server.StartAsync();
        return (server, new WireClient(pair.TransportClient), engine);
    }

    /// <summary>
    /// The client half of a TransportPair: sends raw byte frames and decodes the
    /// real bytes the broker produces through the FrameDecoder, keeping undecodable
    /// partials across calls exactly as a real socket client would.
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

        public ValueTask DisposeAsync() => side.CompleteAsync();

        /// <summary>Reads the next method frame of any (class, method) pair on channel 0.</summary>
        public Task<AmqpMethod> ReadMethodAsync(int timeoutMs = 5_000) => ReadMethodAsync(0, 0, timeoutMs);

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

                AmqpFrame frame = _inbox.Dequeue();
                if (frame.Type != AmqpFrame.FrameMethod)
                {
                    continue;
                }

                var reader = new ByteReader(frame.Payload.Span);
                ushort actualClass = reader.ReadUShort();
                ushort actualMethod = reader.ReadUShort();
                if ((classId != 0 && actualClass != classId)
                    || (methodId != 0 && actualMethod != methodId))
                {
                    throw new InvalidOperationException(
                        $"Expected a method frame ({classId},{methodId}) but got ({actualClass},{actualMethod})");
                }

                return Decode(actualClass, actualMethod, ref reader);
            }
        }

        /// <summary>Channel-discriminating read: only method frames on the given
        /// channel count; a matching (or wildcard) reply somewhere else is a
        /// cross-talk failure, never silently consumed.</summary>
        public async Task<AmqpMethod> ReadMethodOnChannelAsync(
            ushort channel, ushort classId = 0, ushort methodId = 0, int timeoutMs = 5_000)
        {
            using var cts = new CancellationTokenSource(timeoutMs);
            while (true)
            {
                if (_inbox.Count == 0)
                {
                    await PumpAsync(cts.Token);
                    continue;
                }

                AmqpFrame frame = _inbox.Dequeue();
                if (frame.Type != AmqpFrame.FrameMethod)
                {
                    continue;
                }

                var reader = new ByteReader(frame.Payload.Span);
                ushort actualClass = reader.ReadUShort();
                ushort actualMethod = reader.ReadUShort();
                if (frame.Channel != channel)
                {
                    throw new InvalidOperationException(
                        $"Cross-talk: expected ({classId},{methodId}) on channel {channel} " +
                        $"but the next method frame was ({actualClass},{actualMethod}) on channel {frame.Channel}");
                }

                if ((classId != 0 && actualClass != classId)
                    || (methodId != 0 && actualMethod != methodId))
                {
                    throw new InvalidOperationException(
                        $"Expected a method frame ({classId},{methodId}) on channel {channel} " +
                        $"but got ({actualClass},{actualMethod})");
                }

                return Decode(actualClass, actualMethod, ref reader);
            }
        }

        /// <summary>Reads a complete content sequence on the channel: one header frame
        /// then body frames until the declared size is reached. A method frame in
        /// between is a failure, not a skip.</summary>
        public async Task<(ContentHeader Header, byte[] Body)> ReadContentOnChannelAsync(
            ushort channel, int timeoutMs = 5_000)
        {
            using var cts = new CancellationTokenSource(timeoutMs);
            ContentHeader? header = null;
            var body = new List<byte>();
            while (true)
            {
                if (_inbox.Count == 0)
                {
                    await PumpAsync(cts.Token);
                    continue;
                }

                AmqpFrame frame = _inbox.Dequeue();
                if (frame.Type == AmqpFrame.FrameMethod)
                {
                    throw new InvalidOperationException(
                        $"A method frame arrived on channel {frame.Channel} where content was expected");
                }

                if (frame.Channel != channel)
                {
                    throw new InvalidOperationException(
                        $"Cross-talk: content was expected on channel {channel} but arrived on channel {frame.Channel}");
                }

                if (frame.Type == AmqpFrame.FrameHeader)
                {
                    if (header is not null)
                    {
                        throw new InvalidOperationException("A second content header frame arrived in one sequence");
                    }

                    var reader = new ByteReader(frame.Payload.Span);
                    header = ContentHeaderCodec.Read(ref reader);
                }
                else
                {
                    body.AddRange(frame.Payload.ToArray());
                }

                if (header is not null && body.Count >= header.BodySize)
                {
                    return (header, body.ToArray());
                }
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

        private void CopyIn(ReadOnlySequence<byte> bytes)
        {
            if (bytes.IsEmpty)
            {
                return;
            }

            long needed = _length + bytes.Length;
            if (needed > _buffer.Length)
            {
                int grown = (int)Math.Max(needed, _buffer.Length * 2L);
                Array.Resize(ref _buffer, grown);
            }

            bytes.CopyTo(_buffer.AsSpan(_length, (int)bytes.Length));
            _length += (int)bytes.Length;
        }

        private void DecodeAvailable()
        {
            if (_length == 0)
            {
                return;
            }

            var buffer = new ReadOnlySequence<byte>(_buffer, 0, _length);
            var frames = new List<AmqpFrame>();
            _ = FrameDecoder.ReadFrames(ref buffer, frames, uint.MaxValue); // throws on hard wire errors
            int remaining = (int)buffer.Length;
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
            MethodSchema? schema = MethodRegistry.Schema(classId, methodId)
                ?? throw new InvalidOperationException($"Method ({classId},{methodId}) is not in the registry");
            return MethodCodec.ReadMethod(ref reader, schema);
        }
    }
}
