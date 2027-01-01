using System.Collections;
using System.Diagnostics;
using System.Reflection;
using System.Text;
using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Memory;
using RedisMQ.Broker.Protocol;
using RedisMQ.Broker.Server;
using Xunit;

namespace RedisMQ.Broker.Tests;

// Direct ChannelContext tests for consumer-path failure handling and teardown races.
// These paths need a write to fail after the channel already admitted a delivery, or
// teardown to win between the claim and its write; the deterministic host double lets
// the test force either ordering without racing a socket.
[Collection("ActivitySource")]
public sealed class ChannelContextTests
{
    private static CancellationToken Cancellation => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Failed_get_write_logs_delivery_failed_stops_span_and_abandons_queued_reply()
    {
        var sink = new RecordingLogSink();
        using var activities = new ActivityCollector();
        using var diag = new BrokerDiagnostics("ctx-get-fail", sink);
        using var engine = new InMemoryEngine(["/"], diag);
        var failure = new IOException("get wire failed");
        var host = new FakeDeliveryHost { MethodWriteFailure = failure };
        var runtime = new BrokerRuntimeState();
        engine.DeclareQueue(new QueueInfo("/", "q"));
        engine.Enqueue("/", "q", new ContentProperties(), [0x01], "", "q");
        engine.Enqueue("/", "q", new ContentProperties(), [0x02], "", "q");
        var channel = Open(engine, host, diag, runtime);

        Assert.Same(ChannelOutcomeChain.Instance, channel.OnMethod(BasicGet("q", noAck: false)));
        Assert.Same(ChannelOutcomeChain.Instance, channel.OnMethod(BasicGet("q", noAck: false)));

        var thrown = await Assert.ThrowsAsync<IOException>(
            () => channel.FlushWriterChainAsync(Cancellation));

        Assert.Same(failure, thrown);
        Assert.Equal(1, host.MethodWriteCount);
        Assert.Equal(0, host.ContentWriteCount);
        var log = Assert.Single(sink.Entries, e => e.Event == BrokerLogEvent.DeliveryFailed);
        Assert.Equal(BrokerLogLevel.Warning, log.Level);
        Assert.Equal("get write failed", log.Message);
        Assert.Same(failure, log.Exception);
        Assert.Contains(log.Data!, pair => pair.Key == "queue" && Equals(pair.Value, "q"));

        var stopped = DeliverSpans(activities, "ctx-get-fail");
        Assert.Equal(2, stopped.Count);
        var failed = Assert.Single(stopped, a => Equals(a.GetTagItem("redismq.outcome"), "error"));
        Assert.Equal(ActivityStatusCode.Error, failed.Status);
        Assert.Equal(1L, (long)failed.GetTagItem("redismq.delivery.tag")!);
        var abandoned = Assert.Single(stopped, a => Equals(a.GetTagItem("redismq.outcome"), "abandoned"));
        Assert.Equal(ActivityStatusCode.Unset, abandoned.Status);
        Assert.Equal(2L, (long)abandoned.GetTagItem("redismq.delivery.tag")!);
        Assert.Equal(2, Assert.Single(runtime.UnackedSnapshot()).Value);

        // A failed write must leave both claimed messages recoverable by teardown.
        channel.TearDownActiveConsumers();
        Assert.Empty(runtime.UnackedSnapshot());
        List<InMemoryMessage> requeued = [];
        while (engine.TryClaimForGet("/", "q", out var message, out _) == GetClaimOutcome.Claimed)
        {
            requeued.Add(message!);
        }

        Assert.Equal(2, requeued.Count);
        Assert.All(requeued, message => Assert.True(message.Redelivered));
    }

    [Fact]
    public async Task Failed_delivery_write_logs_delivery_failed_and_stops_span_as_error()
    {
        var sink = new RecordingLogSink();
        using var activities = new ActivityCollector();
        using var diag = new BrokerDiagnostics("ctx-delivery-fail", sink);
        using var engine = new InMemoryEngine(["/"], diag);
        var failure = new IOException("delivery wire failed");
        var host = new FakeDeliveryHost { DeliveryWriteFailure = failure };
        var runtime = new BrokerRuntimeState();
        engine.DeclareQueue(new QueueInfo("/", "q"));
        engine.Enqueue("/", "q", new ContentProperties(), [0x2A], "", "q");
        var channel = Open(engine, host, diag, runtime);

        var outcome = channel.OnMethod(BasicConsume("q", "ct", noAck: false, nowait: true));
        Assert.IsType<ChannelOutcomeSilent>(outcome);
        await host.FirstDeliveryAttempt.Task.WaitAsync(TimeSpan.FromSeconds(5), Cancellation);
        await WaitUntilAsync(
            () => sink.Entries.Any(e => e.Event == BrokerLogEvent.DeliveryFailed)
                && DeliverSpans(activities, "ctx-delivery-fail").Count == 1,
            "the failed delivery write was not logged and its span was not stopped",
            Cancellation);

        var log = Assert.Single(sink.Entries, e => e.Event == BrokerLogEvent.DeliveryFailed);
        Assert.Equal(BrokerLogLevel.Warning, log.Level);
        Assert.Equal("delivery write failed", log.Message);
        Assert.Same(failure, log.Exception);
        Assert.Contains(log.Data!, pair => pair.Key == "queue" && Equals(pair.Value, "q"));
        var stopped = Assert.Single(DeliverSpans(activities, "ctx-delivery-fail"));
        Assert.Equal("error", stopped.GetTagItem("redismq.outcome"));
        Assert.Equal(ActivityStatusCode.Error, stopped.Status);
        Assert.Equal(1L, (long)stopped.GetTagItem("redismq.delivery.tag")!);
        Assert.Equal(1, Assert.Single(runtime.UnackedSnapshot()).Value);

        // Teardown still owns the admitted ledger entry and puts the message back.
        channel.TearDownActiveConsumers();
        Assert.Empty(runtime.UnackedSnapshot());
        Assert.Equal(GetClaimOutcome.Claimed, engine.TryClaimForGet("/", "q", out var requeued, out _));
        Assert.True(requeued!.Redelivered);
        Assert.Equal([0x2A], requeued.Body);
    }

    [Fact]
    public async Task Get_racing_channel_teardown_requeues_claim_without_a_delivery_span()
    {
        var sink = new RecordingLogSink();
        using var activities = new ActivityCollector();
        using var diag = new BrokerDiagnostics("ctx-get-teardown", sink);
        using var engine = new InMemoryEngine(["/"], diag);
        var host = new FakeDeliveryHost();
        var runtime = new BrokerRuntimeState();
        engine.DeclareQueue(new QueueInfo("/", "q"));
        engine.Enqueue("/", "q", new ContentProperties(), [0x33], "", "q");
        var channel = Open(engine, host, diag, runtime);
        channel.TearDownActiveConsumers();

        var outcome = channel.OnMethod(BasicGet("q", noAck: false));
        Assert.Same(ChannelOutcomeChain.Instance, outcome);
        await channel.FlushWriterChainAsync(Cancellation);

        var reply = Assert.Single(host.MethodWrites);
        Assert.Equal("basic.get-empty", reply.Schema.Name);
        Assert.Equal("", reply.Get("cluster-id"));
        Assert.Equal(0, host.ContentWriteCount);
        Assert.Empty(runtime.UnackedSnapshot());
        Assert.Empty(DeliverSpans(activities, "ctx-get-teardown"));
        Assert.Equal(GetClaimOutcome.Claimed, engine.TryClaimForGet("/", "q", out var requeued, out _));
        Assert.True(requeued!.Redelivered);
        Assert.Equal([0x33], requeued.Body);
    }

    [Fact]
    public void Consumer_refuses_delivery_after_teardown_without_ledger_or_metric_side_effects()
    {
        var sink = new RecordingLogSink();
        using var activities = new ActivityCollector();
        using var meter = new MeterCollector();
        using var diag = new BrokerDiagnostics("ctx-refuse", sink);
        using var engine = new InMemoryEngine(["/"], diag);
        var capturing = new ConsumerCapturingEngine(engine);
        var host = new FakeDeliveryHost();
        var runtime = new BrokerRuntimeState();
        engine.DeclareQueue(new QueueInfo("/", "q"));
        var channel = Open(capturing, host, diag, runtime);

        var outcome = channel.OnMethod(BasicConsume("q", "ct", noAck: false, nowait: true));
        Assert.IsType<ChannelOutcomeSilent>(outcome);
        var consumer = Assert.IsAssignableFrom<IQueueConsumer>(capturing.RegisteredConsumer);
        channel.TearDownActiveConsumers();

        var message = new InMemoryMessage(new ContentProperties(), [0x44], "", "q", 1);
        Assert.False(consumer.TryAdmitForDelivery(message));
        Assert.Empty(host.DeliveryWrites);
        Assert.Empty(host.MethodWrites);
        Assert.Empty(runtime.UnackedSnapshot());
        Assert.Equal(0, engine.ConsumerCountOf("/", "q"));
        Assert.Empty(DeliverSpans(activities, "ctx-refuse"));
        Assert.DoesNotContain(
            meter.For("redismq.deliveries"),
            r => r.Tags["broker.instance"] is "ctx-refuse");
    }

    [Fact]
    public async Task Teardown_abandons_pending_get_write_and_requeues_its_message()
    {
        var sink = new RecordingLogSink();
        using var activities = new ActivityCollector();
        using var diag = new BrokerDiagnostics("ctx-abandon", sink);
        using var engine = new InMemoryEngine(["/"], diag);
        var host = new FakeDeliveryHost();
        var runtime = new BrokerRuntimeState();
        engine.DeclareQueue(new QueueInfo("/", "q"));
        engine.Enqueue("/", "q", new ContentProperties(), [0x55], "", "q");
        var channel = Open(engine, host, diag, runtime);

        Assert.Same(ChannelOutcomeChain.Instance, channel.OnMethod(BasicGet("q", noAck: false)));
        channel.TearDownActiveConsumers();

        Assert.Empty(host.MethodWrites);
        Assert.Equal(0, host.ContentWriteCount);
        var stopped = Assert.Single(DeliverSpans(activities, "ctx-abandon"));
        Assert.Equal("abandoned", stopped.GetTagItem("redismq.outcome"));
        Assert.Equal(ActivityStatusCode.Unset, stopped.Status);
        Assert.Equal(1L, (long)stopped.GetTagItem("redismq.delivery.tag")!);
        Assert.DoesNotContain(sink.Entries, e => e.Event == BrokerLogEvent.DeliveryFailed);

        // The pending job was removed, so a later drain cannot resurrect the write.
        await channel.FlushWriterChainAsync(Cancellation);
        Assert.Empty(host.MethodWrites);
        Assert.Equal(0, host.ContentWriteCount);

        Assert.Empty(runtime.UnackedSnapshot());
        Assert.Equal(GetClaimOutcome.Claimed, engine.TryClaimForGet("/", "q", out var requeued, out _));
        Assert.True(requeued!.Redelivered);
        Assert.Equal([0x55], requeued.Body);
    }

    [Fact]
    public void Teardown_abandons_a_queued_consumer_delivery_and_requeues_it()
    {
        using var activities = new ActivityCollector();
        using var diag = new BrokerDiagnostics("ctx-consumer-abandon");
        using var engine = new InMemoryEngine(["/"], diag);
        var host = new FakeDeliveryHost();
        var runtime = new BrokerRuntimeState();
        engine.DeclareQueue(new QueueInfo("/", "q"));
        var channel = Open(engine, host, diag, runtime);

        Assert.IsType<ChannelOutcomeSilent>(channel.OnMethod(BasicConsume("q", "ct", noAck: false, nowait: true)));
        var entries = Assert.IsAssignableFrom<IDictionary>(
            typeof(ChannelContext).GetField(
                "_consumerEntries", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(channel));
        var message = new InMemoryMessage(
            new ContentProperties(), [0x71], "", "q", 71UL, false, null, 0);
        var consumer = Assert.IsAssignableFrom<IQueueConsumer>(entries["ct"]);
        Assert.True(consumer.TryAdmitForDelivery(message));

        channel.TearDownActiveConsumers();

        Assert.Empty(host.DeliveryWrites);
        var stopped = Assert.Single(DeliverSpans(activities, "ctx-consumer-abandon"));
        Assert.Equal("abandoned", stopped.GetTagItem("redismq.outcome"));
        Assert.Empty(runtime.UnackedSnapshot());
        Assert.Equal(GetClaimOutcome.Claimed, engine.TryClaimForGet("/", "q", out var requeued, out _));
        Assert.True(requeued!.Redelivered);
        Assert.Equal([0x71], requeued.Body);
    }

    [Fact]
    public void Basic_cancel_with_nowait_returns_silent()
    {
        using var diag = new BrokerDiagnostics("ctx-cancel-nowait");
        using var engine = new InMemoryEngine(["/"], diag);
        var host = new FakeDeliveryHost();
        var channel = Open(engine, host, diag, new BrokerRuntimeState());

        var method = NewMethod("basic.cancel");
        method.Set("consumer-tag", "unknown");
        method.Set("nowait", true);

        Assert.IsType<ChannelOutcomeSilent>(channel.OnMethod(method));
    }

    [Fact]
    public void Basic_get_missing_queue_and_exclusive_held_return_soft_errors()
    {
        using var diag = new BrokerDiagnostics("ctx-get-soft");
        using var engine = new InMemoryEngine(["/"], diag);
        var host = new FakeDeliveryHost();
        var channel = Open(engine, host, diag, new BrokerRuntimeState());

        var missing = Assert.IsType<ChannelOutcomeSoftError>(
            channel.OnMethod(BasicGet("missing", noAck: false)));
        Assert.Equal(AmqpConstants.NotFound, missing.Code);
        Assert.Contains("no queue 'missing'", missing.Text, StringComparison.Ordinal);

        engine.DeclareQueue(new QueueInfo("/", "q"));
        Assert.Equal(
            ConsumeRegisterOutcome.Registered,
            engine.RegisterConsumer("/", "q", new ExclusiveConsumer()));

        var locked = Assert.IsType<ChannelOutcomeSoftError>(
            channel.OnMethod(BasicGet("q", noAck: false)));
        Assert.Equal(AmqpConstants.ResourceLocked, locked.Code);
        Assert.Contains("RESOURCE_LOCKED", locked.Text, StringComparison.Ordinal);
    }

    [Fact]
    public void Consumer_timeout_claim_waits_for_an_aged_unacked_delivery_and_fires_once()
    {
        using var diag = new BrokerDiagnostics("ctx-timeout");
        using var engine = new InMemoryEngine(["/"], diag);
        engine.DeclareQueue(new QueueInfo("/", "q"));
        engine.Enqueue("/", "q", new ContentProperties(), [0x61], "", "q");
        var host = new FakeDeliveryHost();
        var channel = Open(engine, host, diag, new BrokerRuntimeState());

        // No unacknowledged delivery yet: nothing to claim.
        Assert.False(channel.TryClaimConsumerTimeout(TimeSpan.FromHours(1), out _));

        Assert.Same(ChannelOutcomeChain.Instance, channel.OnMethod(BasicGet("q", noAck: false)));

        // The delivery is younger than the timeout, so the claim is refused without consuming it.
        Assert.False(channel.TryClaimConsumerTimeout(TimeSpan.FromHours(1), out var age));
        Assert.True(age >= TimeSpan.Zero);

        // Zero timeout claims it once; a second claim is refused because the claim is sticky.
        Assert.True(channel.TryClaimConsumerTimeout(TimeSpan.Zero, out _));
        Assert.False(channel.TryClaimConsumerTimeout(TimeSpan.Zero, out _));
    }

    [Fact]
    public void Publish_route_failure_counts_error_outcome_stops_span_and_rethrows()
    {
        var sink = new RecordingLogSink();
        using var activities = new ActivityCollector();
        using var meter = new MeterCollector();
        using var diag = new BrokerDiagnostics("ctx-pub-error", sink);
        using var engine = new InMemoryEngine(["/"], diag);
        engine.DeclareExchange(new ExchangeInfo("/", "ex", "direct"));
        var failing = new ConsumerCapturingEngine(
            engine,
            routeTo: (_, _, _) => throw new InvalidOperationException("route failed"));
        var host = new FakeDeliveryHost();
        var channel = Open(failing, host, diag, new BrokerRuntimeState());

        var publish = NewMethod("basic.publish");
        publish.Set("ticket", (short)0);
        publish.Set("exchange", "ex");
        publish.Set("routing-key", "rk");
        publish.Set("mandatory", false);
        publish.Set("immediate", false);
        Assert.IsType<ChannelOutcomeSilent>(channel.OnMethod(publish));

        var headerWriter = new ByteWriter();
        ContentHeaderCodec.Write(headerWriter, classId: 60, bodySize: 0, new ContentProperties());
        var header = new AmqpFrame(AmqpFrame.FrameHeader, 1, headerWriter.ToArray());

        var thrown = Assert.Throws<InvalidOperationException>(() => channel.OnContent(header));
        Assert.Equal("route failed", thrown.Message);

        var publishRecord = Assert.Single(
            meter.For("redismq.publishes"),
            r => r.Tags["broker.instance"] is "ctx-pub-error");
        Assert.Equal("error", publishRecord.Tags["outcome"]);
        var span = Assert.Single(
            activities.Stopped,
            a => a.OperationName == "amqp.publish"
                && Equals(a.GetTagItem("broker.instance"), "ctx-pub-error"));
        Assert.Equal("error", span.GetTagItem("redismq.publish.outcome"));
        Assert.Equal(ActivityStatusCode.Error, span.Status);
    }

    [Fact]
    public void Exchange_declare_losing_creation_race_compares_against_the_winner()
    {
        using var diag = new BrokerDiagnostics("ctx-ex-race");
        using var engine = new InMemoryEngine(["/"], diag);
        var winner = new ExchangeInfo("/", "ex", "direct", Durable: true);
        var racing = new ConsumerCapturingEngine(
            engine,
            getExchange: (vhost, name) => name == "ex" ? null : engine.GetExchange(vhost, name),
            declareExchange: exchange => exchange.Name == "ex" ? winner : engine.DeclareExchange(exchange));
        var host = new FakeDeliveryHost();
        var channel = Open(racing, host, diag, new BrokerRuntimeState());

        var method = NewMethod("exchange.declare");
        method.Set("ticket", (short)0);
        method.Set("exchange", "ex");
        method.Set("type", "direct");
        method.Set("passive", false);
        method.Set("durable", false); // the winner said durable:true
        method.Set("auto-delete", false);
        method.Set("internal", false);
        method.Set("nowait", false);
        method.Set("arguments", new FieldTable());

        var outcome = Assert.IsType<ChannelOutcomeSoftError>(channel.OnMethod(method));
        Assert.Equal(AmqpConstants.PreconditionFailed, outcome.Code);
        Assert.Contains("inequivalent arg 'durable' for exchange 'ex'", outcome.Text, StringComparison.Ordinal);
    }

    [Fact]
    public void Queue_declare_losing_creation_race_compares_against_the_winner()
    {
        using var diag = new BrokerDiagnostics("ctx-q-race");
        using var engine = new InMemoryEngine(["/"], diag);
        var winner = new QueueInfo("/", "q", Durable: true);
        var racing = new ConsumerCapturingEngine(
            engine,
            getQueue: (vhost, name) => name == "q" ? null : engine.GetQueue(vhost, name),
            declareQueue: queue => queue.Name == "q" ? winner : engine.DeclareQueue(queue));
        var host = new FakeDeliveryHost();
        var channel = Open(racing, host, diag, new BrokerRuntimeState());

        var method = NewMethod("queue.declare");
        method.Set("ticket", (short)0);
        method.Set("queue", "q");
        method.Set("passive", false);
        method.Set("durable", false); // the winner said durable:true
        method.Set("exclusive", false);
        method.Set("auto-delete", false);
        method.Set("nowait", false);
        method.Set("arguments", new FieldTable());

        var outcome = Assert.IsType<ChannelOutcomeSoftError>(channel.OnMethod(method));
        Assert.Equal(AmqpConstants.PreconditionFailed, outcome.Code);
        Assert.Contains("inequivalent arg 'durable' for queue 'q'", outcome.Text, StringComparison.Ordinal);
    }

    [Fact]
    public void Basic_consume_disappearing_before_registration_returns_not_found()
    {
        using var diag = new BrokerDiagnostics("ctx-consume-race");
        using var engine = new InMemoryEngine(["/"], diag);
        engine.DeclareQueue(new QueueInfo("/", "q"));
        var racing = new ConsumerCapturingEngine(
            engine,
            registerConsumer: (_, _, _) => ConsumeRegisterOutcome.QueueNotFound);
        var host = new FakeDeliveryHost();
        var channel = Open(racing, host, diag, new BrokerRuntimeState());

        var outcome = Assert.IsType<ChannelOutcomeSoftError>(
            channel.OnMethod(BasicConsume("q", "ct", noAck: false, nowait: false)));
        Assert.Equal(AmqpConstants.NotFound, outcome.Code);
        Assert.Contains("no queue 'q'", outcome.Text, StringComparison.Ordinal);
    }

    [Fact]
    public void Unimplemented_methods_in_class_and_queue_and_tx_ranges_return_not_implemented()
    {
        using var diag = new BrokerDiagnostics("ctx-unimplemented");
        using var engine = new InMemoryEngine(["/"], diag);
        var host = new FakeDeliveryHost();
        var channel = Open(engine, host, diag, new BrokerRuntimeState());

        foreach (var name in new[] { "connection.tune-ok", "channel.flow-ok", "queue.purge", "tx.select-ok" })
        {
            var outcome = Assert.IsType<ChannelOutcomeHardError>(channel.OnMethod(NewMethod(name)));
            Assert.Equal(AmqpConstants.NotImplemented, outcome.Code);
            Assert.Contains("NOT_IMPLEMENTED", outcome.Text, StringComparison.Ordinal);
        }
    }

    [Theory]
    [InlineData(20, 41)]
    [InlineData(40, 20)]
    [InlineData(60, 35)]
    [InlineData(60, 100)]
    [InlineData(85, 20)]
    [InlineData(90, 40)]
    public void Unsupported_method_ids_in_running_classes_return_not_implemented(
        int classId,
        int methodId)
    {
        using var diag = new BrokerDiagnostics("ctx-unimplemented-id");
        using var engine = new InMemoryEngine(["/"], diag);
        var channel = Open(engine, new FakeDeliveryHost(), diag, new BrokerRuntimeState());
        var method = new AmqpMethod(new MethodSchema(
            (ushort)classId, (ushort)methodId,
            $"test.unsupported-{classId}-{methodId}", Direction.ClientToServer, []));

        var outcome = Assert.IsType<ChannelOutcomeHardError>(channel.OnMethod(method));

        Assert.Equal(AmqpConstants.NotImplemented, outcome.Code);
        Assert.Contains("NOT_IMPLEMENTED", outcome.Text, StringComparison.Ordinal);
        Assert.Equal(classId, outcome.ClassId);
        Assert.Equal(methodId, outcome.MethodId);
    }

    [Fact]
    public void Empty_transaction_settlement_batch_is_ignored()
    {
        using var diag = new BrokerDiagnostics("ctx-empty-tx-settlement");
        using var engine = new InMemoryEngine(["/"], diag);
        var channel = Open(engine, new FakeDeliveryHost(), diag, new BrokerRuntimeState());
        var transactionType = typeof(ChannelContext).GetNestedType(
            "TransactionState", BindingFlags.NonPublic)!;
        var transaction = Activator.CreateInstance(transactionType, nonPublic: true)!;
        var settlementType = typeof(ChannelContext).GetNestedType("TxSettle", BindingFlags.NonPublic)!;
        var emptyBatch = Activator.CreateInstance(typeof(List<>).MakeGenericType(settlementType))!;
        var batches = (IList)transactionType.GetProperty("SettleBatches")!.GetValue(transaction)!;
        batches.Add(emptyBatch);
        var apply = typeof(ChannelContext).GetMethod(
            "ApplyTxSettlements", BindingFlags.Instance | BindingFlags.NonPublic)!;

        apply.Invoke(channel, [transaction]);
    }

    [Fact]
    public void Missing_method_registry_entry_is_reported_by_the_channel_factory()
    {
        var factory = typeof(ChannelContext).GetMethod(
            "NewMethod", BindingFlags.Static | BindingFlags.NonPublic)!;

        var failure = Assert.Throws<TargetInvocationException>(
            () => factory.Invoke(null, ["missing.channel.method", null]));

        Assert.IsType<InvalidOperationException>(failure.InnerException);
    }

    [Fact]
    public void Concurrent_teardown_returns_when_another_teardown_wins_the_lock()
    {
        using var diag = new BrokerDiagnostics("ctx-teardown-race");
        using var engine = new InMemoryEngine(["/"], diag);
        var channel = Open(engine, new FakeDeliveryHost(), diag, new BrokerRuntimeState());
        var deliveryLock = typeof(ChannelContext).GetField(
            "_deliveryLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(channel)!;
        var tornDown = typeof(ChannelContext).GetField(
            "_consumersTornDown", BindingFlags.Instance | BindingFlags.NonPublic)!;
        using var attempted = new ManualResetEventSlim();
        Exception? failure = null;
        var worker = new Thread(() =>
        {
            attempted.Set();
            try
            {
                channel.TearDownActiveConsumers();
            }
            catch (Exception exception)
            {
                failure = exception;
            }
        });

        Monitor.Enter(deliveryLock);
        try
        {
            worker.Start();
            Assert.True(attempted.Wait(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));
            Assert.True(SpinWait.SpinUntil(
                () => (worker.ThreadState & System.Threading.ThreadState.WaitSleepJoin) != 0,
                TimeSpan.FromSeconds(5)));
            tornDown.SetValue(channel, true);
        }
        finally
        {
            Monitor.Exit(deliveryLock);
        }

        Assert.True(worker.Join(TimeSpan.FromSeconds(5)));
        Assert.Null(failure);
    }

    [Fact]
    public void Tx_publish_target_removed_before_commit_returns_partial_completion()
    {
        using var activities = new ActivityCollector();
        using var meter = new MeterCollector();
        using var diag = new BrokerDiagnostics("ctx-tx-missing-queue");
        using var engine = new InMemoryEngine(["/"], diag);
        engine.DeclareQueue(new QueueInfo("/", "q"));
        var removed = false;
        var hook = new ConsumerCapturingEngine(
            engine,
            getQueue: (vhost, name) => removed && name == "q" ? null : engine.GetQueue(vhost, name));
        var host = new FakeDeliveryHost();
        var channel = Open(hook, host, diag, new BrokerRuntimeState());

        Assert.IsAssignableFrom<ChannelOutcomeChain>(channel.OnMethod(NewMethod("tx.select")));
        Assert.IsAssignableFrom<ChannelOutcomeSilent>(
            Publish(channel, exchange: "", routingKey: "q", body: "gone"));
        removed = true;

        var commit = Assert.IsType<ChannelOutcomeSoftError>(
            channel.OnMethod(NewMethod("tx.commit")));
        Assert.Equal(AmqpConstants.PreconditionFailed, commit.Code);
        Assert.Contains("partial tx completion", commit.Text, StringComparison.Ordinal);

        var publishRecord = Assert.Single(
            meter.For("redismq.publishes"),
            record => record.Tags["broker.instance"] is "ctx-tx-missing-queue");
        Assert.Equal("refused", publishRecord.Tags["outcome"]);
        var span = Assert.Single(
            activities.Stopped,
            activity => activity.OperationName == "amqp.publish"
                && Equals(activity.GetTagItem("broker.instance"), "ctx-tx-missing-queue"));
        Assert.Equal("refused", span.GetTagItem("redismq.publish.outcome"));
        Assert.Equal(ActivityStatusCode.Error, span.Status);
    }

    [Fact]
    public void MarkClosed_is_idempotent()
    {
        using var diag = new BrokerDiagnostics("ctx-mark-closed");
        using var engine = new InMemoryEngine(["/"], diag);
        var host = new FakeDeliveryHost();
        var runtime = new BrokerRuntimeState();
        var channel = Open(engine, host, diag, runtime);
        Assert.Equal(1, runtime.ActiveChannels);

        channel.MarkClosed("first");
        channel.MarkClosed("second");

        Assert.Equal(0, runtime.ActiveChannels);
    }

    [Fact]
    public void Publish_tracks_content_phase_from_header_through_body()
    {
        using var diag = new BrokerDiagnostics("ctx-content-phase");
        using var engine = new InMemoryEngine(["/"], diag);
        engine.DeclareQueue(new QueueInfo("/", "q"));
        var host = new FakeDeliveryHost();
        var channel = Open(engine, host, diag, new BrokerRuntimeState());

        var publish = NewMethod("basic.publish");
        publish.Set("ticket", (short)0);
        publish.Set("exchange", "");
        publish.Set("routing-key", "q");
        publish.Set("mandatory", false);
        publish.Set("immediate", false);
        Assert.IsAssignableFrom<ChannelOutcomeSilent>(channel.OnMethod(publish));
        Assert.Equal(ChannelContext.ContentPhase.ExpectHeader, channel.PendingContentPhase);

        var headerWriter = new ByteWriter();
        ContentHeaderCodec.Write(headerWriter, classId: 60, bodySize: 2, new ContentProperties());
        Assert.IsAssignableFrom<ChannelOutcomeSilent>(
            channel.OnContent(new AmqpFrame(AmqpFrame.FrameHeader, 1, headerWriter.ToArray())));
        Assert.Equal(ChannelContext.ContentPhase.ExpectBody, channel.PendingContentPhase);

        Assert.IsAssignableFrom<ChannelOutcomeSilent>(
            channel.OnContent(new AmqpFrame(AmqpFrame.FrameBody, 1, Encoding.UTF8.GetBytes("hi"))));
        Assert.Equal(ChannelContext.ContentPhase.ExpectMethod, channel.PendingContentPhase);
    }

    private static ChannelOutcome Publish(
        ChannelContext channel,
        string exchange,
        string routingKey,
        string body,
        bool mandatory = false)
    {
        var publish = NewMethod("basic.publish");
        publish.Set("ticket", (short)0);
        publish.Set("exchange", exchange);
        publish.Set("routing-key", routingKey);
        publish.Set("mandatory", mandatory);
        publish.Set("immediate", false);
        var outcome = channel.OnMethod(publish);
        if (outcome is not ChannelOutcomeSilent)
        {
            return outcome;
        }

        var headerWriter = new ByteWriter();
        ContentHeaderCodec.Write(
            headerWriter,
            classId: 60,
            bodySize: Encoding.UTF8.GetByteCount(body),
            new ContentProperties(ContentType: "text/plain"));
        outcome = channel.OnContent(new AmqpFrame(AmqpFrame.FrameHeader, 1, headerWriter.ToArray()));
        if (outcome is not ChannelOutcomeSilent)
        {
            return outcome;
        }

        return channel.OnContent(new AmqpFrame(AmqpFrame.FrameBody, 1, Encoding.UTF8.GetBytes(body)));
    }

    private static ChannelContext Open(
        IRouteEngine engine,
        IChannelDeliveryHost host,
        BrokerDiagnostics diagnostics,
        BrokerRuntimeState runtime)
    {
        var channel = new ChannelContext(
            1, "/", engine, host,
            connectionId: "conn",
            diagnostics: diagnostics,
            runtime: runtime);
        var outcome = channel.OnMethod(NewMethod("channel.open"));
        Assert.IsAssignableFrom<ChannelOutcomeReply>(outcome);
        return channel;
    }

    private static List<Activity> DeliverSpans(ActivityCollector activities, string instance) =>
    [
        .. activities.Stopped.Where(a =>
            a.OperationName == "amqp.deliver"
            && Equals(a.GetTagItem("broker.instance"), instance)),
    ];

    private static async Task WaitUntilAsync(
        Func<bool> condition,
        string message,
        CancellationToken cancellationToken)
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            if (condition())
            {
                return;
            }

            await Task.Delay(10, cancellationToken);
        }

        Assert.Fail(message);
    }

    private static AmqpMethod NewMethod(string name) =>
        MethodRegistry.TryGetByName(name, out var schema)
            ? new AmqpMethod(schema!)
            : throw new InvalidOperationException($"Registry is missing {name}");

    private static AmqpMethod BasicGet(string queue, bool noAck)
    {
        var method = NewMethod("basic.get");
        method.Set("ticket", (short)0);
        method.Set("queue", queue);
        method.Set("no-ack", noAck);
        return method;
    }

    private static AmqpMethod BasicConsume(
        string queue,
        string consumerTag,
        bool noAck,
        bool nowait)
    {
        var method = NewMethod("basic.consume");
        method.Set("ticket", (short)0);
        method.Set("queue", queue);
        method.Set("consumer-tag", consumerTag);
        method.Set("no-local", false);
        method.Set("no-ack", noAck);
        method.Set("exclusive", false);
        method.Set("nowait", nowait);
        method.Set("arguments", new FieldTable());
        return method;
    }

    private sealed class FakeDeliveryHost : IChannelDeliveryHost
    {
        private readonly object _lock = new();
        private readonly List<AmqpMethod> _methodWrites = [];
        private readonly List<AmqpMethod> _deliveryWrites = [];
        private int _contentWriteCount;

        public Exception? MethodWriteFailure { get; init; }

        public Exception? DeliveryWriteFailure { get; init; }

        public TaskCompletionSource<bool> FirstDeliveryAttempt { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public IReadOnlyList<AmqpMethod> MethodWrites
        {
            get
            {
                lock (_lock)
                {
                    return [.. _methodWrites];
                }
            }
        }

        public IReadOnlyList<AmqpMethod> DeliveryWrites
        {
            get
            {
                lock (_lock)
                {
                    return [.. _deliveryWrites];
                }
            }
        }

        public int MethodWriteCount
        {
            get
            {
                lock (_lock)
                {
                    return _methodWrites.Count;
                }
            }
        }

        public int ContentWriteCount
        {
            get
            {
                lock (_lock)
                {
                    return _contentWriteCount;
                }
            }
        }

        public ValueTask WriteMethodToWireAsync(
            ushort channel,
            AmqpMethod method,
            CancellationToken ct)
        {
            lock (_lock)
            {
                _methodWrites.Add(method);
            }

            return MethodWriteFailure is { } failure
                ? ValueTask.FromException(failure)
                : ValueTask.CompletedTask;
        }

        public ValueTask WriteContentToWireAsync(
            ushort channel,
            ContentProperties properties,
            byte[] body,
            CancellationToken ct)
        {
            lock (_lock)
            {
                _contentWriteCount++;
            }

            return ValueTask.CompletedTask;
        }

        public ValueTask WriteDeliveryToWireAsync(
            ushort channel,
            AmqpMethod deliver,
            ContentProperties properties,
            byte[] body,
            CancellationToken ct)
        {
            lock (_lock)
            {
                _deliveryWrites.Add(deliver);
            }

            FirstDeliveryAttempt.TrySetResult(true);
            return DeliveryWriteFailure is { } failure
                ? ValueTask.FromException(failure)
                : ValueTask.CompletedTask;
        }

        public void EnqueueConfirm(PendingConfirm confirm)
        {
        }

        public ValueTask WriteReturnToWireAsync(
            ushort channel,
            ChannelOutcomeBasicReturn returned,
            CancellationToken ct) => ValueTask.CompletedTask;
    }

    private sealed class ConsumerCapturingEngine(
        InMemoryEngine inner,
        Func<ExchangeInfo, ContentProperties, string, IReadOnlyList<string>>? routeTo = null,
        Func<string, string, ExchangeInfo?>? getExchange = null,
        Func<ExchangeInfo, ExchangeInfo?>? declareExchange = null,
        Func<string, string, QueueInfo?>? getQueue = null,
        Func<QueueInfo, QueueInfo?>? declareQueue = null,
        Func<string, string, IQueueConsumer, ConsumeRegisterOutcome>? registerConsumer = null) : IRouteEngine
    {
        public IQueueConsumer? RegisteredConsumer { get; private set; }

        public ExchangeInfo? GetExchange(string vhost, string name) =>
            getExchange is null ? inner.GetExchange(vhost, name) : getExchange(vhost, name);

        public ExchangeInfo? DeclareExchange(ExchangeInfo exchange) =>
            declareExchange is null ? inner.DeclareExchange(exchange) : declareExchange(exchange);

        public QueueInfo? GetQueue(string vhost, string name) =>
            getQueue is null ? inner.GetQueue(vhost, name) : getQueue(vhost, name);

        public QueueInfo? DeclareQueue(QueueInfo queue) =>
            declareQueue is null ? inner.DeclareQueue(queue) : declareQueue(queue);

        public void Bind(
            string vhost,
            string exchange,
            string queue,
            string routingKey,
            FieldTable? arguments = null) =>
            inner.Bind(vhost, exchange, queue, routingKey, arguments);

        public void Unbind(string vhost, string exchange, string queue, string routingKey) =>
            inner.Unbind(vhost, exchange, queue, routingKey);

        public IReadOnlyList<string> RouteTo(
            ExchangeInfo exchange,
            in ContentProperties properties,
            string routingKey) =>
            routeTo is null
                ? inner.RouteTo(exchange, properties, routingKey)
                : routeTo(exchange, properties, routingKey);

        public EnqueueReceipt Enqueue(
            string vhost,
            string queue,
            ContentProperties properties,
            byte[] body,
            string exchange,
            string routingKey) =>
            inner.Enqueue(vhost, queue, properties, body, exchange, routingKey);

        public ConsumeRegisterOutcome RegisterConsumer(
            string vhost,
            string queue,
            IQueueConsumer consumer)
        {
            RegisteredConsumer = consumer;
            return registerConsumer is null
                ? inner.RegisterConsumer(vhost, queue, consumer)
                : registerConsumer(vhost, queue, consumer);
        }

        public void UnregisterConsumer(string vhost, string queue, string consumerTag) =>
            inner.UnregisterConsumer(vhost, queue, consumerTag);

        public EngineDelta Requeue(string vhost, string queue, InMemoryMessage message) =>
            inner.Requeue(vhost, queue, message);

        public EngineDelta Acknowledge(string vhost, string queue, InMemoryMessage message) =>
            inner.Acknowledge(vhost, queue, message);

        public EngineDelta Reject(string vhost, string queue, InMemoryMessage message) =>
            inner.Reject(vhost, queue, message);

        public EngineDelta Reap(DateTimeOffset now) => inner.Reap(now);

        public GetClaimOutcome TryClaimForGet(
            string vhost,
            string queue,
            out InMemoryMessage? message,
            out int remaining) =>
            inner.TryClaimForGet(vhost, queue, out message, out remaining);

        public void Nudge(string vhost, string queue) => inner.Nudge(vhost, queue);

        public void ReconcileConnection(string connectionId) => inner.ReconcileConnection(connectionId);

        public void RegisterExclusiveQueueOwner(string vhost, string queue, string connectionId) =>
            inner.RegisterExclusiveQueueOwner(vhost, queue, connectionId);
    }

    private sealed class ExclusiveConsumer : IQueueConsumer
    {
        public string ConsumerTag => "exclusive";

        public bool IsExclusive => true;

        public bool TryAdmitForDelivery(InMemoryMessage message) => false;

        public Task DrainDeliveryWritesAsync() => Task.CompletedTask;
    }
}
