using System.Diagnostics;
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

    private sealed class ConsumerCapturingEngine(InMemoryEngine inner) : IRouteEngine
    {
        public IQueueConsumer? RegisteredConsumer { get; private set; }

        public ExchangeInfo? GetExchange(string vhost, string name) =>
            inner.GetExchange(vhost, name);

        public ExchangeInfo? DeclareExchange(ExchangeInfo exchange) =>
            inner.DeclareExchange(exchange);

        public QueueInfo? GetQueue(string vhost, string name) => inner.GetQueue(vhost, name);

        public QueueInfo? DeclareQueue(QueueInfo queue) => inner.DeclareQueue(queue);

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
            string routingKey) => inner.RouteTo(exchange, properties, routingKey);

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
            return inner.RegisterConsumer(vhost, queue, consumer);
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
}
