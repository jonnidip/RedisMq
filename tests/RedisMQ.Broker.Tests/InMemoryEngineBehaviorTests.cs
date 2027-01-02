using System.Reflection;
using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Memory;
using Xunit;

namespace RedisMQ.Broker.Tests;

// Behavioral edges of the in-memory engine that the wire-level suites only reach
// indirectly: vhost lifecycle guards, headers wildcard matching, consumer
// arbitration, and dead-letter overflow/drop accounting.
public sealed class InMemoryEngineBehaviorTests
{
    [Fact]
    public void Duplicate_AddVhost_keeps_existing_topology()
    {
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareExchange(new ExchangeInfo("/", "ex", "direct"));
        engine.DeclareQueue(new QueueInfo("/", "q"));
        engine.Bind("/", "ex", "q", "rk");

        engine.AddVhost("/");

        Assert.NotNull(engine.GetExchange("/", "ex"));
        Assert.NotNull(engine.GetQueue("/", "q"));
        Assert.Equal(
            ["q"],
            engine.RouteTo(engine.GetExchange("/", "ex")!, new ContentProperties(), "rk"));
    }

    [Fact]
    public void RemoveVhost_refuses_non_empty_vhosts_and_drops_defaults_when_empty()
    {
        var engine = new InMemoryEngine(["/"]);

        engine.AddVhost("queued");
        engine.DeclareQueue(new QueueInfo("queued", "q"));
        var queued = Assert.Throws<InvalidOperationException>(
            () => engine.RemoveVhost("queued"));
        Assert.Contains("contains queues", queued.Message, StringComparison.Ordinal);

        engine.DeleteQueue("queued", "q");
        engine.RemoveVhost("queued");
        Assert.Null(engine.GetExchange("queued", ""));
        Assert.Null(engine.GetExchange("queued", "amq.direct"));

        engine.AddVhost("bound");
        engine.Bind("bound", "", "ghost", "rk");
        var bound = Assert.Throws<InvalidOperationException>(
            () => engine.RemoveVhost("bound"));
        Assert.Contains("contains bindings", bound.Message, StringComparison.Ordinal);

        engine.Unbind("bound", "", "ghost", "rk");
        engine.RemoveVhost("bound");
        Assert.Null(engine.GetExchange("bound", ""));

        engine.AddVhost("exchanged");
        engine.DeclareExchange(new ExchangeInfo("exchanged", "user-ex", "direct"));
        var exchanged = Assert.Throws<InvalidOperationException>(
            () => engine.RemoveVhost("exchanged"));
        Assert.Contains("contains exchanges", exchanged.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void RemoveVhost_of_an_empty_sibling_inspects_other_vhosts_queues()
    {
        var engine = new InMemoryEngine(["/", "empty"]);
        engine.DeclareQueue(new QueueInfo("/", "q"));

        engine.RemoveVhost("empty");

        Assert.Null(engine.GetExchange("empty", ""));
        Assert.NotNull(engine.GetQueue("/", "q"));
    }

    [Fact]
    public void Headers_exchange_with_no_binding_arguments_matches_every_message()
    {
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareExchange(new ExchangeInfo("/", "h", "headers"));
        engine.DeclareQueue(new QueueInfo("/", "all"));
        engine.Bind("/", "h", "all", "");

        Assert.Equal(
            ["all"],
            engine.RouteTo(engine.GetExchange("/", "h")!, new ContentProperties(), "ignored"));
    }

    [Fact]
    public void Headers_exchange_x_match_any_requires_one_matching_header()
    {
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareExchange(new ExchangeInfo("/", "h", "headers"));
        engine.DeclareQueue(new QueueInfo("/", "any-q"));
        engine.Bind(
            "/",
            "h",
            "any-q",
            "",
            new FieldTable([
                new("x-match", FieldValue.From("any")),
                new("color", FieldValue.From("red")),
                new("size", FieldValue.From("large")),
            ]));

        var exchange = engine.GetExchange("/", "h")!;
        var redOnly = new ContentProperties
        {
            Headers = new FieldTable([new("color", FieldValue.From("red"))]),
        };
        var blueOnly = new ContentProperties
        {
            Headers = new FieldTable([new("color", FieldValue.From("blue"))]),
        };

        Assert.Equal(["any-q"], engine.RouteTo(exchange, redOnly, ""));
        Assert.Empty(engine.RouteTo(exchange, blueOnly, ""));
    }

    [Fact]
    public void Topic_binding_with_trailing_hash_matches_zero_words_and_rejects_other_routes()
    {
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareExchange(new ExchangeInfo("/", "t", "topic"));
        engine.DeclareQueue(new QueueInfo("/", "q"));
        engine.Bind("/", "t", "q", "a.#");
        var exchange = engine.GetExchange("/", "t")!;

        Assert.Equal(["q"], engine.RouteTo(exchange, new ContentProperties(), "a"));

        engine.Unbind("/", "t", "q", "a.#");
        engine.Bind("/", "t", "q", "#.x");
        Assert.Empty(engine.RouteTo(exchange, new ContentProperties(), "a"));
    }

    [Fact]
    public void Topic_binding_with_multiple_hashes_revisits_memoized_route_positions()
    {
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareExchange(new ExchangeInfo("/", "t", "topic"));
        engine.DeclareQueue(new QueueInfo("/", "q"));
        engine.Bind("/", "t", "q", "#.#.a");
        var exchange = engine.GetExchange("/", "t")!;

        // The failing route revisits memoized positions while backtracking the hashes.
        Assert.Empty(engine.RouteTo(exchange, new ContentProperties(), "a.b"));
        Assert.Equal(["q"], engine.RouteTo(exchange, new ContentProperties(), "a.b.a"));
    }

    [Fact]
    public void Engine_exposes_diagnostics_and_accepts_exclusive_owner_registration()
    {
        using var diag = new BrokerDiagnostics("engine-diag");
        using var engine = new InMemoryEngine(["/"], diag);

        Assert.Same(diag, engine.Diagnostics);
        engine.RegisterExclusiveQueueOwner("/", "q", "conn-1");
    }

    [Fact]
    public void Consumer_registration_requires_an_existing_queue_and_unknown_unregister_is_a_no_op()
    {
        var engine = new InMemoryEngine(["/"]);

        Assert.Equal(
            ConsumeRegisterOutcome.QueueNotFound,
            engine.RegisterConsumer("/", "missing", new TestConsumer("c")));
        Assert.Equal(0, engine.ConsumerCountOf("/", "missing"));
        engine.UnregisterConsumer("/", "missing", "c");

        Assert.Null(engine.GetQueueIdleExpiration("/", "missing"));
        engine.DeclareQueue(new QueueInfo("/", "idle", Expiration: TimeSpan.FromSeconds(5)));
        Assert.Equal(TimeSpan.FromSeconds(5), engine.GetQueueIdleExpiration("/", "idle"));
    }

    [Fact]
    public void Unknown_unregister_tag_on_a_live_queue_keeps_other_consumers()
    {
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareQueue(new QueueInfo("/", "q"));
        Assert.Equal(
            ConsumeRegisterOutcome.Registered,
            engine.RegisterConsumer("/", "q", new TestConsumer("known")));

        engine.UnregisterConsumer("/", "q", "missing");

        Assert.Equal(1, engine.ConsumerCountOf("/", "q"));
        engine.UnregisterConsumer("/", "q", "known");
        Assert.Equal(0, engine.ConsumerCountOf("/", "q"));
    }

    [Fact]
    public void Exclusive_consumer_blocks_other_consumers_and_basic_get()
    {
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareQueue(new QueueInfo("/", "q"));
        engine.Enqueue("/", "q", new ContentProperties(), [1], "ex", "rk");

        Assert.Equal(
            ConsumeRegisterOutcome.Registered,
            engine.RegisterConsumer("/", "q", new TestConsumer("exclusive", exclusive: true)));
        Assert.Equal(1, engine.ConsumerCountOf("/", "q"));
        Assert.Equal(
            ConsumeRegisterOutcome.ExclusiveHeld,
            engine.RegisterConsumer("/", "q", new TestConsumer("plain")));
        Assert.Equal(GetClaimOutcome.ExclusiveHeld, engine.TryClaimForGet("/", "q", out _, out _));

        engine.UnregisterConsumer("/", "q", "exclusive");
        Assert.Equal(GetClaimOutcome.Claimed, engine.TryClaimForGet("/", "q", out var claimed, out _));
        Assert.NotNull(claimed);
    }

    [Fact]
    public void Exclusive_consumer_cannot_join_a_queue_that_already_has_a_consumer()
    {
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareQueue(new QueueInfo("/", "q"));
        Assert.Equal(
            ConsumeRegisterOutcome.Registered,
            engine.RegisterConsumer("/", "q", new TestConsumer("first")));

        Assert.Equal(
            ConsumeRegisterOutcome.ExclusiveHeld,
            engine.RegisterConsumer("/", "q", new TestConsumer("exclusive", exclusive: true)));
    }

    [Fact]
    public void Unroutable_dead_letter_copy_is_counted_as_dropped()
    {
        using var diag = new BrokerDiagnostics("dl-unroutable");
        using var meter = new MeterCollector();
        using var engine = new InMemoryEngine(["/"], diag);
        engine.DeclareExchange(new ExchangeInfo("/", "dlx", "direct"));
        engine.DeclareQueue(new QueueInfo("/", "source", DeadLetterExchange: "dlx"));
        engine.Enqueue("/", "source", new ContentProperties(), [1], "ex", "rk");
        Assert.Equal(GetClaimOutcome.Claimed, engine.TryClaimForGet("/", "source", out var claimed, out _));

        var delta = engine.Reject("/", "source", claimed!);

        Assert.Empty(delta.Enqueued);
        Assert.Single(delta.Removed);
        var dropped = Assert.Single(
            meter.For("redismq.deadletters.dropped"),
            r => r.Tags["broker.instance"] is "dl-unroutable");
        Assert.Equal("unroutable", dropped.Tags["reason"]);
    }

    [Fact]
    public void Dead_letter_copy_into_a_bounded_queue_evicts_the_oldest_message_and_counts_it()
    {
        using var diag = new BrokerDiagnostics("dl-max");
        using var meter = new MeterCollector();
        using var engine = new InMemoryEngine(["/"], diag);
        engine.DeclareQueue(new QueueInfo(
            "/", "source", DeadLetterExchange: "", DeadLetterRoutingKey: "target"));
        engine.DeclareQueue(new QueueInfo("/", "target", MaxLength: 1));
        engine.Enqueue("/", "target", new ContentProperties(), [99], "", "target");
        engine.Enqueue("/", "source", new ContentProperties(), [1], "ex", "rk");
        Assert.Equal(GetClaimOutcome.Claimed, engine.TryClaimForGet("/", "source", out var claimed, out _));

        var delta = engine.Reject("/", "source", claimed!);

        var remaining = Assert.Single(engine.PeekQueue("target"));
        Assert.Equal(new byte[] { 1 }, remaining.Body);
        Assert.Contains(delta.Removed, removed => removed.Queue == "target");
        var dropped = Assert.Single(
            meter.For("redismq.messages.dropped"),
            r => r.Tags["broker.instance"] is "dl-max");
        Assert.Equal("target", dropped.Tags["queue"]);
        Assert.Equal("max_length", dropped.Tags["reason"]);
    }

    [Fact]
    public void Expiration_that_overflows_the_clock_is_treated_as_no_expiration()
    {
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareQueue(new QueueInfo("/", "q"));

        engine.Enqueue(
            "/",
            "q",
            new ContentProperties { Expiration = long.MaxValue.ToString(System.Globalization.CultureInfo.InvariantCulture) },
            [1],
            "",
            "q");

        var message = Assert.Single(engine.PeekQueue("q"));
        Assert.Null(message.Expiration);
    }

    [Fact]
    public void Vhost_removal_refuses_orphaned_delivery_state()
    {
        using var engine = new InMemoryEngine(["/"]);
        var deliveryField = typeof(InMemoryEngine).GetField(
            "_delivery", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var delivery = Assert.IsType<Dictionary<(string Vhost, string Queue), InMemoryQueue>>(
            deliveryField.GetValue(engine));
        delivery.Add(("orphan", "q"), new InMemoryQueue(new object()));

        Assert.Throws<InvalidOperationException>(() => engine.RemoveVhost("orphan"));
        engine.Dispose();
        engine.Dispose();
    }

    [Fact]
    public void Contains_envelope_tracks_ready_messages_and_empty_delta_is_available()
    {
        using var engine = new InMemoryEngine(["/"]);
        engine.DeclareQueue(new QueueInfo("/", "q"));
        var receipt = engine.Enqueue("/", "q", new ContentProperties(), [1], "", "q");

        Assert.True(engine.ContainsEnvelope("/", "q", receipt.EnvelopeId));
        Assert.False(engine.ContainsEnvelope("/", "q", 99));
        Assert.False(engine.ContainsEnvelope("/", "missing", 99));
        Assert.Empty(EngineDelta.Empty.Enqueued);
        Assert.Empty(EngineDelta.Empty.Removed);
        Assert.Empty(EngineDelta.Empty.DeletedQueues);
    }

    [Fact]
    public void In_memory_queue_detects_an_already_buffered_envelope_id()
    {
        var queue = new InMemoryQueue(new object());
        var message = new InMemoryMessage(
            new ContentProperties(), [1], "", "", 42UL, false, null, 0);
        queue.AppendAlreadyLocked(message);

        Assert.True(queue.ContainsEnvelopeAlreadyLocked(42));
        Assert.False(queue.ContainsEnvelopeAlreadyLocked(99));
    }

    [Fact]
    public void Claim_on_declared_queue_with_no_delivery_state_returns_empty()
    {
        // A queue that was declared but never enqueued to or consumed from has no
        // delivery state in _delivery, so TryClaimForGet short-circuits to Empty.
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareQueue(new QueueInfo("/", "q"));

        Assert.Equal(GetClaimOutcome.Empty, engine.TryClaimForGet("/", "q", out var message, out var remaining));
        Assert.Null(message);
        Assert.Equal(0, remaining);
    }

    [Fact]
    public void RemoveVhost_refuses_when_orphan_delivery_state_exists_without_queue()
    {
        // Enqueuing to a queue that was never declared creates delivery state in
        // _delivery without a corresponding _queues entry. RemoveVhost must still
        // refuse because _delivery.Keys.Any(...) matches the vhost.
        var engine = new InMemoryEngine(["/"]);
        engine.Enqueue("/", "phantom", new ContentProperties(), [1], "", "phantom");

        var ex = Assert.Throws<InvalidOperationException>(
            () => engine.RemoveVhost("/"));
        Assert.Contains("still contains queues", ex.Message, StringComparison.Ordinal);
    }

    private sealed class TestConsumer(string tag, bool exclusive = false) : IQueueConsumer
    {
        public string ConsumerTag => tag;

        public bool IsExclusive => exclusive;

        public bool TryAdmitForDelivery(InMemoryMessage message) => false;

        public Task DrainDeliveryWritesAsync() =>
            Task.CompletedTask;
    }
}
