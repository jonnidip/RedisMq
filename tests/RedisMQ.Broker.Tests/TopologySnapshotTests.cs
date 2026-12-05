using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Memory;
using Xunit;

namespace RedisMQ.Broker.Tests;

public sealed class TopologySnapshotTests
{
    [Fact]
    public void SnapshotTopology_returns_a_stable_copy_of_the_current_topology()
    {
        using var engine = new InMemoryEngine(["/"]);
        engine.DeclareExchange(new ExchangeInfo("/", "ex", "direct"));
        engine.DeclareQueue(new QueueInfo("/", "q", MaxLength: 7));
        var arguments = new FieldTable([new("color", FieldValue.From("red"))]);
        engine.Bind("/", "ex", "q", "rk", arguments);

        TopologySnapshot snapshot = engine.SnapshotTopology();

        Assert.Contains(snapshot.Exchanges, e => e.Vhost == "/" && e.Name == "ex" && e.Type == "direct");
        QueueInfo queue = Assert.Single(snapshot.Queues, q => q.Name == "q");
        Assert.Equal(7, queue.MaxLength);
        BindingSnapshot binding = Assert.Single(snapshot.Bindings);
        Assert.Equal(("ex", "q", "rk"), (binding.Exchange, binding.Queue, binding.RoutingKey));
        Assert.Same(arguments, binding.Arguments);

        engine.DeclareQueue(new QueueInfo("/", "later"));
        engine.Unbind("/", "ex", "q", "rk");

        Assert.DoesNotContain(snapshot.Queues, q => q.Name == "later");
        Assert.Single(snapshot.Bindings);
    }
}
