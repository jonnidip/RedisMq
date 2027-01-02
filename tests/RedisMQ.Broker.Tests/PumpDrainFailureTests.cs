using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Memory;
using Xunit;

namespace RedisMQ.Broker.Tests;

// Regression tests for the per-queue delivery pump: when a delivery write throws
// after the pump has claimed a message from the ready buffer, the message must be
// re-queued instead of silently lost.
public sealed class PumpDrainFailureTests
{
    [Fact]
    public async Task Pump_drain_failure_requeues_the_claimed_message_instead_of_losing_it()
    {
        var engine = new InMemoryEngine(["/"]);
        engine.DeclareQueue(new QueueInfo("/", "q"));

        var drainCalled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = new ThrowingDrainConsumer("ctag-1", drainCalled);
        engine.RegisterConsumer("/", "q", consumer);

        // Enqueue triggers the pump; the pump claims the message and then the drain throws.
        var receipt = engine.Enqueue("/", "q", new ContentProperties(), [1], "", "q");
        Assert.Equal(1UL, receipt.EnvelopeId);

        // Wait for the pump to invoke DrainDeliveryWritesAsync (it has claimed the message).
        await drainCalled.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Give the pump's catch block time to re-insert the message and exit.
        await Task.Delay(50);

        // The message must still be in the ready buffer — not lost.
        var messages = engine.PeekQueue("q");
        Assert.Single(messages);
        Assert.Equal(1UL, messages[0].EnvelopeId);
    }

    private sealed class ThrowingDrainConsumer(string tag, TaskCompletionSource<bool> drainCalled) : IQueueConsumer
    {
        public string ConsumerTag => tag;
        public bool IsExclusive => false;
        public bool TryAdmitForDelivery(InMemoryMessage message) => true;
        public Task DrainDeliveryWritesAsync()
        {
            drainCalled.TrySetResult(true);
            throw new IOException("transport died mid-delivery");
        }
    }
}
