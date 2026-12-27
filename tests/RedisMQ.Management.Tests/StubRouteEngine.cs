using System;
using System.Collections.Generic;
using RedisMQ.Broker.Codec;
using RedisMQ.Broker.Diagnostics;
using RedisMQ.Broker.Memory;

namespace RedisMQ.Management.Tests;

/// <summary>
/// A deliberately minimal engine for management failure tests: health reads go
/// through the supplied callbacks, while every routing operation is unsupported
/// because the management server never touches queues during these scenarios.
/// </summary>
internal sealed class StubRouteEngine(
    Func<EngineHealth>? health = null,
    Func<IReadOnlyList<QueueSnapshot>>? queues = null)
    : IRouteEngine, IEngineDiagnostics
{
    public EngineHealth GetEngineHealth() =>
        health?.Invoke() ?? throw new NotSupportedException("health hook not configured");

    public IReadOnlyList<QueueSnapshot> QueueSnapshots() => queues?.Invoke() ?? [];

    public ExchangeInfo? GetExchange(string vhost, string name) => Unsupported<ExchangeInfo?>();

    public ExchangeInfo? DeclareExchange(ExchangeInfo exchange) => Unsupported<ExchangeInfo?>();

    public QueueInfo? GetQueue(string vhost, string name) => Unsupported<QueueInfo?>();

    public QueueInfo? DeclareQueue(QueueInfo queue) => Unsupported<QueueInfo?>();

    public void Bind(
        string vhost,
        string exchange,
        string queue,
        string routingKey,
        FieldTable? arguments = null) => Unsupported<object>();

    public void Unbind(
        string vhost,
        string exchange,
        string queue,
        string routingKey) => Unsupported<object>();

    public IReadOnlyList<string> RouteTo(
        ExchangeInfo exchange,
        in ContentProperties properties,
        string routingKey) => Unsupported<IReadOnlyList<string>>();

    public EnqueueReceipt Enqueue(
        string vhost,
        string queue,
        ContentProperties properties,
        byte[] body,
        string exchange,
        string routingKey) => Unsupported<EnqueueReceipt>();

    public ConsumeRegisterOutcome RegisterConsumer(
        string vhost,
        string queue,
        IQueueConsumer consumer) => Unsupported<ConsumeRegisterOutcome>();

    public void UnregisterConsumer(
        string vhost,
        string queue,
        string consumerTag) => Unsupported<object>();

    public EngineDelta Requeue(
        string vhost,
        string queue,
        InMemoryMessage message) => Unsupported<EngineDelta>();

    public EngineDelta Acknowledge(
        string vhost,
        string queue,
        InMemoryMessage message) => Unsupported<EngineDelta>();

    public EngineDelta Reject(
        string vhost,
        string queue,
        InMemoryMessage message) => Unsupported<EngineDelta>();

    public EngineDelta Reap(DateTimeOffset now) => Unsupported<EngineDelta>();

    public GetClaimOutcome TryClaimForGet(
        string vhost,
        string queue,
        out InMemoryMessage? message,
        out int remaining)
    {
        message = null;
        remaining = 0;
        return Unsupported<GetClaimOutcome>();
    }

    public void Nudge(string vhost, string queue) => Unsupported<object>();

    public void ReconcileConnection(string connectionId) => Unsupported<object>();

    public void RegisterExclusiveQueueOwner(
        string vhost,
        string queue,
        string connectionId) => Unsupported<object>();

    private static T Unsupported<T>() =>
        throw new NotSupportedException("routing is not used by management failure tests");
}
