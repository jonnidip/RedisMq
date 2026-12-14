namespace RedisMQ.Broker.Memory;

/// <summary>
/// An engine that can open and close virtual hosts while the broker serves. The
/// account directory calls this when a management operation adds a vhost (the engine
/// predeclares the default exchange and <c>amq.direct</c>) or removes one. Removal is
/// deliberately conservative: an engine must refuse to drop a vhost that still holds
/// queues, bindings or non-default exchanges, so a management call can never silently
/// discard data. Implementations throw <see cref="InvalidOperationException"/> for
/// that refusal; the directory leaves its state untouched when it does.
/// </summary>
public interface IVhostLifecycle
{
    /// <summary>Makes the vhost usable, predeclaring the built-in exchanges. Calling it
    /// for an already-known vhost is a no-op.</summary>
    void AddVhost(string vhost);

    /// <summary>Drops an empty vhost and its built-in exchanges. Throws
    /// <see cref="InvalidOperationException"/> when the vhost still holds topology,
    /// messages or bindings.</summary>
    void RemoveVhost(string vhost);
}
