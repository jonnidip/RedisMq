namespace RedisMQ.Broker.Memory;

using System;
using System.Collections.Generic;
using System.Threading.Tasks;

/// <summary>
/// The per-queue delivery state M0 keeps next to each declared queue: the ready buffer
/// (FIFO; exactly what the publish path appended or a requeue returned), the consumer
/// registry in registration order, the round-robin cursor, and the single wake-driven
/// delivery pump task. The pump runs OUTSIDE the engine's structure lock whenever it
/// awaits — it only takes the gate briefly around each claim — so the lock is never
/// held across a frame write, and it exits when nothing is deliverable (consumers
/// empty, queue empty, or every consumer's channel gated) and is re-armed by the next
/// wake (enqueue, requeue, register, credit-freeing nudge).
/// </summary>
internal sealed class InMemoryQueue
{
    private readonly object _gate;
    private readonly List<InMemoryMessage> _ready = [];
    private readonly List<IQueueConsumer> _consumers = []; // registration order
    private int _rrIndex;
    private bool _pumpRunning;
    private bool _pumpWake;

    internal InMemoryQueue(object gate)
    {
        _gate = gate;
    }

    /// <summary>Stored messages visible to <see cref="PeekQueue"/>-style callers
    /// (claimed/unacked messages are NOT here — the pump removed them at admit).</summary>
    internal int ReadyCount => _ready.Count;

    /// <summary>Registered consumers, counted for the per-queue consumers gauge.</summary>
    internal int ConsumerCount => _consumers.Count;

    internal bool HasConsumers => _consumers.Count > 0;

    /// <summary>Whether any consumer currently registered claimed the queue exclusively.</summary>
    internal bool HasExclusiveConsumer
    {
        get
        {
            return _consumers.Any(w => w.IsExclusive);
        }
    }

    /// <summary>Appends one message to the ready tail (caller holds the engine gate).</summary>
    internal void AppendAlreadyLocked(InMemoryMessage message) => _ready.Add(message);

    /// <summary>True when a ready message with this envelope id is already buffered.</summary>
    internal bool ContainsEnvelopeAlreadyLocked(ulong envelopeId)
    {
        return _ready.Any(w => w.EnvelopeId == envelopeId);
    }

    internal void SnapshotReadyAlreadyLocked(List<InMemoryMessage> into)
    {
        foreach (var message in _ready)
        {
            into.Add(message);
        }
    }

    internal bool TryPopReadyAlreadyLocked(out InMemoryMessage message)
    {
        if (_ready.Count == 0)
        {
            message = null!;
            return false;
        }

        message = _ready[0];
        _ready.RemoveAt(0);
        return true;
    }

    /// <summary>Removes expired messages from the ready buffer and appends them to
    /// <paramref name="into"/> for the reaper to dead-letter or drop. Messages whose
    /// <see cref="InMemoryMessage.Expiration"/> is at or before <paramref name="now"/>
    /// are collected.</summary>
    internal void CollectExpiredMessages(DateTimeOffset now, List<InMemoryMessage> into)
    {
        for (var i = _ready.Count - 1; i >= 0; i--)
        {
            if (_ready[i].Expiration is { } exp && exp <= now)
            {
                into.Add(_ready[i]);
                _ready.RemoveAt(i);
            }
        }
    }

    /// <summary>Removes the oldest messages from the ready buffer until the count
    /// is at most maxLength, returning the evicted messages so the mirror can
    /// delete their durable entries. Used for x-max-length enforcement.</summary>
    internal List<InMemoryMessage> RemoveOldestMessages(int maxLength)
    {
        List<InMemoryMessage> removed = [];
        while (_ready.Count > maxLength)
        {
            removed.Add(_ready[0]);
            _ready.RemoveAt(0);
        }

        return removed;
    }

    /// <summary>Registers a consumer at the registry tail (registration order = the
    /// round-robin cycle) and arms the pump. Caller holds the engine gate.</summary>
    internal void RegisterConsumerAlreadyLocked(IQueueConsumer consumer)
    {
        _consumers.Add(consumer);
        WakeAlreadyLocked();
    }

    /// <summary>Removes a consumer by tag; unknown tags are silent. A cursor left out
    /// of bounds is wrapped so the cycle stays deterministic. Caller holds the gate.
    /// Returns true when a registration was actually removed.</summary>
    internal bool UnregisterConsumerAlreadyLocked(string consumerTag)
    {
        var index = _consumers.FindIndex(consumer => consumer.ConsumerTag == consumerTag);
        if (index < 0)
        {
            return false;
        }

        _consumers.RemoveAt(index);
        if (_rrIndex >= _consumers.Count)
        {
            _rrIndex = 0;
        }

        WakeAlreadyLocked();
        return true;
    }

    /// <summary>Arms (respawns) the pump when there is deliverable work and no pump is
    /// running; coalesces wakes through <c>_pumpWake</c> while one is. Caller holds
    /// the engine gate — no work is done inside the pump's claims except claiming.</summary>
    internal void WakeAlreadyLocked()
    {
        if (_ready.Count == 0 || _consumers.Count == 0)
        {
            return; // nothing deliverable: an idle exit needs no wake
        }

        if (_pumpRunning)
        {
            _pumpWake = true; // the running pump re-checks under the gate before exiting
            return;
        }

        _pumpRunning = true;
        _pumpWake = false;
        _ = Task.Run(PumpLoopAsync);
    }

    /// <summary>
    /// The delivery loop: claim one ready message for an un-gated consumer under the
    /// gate, flush that consumer's channel writer chain OUTSIDE the gate, repeat.
    /// Every exit (and transport-death crash exit) clears <c>_pumpRunning</c> under
    /// the gate so a later wake respawns a fresh pump.
    /// </summary>
    private async Task PumpLoopAsync()
    {
        try
        {
            while (true)
            {
                (IQueueConsumer Consumer, InMemoryMessage Message)? claimed;
                bool recheck;
                lock (_gate)
                {
                    claimed = TryClaimOneAlreadyLocked();
                    if (claimed is not null)
                    {
                        recheck = false;
                    }
                    else if (_pumpWake)
                    {
                        _pumpWake = false;
                        recheck = true;
                    }
                    else
                    {
                        _pumpRunning = false;
                        return;
                    }
                }

                if (recheck)
                {
                    continue;
                }

                var (consumer, message) = claimed!.Value;

                // Never hold the engine gate across an await (frame writes included).
                try
                {
                    await consumer.DrainDeliveryWritesAsync();
                }
                catch (Exception)
                {
                    // The transport died or the connection was cancelled mid-drain.
                    // The claim removed the message from the ready buffer but the
                    // delivery never went out, so re-append it at the head so a
                    // future pump can deliver it instead of silently losing it.
                    lock (_gate)
                    {
                        _ready.Insert(0, message);
                        _pumpRunning = false;
                        _pumpWake = false;
                    }
                    return;
                }
            }
        }
        catch (Exception)
        {
            // The transport died or the connection was cancelled mid-drain. The pump
            // stops quietly; the bookkeeping stays consistent for a later respawn.
            lock (_gate)
            {
                _pumpRunning = false;
                _pumpWake = false;
            }
        }
    }

    /// <summary>One claim pass: round-robin from the cursor over the registered
    /// consumers, handing the head message to the first consumer that admits it
    /// (credit-gated channels refuse). The message stays at the head when every
    /// consumer is gated. Caller holds the engine gate; the claim — including the
    /// consumer's channel bookkeeping and its writer-job scheduling — completes
    /// synchronously.</summary>
    /// <returns>The admitted consumer and the message that was removed from the
    /// ready buffer, or null when nothing could be claimed.</returns>
    private (IQueueConsumer Consumer, InMemoryMessage Message)? TryClaimOneAlreadyLocked()
    {
        if (_ready.Count == 0 || _consumers.Count == 0)
        {
            return null;
        }

        var message = _ready[0];
        var claimed = message with { DeliveryCount = message.DeliveryCount + 1 };
        for (var attempt = 0; attempt < _consumers.Count; attempt++)
        {
            var index = (_rrIndex + attempt) % _consumers.Count;
            var consumer = _consumers[index];
            if (consumer.TryAdmitForDelivery(claimed))
            {
                _ready.RemoveAt(0);
                // The cycle pointer is the POSITION after the claimer, not modulo
                // today's registry size: a claim made while only one consumer was
                // registered must still round-robin to the consumer that joins
                // after it (registration order), so the modulo happens at use.
                _rrIndex = index + 1;
                return (consumer, claimed);
            }
        }

        return null;
    }
}
