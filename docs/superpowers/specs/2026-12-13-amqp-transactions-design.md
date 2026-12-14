# AMQP Transactions Design

**Date:** 2026-12-13
**Status:** accepted
**Scope:** `tx.select` / `tx.commit` / `tx.rollback` for AMQP 0-9-1 channels

## Intent

The parent design defers AMQP transactions to v1.1. Confirms cover the publisher's
durability use case, but a class of clients (and older applications) still uses the
`tx` class to make a batch of publishes and acknowledgements atomic from the
application's point of view. Today `tx.select` is a registered method that falls into
the channel dispatch catch-all and closes the connection with `540`.

This slice implements the class with RabbitMQ's semantics: a transactional channel
buffers publishes and consumer settlements; `tx.commit` applies them in order and
answers `tx.commit-ok`; `tx.rollback` discards the publishes and restores the
settlements, answering `tx.rollback-ok`.

## Goals

1. **Buffered publishes.** A publish on a transactional channel is validated and routed
   at publish time, but nothing lands in a queue until `tx.commit`.
2. **Buffered settlements.** `basic.ack`, `basic.nack` and `basic.reject` remove the
   target from the channel's client-visible unacked set and buffer the settlement;
   no engine settle happens until commit. Rollback makes those deliveries ackable
   again.
3. **Atomic-looking commit.** `tx.commit` applies every buffered publish and settlement
   in call order, then answers `tx.commit-ok`. A mandatory-unroutable publish produces
   its `basic.return` before the commit reply.
4. **Rollback discards.** `tx.rollback` drops buffered publishes, keeps buffered
   settlements unapplied, and answers `tx.rollback-ok`. The transaction remains active.
5. **RabbitMQ error surface.** Confirm/tx mode mixing, settlement/commit on a
   non-transactional channel, and the uncommitted-publish cap use RabbitMQ's exact
   `PRECONDITION_FAILED` texts and class/method ids.
6. **Teardown safety.** Buffered publishes disappear with the channel; every unacked
   delivery — including one whose ack was buffered — requeues when the channel dies.
7. **No wire or dependency changes.** The methods and fields already exist in
   `MethodRegistry`; the implementation stays inside `RedisMQ.Broker` with no new
   `PackageReference`.

## Non-goals

- Distributed or cross-queue atomicity. RedisMQ's commit is a sequence of engine calls;
  a process crash mid-commit can leave a partial batch, exactly as RabbitMQ's
  "partial tx completion" path admits.
- Waiting for the Redis mirror's asynchronous durability receipt before `commit-ok`
  (see Deviations).
- User-configurable transaction limits. The cap is RabbitMQ's 10,000 default.
- `tx` on channel 0 (still a connection-level not-implemented error).
- Changes to confirm-mode behavior.

## Pinned RabbitMQ semantics

From `rabbit_channel.erl` (master, 4.x):

| Handler | Behavior |
|---|---|
| `tx.select` with `confirm_enabled = true` | `precondition_failed("cannot switch from confirm to tx mode")` |
| `tx.select` with `tx = none` | `tx.select_ok`, buffer initialized |
| `tx.select` while already transactional | `tx.select_ok`, buffer preserved (idempotent) |
| `tx.commit` with `tx = none` | `precondition_failed("channel is not transactional")` |
| `tx.commit` with a buffer | deliver buffered publishes via `deliver_to_queues`, then apply buffered acks/rejects, then `tx.commit_ok` once internal confirms are empty |
| `tx.rollback` with `tx = none` | `precondition_failed("channel is not transactional")` |
| `tx.rollback` with a buffer | discard publishes; union buffered acks back into `unacked_message_q`; `tx.rollback_ok` |
| `confirm.select` while transactional | `precondition_failed("cannot switch from tx to confirm mode")` |
| `basic.publish` while buffer length >= max | `precondition_failed("transaction has reached the maximum of 10000 uncommitted publishes")` |
| `basic.ack` / `nack` / `reject` while transactional | `collect_acks` removes from the ledger, then the settlement is appended to the tx buffer |
| Any method while `tx = committing`/`failed` | `channel_error("unexpected command while processing 'tx.commit'")` (not reachable synchronously) |

The publish path routes each delivery at publish time (`#delivery{}` carries the
message, options, and routed queue set) and only hands it to the queues during
commit. RabbitMQ's transaction uses internal publisher confirms, so a rejected copy
turns the commit into `precondition_failed("partial tx completion")`.

## Current State

- `MethodRegistry` already declares tx.select/select-ok (90,10/11),
  tx.commit/commit-ok (90,20/21) and tx.rollback/rollback-ok (90,30/31), with no
  arguments.
- `ChannelContext.OnRunning` has no tx cases, so a tx method falls through to the
  hard `540` catch-all. `ChannelTopologyTests` pins that behavior for `tx.select`.
- Publishes complete in `FinishPublish`: validate `immediate`, permission, exchange,
  route, `Enqueue`, then reply or hand the outcome to the confirm pipeline. Confirm
  mode is a per-channel bool (`_confirmMode`).
- Settlements run in `SettleLedger`: collect entries from `_unacked` under
  `_deliveryLock`, remove them, decrement `_outstandingBytes`, call
  `Acknowledge`/`Reject`/`Requeue`, nudge consumers, count diagnostics and drop the
  unacked gauge.
- `TearDownActiveConsumers` snapshots `_unacked`, clears it, requeues every entry and
  abandons queued writer jobs; it runs on channel close, soft error, retire and
  connection end.
- `OnBasicRecover(requeue=true)` requeues the whole unacked ledger and clears it.
- `ChannelOutcomeChain` drains writer jobs in schedule order; `tx.commit-ok` and
  `basic.return` frames can ride that chain.

## Design

### Channel state

Add one nullable field to `ChannelContext`:

```csharp
private TransactionState? _tx; // null = non-transactional channel
```

```csharp
private sealed class TransactionState
{
    public List<TxPublish> Publishes { get; } = [];
    public List<List<TxSettle>> SettleBatches { get; } = [];
    public HashSet<long> ClaimedTags { get; } = [];
}

private readonly record struct TxPublish(
    ContentHeader Header,
    byte[] Body,
    IReadOnlyList<string> Targets,
    string ExchangeName,
    string RoutingKey,
    bool Mandatory,
    Activity? Activity);

private readonly record struct TxSettle(Unacked Entry, SettleAction Action, string WireMethod);
```

`tx.select` allocates a fresh state (or keeps the existing one when called again).
`tx.commit` replaces it with a fresh state after applying it; `tx.rollback` replaces
it with a fresh state without applying. There is no "committing" state: the engine
calls in this codebase are synchronous, so the reply is scheduled immediately.

### Publish buffering

`OnBasicPublish` checks the cap before parking the content assembly:

```csharp
if (_tx is not null && _tx.Publishes.Count >= MaxTxMessages)
{
    return Soft(method, AmqpConstants.PreconditionFailed,
        $"PRECONDITION_FAILED - transaction has reached the maximum of {MaxTxMessages} uncommitted publishes");
}
```

`MaxTxMessages = 10_000`. RabbitMQ checks at method arrival, so the cap closes the
channel before the content frames are assembled; mourning channels discard them.

`FinishPublish` keeps its existing validation order. After the exchange lookup,
permission check and routing decision, and **before** any `Enqueue`, a transactional
channel buffers the delivery and returns silence:

- `immediate=true`, a write refusal and an unknown exchange still fail at publish
  time with the existing outcomes (RabbitMQ runs those checks in the publish
  handler).
- The `Publishes` outcome counter, the `amqp.publish` span and the engine hand-off
  move to commit time, so a rolled-back publish is not reported as routed.
- The body/header are already cloned into the transaction; `ResetPendingContent`
  still runs, so the assembler returns to the idle phase.

### Commit

`OnTxCommit` returns `tx.commit-ok` or the partial-completion error:

1. Deliver every buffered publish in publish order. Each routed copy calls
   `Enqueue`, unless the target queue has disappeared since publish time
   (`GetQueue` null), which counts as a refused copy. Rejected (`x-overflow`),
   refused (`EnvelopeId == 0`) and missing-queue copies make the commit partial but
   do not stop the remaining deliveries, mirroring RabbitMQ's fold.
2. Apply every buffered settlement batch in call order: sort the batch by delivery
   tag, then run the same engine switch, diagnostics and runtime gauge updates as a
   normal settle. Messages become settled exactly once.
3. If no copy failed, schedule each mandatory-unroutable `basic.return` in publish
   order, then schedule `tx.commit-ok` on the writer chain and return
   `ChannelOutcomeChain`.
4. If any copy failed, return
   `Soft(tx.commit, 406, "PRECONDITION_FAILED - partial tx completion")`. The
   buffer is already replaced, so the closing channel drops the rest.

The transaction is replaced with a fresh one before work starts; commit is not
re-entrant and the channel remains transactional after a successful commit.

### Rollback

`OnTxRollback` drops the buffered publishes and settlement batches without touching
`_unacked`, `_outstandingBytes`, the engine or the unacked gauge, then answers
`tx.rollback-ok`. Because buffered settlements never left the ledger, the client can
settle the same delivery tags again, and channel teardown requeues them normally.
Buffered publish spans are stopped as `abandoned`.

### Settlement buffering

`SettleLedger` branches on `_tx` after collecting the candidate entries:

- Multiple settlement collects ledger tags in the range (tag 0 = all) that are not
  already claimed by the transaction.
- Single settlement requires the tag to be present and unclaimed; otherwise the
  existing `PRECONDITION_FAILED - unknown delivery tag N` applies. This prevents
  settling the same delivery twice inside one transaction, as RabbitMQ's removal
  from `unacked_message_q` does.
- Claimed tags are recorded in `ClaimedTags`; entries stay in `_unacked` (and keep
  counting toward `_outstandingBytes`, prefetch and the unacked gauge) until commit.
  Keeping them there is what makes channel death safe: teardown requeues them and
  the uncommitted ack has no effect.
- The batch is appended to `SettleBatches` with its action and wire verb; diagnostics
  and engine calls are deferred to commit. No consumer nudge happens yet.

Applying a batch reuses the existing settle tail (sort, engine switch, nudge,
`redismq.settlements`, `DeliverySettled`).

### Teardown and recover

- `TearDownActiveConsumers` already requeues every `_unacked` entry. It additionally
  clears `_tx`, stops buffered publish spans as `abandoned`, and forgets the claims.
  No buffered settlement is applied.
- `OnBasicRecover(requeue=true)` requeues the whole ledger, so it also clears the
  transaction's settlement buffer and claims (the tags no longer exist). The
  channel stays transactional.

### Confirm interaction

`OnConfirmSelect` refuses with
`PRECONDITION_FAILED - cannot switch from tx to confirm mode` (406, class 85/method
10) while `_tx` is non-null. `OnTxSelect` refuses with
`PRECONDITION_FAILED - cannot switch from confirm to tx mode` (406, class 90/method
10) while `_confirmMode` is true. Since a live transaction never coexists with
`_confirmMode`, a transactional publish never enters the confirm pipeline.

## Diagnostics

- `redismq.publishes` and `redismq.publish.size` count a transactional publish when
  it is delivered at commit — outcome `routed`, `unroutable`, `mandatory_return`,
  `rejected` or `refused` — not when it is buffered. A rolled-back batch produces no
  publish record. The `amqp.publish` span covers assembly through commit and stops
  with the same outcome; teardown stops an undelivered span as `abandoned`.
- Settlements count at apply time with the original wire verb (`ack`, `nack`,
  `reject`), so `redismq.settlements` never reports a rolled-back settlement.
- No new metric, log event or health field.

## Deviations from RabbitMQ

1. **Durability receipt.** `tx.commit-ok` is sent after the engine accepts every
   copy, but the Redis engine's asynchronous `EnqueueReceipt.Durable` signal is not
   awaited (non-confirm publishes behave the same). A mirror failure after acceptance
   is reported by the existing mirror diagnostics; use publisher confirms when the
   client needs a durability answer.
2. **Partial completion returns.** When a commit fails partially, any
   mandatory-unroutable returns in the same batch are not written: the channel is
   closing with the 406 and the outcome model has no chain-then-close shape.
   RabbitMQ may have written some returns by then.
3. **Recover inside a transaction.** RabbitMQ leaves its tx ack buffer untouched;
   RedisMQ clears it because `basic.recover` has already requeued those messages.
   Committing stale settlements would double-settle.

## Tests

Wire-level tests in `tests/RedisMQ.Broker.Tests/TransactionTests.cs` (the raw-frame
harness used by `PublishTests`, real `InMemoryEngine`):

1. `select_replies_and_is_idempotent`
2. `select_after_confirm_select_is_refused`
3. `confirm_select_after_tx_select_is_refused`
4. `commit_and_rollback_on_a_plain_channel_are_refused`
5. `commit_lands_publishes_in_order_and_rollback_discards_them`
6. `mandatory_unroutable_return_precedes_commit_ok`
7. `publish_cap_is_10000_uncommitted_messages`
8. `ack_is_buffered_until_commit`
9. `rollback_restores_the_delivery_to_the_unacked_set`
10. `ack_of_the_same_tag_twice_in_one_transaction_is_refused`
11. `nack_requeues_only_at_commit`
12. `channel_close_requeues_an_uncommitted_ack`
13. `recover_in_tx_mode_clears_the_ack_buffer`
14. `commit_with_a_rejected_copy_closes_with_partial_tx_completion`
15. `rolled_back_publishes_are_not_counted_as_published`

`ChannelTopologyTests.Dialect_method_outside_the_M0_channel_set...` moves from
`tx.select` (now implemented) to `basic.recover-async` (60,100), keeping the same
not-implemented wording assertion. `ConnectionFsmTests`' channel-0 tx.select
expectation is unchanged: channel 0 still rejects every non-connection class before
channel dispatch.

## Documentation

- `docs/PROTOCOL.md`: add the tx method rows, buffering/commit/rollback behavior, the
  10,000 cap, confirm-mode conflicts and the deviations.
- `docs/API.md`: describe the transaction surface and diagnostics on the channel
  section (embedding/operations view).
- `README.md`, `docs/index.md`, `docs/DEVELOPMENT.md`: remove transactions from
  "not implemented"/"what's next" and refresh test counts.
- `docs/CONFORMANCE.md`: note that the tx methods are covered by the broker test
  suite; no client-conformance scenario is added.

## Risks and Limitations

- **Memory.** Up to 10,000 message bodies are held per transactional channel. The cap
  bounds the count, not the bytes; a large-body workload can still use significant
  memory, exactly like RabbitMQ's transaction buffer.
- **Partial commit on crash.** Engine calls are not a single atomic batch. A process
  crash during commit can leave some copies landed and some not; the client sees a
  connection loss and retries, and duplicate delivery is the application's problem.
- **Long transactions.** Message TTL starts at commit (engine enqueue time), matching
  RabbitMQ: a buffered message is not yet in a queue.
- **Reaper deletion.** A queue can disappear between publish and commit. The commit
  detects the missing target and fails as partial completion instead of resurrecting
  a phantom delivery queue.

## Acceptance Criteria

- `tx.select`, `tx.commit` and `tx.rollback` follow the pinned RabbitMQ behavior above.
- Publishes and settlements are invisible until commit; rollback discards/restores
  them; channel death requeues every unacked delivery and drops buffered publishes.
- A publish beyond 10,000 open buffered publishes closes the channel with the pinned
  406 text.
- Confirm/tx mode switches are refused with the pinned 406 texts.
- Release build has zero warnings; Broker, Redis, Conformance and Hosting suites and
  the Java conformance client stay green.
- Documentation describes the committed behavior and no longer lists transactions as
  missing.
