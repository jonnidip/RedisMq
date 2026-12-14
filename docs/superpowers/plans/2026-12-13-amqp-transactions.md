# AMQP Transactions Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement RabbitMQ-compatible `tx.select` / `tx.commit` / `tx.rollback` on AMQP channels, buffering publishes and settlements until commit.

**Architecture:** `ChannelContext` gains one nullable `TransactionState`. Publish completion buffers the resolved delivery instead of enqueueing; settlement collection claims ledger tags and buffers batches instead of settling. Commit delivers publishes (returns first) then applies settlements, then replies; rollback discards publishes and releases claims without touching the ledger. Teardown requeues the untouched ledger, so uncommitted acks are safe.

**Tech Stack:** .NET 10, C# 14, xUnit v3 (Microsoft.Testing.Platform), raw-frame in-proc transport harness already used by `PublishTests`/`ConsumeTests`.

**Spec:** `docs/superpowers/specs/2026-12-13-amqp-transactions-design.md`

## Global Constraints

- `RedisMQ.Broker` keeps zero `PackageReference`s.
- No wire-protocol changes: the tx methods and fields already exist in `MethodRegistry`.
- Do not weaken existing tests. `dotnet test` is unusable in this environment; use:
  - `dotnet build RedisMQ.sln -c Release`
  - `dotnet exec tests\RedisMQ.Broker.Tests\bin\Release\net10.0\RedisMQ.Broker.Tests.dll -class <fully.qualified.TestClass>`
- Keep RabbitMQ's exact error texts and class/method ids:
  - `PRECONDITION_FAILED - cannot switch from confirm to tx mode` (90,10)
  - `PRECONDITION_FAILED - cannot switch from tx to confirm mode` (85,10)
  - `PRECONDITION_FAILED - channel is not transactional` (90,20 / 90,30)
  - `PRECONDITION_FAILED - transaction has reached the maximum of 10000 uncommitted publishes` (60,40)
  - `PRECONDITION_FAILED - partial tx completion` (90,20)
- Transactional publishes and settlements are not observable until `tx.commit`.

## Review Focus

- A delivery whose ack was buffered must still requeue when the channel closes; the ledger entry stays in `_unacked` precisely for this.
- A rolled-back ack must not free prefetch/bytes credit or count a settlement.
- Duplicate settlement of one tag inside a transaction must be `unknown delivery tag`, not a double settle.
- Mandatory-unroutable `basic.return` must arrive before `tx.commit-ok`, in publish order.
- `confirm.select` after `tx.select` (and the reverse) must be the 406 precondition, not a mode switch.

---

### Task 1: Transaction mode and dispatch

**Files:**
- Modify: `src/RedisMQ.Broker/Server/ChannelContext.cs` (fields ~197, `OnRunning` ~367, add handlers near `OnConfirmSelect` ~1734)
- Test: `tests/RedisMQ.Broker.Tests/TransactionTests.cs` (create; copy the harness from `PublishTests.cs` lines 591–1061)
- Modify: `tests/RedisMQ.Broker.Tests/ChannelTopologyTests.cs:592-622`

**Interfaces:**
- Produces: `private TransactionState? _tx`; `private sealed class TransactionState`; `private ChannelOutcome OnTxSelect(AmqpMethod)`, `OnTxCommit(AmqpMethod)`, `OnTxRollback(AmqpMethod)`; `private const int MaxTxMessages = 10_000`.

- [ ] **Step 1: Write the failing tests**

In `TransactionTests.cs`, using the `PublishTests` harness (`SpawnServer`, `HandshakeAsync`, `MethodFrameOn`, `ReadChannelCloseAsync`, `ShakeDownAsync`, `WireClient`), add:

```csharp
[Fact]
public async Task Select_replies_and_is_idempotent()
{
    // open channel 1; tx.select -> (90,11); tx.select again -> (90,11)
}

[Fact]
public async Task Select_after_confirm_select_is_refused()
{
    // confirm.select -> (85,11); tx.select -> channel.close
    // 406, "PRECONDITION_FAILED - cannot switch from confirm to tx mode", class 90, method 10
}

[Fact]
public async Task Confirm_select_after_tx_select_is_refused()
{
    // tx.select -> (90,11); confirm.select -> channel.close
    // 406, "PRECONDITION_FAILED - cannot switch from tx to confirm mode", class 85, method 10
}

[Fact]
public async Task Commit_and_rollback_on_a_plain_channel_are_refused()
{
    // commit -> 406 "PRECONDITION_FAILED - channel is not transactional" (90,20)
    // (fresh server/channel) rollback -> same text (90,30)
}
```

Add helpers `TxSelectFrame()`, `CommitFrame()`, `RollbackFrame()` that build the
registered methods with empty arguments (no `Set` calls needed).

- [ ] **Step 2: Run the tests to verify they fail**

Run: `dotnet build RedisMQ.sln -c Release` then
`dotnet exec tests\RedisMQ.Broker.Tests\bin\Release\net10.0\RedisMQ.Broker.Tests.dll -class RedisMQ.Broker.Tests.TransactionTests`
Expected: FAIL — `tx.select` currently yields a 540 connection close instead of `(90,11)`/the 406s.

- [ ] **Step 3: Implement mode handling**

Add the `TransactionState` class and `_tx` field. In `OnRunning`:

```csharp
(90, 10) => OnTxSelect(method),
(90, 20) => OnTxCommit(method),
(90, 30) => OnTxRollback(method),
```

Implement:

```csharp
private ChannelOutcome OnTxSelect(AmqpMethod method)
{
    if (_tx is not null)
    {
        return ChainReply("tx.select-ok");
    }

    if (_confirmMode)
    {
        return Soft(method, AmqpConstants.PreconditionFailed,
            "PRECONDITION_FAILED - cannot switch from confirm to tx mode");
    }

    _tx = new TransactionState();
    return ChainReply("tx.select-ok");
}

private ChannelOutcome OnTxCommit(AmqpMethod method) =>
    _tx is null
        ? Soft(method, AmqpConstants.PreconditionFailed,
            "PRECONDITION_FAILED - channel is not transactional")
        : CommitTransaction(method);

private ChannelOutcome OnTxRollback(AmqpMethod method) =>
    _tx is null
        ? Soft(method, AmqpConstants.PreconditionFailed,
            "PRECONDITION_FAILED - channel is not transactional")
        : RollbackTransaction(method);
```

For this task, `CommitTransaction`/`RollbackTransaction` only replace `_tx` with a
fresh state and return `ChainReply("tx.commit-ok")` / `ChainReply("tx.rollback-ok")`.
In `OnConfirmSelect`, add before enabling: `if (_tx is not null) return Soft(method, AmqpConstants.PreconditionFailed, "PRECONDITION_FAILED - cannot switch from tx to confirm mode");`.

Update `ChannelTopologyTests.Dialect_method_outside_the_M0_channel_set...` to send
`basic.recover-async` (60,100) and assert the 540 text
`"NOT_IMPLEMENTED - basic.recover-async (60,100) is not part of the M0 channel method set"`.

- [ ] **Step 4: Run the tests to verify they pass**

Run the class again plus `-class RedisMQ.Broker.Tests.ChannelTopologyTests` and
`-class RedisMQ.Broker.Tests.ConnectionFsmTests`.
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/RedisMQ.Broker/Server/ChannelContext.cs tests/RedisMQ.Broker.Tests/TransactionTests.cs tests/RedisMQ.Broker.Tests/ChannelTopologyTests.cs
git commit -m "feat: implement tx.select mode handling"
```

---

### Task 2: Buffered publishes, commit and rollback

**Files:**
- Modify: `src/RedisMQ.Broker/Server/ChannelContext.cs` (`OnBasicPublish` ~412, `FinishPublish` ~511, `TearDownActiveConsumers` ~1745)
- Test: `tests/RedisMQ.Broker.Tests/TransactionTests.cs`
- Test: `tests/RedisMQ.Broker.Tests/Diagnostics` (`MeterCollector` reuse only)

**Interfaces:**
- Consumes: `_tx`, `TransactionState`, `MaxTxMessages` from Task 1.
- Produces: `private bool DeliverTxPublish(TxPublish publish, List<ChannelOutcomeBasicReturn> returns)`, `private ChannelOutcome CommitTransaction(AmqpMethod method)`, `private ChannelOutcome RollbackTransaction(AmqpMethod method)`; `TxPublish` record; `TransactionState.Publishes`.

- [ ] **Step 1: Write the failing tests**

```csharp
[Fact]
public async Task Commit_lands_publishes_in_order_and_rollback_discards_them()
{
    // tx.select; publish "one", publish "two"; assert engine.PeekQueue("q") is empty;
    // commit -> (90,21); assert bodies ["one","two"];
    // publish "three"; rollback -> (90,31); assert bodies stay ["one","two"].
}

[Fact]
public async Task Mandatory_unroutable_return_precedes_commit_ok()
{
    // tx.select; publish mandatory to "missing" body "lost";
    // commit -> read (60,50) return + content body "lost", then (90,21).
}

[Fact]
public async Task Publish_cap_is_10000_uncommitted_messages()
{
    // tx.select; send 10,000 publish triples in ONE concatenated byte buffer;
    // send the 10,001st publish method frame;
    // channel.close 406 "PRECONDITION_FAILED - transaction has reached the maximum of 10000 uncommitted publishes"
    // class 60, method 40.
}

[Fact]
public async Task Commit_with_a_rejected_copy_closes_with_partial_tx_completion()
{
    // declare q with x-max-length=1 and x-overflow=reject-publish; fill with one publish;
    // tx.select; publish "extra"; commit -> channel.close
    // 406 "PRECONDITION_FAILED - partial tx completion", class 90, method 20.
}

[Fact]
public async Task Rolled_back_publishes_are_not_counted_as_published()
{
    // BrokerDiagnostics("tx-diag") + MeterCollector; tx publish -> rollback; tx publish -> commit;
    // meter.For("redismq.publishes").Count(record with tag broker.instance=="tx-diag") == 1,
    // that record's outcome == "routed"; "redismq.publish.size" count == 1.
}
```

Queue-declare helper: extend the harness `QueueDeclareFrame` with
`FieldTable? arguments = null` (pattern in `QueueArgumentsTests`/`OverflowRejectPublishTests`)
so the reject-publish queue can be declared with `x-max-length` (long 1) and
`x-overflow` ("reject-publish").

For the diagnostics test, give `SpawnServer` an optional `BrokerDiagnostics?` and pass
it to `new AmqpBrokerServer(options, engine, listener, diagnostics)` only if that
constructor overload exists; otherwise add the diagnostics parameter at the existing
`AmqpBrokerServer` constructor call in this test harness (the product constructor is
unchanged).

- [ ] **Step 2: Run to verify failure**

Expected: publishes land immediately (commit/rollback tests fail), cap is not enforced,
and rollback counts a publish.

- [ ] **Step 3: Implement**

In `OnBasicPublish`, before parking the content assembly:

```csharp
if (_tx is not null && _tx.Publishes.Count >= MaxTxMessages)
{
    return Soft(method, AmqpConstants.PreconditionFailed,
        $"PRECONDITION_FAILED - transaction has reached the maximum of {MaxTxMessages} uncommitted publishes");
}
```

In `FinishPublish`, after `resolvedExchange = exchange;` and the `targets` computation,
before `if (targets.Count == 0)`:

```csharp
if (_tx is not null)
{
    _tx.Publishes.Add(new TxPublish(
        header, body, targets, exchangeName, routingKey,
        Mandatory: method.Get("mandatory") is true, Activity: activity));
    buffered = true;
    return new ChannelOutcomeSilent();
}
```

Declare `bool buffered = false;` next to `handedOff`, and make the `finally` skip
`RecordOutcome()`/`StopActivity` when `buffered` is true.

Implement `CommitTransaction`:

```csharp
TransactionState tx = _tx!;
_tx = new TransactionState();
bool complete = true;
List<ChannelOutcomeBasicReturn> returns = [];
foreach (TxPublish publish in tx.Publishes)
{
    complete &= DeliverTxPublish(publish, returns);
}

ApplyTxSettlements(tx); // Task 3; empty stub for now
if (!complete)
{
    return Soft(method, AmqpConstants.PreconditionFailed,
        "PRECONDITION_FAILED - partial tx completion");
}

foreach (ChannelOutcomeBasicReturn returned in returns)
{
    ScheduleWriterJob(() => _host.WriteReturnToWireAsync(_channel, returned, default));
}

ScheduleWriterJob(() => _host.WriteMethodToWireAsync(_channel, NewMethod("tx.commit-ok"), default));
return ChannelOutcomeChain.Instance;
```

`DeliverTxPublish` reproduces the non-transactional post-routing work: for an empty
target list set outcome `mandatory_return` (append a `basic.return` with the same
NO_ROUTE fields/content as `FinishPublish`) or `unroutable`; otherwise check each
target with `_engine.GetQueue` (missing = failed/`refused`, skip it), call
`_engine.Enqueue`, and set `rejected` when any receipt has `Rejected`, `refused` when
any has `EnvelopeId == 0`. In every case count `redismq.publishes` with
`vhost/outcome/exchange/exchange_type="direct"` (only add `exchange` when non-empty),
and stop the activity with the outcome (`error` for refused/rejected). Return
`outcome is "routed" or "unroutable" or "mandatory_return"`.

`RollbackTransaction`:

```csharp
TransactionState tx = _tx!;
_tx = new TransactionState();
foreach (TxPublish publish in tx.Publishes)
{
    BrokerDiagnostics.StopActivity(publish.Activity, "abandoned");
}

return ChainReply("tx.rollback-ok");
```

In `TearDownActiveConsumers`, inside the current `lock (_deliveryLock)` block, after
clearing `_unacked`, add `tc = _tx; _tx = null;` and after the lock stop each
buffered publish activity as `abandoned` (null-safe).

- [ ] **Step 4: Run to verify pass**

Run `TransactionTests`, `PublishTests`, `OverflowRejectPublishTests`, `ChannelTopologyTests`.
Expected: PASS, `PeekQueue` ordering preserved.

- [ ] **Step 5: Commit**

```bash
git commit -am "feat: buffer transactional publishes until commit"
```

---

### Task 3: Buffered settlements, commit apply, rollback restore

**Files:**
- Modify: `src/RedisMQ.Broker/Server/ChannelContext.cs` (`SettleLedger` ~1584, `OnBasicRecover` ~1689)
- Test: `tests/RedisMQ.Broker.Tests/TransactionTests.cs`

**Interfaces:**
- Consumes: `TransactionState.SettleBatches`, `ClaimedTags`; `TxSettle` record.
- Produces: `private void ApplyTxSettlements(TransactionState tx)`; extracted
  `private void ApplySettles(IReadOnlyList<Unacked> entries, SettleAction action, string wireMethod)`.

- [ ] **Step 1: Write the failing tests**

```csharp
[Fact]
public async Task Ack_is_buffered_until_commit()
{
    // declare q; publish "m"; basic.get (60,70) -> get-ok tag 1 + content;
    // tx.select; ack tag 1 -> no frame for 200 ms;
    // commit -> (90,21); basic.get again -> get-empty (no redelivery).
}

[Fact]
public async Task Rollback_restores_the_delivery_to_the_unacked_set()
{
    // get tag 1; tx.select; ack tag 1; rollback -> (90,31);
    // basic.recover requeue=true -> (60,111), then get -> body "m" again (redelivered true).
}

[Fact]
public async Task Ack_of_the_same_tag_twice_in_one_transaction_is_refused()
{
    // get tag 1; tx.select; ack tag 1; ack tag 1 again ->
    // channel.close 406 "PRECONDITION_FAILED - unknown delivery tag 1" (60,80).
}

[Fact]
public async Task Nack_requeues_only_at_commit()
{
    // get tag 1; tx.select; nack tag 1 requeue=true; get -> get-empty;
    // commit -> (90,21); get -> body "m" again.
}

[Fact]
public async Task Channel_close_requeues_an_uncommitted_ack()
{
    // get tag 1; tx.select; ack tag 1; channel.close -> close-ok; open channel 2;
    // basic.get on channel 2 -> body "m" (redelivered true), queue ready count 0.
}

[Fact]
public async Task Recover_in_tx_mode_clears_the_ack_buffer()
{
    // get tag 1; tx.select; ack tag 1; basic.recover requeue=true -> (60,111);
    // commit -> (90,21); get -> body "m" once; PeekQueue count == 0 (no duplicate).
}
```

Helpers: `BasicGetAsync`, `AckFrame(tag, multiple)`, `NackFrame(tag, requeue)`,
`RecoverFrame()`, `ChannelCloseFrame()` (client close args code 200).

- [ ] **Step 2: Run to verify failure**

Expected: acks settle immediately (buffered test fails), double-ack is silent, close
does not requeue, and commit leaves the tag claimed.

- [ ] **Step 3: Implement**

In `SettleLedger`, after collecting `settled` under the lock and before removing the
entries, branch:

```csharp
if (_tx is not null)
{
    List<Unacked> claimed = [];
    foreach (Unacked entry in settled)
    {
        if (_tx.ClaimedTags.Add(entry.Tag))
        {
            claimed.Add(entry);
        }
    }

    if (!multiple && claimed.Count == 0)
    {
        return Soft(method, AmqpConstants.PreconditionFailed,
            $"PRECONDITION_FAILED - unknown delivery tag {tag}");
    }

    if (claimed.Count > 0)
    {
        _tx.SettleBatches.Add([.. claimed.Select(e => new TxSettle(e, action, wireMethod))]);
    }

    return new ChannelOutcomeSilent();
}
```

Restructure collection so a single-tag settle filters already-claimed tags before
deciding "unknown tag", and a multiple settle skips claimed tags. Do not remove from
`_unacked`, change `_outstandingBytes`, call the engine, nudge, or count diagnostics
on this path.

Extract the existing tail of `SettleLedger` (sort, engine switch, nudge, settlement
count, `DeliverySettled`) into `ApplySettles(IReadOnlyList<Unacked> entries, SettleAction action, string wireMethod)`;
`SettleLedger` calls it after removing entries from the ledger.

`ApplyTxSettlements(TransactionState tx)`:

```csharp
foreach (List<TxSettle> batch in tx.SettleBatches)
{
    List<Unacked> entries = [.. batch.Select(item => item.Entry)];
    foreach (Unacked entry in entries)
    {
        _unacked.Remove(entry.Tag);
        _outstandingBytes -= entry.Message.Body.LongLength;
    }

    ApplySettles(entries, batch[0].Action, batch[0].WireMethod);
}
```

Entries were never removed while buffered, so the removal happens here; the unacked
gauge and prefetch credit fall exactly at commit. (`ApplySettles` releases
`_deliveryLock` concerns: take `_deliveryLock`, remove entries, release, then call
`ApplySettles`.)

In `OnBasicRecover`, inside the existing `_deliveryLock` block, clear
`_tx?.SettleBatches` and `_tx?.ClaimedTags` after snapshotting/clearing `_unacked`.

- [ ] **Step 4: Run to verify pass**

Run `TransactionTests`, `ConsumeTests`, `SettleMirroringTests`, `DeliveryDiagnosticsTests`.
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git commit -am "feat: buffer transactional settlements until commit"
```

---

### Task 4: Documentation and full verification

**Files:**
- Modify: `docs/PROTOCOL.md`, `docs/API.md`, `docs/CONFORMANCE.md`, `README.md`, `docs/index.md`, `docs/DEVELOPMENT.md`

- [ ] **Step 1: Update PROTOCOL.md**

Add `tx.select`, `tx.commit`, `tx.rollback` to the implemented method list and a
"Transactions" section: buffering, commit order (publishes, settlements, returns,
commit-ok), rollback restore, the 10,000 cap, the confirm-mode conflict texts, channel
death behavior, and the three deviations from the spec.

- [ ] **Step 2: Update API.md / CONFORMANCE.md**

API: a short "Transactions" subsection under the channel behavior area covering the
client-visible contract and the diagnostics deferral. CONFORMANCE: state that the
broker suite covers the tx methods; no new client scenario.

- [ ] **Step 3: Update README.md / docs/index.md / docs/DEVELOPMENT.md**

Remove transactions from missing/deferred lists and refresh the test counts with the
numbers printed by the final run (Broker/Redis/Conformance/Hosting).

- [ ] **Step 4: Full verification**

```powershell
dotnet build RedisMQ.sln -c Release
dotnet exec tests\RedisMQ.Broker.Tests\bin\Release\net10.0\RedisMQ.Broker.Tests.dll
dotnet exec tests\RedisMQ.Redis.Tests\bin\Release\net10.0\RedisMQ.Redis.Tests.dll
dotnet exec tests\RedisMQ.Conformance.Tests\bin\Release\net10.0\RedisMQ.Conformance.Tests.dll
dotnet exec tests\RedisMQ.Hosting.Tests\bin\Release\net10.0\RedisMQ.Hosting.Tests.dll
& .\tests\clients\run.ps1 -Client java -Configuration Release -SkipPrepare
```

Expected: 0 warnings, every suite green, Java conformance 9/9.

- [ ] **Step 5: Commit and ship**

```bash
git add -A
git commit -m "docs: document AMQP transactions"
git push -u origin feature/amqp-transactions
```

Open a PR, confirm all CI jobs are green, then merge (squash as before) and delete the
branch.

## Self-Review Notes

- Spec coverage: select/idempotency (Task 1), publish buffering/cap/returns (Task 2),
  settlements/rollback/recover/teardown (Task 3), partial completion and metrics
  (Task 2), docs/verification (Task 4).
- Type consistency: `TxPublish` carries `ContentHeader Header`/`byte[] Body`; it does
  not keep the `AmqpMethod`, so `DeliverTxPublish` must use `Header.Properties`.
  `TxSettle` references `Unacked`.
- Deliberately untested: the missing-target-queue partial commit (no protocol path
  deletes a declared queue in the v1 set); the defensive code stays.
