# Poneglyph

A database for ledgers, written in Rust. The goal is a SQL-compatible database that is optimized for
moving money between accounts and can shard across machines.

**Status:** the ledger core works as an embedded Rust library. SQL, networking and replication don't
exist yet, and the on-disk format may still change. Don't keep real money in it.

## What the core guarantees

- **Debits equal credits.** A transfer changes both of its accounts or neither, even if they are on
  different shards and the machine loses power halfway.
- **Retries are safe.** Each transfer has an id that you choose. Sending it again never posts it
  twice, and returns the original posting time.
- **An answer is final.** `Ok` means that the transfer is synced to disk.
- **History can't be edited.** The log is append-only and there is no call to change or delete a
  transfer. You correct a mistake with a new transfer. Damaged history is refused when it is opened.
- **Limits hold.** An account can be barred from spending more than it has received.

## Example

```rust
use poneglyph::{Account, AccountId, BalanceLimit, Ledger, LedgerCode, ShardId, Transfer, TransferId};

# let dir = tempfile::tempdir()?;
# let path = dir.path();
let ledger = Ledger::create(path, 16)?;

// An account id names its shard. These two are on different ones.
let bank = AccountId::new(ShardId(0), 1).unwrap();
let alice = AccountId::new(ShardId(9), 1).unwrap();
for (id, limit) in [(bank, BalanceLimit::None), (alice, BalanceLimit::DebitsWithinCredits)] {
    ledger.open_account(Account { id, ledger: LedgerCode(978), limit })?;
}

let deposit = Transfer { id: TransferId(1), debit: bank, credit: alice, amount: 25_00 };
let receipt = ledger.transfer(deposit)?;
assert!(!receipt.duplicate);
assert!(ledger.transfer(deposit)?.duplicate);
# Ok::<(), Box<dyn std::error::Error>>(())
```

## How it works

Each shard is an actor. It owns its accounts, its balances and its own log, and handles one message
at a time, so there are no locks. Messages that arrive while the disk is syncing are handled
together with the next sync. A transfer between shards takes messages between their actors, with a
hold on each side and one logged decision. `src/shard.rs` describes that protocol.

| File | Contents |
| --- | --- |
| `src/ledger.rs` | The public API and the files on disk |
| `src/actor.rs` | Mailboxes and threads |
| `src/shard.rs` | One shard's rules and the cross-shard protocol, without threads or files |
| `src/state.rs` | Balances, holds and posted transfers in memory |
| `src/log.rs`, `src/record.rs` | The log, described in [docs/log-format.md](docs/log-format.md) |
| `src/sim.rs` | Crash tests on a simulated disk |

## Current limits

- All accounts and transfers are kept in memory, and opening a ledger reads its whole log.
- The number of shards is fixed when a ledger is created.
- A transfer between shards needs four disk syncs, one after another, before the credit has
  posted, against one sync for a transfer within a shard. The caller gets its answer after three.
- A transfer id is checked on the shards of its two accounts. Using one id for two different
  transfers is reported if they have a shard in common, and otherwise not noticed.
- If a shard's disk fails, that shard stops until the ledger is reopened. The others carry on.
- If the last frame of a log is damaged, it looks the same as a write that a crash cut short, so it
  is dropped. Keeping copies on other machines is the planned answer.

## Tests

`cargo test` runs everything. The simulation in `src/sim.rs` stops the shards inside random disk
operations and then loses or damages whatever was not synced. `tests/kill.rs` kills a real process
with `SIGKILL` over and over. Both compare every balance with the transfers that were sent.
