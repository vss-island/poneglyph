# Poneglyph

A database for ledgers, written in Rust. The goal is a SQL-compatible database that is optimized for
moving money between accounts and can shard across machines.

**Status:** the ledger core works as an embedded Rust library. SQL, networking and replication don't
exist yet, and the on-disk format may still change. Don't keep real money in it.

## What the core guarantees

- **Debits equal credits.** A transfer changes both of its accounts or neither, even if they are on
  different shards and the machine loses power halfway.
- **Transactions are whole.** One can open accounts and post many transfers, on any shards. All of it
  happens at the same moment or none of it does.
- **Retries are safe.** Each transfer has an id that you choose, ideally a UUIDv7. It belongs to that
  transfer in the whole database. Sending it again never posts it twice, and returns the original
  posting time.
- **An answer is final.** `Ok` means that the transfer is synced to disk.
- **History can't be edited.** The log is append-only and there is no call to change or delete a
  transfer. You correct a mistake with a new transfer. Damaged history is refused when it is opened.
- **Limits hold.** An account can be barred from spending more than it has received.

## Example

```rust
use poneglyph::{
    Account, AccountId, BalanceLimit, Ledger, LedgerCode, Transaction, Transfer, TransferId,
};

# let dir = tempfile::tempdir()?;
# let path = dir.path();
let ledger = Ledger::create(path, 16)?;

// The id decides the shard. A new UUIDv7 lands on a random one.
let bank = AccountId::now_v7();
let alice = AccountId::now_v7();
for (id, limit) in [(bank, BalanceLimit::None), (alice, BalanceLimit::DebitsWithinCredits)] {
    ledger.open_account(Account { id, ledger: LedgerCode(978), limit })?;
}

let deposit = Transfer { id: TransferId::now_v7(), debit: bank, credit: alice, amount: 25_00 };
let receipt = ledger.transfer(deposit)?;
assert!(!receipt.duplicate);
assert!(ledger.transfer(deposit)?.duplicate);

// Opens a shop's account and pays it, or does neither.
let shop = AccountId::now_v7();
let mut purchase = Transaction::new();
purchase
    .open_account(Account { id: shop, ledger: LedgerCode(978), limit: BalanceLimit::None })
    .transfer(Transfer { id: TransferId::now_v7(), debit: alice, credit: shop, amount: 9_50 });
ledger.commit(purchase)?;
assert_eq!(ledger.account(shop)?.unwrap().credits_posted, 9_50);
# Ok::<(), Box<dyn std::error::Error>>(())
```

## How it works

Each shard is an actor. It owns its accounts, its balances and its own log, and handles one message
at a time, so there are no locks. Messages that arrive while the disk is syncing are handled
together with the next sync. A transaction involves the shards of its accounts, and the shard that
each transfer id belongs to, which keeps that id unique. If that is more than one shard, they send
each other messages, and each holds its part until one of them logs the decision. `src/shard.rs`
describes that protocol.

A read sees every transaction that was confirmed before the read was sent.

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
- A transaction within one shard is faster, but new ids land on random shards. Use
  `AccountId::beside` to put accounts that often trade together on the same one, and
  `TransferId::beside` to put a transfer's id on the shard of its account.
- The number of shards is fixed when a ledger is created.
- A transaction across shards needs three disk syncs, one after another, before the caller gets its
  answer. Within a shard it needs one.
- A transaction can hold about 12,000 transfers.
- Reads on different shards don't look at the same instant, so sums over many accounts are only exact
  while nothing is being posted.
- A transfer can be refused for lack of money that another client has already seen arrive, if the
  account's shard hasn't heard of it yet. Sending it again is safe. Inside one process, the client
  that sent the money never sees this, because the shards hear before it gets its answer.
- If a shard's disk fails, that shard stops until the ledger is reopened. The others carry on.
- If the last frame of a log is damaged, it looks the same as a write that a crash cut short, so it
  is dropped. Keeping copies on other machines is the planned answer.

## Tests

`cargo test` runs everything. The simulation in `src/sim.rs` stops the shards inside random disk
operations and then loses or damages whatever was not synced. `tests/kill.rs` kills a real process
with `SIGKILL` over and over. Both compare every balance with the transfers that were sent.
