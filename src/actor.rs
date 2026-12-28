//! The actor runtime: it gives each shard a mailbox and something to run on.
//!
//! A shard actor owns its log and balances. Actors share no memory and only talk by messages, so
//! there are no locks. The ledger's rules all live in [`Shard`], which knows nothing about threads
//! or mailboxes. That leaves this file and [`Storage`] as the only parts to replace when shards
//! move to one thread per core.
//!
//! For now every actor has its own thread, and a disk sync blocks that thread. Sharing a core
//! between shards will need a sync that doesn't block.

use std::io;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, OnceLock};
use std::thread::JoinHandle;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::log::LogError;
use crate::shard::{Input, Output, Request, Response, Shard};
use crate::storage::Storage;
use crate::types::ShardId;

/// The most messages an actor handles with one disk sync.
const MAX_BATCH: usize = 4096;

/// Where a client waits, with the request's position in its call.
pub(crate) struct ReplyTo {
    pub index: usize,
    pub channel: Sender<(usize, Response)>,
}

enum Mail {
    Input(Input<ReplyTo>),
    Stop,
}

/// The running shard actors of one process. Dropping it stops them.
pub(crate) struct ActorSystem {
    mailboxes: Vec<Sender<Mail>>,
    /// Why each shard stopped, set just before its clients notice.
    failures: Vec<Arc<OnceLock<String>>>,
    threads: Vec<JoinHandle<()>>,
}

impl ActorSystem {
    /// Starts one actor per recovered shard. The position in `shards` is the shard's number.
    pub fn start<S: Storage + Send + 'static>(shards: Vec<Shard<S, ReplyTo>>) -> io::Result<Self> {
        let (mailboxes, inboxes): (Vec<_>, Vec<_>) = shards.iter().map(|_| channel()).unzip();
        let mut system = Self {
            failures: mailboxes.iter().map(|_| Arc::default()).collect(),
            mailboxes,
            threads: Vec::new(),
        };
        for (i, (shard, inbox)) in shards.into_iter().zip(inboxes).enumerate() {
            let peers = Peers {
                own_id: ShardId(i as u16),
                mailboxes: system.mailboxes.clone(),
            };
            let failure = Arc::clone(&system.failures[i]);
            let thread = std::thread::Builder::new()
                .name(format!("shard-{i}"))
                .spawn(move || run(shard, inbox, peers, &failure))?;
            system.threads.push(thread);
        }
        Ok(system)
    }

    pub fn len(&self) -> usize {
        self.mailboxes.len()
    }

    /// Why a shard stopped, if a failed disk stopped it.
    pub fn failure(&self, shard: ShardId) -> Option<String> {
        self.failures[shard.0 as usize].get().cloned()
    }

    /// If the shard has stopped, this drops `reply_to`, which the caller sees as no reply.
    pub fn request(&self, shard: ShardId, reply_to: ReplyTo, request: Request) {
        let _ =
            self.mailboxes[shard.0 as usize].send(Mail::Input(Input::Client { reply_to, request }));
    }
}

impl Drop for ActorSystem {
    fn drop(&mut self) {
        // Credits still on their way to another shard are finished when the ledger is next opened.
        for mailbox in &self.mailboxes {
            let _ = mailbox.send(Mail::Stop);
        }
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

/// An actor's way to reach the others. It tells them when its own actor stops for any reason, even
/// a panic. Without that, clients waiting for this shard's vote would wait forever.
struct Peers {
    own_id: ShardId,
    mailboxes: Vec<Sender<Mail>>,
}

impl Peers {
    /// A failed send means that the peer has stopped, and it announces that itself.
    fn deliver(&self, outputs: Vec<Output<ReplyTo>>) {
        for output in outputs {
            match output {
                Output::Reply { to, response } => {
                    let _ = to.channel.send((to.index, response));
                }
                Output::Send { to, at, message } => {
                    let from = self.own_id;
                    let _ = self.mailboxes[to.0 as usize].send(Mail::Input(Input::Peer {
                        from,
                        at,
                        message,
                    }));
                }
            }
        }
    }
}

impl Drop for Peers {
    fn drop(&mut self) {
        for mailbox in &self.mailboxes {
            let _ = mailbox.send(Mail::Input(Input::PeerStopped(self.own_id)));
        }
    }
}

fn run<S: Storage>(
    mut shard: Shard<S, ReplyTo>,
    inbox: Receiver<Mail>,
    peers: Peers,
    failure: &OnceLock<String>,
) {
    if let Err(e) = handle_mail(&mut shard, &inbox, &peers) {
        // Clients see the failure when `shard` and `inbox` are dropped, which is after this.
        let _ = failure.set(e.to_string());
    }
}

fn handle_mail<S: Storage>(
    shard: &mut Shard<S, ReplyTo>,
    inbox: &Receiver<Mail>,
    peers: &Peers,
) -> Result<(), LogError> {
    while let Ok(first) = inbox.recv() {
        // Whatever arrived during the last sync becomes the next batch.
        let mut inputs = Vec::new();
        let mut stopping = false;
        for mail in std::iter::once(first)
            .chain(inbox.try_iter())
            .take(MAX_BATCH)
        {
            match mail {
                Mail::Input(input) => inputs.push(input),
                Mail::Stop => {
                    stopping = true;
                    break;
                }
            }
        }
        peers.deliver(shard.step(inputs, now())?);
        if stopping {
            break;
        }
    }
    Ok(())
}

/// Nanoseconds since the Unix epoch, or 0 if the clock is set to a time that doesn't fit. Shards
/// then count on from their last timestamp.
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_nanos()).ok())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::{Log, LogIdentity};
    use crate::types::*;
    use std::fs::File;

    /// A real file whose syncs fail once the switch is on.
    struct FailingFile(File, std::sync::Arc<std::sync::atomic::AtomicBool>);

    impl Storage for FailingFile {
        fn len(&mut self) -> io::Result<u64> {
            Storage::len(&mut self.0)
        }
        fn read_exact_at(&mut self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
            Storage::read_exact_at(&mut self.0, offset, buf)
        }
        fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
            self.0.append(bytes)
        }
        fn sync(&mut self) -> io::Result<()> {
            if self.1.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(io::Error::other("disk failed"));
            }
            self.0.sync()
        }
        fn truncate(&mut self, len: u64) -> io::Result<()> {
            self.0.truncate(len)
        }
    }

    #[test]
    fn a_failed_disk_stops_one_shard_and_hangs_nobody() {
        let switches = [(); 2].map(|_| std::sync::Arc::default());
        let shards = (0..2u16)
            .map(|i| {
                let identity = LogIdentity {
                    database: 1,
                    shard: ShardId(i),
                    shard_count: 2,
                };
                let file = tempfile::tempfile().unwrap();
                let mut storage = FailingFile(file, std::sync::Arc::clone(&switches[i as usize]));
                Log::create(&mut storage, &identity).unwrap();
                Shard::open(storage, &identity).unwrap()
            })
            .collect();
        let system = ActorSystem::start(shards).unwrap();
        let ask = |shard, request| {
            let (channel, replies) = channel();
            system.request(ShardId(shard), ReplyTo { index: 0, channel }, request);
            replies.recv().ok().map(|(_, response)| response)
        };
        let id = |shard, local: u8| AccountId(u128::from(local) << 16).on_shard(ShardId(shard));
        for account in [id(0, 1), id(0, 2), id(1, 1)] {
            let request = Request::OpenAccount(Account {
                id: account,
                ledger: LedgerCode(1),
                limit: BalanceLimit::None,
            });
            assert_eq!(
                ask(account.shard(2).0, request),
                Some(Response::AccountOpened(Ok(())))
            );
        }
        let transfer = |n, credit| {
            Request::Transfer(Transfer {
                id: TransferId(n),
                debit: id(0, 1),
                credit,
                amount: 1,
            })
        };

        switches[1].store(true, std::sync::atomic::Ordering::SeqCst);
        for n in 1..=2 {
            assert_eq!(
                ask(0, transfer(n, id(1, 1))),
                Some(Response::Transferred(Err(Reject::ShardUnavailable(
                    ShardId(1)
                ))))
            );
        }
        assert_eq!(ask(1, Request::Summary), None);
        assert_eq!(
            system.failure(ShardId(1)).unwrap(),
            "I/O error: disk failed"
        );
        assert_eq!(system.failure(ShardId(0)), None);
        // The healthy shard carries on, and the holds were released.
        assert!(matches!(
            ask(0, transfer(3, id(0, 2))),
            Some(Response::Transferred(Ok(_)))
        ));
        let Some(Response::Account(Some(a))) = ask(0, Request::GetAccount(id(0, 1))) else {
            panic!("account is gone");
        };
        assert_eq!((a.debits_posted, a.debits_pending), (1, 0));
    }
}
