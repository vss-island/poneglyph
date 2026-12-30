use std::net::TcpListener;
use std::path::PathBuf;
use std::time::Instant;

use super::take::copy_log;
use super::*;
use crate::Cluster;
use crate::ledger::Ledger;
use crate::log::RESERVE;
use crate::types::*;

const SHARD: ShardId = ShardId(0);

/// Two nodes in this process, where the first one starts with the only shard.
struct Pair {
    dir: tempfile::TempDir,
    cluster: Cluster,
    listeners: [TcpListener; 2],
}

impl Pair {
    fn new() -> Self {
        let listeners = [(); 2].map(|()| TcpListener::bind("127.0.0.1:0").unwrap());
        let addresses = [0, 1].map(|i| listeners[i].local_addr().unwrap().to_string());
        let file = Cluster::generate(&addresses, 2).unwrap();
        let file = file.replace(" 0-0\n", " 0-1\n").replace(" 1-1\n", "\n");
        let pair = Self {
            dir: tempfile::tempdir().unwrap(),
            cluster: Cluster::parse(&file).unwrap(),
            listeners,
        };
        for node in [1, 2] {
            let dir = pair.dir(node);
            Ledger::create_node(dir, &pair.cluster, node, pair.listener(node)).unwrap();
        }
        pair
    }

    fn dir(&self, node: u16) -> PathBuf {
        self.dir.path().join(node.to_string())
    }

    fn listener(&self, node: u16) -> TcpListener {
        self.listeners[usize::from(node) - 1].try_clone().unwrap()
    }

    fn open(&self, node: u16) -> Ledger {
        Ledger::open_node(self.dir(node), &self.cluster, node, self.listener(node)).unwrap()
    }

    fn change(&self, node: u16, change: impl FnOnce(&mut NodeFile)) {
        let mut file = NodeFile::read(&self.dir(node)).unwrap().unwrap();
        change(&mut file);
        file.write(&self.dir(node)).unwrap();
    }

    fn holdings(&self, node: u16) -> Vec<(ShardId, Epoch)> {
        let file = NodeFile::read(&self.dir(node)).unwrap().unwrap();
        file.shards.iter().map(|h| (h.shard, h.epoch)).collect()
    }
}

fn wait_until(what: &str, is_true: impl Fn() -> bool) {
    let start = Instant::now();
    while !is_true() {
        assert!(start.elapsed() < Duration::from_secs(20), "{what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn open(dir: &Path) -> Result<crate::ledger::FileShard, Error> {
    let manifest = fs::read(dir.join("MANIFEST")).unwrap();
    let identity = LogIdentity::decode(&manifest.try_into().unwrap()).unwrap();
    open_shard(dir, &identity, SHARD, 1 << 20)
}

fn end_of_log(dir: &Path) -> LogEnd {
    open(dir).unwrap().position().into()
}

/// Both nodes crashed after the old one had given the shard away. The rest of an older attempt is
/// in the way, too.
#[test]
fn a_shard_that_was_given_away_arrives_after_a_crash() {
    for leftover in ["nothing", "bad header", "bad frame", "other log", "space"] {
        let pair = Pair::new();
        let [log, copy] = [1, 2].map(|node| log_path(&pair.dir(node), SHARD));
        let empty = fs::read(&log).unwrap();
        for n in 7..10 {
            pair.open(1).insert(0, n).unwrap();
        }
        let other = fs::read(&log).unwrap();
        fs::write(&log, empty).unwrap();
        fs::remove_dir_all(store_path(&pair.dir(1), SHARD)).unwrap();
        pair.open(1).insert(0, 1).unwrap();
        let mut damaged = fs::read(&log).unwrap();
        damaged.extend([0; 100]);
        match leftover {
            "nothing" => {}
            "other log" => fs::write(copy, other).unwrap(),
            "space" => {} // Below.
            kind => {
                damaged[if kind == "bad header" { 0 } else { 50 }] ^= 1;
                fs::write(copy, damaged).unwrap();
            }
        }
        let end = end_of_log(&pair.dir(1));
        if leftover == "space" {
            let file = File::options().append(true).open(&log).unwrap();
            file.set_len(end.len + 5_000).unwrap();
        }
        pair.change(1, |file| {
            file.shards[0].epoch = Epoch::new(2);
            file.shards[0].given = Some(Given { to: 2, end });
        });

        let old = pair.open(1);
        let refused = old.insert(0, 2);
        let reject = Reject::ShardUnavailable(SHARD);
        assert!(matches!(refused, Err(Error::Rejected(r)) if r == reject));
        let new = pair.open(2);
        wait_until("the shard arrives", || new.has_shard(SHARD));
        assert!(new.has_row(0, 1).unwrap());
        new.insert(0, 2).unwrap();
        wait_until("the old node knows", || old.insert(0, 3).is_ok());
        wait_until("the shard is forgotten", || {
            pair.holdings(1) == [(ShardId(1), Epoch::FIRST)]
        });
        // The files must be gone first, or else they could get in the way when it comes back.
        assert!(!log_path(&pair.dir(1), SHARD).exists());
        assert!(!store_path(&pair.dir(1), SHARD).exists());
        assert_eq!(pair.holdings(2), [(SHARD, Epoch::new(2))]);

        drop(new);
        let mut moved = open(&pair.dir(2)).unwrap();
        assert!(
            moved.set_epoch(Epoch::FIRST).is_err(),
            "its log says that it moved"
        );
        moved.set_epoch(Epoch::new(2)).unwrap();
    }
}

#[test]
fn nobody_gets_the_space_after_a_log() {
    let pair = Pair::new();
    let old = pair.open(1);
    for n in 1..5 {
        old.insert(0, n).unwrap();
    }
    let path = log_path(&pair.dir(1), SHARD);
    let end = old.actors.places().log_end(SHARD).unwrap();
    let file = fs::read(&path).unwrap();
    assert!(file.len() as u64 > end + RESERVE / 2, "it has space");
    assert!(file[end as usize..].iter().all(|b| *b == 0));

    for offset in [0, 50, end - 1, end, end + 1] {
        let (bytes, len) = read_log(&path, offset, Some(end)).unwrap();
        assert_eq!(len, end);
        assert_eq!(bytes, file[offset.min(end) as usize..end as usize]);
    }
    let new = pair.open(2);
    wait_until("they are connected", || {
        old.has_row(0, 4).unwrap() && new.has_row(0, 4).is_ok()
    });
    pair.cluster.move_shard(SHARD, 2).unwrap();
    wait_until("the shard arrives", || new.has_shard(SHARD));
    assert!(new.has_row(0, 4).unwrap());
    drop(new);
    let moved = fs::read(log_path(&pair.dir(2), SHARD)).unwrap();
    assert_eq!(moved[..end as usize], file[..end as usize]);
    assert_eq!(
        moved.len() as u64,
        end_of_log(&pair.dir(2)).len,
        "it stopped cleanly"
    );
}

/// Somebody restored a backup of a node from before a shard has moved.
#[test]
fn an_old_copy_of_a_shard_is_not_used() {
    let pair = Pair::new();
    let backup = fs::read(log_path(&pair.dir(1), SHARD)).unwrap();
    {
        let (old, new) = (pair.open(1), pair.open(2));
        wait_until("they are connected", || new.has_row(0, 1).is_ok());
        pair.cluster.move_shard(SHARD, 2).unwrap();
        wait_until("the old node knows", || old.insert(0, 1).is_ok());
    }
    fs::write(log_path(&pair.dir(1), SHARD), backup).unwrap();
    pair.change(1, |file| {
        file.shards.push(Holding {
            shard: SHARD,
            epoch: Epoch::FIRST,
            given: None,
            copies: Vec::new(),
        });
    });
    let old = pair.open(1);
    assert!(!old.has_row(0, 1).unwrap());
    let new = pair.open(2);
    wait_until("the old copy stops", || !old.has_shard(SHARD));
    assert!(old.has_row(0, 1).unwrap());
    assert!(new.has_row(0, 1).unwrap());
    wait_until("it is forgotten", || pair.holdings(1).len() == 1);
    // It can still come back.
    pair.cluster.move_shard(SHARD, 1).unwrap();
    assert!(old.has_shard(SHARD));
    assert!(old.has_row(0, 1).unwrap());
    assert_eq!(
        pair.holdings(1),
        [(ShardId(1), Epoch::FIRST), (SHARD, Epoch::new(3))]
    );
}

/// Node 1 gave the shard to node 2, and was cut off before it heard that the shard arrived. Then
/// the shard moved on.
#[test]
fn a_node_that_was_away_can_not_bring_back_an_old_copy() {
    let pair = Pair::new();
    let end = end_of_log(&pair.dir(1));
    pair.change(1, |file| {
        file.shards[0].epoch = Epoch::new(2);
        file.shards[0].given = Some(Given { to: 2, end });
    });
    // It went to a node that isn't connected now.
    pair.change(2, |file| file.remove(SHARD, Epoch::new(3)));
    {
        let (_old, new) = (pair.open(1), pair.open(2));
        wait_until("they are connected", || new.has_row(1, 1).is_ok());
        std::thread::sleep(Duration::from_millis(500)); // It would arrive in that time.
        assert!(!new.has_shard(SHARD));
    }
    // Now it is, at least with what matters here.
    fs::copy(log_path(&pair.dir(1), SHARD), log_path(&pair.dir(2), SHARD)).unwrap();
    pair.change(2, |file| {
        file.shards.push(Holding {
            shard: SHARD,
            epoch: Epoch::new(4),
            given: None,
            copies: Vec::new(),
        });
    });
    let (_old, _new) = (pair.open(1), pair.open(2));
    wait_until("the old copy is deleted", || pair.holdings(1).len() == 1);
    assert_eq!(pair.holdings(2), [(SHARD, Epoch::new(4))]);
}

/// The connection broke while the old node was about to give the shard away, and there is a new one
/// already.
#[test]
fn a_shard_arrives_even_if_nobody_gets_the_response() {
    let pair = Pair::new();
    let (old, new) = (pair.open(1), pair.open(2));
    wait_until("they are connected", || new.has_row(0, 1).is_ok());
    let nobody = tokio::sync::mpsc::unbounded_channel().0;
    let mover = &old.movers.as_ref().unwrap().mover;
    mover.request(SHARD, 2, MoveRequest::Give, Responder::new(0, nobody));
    wait_until("the shard arrives", || new.has_shard(SHARD));
    new.insert(0, 1).unwrap();
}

/// Lets `ledger` hear from `node` that the shard runs there.
fn hear_of_newer(ledger: &Ledger, node: u16, epoch: Epoch) {
    let places = ledger.actors.places();
    let link = places.link(node).unwrap();
    let connection = tokio::sync::mpsc::unbounded_channel().0;
    let keep = tokio::sync::oneshot::channel().0;
    places.connected(link, connection.clone(), keep);
    places.running_on(link, &connection, &[(SHARD, epoch)]);
    places.disconnected(link, &connection);
}

#[test]
fn an_old_copy_is_not_taken_if_the_shard_has_run_elsewhere() {
    let pair = Pair::new();
    let new = pair.open(2);
    hear_of_newer(&new, 1, Epoch::new(2));
    let _old = pair.open(1);
    wait_until("they are connected", || new.has_row(1, 1).is_ok());
    let error = pair.cluster.move_shard(SHARD, 2).unwrap_err().to_string();
    assert!(error.contains("only has an old copy"), "{error}");
    assert!(!new.has_shard(SHARD));
    assert_eq!(pair.holdings(2), []);
}

#[test]
fn an_old_copy_can_not_be_given_away() {
    let pair = Pair::new();
    let old = pair.open(1);
    hear_of_newer(&old, 2, Epoch::new(2));
    assert!(!old.has_shard(SHARD));
    assert!(old.actors.stop(SHARD).is_none());
}

#[test]
fn a_shard_that_is_always_busy_can_be_copied() {
    let link = Arc::new(Link::new(2));
    let (outgoing, mut frames) = tokio::sync::mpsc::unbounded_channel();
    link.set(Some((outgoing.clone(), tokio::sync::oneshot::channel().0)));
    // Ten more bytes arrive before each request.
    std::thread::spawn({
        let link = link.clone();
        move || {
            for len in (10..).step_by(10) {
                let Some(Frame::Request { id, request, .. }) = frames.blocking_recv() else {
                    return;
                };
                let Request::Move(MoveRequest::Log(offset)) = request else {
                    panic!("nobody asked for anything else");
                };
                let bytes = vec![7; (len - offset).min(4) as usize];
                let response = Response::Move(MoveResponse::Log { bytes, len });
                link.on_response(&outgoing, id, response);
            }
        }
    });
    let copy = |end| {
        let mut log = tempfile::tempfile().unwrap();
        copy_log(SHARD, &link, &mut log, end).ok().unwrap()
    };
    assert_eq!(copy(None), 10);
    assert_eq!(copy(Some(5)), 5);
}

#[test]
fn a_shard_that_is_on_its_way_can_not_go_elsewhere() {
    let pair = Pair::new();
    let end = end_of_log(&pair.dir(1));
    pair.change(1, |file| {
        file.shards[0].epoch = Epoch::new(2);
        file.shards[0].given = Some(Given { to: 3, end });
    });
    let _old = pair.open(1);
    let new = pair.open(2);
    for node in [1, 2] {
        let error = pair.cluster.move_shard(SHARD, node).unwrap_err();
        let message = error.to_string();
        let expected = ["on its way to node 3", "no node that can be reached has it"];
        assert!(
            message.contains(expected[usize::from(node) - 1]),
            "{message}"
        );
    }
    assert!(!new.has_shard(SHARD));
}
