//! Several real servers that keep one database together. They are killed, and the connections
//! between them are cut or stall, while clients move money around.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream as StdStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use poneglyph::{Backup, Cluster, ShardId, Uuid};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{IsNull, ToSql, Type, to_sql_checked};
use tokio_postgres::{Client, Error, NoTls, SimpleQueryMessage};

const SHARDS: u16 = 6;
/// The cluster notices a stalled connection after five seconds.
const PATIENCE: Duration = Duration::from_secs(30);
/// A leader without the other copies must have stopped to answer reads by then.
const SURE: Duration = Duration::from_millis(600);

/// Every transfer has an entry in each of its two accounts, whose balance is the sum of its entries.
const TABLES: &str = "
    CREATE TABLE IF NOT EXISTS transfers (
        id uuid PRIMARY KEY, debit_account uuid, credit_account uuid, amount bigint
    );
    CREATE TABLE IF NOT EXISTS entries (
        account uuid, id uuid, amount bigint, PRIMARY KEY (account, id)
    );
    CREATE INDEX IF NOT EXISTS entries_by_amount ON entries (amount, account);
    CREATE INDEX IF NOT EXISTS transfers_by_amount ON transfers (amount)";
/// This asks every shard.
const SUM: &str = "SELECT sum(amount) FROM entries";
/// The same rows, but found with an index.
const SUM_BY_INDEX: &str = "SELECT sum(amount) FROM entries WHERE amount > -1000000000";

/// What a proxy does with the connection between two nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wire {
    Works,
    /// Connections break, and new ones too.
    Cut,
    /// Nothing arrives, but the connection stays open. What was on its way may arrive later.
    Stalled,
    /// Only so many bytes get through in a second.
    Slow(u32),
    /// All arrives a bit later.
    Late(Duration),
}

/// Where a program listens, once it has said so.
type Address = Arc<Mutex<Option<SocketAddr>>>;

async fn proxy(listener: TcpListener, target: Address, wire: watch::Receiver<Wire>) {
    loop {
        let (near, _) = listener.accept().await.unwrap();
        let target = *target.lock().unwrap();
        let mut wire = wire.clone();
        if *wire.borrow() == Wire::Cut {
            continue;
        }
        tokio::spawn(async move {
            let Some(target) = target else { return };
            let Ok(far) = TcpStream::connect(target).await else {
                return;
            };
            // As the nodes do themselves, or messages wait 40 ms.
            near.set_nodelay(true).unwrap();
            far.set_nodelay(true).unwrap();
            let (near_in, near_out) = near.into_split();
            let (far_in, far_out) = far.into_split();
            tokio::select! {
                () = forward(near_in, far_out, wire.clone()) => {}
                () = forward(far_in, near_out, wire.clone()) => {}
                _ = wire.wait_for(|w| *w == Wire::Cut) => {}
            }
        });
    }
}

async fn forward(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    mut wire: watch::Receiver<Wire>,
) {
    let mut bytes = vec![0; 16 << 10];
    let mut free = Instant::now();
    while let Ok(n @ 1..) = from.read(&mut bytes).await {
        let speed = *wire.borrow();
        if let Wire::Slow(speed) = speed {
            // It can sleep a bit too long each time.
            let least = Instant::now() - Duration::from_millis(20);
            free = free.max(least) + Duration::from_secs(1) * n as u32 / speed;
            tokio::time::sleep_until(free.into()).await;
        }
        if let Wire::Late(delay) = speed {
            tokio::time::sleep(delay).await;
        }
        if wire.wait_for(|w| *w != Wire::Stalled).await.is_err()
            || to.write_all(&bytes[..n]).await.is_err()
        {
            return;
        }
    }
}

struct Node {
    process: Option<Child>,
    /// Finds out the addresses. It ends when the process does.
    reader: Option<std::thread::JoinHandle<()>>,
    /// For clients.
    sql: Address,
    /// For the other nodes.
    peers: Address,
}

struct Servers {
    dir: TempDir,
    nodes: Vec<Mutex<Node>>,
    /// The connection between each two nodes, with the numbers from 0.
    wires: BTreeMap<(usize, usize), watch::Sender<Wire>>,
    /// Where an operator reaches each node, also after it was started again.
    doors: Vec<SocketAddr>,
}

impl Servers {
    /// Starts a new cluster, whose nodes reach each other only through proxies.
    async fn start(count: usize) -> Self {
        Self::start_with_copies(count, 1).await
    }

    async fn start_with_copies(count: usize, copies: u16) -> Self {
        let generate = |names: &[String]| {
            let file = Cluster::generate_with_copies(names, SHARDS, copies);
            file.unwrap()
        };
        Self::start_with(count, generate, |_| ()).await
    }

    /// `generate` makes the cluster file, and `prepare` can do something before the nodes start. They
    /// make their files only if that hasn't.
    async fn start_with(
        count: usize,
        generate: impl FnOnce(&[String]) -> String,
        prepare: impl FnOnce(&Self),
    ) -> Self {
        let mut servers = Self {
            dir: TempDir::new().unwrap(),
            nodes: Vec::new(),
            wires: BTreeMap::new(),
            doors: Vec::new(),
        };
        let names: Vec<_> = (1..=count).map(|n| format!("node{n}:1")).collect();
        let file = generate(&names);
        let mut files = vec![file; count];
        for _ in 0..count {
            servers.nodes.push(Mutex::new(Node {
                process: None,
                reader: None,
                sql: Address::default(),
                peers: Address::default(),
            }));
        }
        for (from, file) in files.iter_mut().enumerate() {
            for to in from + 1..count {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap().to_string();
                *file = file.replace(&names[to], &address);
                let (sender, wire) = watch::channel(Wire::Works);
                let target = servers.nodes[to].lock().unwrap().peers.clone();
                tokio::spawn(proxy(listener, target, wire));
                servers.wires.insert((from, to), sender);
            }
        }
        for node in &servers.nodes {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            servers.doors.push(listener.local_addr().unwrap());
            let target = node.lock().unwrap().peers.clone();
            // Nobody can cut this one.
            tokio::spawn(async move {
                let (_open, wire) = watch::channel(Wire::Works);
                proxy(listener, target, wire).await;
            });
        }
        for (node, file) in files.iter().enumerate() {
            fs::write(servers.cluster_file(node), file).unwrap();
        }
        prepare(&servers);
        for node in 0..count {
            let is_there = servers.data(node).exists();
            servers.launch(node, if is_there { &[] } else { &["--create"] });
        }
        for node in 0..count {
            // Nodes answer clients before they are connected to each other.
            let client = servers.connect(node).await;
            let start = Instant::now();
            while let Err(e) = text(&client, &format!("{TABLES}; {SUM}")).await {
                assert!(start.elapsed() < PATIENCE, "{e}");
                sleep(Duration::from_millis(10)).await;
            }
        }
        servers
    }

    fn cluster_file(&self, node: usize) -> PathBuf {
        self.dir.path().join(format!("cluster{}", node + 1))
    }

    fn data(&self, node: usize) -> PathBuf {
        self.dir.path().join(format!("data{}", node + 1))
    }

    fn log(&self, node: usize) -> PathBuf {
        self.dir.path().join(format!("log{}", node + 1))
    }

    fn command(&self, node: usize) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_poneglyph"));
        command
            .args(["--listen", "127.0.0.1:0", "--node-listen", "127.0.0.1:0"])
            .args(["--node", &(node + 1).to_string()])
            .arg("--cluster")
            .arg(self.cluster_file(node))
            .arg(self.data(node));
        command
    }

    fn launch(&self, node: usize, more: &[&str]) {
        let log = File::options()
            .create(true)
            .append(true)
            .open(self.log(node));
        let mut command = self.command(node);
        command
            .args(more)
            .stdout(Stdio::piped())
            .stderr(log.unwrap());
        let mut process = command.spawn().unwrap();
        let output = BufReader::new(process.stdout.take().unwrap());
        let mut node = self.nodes[node].lock().unwrap();
        assert!(node.process.replace(process).is_none());
        let (sql, peers) = (node.sql.clone(), node.peers.clone());
        node.reader = Some(std::thread::spawn(move || {
            for line in output.lines().map_while(Result::ok) {
                let address = line.rsplit(' ').next().and_then(|a| a.parse().ok());
                if line.contains(" listens for other nodes on ") {
                    *peers.lock().unwrap() = address;
                } else if line.starts_with("ready on ") {
                    *sql.lock().unwrap() = address;
                }
            }
        }));
    }

    fn kill(&self, node: usize) {
        let mut node = self.nodes[node].lock().unwrap();
        let mut process = node.process.take().unwrap();
        process.kill().unwrap();
        process.wait().unwrap();
        // It must not set the addresses later than this.
        node.reader.take().unwrap().join().unwrap();
        *node.sql.lock().unwrap() = None;
        *node.peers.lock().unwrap() = None;
    }

    /// A node only ends when this test kills it. One that ends by itself takes its shards away for
    /// good, and then the test would only notice much later that something doesn't go through.
    fn check_running(&self) {
        for (number, node) in (1..).zip(&self.nodes) {
            let mut node = node.lock().unwrap();
            if let Some(status) = node.process.as_mut().and_then(|p| p.try_wait().unwrap()) {
                let log = fs::read_to_string(self.log(number - 1)).unwrap();
                let last = log.lines().last().unwrap_or_default();
                panic!("node {number} has ended by itself, with {status}: {last}");
            }
        }
    }

    fn address(&self, node: usize) -> Option<SocketAddr> {
        *self.nodes[node].lock().unwrap().sql.lock().unwrap()
    }

    async fn ready(&self, node: usize) -> SocketAddr {
        let start = Instant::now();
        loop {
            if let Some(address) = self.address(node) {
                return address;
            }
            assert!(start.elapsed() < PATIENCE, "node {} isn't ready", node + 1);
            sleep(Duration::from_millis(10)).await;
        }
    }

    /// The cluster as an operator sees it, whose connections always work.
    fn operator(&self) -> Cluster {
        let mut file = fs::read_to_string(self.cluster_file(0)).unwrap();
        for (number, address) in (1..).zip(&self.doors) {
            let start = file.find(&format!("node {number} ")).unwrap();
            let end = start + file[start..].find('\n').unwrap();
            let shards = file[start..end].split(' ').nth(3).unwrap_or_default();
            let line = format!("node {number} {address} {shards}");
            file.replace_range(start..end, &line);
        }
        Cluster::parse(&file).unwrap()
    }

    async fn move_shard(&self, shard: u16, to: usize) -> Result<(), poneglyph::Error> {
        self.operate(move |c| c.move_shard(ShardId(shard), to as u16 + 1))
            .await
    }

    async fn move_copy(&self, shard: u16, from: usize, to: usize) -> Result<(), poneglyph::Error> {
        let (from, to) = (from as u16 + 1, to as u16 + 1);
        self.operate(move |c| c.move_copy(ShardId(shard), from, to))
            .await
    }

    /// Does something as an operator, and waits until it is done.
    async fn operate<T: Send + 'static>(
        &self,
        work: impl FnOnce(Cluster) -> T + Send + 'static,
    ) -> T {
        let cluster = self.operator();
        let done = timeout(
            4 * PATIENCE,
            tokio::task::spawn_blocking(move || work(cluster)),
        );
        done.await.expect("it never ends").unwrap()
    }

    async fn connect(&self, node: usize) -> Client {
        connect(self.ready(node).await).await.unwrap()
    }

    /// So that copies are often behind when a client asks.
    fn delay_all(&self) {
        for wire in self.wires.values() {
            wire.send_replace(Wire::Late(Duration::from_millis(3)));
        }
    }

    fn set(&self, a: usize, b: usize, wire: Wire) {
        self.wires[&(a.min(b), a.max(b))].send_replace(wire);
    }
}

impl Drop for Servers {
    fn drop(&mut self) {
        for (number, node) in self.nodes.iter().enumerate() {
            let node = node.lock();
            if let Some(process) = node.ok().and_then(|mut n| n.process.take()).as_mut() {
                let _ = process.kill();
                let _ = process.wait();
            }
            if std::thread::panicking() {
                let log = fs::read_to_string(self.log(number)).unwrap_or_default();
                eprintln!("--- node {}\n{log}", number + 1);
            }
        }
    }
}

async fn connect(address: SocketAddr) -> Result<Client, Error> {
    let config = format!("host=127.0.0.1 port={} user=test", address.port());
    let (client, connection) = tokio_postgres::connect(&config, NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}

/// Runs SQL and writes the rows as text, with `|` between columns and a space between rows. There must
/// always be an answer, even if it is an error.
async fn text(client: &Client, sql: &str) -> Result<String, Error> {
    let messages = timeout(PATIENCE, client.simple_query(sql)).await;
    let messages = messages.expect("the server doesn't answer")?;
    let rows = messages.iter().filter_map(|m| match m {
        SimpleQueryMessage::Row(row) => {
            let columns = (0..row.len()).map(|i| row.get(i).unwrap_or("null"));
            Some(columns.collect::<Vec<_>>().join("|"))
        }
        _ => None,
    });
    Ok(rows.collect::<Vec<_>>().join(" "))
}

/// Whether an error only says that something was out of reach. Then nobody may know whether the
/// statement took effect, but it is safe to send it again.
fn is_outage(e: &Error) -> bool {
    match e.code() {
        // The connection to the server broke.
        None => true,
        Some(code) => [
            SqlState::CANNOT_CONNECT_NOW,
            SqlState::TRANSACTION_RESOLUTION_UNKNOWN,
        ]
        .contains(code),
    }
}

fn message(e: &Error) -> String {
    let e = e.as_db_error().map(|e| e.message().to_string());
    e.unwrap_or_default()
}

/// Makes an id, whose last 16 bits decide the shard of its rows.
fn on_shard(shard: u16) -> Uuid {
    Uuid::from_u128(Uuid::now_v7().as_u128() & !0xffff | u128::from(shard))
}

/// Small random numbers. Which ones they are is not important here, because no two runs of real
/// processes are the same anyway.
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut x = self.0;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((x ^ (x >> 31)) % n as u64) as usize
    }
}

/// Transfers that are made at the same moment.
type Payment = Vec<(Uuid, Uuid, Uuid, i64)>;

fn insert(payment: &Payment) -> String {
    let (mut transfers, mut entries) = (Vec::new(), Vec::new());
    for (id, from, to, amount) in payment {
        transfers.push(format!("('{id}', '{from}', '{to}', {amount})"));
        entries.push(format!("('{from}', '{id}', -{amount})"));
        entries.push(format!("('{to}', '{id}', {amount})"));
    }
    let [transfers, entries] = [transfers, entries].map(|rows| rows.join(", "));
    format!(
        "INSERT INTO transfers VALUES {transfers} ON CONFLICT DO NOTHING;
         INSERT INTO entries VALUES {entries} ON CONFLICT DO NOTHING"
    )
}

/// When a test with broken nodes ends: after some time, but not before enough has happened. How much gets done depends on
/// luck and on the machine.
struct End {
    soonest: Instant,
    latest: Instant,
    audits: AtomicUsize,
    /// Transactions with REPEATABLE READ that saw the same twice.
    looks: AtomicUsize,
    backups: AtomicUsize,
}

impl End {
    fn after(time: Duration) -> Self {
        let start = Instant::now();
        Self {
            soonest: start + time,
            latest: start + 4 * time,
            audits: AtomicUsize::new(0),
            looks: AtomicUsize::new(0),
            backups: AtomicUsize::new(0),
        }
    }

    fn has_enough(&self) -> bool {
        self.audits.load(Ordering::Relaxed) > 10
            && self.looks.load(Ordering::Relaxed) > 0
            && self.backups.load(Ordering::Relaxed) > 1
    }

    fn is_there(&self) -> bool {
        let now = Instant::now();
        now >= self.latest || now >= self.soonest && self.has_enough()
    }
}

/// Makes payments through any node until the time is over. Each one is sent again until a node has
/// confirmed it.
async fn pay(servers: Arc<Servers>, accounts: Vec<Uuid>, seed: u64, end: Arc<End>) -> Vec<Payment> {
    let mut random = Random(seed);
    let mut done = Vec::new();
    let mut client = None;
    while !end.is_there() {
        let first = random.below(accounts.len());
        let path = [0, 1, 2].map(|i| accounts[(first + i * (1 + seed as usize % 2)) % 6]);
        let transfers = path.windows(2).map(|pair| {
            let id = Uuid::now_v7();
            (id, pair[0], pair[1], random.below(100) as i64 + 1)
        });
        let payment: Payment = transfers.collect();
        let start = Instant::now();
        loop {
            assert!(
                start.elapsed() < 2 * PATIENCE,
                "a payment doesn't go through"
            );
            if client.is_none() {
                client = connect_anywhere(&servers, &mut random).await;
            }
            let Some(connection) = &client else { continue };
            match text(connection, &insert(&payment)).await {
                Ok(_) => break,
                // Only this payment has these ids. So it was sent before, and that was decided just now.
                Err(e) if e.code() == Some(&SqlState::T_R_SERIALIZATION_FAILURE) => {}
                Err(e) => {
                    assert!(is_outage(&e), "{e:?}");
                    client = None;
                }
            }
        }
        // Nobody knows whether this happened if it fails, but it must not happen in part.
        let (from, to) = (random.below(6), random.below(6));
        if let (Some(connection), true) = (&client, from != to) {
            // The new row says whether the UPDATE was made, and it must not be made twice.
            let sql = format!(
                "INSERT INTO passed VALUES ('{}', {from}, {to}, '{}');
                 UPDATE purses SET n = n + CASE id WHEN {to} THEN 1 ELSE -1 END
                 WHERE id IN ({from}, {to})",
                Uuid::now_v7(),
                Uuid::now_v7()
            );
            match connection.batch_execute(&sql).await {
                Ok(()) => {}
                Err(e) => {
                    assert!(is_outage(&e), "{e:?}");
                    client = None;
                }
            }
        }
        // Every node knows about the payment from now on.
        if let Some(reader) = connect_anywhere(&servers, &mut random).await {
            let ids: Vec<_> = payment.iter().map(|p| format!("'{}'", p.0)).collect();
            let sql = format!(
                "SELECT count(*) FROM transfers WHERE id IN ({})",
                ids.join(", ")
            );
            match text(&reader, &sql).await {
                Ok(count) => assert_eq!(count, "2"),
                Err(e) => assert!(is_outage(&e), "{e:?}"),
            }
        }
        done.push(payment);
    }
    done
}

async fn connect_anywhere(servers: &Servers, random: &mut Random) -> Option<Client> {
    if let Some(address) = servers.address(random.below(servers.nodes.len()))
        && let Ok(client) = connect(address).await
    {
        return Some(client);
    }
    sleep(Duration::from_millis(20)).await;
    None
}

/// Payments go on in between, but the transaction must not see them.
async fn look_twice(client: &Client) -> Result<(), Error> {
    let begin = "BEGIN ISOLATION LEVEL REPEATABLE READ";
    client.batch_execute(begin).await?;
    let transfers = "SELECT count(*) FROM transfers";
    let first = text(client, transfers).await?;
    let balance = text(client, SUM).await?;
    assert!(["0", "null"].contains(&&*balance), "{balance}");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(text(client, SUM_BY_INDEX).await?, balance);
    assert_eq!(text(client, "SELECT sum(n) FROM purses").await?, "600");
    assert_eq!(text(client, transfers).await?, first);
    client.batch_execute("COMMIT").await
}

/// Whatever happens, no query sees a payment that is only partly there. Returns how many got an
/// answer.
async fn audit(servers: Arc<Servers>, seed: u64, end: Arc<End>) {
    let mut random = Random(seed);
    let (mut answers, mut last) = (0, 0);
    while !end.is_there() {
        let Some(client) = connect_anywhere(&servers, &mut random).await else {
            continue;
        };
        let balance = text(&client, [SUM, SUM_BY_INDEX][answers % 2]).await;
        let count = text(&client, "SELECT count(*) FROM transfers").await;
        let purses = text(&client, "SELECT sum(n) FROM purses").await;
        // Two tables, read on all nodes at the same time.
        let sql = "SELECT count(*) FROM transfers t
                   LEFT JOIN entries e ON e.account = t.credit_account AND e.id = t.id
                   WHERE e.amount IS NULL OR e.amount <> t.amount";
        let wrong = text(&client, sql).await;
        if answers % 2 == 0 {
            match look_twice(&client).await {
                Ok(()) => {
                    end.looks.fetch_add(1, Ordering::Relaxed);
                }
                // A shard that has moved to another copy, or was started again, doesn't have the old rows any more.
                Err(e) if e.code() == Some(&SqlState::T_R_SERIALIZATION_FAILURE) => {}
                Err(e) => assert!(is_outage(&e), "{e:?}"),
            }
        }
        for result in [&balance, &wrong, &count, &purses] {
            if let Err(e) = result {
                assert!(is_outage(e), "{e:?}");
            }
        }
        if let Ok(purses) = purses {
            assert_eq!(purses, "600");
        }
        if let Ok(wrong) = wrong {
            assert_eq!(wrong, "0");
        }
        if let Ok(balance) = balance {
            // Without any payment there is no sum.
            assert!(["0", "null"].contains(&&*balance), "{balance}");
            answers += 1;
            end.audits.fetch_add(1, Ordering::Relaxed);
        }
        if let Ok(count) = count {
            let count: u64 = count.parse().unwrap();
            assert!(count.is_multiple_of(2) && count >= last, "{last}, {count}");
            last = count;
        }
    }
}

/// Ends the server even if the test fails.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Makes backups through any node, always in the same folder, and restores each one on one machine.
/// Returns how many there were.
async fn back_up(servers: Arc<Servers>, end: Arc<End>) {
    let mut random = Random(5);
    let folder = servers.dir.path().join("backup");
    while !end.is_there() {
        sleep(Duration::from_millis(random.below(500) as u64)).await;
        let Some(client) = connect_anywhere(&servers, &mut random).await else {
            continue;
        };
        let Ok(before) = text(&client, "SELECT count(*) FROM transfers").await else {
            continue;
        };
        let sql = format!("BACKUP TO '{}'", folder.display());
        // Waits longer than the rest for shards that are away. If the node goes away, there is an error,
        // and otherwise the statement ends.
        let made = timeout(2 * PATIENCE, client.batch_execute(&sql)).await;
        if let Err(e) = made.expect("the backup never ends") {
            let code = e.code().map(|c| c.code().to_string());
            let is_busy = message(&e).contains("another backup is being made");
            let is_away = message(&e).contains("can't copy shard");
            assert!(is_outage(&e) || is_busy || is_away, "{code:?} {e:?}");
            continue;
        }
        let new = TempDir::new().unwrap();
        let path = new.path().join("db");
        // This needs a process of its own. A server that this one starts at the same time would hold the lock
        // of the new database for a moment.
        let mut restore = Command::new(env!("CARGO_BIN_EXE_poneglyph"));
        restore.arg("--restore").arg(&folder).arg(&path);
        let restored = tokio::task::spawn_blocking(move || restore.output().unwrap());
        let restored = restored.await.unwrap();
        assert!(restored.status.success(), "{restored:?}");
        let mut command = Command::new(env!("CARGO_BIN_EXE_poneglyph"));
        command.args(["--listen", "127.0.0.1:0"]).arg(&path);
        let mut process = Running(command.stdout(Stdio::piped()).spawn().unwrap());
        let output = BufReader::new(process.0.stdout.take().unwrap());
        let ready = output.lines().map(Result::unwrap).find_map(|line| {
            let address = line.strip_prefix("ready on ")?;
            Some(address.parse().unwrap())
        });
        let client = connect(ready.unwrap()).await.unwrap();
        let count = text(&client, "SELECT count(*) FROM transfers").await;
        let count: u64 = count.unwrap().parse().unwrap();
        assert!(count >= before.parse().unwrap(), "{before} became {count}");
        assert!(count.is_multiple_of(2), "a payment is only partly there");
        let entries = text(&client, "SELECT sum(amount), count(*) FROM entries").await;
        if count > 0 {
            assert_eq!(entries.unwrap(), format!("0|{}", 2 * count));
        }
        let purses = text(&client, "SELECT sum(n), count(*) FROM purses").await;
        assert_eq!(purses.unwrap(), "600|6");
        drop(process);
        end.backups.fetch_add(1, Ordering::Relaxed);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn killed_nodes_and_broken_connections_lose_no_money() {
    make_trouble(3, 1, false).await;
}

/// Also moves shards from node to node all the time.
#[tokio::test(flavor = "multi_thread")]
async fn moving_shards_lose_no_money() {
    make_trouble(3, 1, true).await;
}

/// Every shard is on every node, and the lead goes from one to another all the time.
#[tokio::test(flavor = "multi_thread")]
async fn killed_nodes_and_broken_connections_lose_no_money_with_copies() {
    make_trouble(3, 3, false).await;
}

/// Copies come and go, and the lead is handed over, while nodes and connections break.
#[tokio::test(flavor = "multi_thread")]
async fn moving_copies_lose_no_money() {
    make_trouble(4, 3, true).await;
}

async fn make_trouble(count: usize, copies: u16, with_moves: bool) {
    let servers = Arc::new(Servers::start_with_copies(count, copies).await);
    let accounts: Vec<_> = (0..6).map(|n| on_shard(n % SHARDS)).collect();
    let client = servers.connect(0).await;
    let sql = "CREATE TABLE passed (id uuid PRIMARY KEY, giver int, taker int, code uuid UNIQUE);
               CREATE TABLE purses (id int PRIMARY KEY, n int);
               INSERT INTO purses VALUES (0, 100), (1, 100), (2, 100), (3, 100), (4, 100), (5, 100)";
    client.batch_execute(sql).await.unwrap();

    let scale = std::env::var("PONEGLYPH_TEST_SCALE").map_or(1, |s| s.parse().unwrap());
    let end = Arc::new(End::after(Duration::from_secs(25) * scale));
    let workers: Vec<_> = (0..6)
        .map(|n| tokio::spawn(pay(servers.clone(), accounts.clone(), n, end.clone())))
        .collect();
    // An audit needs all shards, so one client alone sometimes gets only a few answers.
    let auditors = [98, 99].map(|seed| tokio::spawn(audit(servers.clone(), seed, end.clone())));

    let backups = tokio::spawn(back_up(servers.clone(), end.clone()));

    let mover = tokio::spawn({
        let (servers, end) = (servers.clone(), end.clone());
        async move {
            let mut random = Random(7);
            let mut moved = 0;
            while with_moves && !end.is_there() {
                let shard = random.below(SHARDS.into()) as u16;
                let (from, to) = (random.below(count), random.below(count));
                let result = match copies > 1 && random.below(3) > 0 {
                    true => servers.move_copy(shard, from, to).await,
                    false => servers.move_shard(shard, to).await,
                };
                match result {
                    Ok(()) => moved += 1,
                    Err(e) => println!("{e}"),
                }
                sleep(Duration::from_millis(random.below(400) as u64)).await;
            }
            moved
        }
    });

    let mut random = Random(Uuid::now_v7().as_u128() as u64);
    let (mut trouble, mut damaged) = (0, 0);
    while !end.is_there() {
        // Node 1 also gets damaged, always the same one, because the others must have everything.
        let is_first = copies > 1 && trouble % 4 == 0 && random.below(2) == 0;
        let node = if is_first { 0 } else { random.below(count) };
        let other = (node + 1 + random.below(count - 1)) % count;
        let pause = Duration::from_millis(random.below(1_000) as u64);
        servers.check_running();
        match trouble % 4 {
            0 => {
                servers.kill(node);
                sleep(pause).await;
                if copies > 1 && node == 0 {
                    let shard = random.below(SHARDS.into());
                    let log = servers.data(node).join(format!("shard-{shard:05}.log"));
                    if log.exists() && fs::metadata(&log).unwrap().len() > 100 {
                        damage(&log, &mut random);
                        damaged += 1;
                    }
                }
                servers.launch(node, &[]);
            }
            1 => {
                servers.set(node, other, Wire::Cut);
                sleep(pause).await;
                servers.set(node, other, Wire::Works);
            }
            2 => {
                // Every other time until the nodes notice, so that old messages arrive too late.
                servers.set(node, other, Wire::Stalled);
                let long = Duration::from_secs(6 * (trouble / 4 % 2));
                sleep(pause + long).await;
                servers.set(node, other, Wire::Works);
            }
            _ => {
                // A node restarts while it can't reach one of the others.
                servers.set(node, other, Wire::Cut);
                servers.kill(node);
                servers.launch(node, &[]);
                sleep(pause).await;
                servers.set(node, other, Wire::Works);
            }
        }
        trouble += 1;
        sleep(Duration::from_millis(random.below(1_500) as u64)).await;
    }

    servers.check_running();
    let mut payments = Vec::new();
    for worker in workers {
        payments.extend(worker.await.unwrap());
    }
    for auditor in auditors {
        auditor.await.unwrap();
    }
    let moved = mover.await.unwrap();
    backups.await.unwrap();
    assert!(!with_moves || moved > 10, "only {moved} moves worked");
    println!(
        "{} payments, {:?} audits, {:?} looks, {:?} backups, {moved} moves, {trouble} times trouble, \
         {damaged} logs damaged",
        payments.len(),
        end.audits,
        end.looks,
        end.backups
    );
    assert!(payments.len() > 50 && end.has_enough());

    // One more is there while one replaces another, but there must never be fewer.
    let places = servers.operate(|c| c.shards()).await.unwrap();
    for place in places.iter().filter(|_| copies > 1) {
        let count = place.copies.iter().flatten().chain(&place.joining).count();
        assert!(count >= copies.into(), "{place:?}");
    }

    let mut balances: HashMap<_, _> = accounts.iter().map(|id| (*id, 0)).collect();
    let mut transfers = Vec::new();
    for (id, from, to, amount) in payments.into_iter().flatten() {
        *balances.get_mut(&from).unwrap() -= amount;
        *balances.get_mut(&to).unwrap() += amount;
        transfers.push(format!("{id}|{from}|{to}|{amount}"));
    }
    transfers.sort();
    let mut balances: Vec<_> = balances
        .iter()
        .map(|(id, balance)| format!("{id}|{balance}"))
        .collect();
    balances.sort();
    for node in 0..count {
        // Transactions that nobody finished are given up soon, now that everything works.
        let start = Instant::now();
        loop {
            let client = servers.connect(node).await;
            let sql = "SELECT account, sum(amount) FROM entries GROUP BY account";
            let result = text(&client, sql).await.map(|rows| {
                let mut rows: Vec<_> = rows.split(' ').map(String::from).collect();
                rows.sort();
                rows
            });
            match result {
                Ok(rows) if rows == balances => break,
                result if start.elapsed() > PATIENCE => {
                    assert_eq!(result.unwrap(), balances, "node {}", node + 1);
                }
                _ => sleep(Duration::from_millis(100)).await,
            }
        }
        let client = servers.connect(node).await;
        for filter in ["", " WHERE amount > -1000000000"] {
            let sql = "SELECT id, debit_account, credit_account, amount FROM transfers";
            let rows = text(&client, &format!("{sql}{filter}")).await.unwrap();
            let mut rows: Vec<_> = rows.split(' ').collect();
            rows.sort();
            assert!(rows == transfers, "node {} has other transfers", node + 1);
        }
        let mut purses = [100; 6];
        let passed = text(&client, "SELECT giver, taker FROM passed").await;
        for row in passed.unwrap().split(' ') {
            let (giver, taker) = row.split_once('|').unwrap();
            purses[giver.parse::<usize>().unwrap()] -= 1;
            purses[taker.parse::<usize>().unwrap()] += 1;
        }
        // Every code is taken.
        let codes = text(&client, "SELECT code FROM passed").await.unwrap();
        let codes = codes.split(' ');
        let rows: Vec<_> = codes
            .map(|code| format!("('{}', 0, 0, '{code}')", Uuid::now_v7()))
            .collect();
        let again = format!(
            "INSERT INTO passed VALUES {} ON CONFLICT (code) DO NOTHING RETURNING code",
            rows.join(", ")
        );
        assert_eq!(text(&client, &again).await.unwrap(), "");
        let sql = "SELECT n FROM purses ORDER BY id";
        let expected = purses.map(|n| n.to_string()).join(" ");
        assert_eq!(text(&client, sql).await.unwrap(), expected);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_is_away_only_stops_its_own_shards() {
    let servers = Servers::start(2).await;
    let (one, two) = (servers.connect(0).await, servers.connect(1).await);
    // Shards 0 to 2 are on the first node.
    let [a, b, far] = [on_shard(0), on_shard(2), on_shard(5)];

    // A new table can be used everywhere at once.
    let sql = "CREATE TABLE notes (id int PRIMARY KEY, note text)";
    text(&two, sql).await.unwrap();
    text(
        &one,
        "INSERT INTO notes VALUES (1, 'one'), (2, 'two'), (3, 'three')",
    )
    .await
    .unwrap();
    text(&one, "CREATE TABLE more (id int PRIMARY KEY)")
        .await
        .unwrap();
    let sql = "SELECT count(*) FROM information_schema.tables WHERE table_name = 'more'";
    assert_eq!(text(&two, sql).await.unwrap(), "1");
    // Also by its name, although nobody has used it on the other node yet.
    let steps = [
        (&one, "CREATE TABLE named (id int PRIMARY KEY)"),
        (&two, "SELECT to_regclass('named')"),
        (&one, "ALTER TABLE named RENAME TO renamed"),
        (
            &two,
            "INSERT INTO notes VALUES (4, to_regclass('named')) RETURNING note",
        ),
        (
            &two,
            "INSERT INTO notes VALUES (5, to_regclass('renamed')) RETURNING note",
        ),
        (&one, "DROP TABLE renamed"),
        (
            &two,
            "UPDATE notes SET note = to_regclass('renamed') WHERE id = 5 RETURNING note",
        ),
        (&two, "DELETE FROM notes WHERE id > 3"),
    ];
    let mut answers = Vec::new();
    for (node, sql) in steps {
        answers.push(text(node, sql).await.unwrap());
    }
    assert_eq!(
        answers,
        ["", "named", "", "null", "renamed", "", "null", ""]
    );
    // The shards of the other node can't look up names for the rows that they have.
    let sql = "CREATE TABLE numbers (id int PRIMARY KEY, n bigint)";
    text(&one, sql).await.unwrap();
    let sql = "INSERT INTO numbers SELECT i, 1259 FROM generate_series(1, 40) i";
    text(&one, sql).await.unwrap();
    for (sql, expected) in [
        (
            "SELECT n::oid::regclass FROM numbers ORDER BY id LIMIT 2",
            "pg_class pg_class",
        ),
        (
            "SELECT n::oid::regclass FROM numbers WHERE id IN (7, 8, 9) AND id > 7",
            "pg_class pg_class",
        ),
        (
            "SELECT id FROM numbers ORDER BY n::oid::regclass::text, id DESC LIMIT 3",
            "40 39 38",
        ),
        (
            "SELECT id FROM numbers WHERE id = n::oid::regclass::oid::int + id - 1259 AND id < 3 ORDER BY 1",
            "1 2",
        ),
        (
            "SELECT count(*) FROM numbers WHERE n::oid::regclass::text = 'pg_class'",
            "40",
        ),
        (
            "SELECT max(n::oid::regclass::text) FROM numbers WHERE id % 2 = 0 HAVING count(*) = 20",
            "pg_class",
        ),
        (
            "SELECT n::oid::regclass::text, sum(id) FROM numbers GROUP BY 1 ORDER BY 1",
            "pg_class|820",
        ),
        (
            "SELECT DISTINCT ON (n) n::oid::regclass, id FROM numbers ORDER BY n, id DESC",
            "pg_class|40",
        ),
        (
            "SELECT a.id FROM numbers a LEFT JOIN numbers b ON a.id = b.id AND b.n::oid::regclass::text = 'x' WHERE b.id IS NULL AND a.id < 3 ORDER BY 1",
            "1 2",
        ),
        (
            "UPDATE numbers SET n = id WHERE n::oid::regclass::text = 'pg_class' AND id = 5 RETURNING n",
            "5",
        ),
        (
            "DELETE FROM numbers WHERE n::oid::regclass::text = 'pg_class' AND id > 5",
            "",
        ),
        ("SELECT count(*) FROM numbers", "5"),
        (
            "UPDATE numbers a SET n = a.n FROM numbers b WHERE b.id = a.id + 1 AND b.id = 3 RETURNING a.id, b.id",
            "2|3",
        ),
        (
            "WITH a AS (DELETE FROM numbers WHERE id < 6 RETURNING *), b AS (INSERT INTO numbers SELECT id + 100, n FROM a RETURNING id) SELECT count(*), min(b.id), (SELECT count(*) FROM numbers) FROM b",
            "5|101|5",
        ),
        (
            "WITH a AS (DELETE FROM numbers RETURNING *) INSERT INTO numbers SELECT id - 100, n FROM a WHERE id > 105 OR id = 101 RETURNING id",
            "1",
        ),
        (
            "INSERT INTO numbers SELECT g, CASE g WHEN 5 THEN 5 ELSE 1259 END FROM generate_series(2, 5) g",
            "",
        ),
        // Functions that return rows, for rows of both nodes.
        (
            "SELECT id, generate_series(1, 2) FROM numbers WHERE id < 3 ORDER BY 1, 2",
            "1|1 1|2 2|1 2|2",
        ),
        (
            "SELECT id, unnest(ARRAY[n::oid::regclass::text]) FROM numbers WHERE id < 3 ORDER BY 1",
            "1|pg_class 2|pg_class",
        ),
        (
            "SELECT unnest(array_agg(id ORDER BY id DESC)) FROM numbers LIMIT 2",
            "5 4",
        ),
        (
            "SELECT json_build_object('id', id, 'n', n::oid::regclass::text) FROM numbers WHERE id = 1",
            r#"{"id" : 1, "n" : "pg_class"}"#,
        ),
        (
            "SELECT to_regtype('int4')::text, id FROM numbers WHERE id = 2",
            "integer|2",
        ),
        (
            "SELECT i.indkey, i.indkey[0] FROM pg_index i WHERE i.indrelid = 'numbers'::regclass",
            "1|1",
        ),
        ("DROP TABLE numbers", ""),
    ] {
        assert_eq!(text(&two, sql).await.unwrap(), expected, "{sql}");
    }
    // A table is used and altered on one node before the other one hears of it.
    for (node, sql, expected) in [
        (&two, "BEGIN", ""),
        (&two, "CREATE TABLE fresh (id int PRIMARY KEY, n int)", ""),
        (
            &two,
            "INSERT INTO fresh SELECT i, i FROM generate_series(1, 40) i",
            "",
        ),
        (&two, "ALTER TABLE fresh ADD UNIQUE (n)", ""),
        (&two, "ALTER TABLE fresh RENAME TO made", ""),
        (&two, "SELECT count(*), sum(n) FROM made", "40|820"),
        (&one, "SELECT to_regclass('made')", "null"),
        (&two, "COMMIT", ""),
        (&one, "SELECT count(*), sum(n) FROM made", "40|820"),
        (&one, "SELECT id FROM made WHERE n = 17", "17"),
        (
            &one,
            "INSERT INTO made VALUES (50, 17) ON CONFLICT DO NOTHING RETURNING id",
            "",
        ),
        (&two, "BEGIN", ""),
        (&two, "CREATE TABLE late (id int PRIMARY KEY)", ""),
        (&two, "INSERT INTO late VALUES (1), (2), (3), (4)", ""),
        (&one, "CREATE TABLE early (id text PRIMARY KEY)", ""),
        (&one, "INSERT INTO early VALUES ('a'), ('b')", ""),
        (&two, "SELECT count(*) FROM late", "4"),
        // Its number was taken meanwhile, so it gets another one.
        (&two, "COMMIT", ""),
        (&one, "SELECT sum(id) FROM late", "10"),
    ] {
        assert_eq!(text(node, sql).await.unwrap(), expected, "{sql}");
    }
    let sql = "SELECT id FROM early ORDER BY id";
    assert_eq!(text(&two, sql).await.unwrap(), "a b");
    text(&two, "DROP TABLE early, made, late").await.unwrap();
    let sql = "SELECT note FROM notes ORDER BY id";
    assert_eq!(text(&two, sql).await.unwrap(), "one two three");

    // A connection that stays open but brings nothing is given up.
    servers.set(0, 1, Wire::Stalled);
    // Nobody has to wait for that.
    text(&one, "SET statement_timeout = 300").await.unwrap();
    let error = text(&one, SUM).await.unwrap_err();
    assert_eq!(error.code().unwrap().code(), "57014", "{error:?}");
    text(&one, "RESET statement_timeout").await.unwrap();
    let answer = timeout(PATIENCE / 2, text(&one, SUM)).await;
    assert!(is_outage(&answer.unwrap().unwrap_err()));
    servers.set(0, 1, Wire::Works);
    let start = Instant::now();
    while text(&one, SUM).await.is_err() || text(&two, SUM).await.is_err() {
        assert!(start.elapsed() < PATIENCE);
        sleep(Duration::from_millis(50)).await;
    }

    servers.kill(1);
    let near = |id: Uuid| insert(&vec![(id, a, b, 5)]);
    let start = Instant::now();
    let error = loop {
        // This may be sent before the node notices, and then nobody knows what became of it.
        let e = text(&one, &insert(&vec![(on_shard(0), a, far, 100)])).await;
        let e = e.unwrap_err();
        assert!(is_outage(&e), "{e:?}");
        if e.code() == Some(&SqlState::CANNOT_CONNECT_NOW) {
            break message(&e);
        }
        assert!(start.elapsed() < PATIENCE);
    };
    assert!(error.contains("shard 5"), "{error}");
    // The shard of this one's id is away too. It was never sent, and the answer says so.
    let e = text(&one, &near(on_shard(5))).await.unwrap_err();
    assert_eq!(e.code(), Some(&SqlState::CANNOT_CONNECT_NOW), "{e:?}");
    text(&one, &near(on_shard(1))).await.unwrap();
    let sql = format!("SELECT amount FROM entries WHERE account = '{b}'");
    assert_eq!(text(&one, &sql).await.unwrap(), "5");
    let error = text(&one, SUM).await;
    let error = message(&error.unwrap_err());
    assert!(error.contains("node 2 can't be reached"), "{error}");
    // Nobody waits for the shards that are away to hear of an index.
    let sql = "CREATE INDEX ON entries (account, amount)";
    let answer = timeout(PATIENCE / 2, text(&one, sql)).await;
    answer.unwrap().unwrap();
    let sql = format!("SELECT amount FROM entries WHERE account = '{b}' AND amount > 0");
    assert_eq!(text(&one, &sql).await.unwrap(), "5");

    servers.launch(1, &[]);
    let two = servers.connect(1).await;
    let sql = "SELECT sum(amount), sum(CASE WHEN amount > 0 THEN amount END) FROM entries";
    let start = Instant::now();
    while text(&two, sql).await.ok().as_deref() != Some("0|5") {
        let balances = "SELECT account, amount FROM entries";
        assert!(
            start.elapsed() < PATIENCE,
            "{:?}",
            text(&two, balances).await
        );
        sleep(Duration::from_millis(50)).await;
    }
    text(&two, &insert(&vec![(on_shard(5), a, far, 1)]))
        .await
        .unwrap();
}

/// A shard tells a node of an index that another node has made.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_uses_the_index_that_another_node_makes() {
    let servers = Servers::start(2).await;
    let (one, two) = (servers.connect(0).await, servers.connect(1).await);
    text(&one, "CREATE TABLE notes (id int PRIMARY KEY, n int)")
        .await
        .unwrap();
    for part in 0..20 {
        let rows = (0..5_000).map(|i| part * 5_000 + i);
        let rows = rows.map(|id| format!("({id}, {})", id / 2));
        let rows = rows.collect::<Vec<_>>().join(", ");
        let sql = format!("INSERT INTO notes VALUES {rows}");
        text(&one, &sql).await.unwrap();
    }
    // It was prepared before there is an index.
    let sql = "SELECT id FROM notes WHERE n = $1 ORDER BY id";
    let query = one.prepare(sql).await.unwrap();
    let time = async || {
        let mut best = PATIENCE;
        for n in 1000..1010 {
            let start = Instant::now();
            let rows = one.query(&query, &[&n]).await.unwrap();
            best = best.min(start.elapsed());
            let ids: Vec<i32> = rows.iter().map(|row| row.get(0)).collect();
            assert_eq!(ids, [2 * n, 2 * n + 1]);
        }
        best
    };
    // The other node looks for these values in its rows, by their keys or in all rows.
    for count in [200, 15_000] {
        let sql = format!(
            "SELECT count(*), (SELECT max(n) FROM notes) FROM notes
             WHERE id IN (SELECT n FROM notes WHERE id < {})",
            2 * count
        );
        let expected = format!("{count}|49999");
        assert_eq!(text(&one, &sql).await.unwrap(), expected);
    }
    let before = time().await;
    text(&two, "CREATE INDEX ON notes (n)").await.unwrap();
    let start = Instant::now();
    loop {
        let after = time().await;
        if after * 2 < before {
            break;
        }
        assert!(start.elapsed() < PATIENCE, "{before:?}, {after:?}");
    }
}

/// Two nodes can't give the same value to two rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_is_unique_on_all_nodes() {
    let servers = Servers::start(2).await;
    let (one, two) = (servers.connect(0).await, servers.connect(1).await);
    // The second node hasn't heard of the table yet.
    let sql = "CREATE TABLE IF NOT EXISTS people (id int PRIMARY KEY, name text UNIQUE)";
    text(&one, sql).await.unwrap();
    text(&two, sql).await.unwrap();
    for n in 0..100 {
        let insert = |id: i32| format!("INSERT INTO people VALUES ({id}, 'name {n}')");
        let (first, second) = (insert(2 * n), insert(2 * n + 1));
        let results = tokio::join!(text(&one, &first), text(&two, &second));
        let failed = match results {
            (Ok(_), Err(e)) | (Err(e), Ok(_)) => e,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            failed.code(),
            Some(&SqlState::UNIQUE_VIOLATION),
            "{failed:?}"
        );
    }
    assert_eq!(
        text(&two, "SELECT count(*) FROM people").await.unwrap(),
        "100"
    );
}

/// Each node would have advisory locks of its own, so that two clients could have the same one.
#[tokio::test(flavor = "multi_thread")]
async fn no_node_gives_out_advisory_locks() {
    let servers = Servers::start(2).await;
    let client = servers.connect(0).await;
    text(&client, "CREATE TABLE notes (id int PRIMARY KEY)")
        .await
        .unwrap();
    text(&client, "INSERT INTO notes VALUES (1), (2), (3)")
        .await
        .unwrap();
    for sql in [
        "SELECT pg_advisory_lock(1)",
        "SELECT pg_try_advisory_xact_lock(1, 2)",
        "SELECT pg_advisory_unlock(1)",
        "SELECT id FROM notes WHERE pg_try_advisory_lock(id)",
        "DELETE FROM notes WHERE pg_try_advisory_xact_lock(id)",
    ] {
        let e = text(&client, sql).await.expect_err(sql);
        assert_eq!(e.code(), Some(&SqlState::FEATURE_NOT_SUPPORTED), "{sql}");
    }
    // Connection pools call this, and there is nothing to give back.
    text(&client, "SELECT pg_advisory_unlock_all()")
        .await
        .unwrap();
    let count = text(&client, "SELECT count(*) FROM notes").await.unwrap();
    assert_eq!(count, "3");
}

/// Each node hands out numbers of its own.
#[tokio::test(flavor = "multi_thread")]
async fn nodes_number_their_rows_differently() {
    let servers = Servers::start(3).await;
    let (one, two) = (servers.connect(0).await, servers.connect(1).await);
    let sql = "CREATE TABLE notes (id serial PRIMARY KEY, n int)";
    text(&one, sql).await.unwrap();
    let insert = "INSERT INTO notes (n) VALUES (1), (2), (3)";
    for _ in 0..60 {
        let results = tokio::join!(text(&one, insert), text(&two, insert));
        assert!(matches!(results, (Ok(_), Ok(_))), "{results:?}");
    }
    let count = "SELECT count(*), count(DISTINCT id) FROM notes";
    assert_eq!(text(&two, count).await.unwrap(), "360|360");
    // The function runs on the node that got the statement, wherever the rows are.
    let used =
        "SELECT count(DISTINCT x) FROM (SELECT nextval('notes_id_seq') AS x FROM notes) AS y";
    assert_eq!(text(&two, used).await.unwrap(), "360");
    let last = text(&two, "SELECT currval('notes_id_seq') = lastval()");
    assert_eq!(last.await.unwrap(), "t");

    // The other node still has numbers for the old name.
    text(&one, "ALTER TABLE notes RENAME TO texts")
        .await
        .unwrap();
    let insert = "INSERT INTO texts (n) VALUES (4)";
    for client in [&two, &one] {
        text(client, insert).await.unwrap();
    }
    for n in 0..5 {
        // The same names, but new sequences that begin with 1.
        text(&one, "DROP TABLE texts").await.unwrap();
        let sql = "BEGIN; CREATE TABLE texts (id serial PRIMARY KEY, n int); INSERT INTO texts (n) VALUES (0); COMMIT";
        text(&one, sql).await.unwrap();
        let insert = format!("INSERT INTO texts (n) VALUES ({n}) RETURNING id");
        assert_eq!(text(&two, &insert).await.unwrap(), "2");
        let other: i32 = text(&one, &insert).await.unwrap().parse().unwrap();
        assert!(other > 2, "{other}");
    }

    // One for two tables, whichever node changes it.
    let sql = "CREATE SEQUENCE shared INCREMENT BY 10;
        CREATE TABLE a (id bigint DEFAULT nextval('shared') PRIMARY KEY, n int);
        CREATE TABLE b (id bigint DEFAULT nextval('shared') PRIMARY KEY, n int)";
    one.batch_execute(sql).await.unwrap();
    let inserts = ["a", "b"].map(|t| format!("INSERT INTO {t} (n) VALUES (1), (2), (3)"));
    for _ in 0..30 {
        let results = tokio::join!(text(&one, &inserts[0]), text(&two, &inserts[1]));
        assert!(matches!(results, (Ok(_), Ok(_))), "{results:?}");
    }
    let count = "SELECT count(*), count(DISTINCT id), count(*) FILTER (WHERE id % 10 <> 1)
        FROM (SELECT id FROM a UNION ALL SELECT id FROM b) AS both_of_them";
    assert_eq!(text(&two, count).await.unwrap(), "180|180|0");
    let next = "INSERT INTO b (n) VALUES (4) RETURNING id";
    for (n, client) in [&one, &two, &one].into_iter().enumerate() {
        let start = 100_000 * (n + 1);
        let sql = format!("ALTER SEQUENCE shared RESTART WITH {start}");
        text(client, &sql).await.unwrap();
        assert_eq!(text(&two, next).await.unwrap(), start.to_string());
        let other: usize = text(&one, next).await.unwrap().parse().unwrap();
        assert!(other > start && other.is_multiple_of(10), "{other}");
    }
    // What the other node has taken is for other steps.
    let sql = "ALTER SEQUENCE shared INCREMENT BY 7 RESTART WITH 1000000";
    text(&one, sql).await.unwrap();
    text(&two, next).await.unwrap();
    text(&one, "ALTER SEQUENCE shared INCREMENT BY -1 MINVALUE -100")
        .await
        .unwrap();
    let first: i64 = text(&two, next).await.unwrap().parse().unwrap();
    let second: i64 = text(&two, next).await.unwrap().parse().unwrap();
    assert_eq!(second, first - 1);
}

/// Users are the same on all nodes. If the node that knows them best is away, the others go by what they have heard.
#[tokio::test(flavor = "multi_thread")]
async fn a_user_can_connect_to_all_nodes() {
    let servers = Servers::start(3).await;
    let sign_in = async |node: usize, user: &str, password: &str| {
        let port = servers.ready(node).await.port();
        let config = format!("host=127.0.0.1 port={port} user={user} password={password}");
        let start = Instant::now();
        let result = tokio_postgres::connect(&config, NoTls).await;
        assert!(start.elapsed() < Duration::from_secs(20));
        result.map(|(client, connection)| {
            tokio::spawn(connection);
            client
        })
    };
    let refused = async |node: usize, user: &str, password: &str| {
        let error = sign_in(node, user, password).await.err();
        let code = error.as_ref().and_then(Error::code);
        assert_eq!(code, Some(&SqlState::INVALID_PASSWORD), "{error:?}");
    };
    let one = servers.connect(0).await;
    let sql = "CREATE TABLE notes (id int PRIMARY KEY, by text DEFAULT current_user);
               INSERT INTO notes SELECT generate_series(1, 50);
               CREATE USER ann SUPERUSER PASSWORD 'a'";
    text(&one, sql).await.unwrap();
    for node in 0..3 {
        refused(node, "ann", "b").await;
        refused(node, "test", "a").await;
        let client = sign_in(node, "ann", "a").await.unwrap();
        // Also where the rows are on other nodes.
        let sql = format!(
            "INSERT INTO notes VALUES ({});
             UPDATE notes SET by = by || current_user WHERE by = current_user;
             SELECT by, count(*), min(current_user) FROM notes GROUP BY by ORDER BY by",
            100 + node
        );
        let rows = format!("annann|{}|ann poneglyph|50|ann", node + 1);
        assert_eq!(text(&client, &sql).await.unwrap(), rows);
    }
    let two = sign_in(1, "ann", "a").await.unwrap();
    text(
        &two,
        "ALTER USER ann PASSWORD 'c'; CREATE USER bob PASSWORD 'b'",
    )
    .await
    .unwrap();
    for node in 0..3 {
        refused(node, "ann", "a").await;
        sign_in(node, "ann", "c").await.unwrap();
        sign_in(node, "bob", "b").await.unwrap();
    }
    text(&one, "DROP USER bob").await.unwrap();
    refused(2, "bob", "b").await;

    servers.kill(0);
    for node in [1, 2] {
        sign_in(node, "ann", "c").await.unwrap();
        refused(node, "ann", "a").await;
    }
    servers.launch(0, &[]);
    sign_in(0, "ann", "c").await.unwrap();
    refused(0, "bob", "b").await;
}

/// What one node takes away, clients of the others lose soon too, also if the table itself stays as it was.
#[tokio::test(flavor = "multi_thread")]
async fn rights_count_on_all_nodes() {
    let servers = Servers::start(3).await;
    let one = servers.connect(0).await;
    let sql = "CREATE TABLE notes (id int PRIMARY KEY); CREATE ROLE readers; CREATE USER ann;
               GRANT SELECT ON notes TO readers; INSERT INTO notes SELECT generate_series(1, 9)";
    text(&one, sql).await.unwrap();
    let port = servers.ready(1).await.port();
    let config = format!("host=127.0.0.1 port={port} user=ann");
    let (ann, connection) = tokio_postgres::connect(&config, NoTls).await.unwrap();
    tokio::spawn(connection);
    let count = "SELECT count(*) FROM notes";
    let takes = [
        ("GRANT readers TO ann", "REVOKE readers FROM ann"),
        ("ALTER USER ann SUPERUSER", "ALTER USER ann NOSUPERUSER"),
        (
            "GRANT SELECT ON notes TO ann",
            "REVOKE SELECT ON notes FROM ann",
        ),
    ];
    for (give, take) in takes {
        let error = text(&ann, count).await.unwrap_err();
        assert_eq!(error.code(), Some(&SqlState::INSUFFICIENT_PRIVILEGE));
        text(&one, give).await.unwrap();
        // It asks for the newest rights before it refuses something.
        assert_eq!(text(&ann, count).await.unwrap(), "9", "{give}");
        text(&one, take).await.unwrap();
        let start = Instant::now();
        let error = loop {
            match text(&ann, count).await {
                Ok(_) => assert!(start.elapsed() < Duration::from_secs(20), "{take}"),
                Err(e) => break e,
            }
            sleep(Duration::from_millis(50)).await;
        };
        let denied = Some(&SqlState::INSUFFICIENT_PRIVILEGE);
        assert_eq!(error.code(), denied, "{take}");
    }
}

/// A schema that one node makes, renames or drops counts on the others right away.
#[tokio::test(flavor = "multi_thread")]
async fn schemas_are_there_on_all_nodes() {
    let servers = Servers::start(3).await;
    let mut nodes = Vec::new();
    for node in 0..3 {
        nodes.push(servers.connect(node).await);
    }
    for round in 0..6 {
        let [one, two, three] = [0, 1, 2].map(|n| &nodes[(round + n) % 3]);
        text(one, "CREATE SCHEMA shop").await.unwrap();
        let sql = "CREATE TYPE shop.kind AS ENUM ('a', 'b');
                   CREATE TABLE shop.items (id serial PRIMARY KEY, kind shop.kind DEFAULT 'b')";
        text(two, sql).await.unwrap();
        let insert = "INSERT INTO shop.items (kind) VALUES ('a'), (DEFAULT) RETURNING kind";
        text(three, insert).await.unwrap();
        text(one, "ALTER SCHEMA shop RENAME TO store")
            .await
            .unwrap();
        let count = "SELECT count(*) FROM store.items WHERE kind <> 'a'::store.kind";
        assert_eq!(text(two, count).await.unwrap(), "1");
        text(three, "CREATE TABLE store.more (id int PRIMARY KEY)")
            .await
            .unwrap();
        // The other node may not have heard of the new table.
        let e = text(two, "DROP SCHEMA store").await.unwrap_err();
        assert_eq!(e.code(), Some(&SqlState::DEPENDENT_OBJECTS_STILL_EXIST));
        text(two, "DROP SCHEMA store CASCADE").await.unwrap();
        let e = text(one, "CREATE TABLE store.t (id int PRIMARY KEY)").await;
        let e = e.unwrap_err();
        assert_eq!(e.code(), Some(&SqlState::INVALID_SCHEMA_NAME), "{e:?}");
        let e = text(three, "INSERT INTO store.more VALUES (1)").await;
        let e = e.unwrap_err();
        assert_eq!(e.code(), Some(&SqlState::UNDEFINED_TABLE), "{e:?}");
    }
}

/// Each client has temporary tables of its own, whichever node it uses. They go when it leaves, and also when its node
/// is killed.
#[tokio::test(flavor = "multi_thread")]
async fn temporary_tables_belong_to_one_client() {
    let servers = Servers::start(3).await;
    let left = "SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'pg\\_temp%'";
    let mut nodes = Vec::new();
    for node in 0..6 {
        nodes.push(servers.connect(node % 3).await);
    }
    text(&nodes[0], "CREATE TABLE t (id int PRIMARY KEY)")
        .await
        .unwrap();
    let work = nodes.iter().enumerate().map(async |(n, client)| {
        for round in 0..5 {
            let sql = format!(
                "CREATE TEMPORARY TABLE t (id int PRIMARY KEY, n int UNIQUE, at serial);
                 INSERT INTO t (id, n) SELECT i, ({n} + 1) * i FROM generate_series(1, {n} + {round} + 1) i"
            );
            let start = Instant::now();
            loop {
                match text(client, &sql).await {
                    Ok(_) => break,
                    // The others make tables at the same time.
                    Err(e) => assert_eq!(e.code(), Some(&SqlState::T_R_SERIALIZATION_FAILURE)),
                }
                assert!(start.elapsed() < PATIENCE, "client {n}, round {round}");
            }
            let sum = "SELECT sum(n) || ' ' || max(at) FROM t";
            let last = n + round + 1;
            let expected = format!("{} {last}", (n + 1) * last * (last + 1) / 2);
            assert_eq!(text(client, sum).await.unwrap(), expected);
            assert_eq!(
                text(client, "SELECT count(*) FROM public.t").await.unwrap(),
                "0"
            );
            text(client, "DROP TABLE t").await.unwrap();
        }
        text(client, "CREATE TEMPORARY TABLE t (id int)")
            .await
            .unwrap();
    });
    futures::future::join_all(work).await;
    assert_eq!(text(&nodes[0], left).await.unwrap(), "6");
    let count = async |client: &Client, wanted: &str| {
        let start = Instant::now();
        while text(client, left).await.ok().as_deref() != Some(wanted) {
            assert!(start.elapsed() < PATIENCE);
            sleep(Duration::from_millis(50)).await;
        }
    };
    // Those that stay are on the first node and the last one.
    for leaves in [4, 3, 1] {
        drop(nodes.remove(leaves));
    }
    count(&nodes[0], "3").await;
    servers.kill(2);
    nodes.truncate(1);
    assert_eq!(text(&nodes[0], left).await.unwrap(), "3");
    servers.launch(2, &[]);
    count(&nodes[0], "1").await;
    wait_for(&nodes[0], "INSERT INTO public.t VALUES (1)").await;
}

/// A node that hasn't heard that a table is gone mustn't use what it knows of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_that_another_node_drops_is_gone() {
    let servers = Servers::start(3).await;
    let (one, two) = (servers.connect(0).await, servers.connect(1).await);
    for n in 0..5 {
        let sql = format!(
            "CREATE TABLE notes (id int PRIMARY KEY, n int DEFAULT {n}, name text UNIQUE);
             CREATE INDEX by_n ON notes (n)"
        );
        text(&one, &sql).await.unwrap();
        let rows = (0..30).map(|id| format!("({id}, 'name {id}')"));
        let rows = rows.collect::<Vec<_>>().join(", ");
        let insert = format!("INSERT INTO notes (id, name) VALUES {rows}");
        let count = "SELECT count(*), min(n), max(n) FROM notes";
        let search = format!("SELECT count(*) FROM notes WHERE n = {n}");
        // Since the last round, this node only knows the old table with the same name.
        text(&two, &insert).await.unwrap();
        assert_eq!(text(&two, count).await.unwrap(), format!("30|{n}|{n}"));
        assert_eq!(text(&two, &search).await.unwrap(), "30");
        text(&one, "DROP INDEX by_n").await.unwrap();
        assert_eq!(text(&two, &search).await.unwrap(), "30");
        let e = text(&two, "DROP INDEX by_n").await.unwrap_err();
        assert_eq!(e.code(), Some(&SqlState::UNDEFINED_OBJECT), "{e:?}");

        text(&two, "BEGIN; INSERT INTO notes (id) VALUES (100)")
            .await
            .unwrap();
        text(&one, "DROP TABLE notes").await.unwrap();
        let e = text(&two, "COMMIT").await.unwrap_err();
        assert_eq!(
            e.code(),
            Some(&SqlState::T_R_SERIALIZATION_FAILURE),
            "{e:?}"
        );
        if n % 2 == 0 {
            for sql in [count, &insert, "DROP TABLE notes"] {
                let e = text(&two, sql).await.unwrap_err();
                assert_eq!(e.code(), Some(&SqlState::UNDEFINED_TABLE), "{e:?}");
            }
        }
    }
    // The numbers of the rows go on, or begin again.
    let sql = "CREATE TABLE lines (id serial PRIMARY KEY, n int); CREATE INDEX ON lines (n)";
    text(&one, sql).await.unwrap();
    for (how, first) in [("", None), ("RESTART IDENTITY", Some("1"))] {
        let insert = "INSERT INTO lines (n) VALUES (7), (7) RETURNING id";
        text(&two, insert).await.unwrap();
        text(&one, &format!("TRUNCATE lines {how}")).await.unwrap();
        for sql in [
            "SELECT count(*) FROM lines",
            "SELECT count(*) FROM lines WHERE n = 7",
        ] {
            assert_eq!(text(&two, sql).await.unwrap(), "0");
        }
        let id = text(&two, "INSERT INTO lines (n) VALUES (7) RETURNING id");
        let id = id.await.unwrap();
        assert_eq!(id == "1", first.is_some(), "{id}");
        assert_eq!(text(&one, "SELECT n FROM lines").await.unwrap(), "7");
    }
    // This node may not have heard yet that the table is there, or that it is gone.
    for n in 0..10 {
        let make = format!("CREATE TABLE IF NOT EXISTS copy AS SELECT {n} AS n");
        text(&one, "CREATE TABLE copy AS SELECT 100 AS n")
            .await
            .unwrap();
        text(&two, &make).await.unwrap();
        assert_eq!(text(&one, "SELECT n FROM copy").await.unwrap(), "100");
        text(&one, "DROP TABLE copy").await.unwrap();
        text(&two, &make).await.unwrap();
        assert_eq!(
            text(&one, "SELECT n FROM copy").await.unwrap(),
            n.to_string()
        );
        text(&one, "DROP TABLE copy").await.unwrap();
    }
    // Rows with the same values are an error at once, and not something that this node only has to look at again.
    let started = Instant::now();
    text(&two, "INSERT INTO lines (n) VALUES (7)")
        .await
        .unwrap();
    let e = text(&two, "CREATE UNIQUE INDEX ON lines (n)").await;
    assert_eq!(e.unwrap_err().code(), Some(&SqlState::UNIQUE_VIOLATION));
    assert!(started.elapsed() < Duration::from_secs(8));
    // It refers to a table that is gone, or keeps it.
    for _ in 0..20 {
        text(&one, "CREATE TABLE owners (id int PRIMARY KEY)")
            .await
            .unwrap();
        let sql = "CREATE TABLE items (id int PRIMARY KEY, owner int REFERENCES owners)";
        let results = tokio::join!(text(&one, "DROP TABLE owners"), text(&two, sql));
        let (gone, code) = match &results {
            (Ok(_), Err(e)) => ("owners", e.code()),
            (Err(e), Ok(_)) => ("items, owners", e.code()),
            other => panic!("{other:?}"),
        };
        let known = [
            SqlState::UNDEFINED_TABLE,
            SqlState::DEPENDENT_OBJECTS_STILL_EXIST,
            SqlState::T_R_SERIALIZATION_FAILURE,
        ];
        assert!(known.iter().any(|k| Some(k) == code), "{code:?}");
        if gone == "items, owners" {
            text(&two, "DROP TABLE items, owners").await.unwrap();
        }
    }
}

/// A label as a parameter, whatever its type is.
#[derive(Debug)]
struct Label(&'static str);

impl ToSql for Label {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    to_sql_checked!();
}

/// Nothing but its number says which type it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_can_declare_a_type_that_another_node_has_made() {
    let servers = Servers::start(3).await;
    let (one, two) = (servers.connect(0).await, servers.connect(1).await);
    let sql = "CREATE TYPE state AS ENUM ('new')";
    text(&one, sql).await.unwrap();
    let made = one.prepare("SELECT 'new'::state").await.unwrap();
    let declared = std::slice::from_ref(made.columns()[0].type_());
    // This node hasn't heard of it.
    let statement = two.prepare_typed("SELECT $1", declared).await.unwrap();
    assert_eq!(statement.columns()[0].type_().oid(), declared[0].oid());
}

/// Tables have the labels of their types, so every change of a type is one of all its tables.
#[tokio::test(flavor = "multi_thread")]
async fn a_type_that_another_node_changes_is_new_for_all() {
    let servers = Servers::start(3).await;
    let (one, two) = (servers.connect(0).await, servers.connect(1).await);
    for n in 0..5 {
        text(&one, "CREATE TYPE state AS ENUM ('new', 'done')")
            .await
            .unwrap();
        // This node hasn't heard of it.
        assert_eq!(text(&two, "SELECT 'new'::state").await.unwrap(), "new");
        let sql = "CREATE TABLE jobs (id int PRIMARY KEY, state state DEFAULT 'new')";
        text(&two, sql).await.unwrap();
        text(&two, "CREATE INDEX ON jobs (state)").await.unwrap();
        let rows = (0..20).map(|id| format!("({id})"));
        let rows = rows.collect::<Vec<_>>().join(", ");
        text(&one, &format!("INSERT INTO jobs (id) VALUES {rows}"))
            .await
            .unwrap();
        let count = "SELECT count(*), min(state), max(state) FROM jobs";
        assert_eq!(text(&two, count).await.unwrap(), "20|new|new");

        let prepared = two.prepare("SELECT $1::state::text").await.unwrap();
        let rows = two.query(&prepared, &[&Label("new")]).await.unwrap();
        assert_eq!(rows[0].get::<_, String>(0), "new");
        text(&one, "ALTER TYPE state ADD VALUE 'waiting' BEFORE 'done'")
            .await
            .unwrap();
        // The node that has prepared it gets a label that it doesn't know.
        let rows = two.query(&prepared, &[&Label("waiting")]).await.unwrap();
        assert_eq!(rows[0].get::<_, String>(0), "waiting");
        let sql = "UPDATE jobs SET state = 'waiting' WHERE id = 1";
        text(&two, sql).await.unwrap();
        text(&one, "UPDATE jobs SET state = 'done' WHERE id = 2")
            .await
            .unwrap();
        let sql = "SELECT id FROM jobs WHERE state > 'new' ORDER BY state DESC";
        assert_eq!(text(&two, sql).await.unwrap(), "2 1");
        text(&two, "ALTER TYPE state RENAME VALUE 'waiting' TO 'paused'")
            .await
            .unwrap();
        assert_eq!(
            text(&one, "SELECT id FROM jobs WHERE state = 'paused'")
                .await
                .unwrap(),
            "1"
        );
        let e = text(&one, "SELECT id FROM jobs WHERE state = 'waiting'")
            .await
            .unwrap_err();
        assert_eq!(
            e.code(),
            Some(&SqlState::INVALID_TEXT_REPRESENTATION),
            "{e:?}"
        );

        let e = text(&two, "DROP TYPE state").await.unwrap_err();
        assert_eq!(
            e.code(),
            Some(&SqlState::DEPENDENT_OBJECTS_STILL_EXIST),
            "{e:?}"
        );
        let sql = if n % 2 == 0 {
            "DROP TABLE jobs"
        } else {
            "ALTER TABLE jobs DROP COLUMN state"
        };
        text(&two, sql).await.unwrap();
        text(&one, "DROP TYPE state; DROP TABLE IF EXISTS jobs")
            .await
            .unwrap();
    }
    // A table gets the type as it is, or there is none of them.
    for n in 0..20 {
        text(&one, "CREATE TYPE state AS ENUM ('new')")
            .await
            .unwrap();
        let change = match n % 2 {
            0 => "DROP TYPE state",
            _ => "ALTER TYPE state ADD VALUE 'done'",
        };
        let sql = "CREATE TABLE jobs (id int PRIMARY KEY, state state)";
        let results = tokio::join!(text(&one, change), text(&two, sql));
        for result in [&results.0, &results.1] {
            let known = [
                SqlState::UNDEFINED_OBJECT,
                SqlState::DEPENDENT_OBJECTS_STILL_EXIST,
                SqlState::T_R_SERIALIZATION_FAILURE,
            ];
            let code = result
                .as_ref()
                .err()
                .map(|e| e.code().expect("it is from the server"));
            assert!(code.is_none_or(|code| known.contains(code)), "{code:?}");
        }
        if n % 2 == 0 {
            assert!(results.0.is_err() || results.1.is_err());
        }
        if results.1.is_ok() {
            let state = if n % 2 == 1 && results.0.is_ok() {
                "done"
            } else {
                "new"
            };
            let sql = format!("INSERT INTO jobs VALUES (1, '{state}') RETURNING state");
            assert_eq!(text(&two, &sql).await.unwrap(), state);
        }
        text(&one, "DROP TABLE IF EXISTS jobs; DROP TYPE IF EXISTS state")
            .await
            .unwrap();
    }
}

/// The same for a view, which no shard knows.
#[tokio::test(flavor = "multi_thread")]
async fn a_view_that_another_node_changes_is_new_for_all() {
    let servers = Servers::start(3).await;
    let (one, two) = (servers.connect(0).await, servers.connect(1).await);
    let sql =
        "CREATE TABLE notes (id int PRIMARY KEY, n int); INSERT INTO notes VALUES (1, 10), (2, 20)";
    text(&one, sql).await.unwrap();
    text(&one, "CREATE VIEW below AS SELECT * FROM notes")
        .await
        .unwrap();
    for n in 0..5 {
        let sql = format!("CREATE VIEW sums AS SELECT sum(n) + {n} AS sum FROM below");
        text(&one, &sql).await.unwrap();
        let read = "SELECT sum FROM sums";
        assert_eq!(text(&two, read).await.unwrap(), (30 + n).to_string());
        let sql =
            format!("CREATE OR REPLACE VIEW sums AS SELECT max(n) + {n}::bigint AS sum FROM below");
        text(&one, &sql).await.unwrap();
        assert_eq!(text(&two, read).await.unwrap(), (20 + n).to_string());
        text(&one, "ALTER VIEW sums RENAME TO others")
            .await
            .unwrap();
        let e = text(&two, read).await.unwrap_err();
        assert_eq!(e.code(), Some(&SqlState::UNDEFINED_TABLE), "{e:?}");
        text(&two, "SELECT sum FROM others").await.unwrap();
        text(&one, "DROP VIEW others").await.unwrap();
        let e = text(&two, "SELECT sum FROM others").await.unwrap_err();
        assert_eq!(e.code(), Some(&SqlState::UNDEFINED_TABLE), "{e:?}");
    }
    // A transaction can go on with the tables of a view that it makes and changes itself.
    let sql = "BEGIN; CREATE VIEW mine AS SELECT n FROM notes; ALTER VIEW mine RENAME TO own; \
               CREATE OR REPLACE VIEW own AS SELECT n, id FROM notes WHERE id = 1";
    text(&one, sql).await.unwrap();
    assert_eq!(text(&one, "SELECT n FROM own").await.unwrap(), "10");
    text(&one, "UPDATE notes SET n = 11 WHERE id = 1; COMMIT")
        .await
        .unwrap();
    assert_eq!(text(&two, "SELECT n FROM own").await.unwrap(), "11");
    // It reads a table that is gone, or keeps it.
    for _ in 0..20 {
        text(&one, "CREATE TABLE read (id int PRIMARY KEY)")
            .await
            .unwrap();
        let sql = "CREATE VIEW reader AS SELECT * FROM read";
        let results = tokio::join!(text(&one, "DROP TABLE read"), text(&two, sql));
        let code = match &results {
            (Ok(_), Err(e)) => e.code(),
            (Err(e), Ok(_)) => {
                text(&two, "DROP TABLE read CASCADE").await.unwrap();
                e.code()
            }
            other => panic!("{other:?}"),
        };
        let known = [
            SqlState::UNDEFINED_TABLE,
            SqlState::DEPENDENT_OBJECTS_STILL_EXIST,
            SqlState::T_R_SERIALIZATION_FAILURE,
        ];
        assert!(known.iter().any(|k| Some(k) == code), "{code:?}");
        let e = text(&one, "SELECT * FROM reader").await.unwrap_err();
        assert_eq!(e.code(), Some(&SqlState::UNDEFINED_TABLE), "{e:?}");
    }
}

/// The same for a table that another node alters.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_that_another_node_alters_is_new_for_all() {
    let servers = Servers::start(3).await;
    let (one, two) = (servers.connect(0).await, servers.connect(1).await);
    let sql = "CREATE TABLE notes (id int PRIMARY KEY, a int, n int DEFAULT 0, name text UNIQUE)";
    text(&one, sql).await.unwrap();
    for n in 1..8 {
        // Only the first node hears of each change by itself.
        let last = n - 1;
        for sql in [
            format!("ALTER TABLE notes ALTER n SET DEFAULT {n}"),
            format!("ALTER TABLE notes DROP a, ADD a int DEFAULT {n}"),
            format!("ALTER TABLE notes RENAME id TO id{n}"),
            format!("ALTER TABLE notes RENAME id{n} TO id"),
        ] {
            text(&one, &sql).await.unwrap();
        }
        let insert = format!("INSERT INTO notes (id, name) VALUES ({n}, '{n}'), (-{n}, '-{n}')");
        text(&two, &insert).await.unwrap();
        let search = format!("SELECT count(*), min(a), max(a) FROM notes WHERE n = {n}");
        assert_eq!(text(&two, &search).await.unwrap(), format!("2|{n}|{n}"));
        let search = format!("SELECT count(*), min(a), max(a) FROM notes WHERE n = {last}");
        if last > 0 {
            assert_eq!(text(&two, &search).await.unwrap(), format!("2|{n}|{n}"));
        }

        let sql = format!("BEGIN; UPDATE notes SET a = 0 WHERE id = {n}");
        text(&two, &sql).await.unwrap();
        text(&one, "ALTER TABLE notes ALTER a DROP DEFAULT")
            .await
            .unwrap();
        let e = text(&two, "COMMIT").await.unwrap_err();
        let expected = Some(&SqlState::T_R_SERIALIZATION_FAILURE);
        assert_eq!(e.code(), expected, "{e:?}");
        // Both alter it at once, and none of the changes is lost.
        let (x, y) = (format!("x{n}"), format!("y{n}"));
        let add = |name: &str| format!("ALTER TABLE notes ADD {name} int DEFAULT {n}");
        let (add_x, add_y) = (add(&x), add(&y));
        let (a, b) = tokio::join!(text(&one, &add_x), text(&two, &add_y));
        a.unwrap();
        b.unwrap();
        let sql = format!("SELECT count(*), min({x}), min({y}) FROM notes");
        let expected = format!("{}|{n}|{n}", 2 * n);
        assert_eq!(text(&two, &sql).await.unwrap(), expected);
        assert_eq!(text(&one, &sql).await.unwrap(), expected);
    }
    // What the second node takes for a mistake can be right by now.
    text(
        &one,
        "CREATE TABLE few (id int PRIMARY KEY, a smallint NOT NULL CHECK (a < 5))",
    )
    .await
    .unwrap();
    text(&two, "INSERT INTO few VALUES (1, 1)").await.unwrap();
    for (change, insert) in [
        ("ALTER a DROP NOT NULL", "INSERT INTO few VALUES (2, NULL)"),
        (
            "DROP CONSTRAINT few_a_check",
            "INSERT INTO few VALUES (3, 5)",
        ),
        ("ALTER a TYPE int", "INSERT INTO few VALUES (4, 40000)"),
        ("ALTER a TYPE bigint", "UPDATE few SET a = 3000000000"),
        ("RENAME a TO b", "UPDATE few SET b = 1"),
    ] {
        text(&one, &format!("ALTER TABLE few {change}"))
            .await
            .unwrap();
        text(&two, insert).await.unwrap();
    }
    // A constraint for the old rows, which are on all nodes.
    let sql = "ALTER TABLE few ADD CONSTRAINT small CHECK (b < 1)";
    let e = text(&one, sql).await.unwrap_err();
    assert_eq!(e.code(), Some(&SqlState::CHECK_VIOLATION), "{e:?}");
    text(&two, "INSERT INTO few VALUES (5, 2)").await.unwrap();
    text(&two, "ALTER TABLE few ADD CONSTRAINT small CHECK (b < 3)")
        .await
        .unwrap();
    let e = text(&one, "INSERT INTO few VALUES (6, 3)")
        .await
        .unwrap_err();
    assert_eq!(e.code(), Some(&SqlState::CHECK_VIOLATION), "{e:?}");
    // The second node doesn't know yet that a row of the other table can be needed now.
    text(&two, "CREATE TABLE numbers (id int PRIMARY KEY)")
        .await
        .unwrap();
    text(&two, "INSERT INTO numbers VALUES (1), (2), (3)")
        .await
        .unwrap();
    text(
        &one,
        "ALTER TABLE few ADD FOREIGN KEY (b) REFERENCES numbers",
    )
    .await
    .unwrap();
    let e = text(&two, "DELETE FROM numbers WHERE id = 2").await;
    let expected = Some(&SqlState::FOREIGN_KEY_VIOLATION);
    assert_eq!(e.unwrap_err().code(), expected);
    text(&two, "DELETE FROM numbers WHERE id = 3")
        .await
        .unwrap();
    // The values of the old rows are on all nodes too.
    text(&two, "INSERT INTO few VALUES (8, 1), (9, 1)")
        .await
        .unwrap();
    let sql = "ALTER TABLE few ADD CONSTRAINT one UNIQUE (b)";
    let e = text(&one, sql).await.unwrap_err();
    assert_eq!(e.code(), Some(&SqlState::UNIQUE_VIOLATION), "{e:?}");
    text(&two, "UPDATE few SET b = NULL").await.unwrap();
    text(&two, "UPDATE few SET b = 1 WHERE id = 8")
        .await
        .unwrap();
    text(&one, sql).await.unwrap();
    let e = text(&two, "UPDATE few SET b = 1 WHERE id = 9")
        .await
        .unwrap_err();
    assert_eq!(e.code(), Some(&SqlState::UNIQUE_VIOLATION), "{e:?}");
    text(&two, "ALTER TABLE few DROP CONSTRAINT one")
        .await
        .unwrap();
    text(&one, "UPDATE few SET b = 1 WHERE id = 9")
        .await
        .unwrap();
    text(&two, "ALTER TABLE few ADD word text UNIQUE")
        .await
        .unwrap();
    text(&one, "UPDATE few SET word = 'a' WHERE id = 8")
        .await
        .unwrap();
    let e = text(&one, "UPDATE few SET word = 'a' WHERE id = 9").await;
    let expected = Some(&SqlState::UNIQUE_VIOLATION);
    assert_eq!(e.unwrap_err().code(), expected);
    text(&two, "ALTER TABLE few DROP word").await.unwrap();
    text(&one, "ALTER TABLE few ADD c smallint").await.unwrap();
    text(&two, "UPDATE few SET c = 1").await.unwrap();
    text(&one, "ALTER TABLE few ALTER c TYPE int")
        .await
        .unwrap();
    let sql = "BEGIN; UPDATE few SET c = 40000";
    let e = text(&two, sql).await.unwrap_err();
    let expected = Some(&SqlState::T_R_SERIALIZATION_FAILURE);
    assert_eq!(e.code(), expected, "{e:?}");
    text(&two, "ROLLBACK").await.unwrap();
    text(&two, sql).await.unwrap();
    text(&two, "COMMIT").await.unwrap();
    text(&one, "ALTER TABLE notes RENAME TO texts")
        .await
        .unwrap();
    let e = text(&two, "INSERT INTO notes (id) VALUES (100)").await;
    assert_eq!(e.unwrap_err().code(), Some(&SqlState::UNDEFINED_TABLE));
    let e = text(&two, "INSERT INTO texts (id, name) VALUES (100, '1')").await;
    assert_eq!(e.unwrap_err().code(), Some(&SqlState::UNIQUE_VIOLATION));
}

/// A node can hear of a new table only when it needs it. So it has to notice in time that a new one refers to
/// a row that it deletes.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_stays_if_a_table_of_another_node_refers_to_it() {
    let servers = Servers::start(3).await;
    let (one, two) = (servers.connect(0).await, servers.connect(1).await);
    let rows = "(1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6)";
    let sql = format!(
        "CREATE TABLE owners (id int PRIMARY KEY, code int UNIQUE); INSERT INTO owners VALUES {rows}"
    );
    text(&two, &sql).await.unwrap();
    text(&one, "DELETE FROM owners WHERE id = 6").await.unwrap();
    // The first of these is also the first one that refers to anything.
    for id in 1..=4 {
        let to = ["code", "id"][id % 2];
        let sql = format!(
            "CREATE TABLE items_{id} (id int PRIMARY KEY, owner int REFERENCES owners ({to}));
             INSERT INTO items_{id} VALUES (1, {id})"
        );
        text(&two, &sql).await.unwrap();
        let delete = format!("DELETE FROM owners WHERE id = {id}");
        let e = text(&one, &delete).await.unwrap_err();
        assert_eq!(e.code(), Some(&SqlState::FOREIGN_KEY_VIOLATION), "{e:?}");
        assert!(message(&e).contains(&format!("items_{id}")), "{e:?}");
    }
    text(&one, "DELETE FROM owners WHERE id = 5").await.unwrap();
    let left = text(&two, "SELECT id FROM owners ORDER BY id").await;
    assert_eq!(left.unwrap(), "1 2 3 4");
    // The other way round, the parent is new.
    let sql = "CREATE TABLE firms (id int PRIMARY KEY); INSERT INTO firms VALUES (1)";
    text(&two, sql).await.unwrap();
    let sql = "CREATE TABLE staff (id int PRIMARY KEY, firm int REFERENCES firms)";
    text(&one, sql).await.unwrap();
    text(&one, "INSERT INTO staff VALUES (1, 1)").await.unwrap();
    let e = text(&one, "INSERT INTO staff VALUES (2, 2)").await;
    assert_eq!(
        e.unwrap_err().code(),
        Some(&SqlState::FOREIGN_KEY_VIOLATION)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn strangers_get_no_answer() {
    let servers = Servers::start(2).await;
    let address = servers.nodes[1].lock().unwrap().peers.clone();
    let port = address.lock().unwrap().unwrap();

    // No encryption.
    let mut stream = StdStream::connect(port).unwrap();
    stream.write_all(b"PONENODE\x01\0\0\0 let me in").unwrap();
    let timeout = Some(Duration::from_secs(10));
    stream.set_read_timeout(timeout).unwrap();
    let mut answer = Vec::new();
    let _ = std::io::Read::read_to_end(&mut stream, &mut answer);
    assert!(!answer.windows(8).any(|w| w == b"PONENODE"));

    // The same cluster with another key.
    let file = fs::read_to_string(servers.cluster_file(0)).unwrap();
    let names = ["a:1".to_string(), "b:1".to_string()];
    let other = Cluster::generate(&names, SHARDS).unwrap();
    let start = |file: &str| file.find("-----BEGIN").unwrap();
    let forged = file[..start(&file)].to_string() + &other[start(&other)..];
    servers.kill(0);
    fs::write(servers.cluster_file(0), forged).unwrap();
    servers.launch(0, &[]);
    let client = servers.connect(0).await; // It has shard 0 itself.
    sleep(Duration::from_secs(1)).await;
    let error = text(&client, SUM).await;
    assert!(is_outage(&error.unwrap_err()));
    let log = fs::read_to_string(servers.log(0)).unwrap();
    assert!(log.contains("can't connect to node 2"), "{log}");

    // With the right key it works again.
    servers.kill(0);
    fs::write(servers.cluster_file(0), file).unwrap();
    servers.launch(0, &[]);
    let client = servers.connect(0).await;
    let start = Instant::now();
    while text(&client, SUM).await.is_err() {
        assert!(start.elapsed() < PATIENCE);
        sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_only_uses_its_own_directory() {
    let servers = Servers::start(2).await;
    servers.kill(0);
    servers.kill(1);
    let fails = |mut command: Command, message: &str| {
        let output = command.output().unwrap();
        let error = String::from_utf8(output.stderr).unwrap();
        assert_eq!(output.status.code(), Some(1), "{error}");
        assert!(error.contains(message), "{error}");
    };
    let mut create = servers.command(0);
    create.arg("--create");
    fails(create, "already");

    fs::rename(servers.data(0), servers.data(2)).unwrap();
    fails(servers.command(0), "add --create");
    assert!(!servers.data(0).exists());
    fs::rename(servers.data(1), servers.data(0)).unwrap();
    fails(servers.command(0), "belongs to node 2");

    let mut plain = Command::new(env!("CARGO_BIN_EXE_poneglyph"));
    plain.args(["--listen", "127.0.0.1:0"]).arg(servers.data(0));
    fails(plain, "belongs to node 2 of a cluster");

    fs::rename(servers.data(0), servers.data(1)).unwrap();
    let names = ["a:1".to_string(), "b:1".to_string()];
    let other = Cluster::generate(&names, SHARDS).unwrap();
    fs::write(servers.cluster_file(1), other).unwrap();
    fails(servers.command(1), "another cluster");

    // A database that was never part of a cluster.
    poneglyph::Database::create(servers.data(0), SHARDS).unwrap();
    fails(servers.command(0), "a whole database");
}

/// Two nodes with the same shards would each take payments that the other one doesn't know.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_of_a_node_and_a_node_made_again_are_refused() {
    let servers = Servers::start(2).await;
    let accounts = [on_shard(0), on_shard(5)];
    let one = servers.connect(0).await;
    let pay = |on| insert(&vec![(on_shard(on), accounts[0], accounts[1], 1)]);
    // The nodes may not have heard of each other yet when they are ready.
    text(&one, &pay(0)).await.unwrap();

    servers.kill(0);
    let copy = servers.dir.path().join("copy");
    fs::create_dir(&copy).unwrap();
    copy_files(&servers.data(0), &copy);
    servers.launch(0, &[]);
    let one = servers.connect(0).await;
    wait_for(&one, &pay(0)).await;

    // The second one of each pair starts like the first, but with another directory.
    let made_again = servers.dir.path().join("made again");
    for (data, option, reason) in [
        (&copy, None, "this is an old copy of node 1"),
        (
            &made_again,
            Some("--create"),
            "node 1 was created a second time",
        ),
    ] {
        let start = |option: Option<&str>| {
            let mut command = Command::new(env!("CARGO_BIN_EXE_poneglyph"));
            command
                .args(["--listen", "127.0.0.1:0", "--node-listen", "127.0.0.1:0"])
                .args(["--node", "1", "--cluster"])
                .arg(servers.cluster_file(0))
                .args(option)
                .arg(data)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            command.spawn().unwrap()
        };
        let mut process = start(option);
        let errors = BufReader::new(process.stderr.take().unwrap());
        let first = errors.lines().next().unwrap().unwrap();
        assert!(first.contains(reason), "{first}");
        // It doesn't use its shards, whether or not it was ready before it was refused.
        let mut output = BufReader::new(process.stdout.take().unwrap()).lines();
        if let Some(ready) =
            output.find_map(|line| Some(line.ok()?.strip_prefix("ready on ")?.parse()))
        {
            let client = connect(ready.unwrap()).await.unwrap();
            let sql = format!("SELECT * FROM entries WHERE account = '{}'", accounts[0]);
            let start = Instant::now();
            while !matches!(text(&client, &sql).await, Err(e) if message(&e).contains(reason)) {
                assert!(start.elapsed() < PATIENCE, "it still has its shards");
                sleep(Duration::from_millis(10)).await;
            }
        }
        // The real one doesn't even notice.
        for _ in 0..5 {
            text(&one, &pay(0)).await.unwrap();
        }
        process.kill().unwrap();
        process.wait().unwrap();
        // Each start counts, so without a note of that, the others would accept it at some point.
        let mut process = start(None);
        let errors = BufReader::new(process.stderr.take().unwrap());
        let first = errors.lines().next().unwrap().unwrap();
        let _ = process.kill();
        process.wait().unwrap();
        assert!(first.contains("isn't the newest directory"), "{first}");
    }
    let sum = "SELECT sum(amount), count(*) FROM entries";
    let two = servers.connect(1).await;
    assert_eq!(text(&two, sum).await.unwrap(), "0|24");
}

fn copy_files(from: &std::path::Path, to: &std::path::Path) {
    for file in fs::read_dir(from).unwrap() {
        let file = file.unwrap();
        let to = to.join(file.file_name());
        if file.file_type().unwrap().is_dir() {
            fs::create_dir(&to).unwrap();
            copy_files(&file.path(), &to);
        } else {
            fs::copy(file.path(), to).unwrap();
        }
    }
}

/// Sends a statement again until the nodes are connected.
async fn wait_for(client: &Client, sql: &str) {
    let start = Instant::now();
    while let Err(e) = text(client, sql).await {
        assert!(is_outage(&e) && start.elapsed() < PATIENCE, "{e:?}");
        sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn strangers_and_huge_requests_disturb_nobody() {
    let servers = Servers::start(2).await;
    let one = servers.connect(0).await;
    wait_for(&one, SUM).await;

    // They connect and say nothing.
    let port = servers.nodes[1].lock().unwrap().peers.clone();
    let port = port.lock().unwrap().unwrap();
    let strangers: Vec<_> = (0..300)
        .map(|_| StdStream::connect(port).unwrap())
        .collect();
    let id = servers.nodes[1]
        .lock()
        .unwrap()
        .process
        .as_ref()
        .unwrap()
        .id();
    if let Ok(files) = fs::read_dir(format!("/proc/{id}/fd")) {
        assert!(files.count() < 150, "strangers use up the files");
    }

    // Shard 0 is on the first node, so it coordinates neither of these.
    text(&one, "CREATE TABLE notes (id uuid PRIMARY KEY, note text)")
        .await
        .unwrap();
    let row = |note: &str| format!("INSERT INTO notes VALUES ('{}', '{note}')", on_shard(5));
    let e = text(&one, &row(&"x".repeat(25 << 20))).await.unwrap_err();
    assert_eq!(e.code(), Some(&SqlState::PROGRAM_LIMIT_EXCEEDED), "{e:?}");
    text(&one, &row("short")).await.unwrap();
    drop(strangers);
    let log = fs::read_to_string(servers.log(0)).unwrap();
    assert!(!log.contains("no longer connected"), "{log}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shard_moves_with_everything_that_it_has() {
    let servers = Servers::start(3).await;
    let client = servers.connect(1).await;
    let ids = [on_shard(0), on_shard(1), on_shard(5)];
    text(
        &client,
        "CREATE TABLE notes (id int PRIMARY KEY, note text)",
    )
    .await
    .unwrap();
    for n in 0..60_i64 {
        let payment = (0..500).map(|i| {
            let id = Uuid::now_v7();
            (id, ids[i % 3], ids[(i + 1) % 3], n + 1)
        });
        text(&client, &insert(&payment.collect())).await.unwrap();
        let note = format!("INSERT INTO notes VALUES ({n}, 'note {n}')");
        text(&client, &note).await.unwrap();
    }
    // In the middle of the history.
    let sql = "SELECT id FROM transfers ORDER BY id LIMIT 1 OFFSET 15000";
    let middle = text(&client, sql).await.unwrap();
    let past = "SELECT account, sum(amount), max(id) FROM entries";
    let past = format!("{past} WHERE id < '{middle}' GROUP BY account ORDER BY account");
    let everything = [
        "SELECT account, sum(amount), max(id) FROM entries GROUP BY account ORDER BY account",
        "SELECT count(*), sum(amount), min(id), max(id) FROM transfers",
        "SELECT count(*), min(note), max(id) FROM notes",
        &past,
    ];
    let mut before = Vec::new();
    for sql in everything {
        before.push(text(&client, sql).await.unwrap());
    }
    assert_ne!(before[3], before[0]);

    // Shard 0 has the list of tables. The last node gets everything, and the first two nothing.
    for shard in 0..SHARDS {
        servers.move_shard(shard, 2).await.unwrap();
        servers.move_shard(shard, 2).await.unwrap(); // It is there already.
    }
    let start = Instant::now();
    loop {
        let cluster = servers.operator();
        let places = tokio::task::spawn_blocking(move || cluster.shards().unwrap());
        let places = places.await.unwrap();
        // The node that answers may hear of the last move a little later.
        if places.iter().all(|p| p.node == Some(3) && p.is_running) {
            break;
        }
        assert!(start.elapsed() < PATIENCE, "{places:?}");
        sleep(Duration::from_millis(50)).await;
    }
    for node in 0..3 {
        let client = servers.connect(node).await;
        for (sql, before) in everything.iter().zip(&before) {
            // The other nodes may hear of the last move a little later.
            let start = Instant::now();
            let after = loop {
                match text(&client, sql).await {
                    Ok(after) => break after,
                    Err(e) => assert!(start.elapsed() < PATIENCE, "{e}"),
                }
                sleep(Duration::from_millis(50)).await;
            };
            assert_eq!(after, *before);
        }
    }
    let logs = |node| {
        let files = fs::read_dir(servers.data(node)).unwrap();
        let names = files.map(|f| f.unwrap().file_name().into_string().unwrap());
        names.filter(|n| n.starts_with("shard-")).count()
    };
    let start = Instant::now();
    while logs(0) + logs(1) > 0 {
        assert!(start.elapsed() < PATIENCE, "the old files are still there");
        sleep(Duration::from_millis(50)).await;
    }

    // They stay there, and a shard can come back.
    for node in 0..3 {
        servers.kill(node);
        servers.launch(node, &[]);
    }
    for node in 0..3 {
        servers.ready(node).await;
    }
    let start = Instant::now();
    while servers.move_shard(1, 0).await.is_err() {
        assert!(start.elapsed() < PATIENCE);
        sleep(Duration::from_millis(50)).await;
    }
    let client = servers.connect(1).await;
    let start = Instant::now();
    while text(&client, everything[0]).await.is_err() {
        assert!(start.elapsed() < PATIENCE);
        sleep(Duration::from_millis(50)).await;
    }
    for (sql, before) in everything.iter().zip(&before) {
        assert_eq!(text(&client, sql).await.unwrap(), *before);
    }
    text(&client, &insert(&vec![(on_shard(1), ids[0], ids[1], 1)]))
        .await
        .unwrap();

    let error = servers.move_shard(SHARDS, 0).await.unwrap_err();
    assert!(error.to_string().contains("there is no shard"), "{error}");
}

/// Three machines become two, which have the other shards and the state of an earlier moment.
#[tokio::test(flavor = "multi_thread")]
async fn a_backup_becomes_another_cluster() {
    restore(1, 2).await;
}

/// All copies of a shard must start with the same log.
#[tokio::test(flavor = "multi_thread")]
async fn a_backup_becomes_another_cluster_with_copies() {
    restore(3, 4).await;
}

async fn restore(copies: u16, count: usize) {
    let old = Servers::start_with_copies(3, copies).await;
    let client = old.connect(1).await;
    let ids: Vec<_> = (0..SHARDS).map(on_shard).collect();
    let sql = "CREATE TABLE notes (id int PRIMARY KEY, note text)";
    text(&client, sql).await.unwrap();
    let mut random = Random(3);
    for n in 0..40_i64 {
        let payment = (0..5).map(|_| {
            let (from, more) = (random.below(6), 1 + random.below(5));
            let id = Uuid::now_v7();
            (id, ids[from], ids[(from + more) % 6], n + 1)
        });
        let note = format!("INSERT INTO notes VALUES ({n}, 'note {n}')");
        let sql = format!("BEGIN; {}; {note}; COMMIT", insert(&payment.collect()));
        text(&client, &sql).await.unwrap();
    }
    let everything = [
        "SELECT * FROM entries ORDER BY account, id",
        "SELECT * FROM transfers ORDER BY id",
        "SELECT * FROM notes ORDER BY id",
    ];
    let mut before = Vec::new();
    for sql in everything {
        before.push(text(&client, sql).await.unwrap());
    }
    let last = text(&client, "SELECT now()").await;
    let last = last.unwrap();
    // The mistake.
    text(&client, "DELETE FROM notes").await.unwrap();
    let folder = old.dir.path().join("backup");
    let sql = format!("BACKUP TO '{}'", folder.display());
    let answer = text(&client, &sql).await.unwrap();
    assert_eq!(answer.split('|').count(), 3, "{answer}");

    let backup = Backup::open(&folder).unwrap().until_text(&last).unwrap();
    let new = Servers::start_with(
        count,
        |names| {
            let file = backup.generate_cluster_with_copies(names, copies);
            file.unwrap()
        },
        |servers| {
            for node in 0..count {
                let run = |more: &[&str]| {
                    let mut command = Command::new(env!("CARGO_BIN_EXE_poneglyph"));
                    let number = (node + 1).to_string();
                    command.args(["--node", &number, "--cluster"]);
                    command.arg(servers.cluster_file(node)).args(more);
                    let output = command.arg(servers.data(node)).output().unwrap();
                    let [out, err] = [output.stdout, output.stderr].map(String::from_utf8);
                    (output.status.success(), out.unwrap() + &err.unwrap())
                };
                // It would be empty.
                let (worked, said) = run(&["--create", "--node-listen", "127.0.0.1:0"]);
                assert!(!worked && said.contains("needs the backup too"), "{said}");
                let (worked, said) = run(&["--restore", folder.to_str().unwrap()]);
                let expected = format!("as of {last}");
                assert!(worked && said.contains(&expected), "{said}");
            }
        },
    )
    .await;
    for node in 0..count {
        let client = new.connect(node).await;
        wait_for(&client, everything[0]).await;
        for (sql, before) in everything.iter().zip(&before) {
            assert_eq!(text(&client, sql).await.unwrap(), *before, "{sql}");
        }
    }
    for node in 0..count {
        let client = new.connect(node).await;
        let payment = (Uuid::now_v7(), ids[0], ids[5], 1);
        text(&client, &insert(&vec![payment])).await.unwrap();
        let note = format!("INSERT INTO notes VALUES ({}, 'new')", 100 + node);
        text(&client, &note).await.unwrap();
    }

    // This file is for an empty database, and that one for another backup.
    let names = ["a:1".to_string(), "b:1".to_string()];
    let empty = Cluster::generate(&names, SHARDS).unwrap();
    let client = new.connect(0).await;
    let other = new.dir.path().join("backup");
    let sql = format!("BACKUP TO '{}'", other.display());
    text(&client, &sql).await.unwrap();
    let other = Backup::open(&other).unwrap();
    let other = other.generate_cluster(&names).unwrap();
    for (file, reason) in [(empty, "empty database"), (other, "another backup")] {
        let cluster = Cluster::parse(&file).unwrap();
        let to = new.dir.path().join("nowhere");
        let error = backup.restore_node(&to, &cluster, 1).unwrap_err();
        assert!(error.to_string().contains(reason), "{error}");
        assert!(!to.exists());
    }
}

/// The numbers of the nodes, from 0, where the shards run.
async fn places(servers: &Servers) -> Vec<Option<usize>> {
    let cluster = servers.operator();
    let places = tokio::task::spawn_blocking(move || cluster.shards());
    let places = places.await.unwrap().unwrap_or_default();
    let places = places.iter().map(|p| {
        let node = p.node.filter(|_| p.is_running)?;
        Some(usize::from(node) - 1)
    });
    places.collect()
}

/// Adds rows one by one through any node, as long as `end` is not set. Returns those that were
/// confirmed, and the longest time that one took. `added` counts them for all writers.
async fn add_rows(
    servers: Arc<Servers>,
    writer: usize,
    added: Arc<AtomicUsize>,
    end: watch::Receiver<bool>,
) -> (Vec<usize>, Duration) {
    let mut random = Random(writer as u64);
    let (mut rows, mut longest) = (Vec::new(), Duration::ZERO);
    let mut client = None;
    let mut row = writer;
    while !*end.borrow() {
        let start = Instant::now();
        loop {
            assert!(start.elapsed() < PATIENCE, "row {row} doesn't go in");
            if client.is_none() {
                client = connect_anywhere(&servers, &mut random).await;
            }
            let Some(connection) = &client else { continue };
            let sql = format!("INSERT INTO notes VALUES ({row}, 'note') ON CONFLICT DO NOTHING");
            match text(connection, &sql).await {
                Ok(_) => break,
                Err(e) => assert!(is_outage(&e), "{e:?}"),
            }
            client = None;
        }
        longest = longest.max(start.elapsed());
        rows.push(row);
        added.fetch_add(1, Ordering::Relaxed);
        row += 10;
    }
    (rows, longest)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_machine_loses_nothing_and_the_others_go_on() {
    let servers = Arc::new(Servers::start_with_copies(3, 3).await);
    let client = servers.connect(0).await;
    let sql = "CREATE TABLE notes (id int PRIMARY KEY, note text)";
    text(&client, sql).await.unwrap();
    let mut expected = Vec::new();
    let count = "SELECT count(*) FROM notes";

    // Each node is away for a while, and the last one never comes back.
    for lost in 0..3 {
        let (end, is_over) = watch::channel(false);
        let writers: Vec<_> = (0..4)
            .map(|n| {
                let writer = n + 10_000 * lost;
                let added = Arc::default();
                tokio::spawn(add_rows(servers.clone(), writer, added, is_over.clone()))
            })
            .collect();
        sleep(Duration::from_millis(500)).await;
        servers.kill(lost);
        if lost == 2 {
            fs::remove_dir_all(servers.data(lost)).unwrap();
        }
        // The two others have all shards.
        let start = Instant::now();
        loop {
            let places = places(&servers).await;
            if places.len() == usize::from(SHARDS)
                && places.iter().all(|p| p.is_some_and(|node| node != lost))
            {
                break;
            }
            assert!(start.elapsed() < PATIENCE, "{places:?}");
            sleep(Duration::from_millis(50)).await;
        }
        println!("node {} was replaced after {:?}", lost + 1, start.elapsed());
        sleep(Duration::from_millis(500)).await;
        end.send_replace(true);
        for writer in writers {
            let (rows, longest) = writer.await.unwrap();
            assert!(rows.len() > 10);
            println!("{} rows, the longest took {longest:?}", rows.len());
            expected.extend(rows);
        }
        expected.sort();
        let all: Vec<_> = expected.iter().map(usize::to_string).collect();
        for node in (0..3).filter(|node| *node != lost) {
            let client = servers.connect(node).await;
            wait_for(&client, count).await;
            let rows = text(&client, "SELECT id FROM notes ORDER BY id").await;
            assert!(rows.unwrap() == all.join(" "), "node {} differs", node + 1);
        }
        if lost < 2 {
            // The next one is killed before this one can have everything again.
            servers.launch(lost, &[]);
            servers.ready(lost).await;
        }
    }

    // An empty node could confirm that a payment never happened, so it can't just take the place.
    servers.launch(2, &["--create"]);
    let start = Instant::now();
    loop {
        let log = fs::read_to_string(servers.log(0)).unwrap();
        if log.contains("was created a second time") {
            break;
        }
        assert!(start.elapsed() < PATIENCE, "{log}");
        sleep(Duration::from_millis(50)).await;
    }

    // One of three is not enough, soon not even to read.
    servers.kill(1);
    let client = servers.connect(0).await;
    let start = Instant::now();
    let error = loop {
        let asked = start.elapsed();
        let e = match text(&client, count).await {
            // For half a second after the last answer of another copy, nobody else can lead, so it knows everything.
            Ok(rows) => {
                assert!(asked < SURE, "others may know more after {asked:?}");
                assert_eq!(rows, expected.len().to_string());
                continue;
            }
            Err(e) => e,
        };
        assert!(is_outage(&e), "{e:?}");
        if message(&e).contains("too few of the nodes") {
            break e;
        }
        assert!(start.elapsed() < PATIENCE, "{e:?}");
        sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(error.code(), Some(&SqlState::CANNOT_CONNECT_NOW));
    servers.launch(1, &[]);
    wait_for(&client, count).await;
    let rows = text(&client, count).await.unwrap();
    assert_eq!(rows, expected.len().to_string());
}

/// A transaction of 100,000 rows makes records that are far larger than a usual frame. They have to get to all copies, also
/// to one that was away and to a new one.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_transaction_gets_to_all_copies() {
    let servers = Servers::start_with_copies(4, 3).await;
    let client = servers.connect(0).await;
    let sql = "CREATE TABLE notes (id int PRIMARY KEY, n int, note text)";
    text(&client, sql).await.unwrap();
    servers.kill(3);
    let sum = "SELECT count(*), sum(n), min(length(note)) FROM notes";
    let insert =
        "INSERT INTO notes SELECT n, 0, repeat('note ', 20) FROM generate_series(1, 100000) n";
    let start = Instant::now();
    // If the lost node had led a shard, it first gets another leader.
    while let Err(e) = text(&client, insert).await {
        // A client can't know whether a lost connection has kept the rows.
        if e.code() == Some(&SqlState::UNIQUE_VIOLATION) {
            break;
        }
        assert!(is_outage(&e) && start.elapsed() < PATIENCE, "{e:?}");
        sleep(Duration::from_millis(50)).await;
    }
    wait_for(&client, sum).await;
    assert_eq!(text(&client, sum).await.unwrap(), "100000|0|100");

    // It comes back and gets what it has missed.
    servers.launch(3, &[]);
    servers.ready(3).await;
    // Twice makes no difference, in case an answer is lost.
    let update = "UPDATE notes SET n = 1";
    wait_for(&client, sum).await;
    let start = Instant::now();
    while let Err(e) = text(&client, update).await {
        assert!(is_outage(&e) && start.elapsed() < PATIENCE, "{e:?}");
        sleep(Duration::from_millis(50)).await;
    }
    let (from, to) = {
        let copies = copies(&servers).await;
        let of_first = &copies[0];
        let to = (0..4).find(|node| !of_first.contains(node)).unwrap();
        (*of_first.iter().find(|node| **node != 0).unwrap(), to)
    };
    servers.move_copy(0, from, to).await.unwrap();
    // The others have to be enough without this one.
    for lost in [1, 2, 3] {
        servers.kill(lost);
        wait_for(&client, sum).await;
        assert_eq!(text(&client, sum).await.unwrap(), "100000|100000|100");
        servers.launch(lost, &[]);
        servers.ready(lost).await;
    }
}

/// At 100 Mbit/s, the frame takes longer than the copies wait for a sign of life of their leader.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_transaction_on_a_slow_network_keeps_the_leaders() {
    let servers = Servers::start_with_copies(3, 3).await;
    let client = servers.connect(0).await;
    let sql = "CREATE TABLE notes (id uuid PRIMARY KEY, note text)";
    text(&client, sql).await.unwrap();
    let leaders = || {
        let logs = (0..3).map(|node| fs::read_to_string(servers.log(node)).unwrap());
        logs.map(|log| log.matches("this node leads").count())
            .sum::<usize>()
    };
    let before = leaders();
    for wire in servers.wires.values() {
        wire.send_replace(Wire::Slow(12_500_000));
    }
    // All of them are in one shard, and it has to go to both others.
    let sql = "INSERT INTO notes SELECT (lpad(to_hex(n), 28, '0') || '0002')::uuid, repeat('note ', 26) \
        FROM generate_series(1, 130000) n";
    let insert = text(&client, sql);
    // Reads of all shards wait for the same connections meanwhile, and Raft treats signs of life for them differently.
    let reads = async {
        let client = servers.connect(1).await;
        loop {
            for shard in 0..SHARDS {
                let sql = format!(
                    "SELECT count(*) FROM notes WHERE id = '{}'",
                    on_shard(shard)
                );
                text(&client, &sql).await.unwrap();
            }
        }
    };
    tokio::select! {
        result = insert => drop(result.unwrap()),
        () = reads => {}
    }
    assert_eq!(leaders(), before, "a copy took over");
    let sql = "SELECT count(*) FROM notes";
    assert_eq!(text(&client, sql).await.unwrap(), "130000");
}

/// It doesn't know yet that the others go on without it.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_is_cut_off_tells_nothing_old() {
    let servers = Servers::start_with_copies(3, 3).await;
    let mut clients = Vec::new();
    for node in 0..3 {
        clients.push(servers.connect(node).await);
    }
    let sql = "CREATE TABLE notes (id int PRIMARY KEY, n int);
               INSERT INTO notes VALUES (1, 0), (2, 0), (3, 0), (4, 0), (5, 0), (6, 0), (7, 0)";
    clients[0].batch_execute(sql).await.unwrap();
    for (round, wire) in (1..).zip([Wire::Stalled, Wire::Cut, Wire::Stalled]) {
        let cut_off = round % 3;
        let others = [(cut_off + 1) % 3, (cut_off + 2) % 3];
        for other in others {
            servers.set(cut_off, other, wire);
        }
        // This needs a new leader for all shards that were led there.
        wait_for(
            &clients[others[0]],
            &format!("UPDATE notes SET n = {round}"),
        )
        .await;
        let sql = "SELECT n FROM notes GROUP BY n";
        let new = round.to_string();
        assert_eq!(text(&clients[others[1]], sql).await.unwrap(), new);
        for id in 1..=7 {
            let sql = format!("SELECT n FROM notes WHERE id = {id}");
            let e = text(&clients[cut_off], &sql).await;
            assert!(is_outage(&e.expect_err("this can't be the newest")));
        }
        for other in others {
            servers.set(cut_off, other, Wire::Works);
        }
        wait_for(&clients[cut_off], sql).await;
        assert_eq!(text(&clients[cut_off], sql).await.unwrap(), new);
    }
}

/// Damages one byte of a file, or some of its end.
fn damage(path: &std::path::Path, random: &mut Random) {
    let mut bytes = fs::read(path).unwrap();
    // Not in the header of a log, so that most of it can still be used.
    let at = bytes.len() - 1 - random.below((bytes.len() - 36).min(20_000));
    match random.below(2) {
        0 => bytes[at] ^= 1,
        _ => bytes.truncate(at),
    }
    fs::write(path, bytes).unwrap();
}

/// Waits until a node has said something often enough.
async fn wait_for_words(servers: &Servers, node: usize, words: &str, count: usize) {
    let start = Instant::now();
    loop {
        let said = fs::read_to_string(servers.log(node)).unwrap();
        if said.matches(words).count() >= count {
            return;
        }
        assert!(start.elapsed() < PATIENCE, "{words}: {said}");
        sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_copy_is_repaired() {
    let servers = Arc::new(Servers::start_with_copies(3, 3).await);
    let client = servers.connect(0).await;
    let sql = "CREATE TABLE notes (id int PRIMARY KEY, note text)";
    client.batch_execute(sql).await.unwrap();
    let data = servers.data(1);
    let [log, vote, end] =
        ["log", "vote", "end"].map(|kind| data.join(format!("shard-00000.{kind}")));
    let mut random = Random(1);
    let mut rejoined = 0;
    let kinds = [
        "log",
        "log and store",
        "end",
        "vote",
        "no vote",
        "no log",
        "nothing",
        "log and vote",
    ];
    for (round, kind) in kinds.into_iter().enumerate() {
        println!("damaged: {kind}");
        let work = async {
            sleep(Duration::from_millis(300)).await;
            servers.kill(1);
            sleep(Duration::from_millis(300)).await;
            match kind {
                "log" => damage(&log, &mut random),
                "log and store" => {
                    damage(&log, &mut random);
                    for file in fs::read_dir(data.join("shard-00000")).unwrap() {
                        damage_anything(&file.unwrap().path());
                    }
                }
                "end" => damage_anything(&end),
                "vote" => damage_anything(&vote),
                "no vote" => fs::remove_file(&vote).unwrap(),
                "no log" => fs::remove_file(&log).unwrap(),
                "nothing" => {
                    for file in [&log, &vote, &end] {
                        fs::remove_file(file).unwrap();
                    }
                }
                _ => {
                    damage(&log, &mut random);
                    damage_anything(&vote);
                }
            }
            servers.launch(1, &[]);
            servers.ready(1).await;
            if !["log", "log and store", "end"].contains(&kind) {
                rejoined += 1;
                let words = "the copy of shard 0 on this node runs again";
                wait_for_words(&servers, 1, words, rejoined).await;
            }
            // It counts again, and has everything. Otherwise this could not go on without another one.
            wait_until_repaired(&servers, 1).await;
            servers.kill(2);
            sleep(Duration::from_secs(3)).await;
            servers.launch(2, &[]);
            servers.ready(2).await;
        };
        while_adding_rows(&servers, 10_000 * round, work).await;
        servers.check_running();
    }
    // What was cut off is only kept until everything is there again.
    for file in fs::read_dir(&data).unwrap() {
        let name = file.unwrap().file_name().into_string().unwrap();
        assert!(!name.contains("damaged"), "{name}");
    }
}

fn damage_anything(path: &std::path::Path) {
    let mut bytes = fs::read(path).unwrap();
    let middle = bytes.len() / 2;
    if let Some(byte) = bytes.get_mut(middle) {
        *byte ^= 1;
    }
    fs::write(path, bytes).unwrap();
}

/// Waits until the log of shard 0 on a node has all that the logs on the others have now.
async fn wait_until_repaired(servers: &Servers, node: usize) {
    let read = |node| fs::read(servers.data(node).join("shard-00000.log")).unwrap_or_default();
    let expected = read((node + 1) % 3);
    let start = Instant::now();
    loop {
        let copies = servers.operate(|cluster| cluster.shards()).await.unwrap();
        let counts = copies[0].copies.as_ref().is_some_and(|c| c.len() == 3);
        // The end of the other one may not be confirmed.
        if counts && read(node).starts_with(&expected[..expected.len() - expected.len() / 50]) {
            return;
        }
        assert!(start.elapsed() < PATIENCE, "the copy isn't repaired");
        sleep(Duration::from_millis(50)).await;
    }
}

/// One of the nodes is lost while the operator wants fewer copies.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_node_is_the_first_to_lose_its_copies() {
    let servers = start_with_spare_nodes(3, 3).await;
    let work = async {
        servers.kill(0);
        servers.operate(|c| c.set_copies(1)).await.unwrap();
    };
    while_adding_rows(&servers, 0, work).await;
    let copies = copies(&servers).await;
    assert!(
        copies.iter().all(|c| c.len() == 1 && c[0] != 0),
        "{copies:?}"
    );
}

/// Which nodes have a copy of each shard, with the numbers from 0.
async fn copies(servers: &Servers) -> Vec<Vec<usize>> {
    let places = servers.operate(|cluster| cluster.shards()).await.unwrap();
    let copies = places.into_iter().map(|place| {
        assert!(place.joining.is_empty(), "{:?}", place.joining);
        let copies = place.copies.unwrap_or_default();
        copies.iter().map(|node| usize::from(*node) - 1).collect()
    });
    copies.collect()
}

/// Lets clients add rows until `work` is done, and checks that all rows are still there after that.
async fn while_adding_rows(servers: &Arc<Servers>, first: usize, work: impl Future<Output = ()>) {
    let (end, is_over) = watch::channel(false);
    let added = Arc::new(AtomicUsize::new(0));
    let writers = (0..4).map(|n| {
        let added = added.clone();
        add_rows(servers.clone(), first + n, added, is_over.clone())
    });
    let writers: Vec<_> = writers.map(tokio::spawn).collect();
    work.await;
    sleep(Duration::from_millis(200)).await;
    // On a busy machine, it can take seconds until another node leads.
    let start = Instant::now();
    while added.load(Ordering::Relaxed) <= 20 {
        assert!(start.elapsed() < PATIENCE, "hardly any rows go in");
        sleep(Duration::from_millis(50)).await;
    }
    end.send_replace(true);
    let mut expected = Vec::new();
    for writer in writers {
        let (rows, longest) = writer.await.unwrap();
        println!("{} rows, the longest took {longest:?}", rows.len());
        expected.extend(rows);
    }
    let mut random = Random(0);
    let client = loop {
        if let Some(client) = connect_anywhere(servers, &mut random).await {
            break client;
        }
    };
    let sql = "SELECT id FROM notes";
    wait_for(&client, sql).await;
    let found = text(&client, sql).await.unwrap();
    let found: BTreeSet<usize> = found.split(' ').map(|id| id.parse().unwrap()).collect();
    assert!(expected.iter().all(|row| found.contains(row)));
}

/// Three nodes with all copies, and more without any.
async fn start_with_spare_nodes(count: usize, copies: u16) -> Arc<Servers> {
    let generate = |names: &[String]| {
        let file = Cluster::generate_with_copies(&names[..3], SHARDS, copies).unwrap();
        let spare = (4..).zip(&names[3..]);
        let spare: String = spare
            .map(|(n, name)| format!("node {n} {name}\n"))
            .collect();
        file.replacen("node 1 ", &format!("{spare}node 1 "), 1)
    };
    let servers = Servers::start_with(count, generate, |_| ()).await;
    let sql = "CREATE TABLE notes (id int PRIMARY KEY, note text)";
    text(&servers.connect(0).await, sql).await.unwrap();
    Arc::new(servers)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_node_replaces_a_lost_one() {
    let servers = start_with_spare_nodes(5, 3).await;
    let all = usize::from(SHARDS);
    // The nodes that have the copies. Each time, one is lost and another one takes its place.
    for (round, (lost, new)) in [(0, 3), (1, 4)].into_iter().enumerate() {
        let work = async {
            sleep(Duration::from_millis(300)).await;
            servers.kill(lost);
            fs::remove_dir_all(servers.data(lost)).unwrap();
            let (old, node) = (lost as u16 + 1, new as u16 + 1);
            let replace = move |cluster: Cluster| cluster.replace_node(old, node);
            assert_eq!(servers.operate(replace).await.unwrap(), all);
            // Whoever isn't sure whether that worked can ask again.
            assert_eq!(servers.operate(replace).await.unwrap(), 0);
        };
        while_adding_rows(&servers, 10_000 * round, work).await;
        let expected: Vec<_> = (round + 1..round + 4).collect();
        assert_eq!(copies(&servers).await, vec![expected; all]);
    }
    // Now these three are like any others.
    let work = async {
        servers.kill(2);
        sleep(Duration::from_secs(3)).await;
    };
    while_adding_rows(&servers, 20_000, work).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn one_copy_becomes_several_and_one_again() {
    let servers = start_with_spare_nodes(5, 1).await;
    for (round, count) in [3, 5, 3, 1, 3].into_iter().enumerate() {
        let work = async {
            let set = move |cluster: Cluster| cluster.set_copies(count);
            servers.operate(set).await.unwrap();
            servers.operate(set).await.unwrap(); // Nothing is left to do.
        };
        while_adding_rows(&servers, 10_000 * round, work).await;
        let copies = copies(&servers).await;
        assert!(copies.iter().all(|c| c.len() == usize::from(count)));
        let on = |node| copies.iter().filter(|c| c.contains(&node)).count();
        let load: Vec<_> = (0..5).map(on).collect();
        println!("{count} copies: {load:?}");
        if count == 3 {
            servers.kill(round % 5);
            let work = sleep(Duration::from_secs(3));
            while_adding_rows(&servers, 10_000 * round + 5_000, work).await;
            servers.launch(round % 5, &[]);
            servers.ready(round % 5).await;
        }
    }
}

/// The log of a shard with copies goes on where that of the single one has ended.
#[tokio::test(flavor = "multi_thread")]
async fn a_backup_has_what_came_after_the_first_copies() {
    let servers = start_with_spare_nodes(3, 1).await;
    let client = servers.connect(0).await;
    let folder = servers.dir.path().join("backup");
    let back_up = format!("BACKUP TO '{}'", folder.display());
    client.batch_execute(&back_up).await.unwrap();
    let set = |cluster: Cluster| cluster.set_copies(3);
    servers.operate(set).await.unwrap();
    let add = async {
        let sql = "INSERT INTO notes SELECT n, 'new' FROM generate_series(1, 200) AS n";
        text(&client, sql).await.unwrap();
    };
    while_adding_rows(&servers, 10_000, add).await;
    client.batch_execute(&back_up).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_moves_and_leaves_nothing_behind() {
    let servers = start_with_spare_nodes(4, 3).await;
    let files = |node: usize| {
        let files = fs::read_dir(servers.data(node)).unwrap();
        let names = files.map(|f| f.unwrap().file_name().into_string().unwrap());
        let mut names: Vec<_> = names.filter(|n| n.starts_with("shard-00002")).collect();
        names.sort();
        names
    };
    let kept = ["", ".end", ".log", ".vote"].map(|end| format!("shard-00002{end}"));
    let is_deleted = async |node| {
        let start = Instant::now();
        while files(node) != ["shard-00002.vote"] {
            assert!(start.elapsed() < PATIENCE, "{:?}", files(node));
            sleep(Duration::from_millis(20)).await;
        }
    };
    let work = async {
        // First the lead goes to every node, and only those with a copy can have it.
        for node in 0..3 {
            servers.move_shard(2, node).await.unwrap();
            assert_eq!(places(&servers).await[2], Some(node));
        }
        for (error, expected) in [
            (servers.move_shard(2, 3).await, "node 4 has no copy of it"),
            (servers.move_copy(2, 0, 1).await, "has a copy of it already"),
            (servers.move_copy(2, 3, 1).await, ""),
            (servers.move_copy(2, 0, 8).await, "has no node 9"),
            (servers.move_copy(77, 0, 1).await, "there is no shard 77"),
        ] {
            match error {
                Ok(()) => assert_eq!(expected, "", "there is nothing left to do"),
                Err(e) => assert!(e.to_string().contains(expected), "{e}"),
            }
        }
        // The leader goes. Then a node goes that is down, and only hears of it later.
        servers.move_copy(2, 2, 3).await.unwrap();
        assert_eq!(copies(&servers).await[2], [0, 1, 3]);
        assert_eq!(files(3), kept);
        is_deleted(2).await;
        servers.kill(0);
        servers.move_copy(2, 0, 2).await.unwrap();
        assert_eq!(copies(&servers).await[2], [1, 2, 3]);
        assert_eq!(files(0), kept);
        servers.launch(0, &[]);
        is_deleted(0).await;
        // It comes back, and leaves again.
        servers.move_copy(2, 1, 0).await.unwrap();
        is_deleted(1).await;
        servers.move_copy(2, 0, 1).await.unwrap();
        is_deleted(0).await;
    };
    while_adding_rows(&servers, 0, work).await;
    // After a restart, the nodes still know where everything is.
    for node in 0..4 {
        servers.kill(node);
    }
    for node in 0..4 {
        servers.launch(node, &[]);
    }
    for node in 0..4 {
        servers.ready(node).await;
    }
    let work = sleep(Duration::from_millis(500));
    while_adding_rows(&servers, 10_000, work).await;
    assert_eq!(copies(&servers).await[2], [1, 2, 3]);
    servers.check_running();
}

/// While both are under way, there are five copies instead of three.
#[tokio::test(flavor = "multi_thread")]
async fn two_copies_of_a_shard_move_at_once() {
    let servers = start_with_spare_nodes(5, 3).await;
    let (one, other) = tokio::join!(servers.move_copy(2, 0, 3), servers.move_copy(2, 1, 4));
    one.unwrap();
    other.unwrap();
    assert_eq!(copies(&servers).await[2], [2, 3, 4]);
    servers.check_running();
}

/// Reads parts of a table in the order of its keys, through every node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn key_ranges_work_across_nodes_with_copies() {
    let servers = Servers::start_with_copies(3, 3).await;
    let client = servers.connect(0).await;
    for (table, place) in [("a", ""), ("b", " PARTITION BY HASH (y)")] {
        let columns = "x int, y int, v int, PRIMARY KEY (x, y)";
        let sql = format!("CREATE TABLE {table} ({columns}){place}");
        client.batch_execute(&sql).await.unwrap();
        let rows: Vec<_> = (0..400)
            .map(|i| format!("({}, {i}, 1)", i % 5 - 2))
            .collect();
        let sql = format!("INSERT INTO {table} VALUES {}", rows.join(", "));
        client.batch_execute(&sql).await.unwrap();
        let sql = format!("UPDATE {table} SET v = 2 WHERE x >= 1 AND y < 200");
        client.batch_execute(&sql).await.unwrap();
    }
    for node in 0..3 {
        let client = servers.connect(node).await;
        for table in ["a", "b"] {
            for filter in [
                "x = -1",
                "x IN (2, -2) AND y > 7",
                "x < 0",
                "x = 1 AND y < 90",
            ] {
                for order in ["x, y", "x DESC, y DESC"] {
                    let ask = async |filter: String, order: String| {
                        let sql = format!(
                            "SELECT x, y, v FROM {table} WHERE {filter} ORDER BY {order} LIMIT 30"
                        );
                        let rows = client.query(&sql, &[]).await.expect(&sql);
                        let row = |r: &tokio_postgres::Row| [0, 1, 2].map(|i| r.get::<_, i32>(i));
                        rows.iter().map(row).collect::<Vec<_>>()
                    };
                    let found = ask(filter.into(), order.into()).await;
                    // This hides the key, so every row is read and sorted.
                    let hidden = order.replace('x', "coalesce(x, NULL)");
                    let expected = ask(format!("({filter}) IS TRUE"), hidden).await;
                    assert_eq!(found, expected, "{table} {filter} {order}");
                    assert!(found.len() >= 18);
                }
            }
        }
    }
}

/// Each node has a copy of every shard, and most of them follow. An UPDATE in a transaction finds its row there, although the
/// copy can be behind. A client must not notice that as long as nobody else changes its rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_finds_its_own_changes_on_a_node_that_follows() {
    let servers = Servers::start_with_copies(3, 3).await;
    let client = servers.connect(0).await;
    let sql = "CREATE TABLE stock (id int PRIMARY KEY, n int NOT NULL CHECK (n >= 0))";
    client.batch_execute(sql).await.unwrap();
    let others = [1, 2].map(|node| {
        let (servers, seed) = (&servers, node as u64);
        async move {
            // They only change rows of their own, so that the copies always have something to do.
            let other = servers.connect(node).await;
            let mut random = Random(seed);
            for i in 0..400 {
                let row = 1_000 * node + random.below(20);
                let sql = match i % 2 {
                    0 => format!("INSERT INTO stock VALUES ({row}, 5) ON CONFLICT DO NOTHING"),
                    _ => format!("UPDATE stock SET n = n + 1 WHERE id = {row}"),
                };
                other.batch_execute(&sql).await.unwrap();
            }
        }
    });
    let own = async {
        let mut random = Random(9);
        let mut rows = BTreeMap::<usize, i32>::new();
        let update = client.prepare("UPDATE stock SET n = n + $2 WHERE id = $1");
        let update = update.await.unwrap();
        for _ in 0..600 {
            let id = random.below(5);
            let key = id as i32;
            match random.below(6) {
                0 => {
                    let sql = format!("DELETE FROM stock WHERE id = {id}");
                    let count = client.execute(&sql, &[]).await.unwrap();
                    assert_eq!(count, u64::from(rows.remove(&id).is_some()));
                }
                1 => {
                    let sql = format!("INSERT INTO stock VALUES ({id}, 1) ON CONFLICT DO NOTHING");
                    let count = client.execute(&sql, &[]).await.unwrap();
                    assert_eq!(count, u64::from(!rows.contains_key(&id)));
                    rows.entry(id).or_insert(1);
                }
                2 if rows.get(&id) == Some(&0) => {
                    client.batch_execute("BEGIN").await.unwrap();
                    let e = client.execute(&update, &[&key, &-1]).await.unwrap_err();
                    assert_eq!(e.code(), Some(&SqlState::CHECK_VIOLATION));
                    client.batch_execute("ROLLBACK").await.unwrap();
                }
                kind => {
                    client.batch_execute("BEGIN").await.unwrap();
                    let by = if kind == 2 { -1 } else { 1 };
                    let count = client.execute(&update, &[&key, &by]).await.unwrap();
                    assert_eq!(count, u64::from(rows.contains_key(&id)));
                    if let Some(n) = rows.get_mut(&id) {
                        *n += by;
                    }
                    if kind == 3 {
                        let sql = format!("SELECT n FROM stock WHERE id = {id}");
                        let row = client.query_opt(&sql, &[]).await.unwrap();
                        assert_eq!(row.map(|row| row.get(0)), rows.get(&id).copied());
                    }
                    client.batch_execute("COMMIT").await.unwrap();
                }
            }
        }
    };
    let [first, second] = others;
    tokio::join!(own, first, second);
}

/// Clients of different nodes take turns, so nobody ever changes a row beside somebody else. The copy on the node of the next one
/// can still be behind, but nobody may notice that: no transaction fails, and none sees what was there before.
#[tokio::test(flavor = "multi_thread")]
async fn clients_of_different_nodes_can_take_turns() {
    let servers = Servers::start_with_copies(3, 3).await;
    let clients = [servers.connect(0).await, servers.connect(1).await];
    let sql = "CREATE TABLE stock (id int PRIMARY KEY, n int NOT NULL CHECK (n >= 0));
        INSERT INTO stock SELECT i, 0 FROM generate_series(0, 5) i";
    clients[0].batch_execute(sql).await.unwrap();
    servers.delay_all();
    let mut expected = [0; 6];
    for i in 0..252 {
        let id = i / 2 % 6;
        let client = &clients[i % 2];
        let number = async |sql: String| {
            let row = client.query_one(&sql, &[]).await;
            row.map(|row| row.get::<_, i32>(0))
        };
        let read = format!("SELECT n FROM stock WHERE id = {id}");
        let add = async |n: i32| {
            let sql = format!("UPDATE stock SET n = n + {n} WHERE id = {id}");
            assert_eq!(client.execute(&sql, &[]).await.unwrap(), 1);
        };
        let kind = i / 12 % 7;
        let begin = match kind {
            4 => "BEGIN ISOLATION LEVEL REPEATABLE READ",
            5 => "BEGIN ISOLATION LEVEL SERIALIZABLE",
            _ => "BEGIN",
        };
        client.batch_execute(begin).await.unwrap();
        match kind {
            0 => {
                let n = number(format!("{read} FOR UPDATE")).await;
                assert_eq!(n.unwrap(), expected[id]);
                add(1).await;
            }
            1 => {
                add(1).await;
                assert_eq!(number(read).await.unwrap(), expected[id] + 1);
            }
            // With the old value, this could be too much.
            2 => {
                add(1).await;
                add(-expected[id] - 1).await;
                add(expected[id] + 1).await;
            }
            6 => {
                let one = format!("UPDATE stock SET n = n + 1 WHERE id = {id}");
                // Like Postgres, it changes the row once.
                let twice = format!("WITH a AS ({one}) {one}");
                client.batch_execute(&twice).await.unwrap();
                assert_eq!(number(read).await.unwrap(), expected[id] + 1);
            }
            3 => {
                add(1).await;
                client.batch_execute("SAVEPOINT s").await.unwrap();
                add(1).await;
                client.batch_execute("ROLLBACK TO s").await.unwrap();
                assert_eq!(number(read).await.unwrap(), expected[id] + 1);
            }
            _ => {
                add(1).await;
                assert_eq!(number(read).await.unwrap(), expected[id] + 1);
            }
        }
        let result = client.batch_execute("COMMIT").await;
        result.unwrap_or_else(|e| panic!("round {i}: {e:?}"));
        expected[id] += 1;
    }
}

/// The copy on the node of a client may not know yet that a client of another node has made or deleted a row.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_another_node_has_made_or_deleted_is_noticed() {
    let servers = Servers::start_with_copies(3, 3).await;
    let clients = [servers.connect(0).await, servers.connect(1).await];
    let sql = "CREATE TABLE stock (id int PRIMARY KEY, n int NOT NULL)";
    clients[0].batch_execute(sql).await.unwrap();
    for i in 0..60 {
        let (one, two) = (&clients[i % 2], &clients[(i + 1) % 2]);
        let update = format!("UPDATE stock SET n = n + 1 WHERE id = {i}");
        let read = format!("SELECT n FROM stock WHERE id = {i}");
        let sql = format!("INSERT INTO stock VALUES ({i}, 0)");
        one.batch_execute(&sql).await.unwrap();
        two.batch_execute("BEGIN").await.unwrap();
        assert_eq!(two.execute(&update, &[]).await.unwrap(), 1);
        two.batch_execute("COMMIT").await.unwrap();
        assert_eq!(text(one, &read).await.unwrap(), "1");

        let sql = format!("DELETE FROM stock WHERE id = {i}");
        one.batch_execute(&sql).await.unwrap();
        // It may hear of the row, but only once, and not in a transaction that is committed.
        let mut tries = 0;
        loop {
            two.batch_execute("BEGIN").await.unwrap();
            let count = two.execute(&update, &[]).await.unwrap();
            let rest = match i % 4 < 2 {
                true => format!("{read}; COMMIT"),
                false => "COMMIT".into(),
            };
            let result = two.batch_execute(&rest).await;
            if count == 0 {
                result.unwrap();
                break;
            }
            let error = result.unwrap_err();
            assert_eq!(error.code(), Some(&SqlState::T_R_SERIALIZATION_FAILURE));
            two.batch_execute("ROLLBACK").await.unwrap();
            tries += 1;
            assert_eq!(tries, 1, "the copy was asked again");
        }
    }
}

/// A row whose `UNIQUE` value somebody else has just given to another row must not take it away from that one.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_of_a_row_that_was_behind_leaves_unique_values_alone() {
    let servers = Servers::start_with_copies(3, 3).await;
    let clients = [servers.connect(0).await, servers.connect(1).await];
    let sql = "CREATE TABLE names (id int PRIMARY KEY, name int UNIQUE, n int NOT NULL);
        INSERT INTO names SELECT i, NULL, 0 FROM generate_series(1, 400) i";
    clients[0].batch_execute(sql).await.unwrap();
    servers.delay_all();
    // Until the copies are trusted after the start.
    sleep(Duration::from_secs(1)).await;
    for i in 0..60 {
        let (first, second) = (2 * i + 1, 2 * i + 2);
        let (one, two) = (&clients[i % 2], &clients[(i + 1) % 2]);
        let before = if i % 4 < 2 { i } else { 1_000 + i };
        let sql = format!("UPDATE names SET name = {before} WHERE id = {first}");
        one.batch_execute(&sql).await.unwrap();
        // So that the other copies have this.
        sleep(Duration::from_millis(20)).await;
        let sql = format!(
            "BEGIN; UPDATE names SET name = NULL WHERE id = {first};
            UPDATE names SET name = {i} WHERE id = {second}; COMMIT"
        );
        one.batch_execute(&sql).await.unwrap();
        two.batch_execute("BEGIN").await.unwrap();
        let sql = format!("UPDATE names SET n = n + 1 WHERE id = {first}");
        two.batch_execute(&sql).await.unwrap();
        if i % 4 >= 2 {
            // The value is free by now.
            let sql = format!("INSERT INTO names VALUES (2000 + {i}, 1000 + {i}, 0)");
            two.batch_execute(&sql).await.unwrap();
        }
        let sql = format!("SELECT name, n FROM names WHERE id = {first}");
        assert_eq!(text(two, &sql).await.unwrap(), "null|1");
        two.batch_execute("COMMIT").await.unwrap();
        let sql = format!("INSERT INTO names VALUES (1000 + {i}, {i}, 0)");
        let error = one.batch_execute(&sql).await.unwrap_err();
        assert_eq!(error.code(), Some(&SqlState::UNIQUE_VIOLATION), "{i}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deferred_check_sees_where_a_row_that_was_behind_refers_to() {
    let servers = Servers::start_with_copies(3, 3).await;
    let clients = [servers.connect(0).await, servers.connect(1).await];
    let sql = "CREATE TABLE parents (id int PRIMARY KEY);
        CREATE TABLE children (id int PRIMARY KEY, n int NOT NULL,
            parent int REFERENCES parents DEFERRABLE INITIALLY DEFERRED);
        INSERT INTO parents SELECT i FROM generate_series(0, 100) i;
        INSERT INTO children SELECT i, 0, i FROM generate_series(1, 100) i";
    clients[0].batch_execute(sql).await.unwrap();
    servers.delay_all();
    // Until the copies are trusted after the start.
    sleep(Duration::from_secs(1)).await;
    for i in 1..=20 {
        let (one, two) = (&clients[i % 2], &clients[(i + 1) % 2]);
        two.batch_execute(&format!("BEGIN; DELETE FROM parents WHERE id = {i}"))
            .await
            .unwrap();
        let sql = format!("UPDATE children SET parent = 0 WHERE id = {i}");
        one.batch_execute(&sql).await.unwrap();
        let sql = format!("UPDATE children SET n = n + 1 WHERE id = {i}");
        two.batch_execute(&sql).await.unwrap();
        two.batch_execute("COMMIT").await.unwrap();
    }
}
