//! Several real servers that keep one database together. They are killed, and the connections
//! between them are cut or stall, while clients move money around.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream as StdStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use poneglyph::{AccountId, Backup, Cluster, ShardId, TransferId, Uuid};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Error, NoTls, SimpleQueryMessage};

const SHARDS: u16 = 6;
/// The cluster notices a stalled connection after five seconds.
const PATIENCE: Duration = Duration::from_secs(30);

/// What a proxy does with the connection between two nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wire {
    Works,
    /// Connections break, and new ones too.
    Cut,
    /// Nothing arrives, but the connection stays open. What was on its way may arrive later.
    Stalled,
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
    while let Ok(n @ 1..) = from.read(&mut bytes).await {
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
            while let Err(e) = text(&client, "SELECT count(*) FROM accounts").await {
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

    /// The cluster as an operator sees it, who doesn't go through the proxies. Nodes that are down
    /// have an address where nobody listens.
    fn operator(&self) -> Cluster {
        let mut file = fs::read_to_string(self.cluster_file(0)).unwrap();
        for (number, node) in (1..).zip(&self.nodes) {
            let address = *node.lock().unwrap().peers.lock().unwrap();
            let address = address.map_or(format!("127.0.0.1:{number}"), |a| a.to_string());
            let start = file.find(&format!("node {number} ")).unwrap();
            let end = start + file[start..].find('\n').unwrap();
            let shards = file[start..end].split(' ').nth(3).unwrap_or_default();
            let line = format!("node {number} {address} {shards}");
            file.replace_range(start..end, &line);
        }
        Cluster::parse(&file).unwrap()
    }

    async fn move_shard(&self, shard: u16, to: usize) -> Result<(), poneglyph::Error> {
        let cluster = self.operator();
        let moved = move || cluster.move_shard(ShardId(shard), to as u16 + 1);
        let moved = timeout(PATIENCE, tokio::task::spawn_blocking(moved)).await;
        moved.expect("the shard doesn't arrive").unwrap()
    }

    async fn connect(&self, node: usize) -> Client {
        connect(self.ready(node).await).await.unwrap()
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

fn account(shard: u16) -> Uuid {
    AccountId::now_v7().on_shard(ShardId(shard)).into()
}

async fn open_accounts(client: &Client, ids: &[Uuid]) {
    for id in ids {
        let sql = "INSERT INTO accounts (id, ledger, balance_limit) VALUES ($1, 1, 'none')";
        client.execute(sql, &[id]).await.unwrap();
    }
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
    let rows = payment
        .iter()
        .map(|(id, from, to, amount)| format!("('{id}', '{from}', '{to}', {amount})"));
    let rows = rows.collect::<Vec<_>>().join(", ");
    let columns = "id, debit_account, credit_account, amount";
    format!("INSERT INTO transfers ({columns}) VALUES {rows} ON CONFLICT DO NOTHING")
}

/// Makes payments through any node until the time is over. Each one is sent again until a node has
/// confirmed it.
async fn pay(servers: Arc<Servers>, accounts: Vec<Uuid>, seed: u64, end: Instant) -> Vec<Payment> {
    let mut random = Random(seed);
    let mut done = Vec::new();
    let mut client = None;
    while Instant::now() < end {
        let first = random.below(accounts.len());
        let path = [0, 1, 2].map(|i| accounts[(first + i * (1 + seed as usize % 2)) % 6]);
        let transfers = path.windows(2).map(|pair| {
            let id = Uuid::from(TransferId::now_v7());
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
                Err(e) => {
                    assert!(is_outage(&e), "{e:?}");
                    client = None;
                }
            }
        }
        // Nobody knows whether this happened if it fails, but it must not happen in part.
        let (from, to) = (random.below(6), random.below(6));
        if let (Some(connection), true) = (&client, from != to) {
            let sql = format!(
                "UPDATE purses SET n = n + CASE id WHEN {to} THEN 1 ELSE -1 END
                 WHERE id IN ({from}, {to})"
            );
            match connection.execute(&sql, &[]).await {
                Ok(count) => assert_eq!(count, 2),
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

/// Whatever happens, no query sees a payment that is only partly there. Returns how many got an
/// answer.
async fn audit(servers: Arc<Servers>, end: Instant) -> usize {
    let mut random = Random(99);
    let (mut answers, mut last) = (0, 0);
    while Instant::now() < end {
        let Some(client) = connect_anywhere(&servers, &mut random).await else {
            continue;
        };
        let balance = text(&client, "SELECT sum(balance) FROM accounts").await;
        let past = text(&client, "SELECT sum(balance) FROM accounts_at(now())").await;
        let count = text(&client, "SELECT count(*) FROM transfers").await;
        let purses = text(&client, "SELECT sum(n) FROM purses").await;
        // Two tables, read on all nodes at the same time.
        let sql = "SELECT count(*) FROM accounts a
                   JOIN transfers t ON t.debit_account = a.id
                   GROUP BY a.id, a.debits_posted HAVING sum(t.amount) <> a.debits_posted";
        let wrong = text(&client, sql).await;
        for result in [&balance, &past, &wrong, &count, &purses] {
            if let Err(e) = result {
                assert!(is_outage(e), "{e:?}");
            }
        }
        if let Ok(purses) = purses {
            assert_eq!(purses, "600");
        }
        if let Ok(wrong) = wrong {
            assert_eq!(wrong, "");
        }
        for balance in [balance, past].into_iter().flatten() {
            assert_eq!(balance, "0");
            answers += 1;
        }
        if let Ok(count) = count {
            let count: u64 = count.parse().unwrap();
            assert!(count.is_multiple_of(2) && count >= last, "{last}, {count}");
            last = count;
        }
    }
    answers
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
async fn back_up(servers: Arc<Servers>, end: Instant) -> usize {
    let mut random = Random(5);
    let folder = servers.dir.path().join("backup");
    let mut backups = 0;
    while Instant::now() < end {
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
        let restored = tokio::task::spawn_blocking({
            let (folder, path) = (folder.clone(), path.clone());
            // This also checks that debits equal credits.
            move || Backup::open(folder).unwrap().restore(path)
        });
        restored.await.unwrap().unwrap();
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
        let purses = text(&client, "SELECT sum(n), count(*) FROM purses").await;
        assert_eq!(purses.unwrap(), "600|6");
        drop(process);
        backups += 1;
    }
    backups
}

#[tokio::test(flavor = "multi_thread")]
async fn killed_nodes_and_broken_connections_lose_no_money() {
    make_trouble(1, false).await;
}

/// Also moves shards from node to node all the time.
#[tokio::test(flavor = "multi_thread")]
async fn moving_shards_lose_no_money() {
    make_trouble(1, true).await;
}

/// Every shard is on every node, and the lead goes from one to another all the time.
#[tokio::test(flavor = "multi_thread")]
async fn killed_nodes_and_broken_connections_lose_no_money_with_copies() {
    make_trouble(3, false).await;
}

async fn make_trouble(copies: u16, with_moves: bool) {
    let servers = Arc::new(Servers::start_with_copies(3, copies).await);
    let accounts: Vec<_> = (0..6).map(|n| account(n % SHARDS)).collect();
    let client = servers.connect(0).await;
    open_accounts(&client, &accounts).await;
    let sql = "CREATE TABLE purses (id int PRIMARY KEY, n int);
               INSERT INTO purses VALUES (0, 100), (1, 100), (2, 100), (3, 100), (4, 100), (5, 100)";
    client.batch_execute(sql).await.unwrap();

    let scale = std::env::var("PONEGLYPH_TEST_SCALE").map_or(1, |s| s.parse().unwrap());
    let end = Instant::now() + Duration::from_secs(25) * scale;
    let workers: Vec<_> = (0..6)
        .map(|n| tokio::spawn(pay(servers.clone(), accounts.clone(), n, end)))
        .collect();
    let auditor = tokio::spawn(audit(servers.clone(), end));

    let backups = tokio::spawn(back_up(servers.clone(), end));

    let mover = tokio::spawn({
        let servers = servers.clone();
        async move {
            let mut random = Random(7);
            let mut moved = 0;
            while with_moves && Instant::now() < end {
                let (shard, to) = (random.below(SHARDS.into()) as u16, random.below(3));
                match servers.move_shard(shard, to).await {
                    Ok(()) => moved += 1,
                    Err(e) => println!("{e}"),
                }
                sleep(Duration::from_millis(random.below(400) as u64)).await;
            }
            moved
        }
    });

    let mut random = Random(Uuid::now_v7().as_u128() as u64);
    let mut trouble = 0;
    while Instant::now() < end {
        let node = random.below(3);
        let other = (node + 1 + random.below(2)) % 3;
        let pause = Duration::from_millis(random.below(1_000) as u64);
        servers.check_running();
        match trouble % 4 {
            0 => {
                servers.kill(node);
                sleep(pause).await;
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
    let audits = auditor.await.unwrap();
    let moved = mover.await.unwrap();
    let backups = backups.await.unwrap();
    assert!(!with_moves || moved > 10, "only {moved} moves worked");
    println!(
        "{} payments, {audits} audits, {backups} backups, {moved} moves, {trouble} times trouble",
        payments.len()
    );
    assert!(payments.len() > 50 && audits > 10 && backups > 1);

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
        .map(|(id, balance)| format!("{id}|{balance}|0"))
        .collect();
    balances.sort();
    for node in 0..3 {
        // Transactions that nobody finished are given up soon, now that everything works.
        let start = Instant::now();
        loop {
            let client = servers.connect(node).await;
            let sql = "SELECT id, balance, debits_pending + credits_pending FROM accounts";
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
        let sql = "SELECT id, debit_account, credit_account, amount FROM transfers";
        let rows = text(&client, sql).await.unwrap();
        let mut rows: Vec<_> = rows.split(' ').collect();
        rows.sort();
        assert!(rows == transfers, "node {} has other transfers", node + 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_is_away_only_stops_its_own_shards() {
    let servers = Servers::start(2).await;
    let (one, two) = (servers.connect(0).await, servers.connect(1).await);
    // Shards 0 to 2 are on the first node.
    let [a, b, far] = [account(0), account(2), account(5)];
    open_accounts(&two, &[a, b, far]).await;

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
    let sql = "SELECT note FROM notes ORDER BY id";
    assert_eq!(text(&two, sql).await.unwrap(), "one two three");

    // A connection that stays open but brings nothing is given up.
    servers.set(0, 1, Wire::Stalled);
    let sum = "SELECT sum(balance) FROM accounts";
    let answer = timeout(PATIENCE / 2, text(&one, sum)).await;
    assert!(is_outage(&answer.unwrap().unwrap_err()));
    servers.set(0, 1, Wire::Works);
    let start = Instant::now();
    while text(&one, sum).await.is_err() || text(&two, sum).await.is_err() {
        assert!(start.elapsed() < PATIENCE);
        sleep(Duration::from_millis(50)).await;
    }

    servers.kill(1);
    let near = |id: Uuid| insert(&vec![(id, a, b, 5)]);
    let on = account; // The rule for ids is the same.
    let start = Instant::now();
    let error = loop {
        // This may be sent before the node notices, and then nobody knows what became of it.
        let e = text(&one, &insert(&vec![(on(0), a, far, 100)])).await;
        let e = e.unwrap_err();
        assert!(is_outage(&e), "{e:?}");
        if e.code() == Some(&SqlState::CANNOT_CONNECT_NOW) {
            break message(&e);
        }
        assert!(start.elapsed() < PATIENCE);
    };
    assert!(error.contains("shard 5"), "{error}");
    // The shard of this one's id is away too. It was never sent, and the answer says so.
    let e = text(&one, &near(on(5))).await.unwrap_err();
    assert_eq!(e.code(), Some(&SqlState::CANNOT_CONNECT_NOW), "{e:?}");
    text(&one, &near(on(1))).await.unwrap();
    let sql = format!("SELECT balance FROM accounts WHERE id = '{b}'");
    assert_eq!(text(&one, &sql).await.unwrap(), "5");
    let error = text(&one, "SELECT sum(balance) FROM accounts").await;
    let error = message(&error.unwrap_err());
    assert!(error.contains("node 2 can't be reached"), "{error}");

    servers.launch(1, &[]);
    let two = servers.connect(1).await;
    let sql = "SELECT sum(balance), sum(CASE WHEN balance > 0 THEN balance END) FROM accounts";
    let start = Instant::now();
    while text(&two, sql).await.ok().as_deref() != Some("0|5") {
        let balances = "SELECT id, balance FROM accounts";
        assert!(
            start.elapsed() < PATIENCE,
            "{:?}",
            text(&two, balances).await
        );
        sleep(Duration::from_millis(50)).await;
    }
    text(&two, &insert(&vec![(on(5), a, far, 1)]))
        .await
        .unwrap();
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
    let error = text(&client, "SELECT sum(balance) FROM accounts").await;
    assert!(is_outage(&error.unwrap_err()));
    let log = fs::read_to_string(servers.log(0)).unwrap();
    assert!(log.contains("can't connect to node 2"), "{log}");

    // With the right key it works again.
    servers.kill(0);
    fs::write(servers.cluster_file(0), file).unwrap();
    servers.launch(0, &[]);
    let client = servers.connect(0).await;
    let start = Instant::now();
    while text(&client, "SELECT sum(balance) FROM accounts")
        .await
        .is_err()
    {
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

    // It would count other votes than before.
    let file = fs::read_to_string(servers.cluster_file(0)).unwrap();
    let addresses = ["a:1", "b:1", "c:1"].map(String::from);
    let copies = Cluster::generate_with_copies(&addresses, SHARDS, 3).unwrap();
    let id = |file: &str| {
        file.lines()
            .find(|l| l.starts_with("database"))
            .map(String::from)
    };
    let copies = copies.replace(&id(&copies).unwrap(), &id(&file).unwrap());
    fs::write(servers.cluster_file(0), copies).unwrap();
    fails(servers.command(0), "another number of copies");
    fs::write(servers.cluster_file(0), file).unwrap();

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
    let accounts = [account(0), account(5)];
    let one = servers.connect(0).await;
    open_accounts(&one, &accounts).await;
    let pay = |on| insert(&vec![(account(on), accounts[0], accounts[1], 1)]);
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
            let sql = format!("SELECT balance FROM accounts WHERE id = '{}'", accounts[0]);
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
    let sum = "SELECT sum(balance), max(balance) FROM accounts";
    let two = servers.connect(1).await;
    assert_eq!(text(&two, sum).await.unwrap(), "0|12");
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
    wait_for(&one, "SELECT count(*) FROM accounts").await;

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
    let row = |note: &str| format!("INSERT INTO notes VALUES ('{}', '{note}')", account(5));
    let e = text(&one, &row(&"x".repeat(1 << 20))).await.unwrap_err();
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
    let ids = [account(0), account(1), account(5)];
    open_accounts(&client, &ids).await;
    text(
        &client,
        "CREATE TABLE notes (id int PRIMARY KEY, note text)",
    )
    .await
    .unwrap();
    for n in 0..60_i64 {
        let payment = (0..500).map(|i| {
            let id = Uuid::from(TransferId::now_v7());
            (id, ids[i % 3], ids[(i + 1) % 3], n + 1)
        });
        text(&client, &insert(&payment.collect())).await.unwrap();
        let note = format!("INSERT INTO notes VALUES ({n}, 'note {n}')");
        text(&client, &note).await.unwrap();
    }
    // In the middle of the history.
    let sql = "SELECT posted_at FROM transfers ORDER BY posted_at LIMIT 1 OFFSET 15000";
    let time = text(&client, sql).await.unwrap();
    let past = "SELECT id, balance, debits_posted FROM accounts_at";
    let past = format!("{past}('{time}') ORDER BY id");
    let everything = [
        "SELECT id, balance, debits_posted FROM accounts ORDER BY id",
        "SELECT count(*), sum(amount), min(id), max(id), max(posted_at) FROM transfers",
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
    text(&client, &insert(&vec![(account(1), ids[0], ids[1], 1)]))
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
    let ids: Vec<_> = (0..SHARDS).map(account).collect();
    open_accounts(&client, &ids).await;
    let sql = "CREATE TABLE notes (id int PRIMARY KEY, note text)";
    text(&client, sql).await.unwrap();
    let mut random = Random(3);
    for n in 0..40_i64 {
        let payment = (0..5).map(|_| {
            let (from, more) = (random.below(6), 1 + random.below(5));
            let id = Uuid::from(TransferId::now_v7());
            (id, ids[from], ids[(from + more) % 6], n + 1)
        });
        let note = format!("INSERT INTO notes VALUES ({n}, 'note {n}')");
        let sql = format!("BEGIN; {}; {note}; COMMIT", insert(&payment.collect()));
        text(&client, &sql).await.unwrap();
    }
    let everything = [
        "SELECT id, balance, debits_posted, opened_at FROM accounts ORDER BY id",
        "SELECT id, debit_account, credit_account, amount, posted_at FROM transfers ORDER BY id",
        "SELECT * FROM notes ORDER BY id",
    ];
    let mut before = Vec::new();
    for sql in everything {
        before.push(text(&client, sql).await.unwrap());
    }
    let last = text(&client, "SELECT max(posted_at) FROM transfers").await;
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
        let payment = (Uuid::from(TransferId::now_v7()), ids[0], ids[5], 1);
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
/// confirmed, and the longest time that one took.
async fn add_rows(
    servers: Arc<Servers>,
    writer: usize,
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
                tokio::spawn(add_rows(servers.clone(), writer, is_over.clone()))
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

    // One of three is not enough, not even to read.
    servers.kill(1);
    let client = servers.connect(0).await;
    let start = Instant::now();
    let error = loop {
        let e = text(&client, count)
            .await
            .expect_err("others may know more");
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

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_copy_only_stops_itself() {
    let servers = Servers::start_with_copies(3, 3).await;
    let client = servers.connect(0).await;
    let sql = "CREATE TABLE notes (id int PRIMARY KEY, n int);
               INSERT INTO notes VALUES (1, 0), (2, 0), (3, 0), (4, 0), (5, 0), (6, 0), (7, 0)";
    client.batch_execute(sql).await.unwrap();
    for n in 1..5 {
        let sql = format!("UPDATE notes SET n = {n}");
        text(&client, &sql).await.unwrap();
    }
    servers.kill(1);
    let log = servers.data(1).join("shard-00000.log");
    let mut bytes = fs::read(&log).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    fs::write(&log, bytes).unwrap();
    servers.launch(1, &[]);
    let two = servers.connect(1).await;
    wait_for(&two, "UPDATE notes SET n = n + 1").await;
    let said = fs::read_to_string(servers.log(1)).unwrap();
    assert!(
        said.contains("the copy of shard 0 on this node stops"),
        "{said}"
    );
    servers.check_running();

    // It still has a copy of the other shards, and shard 0 has two left.
    for sql in ["UPDATE notes SET n = 9", "SELECT count(*) FROM notes"] {
        text(&two, sql).await.unwrap();
    }
    assert!(places(&servers).await[0].is_some_and(|node| node != 1));
    servers.kill(1);
    wait_for(&client, "UPDATE notes SET n = 10").await;
    let sql = "SELECT n FROM notes GROUP BY n";
    assert_eq!(text(&client, sql).await.unwrap(), "10");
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
