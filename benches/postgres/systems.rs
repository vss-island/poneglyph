//! Starts the two databases, and says how each one is told about accounts and transfers.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{self, BufRead, BufReader};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crate::client::Client;
use crate::workload::{Posting, Report, Uuid};

/// The tables are the same in both, as far as the application sees them.
const TABLES: &str = "
CREATE TABLE accounts (id uuid PRIMARY KEY, balance bigint NOT NULL);
CREATE TABLE transfers (
    id uuid PRIMARY KEY,
    debit_account uuid NOT NULL,
    credit_account uuid NOT NULL,
    amount bigint NOT NULL,
    posted_at timestamptz NOT NULL DEFAULT now()
);
";

/// Fails while not all shards can be reached.
const READY: &str = "
CREATE TABLE IF NOT EXISTS ready (id bigint PRIMARY KEY);
SELECT count(*) FROM ready;
";

/// Finds the transfers of one account by time, which are indexes in Postgres. The rows of an account
/// are on its own shard.
const PONEGLYPH: &str = "
CREATE TABLE entries (
    account uuid,
    posted_at timestamptz DEFAULT now(),
    transfer uuid,
    amount bigint NOT NULL,
    PRIMARY KEY (account, posted_at, transfer)
);
";

/// What a ledger needs from Postgres, with as little work as possible:
///
/// - One round trip for a transfer, because a function does everything.
/// - Rows are locked in the order of their ids, so nothing deadlocks.
/// - Free space in the pages of `accounts` lets Postgres change a balance without the index.
const POSTGRES: &str = "
ALTER TABLE accounts SET (fillfactor = 50);
CREATE INDEX ON transfers (debit_account, posted_at);
CREATE INDEX ON transfers (credit_account, posted_at);

CREATE FUNCTION post(transfer uuid, debit uuid, credit uuid, amount bigint) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    IF debit < credit THEN
        UPDATE accounts SET balance = balance - amount WHERE id = debit;
        UPDATE accounts SET balance = balance + amount WHERE id = credit;
    ELSE
        UPDATE accounts SET balance = balance + amount WHERE id = credit;
        UPDATE accounts SET balance = balance - amount WHERE id = debit;
    END IF;
    INSERT INTO transfers VALUES (transfer, debit, credit, amount);
END $$;

-- The same for many transfers at once. It changes each account only once.
CREATE FUNCTION post_many(ids uuid[], debits_of uuid[], credits_of uuid[], amounts bigint[])
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    PERFORM FROM accounts WHERE id = ANY (debits_of || credits_of) ORDER BY id FOR UPDATE;
    WITH sides AS (
        SELECT unnest(debits_of) AS id, -unnest(amounts) AS amount
        UNION ALL SELECT unnest(credits_of), unnest(amounts)
    ), sums AS (
        SELECT id, sum(amount)::bigint AS amount FROM sides GROUP BY id
    )
    UPDATE accounts a SET balance = a.balance + s.amount FROM sums s WHERE a.id = s.id;
    INSERT INTO transfers SELECT * FROM unnest(ids, debits_of, credits_of, amounts);
END $$;
";

/// Changes a new Postgres would get on a machine like this. Everything about safety is as it comes:
/// `fsync`, `synchronous_commit` and `full_page_writes` are on.
fn settings(memory: u64) -> Vec<String> {
    let mib = |bytes: u64| format!("{}MB", bytes >> 20);
    vec![
        format!("shared_buffers={}", mib(memory / 4)),
        format!("effective_cache_size={}", mib(memory / 4 * 3)),
        "max_wal_size=16GB".into(),
        "wal_buffers=64MB".into(),
        "max_connections=1000".into(),
        "random_page_cost=1.1".into(),
    ]
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Poneglyph,
    Postgres,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Poneglyph => "Poneglyph",
            Self::Postgres => "Postgres",
        }
    }

    /// A connection for [`Request`]s with this many transfers.
    pub fn connect(self, address: SocketAddr, batch: usize) -> io::Result<Client> {
        let mut client = Client::connect(address)?;
        if self == Self::Postgres {
            let function = if batch == 1 { "post" } else { "post_many" };
            client.prepare(&format!("SELECT {function}($1, $2, $3, $4)"))?;
        }
        Ok(client)
    }

    /// Posts all of these in one transaction.
    pub fn request(self, postings: &[Posting]) -> Request {
        match (self, postings) {
            (Self::Poneglyph, _) => Request::Script(script(postings)),
            (Self::Postgres, [p]) => Request::Prepared([
                p.id.to_vec(),
                p.debit.to_vec(),
                p.credit.to_vec(),
                p.amount.to_be_bytes().to_vec(),
            ]),
            (Self::Postgres, _) => {
                const UUID: i32 = 2950;
                const INT8: i32 = 20;
                let amounts = postings.iter().map(|p| p.amount.to_be_bytes().to_vec());
                Request::Prepared([
                    array(UUID, postings.iter().map(|p| p.id.to_vec())),
                    array(UUID, postings.iter().map(|p| p.debit.to_vec())),
                    array(UUID, postings.iter().map(|p| p.credit.to_vec())),
                    array(INT8, amounts),
                ])
            }
        }
    }

    pub fn open_accounts(self, client: &mut Client, ids: &[Uuid]) -> io::Result<()> {
        for ids in ids.chunks(1000) {
            let rows = list(ids.iter().map(|id| format!("('{}', 0)", text(id))));
            client.query(&format!("INSERT INTO accounts VALUES {rows}"))?;
        }
        if self == Self::Postgres {
            client.query("VACUUM ANALYZE accounts")?;
            client.query("CHECKPOINT")?;
        }
        Ok(())
    }
}

/// One transaction, made before the clock starts.
pub enum Request {
    /// The parameters of the prepared statement.
    Prepared([Vec<u8>; 4]),
    Script(String),
}

impl Request {
    /// Sends it until it goes through. Returns how often it had to be sent again, because another
    /// client had changed the same rows.
    pub fn send(&self, client: &mut Client) -> io::Result<u64> {
        let mut again = 0;
        loop {
            let reply = match self {
                Self::Prepared(params) => client.execute(params.iter().map(Vec::as_slice))?,
                Self::Script(sql) => client.run(sql)?,
            };
            match reply.error {
                None => return Ok(again),
                Some(e) if e.starts_with("40001") => again += 1,
                Some(e) => return Err(io::Error::other(e)),
            }
        }
    }
}

/// The statements for Poneglyph. It has no functions, so this is how to do it in one round trip.
fn script(postings: &[Posting]) -> String {
    let mut changes = BTreeMap::new();
    for p in postings {
        *changes.entry(p.debit).or_insert(0) -= p.amount;
        *changes.entry(p.credit).or_insert(0) += p.amount;
    }
    let changes = changes.iter().map(|(id, change)| (text(id), change));
    let (ids, cases): (Vec<_>, Vec<_>) = changes
        .map(|(id, change)| (format!("'{id}'"), format!("WHEN '{id}' THEN {change}")))
        .unzip();
    let transfers = list(postings.iter().map(|p| {
        let [id, debit, credit] = [p.id, p.debit, p.credit].map(|id| text(&id));
        format!("('{id}', '{debit}', '{credit}', {})", p.amount)
    }));
    let entries = list(postings.iter().map(|p| {
        let [id, debit, credit] = [p.id, p.debit, p.credit].map(|id| text(&id));
        let amount = p.amount;
        format!("('{debit}', '{id}', -{amount}), ('{credit}', '{id}', {amount})")
    }));
    format!(
        "UPDATE accounts SET balance = balance + CASE id {} END WHERE id IN ({});
         INSERT INTO transfers (id, debit_account, credit_account, amount) VALUES {transfers};
         INSERT INTO entries (account, transfer, amount) VALUES {entries}",
        cases.join(" "),
        ids.join(", ")
    )
}

fn list(items: impl Iterator<Item = String>) -> String {
    items.collect::<Vec<_>>().join(", ")
}

impl Report {
    pub fn sql(self) -> &'static str {
        match self {
            Self::Balances => "SELECT sum(balance) FROM accounts",
            Self::Transfers(_) => "SELECT count(*), sum(amount) FROM transfers",
        }
    }
}

/// The number of transfers, and the sum of all balances.
pub fn totals(client: &mut Client) -> io::Result<(u64, String)> {
    let count = client.query("SELECT count(*) FROM transfers")?;
    let sum = client.query(Report::Balances.sql())?;
    Ok((
        count
            .unwrap_or_default()
            .parse()
            .map_err(io::Error::other)?,
        sum.unwrap_or_default(),
    ))
}

/// An array in Postgres's binary format.
fn array(element: i32, items: impl ExactSizeIterator<Item = Vec<u8>>) -> Vec<u8> {
    let mut bytes = Vec::new();
    for n in [1, 0, element, items.len() as i32, 1] {
        bytes.extend(n.to_be_bytes());
    }
    for item in items {
        bytes.extend((item.len() as i32).to_be_bytes());
        bytes.extend(item);
    }
    bytes
}

fn text(id: &Uuid) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

/// How large the database is. Only Poneglyph has a choice here.
pub struct Size {
    pub shards: u16,
    pub nodes: u16,
    pub copies: u16,
}

/// A running server with empty tables. Dropping it stops the server and removes its files.
pub struct Server {
    pub kind: Kind,
    /// Of each node.
    pub addresses: Vec<SocketAddr>,
    processes: Vec<Child>,
    dir: PathBuf,
}

impl Server {
    pub fn start(kind: Kind, dir: &Path, size: &Size, postgres: &Path) -> io::Result<Self> {
        let dir = dir.join(kind.name().to_lowercase());
        let _ = fs::remove_dir_all(&dir);
        let (processes, addresses) = match kind {
            Kind::Poneglyph if size.nodes > 1 => start_cluster(&dir, size)?,
            Kind::Poneglyph => {
                let shards = ["--shards", &size.shards.to_string()];
                let (process, address) = start_poneglyph(&dir, &shards)?;
                (vec![process], vec![address])
            }
            Kind::Postgres => {
                let (process, address) = start_postgres(&dir, postgres)?;
                (vec![process], vec![address])
            }
        };
        let server = Self {
            kind,
            addresses,
            processes,
            dir,
        };
        let started = Instant::now();
        let mut client = loop {
            // The nodes of a cluster answer before they have found each other.
            let ready = Client::connect(server.addresses[0]).and_then(|mut client| {
                client.query(READY)?;
                Ok(client)
            });
            match ready {
                Ok(client) => break client,
                Err(e) if started.elapsed() > Duration::from_secs(30) => return Err(e),
                Err(_) => std::thread::sleep(Duration::from_millis(50)),
            }
        };
        client.query(TABLES)?;
        client.query(match kind {
            Kind::Poneglyph => PONEGLYPH,
            Kind::Postgres => POSTGRES,
        })?;
        Ok(server)
    }

    /// Connects a client. They are spread over the nodes.
    pub fn connect(&self, client: usize, batch: usize) -> io::Result<Client> {
        let address = self.addresses[client % self.addresses.len()];
        self.kind.connect(address, batch)
    }

    /// The CPU time that each process of the server has used, in seconds.
    pub fn cpu_times(&self) -> HashMap<u32, f64> {
        let own: Vec<_> = self.processes.iter().map(Child::id).collect();
        let mut times = HashMap::new();
        for process in fs::read_dir("/proc").into_iter().flatten().flatten() {
            let Ok(stat) = fs::read_to_string(process.path().join("stat")) else {
                continue;
            };
            // The name in parentheses can have spaces.
            let id = stat.split(' ').next().and_then(|id| id.parse().ok());
            let (Some(id), Some((_, rest))) = (id, stat.rsplit_once(") ")) else {
                continue;
            };
            let numbers: Vec<u32> = rest.split(' ').map(|f| f.parse().unwrap_or(0)).collect();
            // Postgres has one process for each connection.
            if own.contains(&id) || numbers.get(1).is_some_and(|parent| own.contains(parent)) {
                times.insert(id, f64::from(numbers[11] + numbers[12]) / 100.0);
            }
        }
        times
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // Postgres shuts down at once on SIGQUIT, and takes its other processes with it.
        for process in &mut self.processes {
            let id = process.id().to_string();
            let _ = Command::new("kill").args(["-QUIT", &id]).status();
            let _ = process.wait();
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn poneglyph() -> Command {
    let program = std::env::var_os("PONEGLYPH_BENCH_PROGRAM");
    Command::new(program.unwrap_or_else(|| env!("CARGO_BIN_EXE_poneglyph").into()))
}

fn start_cluster(dir: &Path, size: &Size) -> io::Result<(Vec<Child>, Vec<SocketAddr>)> {
    fs::create_dir_all(dir)?;
    let listeners = (0..size.nodes).map(|_| TcpListener::bind("127.0.0.1:0"));
    let listeners = listeners.collect::<io::Result<Vec<_>>>()?;
    let addresses = listeners.iter().map(|l| Ok(l.local_addr()?.to_string()));
    let addresses = addresses.collect::<io::Result<Vec<_>>>()?;
    drop(listeners); // Nobody else gets these ports so soon.
    let file = dir.join("cluster.txt").display().to_string();
    let made = poneglyph()
        .args(["--new-cluster", &file, "--nodes", &addresses.join(",")])
        .args(["--shards", &size.shards.to_string()])
        .args(["--copies", &size.copies.to_string()])
        .stdout(Stdio::null())
        .status()?;
    if !made.success() {
        return Err(io::Error::other("poneglyph didn't make a cluster file"));
    }
    let nodes = (1..=size.nodes).map(|node| {
        let node = node.to_string();
        let options = ["--cluster", &file, "--node", &node, "--create"];
        launch_poneglyph(&dir.join(&node), &options)
    });
    // None of them is ready before it has found others.
    let mut nodes = nodes.collect::<io::Result<Vec<_>>>()?;
    let addresses = nodes.iter_mut().map(wait_for_address);
    let addresses = addresses.collect::<io::Result<_>>()?;
    Ok((nodes, addresses))
}

fn start_poneglyph(dir: &Path, options: &[&str]) -> io::Result<(Child, SocketAddr)> {
    let mut process = launch_poneglyph(dir, options)?;
    let address = wait_for_address(&mut process)?;
    Ok((process, address))
}

fn launch_poneglyph(dir: &Path, options: &[&str]) -> io::Result<Child> {
    poneglyph()
        .args(["--listen", "127.0.0.1:0"])
        .args(options)
        .arg(dir)
        .stdout(Stdio::piped())
        .spawn()
}

fn wait_for_address(process: &mut Child) -> io::Result<SocketAddr> {
    for line in BufReader::new(process.stdout.take().expect("it is a pipe")).lines() {
        if let Some(address) = line?.strip_prefix("ready on ") {
            return address.parse().map_err(io::Error::other);
        }
    }
    Err(io::Error::other("poneglyph didn't start"))
}

/// A command that doesn't run as root, because Postgres refuses to.
fn as_postgres(program: PathBuf) -> Command {
    let is_root = fs::metadata("/proc/self").is_ok_and(|m| {
        use std::os::unix::fs::MetadataExt;
        m.uid() == 0
    });
    if !is_root {
        return Command::new(program);
    }
    let mut command = Command::new("setpriv");
    command.args(["--reuid=postgres", "--regid=postgres", "--clear-groups"]);
    command.arg(program);
    command
}

fn start_postgres(dir: &Path, programs: &Path) -> io::Result<(Child, SocketAddr)> {
    fs::create_dir_all(dir)?;
    // Only changes something if this is root.
    let _ = Command::new("chown")
        .arg("postgres")
        .arg(dir)
        .stderr(Stdio::null())
        .status();
    let init = as_postgres(programs.join("initdb"))
        .args([
            "-U",
            "postgres",
            "-A",
            "trust",
            "-E",
            "UTF8",
            "--locale=C.UTF-8",
            "-D",
        ])
        .arg(dir)
        .stdout(Stdio::null())
        .status()?;
    if !init.success() {
        return Err(io::Error::other("initdb failed"));
    }
    let memory = fs::read_to_string("/proc/meminfo")?;
    let memory = memory
        .split_whitespace()
        .nth(1)
        .and_then(|kib| kib.parse::<u64>().ok());
    // Finds a free port. Somebody else could take it before Postgres does, but that is unlikely.
    let address = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let mut command = as_postgres(programs.join("postgres"));
    command
        .arg("-D")
        .arg(dir)
        .args(["-p", &address.port().to_string(), "-k", ""]);
    for setting in settings(memory.unwrap_or(4 << 20) << 10) {
        command.args(["-c", &setting]);
    }
    let process = command
        .stderr(fs::File::create(dir.with_extension("log"))?)
        .spawn()?;
    Ok((process, address))
}
