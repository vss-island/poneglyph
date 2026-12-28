//! Starts the two databases, and says how each one is told about accounts and transfers.

use std::collections::HashMap;
use std::fs;
use std::io::{self, BufRead, BufReader};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crate::client::Client;
use crate::workload::{Posting, Report, Uuid};

/// What a ledger needs from Postgres, with as little work as possible:
///
/// - One round trip for a transfer, because a function does everything.
/// - Rows are locked in the order of their ids, so nothing deadlocks.
/// - The indexes find the transfers of one account by time, which Poneglyph can do too.
/// - Amounts are `bigint`, which is faster than `numeric`. Poneglyph's have 128 bits.
/// - Free space in the pages of `accounts` lets Postgres change a balance without the index.
const SCHEMA: &str = "
CREATE TABLE accounts (
    id uuid PRIMARY KEY,
    ledger integer NOT NULL,
    must_have_credits boolean NOT NULL,
    debits bigint NOT NULL DEFAULT 0,
    credits bigint NOT NULL DEFAULT 0,
    CHECK (NOT must_have_credits OR debits <= credits)
) WITH (fillfactor = 50);
CREATE TABLE transfers (
    id uuid PRIMARY KEY,
    debit_account uuid NOT NULL,
    credit_account uuid NOT NULL,
    amount bigint NOT NULL CHECK (amount > 0),
    posted_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX ON transfers (debit_account, posted_at);
CREATE INDEX ON transfers (credit_account, posted_at);

CREATE FUNCTION post(transfer uuid, debit uuid, credit uuid, amount bigint) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    debit_ledger integer;
    credit_ledger integer;
BEGIN
    IF debit < credit THEN
        UPDATE accounts SET debits = debits + amount WHERE id = debit RETURNING ledger INTO debit_ledger;
        UPDATE accounts SET credits = credits + amount WHERE id = credit RETURNING ledger INTO credit_ledger;
    ELSE
        UPDATE accounts SET credits = credits + amount WHERE id = credit RETURNING ledger INTO credit_ledger;
        UPDATE accounts SET debits = debits + amount WHERE id = debit RETURNING ledger INTO debit_ledger;
    END IF;
    IF debit_ledger IS DISTINCT FROM credit_ledger OR debit_ledger IS NULL THEN
        RAISE 'the accounts do not exist or have different ledgers';
    END IF;
    INSERT INTO transfers VALUES (transfer, debit, credit, amount);
END $$;

-- The same for many transfers at once. It changes each account only once.
CREATE FUNCTION post_many(ids uuid[], debits_of uuid[], credits_of uuid[], amounts bigint[])
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    changed integer;
    expected integer;
BEGIN
    PERFORM FROM accounts WHERE id = ANY (debits_of || credits_of) ORDER BY id FOR UPDATE;
    WITH sides AS (
        SELECT unnest(debits_of) AS id, unnest(amounts) AS debit, 0 AS credit
        UNION ALL SELECT unnest(credits_of), 0, unnest(amounts)
    ), sums AS (
        SELECT id, sum(debit)::bigint AS debit, sum(credit)::bigint AS credit FROM sides GROUP BY id
    ), updated AS (
        UPDATE accounts a SET debits = a.debits + s.debit, credits = a.credits + s.credit
        FROM sums s WHERE a.id = s.id RETURNING 1
    )
    SELECT (SELECT count(*) FROM updated), (SELECT count(*) FROM sums) INTO changed, expected;
    IF changed <> expected THEN
        RAISE 'an account does not exist';
    END IF;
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

    /// The statement that posts `batch` transfers in one transaction.
    pub fn statement(self, batch: usize) -> String {
        match self {
            Self::Postgres if batch == 1 => "SELECT post($1, $2, $3, $4)".into(),
            Self::Postgres => "SELECT post_many($1, $2, $3, $4)".into(),
            Self::Poneglyph => {
                let rows = (0..batch).map(|row| {
                    let n = row * 4;
                    format!("(${}, ${}, ${}, ${}::bigint)", n + 1, n + 2, n + 3, n + 4)
                });
                let rows = rows.collect::<Vec<_>>().join(", ");
                format!(
                    "INSERT INTO transfers (id, debit_account, credit_account, amount) VALUES {rows}"
                )
            }
        }
    }

    /// The parameters of that statement.
    pub fn parameters(self, postings: &[Posting]) -> Vec<Vec<u8>> {
        if self == Self::Postgres && postings.len() > 1 {
            const UUID: i32 = 2950;
            const INT8: i32 = 20;
            return vec![
                array(UUID, postings.iter().map(|p| p.id.to_vec())),
                array(UUID, postings.iter().map(|p| p.debit.to_vec())),
                array(UUID, postings.iter().map(|p| p.credit.to_vec())),
                array(
                    INT8,
                    postings.iter().map(|p| p.amount.to_be_bytes().to_vec()),
                ),
            ];
        }
        let of_one = |p: &Posting| {
            [
                p.id.to_vec(),
                p.debit.to_vec(),
                p.credit.to_vec(),
                p.amount.to_be_bytes().to_vec(),
            ]
        };
        postings.iter().flat_map(of_one).collect()
    }

    pub fn open_accounts(self, client: &mut Client, ids: &[Uuid]) -> io::Result<()> {
        for ids in ids.chunks(1000) {
            let rows = ids.iter().map(|id| match self {
                Self::Poneglyph => format!("('{}', 978, 'none')", text(id)),
                Self::Postgres => format!("('{}', 978, false)", text(id)),
            });
            let rows = rows.collect::<Vec<_>>().join(", ");
            let limit = match self {
                Self::Poneglyph => "balance_limit",
                Self::Postgres => "must_have_credits",
            };
            client.query(&format!(
                "INSERT INTO accounts (id, ledger, {limit}) VALUES {rows}"
            ))?;
        }
        if self == Self::Postgres {
            client.query("VACUUM ANALYZE accounts")?;
            client.query("CHECKPOINT")?;
        }
        Ok(())
    }

    pub fn report(self, report: Report) -> &'static str {
        match (report, self) {
            (Report::Balances, Self::Poneglyph) => "SELECT sum(balance) FROM accounts",
            (Report::Balances, Self::Postgres) => "SELECT sum(credits - debits) FROM accounts",
            (Report::Transfers(_), _) => "SELECT count(*), sum(amount) FROM transfers",
        }
    }

    /// The number of transfers, and the difference between all credits and debits.
    pub fn totals(self, client: &mut Client) -> io::Result<(u64, String)> {
        let count = client
            .query("SELECT count(*) FROM transfers")?
            .unwrap_or_default();
        let sum = client.query(self.report(Report::Balances))?;
        Ok((
            count.parse().map_err(io::Error::other)?,
            sum.unwrap_or_default(),
        ))
    }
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

/// A running server with an empty ledger. Dropping it stops the server and removes its files.
pub struct Server {
    pub kind: Kind,
    pub address: SocketAddr,
    process: Child,
    dir: PathBuf,
}

impl Server {
    pub fn start(kind: Kind, dir: &Path, shards: u16, postgres: &Path) -> io::Result<Self> {
        let dir = dir.join(kind.name().to_lowercase());
        let _ = fs::remove_dir_all(&dir);
        let (process, address) = match kind {
            Kind::Poneglyph => start_poneglyph(&dir, shards)?,
            Kind::Postgres => start_postgres(&dir, postgres)?,
        };
        let server = Self {
            kind,
            address,
            process,
            dir,
        };
        if kind == Kind::Postgres {
            let started = Instant::now();
            let mut client = loop {
                match Client::connect(address) {
                    Ok(client) => break client,
                    Err(e) if started.elapsed() > Duration::from_secs(30) => return Err(e),
                    Err(_) => std::thread::sleep(Duration::from_millis(50)),
                }
            };
            client.query(SCHEMA)?;
        }
        Ok(server)
    }

    /// The CPU time that each process of the server has used, in seconds.
    pub fn cpu_times(&self) -> HashMap<u32, f64> {
        let own = self.process.id();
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
            if id == own || numbers.get(1) == Some(&own) {
                times.insert(id, f64::from(numbers[11] + numbers[12]) / 100.0);
            }
        }
        times
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // Postgres shuts down at once on SIGQUIT, and takes its other processes with it.
        let id = self.process.id().to_string();
        let _ = Command::new("kill").args(["-QUIT", &id]).status();
        let _ = self.process.wait();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn start_poneglyph(dir: &Path, shards: u16) -> io::Result<(Child, SocketAddr)> {
    let program = std::env::var_os("PONEGLYPH_BENCH_PROGRAM");
    let program = program.unwrap_or_else(|| env!("CARGO_BIN_EXE_poneglyph").into());
    let mut process = Command::new(program)
        .args(["--listen", "127.0.0.1:0", "--shards", &shards.to_string()])
        .arg(dir)
        .stdout(Stdio::piped())
        .spawn()?;
    for line in BufReader::new(process.stdout.take().expect("it is a pipe")).lines() {
        if let Some(address) = line?.strip_prefix("ready on ") {
            return Ok((process, address.parse().map_err(io::Error::other)?));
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
