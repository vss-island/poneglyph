//! What the larger test suites share: servers to test, values as text and random numbers.

#![allow(dead_code)] // Every suite is compiled by itself and uses only a part.

pub mod book;
pub mod query;
pub mod slt;

use std::collections::BTreeMap;
use std::error::Error as StdError;
use std::fs;
use std::io::{self, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::SystemTime;

use poneglyph::{Database, Uuid};
use tempfile::TempDir;
use tokio::sync::oneshot;
use tokio_postgres::types::private::BytesMut;
use tokio_postgres::types::{Format, FromSql, IsNull, Kind, ToSql, Type};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

/// So few bytes for a shard that small tests use its store on disk, which otherwise needs a MiB.
pub const LITTLE_MEMORY: usize = 1000;

/// How many times more random cases to run than usual. CI sets it for the nightly run.
pub fn scale() -> u64 {
    number_from_env("PONEGLYPH_TEST_SCALE").unwrap_or(1)
}

/// Runs `test` with one seed after another, and names the seed of a failure.
///
/// `PONEGLYPH_TEST_SEED` moves the first seed, so that a nightly run tries new cases. To repeat a
/// failure, set it to the seed that was printed.
pub fn for_seeds(count: u64, mut test: impl FnMut(u64)) {
    let first = first_seed();
    for seed in first..first + count * scale() {
        let note = OnPanic(format!("to repeat this: PONEGLYPH_TEST_SEED={seed}"));
        test(seed);
        drop(note);
    }
}

pub fn first_seed() -> u64 {
    number_from_env("PONEGLYPH_TEST_SEED").unwrap_or(0)
}

fn number_from_env(name: &str) -> Option<u64> {
    let text = std::env::var(name).ok()?;
    Some(text.parse().unwrap_or_else(|_| panic!("{name}={text}")))
}

/// Prints a note if the test fails while this exists.
pub struct OnPanic(pub String);

impl Drop for OnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}", self.0);
        }
    }
}

/// SplitMix64.
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    pub fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    pub fn pick<T: Clone>(&mut self, list: &[T]) -> T {
        list[self.below(list.len())].clone()
    }
}

/// A server in this process, which stops when this is dropped.
pub struct Server {
    pub address: SocketAddr,
    pub database: Arc<Database>,
    _running: oneshot::Sender<()>,
    dir: TempDir,
}

impl Server {
    pub fn start(shards: u16) -> Self {
        let dir = TempDir::new().unwrap();
        let database = Database::create(dir.path().join("db"), shards).unwrap();
        Self::serve(database, dir)
    }

    /// A server that moves nearly everything from memory to its stores on disk at once.
    pub fn start_on_disk(shards: u16) -> Self {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("db");
        drop(Database::create(&path, shards).unwrap());
        let database = Database::open_with_memory(&path, LITTLE_MEMORY).unwrap();
        Self::serve(database, dir)
    }

    /// Opens a copy of the files, as after a restart. No statement may be running.
    pub fn restarted(&self) -> Self {
        let from = self.dir.path().join("db");
        // The database may still be writing in the background. A copy that mixes files from before
        // and after a change is nothing that a restart could leave.
        let dir = loop {
            let dir = TempDir::new().unwrap();
            let before = files_with_times(&from);
            let copied = copy_dir(&from, &dir.path().join("db"));
            if copied.is_ok() && files_with_times(&from) == before {
                break dir;
            }
        };
        let database = Database::open(dir.path().join("db")).unwrap();
        Self::serve(database, dir)
    }

    fn serve(database: Database, dir: TempDir) -> Self {
        let database = Arc::new(database);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let shared = database.clone();
        let (_running, stop) = oneshot::channel();
        // Nothing is ever sent, but this also ends when the other half is dropped.
        let stop = async { drop(stop.await) };
        std::thread::spawn(move || poneglyph::serve_until(shared, listener, stop));
        Self {
            address,
            database,
            _running,
            dir,
        }
    }

    pub async fn connect(&self) -> Client {
        let port = self.address.port();
        connect(&format!("host=127.0.0.1 port={port} user=test")).await
    }
}

pub async fn connect(config: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(config, NoTls).await.unwrap();
    tokio::spawn(connection);
    client
}

/// Connects to a real Postgres, to compare with it. Tables go into a schema with this name, which is
/// emptied first if `fresh` is set.
///
/// It must sort text by its bytes and know Unicode, as with `initdb --locale=C.UTF-8`.
pub async fn connect_postgres(schema: &str, fresh: bool) -> Client {
    let name = "PONEGLYPH_TEST_POSTGRES";
    let config = std::env::var(name).unwrap_or_else(|_| {
        panic!("set {name} to a Postgres 16, such as \"host=127.0.0.1 user=postgres\"")
    });
    let client = connect(&config).await;
    let schema = format!("poneglyph_test_{schema}");
    if fresh {
        let sql = format!("DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}");
        client.batch_execute(&sql).await.unwrap();
    }
    let sql = format!("SET timezone = 'UTC'; SET search_path = {schema}");
    client.batch_execute(&sql).await.unwrap();
    client
}

/// How a client can run a statement. Results have to be the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    /// The statement as text, and results as text
    Simple,
    /// A prepared statement, and results in binary
    Extended,
}

/// Rows as text with `NULL` for null, or the SQLSTATE code.
pub type Answer = Result<Vec<Vec<String>>, String>;

/// Runs one statement.
pub async fn ask(client: &Client, sql: &str, protocol: Protocol) -> Answer {
    let result = match protocol {
        Protocol::Simple => simple(client, sql).await,
        Protocol::Extended => extended(client, sql, &[]).await,
    };
    result.map(|(rows, _)| rows).map_err(|e| state(&e))
}

pub fn sorted(mut rows: Vec<Vec<String>>) -> Vec<Vec<String>> {
    rows.sort();
    rows
}

/// The SQLSTATE code of an error. Anything else, such as a lost connection, fails the test.
pub fn state(e: &tokio_postgres::Error) -> String {
    match e.code() {
        Some(code) => code.code().into(),
        None => panic!("the server did not answer: {e:?}"),
    }
}

/// The rows, and how many there are or were inserted.
type Output = (Vec<Vec<String>>, u64);

pub async fn simple(client: &Client, sql: &str) -> Result<Output, tokio_postgres::Error> {
    let mut rows = Vec::new();
    let mut count = 0;
    for message in client.simple_query(sql).await? {
        match message {
            SimpleQueryMessage::Row(row) => {
                let columns = (0..row.len()).map(|i| row.get(i).unwrap_or("NULL").into());
                rows.push(columns.collect());
            }
            SimpleQueryMessage::CommandComplete(n) => count = n,
            _ => {}
        }
    }
    Ok((rows, count))
}

/// Runs a prepared statement. The parameters are sent as text, and the server knows their types.
pub async fn extended(
    client: &Client,
    sql: &str,
    params: &[String],
) -> Result<Output, tokio_postgres::Error> {
    let params: Vec<_> = params.iter().map(|p| TextParam(p)).collect();
    let params: Vec<_> = params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
    let statement = client.prepare(sql).await?;
    if statement.columns().is_empty() {
        let count = client.execute(&statement, &params).await?;
        return Ok((Vec::new(), count));
    }
    let rows = client.query(&statement, &params).await?;
    let text = |row: &tokio_postgres::Row| {
        let columns = (0..row.len()).map(|i| row.get::<_, Option<Text>>(i));
        columns
            .map(|v| v.map_or("NULL".into(), |v| v.0))
            .collect::<Vec<_>>()
    };
    Ok((rows.iter().map(text).collect(), rows.len() as u64))
}

#[derive(Debug)]
struct TextParam<'a>(&'a str);

impl ToSql for TextParam<'_> {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn StdError + Sync + Send>> {
        out.extend_from_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn encode_format(&self, _: &Type) -> Format {
        Format::Text
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    fn to_sql_checked(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn StdError + Sync + Send>> {
        self.to_sql(ty, out)
    }
}

/// Reads the binary form of any type, and writes the text form. This is written without looking at
/// the server's own conversion, so that the two check each other.
struct Text(String);

impl<'a> FromSql<'a> for Text {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn StdError + Sync + Send>> {
        Ok(Self(match *ty {
            Type::BOOL => if bool::from_sql(ty, raw)? { "t" } else { "f" }.into(),
            // It always has one byte.
            Type::CHAR => std::str::from_utf8(raw)?.trim_matches('\0').into(),
            Type::INT2 => i16::from_sql(ty, raw)?.to_string(),
            Type::INT4 => i32::from_sql(ty, raw)?.to_string(),
            Type::INT8 => i64::from_sql(ty, raw)?.to_string(),
            Type::OID => u32::from_sql(ty, raw)?.to_string(),
            Type::NUMERIC => numeric(raw),
            Type::UUID => Uuid::from_sql(ty, raw)?.to_string(),
            Type::TIMESTAMPTZ => timestamp(i64::from_be_bytes(raw.try_into()?)),
            Type::TIMESTAMP => {
                let time = timestamp(i64::from_be_bytes(raw.try_into()?));
                time.trim_end_matches("+00").into()
            }
            Type::INTERVAL => {
                let (micros, rest) = raw.split_at(8);
                let (days, months) = rest.split_at(4);
                interval(
                    i64::from_be_bytes(micros.try_into()?),
                    i32::from_be_bytes(days.try_into()?),
                    i32::from_be_bytes(months.try_into()?),
                )
            }
            Type::JSON => std::str::from_utf8(raw)?.into(),
            Type::JSONB => {
                assert_eq!(raw[0], 1, "the version");
                std::str::from_utf8(&raw[1..])?.into()
            }
            Type::TIME => {
                let time = i64::from_be_bytes(raw.try_into()?);
                if time == 86_400_000_000 {
                    return Ok(Self("24:00:00".into()));
                }
                let time = timestamp(time);
                let time = time.split_once(' ').expect("a day and a time").1;
                time.trim_end_matches("+00").into()
            }
            Type::FLOAT4 => poneglyph::Real(f32::from_be_bytes(raw.try_into()?)).to_string(),
            Type::FLOAT8 => poneglyph::Double(f64::from_be_bytes(raw.try_into()?)).to_string(),
            Type::BYTEA => {
                let digits = raw.iter().map(|byte| format!("{byte:02x}"));
                format!("\\x{}", digits.collect::<String>())
            }
            Type::DATE => date(i32::from_be_bytes(raw.try_into()?)),
            // They are sent like arrays, but look like `1 2`.
            Type::INT2_VECTOR | Type::OID_VECTOR => {
                let items = Vec::<Self>::from_sql(ty, raw)?
                    .into_iter()
                    .map(|item| item.0);
                items.collect::<Vec<_>>().join(" ")
            }
            _ if matches!(ty.kind(), Kind::Enum(_)) => std::str::from_utf8(raw)?.into(),
            _ if matches!(ty.kind(), Kind::Array(_)) => {
                let items = Vec::<Option<Self>>::from_sql(ty, raw)?;
                let items = items.into_iter().map(|item| match item {
                    None => "NULL".into(),
                    Some(Self(item)) => array_item(item),
                });
                format!("{{{}}}", items.collect::<Vec<_>>().join(","))
            }
            _ => String::from_sql(ty, raw)?,
        }))
    }

    fn accepts(_: &Type) -> bool {
        true
    }
}

/// An item in the text form of an array.
fn array_item(item: String) -> String {
    let is_plain = !item.is_empty()
        && item.to_lowercase() != "null"
        && !item.contains(['{', '}', ',', '"', '\\'])
        && !item.contains(|c: char| c.is_ascii_whitespace());
    if is_plain {
        return item;
    }
    let escaped = item.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}

/// Groups of four digits, with the position of the first group.
fn numeric(raw: &[u8]) -> String {
    let words: Vec<_> = raw
        .chunks(2)
        .map(|b| i16::from_be_bytes([b[0], b[1]]))
        .collect();
    let [count, weight, sign, scale] = words[..4] else {
        panic!("{raw:?} is too short");
    };
    assert_eq!(words.len(), 4 + count as usize);
    let group = |position: i32| {
        let index = i32::from(weight) - position;
        let found = usize::try_from(index).ok().and_then(|i| words.get(4 + i));
        found.copied().unwrap_or(0)
    };
    let whole: String = (0..=i32::from(weight).max(0))
        .rev()
        .map(|p| format!("{:04}", group(p)))
        .collect();
    let mut fraction: String = (0..(i32::from(scale) + 3) / 4)
        .map(|p| format!("{:04}", group(-1 - p)))
        .collect();
    fraction.truncate(scale as usize);
    let whole = match whole.trim_start_matches('0') {
        "" => "0",
        whole => whole,
    };
    let sign = if sign == 0x4000 { "-" } else { "" };
    let point = if fraction.is_empty() { "" } else { "." };
    format!("{sign}{whole}{point}{fraction}")
}

fn interval(micros: i64, days: i32, months: i32) -> String {
    let mut parts = Vec::new();
    let mut plus = "";
    for (n, unit) in [(months / 12, "year"), (months % 12, "mon"), (days, "day")] {
        if n != 0 {
            let sign = if n > 0 { plus } else { "" };
            let plural = if n == 1 { "" } else { "s" };
            parts.push(format!("{sign}{n} {unit}{plural}"));
            plus = if n < 0 { "+" } else { "" };
        }
    }
    if micros != 0 || parts.is_empty() {
        let sign = if micros < 0 { "-" } else { plus };
        let seconds = micros.unsigned_abs() / 1_000_000;
        let (hours, minutes) = (seconds / 3_600, seconds / 60 % 60);
        let fraction = format!(".{:06}", micros.unsigned_abs() % 1_000_000);
        let fraction = fraction.trim_end_matches('0').trim_end_matches('.');
        let seconds = seconds % 60;
        parts.push(format!(
            "{sign}{hours:02}:{minutes:02}:{seconds:02}{fraction}"
        ));
    }
    parts.join(" ")
}

/// Days since 2000-01-01.
fn date(days: i32) -> String {
    if let i32::MIN | i32::MAX = days {
        return if days > 0 { "infinity" } else { "-infinity" }.into();
    }
    let first = chrono::NaiveDate::from_ymd_opt(2000, 1, 1).unwrap();
    let day = first + chrono::TimeDelta::days(days.into());
    let text = day.format("%Y-%m-%d").to_string();
    text.trim_start_matches('+').into()
}

/// Microseconds since 2000-01-01.
fn timestamp(micros: i64) -> String {
    if let i64::MIN | i64::MAX = micros {
        return if micros > 0 { "infinity" } else { "-infinity" }.into();
    }
    let t = chrono::DateTime::from_timestamp_micros(micros + 946_684_800_000_000).unwrap();
    let text = t.format("%Y-%m-%d %H:%M:%S.%6f").to_string();
    let text = text.trim_start_matches('+').trim_end_matches('0');
    format!("{}+00", text.strip_suffix('.').unwrap_or(text))
}

/// Copies a directory with everything in it.
pub fn copy_dir(from: &Path, to: &Path) -> io::Result<()> {
    fs::create_dir_all(to)?;
    for entry in fs::read_dir(from)? {
        let path = entry?.path();
        let target = to.join(path.file_name().unwrap());
        if path.is_dir() {
            copy_dir(&path, &target)?;
        } else {
            copy_file(&path, &target)?;
        }
    }
    Ok(())
}

/// Leaves out the blocks of zeros at the end, which only read as zeros then. Most of a journal's 4 MiB are such zeros, and
/// the tests copy and sync it more than a thousand times.
fn copy_file(from: &Path, to: &Path) -> io::Result<()> {
    let bytes = fs::read(from)?;
    let blocks = bytes.rchunks(4096);
    let zeros = blocks.take_while(|block| **block == [0; 4096][..block.len()]);
    let used = bytes.len() - zeros.map(<[u8]>::len).sum::<usize>();
    let mut file = fs::File::create(to)?;
    file.write_all(&bytes[..used])?;
    file.set_len(bytes.len() as u64)
}

/// Tries all cases, as many at once as there are processors.
pub fn for_all<T: Sync>(cases: &[T], check: impl Fn(&T) + Sync) {
    let next = AtomicUsize::new(0);
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                while let Some(case) = cases.get(next.fetch_add(1, Ordering::Relaxed)) {
                    check(case);
                }
            });
        }
    });
}

/// Every file with its size and the time of its last change. Files that vanish are left out.
fn files_with_times(dir: &Path) -> BTreeMap<PathBuf, (u64, SystemTime)> {
    let mut found = BTreeMap::new();
    for entry in fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() {
            found.extend(files_with_times(&path));
        } else if let Ok(metadata) = entry.metadata() {
            found.insert(path, (metadata.len(), metadata.modified().unwrap()));
        }
    }
    found
}
