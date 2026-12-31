//! The whole product as its users have it: the program, started from a terminal, and the clients that
//! they have already. Nothing here uses the library.
//!
//! These tests need `psql` and Python with some packages. `tests/long.sh` gets those and runs them.

use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use tempfile::TempDir;

/// How long anything may take before a test gives up.
const PATIENCE: Duration = Duration::from_secs(60);

fn poneglyph() -> Command {
    Command::new(env!("CARGO_BIN_EXE_poneglyph"))
}

/// Runs a program to its end, but kills it if that takes too long.
fn run(command: &mut Command) -> Output {
    let command = command.stdin(Stdio::null());
    let command = command.stdout(Stdio::piped()).stderr(Stdio::piped());
    finish(command.spawn().unwrap())
}

/// Waits for the end of a program, and returns what it wrote to its pipes.
fn finish(mut child: Child) -> Output {
    fn read(pipe: Option<impl Read + Send + 'static>) -> JoinHandle<Vec<u8>> {
        thread::spawn(move || {
            let mut bytes = Vec::new();
            if let Some(mut pipe) = pipe {
                pipe.read_to_end(&mut bytes).unwrap();
            }
            bytes
        })
    }
    drop(child.stdin.take());
    let (stdout, stderr) = (read(child.stdout.take()), read(child.stderr.take()));
    let start = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if start.elapsed() > PATIENCE {
            child.kill().unwrap();
            child.wait().unwrap();
            let error = String::from_utf8_lossy(&stderr.join().unwrap()).into_owned();
            panic!("a program didn't end in {PATIENCE:?}: {error}");
        }
        thread::sleep(Duration::from_millis(5));
    };
    Output {
        status,
        stdout: stdout.join().unwrap(),
        stderr: stderr.join().unwrap(),
    }
}

/// Runs a program to its end, which must be a success, and returns what it says.
fn succeed(command: &mut Command) -> String {
    let Output {
        status,
        stdout,
        stderr,
    } = run(command);
    let (out, err) = (String::from_utf8(stdout), String::from_utf8(stderr));
    let (out, err) = (out.unwrap(), err.unwrap());
    assert!(status.success(), "{command:?}: {status}\n{out}\n{err}");
    out
}

/// A program of Postgres 16, of which there can be others too.
fn of_postgres(name: &str, server: &Server) -> Command {
    let path = Path::new("/usr/lib/postgresql/16/bin").join(name);
    let mut command = match path.exists() {
        true => Command::new(path),
        false => Command::new(name),
    };
    let port = server.port.to_string();
    command.args(["-h", "127.0.0.1", "-U", "postgres", "-p", &port]);
    command
}

/// The lines of a dump in the order of the alphabet, without those that differ each time. Rows can come in any order.
fn sorted(dump: &str) -> Vec<&str> {
    let is_same =
        |line: &&str| !line.starts_with("\\restrict") && !line.starts_with("\\unrestrict");
    let mut lines: Vec<_> = dump.lines().filter(is_same).collect();
    lines.sort_unstable();
    lines
}

/// The rows in a dump, and the numbers of its sequences.
fn data(dump: &str) -> Vec<&str> {
    let mut is_row = false;
    let mut data = Vec::new();
    for line in dump.lines() {
        if is_row || line.contains("pg_catalog.setval(") {
            data.push(line);
        }
        is_row = line.starts_with("COPY ") || is_row && line != "\\.";
    }
    data.sort_unstable();
    data
}

#[test]
#[ignore = "needs pg_dump"]
fn pg_dump_can_move_a_database() {
    let dir = TempDir::new().unwrap();
    let start = |name: &str| {
        let server = Server::start(poneglyph().arg(dir.path().join(name)));
        let sql = "CREATE USER postgres SUPERUSER";
        succeed(of_postgres("psql", &server).args(["-X", "-c", sql]));
        server
    };
    let load = |server: &Server, path: &Path| {
        let mut psql = of_postgres("psql", server);
        succeed(
            psql.args(["-X", "-q", "-v", "ON_ERROR_STOP=1", "-f"])
                .arg(path),
        );
    };
    let dump = |server: &Server| succeed(of_postgres("pg_dump", server).arg("postgres"));

    let of_postgres_itself = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/dump/shop.sql");
    let first = start("first");
    load(&first, &of_postgres_itself);
    let from_first = dump(&first);
    let original = fs::read_to_string(&of_postgres_itself).unwrap();
    assert_eq!(data(&from_first), data(&original));

    let path = dir.path().join("dump.sql");
    fs::write(&path, &from_first).unwrap();
    let second = start("second");
    load(&second, &path);
    assert_eq!(sorted(&dump(&second)), sorted(&from_first));

    // With a cursor.
    let inserts = succeed(of_postgres("pg_dump", &first).args(["--column-inserts", "postgres"]));
    fs::write(&path, &inserts).unwrap();
    let other = start("other");
    load(&other, &path);
    assert_eq!(sorted(&dump(&other)), sorted(&from_first));

    // Several connections read at the same time.
    let path = dir.path().join("parts");
    let mut pg_dump = of_postgres("pg_dump", &first);
    succeed(pg_dump.args(["-Fd", "-j3", "postgres", "-f"]).arg(&path));
    let third = start("third");
    let mut pg_restore = of_postgres("pg_restore", &third);
    succeed(
        pg_restore
            .args(["--exit-on-error", "-d", "postgres"])
            .arg(&path),
    );
    assert_eq!(sorted(&dump(&third)), sorted(&from_first));
}

struct Server {
    process: Child,
    port: u16,
}

impl Server {
    /// Starts a server and waits until it says that it is ready.
    fn start(command: &mut Command) -> Self {
        Self::try_start(command).unwrap_or_else(|e| panic!("{e}"))
    }

    fn try_start(command: &mut Command) -> Result<Self, String> {
        Self::try_start_on("127.0.0.1", command)
    }

    fn try_start_on(address: &str, command: &mut Command) -> Result<Self, String> {
        let command = command.args(["--listen", &format!("{address}:0")]);
        let mut process = command.stdout(Stdio::piped()).spawn().unwrap();
        let output = BufReader::new(process.stdout.take().unwrap());
        // From here on, it is killed if something goes wrong.
        let mut server = Self { process, port: 0 };
        let (tell, port) = mpsc::channel();
        thread::spawn(move || {
            for line in output.lines().map_while(Result::ok) {
                if let Some(address) = line.strip_prefix("ready on ") {
                    let address: SocketAddr = address.parse().unwrap();
                    let _ = tell.send(address.port());
                }
            }
        });
        match port.recv_timeout(PATIENCE) {
            Ok(port) => server.port = port,
            Err(e) => {
                let what = "ended or took too long before it was ready";
                let status = server.process.try_wait();
                return Err(format!("{command:?} {what}: {e}, {status:?}"));
            }
        }
        Ok(server)
    }

    fn open(dir: &Path) -> Self {
        Self::start(poneglyph().arg(dir))
    }

    fn psql(&self) -> Command {
        let mut command = Command::new("psql");
        // -X: without the settings of whoever runs the test. -qAt: only the values.
        command.args(["-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1"]);
        command.args(["-U", "test", "-p", &self.port.to_string(), "test"]);
        command.env_remove("PGOPTIONS").env_remove("PGSERVICE");
        command
    }

    fn sql(&self, sql: &str) -> String {
        let out = succeed(self.psql().args(["-c", sql]));
        out.trim_end().to_string()
    }

    /// Tries again until there is an answer, for when other nodes come and go.
    fn sql_soon(&self, sql: &str) -> String {
        let start = Instant::now();
        loop {
            let output = run(self.psql().args(["-c", sql]));
            if output.status.success() {
                return String::from_utf8(output.stdout).unwrap().trim_end().into();
            }
            let error = String::from_utf8_lossy(&output.stderr);
            assert!(start.elapsed() < PATIENCE, "{error} for {sql}");
            thread::sleep(Duration::from_millis(100));
        }
    }

    /// Pulls the plug. There is no other way to stop it.
    fn kill(self) {}
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

fn readme() -> String {
    std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("README.md")).unwrap()
}

/// The code of one language in a chapter of the README.
fn examples(chapter: &str, language: &str) -> String {
    let readme = readme();
    let start = readme.find(&format!("\n## {chapter}\n")).unwrap() + 1;
    let chapter = &readme[start..];
    let chapter = &chapter[..chapter[2..].find("\n## ").unwrap() + 2];
    let mut code = String::new();
    let mut is_code = false;
    for line in chapter.lines() {
        match line {
            "```" => is_code = false,
            line if line == format!("```{language}") => is_code = true,
            line if is_code => code += &format!("{line}\n"),
            _ => {}
        }
    }
    assert!(!code.is_empty());
    code
}

const BALANCES: &str = "SELECT name, balance FROM accounts ORDER BY name";
/// Accounts whose balance isn't the sum of their entries.
const WRONG: &str = "SELECT a.name FROM accounts a LEFT JOIN entries e ON e.account = a.id \
                     GROUP BY a.id, a.name, a.balance HAVING coalesce(sum(e.amount), 0) <> a.balance";

/// Whoever tries Poneglyph copies this first.
#[test]
#[ignore = "needs psql"]
fn the_first_steps_of_the_readme_work() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("ledger");
    let server = Server::open(&data);
    let file = dir.path().join("start.sql");
    std::fs::write(&file, examples("Start it", "sql")).unwrap();
    succeed(server.psql().arg("-f").arg(&file));
    assert_eq!(server.sql(BALANCES), "Alice|1550\nthe shop|950");
    assert_eq!(server.sql(WRONG), "");
    assert_eq!(server.sql("SELECT note FROM payments"), "coffee");

    // The payment can't be made twice.
    let again = examples("Start it", "sql");
    let again = again.split_once("BEGIN;").unwrap().1;
    let mut psql = server.psql();
    let output = run(psql.args(["-c", &format!("BEGIN;{again}")]));
    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains("duplicate key"), "{error}");
    server.kill();
    let server = Server::open(&data);
    assert_eq!(server.sql(BALANCES), "Alice|1550\nthe shop|950");
}

#[test]
#[ignore = "needs psql"]
fn psql_describes_tables() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::open(dir.path());
    let run = |sql: &str| {
        let output = finish(
            server
                .psql()
                .args(["-P", "format=aligned", "-P", "tuples_only=off", "-c", sql])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let err = String::from_utf8(output.stderr).unwrap();
        assert!(output.status.success() && err.is_empty(), "{sql}: {err}");
        String::from_utf8(output.stdout).unwrap()
    };
    run(
        "CREATE TABLE accounts (id int PRIMARY KEY, owner varchar(40) NOT NULL, balance numeric(20, 2) DEFAULT 1.50, CHECK (id > 0), UNIQUE (owner))",
    );
    run(
        "CREATE TABLE entries (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), account int NOT NULL REFERENCES accounts, at timestamptz DEFAULT now())",
    );
    run("CREATE INDEX entries_account ON entries (account, at)");
    // Each line as Postgres shows it.
    let expected = r#"                     Table "public.accounts"
 Column  |         Type          | Collation | Nullable | Default 
---------+-----------------------+-----------+----------+---------
 id      | integer               |           | not null | 
 owner   | character varying(40) |           | not null | 
 balance | numeric(20,2)         |           |          | 1.50
Indexes:
    "accounts_pkey" PRIMARY KEY, btree (id)
    "accounts_owner_key" UNIQUE CONSTRAINT, btree (owner)
Check constraints:
    "accounts_id_check" CHECK (id > 0)
Referenced by:
    TABLE "entries" CONSTRAINT "entries_account_fkey" FOREIGN KEY (account) REFERENCES accounts(id)
"#;
    assert_eq!(run("\\d accounts").trim_end(), expected.trim_end());
    let entries = run("\\d+ entries");
    for line in [
        " id      | uuid                     |           | not null | gen_random_uuid() | plain   |             |              | ",
        "    \"entries_account\" btree (account, at)",
        "    \"entries_account_fkey\" FOREIGN KEY (account) REFERENCES accounts(id)",
    ] {
        assert!(entries.lines().any(|l| l == line), "{line}: {entries}");
    }
    // These have to work, whatever they show.
    for command in [
        "\\d",
        "\\d+",
        "\\dt",
        "\\dt+",
        "\\di",
        "\\d entries_account",
        "\\l",
        "\\dn",
        "\\du",
        "\\df",
        "\\dv",
        "\\dT",
        "\\dx",
        "\\ds",
        "\\dp",
        "\\d pg_class",
    ] {
        run(command);
    }
}

#[test]
#[ignore = "needs psql"]
fn psql_shows_errors_and_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::open(dir.path());
    let mut psql = server.psql();
    psql.args(["-v", "ON_ERROR_STOP=0", "-v", "VERBOSITY=verbose"]);
    psql.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut psql = psql.spawn().unwrap();
    let script = "CREATE TABLE t (id int PRIMARY KEY, s text);
        INSERT INTO t VALUES (1, 'ä'), (2, NULL), (3, '');
        SELECT id / 0 FROM t;
        \\d
        \\pset null '(null)'
        BEGIN;
        DELETE FROM t WHERE id = 3;
        SELEC;
        SELECT 1;
        COMMIT;
        SELECT * FROM t ORDER BY id;
        \\echo :ROW_COUNT rows, :SERVER_VERSION_NAME
        SELECT s FROM t WHERE id = $1 \\bind 1 \\g
        \\q\n";
    let mut stdin = psql.stdin.take().unwrap();
    stdin.write_all(script.as_bytes()).unwrap();
    drop(stdin);
    let output = finish(psql);
    let text = |bytes| String::from_utf8(bytes).unwrap();
    let (out, err) = (text(output.stdout), text(output.stderr));
    assert!(output.status.success(), "{err}");
    // What failed in the transaction took the DELETE with it.
    assert!(out.contains("1|ä\n2|(null)\n3|\n"), "{out}");
    assert!(out.contains("3 rows, 16.0"), "{out}");
    assert!(out.ends_with("ä\n"), "{out}");
    assert!(out.contains("public|t|table|poneglyph\n"), "{out}");
    for expected in ["22012", "42601", "25P02"] {
        assert!(err.contains(expected), "{expected}: {err}");
    }
}

/// Makes payments between Alice and the shop, as many as asked, each in one transaction.
fn pay(server: &Server, count: usize) {
    let mut script = String::new();
    for _ in 0..count {
        script += "BEGIN;
            UPDATE accounts SET balance = balance - 1 WHERE name = 'Alice';
            UPDATE accounts SET balance = balance + 1 WHERE name = 'the shop';
            INSERT INTO entries SELECT_IDS;
            COMMIT;\n";
    }
    let entries = "VALUES ('0194d3c0-0000-7000-8000-00000000000b', now(), uuidv7(), -1), \
                   ('0194d3c0-0000-7000-8000-00000000000a', now(), uuidv7(), 1)";
    let script = script.replace("SELECT_IDS", entries);
    let mut psql = server.psql().stdin(Stdio::piped()).spawn().unwrap();
    let mut stdin = psql.stdin.take().unwrap();
    stdin.write_all(script.as_bytes()).unwrap();
    drop(stdin);
    assert!(finish(psql).status.success());
}

/// A bad day of an operator: a backup, a mistake, a crash, and going back to before the mistake.
#[test]
#[ignore = "needs psql"]
fn a_mistake_can_be_undone_from_a_backup() {
    let dir = tempfile::tempdir().unwrap();
    let (data, backup) = (dir.path().join("data"), dir.path().join("backup"));
    let server = Server::start(poneglyph().args(["--shards", "5"]).arg(&data));
    server.sql(&examples("Start it", "sql"));
    pay(&server, 10);
    let make_backup = format!("BACKUP TO '{}'", backup.display());
    let first = server.sql(&make_backup);
    pay(&server, 10);
    let good = server.sql(BALANCES);
    assert_eq!(good, "Alice|1530\nthe shop|970");
    // The backup only knows times that it has seen, so there has to be one after the mistake.
    let time = server.sql("SELECT now()");
    thread::sleep(Duration::from_millis(10));
    server.sql("UPDATE accounts SET balance = 0");
    server.kill();
    let server = Server::open(&data);
    assert_ne!(server.sql(WRONG), "");
    let second = server.sql(&make_backup);
    assert!(second > first, "{first} and {second}");
    server.kill();

    let restore = |args: &[&str], name: &str| {
        let new = dir.path().join(name);
        succeed(
            poneglyph()
                .arg("--restore")
                .arg(&backup)
                .args(args)
                .arg(&new),
        );
        Server::open(&new)
    };
    let all = restore(&[], "all");
    assert_eq!(all.sql(BALANCES), "Alice|0\nthe shop|0");
    let before = restore(&["--until", &time], "before");
    assert_eq!(before.sql(BALANCES), good);
    assert_eq!(before.sql(WRONG), "");
    pay(&before, 1);
    assert_eq!(before.sql(BALANCES), "Alice|1529\nthe shop|971");
}

/// The nodes of a database, all on this machine.
struct Cluster {
    dir: TempDir,
    nodes: Vec<Option<Server>>,
}

impl Cluster {
    fn new(count: usize, options: &[&str]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        // The file needs the ports before the nodes run. All are held until each is known.
        let held: Vec<_> = (0..count)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addresses = held.iter().map(|l| l.local_addr().unwrap().to_string());
        let addresses = addresses.collect::<Vec<_>>().join(",");
        drop(held);
        let mut cluster = Self {
            dir,
            nodes: Vec::new(),
        };
        let mut make = poneglyph();
        make.arg("--new-cluster").arg(cluster.file());
        succeed(make.args(["--nodes", &addresses]).args(options));
        // A node is only ready once it has reached the first one, so all have to start together.
        let starting = (0..count).map(|node| cluster.command(node, &["--create"]));
        let starting = starting.collect::<Vec<_>>().into_iter();
        let starting =
            starting.map(|mut command| thread::spawn(move || Server::start(&mut command)));
        let starting: Vec<_> = starting.collect();
        for node in starting {
            cluster.nodes.push(Some(node.join().unwrap()));
        }
        cluster
    }

    fn file(&self) -> PathBuf {
        self.dir.path().join("cluster.txt")
    }

    fn command(&self, node: usize, options: &[&str]) -> Command {
        let mut command = poneglyph();
        command.arg("--cluster").arg(self.file());
        command
            .args(["--node", &(node + 1).to_string()])
            .args(options);
        command.arg(self.dir.path().join(format!("data{node}")));
        let log = File::create(self.dir.path().join(format!("log{node}")));
        command.stderr(log.unwrap());
        command
    }

    fn node(&self, node: usize) -> &Server {
        self.nodes[node].as_ref().unwrap()
    }

    fn kill(&mut self, node: usize) {
        self.nodes[node] = None;
    }

    fn start(&mut self, node: usize) {
        let server = Server::try_start(&mut self.command(node, &[])).unwrap_or_else(|e| {
            let log = fs::read_to_string(self.dir.path().join(format!("log{node}")));
            panic!("{e}\n{}", log.unwrap_or_default());
        });
        self.nodes[node] = Some(server);
    }

    fn operate(&self, options: &[&str]) -> String {
        succeed(poneglyph().arg("--cluster").arg(self.file()).args(options))
    }
}

#[test]
#[ignore = "needs psql"]
fn shards_move_between_nodes_while_clients_go_on() {
    let mut cluster = Cluster::new(3, &["--shards", "6", "--copies", "1"]);
    let places = cluster.operate(&["--show-shards"]);
    assert_eq!(places, "node 1: 0-1\nnode 2: 2-3\nnode 3: 4-5\n");
    let script = examples("Start it", "sql");
    cluster.node(1).sql(&script);
    thread::scope(|scope| {
        let paying = scope.spawn(|| pay(cluster.node(0), 200));
        for (shard, to) in [("4", "2"), ("5", "1"), ("2", "1")] {
            let said = cluster.operate(&["--move-shard", shard, "--to", to]);
            assert_eq!(said, format!("shard {shard} is on node {to}\n"));
        }
        // A transaction can be hit by a move, and then psql stops at the error.
        let _ = paying.join();
    });
    let start = Instant::now();
    // The node that answers may hear of the last move a little later.
    while cluster.operate(&["--show-shards"]) != "node 1: 0-2 5\nnode 2: 3-4\n" {
        assert!(start.elapsed() < PATIENCE);
        thread::sleep(Duration::from_millis(50));
    }
    // The third node has nothing left, so nobody misses it.
    cluster.kill(2);
    for node in [0, 1] {
        assert_eq!(cluster.node(node).sql_soon(WRONG), "");
        assert_eq!(
            cluster
                .node(node)
                .sql_soon("SELECT sum(balance) FROM accounts"),
            "2500"
        );
    }
    let mut wrong = poneglyph();
    wrong.arg("--cluster").arg(cluster.file());
    let wrong = run(wrong.args(["--move-shard", "6", "--to", "1"]));
    assert_eq!(wrong.status.code(), Some(1));
    assert!(!wrong.stderr.is_empty());
}

#[test]
#[ignore = "needs psql"]
fn any_node_can_be_lost_if_there_are_copies() {
    let mut cluster = Cluster::new(3, &["--shards", "4", "--copies", "3"]);
    // The copies of each shard first have to choose a leader. The script itself can't be sent twice,
    // because its tables are made at once.
    let node = cluster.node(0);
    node.sql_soon("CREATE TABLE IF NOT EXISTS ready (id int PRIMARY KEY)");
    node.sql_soon("SELECT count(*) FROM ready");
    node.sql(&examples("Start it", "sql"));
    let change = "UPDATE accounts SET balance = balance + 1 WHERE name = 'Alice' RETURNING balance";
    let mut balance = 1_550;
    for lost in 0..3 {
        cluster.kill(lost);
        for other in (0..3).filter(|node| *node != lost) {
            // One that failed may still have been made, but never undone.
            let found: i64 = cluster.node(other).sql_soon(change).parse().unwrap();
            assert!(found > balance, "{found} after {balance}");
            balance = found;
        }
        cluster.start(lost);
        let read = "SELECT balance FROM accounts WHERE name = 'Alice'";
        assert_eq!(cluster.node(lost).sql_soon(read), balance.to_string());
    }
}

/// Each has a protocol implementation of its own, and does more than a statement at a time.
#[test]
#[ignore = "needs Python with the packages in requirements.txt"]
fn drivers_of_python_work() {
    works_three_times("drivers.py");
}

/// It asks the system tables which tables there are, and uses savepoints.
#[test]
#[ignore = "needs Python with the packages in requirements.txt"]
fn sqlalchemy_works() {
    works_three_times("with_sqlalchemy.py");
}

/// Its migrations change tables that others in the same transaction have made.
#[test]
#[ignore = "needs Python with the packages in requirements.txt"]
fn alembic_works() {
    works_three_times("with_alembic.py");
}

/// Its migrations, models and admin pages.
#[test]
#[ignore = "needs Python with the packages in requirements.txt"]
fn django_works() {
    works("with_django.py", 6);
}

/// The server listens on all addresses, as one for other machines does.
#[test]
#[ignore = "needs psql and Python with the packages in requirements.txt"]
fn clients_sign_in_with_passwords_and_tls() {
    let dir = tempfile::tempdir().unwrap();
    let file = |name: &str| dir.path().join(name);
    let made = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    fs::write(file("cert"), made.cert.pem()).unwrap();
    fs::write(file("key"), made.signing_key.serialize_pem()).unwrap();
    let mut command = poneglyph();
    command.arg("--tls-cert").arg(file("cert"));
    command.arg("--tls-key").arg(file("key")).arg(file("db"));
    let server = Server::try_start_on("0.0.0.0", &mut command).unwrap();
    works_on(&server, "with_passwords.py", &[&file("cert")], 4);
}

/// Runs a script for three drivers.
fn works_three_times(script: &str) {
    works(script, 3);
}

/// Runs a script with the port of a new server. It says of so many things that they work.
fn works(script: &str, count: usize) {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(
        poneglyph()
            .args(["--shards", "3"])
            .arg(dir.path().join("db")),
    );
    works_on(&server, script, &[], count);
}

fn works_on(server: &Server, script: &str, more: &[&Path], count: usize) {
    let python = std::env::var("PONEGLYPH_TEST_PYTHON").unwrap_or("python3".into());
    let tests = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/end_to_end");
    let script = tests.join(script);
    let out = succeed(
        Command::new(python)
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .arg(script)
            .arg(server.port.to_string())
            .args(more),
    );
    assert_eq!(
        out.lines().filter(|line| line.ends_with(" works")).count(),
        count,
        "{out}"
    );
}
