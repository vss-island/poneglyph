//! The server program as it is started from a terminal.

use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};

fn poneglyph(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_poneglyph"));
    command.args(args);
    command
}

/// For commands that end by themselves.
fn run(args: &[&str]) -> (Option<i32>, String, String) {
    let Output {
        status,
        stdout,
        stderr,
    } = poneglyph(args).output().unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    (status.code(), text(stdout), text(stderr))
}

struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Starts a server on any free port, and returns what it says until it is ready.
fn start(dir: &Path, more: &[&str]) -> (Running, Vec<String>) {
    let mut command = poneglyph(&["--listen", "127.0.0.1:0"]);
    command.args(more).arg(dir).stdout(Stdio::piped());
    let mut server = Running(command.spawn().unwrap());
    let mut lines = Vec::new();
    for line in BufReader::new(server.0.stdout.take().unwrap()).lines() {
        lines.push(line.unwrap());
        if lines.last().unwrap().starts_with("ready on 127.0.0.1:") {
            return (server, lines);
        }
    }
    panic!("the server ended after {lines:?}");
}

#[test]
fn help_is_not_an_error() {
    for option in ["--help", "-h"] {
        let (code, out, err) = run(&[option]);
        assert_eq!((code, err.as_str()), (Some(0), ""));
        assert!(out.contains("--listen") && out.contains("--shards"));
    }
}

#[test]
fn wrong_options_are_explained_and_make_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = path.to_str().unwrap();
    for (args, message) in [
        (&[][..], "directory is missing"),
        (&[db, db], "only one directory"),
        (&["--nope", db], "no option --nope"),
        (&[db, "--shards"], "--shards needs a value"),
        (&[db, "--shards", "0"], "from 1 to 65534"),
        (&[db, "--shards", "65535"], "from 1 to 65534"),
        (&[db, "--shards", "-1"], "from 1 to 65534"),
        (&[db, "--shards", "x"], "from 1 to 65534"),
        (&[db, "--listen"], "--listen needs a value"),
        (&[db, "--listen", "localhost"], "is not an address"),
        (
            &[db, "--listen", "0.0.0.0:0", "--no-passwords"],
            "only for this machine",
        ),
        (
            &[db, "--no-passwords", "--listen", "[::]:0"],
            "only for this machine",
        ),
        (&[db, "--tls-cert", "c"], "both --tls-cert and --tls-key"),
        (&[db, "--tls-key", "c"], "both --tls-cert and --tls-key"),
        (
            &["--restore", "b", db, "--tls-key", "c"],
            "no other options",
        ),
        (
            &["--cluster", "c", "--show-shards", "--no-passwords"],
            "with nothing else",
        ),
        (
            &["--new-cluster", db, "--nodes", "a:1", "--no-passwords"],
            "only goes with",
        ),
        (&[db, "--shards", "2", "--shards", "3"], "only once"),
        (&[db, "--create"], "needs both --cluster and --node"),
        (&[db, "--node", "1"], "needs both --cluster and --node"),
        (&[db, "--cluster", "c"], "needs both --cluster and --node"),
        (&[db, "--node-listen", "a:1"], "needs both"),
        (&[db, "--cluster", "c", "--node", "x"], "must be a number"),
        (
            &[db, "--cluster", "c", "--node", "1", "--shards", "2"],
            "in the cluster file",
        ),
        (&[db, "--nodes", "a:1"], "only go with --new-cluster"),
        (&[db, "--copies", "3"], "only go with --new-cluster"),
        (&["--new-cluster", db, "--copies", "2"], "must be 1, 3 or 5"),
        (&["--new-cluster", db], "needs --nodes"),
        (&[db, "--until", "2026-12-28"], "only goes with --restore"),
        (&["--restore", "b"], "directory is missing"),
        (&["--restore", "b", db, "--create"], "no other options"),
        (&["--restore", "b", db, "--shards", "2"], "no other options"),
        (&["--restore", "b", db, "--node", "1"], "needs both"),
        (&["--restore", "b", "--show-shards"], "with nothing else"),
        (
            &[
                db,
                "--restore",
                "b",
                "--until",
                "x",
                "--cluster",
                "c",
                "--node",
                "1",
            ],
            "then has the time",
        ),
        (
            &[
                "--restore",
                "b",
                "--new-cluster",
                db,
                "--nodes",
                "a:1",
                "--shards",
                "3",
            ],
            "that of the backup",
        ),
        (&["--show-shards"], "use --cluster"),
        (
            &["--cluster", "c", "--show-shards", db],
            "with nothing else",
        ),
        (&["--cluster", "c", "--move-shard", "1"], "--to"),
        (
            &["--cluster", "c", "--move-shard", "1", "--from", "2"],
            "--move-shard and --to",
        ),
        (&["--cluster", "c", "--to", "1"], "--move-shard and"),
        (&["--cluster", "c", "--replace-node", "1"], "--with"),
        (
            &["--cluster", "c", "--set-copies", "2"],
            "must be 1, 3 or 5",
        ),
        (
            &["--cluster", "c", "--set-copies", "3", "--show-shards"],
            "with one of",
        ),
        (&["--cluster", "c", "--move-shard", "x"], "must be a number"),
        (
            &["--new-cluster", db, "--nodes", "a:1", db],
            "only goes with",
        ),
    ] {
        let (code, _, err) = run(args);
        assert_eq!(code, Some(2), "{args:?}");
        assert!(err.contains(message), "{args:?}: {err}");
        assert!(!path.exists(), "{args:?}");
    }
}

#[test]
fn a_database_is_made_once_and_keeps_its_shards() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let (server, lines) = start(&path, &["--shards", "3"]);
    assert!(lines[0].starts_with("created ") && lines[0].ends_with(" with 3 shards"));

    // Somebody else is using it.
    let (code, _, err) = run(&["--listen", "127.0.0.1:0", path.to_str().unwrap()]);
    assert_eq!(code, Some(1));
    assert!(err.contains("open in another process"), "{err}");

    drop(server);
    let (server, lines) = start(&path, &[]);
    assert_eq!(lines.len(), 1, "{lines:?}");
    drop(server);
    let (server, lines) = start(&path, &["--shards", "3"]);
    assert_eq!(lines.len(), 1, "{lines:?}");
    drop(server);
    let (_server, lines) = start(&path, &["--shards", "4"]);
    assert!(lines[0].contains("has 3 shards already"), "{lines:?}");
}

/// The server says so before it makes anything.
#[test]
fn certificates_are_checked_at_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let file = |name: &str| dir.path().join(name).to_str().unwrap().to_string();
    let make = |name: &str| {
        let made = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let (cert, key) = (file(&format!("{name}.crt")), file(&format!("{name}.key")));
        std::fs::write(&cert, made.cert.pem()).unwrap();
        std::fs::write(&key, made.signing_key.serialize_pem()).unwrap();
        (cert, key)
    };
    let ((cert, key), (other, _)) = (make("one"), make("two"));
    let db = file("db");
    for (cert, key, message) in [
        (&file("none"), &key, "can't read"),
        (&cert, &file("none"), "can't read"),
        (&key, &key, "there is none in the file"),
        (&cert, &cert, "can't read the private key"),
        (
            &other,
            &key,
            "can't use the certificate with this private key",
        ),
    ] {
        let args = [
            &db,
            "--listen",
            "127.0.0.1:0",
            "--tls-cert",
            cert,
            "--tls-key",
            key,
        ];
        let (code, _, err) = run(&args);
        assert!(code == Some(1) && err.contains(message), "{err}");
        assert!(!Path::new(&db).exists());
    }
    let (_server, _) = start(Path::new(&db), &["--tls-cert", &cert, "--tls-key", &key]);
}

/// Whoever can read the files needs no password.
#[cfg(unix)]
#[test]
fn a_new_folder_is_private_and_others_are_reported() {
    use std::fs::{self, Permissions};
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
    let open_up = |path: &Path| fs::set_permissions(path, Permissions::from_mode(0o755)).unwrap();
    let (new, empty, used) = ["new", "empty", "used"].map(|n| dir.path().join(n)).into();
    for path in [&empty, &used] {
        fs::create_dir(path).unwrap();
        open_up(path);
    }
    // This one may be there for something else.
    fs::write(used.join("letter"), "").unwrap();
    for (path, expected) in [(&new, 0o700), (&empty, 0o700), (&used, 0o755)] {
        drop(start(path, &[]));
        assert_eq!(mode(path), expected, "{path:?}");
    }

    let database = poneglyph::Database::open(&new).unwrap();
    let mut client = std::sync::Arc::new(database).connect().unwrap();
    client.run("CREATE USER ann PASSWORD 'a'").unwrap();
    drop(client);
    let made = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let (cert, key) = (dir.path().join("crt"), dir.path().join("key"));
    fs::write(&cert, made.cert.pem()).unwrap();
    fs::write(&key, made.signing_key.serialize_pem()).unwrap();
    for (is_open, folder, file) in [(true, 0o755, 0o644), (false, 0o700, 0o600)] {
        fs::set_permissions(&new, Permissions::from_mode(folder)).unwrap();
        fs::set_permissions(&key, Permissions::from_mode(file)).unwrap();
        let mut command = poneglyph(&["--listen", "127.0.0.1:0", "--tls-cert"]);
        command.arg(&cert).arg("--tls-key").arg(&key).arg(&new);
        let mut server = Running(command.stdout(Stdio::piped()).spawn().unwrap());
        let mut lines = BufReader::new(server.0.stdout.take().unwrap()).lines();
        if is_open {
            for hint in ["Use chmod 700", "Use chmod 600"] {
                let mut lines = lines.by_ref().map(Result::unwrap);
                assert!(lines.any(|line| line.ends_with(hint)), "{hint}");
            }
            continue;
        }
        assert!(lines.next().unwrap().unwrap().starts_with("ready on"));
        // Long enough for a note, and then there is no more.
        std::thread::sleep(std::time::Duration::from_millis(500));
        drop(server);
        assert!(lines.next().is_none());
    }
}

#[test]
fn a_port_that_is_taken_makes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let other = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = other.local_addr().unwrap().to_string();
    let (code, _, err) = run(&["--listen", &address, path.to_str().unwrap()]);
    assert_eq!(code, Some(1), "{err}");
    assert!(!path.exists());
}

#[test]
fn a_cluster_file_is_secret_and_never_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cluster");
    let args = ["--new-cluster", path.to_str().unwrap(), "--nodes"];
    let (code, _, err) = run(&[&args[..], &["a:1,b"]].concat());
    assert_eq!(code, Some(1), "{err}");
    assert!(!path.exists());

    let (code, out, err) = run(&[&args[..], &["a:1, b:1"]].concat());
    assert_eq!(code, Some(0), "{err}");
    assert!(out.contains("2 nodes and 16 shards"), "{out}");
    let made = std::fs::read_to_string(&path).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = path.metadata().unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    let (code, _, err) = run(&[&args[..], &["a:1,b:1"]].concat());
    assert_eq!(code, Some(1));
    assert!(err.contains("can't make"), "{err}");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), made);
}

#[test]
fn a_backup_is_restored_once_and_then_started() {
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name).to_str().unwrap().to_string();
    let (backup, new, cluster) = (path("backup"), path("new"), path("cluster"));
    {
        let database = poneglyph::Database::create(path("db"), 3).unwrap();
        database.back_up(&backup).unwrap();
    }
    let (code, _, err) = run(&["--restore", &path("nothing"), &new]);
    assert_eq!(code, Some(1));
    assert!(err.contains("no complete backup"), "{err}");
    let until = ["--restore", &backup, "--until"];
    let (code, _, err) = run(&[&until[..], &["2999-01-01", &new]].concat());
    assert_eq!(code, Some(1));
    assert!(err.contains("up to"), "{err}");

    let (code, out, err) = run(&["--restore", &backup, &new]);
    assert_eq!(code, Some(0), "{err}");
    assert!(out.contains("as of 20"), "{out}");
    let (code, _, err) = run(&["--restore", &backup, &new]);
    assert_eq!(code, Some(1));
    assert!(err.contains("already holds a database"), "{err}");
    let (_server, lines) = start(Path::new(&new), &["--shards", "5"]);
    assert!(lines[0].contains("has 3 shards already"), "{lines:?}");

    let nodes = ["--new-cluster", &cluster, "--nodes", "a:1,b:1"];
    let (code, out, err) = run(&[&["--restore", &backup][..], &nodes].concat());
    assert_eq!(code, Some(0), "{err}");
    assert!(out.contains("2 nodes and 3 shards"), "{out}");
    let file = std::fs::read_to_string(&cluster).unwrap();
    assert!(file.contains("\nrestored "), "{file}");
}

#[test]
fn copies_need_enough_nodes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cluster");
    let file = path.to_str().unwrap();
    let make = |nodes: &str| run(&["--new-cluster", file, "--copies", "3", "--nodes", nodes]);
    let make_default = |nodes: &str| {
        assert_eq!(run(&["--new-cluster", file, "--nodes", nodes]).0, Some(0));
        let content = std::fs::read_to_string(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        content.lines().any(|line| line == "copies 3")
    };
    assert!(!make_default("a:1,b:1"));
    assert!(make_default("a:1,b:1,c:1"));
    let (code, _, err) = make("a:1,b:1");
    assert_eq!(code, Some(1));
    assert!(err.contains("need 3 nodes"), "{err}");
    assert!(!path.exists());
    assert_eq!(make("a:1,b:1,c:1").0, Some(0));
    let content = std::fs::read_to_string(path).unwrap();
    assert!(content.lines().any(|line| line == "copies 3"));
}
