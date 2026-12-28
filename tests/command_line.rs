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
        (&[db, "--listen", "0.0.0.0:0"], "no passwords"),
        (&[db, "--listen", "192.0.2.1:0"], "no passwords"),
        (&[db, "--listen", "[::]:0"], "no passwords"),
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
