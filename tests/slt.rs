//! Runs the SQL scripts in `tests/slt`, which have the format of SQLite's sqllogictest.
//!
//! Like SQLite's scripts, each one runs in several setups. The number of shards, the protocol
//! and whether data is in memory or on disk must not change any answer. The expected answers are those of a real Postgres. See
//! `tests/slt/README.md`.

mod common;

use common::slt::{Connection, scripts};
use common::{Protocol, Server};
use sqllogictest::Runner;

async fn run_all(start: fn(u16) -> Server, shards: u16, protocol: Protocol) {
    let mut all = scripts("");
    all.extend(scripts("poneglyph"));
    all.extend(scripts("generated"));
    for script in all {
        let server = start(shards);
        let mut runner = Runner::new(async || {
            Ok(Connection {
                client: server.connect().await,
                engine: "poneglyph",
                protocol,
            })
        });
        if let Err(e) = runner.run_file_async(&script).await {
            panic!("{shards} shards, {protocol:?}: {}", e.display(false));
        }
    }
}

#[tokio::test]
async fn scripts_on_one_shard() {
    run_all(Server::start, 1, Protocol::Simple).await;
}

#[tokio::test]
async fn scripts_on_three_shards_on_disk() {
    run_all(Server::start_on_disk, 3, Protocol::Simple).await;
}

#[tokio::test]
async fn scripts_on_sixteen_shards() {
    run_all(Server::start, 16, Protocol::Simple).await;
}

#[tokio::test]
async fn scripts_with_prepared_statements_on_one_shard() {
    run_all(Server::start, 1, Protocol::Extended).await;
}

#[tokio::test]
async fn scripts_with_prepared_statements_on_seven_shards_on_disk() {
    run_all(Server::start_on_disk, 7, Protocol::Extended).await;
}
