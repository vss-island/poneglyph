//! The database server: `poneglyph --help` explains the options.

use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use poneglyph::{Database, Error};

const HELP: &str = "\
Usage: poneglyph [options] <directory>

Serves the database in <directory> to Postgres clients, and creates it if there is none.

Options:
  --listen <address>  Where to accept connections (default 127.0.0.1:5432). It has to be an address
                      of this machine only, because there are no passwords yet.
  --shards <number>   The number of shards of a new database (default: one for each CPU). It can't
                      be changed later.
  --help              Show this text.";

struct Options {
    directory: PathBuf,
    listen: SocketAddr,
    shards: Option<u16>,
}

fn options() -> Result<Option<Options>, String> {
    let mut directory = None;
    let mut listen = SocketAddr::from(([127, 0, 0, 1], 5432));
    let mut shards = None;
    let mut args = std::env::args_os().skip(1);
    while let Some(arg) = args.next() {
        let mut number_or_address = |name: &str| {
            let value = args.next().and_then(|v| v.into_string().ok());
            value.ok_or_else(|| format!("{name} needs a value"))
        };
        match arg.to_str() {
            Some("--help" | "-h") => return Ok(None),
            Some("--listen") => {
                let value = number_or_address("--listen")?;
                listen = value
                    .parse()
                    .map_err(|_| format!("{value} is not an address such as 127.0.0.1:5432"))?;
            }
            Some("--shards") => {
                let value = number_or_address("--shards")?;
                let number = value.parse().ok().filter(|n| (1..u16::MAX).contains(n));
                shards = Some(number.ok_or_else(|| {
                    format!("--shards must be a number from 1 to {}", u16::MAX - 1)
                })?);
            }
            Some(option) if option.starts_with('-') => {
                return Err(format!("there is no option {option}"));
            }
            _ if directory.is_none() => directory = Some(arg.into()),
            _ => return Err("there can be only one directory".into()),
        }
    }
    if !listen.ip().is_loopback() {
        return Err(format!(
            "{listen} can be reached from other machines, but there are no passwords yet"
        ));
    }
    Ok(Some(Options {
        directory: directory.ok_or("the directory is missing")?,
        listen,
        shards,
    }))
}

fn run(options: Options) -> Result<(), Error> {
    // Take the port first, so that a second server doesn't create anything.
    let listener = TcpListener::bind(options.listen)?;
    let database = match Database::open(&options.directory) {
        Err(Error::NotFound(directory)) => {
            let cpus = std::thread::available_parallelism().map_or(1, usize::from);
            let shards = options.shards.unwrap_or(cpus.min(1_024) as u16);
            let database = Database::create(&directory, shards)?;
            println!("created {} with {shards} shards", directory.display());
            database
        }
        opened => opened?,
    };
    let shards = database.ledger().shard_count();
    if options.shards.is_some_and(|n| n != shards) {
        println!("--shards is ignored, because the database has {shards} shards already");
    }
    println!("ready on {}", listener.local_addr()?);
    Ok(poneglyph::serve(Arc::new(database), listener)?)
}

fn main() -> ExitCode {
    let options = match options() {
        Ok(Some(options)) => options,
        Ok(None) => {
            println!("{HELP}");
            return ExitCode::SUCCESS;
        }
        Err(message) => {
            eprintln!("{message}\n\n{HELP}");
            return ExitCode::from(2);
        }
    };
    match run(options) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}
