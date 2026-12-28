//! The database server: `poneglyph --help` explains the options.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use poneglyph::{Cluster, Database, Error};

const HELP: &str = "\
Usage: poneglyph [options] <directory>
       poneglyph --cluster <file> --node <number> [--create] [options] <directory>
       poneglyph --new-cluster <file> --nodes <addresses> [--shards <number>]

The first form serves the database in <directory> to Postgres clients, and creates it if there is
none. The second does the same for one node of a database on several machines. The third makes the
file that describes such a database.

Options:
  --listen <address>  Where to accept connections (default 127.0.0.1:5432). It has to be an address
                      of this machine only, because there are no passwords yet.
  --shards <number>   The number of shards of a new database (default: one for each CPU). It can't
                      be changed later.

Options for several machines:
  --new-cluster <file>     Make this file. It has a private key that protects the connections
                           between the nodes, so keep it secret. Every node needs a copy.
  --nodes <addresses>      Where the nodes reach each other, for example db1:5433,db2:5433,db3:5433
  --cluster <file>         The database is the one that this file describes.
  --node <number>          Which of its nodes this is, from 1.
  --create                 Create the node. Without this, an empty directory is an error, because
                           the node's data may just be somewhere else.
  --node-listen <address>  Where to accept connections of other nodes, if that isn't the node's
                           address in the file, for example 0.0.0.0:5433

  --help              Show this text.";

enum Command {
    Help,
    NewCluster {
        file: PathBuf,
        nodes: Vec<String>,
        shards: u16,
    },
    Serve {
        directory: PathBuf,
        listen: SocketAddr,
        shards: Option<u16>,
        node: Option<NodeOptions>,
    },
}

struct NodeOptions {
    cluster: PathBuf,
    number: u16,
    create: bool,
    listen: Option<String>,
}

/// The value of an option, which may be given only once.
fn set<T>(option: &mut Option<T>, name: &str, value: T) -> Result<(), String> {
    match option.replace(value) {
        None => Ok(()),
        Some(_) => Err(format!("{name} can be given only once")),
    }
}

fn command() -> Result<Command, String> {
    let mut directory = None;
    let (mut listen, mut shards, mut new_cluster, mut nodes) = (None, None, None, None);
    let (mut cluster, mut node, mut create, mut node_listen) = (None, None, false, None);
    let mut args = std::env::args_os().skip(1);
    while let Some(arg) = args.next() {
        let Some(name) = arg.to_str().filter(|a| a.starts_with('-')) else {
            if directory.replace(PathBuf::from(arg)).is_some() {
                return Err("there can be only one directory".into());
            }
            continue;
        };
        match name {
            "--help" | "-h" => return Ok(Command::Help),
            "--create" => {
                create = true;
                continue;
            }
            _ => {}
        }
        let mut path = || args.next().ok_or_else(|| format!("{name} needs a value"));
        match name {
            "--cluster" => set(&mut cluster, name, PathBuf::from(path()?))?,
            "--new-cluster" => set(&mut new_cluster, name, PathBuf::from(path()?))?,
            "--listen" | "--shards" | "--nodes" | "--node" | "--node-listen" => {
                let value = path()?.into_string();
                let value = value.map_err(|_| format!("the value of {name} is not text"))?;
                match name {
                    "--listen" => {
                        let address = value.parse::<SocketAddr>().map_err(|_| {
                            format!("{value} is not an address such as 127.0.0.1:5432")
                        })?;
                        set(&mut listen, name, address)?;
                    }
                    "--shards" => {
                        let number = value.parse().ok().filter(|n| (1..u16::MAX).contains(n));
                        let number = number.ok_or_else(|| {
                            format!("--shards must be a number from 1 to {}", u16::MAX - 1)
                        })?;
                        set(&mut shards, name, number)?;
                    }
                    "--nodes" => {
                        let addresses = value.split(',').map(|a| a.trim().to_string());
                        set(&mut nodes, name, addresses.collect::<Vec<_>>())?;
                    }
                    "--node" => {
                        let number = value.parse::<u16>();
                        let number = number.map_err(|_| "--node must be a number".to_string())?;
                        set(&mut node, name, number)?;
                    }
                    _ => set(&mut node_listen, name, value)?,
                }
            }
            _ => return Err(format!("there is no option {name}")),
        }
    }

    if let Some(file) = new_cluster {
        let is_alone = directory.is_none() && listen.is_none() && cluster.is_none();
        if !is_alone || node.is_some() || create || node_listen.is_some() {
            return Err("--new-cluster only goes with --nodes and --shards".into());
        }
        let nodes = nodes.ok_or("--new-cluster needs --nodes")?;
        // Shards can move to other machines but not split, so there should be some to spare.
        let shards = shards.unwrap_or(nodes.len().saturating_mul(8).min(1_024) as u16);
        return Ok(Command::NewCluster {
            file,
            nodes,
            shards,
        });
    }
    if nodes.is_some() {
        return Err("--nodes only goes with --new-cluster".into());
    }
    let node = match (cluster, node) {
        (Some(cluster), Some(number)) => Some(NodeOptions {
            cluster,
            number,
            create,
            listen: node_listen,
        }),
        (None, None) if !create && node_listen.is_none() => None,
        _ => return Err("a node needs both --cluster and --node".into()),
    };
    if node.is_some() && shards.is_some() {
        return Err("the number of shards is in the cluster file".into());
    }
    let listen = listen.unwrap_or(SocketAddr::from(([127, 0, 0, 1], 5432)));
    if !listen.ip().is_loopback() {
        return Err(format!(
            "{listen} can be reached from other machines, but there are no passwords yet"
        ));
    }
    Ok(Command::Serve {
        directory: directory.ok_or("the directory is missing")?,
        listen,
        shards,
        node,
    })
}

/// Makes a cluster file that only its owner can read. Never replaces one, because the database would
/// be lost with its key.
fn new_cluster(path: &Path, nodes: &[String], shards: u16) -> Result<(), Error> {
    let content = Cluster::generate(nodes, shards)?;
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options
        .open(path)
        .map_err(|e| Error::Cluster(format!("can't make {}: {e}", path.display())))?;
    file.write_all(content.as_bytes())?;
    file.sync_all()?;
    println!(
        "made {} for {} nodes and {shards} shards. It has a private key, so keep it secret",
        path.display(),
        nodes.len()
    );
    Ok(())
}

fn open_node(directory: &Path, options: &NodeOptions) -> Result<Database, Error> {
    let path = options.cluster.display();
    let content = fs::read_to_string(&options.cluster)
        .map_err(|e| Error::Cluster(format!("can't read {path}: {e}")))?;
    let cluster = Cluster::parse(&content)?;
    let address = match &options.listen {
        Some(address) => address,
        None => cluster.address(options.number)?,
    };
    let listener = TcpListener::bind(address).map_err(|e| {
        Error::Cluster(format!(
            "can't accept connections of nodes at {address}: {e}"
        ))
    })?;
    let address = listener.local_addr()?;
    println!(
        "node {} listens for other nodes on {address}",
        options.number
    );
    if options.create {
        Database::create_node(directory, &cluster, options.number, listener)
    } else {
        Database::open_node(directory, &cluster, options.number, listener).map_err(|e| match e {
            Error::NotFound(directory) => Error::Cluster(format!(
                "there is no node in {}. To make a new one, add --create",
                directory.display()
            )),
            e => e,
        })
    }
}

fn open(directory: &Path, shards: Option<u16>) -> Result<Database, Error> {
    let database = match Database::open(directory) {
        Err(Error::NotFound(directory)) => {
            let cpus = std::thread::available_parallelism().map_or(1, usize::from);
            let shards = shards.unwrap_or(cpus.min(1_024) as u16);
            let database = Database::create(&directory, shards)?;
            println!("created {} with {shards} shards", directory.display());
            database
        }
        opened => opened?,
    };
    let count = database.ledger().shard_count();
    if shards.is_some_and(|n| n != count) {
        println!("--shards is ignored, because the database has {count} shards already");
    }
    Ok(database)
}

fn run(command: Command) -> Result<(), Error> {
    match command {
        Command::Help => println!("{HELP}"),
        Command::NewCluster {
            file,
            nodes,
            shards,
        } => new_cluster(&file, &nodes, shards)?,
        Command::Serve {
            directory,
            listen,
            shards,
            node,
        } => {
            // Take the port first, so that a second server doesn't create anything.
            let listener = TcpListener::bind(listen)?;
            let database = match node {
                Some(options) => open_node(&directory, &options)?,
                None => open(&directory, shards)?,
            };
            println!("ready on {}", listener.local_addr()?);
            poneglyph::serve(Arc::new(database), listener)?;
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    let command = match command() {
        Ok(command) => command,
        Err(message) => {
            eprintln!("{message}\n\n{HELP}");
            return ExitCode::from(2);
        }
    };
    match run(command) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}
