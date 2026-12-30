//! The database server: `poneglyph --help` explains the options.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use mimalloc::MiMalloc;
use poneglyph::{Backup, Cluster, Database, Error, ServeOptions, ShardId, Tls};

/// The server allocates for every value and row. Payments are 10% to 25% faster with this than with the allocator of glibc.
#[global_allocator]
static ALLOCATOR: MiMalloc = MiMalloc;

const HELP: &str = "\
Usage: poneglyph [options] <directory>
       poneglyph --cluster <file> --node <number> [--create] [options] <directory>
       poneglyph --new-cluster <file> --nodes <addresses> [--shards <number>] [--copies <number>]
       poneglyph --restore <backup> [--until <time>] <directory>
       poneglyph --restore <backup> [--until <time>] --new-cluster <file> --nodes <addresses>
                 [--copies <number>]
       poneglyph --restore <backup> --cluster <file> --node <number> <directory>
       poneglyph --cluster <file> --show-shards
       poneglyph --cluster <file> --move-shard <number> --to <node> [--from <node>]
       poneglyph --cluster <file> --replace-node <node> --with <node>
       poneglyph --cluster <file> --set-copies <number>

The first form serves the database in <directory> to Postgres clients, and creates it if there is
none. The second does the same for one node of a database on several machines. The third makes the
file that describes such a database. The next three make a new database from a backup, as explained
below. The last four work while the database runs: they show where the shards are, move one of them to
another node, move everything from one node to another, and change how many copies there are.

Options:
  --listen <address>  Where to accept connections (default 127.0.0.1:5432), for example 0.0.0.0:5432
                      for all addresses of this machine. Clients on other machines can only connect
                      once a user has a password: CREATE USER ann PASSWORD '...'
  --tls-cert <file>   A certificate as a PEM file, to encrypt the connections of clients. Those on
                      other machines have to do that then.
  --tls-key <file>    The certificate's private key.
  --no-passwords      Let clients on this machine in without a password, and no others. For when nobody
                      knows a password any more.
  --shards <number>   The number of shards of a new database (default: one for each CPU). It can't
                      be changed later.

Options for several machines:
  --new-cluster <file>     Make this file. It has a private key that protects the connections
                           between the nodes, so keep it secret. Every node needs a copy.
  --nodes <addresses>      Where the nodes reach each other, for example db1:5433,db2:5433,db3:5433
  --copies <number>        How many nodes have each shard: 1, 3 or 5 (default: 3, or 1 if there are
                           fewer than 3 nodes). With 3, the database goes on without any one of the
                           nodes, and nothing that was confirmed is lost with it. With 5, that is so
                           for any two.
  --cluster <file>         The database is the one that this file describes.
  --node <number>          Which of its nodes this is, from 1.
  --create                 Create the node. Without this, an empty directory is an error, because
                           the node's data may just be somewhere else.
  --node-listen <address>  Where to accept connections of other nodes, if that isn't the node's
                           address in the file, for example 0.0.0.0:5433

Options for changing where the shards are. If one of these fails, just try it again.
  --move-shard <number>    Let this shard run on the node --to. If several nodes have copies, that
                           must be one of them. With --from, only the copy of that node moves.
  --replace-node <node>    Give everything that this node has to the node --with, for example a new
                           one. If there are several copies, this node may be lost. To add a node, give
                           it a new number and a line without shards in the cluster file, on all
                           machines, and restart the nodes one after the other. The line of the lost
                           node must stay.
  --set-copies <number>    Change how many nodes have each shard, to 1, 3 or 5.

Options for backups. The SQL statement BACKUP TO '/a/folder' makes one while the database runs.
  --restore <backup>  Make a new database in <directory> with what is in this folder, and end. Start
                      it without this option afterwards. For several machines, first make a cluster
                      file with this option, and then use it on every machine with that file. Each
                      one needs the folder, or a copy.
  --until <time>      Leave out everything after this time, such as '2026-12-28 13:30:00+00'.

  --help              Show this text.";

enum Command {
    Help,
    ShowShards {
        cluster: PathBuf,
    },
    MoveShard {
        cluster: PathBuf,
        shard: u16,
        /// If only a copy moves.
        from: Option<u16>,
        to: u16,
    },
    ReplaceNode {
        cluster: PathBuf,
        old: u16,
        new: u16,
    },
    SetCopies {
        cluster: PathBuf,
        copies: u16,
    },
    NewCluster {
        file: PathBuf,
        nodes: Vec<String>,
        shards: Option<u16>,
        copies: Option<u16>,
        restore: Option<RestoreOptions>,
    },
    Restore {
        directory: PathBuf,
        backup: RestoreOptions,
        /// The cluster file and the number of the node.
        node: Option<(PathBuf, u16)>,
    },
    Serve {
        directory: PathBuf,
        listen: SocketAddr,
        shards: Option<u16>,
        node: Option<NodeOptions>,
        access: AccessOptions,
    },
}

#[derive(Default)]
struct AccessOptions {
    /// The files with the certificate and its key.
    tls: Option<(PathBuf, PathBuf)>,
    no_passwords: bool,
}

struct NodeOptions {
    cluster: PathBuf,
    number: u16,
    create: bool,
    listen: Option<String>,
}

struct RestoreOptions {
    backup: PathBuf,
    until: Option<String>,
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
    let (mut show_shards, mut move_shard, mut from, mut to) = (false, None, None, None);
    let (mut replace_node, mut with, mut set_copies) = (None, None, None);
    let (mut copies, mut restore, mut until) = (None, None, None);
    let (mut tls_cert, mut tls_key, mut no_passwords) = (None, None, false);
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
            "--no-passwords" => {
                no_passwords = true;
                continue;
            }
            "--show-shards" => {
                show_shards = true;
                continue;
            }
            _ => {}
        }
        let mut path = || args.next().ok_or_else(|| format!("{name} needs a value"));
        match name {
            "--cluster" => set(&mut cluster, name, PathBuf::from(path()?))?,
            "--new-cluster" => set(&mut new_cluster, name, PathBuf::from(path()?))?,
            "--tls-cert" => set(&mut tls_cert, name, PathBuf::from(path()?))?,
            "--tls-key" => set(&mut tls_key, name, PathBuf::from(path()?))?,
            "--restore" => set(&mut restore, name, PathBuf::from(path()?))?,
            "--listen" | "--shards" | "--copies" | "--nodes" | "--node" | "--node-listen"
            | "--move-shard" | "--from" | "--to" | "--replace-node" | "--with" | "--set-copies"
            | "--until" => {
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
                    "--copies" | "--set-copies" => {
                        let number = value.parse().ok().filter(|n| [1, 3, 5].contains(n));
                        let number = number.ok_or_else(|| format!("{name} must be 1, 3 or 5"))?;
                        let option = match name {
                            "--copies" => &mut copies,
                            _ => &mut set_copies,
                        };
                        set(option, name, number)?;
                    }
                    "--nodes" => {
                        let addresses = value.split(',').map(|a| a.trim().to_string());
                        set(&mut nodes, name, addresses.collect::<Vec<_>>())?;
                    }
                    "--node" | "--move-shard" | "--from" | "--to" | "--replace-node" | "--with" => {
                        let number = value.parse::<u16>();
                        let number = number.map_err(|_| format!("{name} must be a number"))?;
                        let option = match name {
                            "--node" => &mut node,
                            "--from" => &mut from,
                            "--to" => &mut to,
                            "--replace-node" => &mut replace_node,
                            "--with" => &mut with,
                            _ => &mut move_shard,
                        };
                        set(option, name, number)?;
                    }
                    "--until" => set(&mut until, name, value)?,
                    _ => set(&mut node_listen, name, value)?,
                }
            }
            _ => return Err(format!("there is no option {name}")),
        }
    }

    let is_about_access = no_passwords || tls_cert.is_some() || tls_key.is_some();
    let operator = [
        show_shards,
        move_shard.is_some(),
        from.is_some() || to.is_some(),
        replace_node.is_some(),
        with.is_some(),
        set_copies.is_some(),
    ];
    if operator.contains(&true) {
        let others = [
            directory.is_some(),
            listen.is_some(),
            shards.is_some(),
            copies.is_some(),
            new_cluster.is_some(),
            nodes.is_some(),
            node.is_some(),
            node_listen.is_some(),
            create,
            restore.is_some(),
            until.is_some(),
            is_about_access,
        ];
        let cluster = cluster.filter(|_| !others.contains(&true));
        let command = cluster.and_then(|cluster| match operator {
            [true, false, false, false, false, false] => Some(Command::ShowShards { cluster }),
            [false, true, true, false, false, false] => Some(Command::MoveShard {
                cluster,
                shard: move_shard?,
                from,
                to: to?,
            }),
            [false, false, false, true, true, false] => Some(Command::ReplaceNode {
                cluster,
                old: replace_node?,
                new: with?,
            }),
            [false, false, false, false, false, true] => Some(Command::SetCopies {
                cluster,
                copies: set_copies?,
            }),
            _ => None,
        });
        return command.ok_or_else(|| {
            "use --cluster with one of --show-shards, --move-shard and --to, --replace-node and \
             --with, or --set-copies, and with nothing else"
                .into()
        });
    }
    let restore = match (restore, until) {
        (Some(backup), until) => Some(RestoreOptions { backup, until }),
        (None, None) => None,
        (None, Some(_)) => return Err("--until only goes with --restore".into()),
    };
    if let Some(file) = new_cluster {
        let is_alone = directory.is_none() && listen.is_none() && cluster.is_none();
        if !is_alone || is_about_access || node.is_some() || create || node_listen.is_some() {
            return Err(
                "--new-cluster only goes with --nodes, --shards, --copies and --restore".into(),
            );
        }
        let nodes = nodes.ok_or("--new-cluster needs --nodes")?;
        if restore.is_some() && shards.is_some() {
            return Err("the number of shards is that of the backup".into());
        }
        return Ok(Command::NewCluster {
            file,
            nodes,
            shards,
            copies,
            restore,
        });
    }
    if nodes.is_some() || copies.is_some() {
        return Err("--nodes and --copies only go with --new-cluster".into());
    }
    if let Some(backup) = restore {
        let others = listen.is_some() || shards.is_some() || node_listen.is_some();
        if others || create || is_about_access {
            return Err("--restore ends when the files are there, and has no other options".into());
        }
        let node = match (cluster, node) {
            (Some(cluster), Some(number)) => Some((cluster, number)),
            (None, None) => None,
            _ => return Err("a node needs both --cluster and --node".into()),
        };
        if node.is_some() && backup.until.is_some() {
            return Err("--until is for making the cluster file, which then has the time".into());
        }
        return Ok(Command::Restore {
            directory: directory.ok_or("the directory is missing")?,
            backup,
            node,
        });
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
    if no_passwords && !listen.ip().is_loopback() {
        return Err(format!(
            "--no-passwords is only for this machine, and {listen} can be reached from others"
        ));
    }
    let tls = match (tls_cert, tls_key) {
        (Some(certificate), Some(key)) => Some((certificate, key)),
        (None, None) => None,
        _ => return Err("TLS needs both --tls-cert and --tls-key".into()),
    };
    Ok(Command::Serve {
        directory: directory.ok_or("the directory is missing")?,
        listen,
        shards,
        node,
        access: AccessOptions { tls, no_passwords },
    })
}

/// Makes a cluster file that only its owner can read. Never replaces one, because the database would
/// be lost with its key.
fn new_cluster(
    path: &Path,
    nodes: &[String],
    shards: Option<u16>,
    copies: Option<u16>,
    restore: Option<&RestoreOptions>,
) -> Result<(), Error> {
    let copies = copies.unwrap_or(if nodes.len() < 3 { 1 } else { 3 });
    let backup = restore.map(open_backup).transpose()?;
    // Shards can move to other machines but not split, so there should be some to spare.
    let default = nodes.len().saturating_mul(8).min(1_024) as u16;
    let (content, shards) = match &backup {
        Some(backup) => {
            let content = backup.generate_cluster_with_copies(nodes, copies)?;
            (content, backup.shard_count())
        }
        None => {
            let shards = shards.unwrap_or(default);
            let content = Cluster::generate_with_copies(nodes, shards, copies)?;
            (content, shards)
        }
    };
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
        "made {} for {} nodes and {shards} shards{}. It has a private key, so keep it secret",
        path.display(),
        nodes.len(),
        match copies {
            1 => String::new(),
            n => format!(", with {n} copies of each"),
        }
    );
    Ok(())
}

fn open_backup(options: &RestoreOptions) -> Result<Backup, Error> {
    let backup = Backup::open(&options.backup)?;
    match &options.until {
        Some(time) => backup.until_text(time),
        None => Ok(backup),
    }
}

fn restore(
    directory: &Path,
    options: &RestoreOptions,
    node: Option<&(PathBuf, u16)>,
) -> Result<(), Error> {
    let backup = open_backup(options)?;
    let directory_name = directory.display();
    match node {
        Some((cluster, node)) => {
            let time = backup.restore_node(directory, &read_cluster(cluster)?, *node)?;
            println!("restored node {node} in {directory_name}, as of {time}");
        }
        None => {
            backup.restore(directory)?;
            let time = backup.as_of_text();
            println!("restored {directory_name}, as of {time}");
        }
    }
    Ok(())
}

fn read_cluster(path: &Path) -> Result<Cluster, Error> {
    let content = fs::read_to_string(path)
        .map_err(|e| Error::Cluster(format!("can't read {}: {e}", path.display())))?;
    Cluster::parse(&content)
}

/// Prints one line for each node, with ranges of shards such as `0-3 7`. If there are several copies,
/// there is a line for those that the node leads, and one for all that it has.
fn show_shards(cluster: &Cluster) -> Result<(), Error> {
    let mut lines = BTreeMap::<_, Vec<u16>>::new();
    for place in cluster.shards()? {
        let mut add = |node: Option<u16>, what| {
            let is_away = node.is_none() || what == " (not running)";
            let line = lines.entry((is_away, node, what)).or_default();
            line.push(place.shard.0);
        };
        add(
            place.node,
            match place.is_running {
                true => "",
                false if place.node.is_none() => "",
                false => " (not running)",
            },
        );
        for node in place.copies.iter().flatten() {
            add(Some(*node), " has copies of");
        }
        for node in &place.joining {
            add(Some(*node), " is getting copies of");
        }
    }
    for ((_, node, what), shards) in lines {
        let node = node.map_or("nowhere to be found".into(), |n| format!("node {n}"));
        println!("{node}{what}: {}", ranges(&shards));
    }
    Ok(())
}

fn ranges(shards: &[u16]) -> String {
    let mut ranges = Vec::<(u16, u16)>::new();
    for shard in shards {
        match ranges.last_mut() {
            Some((_, last)) if *last + 1 == *shard => *last = *shard,
            _ => ranges.push((*shard, *shard)),
        }
    }
    let ranges = ranges.iter().map(|(first, last)| match first == last {
        true => first.to_string(),
        false => format!("{first}-{last}"),
    });
    ranges.collect::<Vec<_>>().join(" ")
}

fn open_node(directory: &Path, options: &NodeOptions) -> Result<Database, Error> {
    let cluster = read_cluster(&options.cluster)?;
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
    let count = database.shard_count();
    if shards.is_some_and(|n| n != count) {
        println!("--shards is ignored, because the database has {count} shards already");
    }
    Ok(database)
}

fn serve_options(access: &AccessOptions) -> Result<ServeOptions, Error> {
    let read = |path: &Path| {
        fs::read(path).map_err(|e| {
            let message = format!("can't read {}: {e}", path.display());
            Error::Io(std::io::Error::new(e.kind(), message))
        })
    };
    let tls = access.tls.as_ref();
    let tls = tls.map(|(certificate, key)| Tls::new(&read(certificate)?, &read(key)?));
    Ok(ServeOptions {
        tls: tls.transpose()?,
        no_passwords: access.no_passwords,
    })
}

/// Whether every user of the machine can read a file, or what is in a folder.
fn is_for_all(path: &Path) -> bool {
    #[cfg(unix)]
    return fs::metadata(path).is_ok_and(|file| {
        let mode = std::os::unix::fs::PermissionsExt::mode(&file.permissions());
        // The files in a folder can be opened by their names without the right to list them.
        mode & if file.is_dir() { 0o001 } else { 0o004 } != 0
    });
    #[cfg(not(unix))]
    false
}

/// What the operator should know about who can connect.
fn notes(address: SocketAddr, database: &Database, options: &ServeOptions) -> Vec<&'static str> {
    let is_open = !address.ip().is_loopback();
    let mut notes = Vec::new();
    if options.no_passwords {
        notes.push("everybody on this machine can connect without a password");
    } else if is_open && !database.has_passwords() {
        notes.push(
            "only clients on this machine can connect until a user has a password: \
             CREATE USER ann PASSWORD '...'",
        );
    }
    if is_open && options.tls.is_none() {
        notes.push(
            "connections aren't encrypted, so others in the network could read them. \
             Use --tls-cert and --tls-key",
        );
    }
    notes
}

fn run(command: Command) -> Result<(), Error> {
    match command {
        Command::Help => println!("{HELP}"),
        Command::ShowShards { cluster } => show_shards(&read_cluster(&cluster)?)?,
        Command::MoveShard {
            cluster,
            shard,
            from,
            to,
        } => {
            let cluster = read_cluster(&cluster)?;
            match from {
                Some(from) => {
                    cluster.move_copy(ShardId(shard), from, to)?;
                    println!("node {to} has a copy of shard {shard}, and node {from} doesn't");
                }
                None => {
                    cluster.move_shard(ShardId(shard), to)?;
                    println!("shard {shard} is on node {to}");
                }
            }
        }
        Command::ReplaceNode { cluster, old, new } => {
            let moved = read_cluster(&cluster)?.replace_node(old, new)?;
            println!("moved {moved} shards from node {old} to node {new}");
        }
        Command::SetCopies { cluster, copies } => {
            read_cluster(&cluster)?.set_copies(copies)?;
            println!("each shard has {copies} copies now");
        }
        Command::NewCluster {
            file,
            nodes,
            shards,
            copies,
            restore,
        } => new_cluster(&file, &nodes, shards, copies, restore.as_ref())?,
        Command::Restore {
            directory,
            backup,
            node,
        } => restore(&directory, &backup, node.as_ref())?,
        Command::Serve {
            directory,
            listen,
            shards,
            node,
            access,
        } => {
            let options = serve_options(&access)?;
            // Take the port first, so that a second server doesn't create anything.
            let listener = TcpListener::bind(listen)?;
            let database = match node {
                Some(options) => open_node(&directory, &options)?,
                None => open(&directory, shards)?,
            };
            let address = listener.local_addr()?;
            println!("ready on {address}");
            for note in notes(address, &database, &options) {
                println!("note: {note}");
            }
            if database.has_passwords() && is_for_all(&directory) {
                println!(
                    "note: every user of this machine can read {} without a password. \
                     Use chmod 700",
                    directory.display()
                );
            }
            if let Some((_, key)) = access.tls.as_ref().filter(|(_, key)| is_for_all(key)) {
                println!(
                    "note: every user of this machine can read {}, and pretend to be this server. \
                     Use chmod 600",
                    key.display()
                );
            }
            let end = std::future::pending();
            poneglyph::serve_with(Arc::new(database), listener, options, end)?;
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
