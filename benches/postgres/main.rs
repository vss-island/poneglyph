//! Compares Poneglyph with a Postgres on the same machine. Run it with `cargo bench`.
//!
//! Both are used in the same way: clients on local connections that each send one transaction, wait
//! until it is on disk, and send the next. At the end, the number of transfers in the database must
//! be the number of confirmed ones, and all balances must add up to zero.

mod client;
mod systems;
mod workload;

use std::io;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicU8, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use client::Client;
use systems::{Kind, Server, Size};
use workload::{Report, Rng, Uuid, WORKLOADS, Workload};

const HELP: &str = "\
Usage: cargo bench -- [options]

Options:
  --seconds <number>    How long to measure each line (default 5)
  --clients <numbers>   Numbers of connections to try (default 1,32,128)
  --only <names>        Only these workloads, for example one-shard,across-50
  --system <name>       Only poneglyph or only postgres
  --shards <number>     Shards of Poneglyph (default: one for each CPU, but at least 2)
  --nodes <number>      Nodes of Poneglyph, all on this machine (default 1)
  --copies <number>     On how many nodes each shard is (default 1)
  --accounts <number>   Number of accounts (default 100000)
  --dir <directory>     Where the databases go. It must be on a real disk.
  --postgres <directory>  Where initdb and postgres are (default /usr/lib/postgresql/16/bin)

PONEGLYPH_BENCH_PROGRAM can name another build of the server, to compare the two.";

struct Options {
    seconds: f64,
    clients: Vec<usize>,
    only: Option<Vec<String>>,
    systems: Vec<Kind>,
    size: Size,
    accounts: usize,
    dir: PathBuf,
    postgres: PathBuf,
}

fn options() -> Result<Option<Options>, String> {
    let cpus = thread::available_parallelism().map_or(1, usize::from);
    let mut options = Options {
        seconds: 5.0,
        clients: vec![1, 32, 128],
        only: None,
        systems: vec![Kind::Postgres, Kind::Poneglyph],
        size: Size {
            shards: cpus.clamp(2, 1024) as u16,
            nodes: 1,
            copies: 1,
        },
        accounts: 100_000,
        dir: env!("CARGO_TARGET_TMPDIR").into(),
        postgres: "/usr/lib/postgresql/16/bin".into(),
    };
    let mut args = std::env::args().skip(1);
    while let Some(name) = args.next() {
        match name.as_str() {
            "--bench" => continue, // Cargo adds this.
            "--help" => return Ok(None),
            _ => {}
        }
        let value = args.next().ok_or(format!("{name} needs a value"))?;
        let wrong = |_| format!("{name} can't be {value}");
        let list = || value.split(',').map(str::to_string);
        match name.as_str() {
            "--seconds" => options.seconds = value.parse().map_err(|_| wrong(()))?,
            "--clients" => {
                let clients: Result<_, _> = list().map(|n| n.parse()).collect();
                options.clients = clients.map_err(|_| wrong(()))?;
            }
            "--only" => {
                let is_known = |name: &String| WORKLOADS.iter().any(|w| w.name == name);
                if !list().all(|name| is_known(&name)) {
                    let names = WORKLOADS.map(|w| w.name).join(", ");
                    return Err(format!("the workloads are {names}"));
                }
                options.only = Some(list().collect());
            }
            "--system" => {
                options
                    .systems
                    .retain(|s| s.name().eq_ignore_ascii_case(&value));
                if options.systems.is_empty() {
                    return Err(wrong(()));
                }
            }
            "--shards" => {
                options.size.shards = value.parse().ok().filter(|n| *n > 1).ok_or(wrong(()))?;
            }
            "--nodes" => {
                options.size.nodes = value.parse().ok().filter(|n| *n > 0).ok_or(wrong(()))?;
            }
            "--copies" => options.size.copies = value.parse().map_err(|_| wrong(()))?,
            "--accounts" => options.accounts = value.parse().map_err(|_| wrong(()))?,
            "--dir" => options.dir = value.into(),
            "--postgres" => options.postgres = value.into(),
            _ => return Err(format!("there is no option {name}")),
        }
    }
    if options.accounts < 2 * usize::from(options.size.shards) {
        return Err("there must be at least two accounts for each shard".into());
    }
    Ok(Some(options))
}

const WARMING_UP: u8 = 0;
const MEASURING: u8 = 1;
const DONE: u8 = 2;

struct Measured {
    /// How long each statement took, in microseconds, sorted.
    times: Vec<u32>,
    /// The same for the reports.
    reports: Vec<u32>,
    /// All transfers that were confirmed, including those while warming up.
    confirmed: u64,
    /// How often a transaction had to be sent again, because another one had changed its accounts.
    retries: u64,
    seconds: f64,
    server_cpu: f64,
}

fn measure(
    server: &Server,
    workload: &Workload,
    accounts: &[Uuid],
    options: &Options,
    clients: usize,
    seed: u64,
) -> io::Result<Measured> {
    let phase = AtomicU8::new(WARMING_UP);
    let connections = (0..clients).map(|i| server.connect(i, workload.batch));
    let connections = connections.collect::<io::Result<Vec<_>>>()?;
    let reporter = workload.report.map(|report| {
        let client = Client::connect(server.addresses[0])?;
        Ok::<_, io::Error>((client, report.sql()))
    });
    let reporter = reporter.transpose()?;
    thread::scope(|scope| {
        let phase = &phase;
        let report = |(mut client, sql): (Client, &'static str)| {
            move || {
                let mut times = Vec::new();
                while phase.load(Ordering::Relaxed) != DONE {
                    let start = Instant::now();
                    client.query(sql)?;
                    if phase.load(Ordering::Relaxed) == MEASURING {
                        times.push(start.elapsed().as_micros() as u32);
                    }
                }
                Ok::<_, io::Error>(times)
            }
        };
        let reporter = reporter.map(|r| scope.spawn(report(r)));
        let run = |mut client: Client, mut rng: Rng| {
            move || {
                let mut times = Vec::new();
                let mut confirmed = 0;
                let mut retries = 0;
                loop {
                    if phase.load(Ordering::Relaxed) == DONE {
                        return Ok((times, confirmed, retries));
                    }
                    let postings = (0..workload.batch)
                        .map(|_| workload.next(accounts, options.size.shards, &mut rng));
                    let request = server.kind.request(&postings.collect::<Vec<_>>());
                    let start = Instant::now();
                    let again = match request.send(&mut client) {
                        Ok(again) => again,
                        Err(e) => {
                            phase.store(DONE, Ordering::Relaxed);
                            return Err(e);
                        }
                    };
                    let time = start.elapsed();
                    confirmed += workload.batch as u64;
                    // Counts all that end in time, whenever they began. Leaving some out would be
                    // worse for the slower system.
                    if phase.load(Ordering::Relaxed) == MEASURING {
                        times.push(time.as_micros() as u32);
                        retries += again;
                    }
                }
            }
        };
        let threads: Vec<_> = connections
            .into_iter()
            .enumerate()
            .map(|(i, client)| scope.spawn(run(client, Rng(seed << 32 | i as u64))))
            .collect();
        let next =
            |from, to| phase.compare_exchange(from, to, Ordering::Relaxed, Ordering::Relaxed);
        thread::sleep(Duration::from_secs(1));
        let before = server.cpu_times();
        let start = Instant::now();
        let _ = next(WARMING_UP, MEASURING);
        thread::sleep(Duration::from_secs_f64(options.seconds));
        // Before the clients hang up, because then their Postgres processes end and don't count.
        let after = server.cpu_times().into_iter();
        let _ = next(MEASURING, DONE);
        let seconds = start.elapsed().as_secs_f64();
        let server_cpu = after
            .map(|(id, time)| time - before.get(&id).unwrap_or(&0.0))
            .sum();
        let mut all = Measured {
            times: Vec::new(),
            reports: Vec::new(),
            confirmed: 0,
            retries: 0,
            seconds,
            server_cpu,
        };
        for thread in threads {
            let (times, confirmed, retries) = thread.join().expect("a client panicked")?;
            all.times.extend(times);
            all.confirmed += confirmed;
            all.retries += retries;
        }
        if let Some(thread) = reporter {
            all.reports = thread.join().expect("the reporting client panicked")?;
        }
        all.times.sort_unstable();
        all.reports.sort_unstable();
        Ok(all)
    })
}

/// Posts so many transfers. Returns how many it were.
fn fill(server: &Server, accounts: &[Uuid], options: &Options, count: usize) -> io::Result<u64> {
    const CLIENTS: usize = 8;
    let like = WORKLOADS.iter().find(|w| w.batch > 1);
    let like = like.expect("there is one with batches");
    let batches = count.div_ceil(CLIENTS * like.batch);
    let post = |seed| {
        let mut client = server.connect(0, like.batch)?;
        let mut rng = Rng(u64::MAX - seed);
        for _ in 0..batches {
            let postings =
                (0..like.batch).map(|_| like.next(accounts, options.size.shards, &mut rng));
            let request = server.kind.request(&postings.collect::<Vec<_>>());
            request.send(&mut client)?;
        }
        Ok::<_, io::Error>(())
    };
    thread::scope(|scope| {
        let threads: Vec<_> = (0..CLIENTS as u64)
            .map(|seed| scope.spawn(move || post(seed)))
            .collect();
        let mut threads = threads.into_iter();
        threads.try_for_each(|t| t.join().expect("a client panicked"))
    })?;
    Ok((CLIENTS * batches * like.batch) as u64)
}

fn run(options: &Options) -> io::Result<()> {
    println!(
        "| Workload | Clients | System | Transfers/s | Median | 99% | Longest | Server CPU per transfer | Sent again | Reports/s |"
    );
    println!("| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    let is_wanted = |w: &&Workload| {
        let only = options.only.as_ref();
        only.is_none_or(|only| only.iter().any(|name| name == w.name))
    };
    for workload in WORKLOADS.iter().filter(is_wanted) {
        for kind in &options.systems {
            // A new database each time, so that no line depends on the ones before.
            let server = Server::start(*kind, &options.dir, &options.size, &options.postgres)?;
            let accounts = workload::accounts(options.accounts, options.size.shards, &mut Rng(1));
            let mut client = Client::connect(server.addresses[0])?;
            kind.open_accounts(&mut client, &accounts)?;
            let mut confirmed = match workload.report {
                Some(Report::Transfers(count)) => fill(&server, &accounts, options, count)?,
                _ => 0,
            };
            for (clients, seed) in options.clients.iter().zip(1..) {
                let measured = measure(&server, workload, &accounts, options, *clients, seed)?;
                confirmed += measured.confirmed;
                let count = measured.times.len();
                if count == 0 {
                    return Err(io::Error::other("nothing was confirmed in time"));
                }
                let transfers = (count * workload.batch) as f64;
                let reports = match workload.report {
                    Some(_) => format!("{:.1}", measured.reports.len() as f64 / measured.seconds),
                    None => "-".into(),
                };
                println!(
                    "| {} | {clients} | {} | {:.0} | {:.2} ms | {:.2} ms | {:.2} ms | {:.1} µs | {:.0}% | {reports} |",
                    workload.name,
                    kind.name(),
                    transfers / measured.seconds,
                    f64::from(measured.times[count / 2]) / 1000.0,
                    f64::from(measured.times[count * 99 / 100]) / 1000.0,
                    f64::from(measured.times[count - 1]) / 1000.0,
                    measured.server_cpu * 1e6 / transfers,
                    measured.retries as f64 * 100.0 / count as f64,
                );
            }
            let (count, sum) = systems::totals(&mut client)?;
            if count != confirmed || sum != "0" {
                let name = kind.name();
                return Err(io::Error::other(format!(
                    "{name} has {count} transfers and balances of {sum}, but confirmed {confirmed}"
                )));
            }
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    let result = match options() {
        Ok(None) => {
            println!("{HELP}");
            return ExitCode::SUCCESS;
        }
        Ok(Some(options)) => run(&options).map_err(|e| e.to_string()),
        Err(e) => Err(format!("{e}\n\n{HELP}")),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}
