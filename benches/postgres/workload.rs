//! Which accounts pay each other.

use std::time::{SystemTime, UNIX_EPOCH};

pub type Uuid = [u8; 16];

pub struct Posting {
    pub id: Uuid,
    pub debit: Uuid,
    pub credit: Uuid,
    pub amount: i64,
}

#[derive(Clone, Copy, Debug)]
pub struct Workload {
    pub name: &'static str,
    /// Percent of the transfers whose accounts are on two shards. The id of each one is beside its
    /// debit account. `None` leaves accounts and ids where they fall, as an application does that
    /// doesn't care. Nothing of this matters to Postgres.
    pub across: Option<u32>,
    /// One side of every transfer is one of so many accounts.
    pub busy: Option<usize>,
    pub batch: usize,
    /// One more client asks for this again and again, without a pause.
    pub report: Option<Report>,
}

#[derive(Clone, Copy, Debug)]
pub enum Report {
    /// The sum of all balances.
    Balances,
    /// The number and the sum of all transfers. There are this many at the start.
    Transfers(usize),
}

pub const WORKLOADS: [Workload; 10] = [
    Workload {
        name: "one-shard",
        across: Some(0),
        busy: None,
        batch: 1,
        report: None,
    },
    Workload {
        name: "across-10",
        across: Some(10),
        busy: None,
        batch: 1,
        report: None,
    },
    Workload {
        name: "across-50",
        across: Some(50),
        busy: None,
        batch: 1,
        report: None,
    },
    Workload {
        name: "across-100",
        across: Some(100),
        busy: None,
        batch: 1,
        report: None,
    },
    Workload {
        name: "random-ids",
        across: None,
        busy: None,
        batch: 1,
        report: None,
    },
    Workload {
        name: "busy-one-shard",
        across: Some(0),
        busy: Some(4),
        batch: 1,
        report: None,
    },
    Workload {
        name: "busy-random-ids",
        across: None,
        busy: Some(4),
        batch: 1,
        report: None,
    },
    Workload {
        name: "batch-random-ids",
        across: None,
        busy: None,
        batch: 100,
        report: None,
    },
    Workload {
        name: "report-balances",
        across: None,
        busy: None,
        batch: 1,
        report: Some(Report::Balances),
    },
    Workload {
        name: "report-transfers",
        across: None,
        busy: None,
        batch: 1,
        report: Some(Report::Transfers(1_000_000)),
    },
];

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

    /// A UUIDv7 whose last 16 bits, which decide the shard, are `end`.
    fn uuid(&mut self, end: u16) -> Uuid {
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the clock is set");
        let random = self.next();
        let mut id = [0; 16];
        id[..6].copy_from_slice(&(millis.as_millis() as u64).to_be_bytes()[2..]);
        id[6..14].copy_from_slice(&random.to_be_bytes());
        id[6] = 0x70 | id[6] & 0x0f;
        id[8] = 0x80 | id[8] & 0x3f;
        id[14..].copy_from_slice(&end.to_be_bytes());
        id
    }
}

/// Accounts are spread evenly over the shards: account `i` is on shard `i % shards`.
pub fn accounts(count: usize, shards: u16, rng: &mut Rng) -> Vec<Uuid> {
    let highest = usize::from(u16::MAX) / usize::from(shards) * usize::from(shards);
    (0..count).map(|i| rng.uuid((i % highest) as u16)).collect()
}

impl Workload {
    pub fn next(&self, accounts: &[Uuid], shards: u16, rng: &mut Rng) -> Posting {
        let shards = usize::from(shards);
        let debit = rng.below(self.busy.unwrap_or(accounts.len()));
        // The other one is on the same shard or on one of the others.
        let distance = match self.across {
            Some(percent) if rng.below(100) >= percent as usize => 0,
            Some(_) => 1 + rng.below(shards - 1),
            None => rng.below(shards),
        };
        let credit = loop {
            let group = rng.below(accounts.len() / shards) * shards;
            let credit = group + (debit + distance) % shards;
            if credit != debit {
                break credit;
            }
        };
        let (mut debit, mut credit) = (accounts[debit], accounts[credit]);
        let end = match self.across {
            Some(_) => u16::from_be_bytes([debit[14], debit[15]]),
            None => rng.next() as u16,
        };
        // Busy accounts pay as often as they are paid.
        if self.busy.is_some() && rng.below(2) == 0 {
            (debit, credit) = (credit, debit);
        }
        Posting {
            id: rng.uuid(end),
            debit,
            credit,
            amount: 1 + rng.below(1000) as i64,
        }
    }
}
