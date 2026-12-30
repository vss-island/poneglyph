//! Keeps the blocks that were read lately, so that they don't have to be read and checked again.
//!
//! All stores of the process share the memory for it. Each run knows which of its own blocks are here, so finding one
//! takes no search. This file only decides which ones have to go: the one that has been here for the longest time and
//! that nobody has used since the last look at it.

use std::collections::VecDeque;
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{LazyLock, Mutex, PoisonError, Weak};

use super::run::Run;

/// The part of the machine's memory that blocks take at most: an eighth.
const PART: usize = 8;
/// If nobody says how much memory there is.
const DEFAULT: usize = 128 << 20;
const LEAST: usize = 16 << 20;

/// The one that all stores use, except in some tests.
pub(super) static SHARED: LazyLock<Cache> = LazyLock::new(|| {
    Cache::new(match cfg!(test) {
        // Simulations have to be the same each time, whatever other tests do.
        true => 0,
        false => memory().map_or(DEFAULT, |all| (all / PART).max(LEAST)),
    })
});

/// How much memory this process can have, on Linux.
fn memory() -> Option<usize> {
    let machine = fs::read_to_string("/proc/meminfo").ok()?;
    let line = machine.lines().find_map(|l| l.strip_prefix("MemTotal:"))?;
    let kilobytes: usize = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    // A container can have less.
    let container = ["memory.max", "memory/memory.limit_in_bytes"]
        .iter()
        .filter_map(|name| fs::read_to_string(format!("/sys/fs/cgroup/{name}")).ok())
        .find_map(|text| text.trim().parse().ok());
    Some((kilobytes << 10).min(container.unwrap_or(usize::MAX)))
}

pub(super) struct Cache {
    /// The most bytes to use.
    limit: usize,
    /// The bytes of all blocks that are here, or were and are still in use.
    used: AtomicUsize,
    /// The blocks in the order in which they came or were last looked at. Those of closed runs are gone already.
    blocks: Mutex<VecDeque<(Weak<Run>, usize)>>,
}

impl Cache {
    pub const fn new(limit: usize) -> Self {
        Self {
            limit,
            used: AtomicUsize::new(0),
            blocks: Mutex::new(VecDeque::new()),
        }
    }

    pub fn is_off(&self) -> bool {
        self.limit == 0
    }

    /// Counts a block of so many bytes until the result is dropped.
    pub fn count(&'static self, len: usize) -> Counted {
        self.used.fetch_add(len, Relaxed);
        Counted { cache: self, len }
    }

    /// Must be called for each block that a run keeps from now on. Makes room if there are too many.
    pub fn added(&self, run: Weak<Run>, block: usize) {
        let mut blocks = self.blocks.lock().unwrap_or_else(PoisonError::into_inner);
        blocks.push_back((run, block));
        // Each one that was used gets another chance, but only one, or this could go on for ever.
        for _ in 0..2 * blocks.len() {
            if self.used.load(Relaxed) <= self.limit {
                break;
            }
            let Some((run, block)) = blocks.pop_front() else {
                break;
            };
            if let Some(open) = run.upgrade()
                && !open.forget_block(block)
            {
                blocks.push_back((run, block));
            }
        }
        if blocks.len() > 1_000 + self.limit / 1_000 {
            blocks.retain(|(run, _)| run.strong_count() > 0);
        }
    }

    #[cfg(test)]
    pub fn used(&self) -> usize {
        self.used.load(Relaxed)
    }
}

pub(super) struct Counted {
    cache: &'static Cache,
    len: usize,
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.cache.used.fetch_sub(self.len, Relaxed);
    }
}
