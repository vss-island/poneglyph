//! Lets several threads work on one query, if there are CPUs for it.

use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{LazyLock, Mutex, PoisonError};
use std::thread;

use super::error::SqlError;
use super::interrupt::{self, Interrupt};
use crate::actor::STACK_SIZE;

/// All of them on this machine. Clients that ask at the same time share the CPUs.
static HELPERS: AtomicUsize = AtomicUsize::new(0);
/// There can be so many. The system reads some files to find out, which takes longer than a small join.
static MOST: LazyLock<usize> =
    LazyLock::new(|| thread::available_parallelism().map_or(1, usize::from) - 1);

/// Helpers that nobody else gets until this is dropped.
struct Hired(usize);

impl Hired {
    /// Gets at most so many. Can get none.
    #[allow(deprecated)] // The new name of `fetch_update` needs Rust 1.95.
    fn new(wanted: usize) -> Self {
        if wanted == 0 {
            return Self(0);
        }
        let mut hired = 0;
        let _ = HELPERS.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |busy| {
            hired = wanted.min(MOST.saturating_sub(busy));
            Some(busy + hired)
        });
        Self(hired)
    }
}

impl Drop for Hired {
    fn drop(&mut self) {
        HELPERS.fetch_sub(self.0, Ordering::Relaxed);
    }
}

/// Splits `count` items into ranges with at least `least` of them, and does `f` for all ranges at the same time. The results
/// are in the order of the ranges.
pub(super) fn split<T: Send>(
    count: usize,
    least: usize,
    f: impl Fn(Range<usize>) -> Result<T, SqlError> + Sync,
) -> Result<Vec<T>, SqlError> {
    let hired = Hired::new((count / least).saturating_sub(1));
    if hired.0 == 0 {
        return Ok(vec![f(0..count)?]);
    }
    let ranges = hired.0 + 1;
    let range = |number| count * number / ranges..count * (number + 1) / ranges;
    work_on(ranges, hired, |number| f(range(number)))
}

/// Does `f` for each item, for several at the same time. The results are in the order of the items.
pub(super) fn each<I: Send, T: Send>(
    items: Vec<I>,
    f: impl Fn(I) -> Result<T, SqlError> + Sync,
) -> Result<Vec<T>, SqlError> {
    let hired = Hired::new(items.len().saturating_sub(1));
    let items: Vec<_> = items.into_iter().map(|i| Mutex::new(Some(i))).collect();
    work_on(items.len(), hired, |number| {
        let mut item = items[number].lock().unwrap_or_else(PoisonError::into_inner);
        let item = item.take().expect("nobody else has it");
        f(item)
    })
}

/// How many threads a statement can have at most.
pub(super) fn most() -> usize {
    *MOST + 1
}

fn work_on<T: Send>(
    count: usize,
    hired: Hired,
    f: impl Fn(usize) -> Result<T, SqlError> + Sync,
) -> Result<Vec<T>, SqlError> {
    let results: Vec<Mutex<Option<Result<T, SqlError>>>> =
        (0..count).map(|_| Mutex::new(None)).collect();
    let next = AtomicUsize::new(0);
    let work = || {
        loop {
            let number = next.fetch_add(1, Ordering::Relaxed);
            let Some(place) = results.get(number) else {
                return;
            };
            let result = f(number);
            *place.lock().unwrap_or_else(PoisonError::into_inner) = Some(result);
        }
    };
    let current = Interrupt::current();
    thread::scope(|scope| {
        for _ in 0..hired.0 {
            let current = current.clone();
            // An expression can be nested as deep as on any other thread.
            let helper = thread::Builder::new()
                .name("helper".into())
                .stack_size(STACK_SIZE);
            let start = helper.spawn_scoped(scope, || interrupt::during(current, work));
            if start.is_err() {
                break; // This thread does the rest.
            }
        }
        work();
    });
    let results = results.into_iter().map(|result| {
        let result = result.into_inner().unwrap_or_else(PoisonError::into_inner);
        result.expect("each has one")
    });
    results.collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::interrupt::Reason;

    #[test]
    fn the_results_come_in_order() {
        for count in [0, 1, 9, 10, 25, 1_000] {
            let parts = split(count, 10, |range| Ok(range.collect::<Vec<_>>())).unwrap();
            assert!(parts.len() == 1 || parts.iter().all(|part| part.len() >= 10));
            assert_eq!(parts.concat(), (0..count).collect::<Vec<_>>());
        }
        for count in 0..20 {
            let doubled = each((0..count).collect(), |i| Ok(2 * i)).unwrap();
            assert_eq!(doubled, (0..count).map(|i| 2 * i).collect::<Vec<_>>());
        }
    }

    #[test]
    fn helpers_end_with_their_statement() {
        let canceled = Interrupt::new(None, Some(Reason::Canceled));
        let ended = AtomicUsize::new(0);
        let parts = interrupt::during(Some(canceled), || {
            split(1_000, 1, |_| {
                ended.fetch_add(usize::from(interrupt::check().is_err()), Ordering::Relaxed);
                Ok(())
            })
        });
        assert_eq!(parts.unwrap().len(), ended.into_inner());
    }
}
