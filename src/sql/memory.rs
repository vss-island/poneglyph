//! Limits the memory of joins, subqueries, window functions and changes of many rows, because running out of it would end the whole process.
//!
//! The sizes are estimates that rather are too high. All of a node count together.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::error::{SqlError, code};
use super::value::Value;

/// The most bytes that all joins, subqueries, window functions and changes of a node can use together.
const LIMIT: usize = 1 << 30;
/// Reserving this much at a time keeps threads from getting in each other's way.
const CHUNK: usize = 64 << 10;
/// What the allocator may add to a piece of memory.
pub(super) const ALLOCATION: usize = 16;

/// Counts the bytes that are reserved. Clones share the count.
#[derive(Clone, Debug, Default)]
pub(crate) struct Meter(Arc<AtomicUsize>);

impl Meter {
    pub fn reserve(&self, bytes: usize) -> Result<Reserved, SqlError> {
        let mut reserved = Reserved {
            meter: self.clone(),
            reserved: 0,
            used: 0,
        };
        reserved.grow(bytes)?;
        Ok(reserved)
    }
}

/// Memory that counts until this is dropped.
#[derive(Debug)]
pub(crate) struct Reserved {
    meter: Meter,
    /// What the meter knows about.
    reserved: usize,
    used: usize,
}

impl Reserved {
    /// Another one of the same meter, for a thread that helps.
    pub fn beside(&self) -> Result<Self, SqlError> {
        self.meter.reserve(0)
    }

    #[allow(deprecated)] // The new name of `fetch_update` needs Rust 1.95.
    pub fn grow(&mut self, bytes: usize) -> Result<(), SqlError> {
        let used = self.used.saturating_add(bytes);
        if used > self.reserved {
            let more = (used - self.reserved).max(CHUNK);
            let add = |all: usize| all.checked_add(more).filter(|all| *all <= LIMIT);
            let count = &self.meter.0;
            if count
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, add)
                .is_err()
            {
                let message = format!(
                    "the queries and changes that are running would need more than {} MiB of memory",
                    LIMIT >> 20
                );
                return Err(SqlError::new(code::OUT_OF_MEMORY, message)
                    .hint("Add conditions that leave out more rows, or select fewer columns."));
            }
            self.reserved += more;
        }
        self.used = used;
        Ok(())
    }

    /// Notes that this much isn't used any more, but keeps it for later.
    pub fn reuse(&mut self, bytes: usize) {
        self.used = self.used.saturating_sub(bytes);
    }

    /// Takes over what another one has reserved of the same meter.
    pub fn add(&mut self, mut other: Self) {
        self.reserved += std::mem::take(&mut other.reserved);
        self.used += std::mem::take(&mut other.used);
    }

    /// Gives back what is above `bytes`.
    pub fn shrink_to(&mut self, bytes: usize) {
        self.used = self.used.min(bytes);
        let unused = self.reserved - self.used;
        self.meter.0.fetch_sub(unused, Ordering::Relaxed);
        self.reserved = self.used;
    }
}

impl Drop for Reserved {
    fn drop(&mut self) {
        self.shrink_to(0);
    }
}

/// The size of a list of values, including what they point to.
pub(super) fn size_of_values(values: &[Value]) -> usize {
    let values = values.iter().map(|value| {
        let elsewhere = match value {
            Value::Text(text) => ALLOCATION + text.len(),
            Value::Bytea(bytes) => ALLOCATION + bytes.len(),
            Value::Jsonb(json) => ALLOCATION + json.as_str().len(),
            Value::Numeric(n) => ALLOCATION + n.as_bigint_and_scale().0.bits() as usize / 8 + 8,
            Value::Enum(label) => 2 * ALLOCATION + label.name.len(),
            Value::Array(items) => ALLOCATION + size_of_values(items),
            _ => 0,
        };
        size_of::<Value>() + elsewhere
    });
    size_of::<Vec<Value>>() + ALLOCATION + values.sum::<usize>()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_is_not_used_any_more_is_used_first() {
        let mut memory = Meter::default().reserve(0).unwrap();
        for _ in 0..10 {
            memory.grow(LIMIT / 2).unwrap();
            memory.reuse(LIMIT / 2);
        }
        memory.grow(LIMIT / 2).unwrap();
        assert_eq!(memory.grow(LIMIT).unwrap_err().code, code::OUT_OF_MEMORY);
    }

    #[test]
    fn everything_reserved_is_given_back() {
        let meter = Meter::default();
        let count = || meter.0.load(Ordering::Relaxed);
        let mut a = meter.reserve(10).unwrap();
        assert_eq!(count(), CHUNK);
        a.grow(LIMIT / 2).unwrap();
        // Others can't have what is taken, and a refusal changes nothing.
        let before = count();
        assert_eq!(
            meter.reserve(LIMIT / 2).unwrap_err().code,
            code::OUT_OF_MEMORY
        );
        assert!(a.grow(usize::MAX).is_err());
        assert_eq!(count(), before);
        a.shrink_to(100);
        assert_eq!(count(), 100);
        let b = meter.reserve(LIMIT / 2).unwrap();
        drop((a, b));
        assert_eq!(count(), 0);
    }
}
