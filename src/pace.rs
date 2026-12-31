//! Long reads take turns with everything else that a shard does.

use std::cell::Cell;
use std::time::{Duration, Instant};

/// So many that looking at the time takes no time.
const ROWS_AT_ONCE: u32 = 16;

/// The same for a read that can meet a few large rows, where so many bytes count as another row.
const STRICT_ROWS_AT_ONCE: u32 = 8;
pub(crate) const BYTES_PER_ROW: usize = 512;

/// How long a read may go on before it has to pause.
pub(crate) struct Pace {
    until: Until,
    rows: Cell<u32>,
    /// How many of them, also for their size, there were since it last looked at the time.
    since: Cell<u32>,
    /// How many rows are read between two looks at the time.
    rows_at_once: u32,
}

enum Until {
    Time(Instant),
    /// So that a simulation can be repeated.
    #[cfg(test)]
    Rows(u32),
    End,
}

impl Pace {
    fn new(until: Until) -> Self {
        Self {
            until,
            rows: Cell::new(0),
            since: Cell::new(0),
            rows_at_once: ROWS_AT_ONCE,
        }
    }

    pub fn time(time: Duration) -> Self {
        Self::new(Until::Time(Instant::now() + time))
    }

    /// The same, but it looks at the time more often, because some rows can take longer than others.
    pub fn strict_time(time: Duration) -> Self {
        Self {
            rows_at_once: STRICT_ROWS_AT_ONCE,
            ..Self::time(time)
        }
    }

    #[cfg(test)]
    pub fn rows(rows: u32) -> Self {
        Self::new(Until::Rows(rows))
    }

    /// Never pauses.
    pub fn to_the_end() -> Self {
        Self::new(Until::End)
    }

    /// Must be called after each row. Whether the read should pause then.
    pub fn is_over(&self) -> bool {
        self.is_over_after(0)
    }

    /// The same after a row with so many bytes.
    pub fn is_over_after(&self, bytes: usize) -> bool {
        let rows = self.rows.get() + 1;
        self.rows.set(rows);
        match self.until {
            Until::Time(until) => {
                let more = u32::try_from(bytes / BYTES_PER_ROW).unwrap_or(u32::MAX);
                let since = self.since.get().saturating_add(more).saturating_add(1);
                let is_time = since >= self.rows_at_once;
                self.since.set(if is_time { 0 } else { since });
                is_time && Instant::now() >= until
            }
            #[cfg(test)]
            Until::Rows(count) => rows >= count,
            Until::End => false,
        }
    }
}
