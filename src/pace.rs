//! Long reads take turns with everything else that a shard does.

use std::cell::Cell;
use std::time::{Duration, Instant};

/// How many rows are read between two looks at the time.
const ROWS_AT_ONCE: u32 = 16;

/// How long a read may go on before it has to pause.
pub(crate) struct Pace {
    until: Until,
    rows: Cell<u32>,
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
        let rows = Cell::new(0);
        Self { until, rows }
    }

    pub fn time(time: Duration) -> Self {
        Self::new(Until::Time(Instant::now() + time))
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
        let rows = self.rows.get() + 1;
        self.rows.set(rows);
        match self.until {
            Until::Time(until) => rows.is_multiple_of(ROWS_AT_ONCE) && Instant::now() >= until,
            #[cfg(test)]
            Until::Rows(count) => rows >= count,
            Until::End => false,
        }
    }
}
