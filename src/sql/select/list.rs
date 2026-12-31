//! Rows in few pieces of memory. A list of lists needs a piece for each row, and most of the time of a large join went there.

use serde::{Deserialize, Serialize};

use super::super::error::SqlError;
use super::super::expr::Expr;
use super::super::memory::{Reserved, size_of_values};
use super::super::plan::Select;
use super::super::value::Value;
use super::{Row, check_values};

/// So many rows are in a block at most. It has to be a power of two.
const BLOCK: usize = if cfg!(test) { 4 } else { 4096 };

/// Rows with the same number of columns, which can be none.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct List {
    width: usize,
    count: usize,
    /// So that a long list grows, and gets the rows of others, without moving any.
    blocks: Vec<Block>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Block {
    count: usize,
    values: Vec<Value>,
}

impl List {
    pub fn new(width: usize) -> Self {
        Self {
            width,
            ..Self::default()
        }
    }

    pub fn len(&self) -> usize {
        self.count
    }

    /// The numbers of the rows, in their order. Some can be left out.
    pub fn numbers(&self) -> impl Iterator<Item = u32> {
        let blocks = self.blocks.iter().enumerate();
        blocks.flat_map(|(i, block)| (0..block.count).map(move |row| (i * BLOCK + row) as u32))
    }

    /// The row with one of the [numbers](Self::numbers).
    #[inline]
    pub fn get(&self, number: u32) -> &[Value] {
        let number = number as usize;
        &self.blocks[number / BLOCK].values[number % BLOCK * self.width..][..self.width]
    }

    /// Returns the row as it is in the list.
    pub fn push(&mut self, row: impl IntoIterator<Item = Value>) -> &[Value] {
        if self.blocks.last().is_none_or(|block| block.count == BLOCK) {
            // Most lists are short.
            let room = if self.blocks.is_empty() { 0 } else { BLOCK };
            self.blocks.push(Block {
                count: 0,
                values: Vec::with_capacity(room * self.width),
            });
        }
        let block = self.blocks.last_mut().expect("there is one now");
        let before = block.values.len();
        block.values.extend(row);
        block.count += 1;
        self.count += 1;
        debug_assert_eq!(block.values.len(), block.count * self.width);
        &block.values[before..]
    }

    /// Adds the rows of another one that has the same columns.
    pub fn append(&mut self, mut other: Self) {
        if self.count == 0 {
            *self = other;
            return;
        }
        assert_eq!(self.width, other.width);
        self.count += other.count;
        self.blocks.append(&mut other.blocks);
    }

    pub fn into_rows(self) -> impl Iterator<Item = Vec<Value>> {
        self.blocks.into_iter().flat_map(move |block| {
            let mut values = block.values.into_iter();
            (0..block.count).map(move |_| values.by_ref().take(self.width).collect())
        })
    }

    /// The memory that it takes. The blocks can be half empty.
    pub fn size(&self) -> usize {
        let blocks = self.blocks.iter().map(|block| {
            size_of::<Block>() + size_of_values(&block.values) + size_of_val(&block.values[..])
        });
        blocks.sum()
    }
}

/// The rows of a query that only takes some columns of a table, in any order.
pub(super) struct Taken {
    columns: Vec<usize>,
    pub list: List,
}

impl Taken {
    /// Returns nothing if the query does more than that, or takes a column twice.
    pub fn new(select: &Select) -> Option<Self> {
        if select.grouping.is_some() || !select.order.is_empty() || select.distinct_on > 0 {
            return None;
        }
        let columns = select.output.iter().map(|e| match e {
            Expr::Column(column) => Some(*column),
            _ => None,
        });
        let columns: Vec<_> = columns.collect::<Option<_>>()?;
        let is_once = |(i, column): (usize, &usize)| !columns[..i].contains(column);
        columns.iter().enumerate().all(is_once).then(|| Self {
            list: List::new(columns.len()),
            columns,
        })
    }

    pub fn add(&mut self, row: Row, memory: Option<&mut Reserved>) -> Result<(), SqlError> {
        count(
            self.list.push(self.columns.iter().map(|i| row.value(*i))),
            memory,
        )
    }

    /// The same for a row whose values nobody needs any more. Those that aren't there come from `other`.
    pub fn take(
        &mut self,
        values: &mut [Value],
        other: impl Fn(usize) -> Value,
        memory: Option<&mut Reserved>,
    ) -> Result<(), SqlError> {
        let row = self.columns.iter().map(|i| match values.get_mut(*i) {
            Some(value) => std::mem::replace(value, Value::Null),
            None => other(*i),
        });
        count(self.list.push(row), memory)
    }
}

/// Counts the memory of a row, and refuses one that is too large.
fn count(row: &[Value], memory: Option<&mut Reserved>) -> Result<(), SqlError> {
    check_values(row)?;
    match memory {
        Some(memory) => memory.grow(size_of_values(row) + size_of_val(row)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(width: usize, rows: std::ops::Range<i64>) -> List {
        let mut list = List::new(width);
        for row in rows {
            let values = (0..width as i64).map(|i| Value::Int(10 * row + i));
            assert_eq!(list.push(values).len(), width);
        }
        list
    }

    #[test]
    fn a_list_keeps_the_order_of_its_rows() {
        for width in 0..3 {
            for (a, b, c) in [(0, 0, 0), (0, 3, 9), (4, 4, 5), (3, 12, 13), (1, 1, 1)] {
                let mut all = list(width, 0..a);
                all.append(list(width, a..b));
                all.append(list(width, b..c));
                let wanted: Vec<_> = list(width, 0..c).into_rows().collect();
                assert_eq!(all.len() as i64, c);
                let found: Vec<_> = all.numbers().map(|n| all.get(n).to_vec()).collect();
                assert_eq!(found, wanted);
                assert_eq!(all.into_rows().collect::<Vec<_>>(), wanted);
            }
        }
    }
}
