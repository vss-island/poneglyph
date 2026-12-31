//! Indexes: entries in the store that find rows by other columns than those of the primary key.
//!
//! Each shard has the entries for its own rows. It makes them from the rows alone, so the log only says which
//! indexes there are. For a table that has rows already, that happens a bit at a time, between requests.
//!
//! An entry is the beginning of its row's values, then the row's key. The entries are a second
//! table, as it were, and [`OldRows`](crate::old_rows::OldRows) also keeps those that were removed a
//! short while ago. A read at a time can find entries that its rows didn't have then, but it never misses one. So
//! it has to compare each with the row, see [`Index::fits`].

use std::fmt;
use std::sync::{Arc, OnceLock};

use crate::numbers::{RowPlace, TableNumber, Time};
use crate::record::take;
use crate::sql::addition::load_row;
use crate::sql::catalog::Table;
use crate::sql::value::{Type, Value};
use crate::types::{RowKey, RowRange};

/// The most bytes of the values in an entry. What is longer is cut off, and then entries with the same bytes
/// aren't in the order of their values.
pub(crate) const MAX_VALUES: usize = if cfg!(test) { 40 } else { 1_000 };

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Index {
    pub number: TableNumber,
    pub table: TableNumber,
    pub columns: Arc<[u16]>,
    pub known: Known,
    /// Reads of an earlier time can't use it. That is when the shard logged that there is this index, because what
    /// was removed before that isn't known. If additions from before the index are posted later, it is the time of the last
    /// one. They can come in another order, and then the entries that a row had between two of them aren't known.
    pub usable_from: Time,
    pub progress: Progress,
}

/// How much of an index is there. Rows that change always get their entries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Progress {
    /// Rows from this key on can still be without an entry.
    Building(Vec<u8>),
    Ready,
}

/// Whether a shard can use an index for a read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Usable {
    Yes,
    NotYet,
    /// The shard has never heard of the index.
    Unknown,
}

/// What an index has about a row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IndexEntry {
    /// The values, then the key of the row.
    pub key: Vec<u8>,
    /// The length of the values.
    values: u16,
}

impl Index {
    /// The entry for a row with its key as in its [`RowKey`], or `None` if that can't be read. Inside that, there is `None`
    /// if the index leaves the row out.
    pub fn entry(&self, key: &[u8], row: &[u8]) -> Option<Option<IndexEntry>> {
        let known = self.known.parsed(&self.columns)?;
        let row = known.row(row)?;
        let is_in = known.only.is_none_or(|column| {
            let value = row.get(usize::from(column));
            value == Some(&Value::Bool(true))
        });
        Some(is_in.then(|| self.entry_of(key, &row)))
    }

    /// Whether the entries depend on a column, as far as the shard knows.
    pub fn reads(&self, column: u16) -> bool {
        // Values that short rows lack can be worked out from other columns.
        let is_needed = |known: &Parsed| {
            let table = known.table.as_ref();
            let is_marked =
                |(_, reads): &(_, Vec<bool>)| reads.get(usize::from(column)) == Some(&true);
            known.only == Some(column) || table.is_some_and(is_marked)
        };
        self.columns.contains(&column) || self.known.parsed(&self.columns).is_none_or(is_needed)
    }

    fn entry_of(&self, key: &[u8], row: &[Value]) -> IndexEntry {
        let mut out = Vec::new();
        for column in &*self.columns {
            put_value(row.get(usize::from(*column)), &mut out);
            if out.len() >= MAX_VALUES {
                out.truncate(MAX_VALUES);
                break;
            }
        }
        let values = out.len() as u16;
        out.extend(key);
        IndexEntry { key: out, values }
    }

    /// Whether a row has an entry with this key.
    pub fn fits(&self, entry: &[u8], key: &[u8], row: &[u8]) -> bool {
        self.entry(key, row)
            .flatten()
            .is_some_and(|e| e.key == entry)
    }

    /// The table that the entries are in among the old rows. The number of an index can also be that of a table, see
    /// [`Unique`](crate::sql::catalog::Unique).
    pub fn old_table(&self) -> TableNumber {
        TableNumber::new(self.number.get() | 1 << 31)
    }

    /// The key of an entry among the old rows. All have the same place, because the store doesn't know those of the
    /// rows.
    pub fn old_key(&self, entry: &IndexEntry) -> RowKey {
        RowKey {
            table: self.old_table(),
            place: RowPlace::new(0),
            key: entry.key.as_slice().into(),
        }
    }
}

impl IndexEntry {
    /// What is stored with its key.
    pub fn value(&self) -> [u8; 2] {
        self.values.to_le_bytes()
    }

    /// The key of the row that an entry is for, and whether its values can have been cut off.
    pub fn row_key<'a>(key: &'a [u8], mut value: &[u8]) -> Option<(&'a [u8], bool)> {
        let values = usize::from(u16::from_le_bytes(take(&mut value)?));
        Some((key.get(values..)?, values >= MAX_VALUES))
    }
}

/// What an index knows of its table, besides the columns. It is stored as it is here.
#[derive(Clone)]
pub(crate) struct Known {
    bytes: Arc<[u8]>,
    parsed: Arc<OnceLock<Option<Parsed>>>,
}

#[derive(Default)]
struct Parsed {
    /// Only rows that have `true` in this column get an entry.
    only: Option<u16>,
    /// See [`Known::new`].
    missing: Vec<(u16, Value)>,
    /// The table as it was when it got the index, and the columns that the index needs.
    table: Option<(Table, Vec<bool>)>,
}

/// Comes before [`Parsed::only`]. No column has such a number.
const ONLY: u16 = u16::MAX - 1;
/// Comes before the definition of the table.
const TABLE: u16 = u16::MAX;

impl Known {
    /// Columns can be added to a table when it has rows. These rows end before such columns, and mean the values that are
    /// given here. Nulls can be left out.
    pub fn new<'a>(only: Option<u16>, missing: impl Iterator<Item = (u16, &'a Value)>) -> Self {
        let mut out = Self::only_bytes(only);
        for (column, value) in missing.filter(|(_, value)| !value.is_null()) {
            out.extend(column.to_le_bytes());
            value.store(&mut out);
        }
        Self::from_bytes(out.into())
    }

    /// The same if what is missing has to be worked out from the rest of the row. The definition of the table says how.
    pub fn with_table(only: Option<u16>, definition: &[u8]) -> Self {
        let mut out = Self::only_bytes(only);
        out.extend(TABLE.to_le_bytes());
        out.extend(definition);
        Self::from_bytes(out.into())
    }

    fn only_bytes(only: Option<u16>) -> Vec<u8> {
        let only = only.map(|column| [ONLY.to_le_bytes(), column.to_le_bytes()].concat());
        only.unwrap_or_default()
    }

    pub fn from_bytes(bytes: Arc<[u8]>) -> Self {
        Self {
            bytes,
            parsed: Arc::default(),
        }
    }

    /// Whether there is more in the bytes than values.
    pub fn has_more(bytes: &[u8]) -> bool {
        let first = bytes.first_chunk().map(|first| u16::from_le_bytes(*first));
        first.is_some_and(|first| first >= ONLY)
    }

    pub fn bytes(&self) -> &Arc<[u8]> {
        &self.bytes
    }

    fn parsed(&self, columns: &[u16]) -> Option<&Parsed> {
        let parsed = self
            .parsed
            .get_or_init(|| Parsed::new(&self.bytes, columns));
        parsed.as_ref()
    }
}

impl Parsed {
    fn new(mut bytes: &[u8], columns: &[u16]) -> Option<Self> {
        let mut parsed = Self::default();
        while !bytes.is_empty() {
            match u16::from_le_bytes(take(&mut bytes)?) {
                ONLY => parsed.only = Some(u16::from_le_bytes(take(&mut bytes)?)),
                TABLE => {
                    let definition = std::mem::take(&mut bytes);
                    let table = Table::decode(TableNumber::new(0), "", definition)?;
                    let mut reads = vec![false; table.columns.len()];
                    for column in columns.iter().chain(&parsed.only) {
                        *reads.get_mut(usize::from(*column))? = true;
                    }
                    table.mark_needed(&mut reads);
                    parsed.table = Some((table, reads));
                }
                column => parsed.missing.push((column, Value::load(&mut bytes)?)),
            }
        }
        Some(parsed)
    }

    /// The values that the index needs, and maybe others.
    fn row(&self, stored: &[u8]) -> Option<Vec<Value>> {
        if let Some((table, reads)) = &self.table {
            let mut row = vec![Value::Null; reads.len()];
            table.decode_columns(stored, reads, &mut row)?;
            return Some(row);
        }
        let mut row = load_row(stored)?;
        let count = row.len();
        for (column, value) in &self.missing {
            let column = usize::from(*column);
            if column >= count {
                row.resize(row.len().max(column + 1), Value::Null);
                row[column] = value.clone();
            }
        }
        Some(row)
    }
}

impl PartialEq for Known {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }
}

impl Eq for Known {}

impl fmt::Debug for Known {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Known({:?})", self.bytes)
    }
}

/// Adds the form that a value has in an entry. The order is that of the values, and null is the last.
pub(crate) fn put_value(value: Option<&Value>, out: &mut Vec<u8>) {
    match value {
        None | Some(Value::Null) => out.push(1),
        Some(value) => {
            out.push(0);
            value.store_sorted(out);
        }
    }
}

/// Takes one value off the front of `input` that [`put_value`] has put there.
pub(crate) fn take_value(input: &mut &[u8], ty: Type) -> Option<Value> {
    match take(input)? {
        [0] => Value::load_sorted(input, ty),
        [1] => Some(Value::Null),
        _ => None,
    }
}

/// The first bytes after all those that begin with `prefix`.
pub(crate) fn after_all(mut prefix: Vec<u8>) -> Option<Vec<u8>> {
    while prefix.pop_if(|b| *b == u8::MAX).is_some() {}
    *prefix.last_mut()? += 1;
    Some(prefix)
}

/// The same range for entries whose values are cut off. It can have more of them than those that match.
pub(crate) fn shortened(mut range: RowRange) -> RowRange {
    range.start.truncate(MAX_VALUES);
    if let Some(end) = &mut range.end
        && end.len() > MAX_VALUES
    {
        end.truncate(MAX_VALUES);
        range.end = after_all(std::mem::take(end));
    }
    range
}

#[cfg(test)]
mod tests {
    use super::*;

    fn index() -> Index {
        Index {
            number: TableNumber::new(9),
            table: TableNumber::new(1),
            columns: [2, 0].into(),
            known: Known::from_bytes([].into()),
            usable_from: Time::ZERO,
            progress: Progress::Ready,
        }
    }

    #[test]
    fn entries_have_the_order_of_their_values_and_know_their_row() {
        let text = |s: &str| Value::Text(s.into());
        let long = "x".repeat(2 * MAX_VALUES);
        // The rows in their order, by the third column and then the first one.
        let rows = [
            [Value::Int(-1), text("a")],
            [Value::Int(3), text("a")],
            [Value::Null, text("a")],
            [Value::Int(0), text("a\0")],
            [Value::Int(0), text("ab")],
            [Value::Int(0), text(&long)],
            [Value::Int(-5), Value::Null],
        ];
        let entries = rows.map(|[a, c]| {
            let entry = index().entry_of(b"\x07row", &[a.clone(), Value::Bool(true), c.clone()]);
            let (row, is_cut) = IndexEntry::row_key(&entry.key, &entry.value()).unwrap();
            assert_eq!(row, b"\x07row");
            assert_eq!(is_cut, entry.key.len() == MAX_VALUES + 4);
            if !is_cut {
                let mut input = &*entry.key;
                assert_eq!(take_value(&mut input, Type::Text), Some(c));
                assert_eq!(take_value(&mut input, Type::Int8), Some(a));
                assert_eq!(input, b"\x07row");
            }
            entry.key
        });
        assert!(entries.is_sorted());
        assert!(entries[5].len() == MAX_VALUES + 4 && entries[4].len() < MAX_VALUES);
    }

    #[test]
    fn a_row_from_before_a_column_was_added_has_an_entry_with_its_value() {
        let values = [Value::Int(8), Value::Int(9), Value::Null];
        let known = Known::new(None, (1..).zip(&values));
        let index = Index { known, ..index() };
        let entry = |row: &[Value]| {
            let stored = crate::sql::catalog::encode_row(row);
            index.entry(b"row", &stored).unwrap().unwrap()
        };
        let full = |third| index.entry_of(b"row", &[Value::Int(1), Value::Int(8), third]);
        assert_eq!(entry(&[Value::Int(1)]), full(Value::Int(9)));
        assert_eq!(entry(&[Value::Int(1), Value::Int(8)]), full(Value::Int(9)));
        let with_null = [Value::Int(1), Value::Int(8), Value::Null];
        assert_eq!(entry(&with_null), full(Value::Null));
    }

    #[test]
    fn an_index_can_leave_out_rows() {
        let values = [Value::Bool(true)];
        // The third column says which, and rows without it mean true.
        let known = Known::new(Some(2), (2..).zip(&values));
        assert!(Known::has_more(known.bytes()));
        let known = Known::from_bytes(known.bytes().clone());
        let columns = [0].into();
        let index = Index {
            known,
            columns,
            ..index()
        };
        assert!(index.reads(0) && !index.reads(1) && index.reads(2));
        let has_entry = |row: &[Value]| {
            let stored = crate::sql::catalog::encode_row(row);
            index.entry(b"row", &stored).unwrap().is_some()
        };
        let [one, two] = [1, 2].map(Value::Int);
        assert!(has_entry(&[one.clone(), two.clone()]));
        assert!(has_entry(&[one.clone(), two.clone(), Value::Bool(true)]));
        assert!(!has_entry(&[one.clone(), two.clone(), Value::Bool(false)]));
        assert!(!has_entry(&[one, two, Value::Null]));
    }

    #[test]
    fn a_shortened_range_misses_nothing() {
        let bytes = |last: u8| [vec![7; MAX_VALUES], vec![last]].concat();
        let range = |start, end| RowRange { start, end };
        let cut = vec![7; MAX_VALUES];
        let mut next = cut.clone();
        next[MAX_VALUES - 1] = 8;
        assert_eq!(
            shortened(range(bytes(3), Some(bytes(5)))),
            range(cut, Some(next))
        );
        let short = range(vec![1], Some(vec![2]));
        assert_eq!(shortened(short.clone()), short);
        let highest = vec![u8::MAX; MAX_VALUES + 1];
        assert_eq!(shortened(range(Vec::new(), Some(highest))).end, None);
    }
}
