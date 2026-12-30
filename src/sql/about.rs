//! What is known about tables, views and so on besides what they are: what `COMMENT ON` has said, and who may use them.
//!
//! It is stored in front of the definition that it is about, in the same entry of the list of tables. So it goes away with it,
//! and keeps its place when that changes.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::catalog::encode_row;
use super::rights::Access;
use super::value::Value;

/// Says that an entry in the list of tables begins with comments. The definition itself comes after them.
pub(super) const COMMENT_VERSION: i64 = 25;

/// The parts of a table that are known by their names.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Part {
    Constraint = 0,
    Index = 1,
}

/// That of one entry of the list of tables. The comments are also on what belongs to it.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct About {
    /// On the table, the view, the sequence or the type itself.
    pub whole: Option<String>,
    /// By the positions of the columns of a table or a view.
    pub columns: BTreeMap<usize, String>,
    /// Those on the constraints and indexes of a table.
    pub parts: BTreeMap<(Part, String), String>,
    pub access: Access,
}

impl About {
    /// What it is for something new.
    pub fn of(access: Access) -> Self {
        Self {
            access,
            ..Self::default()
        }
    }

    fn has_comments(&self) -> bool {
        self.whole.is_some() || !self.columns.is_empty() || !self.parts.is_empty()
    }

    /// Whether there is one on a constraint or an index with this name.
    pub fn has(&self, name: &str) -> bool {
        self.parts.keys().any(|(_, known)| known == name)
    }

    /// Forgets those on something that is gone.
    pub fn forget(&mut self, name: &str) {
        self.parts.retain(|(_, known), _| known != name);
    }

    /// Keeps those on something that gets another name.
    pub fn rename(&mut self, name: &str, to: &str) {
        for part in [Part::Constraint, Part::Index] {
            if let Some(text) = self.parts.remove(&(part, name.into())) {
                self.parts.insert((part, to.into()), text);
            }
        }
    }

    /// Puts it in front of a definition.
    pub fn encode(&self, definition: Arc<[u8]>) -> Arc<[u8]> {
        self.access.encode(self.with_comments(definition))
    }

    fn with_comments(&self, definition: Arc<[u8]>) -> Arc<[u8]> {
        if !self.has_comments() {
            return definition;
        }
        let whole = self.whole.clone().map_or(Value::Null, Value::Text);
        let mut values = vec![Value::Int(COMMENT_VERSION), whole];
        values.push(Value::Int(self.columns.len() as i64));
        for (column, text) in &self.columns {
            values.extend([Value::Int(*column as i64), Value::Text(text.clone())]);
        }
        values.push(Value::Int(self.parts.len() as i64));
        for ((part, name), text) in &self.parts {
            let name = Value::Text(name.clone());
            values.extend([Value::Int(*part as i64), name, Value::Text(text.clone())]);
        }
        [&*encode_row(&values), &definition].concat().into()
    }

    /// Takes it off again. The rest is the definition. `None` if it is damaged.
    pub fn decode(definition: &[u8]) -> Option<(Self, &[u8])> {
        let (access, definition) = Access::decode(definition)?;
        let mut comments = Self {
            access,
            ..Self::default()
        };
        let mut rest = definition;
        if Value::load(&mut rest)? != Value::Int(COMMENT_VERSION) {
            return Some((comments, definition));
        }
        fn int(input: &mut &[u8]) -> Option<i64> {
            match Value::load(input)? {
                Value::Int(n) => Some(n),
                _ => None,
            }
        }
        fn text(input: &mut &[u8]) -> Option<String> {
            match Value::load(input)? {
                Value::Text(text) => Some(text),
                _ => None,
            }
        }
        comments.whole = match Value::load(&mut rest)? {
            Value::Null => None,
            Value::Text(text) => Some(text),
            _ => return None,
        };
        for _ in 0..int(&mut rest)? {
            let column = usize::try_from(int(&mut rest)?).ok()?;
            comments.columns.insert(column, text(&mut rest)?);
        }
        for _ in 0..int(&mut rest)? {
            let part = match int(&mut rest)? {
                0 => Part::Constraint,
                1 => Part::Index,
                _ => return None,
            };
            let name = text(&mut rest)?;
            comments.parts.insert((part, name), text(&mut rest)?);
        }
        comments.has_comments().then_some((comments, rest))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::rights::Role;

    #[test]
    fn comments_come_before_the_definition() {
        let definition: Arc<[u8]> = encode_row(&[Value::Int(2), Value::Text("rest".into())]);
        let none = About::default();
        assert_eq!(none.encode(definition.clone()), definition);
        assert_eq!(About::decode(&definition), Some((none, &*definition)));
        let some = About {
            whole: Some("all".into()),
            columns: [(0, "first".into()), (3, "last".into())].into(),
            parts: [
                ((Part::Constraint, "a".into()), "1".into()),
                ((Part::Index, "a".into()), "2".into()),
            ]
            .into(),
            access: Access::of(Role::OWNER_OF_DATABASE),
        };
        let bytes = some.encode(definition.clone());
        assert_eq!(About::decode(&bytes), Some((some, &*definition)));
        for len in 0..bytes.len() - definition.len() {
            assert_eq!(About::decode(&bytes[..len]), None, "{len}");
        }
    }
}
