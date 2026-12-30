//! Collections that can go back to how they were at a savepoint.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::Hash;
use std::ops::Deref;

/// A collection that notes how to undo each change, once it is told to. So a savepoint costs nothing for what was there
/// before, however much that is.
///
/// Reading works as with the collection itself.
pub(crate) struct Undo<C: Collection> {
    now: C,
    /// `None` as long as nobody can go back.
    log: Option<Vec<C::Change>>,
}

pub(crate) trait Collection {
    /// What it takes to undo a change.
    type Change;
    fn undo(&mut self, change: Self::Change);
}

/// Undoes the change of a list.
pub(crate) enum ListChange<T> {
    Pushed,
    Replaced(usize, T),
    /// Only a part of an element is different, and this puts it back.
    Changed(usize, Box<dyn FnOnce(&mut T) + Send + Sync>),
}

impl<T> Collection for Vec<T> {
    type Change = ListChange<T>;

    fn undo(&mut self, change: ListChange<T>) {
        match change {
            ListChange::Pushed => drop(self.pop()),
            ListChange::Replaced(index, old) => self[index] = old,
            ListChange::Changed(index, put_back) => put_back(&mut self[index]),
        }
    }
}

impl<T: Ord> Collection for BTreeSet<T> {
    /// What was added.
    type Change = T;

    fn undo(&mut self, added: T) {
        self.remove(&added);
    }
}

/// Undoes the change of a map: a key, and what it had before.
type MapChange<K, V> = (K, Option<V>);

impl<K: Ord, V> Collection for BTreeMap<K, V> {
    type Change = MapChange<K, V>;

    fn undo(&mut self, (key, old): Self::Change) {
        match old {
            Some(old) => self.insert(key, old),
            None => self.remove(&key),
        };
    }
}

impl<K: Eq + Hash, V> Collection for HashMap<K, V> {
    type Change = MapChange<K, V>;

    fn undo(&mut self, (key, old): Self::Change) {
        match old {
            Some(old) => self.insert(key, old),
            None => self.remove(&key),
        };
    }
}

/// Several values for each key, in their order.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Groups<K: Eq + Hash, V>(HashMap<K, BTreeSet<V>>);

/// Undoes the change of a group. A group can be long, so this has only the value that came or went.
pub(crate) enum GroupChange<K, V> {
    Added(K, V),
    Removed(K, V),
}

impl<K: Eq + Hash, V: Ord> Groups<K, V> {
    pub fn of(&self, key: &K) -> impl Iterator<Item = &V> {
        self.0.get(key).into_iter().flatten()
    }

    pub fn len_of(&self, key: &K) -> usize {
        self.0.get(key).map_or(0, BTreeSet::len)
    }

    /// Those that aren't empty, in no order.
    #[cfg(test)]
    pub fn iter(&self) -> impl Iterator<Item = (&K, &BTreeSet<V>)> {
        self.0.iter()
    }

    fn add(&mut self, key: K, value: V) -> bool {
        self.0.entry(key).or_default().insert(value)
    }

    fn remove(&mut self, key: &K, value: &V) -> bool {
        let Some(group) = self.0.get_mut(key) else {
            return false;
        };
        let was_there = group.remove(value);
        if group.is_empty() {
            self.0.remove(key);
        }
        was_there
    }
}

impl<K: Eq + Hash, V> Default for Groups<K, V> {
    fn default() -> Self {
        Self(HashMap::new())
    }
}

impl<K: Eq + Hash, V: Ord> Collection for Groups<K, V> {
    type Change = GroupChange<K, V>;

    fn undo(&mut self, change: Self::Change) {
        match change {
            GroupChange::Added(key, value) => self.remove(&key, &value),
            GroupChange::Removed(key, value) => self.add(key, value),
        };
    }
}

impl<C: Collection> Undo<C> {
    /// Begins to note changes if it doesn't yet, and returns the place in the notes for [`Self::go_back`].
    pub fn mark(&mut self) -> usize {
        self.log.get_or_insert_default().len()
    }

    /// Undoes everything since the mark.
    pub fn go_back(&mut self, mark: usize) {
        let log = self.log.as_mut().expect("there is a mark");
        for change in log.drain(mark..).rev() {
            self.now.undo(change);
        }
    }

    /// The changes since the mark, the oldest first.
    pub fn since(&self, mark: usize) -> &[C::Change] {
        &self.log.as_ref().expect("there is a mark")[mark..]
    }

    /// Forgets all marks.
    pub fn forget(&mut self) {
        self.log = None;
    }

    /// How many changes it has noted.
    pub fn noted(&self) -> usize {
        self.log.as_ref().map_or(0, Vec::len)
    }

    /// For any change. Nobody may want to go back any more.
    pub fn for_good(&mut self) -> &mut C {
        assert!(self.log.is_none(), "it would have to note them");
        &mut self.now
    }

    pub fn into_inner(self) -> C {
        self.now
    }
}

impl<T: Clone> Undo<Vec<T>> {
    pub fn push(&mut self, new: T) {
        self.now.push(new);
        if let Some(log) = &mut self.log {
            log.push(ListChange::Pushed);
        }
    }

    pub fn set(&mut self, index: usize, new: T) {
        let old = std::mem::replace(&mut self.now[index], new);
        if let Some(log) = &mut self.log {
            log.push(ListChange::Replaced(index, old));
        }
    }

    /// For changing a part of an element. This notes a copy of all of it, so it must be short. Otherwise, see
    /// [`Self::change`].
    pub fn get_mut(&mut self, index: usize) -> Option<&mut T> {
        let element = self.now.get_mut(index)?;
        if let Some(log) = &mut self.log {
            log.push(ListChange::Replaced(index, element.clone()));
        }
        Some(element)
    }

    /// Changes a part of an element. `change` returns what puts that part back.
    pub fn change<P>(&mut self, index: usize, change: impl FnOnce(&mut T) -> P)
    where
        P: FnOnce(&mut T) + Send + Sync + 'static,
    {
        let put_back = change(&mut self.now[index]);
        if let Some(log) = &mut self.log {
            log.push(ListChange::Changed(index, Box::new(put_back)));
        }
    }
}

impl<T: Ord + Clone> Undo<BTreeSet<T>> {
    /// Whether it wasn't there yet.
    pub fn insert(&mut self, new: T) -> bool {
        let Some(log) = &mut self.log else {
            return self.now.insert(new);
        };
        let is_new = self.now.insert(new.clone());
        if is_new {
            log.push(new);
        }
        is_new
    }
}

impl<K: Ord + Clone, V> Undo<BTreeMap<K, V>> {
    pub fn insert(&mut self, key: K, new: V) {
        match &mut self.log {
            Some(log) => {
                let old = self.now.insert(key.clone(), new);
                log.push((key, old));
            }
            None => drop(self.now.insert(key, new)),
        }
    }

    /// Leaves nothing.
    pub fn take(&mut self) -> BTreeMap<K, V>
    where
        V: Clone,
    {
        let all = std::mem::take(&mut self.now);
        if let Some(log) = &mut self.log {
            let all = all.iter();
            log.extend(all.map(|(key, value)| (key.clone(), Some(value.clone()))));
        }
        all
    }
}

impl<K: Eq + Hash + Clone, V> Undo<HashMap<K, V>> {
    pub fn insert(&mut self, key: K, new: V) {
        match &mut self.log {
            Some(log) => {
                let old = self.now.insert(key.clone(), new);
                log.push((key, old));
            }
            None => drop(self.now.insert(key, new)),
        }
    }
}

impl<K: Eq + Hash + Clone, V: Ord + Clone> Undo<Groups<K, V>> {
    pub fn add(&mut self, key: K, value: V) {
        let Some(log) = &mut self.log else {
            self.now.add(key, value);
            return;
        };
        if self.now.add(key.clone(), value.clone()) {
            log.push(GroupChange::Added(key, value));
        }
    }

    pub fn remove(&mut self, key: K, value: &V) {
        if self.now.remove(&key, value)
            && let Some(log) = &mut self.log
        {
            log.push(GroupChange::Removed(key, value.clone()));
        }
    }
}

impl<C: Collection + Default> Default for Undo<C> {
    fn default() -> Self {
        Self {
            now: C::default(),
            log: None,
        }
    }
}

/// Without the notes.
impl<C: Collection + Clone> Clone for Undo<C> {
    fn clone(&self) -> Self {
        Self {
            now: self.now.clone(),
            log: None,
        }
    }
}

impl<C: Collection> Deref for Undo<C> {
    type Target = C;

    fn deref(&self) -> &C {
        &self.now
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn random_changes_can_be_undone() {
        let mut random = crate::sim::Rng(1);
        for _ in 0..200 {
            let mut list = Undo::<Vec<u64>>::default();
            let mut set = Undo::<BTreeSet<u64>>::default();
            let mut sorted = Undo::<BTreeMap<u64, u64>>::default();
            let mut map = Undo::<HashMap<u64, u64>>::default();
            let mut groups = Undo::<Groups<u64, u64>>::default();
            let mut marks = Vec::new();
            for _ in 0..100 {
                let (key, value) = (random.below(8), random.below(100));
                match random.below(15) {
                    0 => {
                        let (a, b, c, d) = (list.mark(), set.mark(), sorted.mark(), map.mark());
                        let mark = (a, b, c, d, groups.mark());
                        let now = (list.clone(), set.clone(), sorted.clone(), map.clone());
                        let now = (now, groups.clone());
                        marks.push((mark, now));
                    }
                    1 if !marks.is_empty() => {
                        // The mark stays, and later ones are gone.
                        marks.truncate(1 + random.below(marks.len() as u64) as usize);
                        let ((a, b, c, d, e), (before, groups_before)) = marks.last().unwrap();
                        list.go_back(*a);
                        set.go_back(*b);
                        sorted.go_back(*c);
                        map.go_back(*d);
                        groups.go_back(*e);
                        assert_eq!(*list, *before.0);
                        assert_eq!(*set, *before.1);
                        assert_eq!(*sorted, *before.2);
                        assert_eq!(*map, *before.3);
                        assert_eq!(*groups, **groups_before);
                        assert_eq!(list.since(*a).len(), 0);
                    }
                    2 if random.below(4) == 0 => {
                        marks.clear();
                        list.forget();
                        set.forget();
                        sorted.forget();
                        map.forget();
                        groups.forget();
                        assert_eq!(list.noted() + groups.noted(), 0);
                    }
                    3 | 4 => list.push(value),
                    5 if !list.is_empty() => list.set(key as usize % list.len(), value),
                    6 => {
                        if let Some(element) = list.get_mut(key as usize) {
                            *element += 1;
                        }
                    }
                    7 => assert_eq!(!set.contains(&key), set.insert(key)),
                    8 => sorted.insert(key, value),
                    10 => {
                        let before = sorted.clone();
                        assert_eq!(sorted.take(), *before);
                        assert!(sorted.is_empty());
                    }
                    9 => map.insert(key, value),
                    11 if !list.is_empty() => {
                        let index = key as usize % list.len();
                        list.change(index, |element| {
                            *element += value;
                            move |element| *element -= value
                        });
                    }
                    12 => groups.remove(key, &(value % 4)),
                    _ => {
                        groups.add(key, value % 4);
                        assert!(groups.of(&key).any(|known| *known == value % 4));
                        assert_eq!(groups.len_of(&key), groups.of(&key).count());
                    }
                }
            }
        }
    }
}
