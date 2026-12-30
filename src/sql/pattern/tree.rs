//! What each part of a regular expression matches.
//!
//! In Postgres, a whole regular expression either takes as much as it can or as little as it can, by the first thing in it
//! that says so, such as `*` or `*?`. With several branches it always takes as much as it can. The match is then divided among
//! the parts in the same way, from left to right. This is not how the `regex` crate does it, so this finds the ends with
//! automata of its own, one for each part that matters.

use std::time::{Duration, Instant};

use regex_automata::hybrid::dfa::{Cache, DFA};
use regex_automata::nfa::thompson;
use regex_automata::util::syntax;
use regex_automata::{Anchored, Input, MatchKind};

use super::super::error::{SqlError, code};
use super::{MAX_SIZE, Piece, Place, Times, too_complex};

/// How many bytes can be looked at for one text, some of them many times. That takes about a second.
const MAX_WORK: usize = 1 << 28;

/// A byte can take a thousand times as long if the automaton doesn't know yet where it leads. So this is a limit, too.
/// It is generous, because a busy machine needs longer for the same work.
const MAX_TIME: Duration = Duration::from_secs(10);

/// After how many bytes to look at the clock.
const STRETCH: usize = 4 << 10;

/// The most memory for the automata of one regular expression. Each part that matters has its own.
const MAX_MEMORY: usize = 64 << 20;

/// The memory for the states of an automaton. If it is full, the automaton begins again.
const CACHE: usize = 256 << 10;

/// An automaton that is larger than this doesn't stay if others take its place.
const LARGE: usize = 1 << 20;

/// What was done for one text, and the memory that the automata have.
pub(super) struct Work {
    /// What is left of [`MAX_WORK`].
    left: usize,
    started: Instant,
    pub(super) max_time: Duration,
    memory: usize,
}

impl Work {
    pub fn new() -> Self {
        Self {
            left: MAX_WORK,
            started: Instant::now(),
            max_time: MAX_TIME,
            memory: 0,
        }
    }

    /// For another text.
    pub fn start_again(&mut self) {
        (self.left, self.started) = (MAX_WORK, Instant::now());
    }

    pub fn memory(&self) -> usize {
        self.memory
    }

    fn take(&mut self, count: usize) -> Result<(), SqlError> {
        self.left = self.left.saturating_sub(count);
        if self.left > 0 && self.started.elapsed() < self.max_time {
            return Ok(());
        }
        let message = "a regular expression takes too long for this text";
        Err(SqlError::new(code::TOO_LARGE, message))
    }

    fn hold(&mut self, bytes: usize) -> Result<(), SqlError> {
        // It counts even if it is too much, because what is there already stays.
        self.memory += bytes;
        match self.memory <= MAX_MEMORY {
            true => Ok(()),
            false => Err(too_complex()),
        }
    }
}

/// How much a part takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wants {
    Most,
    Least,
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Traits {
    wants: Option<Wants>,
    /// Whether some of its parts want something else.
    is_mixed: bool,
    has_groups: bool,
}

impl Traits {
    const MOST: Self = Self {
        wants: Some(Wants::Most),
        is_mixed: false,
        has_groups: false,
    };

    fn of(times: Times) -> Self {
        let wants = times.is_greedy.map(|is_greedy| match is_greedy {
            true => Wants::Most,
            false => Wants::Least,
        });
        Self {
            wants,
            ..Self::default()
        }
    }

    /// Those of two parts together. The first one that wants something decides.
    fn and(self, other: Self) -> Self {
        let differs = matches!((self.wants, other.wants), (Some(a), Some(b)) if a != b);
        Self {
            wants: self.wants.or(other.wants),
            is_mixed: self.is_mixed || other.is_mixed || differs,
            has_groups: self.has_groups || other.has_groups,
        }
    }

    /// Whether it matters how a match is divided among the parts.
    fn has_parts(self) -> bool {
        self.is_mixed || self.has_groups
    }
}

enum Kind {
    /// It doesn't matter what its parts match.
    Plain,
    /// One after the other.
    Both(Box<[Node; 2]>),
    OneOf(Vec<Node>),
    /// From zero to so many times.
    Many {
        node: Box<Node>,
        /// If there is a limit, those that match up to 0, 1, 2 and so on, less than the limit. Otherwise the one that
        /// matches it any number of times.
        rest: Vec<Node>,
        has_limit: bool,
    },
    /// The same as another one, which is a group of its own.
    Same(Box<Node>),
}

/// A part of a regular expression.
pub(super) struct Node {
    kind: Kind,
    /// In the syntax of the `regex` crate.
    text: String,
    traits: Traits,
    /// Where the place of its match goes.
    group: Option<usize>,
    ignore_case: bool,
    automata: Option<Box<Automata>>,
}

impl Node {
    fn new(kind: Kind, text: String, traits: Traits) -> Self {
        Self {
            kind,
            text,
            traits,
            group: None,
            ignore_case: false,
            automata: None,
        }
    }

    pub fn plain(text: String, traits: Traits) -> Self {
        Self::new(Kind::Plain, text, traits)
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    fn is_plain(&self) -> bool {
        matches!(self.kind, Kind::Plain)
    }

    /// One after the other.
    fn both(a: Self, b: Self, traits: Traits) -> Self {
        let text = format!("{}{}", a.text, b.text);
        Self::new(Kind::Both(Box::new([a, b])), text, traits)
    }

    pub fn one_of(mut branches: Vec<Self>) -> Self {
        if branches.len() == 1 {
            return branches.remove(0);
        }
        let texts: Vec<_> = branches.iter().map(|b| b.text.as_str()).collect();
        let text = texts.join("|");
        let traits = branches.iter().fold(Traits::MOST, |t, b| t.and(b.traits));
        match traits.has_parts() {
            true => Self::new(Kind::OneOf(branches), text, traits),
            false => Self::plain(text, traits),
        }
    }

    /// The same in parentheses.
    pub fn in_group(self, group: Option<usize>) -> Self {
        let text = format!("(?:{})", self.text);
        let mut node = match self.group {
            Some(_) if group.is_some() => {
                let traits = self.traits;
                Self::new(Kind::Same(self.into()), text, traits)
            }
            _ => Self { text, ..self },
        };
        if group.is_some() {
            node.group = group;
            node.traits.has_groups = true;
        }
        node
    }

    /// The same several times.
    fn times(self, times: Times) -> Result<Self, SqlError> {
        // Each number of times gets a text of its own.
        if self.text.len() * times.max.unwrap_or(1).max(times.min) as usize > MAX_SIZE {
            return Err(too_complex());
        }
        Ok(self.repeated(times))
    }

    fn repeated(self, times: Times) -> Self {
        let text = format!("{}{}", self.text, times.text());
        let traits = Traits::of(times).and(self.traits);
        let is_once = (times.min, times.max) == (1, Some(1));
        if is_once && (times.is_greedy.is_none() || !traits.is_mixed) {
            return self;
        }
        if !self.traits.has_groups {
            return Self::plain(text, traits);
        }
        // Only the last time matters.
        if times.min > 0 {
            let before = Times {
                min: times.min - 1,
                max: times.max.map(|max| max - 1),
                is_greedy: None,
            };
            let wants = Traits {
                wants: traits.wants,
                ..Traits::default()
            };
            let before = Self::plain(format!("{}{}", self.text, before.text()), wants);
            return Self::both(before, self, traits);
        }
        let up_to = |max| {
            let times = Times {
                min: 0,
                max,
                is_greedy: None,
            };
            Self::plain(format!("{}{}", self.text, times.text()), Traits::default())
        };
        let rest = match times.max {
            Some(max) => (0..max).map(|max| up_to(Some(max))).collect(),
            None => vec![up_to(None)],
        };
        let kind = Kind::Many {
            node: self.into(),
            rest,
            has_limit: times.max.is_some(),
        };
        Self::new(kind, text, traits)
    }

    /// One after the other. Parts are only kept apart where they matter.
    pub fn of_pieces(pieces: Vec<Piece>) -> Result<Self, SqlError> {
        // Each part that matters, with what is before it.
        let mut parts: Vec<(Option<Self>, Self, Traits)> = Vec::new();
        let mut before: Option<Self> = None;
        let mut size = 0;
        for piece in pieces {
            let (node, is_group, times) = match piece {
                Piece::Atom {
                    node,
                    is_group,
                    times,
                } if times.max != Some(0) => (node, is_group, times),
                other => {
                    // Something that comes zero times still separates the parts.
                    let text = match other {
                        Piece::Edge(text) => text,
                        Piece::Atom { .. } => "",
                    };
                    let node =
                        before.get_or_insert_with(|| Self::plain(String::new(), Traits::default()));
                    node.text.push_str(text);
                    continue;
                }
            };
            let own = Traits::of(times).and(node.traits);
            let so_far = before.as_ref().map(|b| b.traits).unwrap_or_default();
            let all = so_far.and(own);
            if !is_group && !all.has_parts() {
                let text = format!("{}{}", node.text, times.text());
                let before = before.get_or_insert_with(|| Self::plain(String::new(), all));
                before.text.push_str(&text);
                before.traits = all;
                continue;
            }
            let node = node.times(times)?;
            size += node.size();
            if size > MAX_SIZE {
                return Err(too_complex());
            }
            parts.push((before.take(), node, own));
        }
        let mut rest = before;
        for (before, node, own) in parts.into_iter().rev() {
            let traits = match &rest {
                Some(rest) => own.and(rest.traits),
                None => node.traits,
            };
            let node = match rest {
                None => node,
                Some(rest) => {
                    let both = node.traits.and(rest.traits);
                    let can_merge = before.is_some() && node.is_plain() && rest.is_plain();
                    match can_merge && !both.has_parts() {
                        true => Self::plain(format!("{}{}", node.text, rest.text), both),
                        false => Self::both(node, rest, traits),
                    }
                }
            };
            let all = match before {
                None => node,
                Some(before) => {
                    let traits = before.traits.and(traits);
                    Self::both(before, node, traits)
                }
            };
            // Each has the text of all after it.
            size += all.text.len();
            if size > MAX_SIZE {
                return Err(too_complex());
            }
            rest = Some(all);
        }
        Ok(rest.unwrap_or_else(|| Self::plain(String::new(), Traits::default())))
    }

    /// The length of the texts of all parts.
    pub fn size(&self) -> usize {
        let of_parts: usize = match &self.kind {
            Kind::Plain => 0,
            Kind::Both(both) => both.iter().map(Self::size).sum(),
            Kind::OneOf(branches) => branches.iter().map(Self::size).sum(),
            Kind::Many { node, rest, .. } => {
                node.size() + rest.iter().map(Self::size).sum::<usize>()
            }
            Kind::Same(node) => node.size(),
        };
        // Also something for what isn't text.
        self.text.len() + 100 + of_parts
    }

    /// The parts of what it consists of.
    fn parts(&mut self) -> Vec<&mut Self> {
        match &mut self.kind {
            Kind::Plain => Vec::new(),
            Kind::Both(both) => both.iter_mut().collect(),
            Kind::OneOf(branches) => branches.iter_mut().collect(),
            Kind::Many { node, rest, .. } => std::iter::once(&mut **node).chain(rest).collect(),
            Kind::Same(node) => vec![node],
        }
    }

    pub fn ignore_case(&mut self) {
        let mut all = vec![self];
        while let Some(node) = all.pop() {
            node.ignore_case = true;
            all.extend(node.parts());
        }
    }

    fn automata(&mut self, work: &mut Work) -> Result<&mut Automata, SqlError> {
        if self.automata.is_none() {
            let automata = Automata::new(&self.text, self.ignore_case, work)?;
            self.automata = Some(automata.into());
        }
        Ok(self.automata.as_mut().expect("it was just made"))
    }

    /// Frees its automata if they are large. The next text needs them again.
    fn free_large(&mut self, work: &mut Work) {
        if let Some(automata) = self.automata.take_if(|a| a.memory > LARGE) {
            work.memory -= automata.memory;
        }
    }

    /// Where its match ends that starts there. There has to be one.
    pub fn end_from(
        &mut self,
        text: &str,
        start: usize,
        work: &mut Work,
    ) -> Result<usize, SqlError> {
        let end = self.first_end(text, (start, text.len()), work)?;
        Ok(end.expect("a match starts there"))
    }

    /// The end that it wants most, of those in a place.
    fn first_end(
        &mut self,
        text: &str,
        place: Place,
        work: &mut Work,
    ) -> Result<Option<usize>, SqlError> {
        let is_least = self.traits.wants == Some(Wants::Least);
        let mut end = None;
        self.automata(work)?.ends(text, place, work, |at| {
            end = Some(at);
            !is_least
        })?;
        Ok(end)
    }

    fn matches_all(&mut self, text: &str, place: Place, work: &mut Work) -> Result<bool, SqlError> {
        let mut last = None;
        self.automata(work)?.ends(text, place, work, |at| {
            last = Some(at);
            true
        })?;
        Ok(last == Some(place.1))
    }

    /// Finds the places of the groups in its match.
    pub fn divide(
        &mut self,
        text: &str,
        mut place: Place,
        groups: &mut [Option<Place>],
        work: &mut Work,
    ) -> Result<(), SqlError> {
        let mut node = self;
        loop {
            if let Some(group) = node.group {
                groups[group] = Some(place);
            }
            if !node.traits.has_groups {
                return Ok(());
            }
            node = match &mut node.kind {
                Kind::Plain => return Ok(()),
                Kind::Same(node) => node,
                Kind::Both(both) => {
                    let [a, b] = &mut **both;
                    let middle = middle(a, b, text, place, work)?;
                    if a.traits.has_groups {
                        a.divide(text, (place.0, middle), groups, work)?;
                    }
                    place.0 = middle;
                    b
                }
                Kind::OneOf(branches) => {
                    let mut found = None;
                    for branch in branches {
                        if branch.matches_all(text, place, work)? {
                            found = Some(branch);
                            break;
                        }
                    }
                    found.expect("one of them matches")
                }
                Kind::Many {
                    node: one,
                    rest,
                    has_limit,
                } => {
                    let last = match has_limit {
                        _ if place.0 == place.1 => {
                            let is_least = one.traits.wants == Some(Wants::Least);
                            (!is_least && one.matches_all(text, place, work)?).then_some(place)
                        }
                        true => Some(last_of_some(one, rest, text, place, work)?),
                        false => Some(last_of_many(one, &mut rest[0], text, place, work)?),
                    };
                    match last {
                        // It comes zero times.
                        None => return Ok(()),
                        Some(last) => place = last,
                    }
                    one
                }
            };
        }
    }
}

/// Where the first part ends if both together match all of a place.
fn middle(
    a: &mut Node,
    b: &mut Node,
    text: &str,
    place: Place,
    work: &mut Work,
) -> Result<usize, SqlError> {
    let (start, end) = place;
    // Mostly the first part can have what it wants.
    if let Some(middle) = a.first_end(text, place, work)?
        && b.matches_all(text, (middle, end), work)?
    {
        return Ok(middle);
    }
    let mut found = None;
    if a.traits.wants == Some(Wants::Least) {
        let mut starts = Vec::new();
        b.automata(work)?.starts(text, place, work, |at| {
            starts.push(at);
            true
        })?;
        a.automata(work)?.ends(text, place, work, |at| {
            while starts.last().is_some_and(|start| *start < at) {
                starts.pop();
            }
            found = (starts.last() == Some(&at)).then_some(at);
            found.is_none()
        })?;
    } else {
        let mut ends = Vec::new();
        a.automata(work)?.ends(text, (start, end), work, |at| {
            ends.push(at);
            true
        })?;
        b.automata(work)?.starts(text, place, work, |at| {
            while ends.last().is_some_and(|end| *end > at) {
                ends.pop();
            }
            found = (ends.last() == Some(&at)).then_some(at);
            found.is_none()
        })?;
    }
    Ok(found.expect("both together match"))
}

/// Where something starts and ends the last time, if it comes as often as needed to match all of a place.
fn last_of_many(
    one: &mut Node,
    many: &mut Node,
    text: &str,
    place: Place,
    work: &mut Work,
) -> Result<Place, SqlError> {
    // Where the rest can start, from the last to the first.
    let mut starts = Vec::new();
    many.automata(work)?.starts(text, place, work, |at| {
        starts.push(at);
        true
    })?;
    let is_least = one.traits.wants == Some(Wants::Least);
    let mut start = place.0;
    loop {
        while starts.last().is_some_and(|at| *at <= start) {
            starts.pop();
        }
        let mut next = None;
        one.automata(work)?
            .ends(text, (start, place.1), work, |at| {
                if at > start && starts.binary_search_by(|s| at.cmp(s)).is_ok() {
                    next = Some(at);
                }
                next.is_none() || !is_least
            })?;
        match next.expect("it can go on from there") {
            end if end == place.1 => return Ok((start, end)),
            end => start = end,
        }
    }
}

/// The same for something that can come only so often. `rest` are the times after the first one.
fn last_of_some(
    one: &mut Node,
    rest: &mut [Node],
    text: &str,
    place: Place,
    work: &mut Work,
) -> Result<Place, SqlError> {
    let mut start = place.0;
    for rest in rest.iter_mut().rev() {
        let mut ends = Vec::new();
        one.automata(work)?
            .ends(text, (start, place.1), work, |at| {
                if at > start {
                    ends.push(at);
                }
                true
            })?;
        if one.traits.wants != Some(Wants::Least) {
            ends.reverse();
        }
        let mut next = None;
        for end in ends {
            if rest.matches_all(text, (end, place.1), work)? {
                next = Some(end);
                break;
            }
        }
        // There can be hundreds of them.
        rest.free_large(work);
        match next.expect("it can go on from there") {
            end if end == place.1 => return Ok((start, end)),
            end => start = end,
        }
    }
    unreachable!("the last time ends at the end")
}

/// Finds all ends of matches that start in a place, and all starts of those that end there.
struct Automata {
    text: String,
    ignore_case: bool,
    forward: (DFA, Cache),
    /// Made when it is needed.
    backward: Option<(DFA, Cache)>,
    /// The bytes that both have in [`Work`].
    memory: usize,
}

impl Automata {
    fn new(text: &str, ignore_case: bool, work: &mut Work) -> Result<Self, SqlError> {
        let (forward, memory) = Self::build(text, ignore_case, false, work)?;
        Ok(Self {
            text: text.into(),
            ignore_case,
            forward,
            backward: None,
            memory,
        })
    }

    /// Also returns the memory that it takes.
    fn build(
        text: &str,
        ignore_case: bool,
        reverse: bool,
        work: &mut Work,
    ) -> Result<((DFA, Cache), usize), SqlError> {
        work.take(0)?;
        let syntax = syntax::Config::new()
            .case_insensitive(ignore_case)
            .dot_matches_new_line(true);
        let nfa = thompson::Config::new()
            .reverse(reverse)
            .nfa_size_limit(Some(MAX_SIZE));
        let config = DFA::config()
            .match_kind(MatchKind::All)
            .cache_capacity(CACHE)
            .skip_cache_capacity_check(true);
        let mut builder = DFA::builder();
        builder.syntax(syntax).thompson(nfa).configure(config);
        let dfa = builder.build(text).map_err(|_| too_complex())?;
        let cache = dfa.create_cache();
        let memory = dfa.get_nfa().memory_usage() + cache.memory_usage().max(CACHE);
        work.hold(memory)?;
        Ok(((dfa, cache), memory))
    }

    /// Calls a function with all ends of matches from the start of a place, from the first to the last, until it returns false.
    fn ends(
        &mut self,
        text: &str,
        (start, end): Place,
        work: &mut Work,
        mut found: impl FnMut(usize) -> bool,
    ) -> Result<(), SqlError> {
        let (dfa, cache) = &mut self.forward;
        let bytes = text.as_bytes();
        let input = Input::new(text).range(start..end).anchored(Anchored::Yes);
        let first = dfa.start_state_forward(cache, &input);
        let mut state = first.map_err(|_| too_complex())?;
        for (at, byte) in bytes[start..end].iter().enumerate() {
            let next = dfa.next_state(cache, state, *byte);
            state = next.map_err(|_| too_complex())?;
            // A match shows one byte later.
            if state.is_tagged() && (state.is_match() && !found(start + at) || state.is_dead()) {
                return work.take(at % STRETCH + 1);
            }
            if at % STRETCH == STRETCH - 1 {
                work.take(STRETCH)?;
            }
        }
        work.take((end - start) % STRETCH + 1)?;
        let last = match bytes.get(end) {
            Some(byte) => dfa.next_state(cache, state, *byte),
            None => dfa.next_eoi_state(cache, state),
        };
        if last.map_err(|_| too_complex())?.is_match() {
            found(end);
        }
        Ok(())
    }

    /// Calls a function with all starts of matches up to the end of a place, from the last to the first, until it returns false.
    fn starts(
        &mut self,
        text: &str,
        (start, end): Place,
        work: &mut Work,
        mut found: impl FnMut(usize) -> bool,
    ) -> Result<(), SqlError> {
        if self.backward.is_none() {
            let (backward, memory) = Self::build(&self.text, self.ignore_case, true, work)?;
            self.backward = Some(backward);
            self.memory += memory;
        }
        let (dfa, cache) = self.backward.as_mut().expect("it was just made");
        let bytes = text.as_bytes();
        let input = Input::new(text).range(start..end).anchored(Anchored::Yes);
        let first = dfa.start_state_reverse(cache, &input);
        let mut state = first.map_err(|_| too_complex())?;
        for (count, byte) in bytes[start..end].iter().rev().enumerate() {
            let next = dfa.next_state(cache, state, *byte);
            state = next.map_err(|_| too_complex())?;
            if state.is_tagged() && (state.is_match() && !found(end - count) || state.is_dead()) {
                return work.take(count % STRETCH + 1);
            }
            if count % STRETCH == STRETCH - 1 {
                work.take(STRETCH)?;
            }
        }
        work.take((end - start) % STRETCH + 1)?;
        let last = match start.checked_sub(1) {
            Some(before) => dfa.next_state(cache, state, bytes[before]),
            None => dfa.next_eoi_state(cache, state),
        };
        if last.map_err(|_| too_complex())?.is_match() {
            found(start);
        }
        Ok(())
    }
}
