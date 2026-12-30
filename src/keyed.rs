//! Maps and sets by keys that clients choose.
//!
//! hashbrown's own hash function is faster than SipHash, but doesn't withstand somebody who finds out its secret numbers,
//! for example from the order in which groups of a query come out. With keys that all have the same hash, one transaction
//! could then keep a shard busy for minutes. So whatever a shard has by the key of a row uses the maps here, and
//! hashbrown's are for what only the servers number, like attempts.

pub(crate) type KeyMap<K, V> = std::collections::HashMap<K, V>;
pub(crate) type KeySet<K> = std::collections::HashSet<K>;
