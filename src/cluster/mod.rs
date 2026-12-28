//! Several machines that keep one database together. Each one is a node and has some of the shards.
//!
//! `config` reads the file that all nodes share, and `node_file` the one that says which node a
//! directory belongs to. `link` keeps a connection to each other node, and `wire` has the messages.
//! The [actor system](crate::actor) decides where a message goes, so shards know nothing about nodes.

mod config;
pub(crate) mod link;
pub(crate) mod node_file;
pub(crate) mod wire;

pub use config::Cluster;
