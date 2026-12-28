//! Several machines that keep one database together. Each one is a node and has some of the shards.
//!
//! `config` reads the file that all nodes share, and `node_file` the one that says which node a
//! directory belongs to. `link` keeps a connection to each other node, and `wire` has the messages.
//! `moving` brings shards from one node to another, and `operator` lets a person ask for that.
//! The [actor system](crate::actor) decides where a message goes, so shards know nothing about nodes.

mod config;
pub(crate) mod link;
pub(crate) mod moving;
pub(crate) mod node_file;
mod operator;
pub(crate) mod wire;

pub use config::Cluster;
pub(crate) use config::RestorePoint;
pub use operator::ShardPlace;
