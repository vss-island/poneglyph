//! The cluster file.

use std::fmt::Write as _;
use std::ops::RangeInclusive;
use std::sync::Arc;

use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use uuid::Uuid;

use crate::numbers::{ShardCount, Time};
use crate::types::{Error, ShardId};

/// The name in the certificate. It stands for the whole cluster, so it is not a host name.
pub(super) const CERTIFICATE_NAME: &str = "cluster.poneglyph.internal";

const COMMENT: &str = "\
# A Poneglyph cluster. Every node needs a copy of this file.
# Keep it secret: whoever has the private key below can read and change everything.
#
# node <number> <address for the other nodes> <the shards that it is created with>
";

/// What all nodes of a cluster have to agree on: who they are, and the key that they prove it with.
///
/// It is read from the cluster file, which [`Cluster::generate`] makes.
#[derive(Clone)]
pub struct Cluster {
    pub(crate) database: u128,
    pub(crate) shard_count: ShardCount,
    /// How many nodes have each shard when the database is new. It works as long as more than half of them
    /// do.
    pub(crate) copies: u16,
    pub(crate) nodes: Vec<Node>,
    /// Set if the database starts with what a backup has.
    pub(crate) restored: Option<RestorePoint>,
    pub(super) server: Arc<ServerConfig>,
    pub(super) client: Arc<ClientConfig>,
}

/// What the shards of a new database begin with. All nodes must use the same, or else some would have a
/// payment that others don't.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RestorePoint {
    /// The database that the backup was made of.
    pub database: u128,
    /// The last time that counts.
    pub until: Time,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Node {
    /// From 1.
    pub number: u16,
    /// A host name or IP address, and a port.
    pub address: String,
    /// The shards that it gets when it is created. If there are several copies, the first of each.
    first_shards: Option<RangeInclusive<u16>>,
}

impl Node {
    fn first_shards(&self) -> Vec<ShardId> {
        let shards = self.first_shards.clone().into_iter().flatten();
        shards.map(ShardId).collect()
    }
}

fn invalid(message: impl Into<String>) -> Error {
    Error::Cluster(message.into())
}

impl Cluster {
    /// Makes the content of a new cluster file, for one node at each address. The number of shards
    /// can't be changed later.
    ///
    /// It contains a new private key.
    pub fn generate(addresses: &[String], shard_count: u16) -> Result<String, Error> {
        Self::generate_with(addresses, shard_count, 1, None)
    }

    /// Like [`Self::generate`], but this many nodes have a copy of each shard: 1, 3 or 5. A payment is
    /// confirmed when more than half of them have it on disk, and the others take over if one is lost.
    ///
    /// [`Self::set_copies`] changes this for a database that exists already.
    pub fn generate_with_copies(
        addresses: &[String],
        shard_count: u16,
        copies: u16,
    ) -> Result<String, Error> {
        Self::generate_with(addresses, shard_count, copies, None)
    }

    pub(crate) fn generate_with(
        addresses: &[String],
        shard_count: u16,
        copies: u16,
        restored: Option<RestorePoint>,
    ) -> Result<String, Error> {
        if shard_count == 0 || shard_count == u16::MAX {
            return Err(Error::InvalidShardCount);
        }
        if addresses.is_empty() || addresses.len() > usize::from(shard_count) {
            return Err(invalid("a cluster needs a node, and a shard for each node"));
        }
        let mut file = COMMENT.to_string();
        let mut line = |text: String| writeln!(file, "{text}").expect("it is a string");
        line(format!("database {}", Uuid::now_v7()));
        line(format!("shards {shard_count}"));
        if copies != 1 {
            line(format!("copies {copies}"));
        }
        if let Some(RestorePoint { database, until }) = restored {
            line(format!("restored {} {until}", Uuid::from_u128(database)));
        }
        let count = addresses.len() as u32;
        let start = |node: u32| node * u32::from(shard_count) / count;
        for (i, address) in (0..).zip(addresses) {
            let (first, last) = (start(i), start(i + 1) - 1);
            line(format!("node {} {address} {first}-{last}", i + 1));
        }
        let made = generate_simple_self_signed([CERTIFICATE_NAME.to_string()]);
        let CertifiedKey { cert, signing_key } = made.map_err(|e| invalid(e.to_string()))?;
        file.push_str(&cert.pem());
        file.push_str(&signing_key.serialize_pem());
        Self::parse(&file)?;
        Ok(file)
    }

    /// Reads the content of a cluster file.
    pub fn parse(file: &str) -> Result<Self, Error> {
        let (settings, pem) = file.split_at(file.find("-----BEGIN").unwrap_or(file.len()));
        let (mut database, mut shard_count, mut restored) = (None, None, None);
        let mut copies = None;
        let mut nodes = Vec::<Node>::new();
        for (number, line) in (1..).zip(settings.lines()) {
            let words: Vec<_> = line.split_whitespace().collect();
            let understood = match *words {
                [] => true,
                [word, ..] if word.starts_with('#') => true,
                ["database", id] => {
                    let id = id.parse::<Uuid>().ok();
                    let is_first = database.is_none();
                    database = id.map(|id| id.as_u128());
                    is_first && database.is_some()
                }
                ["shards", count] => {
                    let is_first = shard_count.is_none();
                    let count = count.parse().ok();
                    shard_count = count.filter(|n| *n < u16::MAX).and_then(ShardCount::new);
                    is_first && shard_count.is_some()
                }
                ["copies", count] => {
                    let is_first = copies.is_none();
                    copies = count.parse().ok().filter(|n| [1, 3, 5].contains(n));
                    is_first && copies.is_some()
                }
                ["restored", database, until] => {
                    let is_first = restored.is_none();
                    let point = database
                        .parse::<Uuid>()
                        .ok()
                        .zip(until.parse().ok().map(Time::new));
                    restored = point.map(|(database, until)| RestorePoint {
                        database: database.as_u128(),
                        until,
                    });
                    is_first && restored.is_some()
                }
                ["node", number, address, ref shards @ ..] => {
                    let node = Self::parse_node(number, address, shards);
                    let node = node.filter(|new| {
                        let mut others = nodes.iter();
                        others.all(|n| n.number != new.number && n.address != new.address)
                    });
                    node.map(|node| nodes.push(node)).is_some()
                }
                _ => false,
            };
            if !understood {
                // Doesn't show the line, because it may be a part of the key.
                return Err(invalid(format!("line {number} of the file makes no sense")));
            }
        }
        let database = database.ok_or_else(|| invalid("the line \"database\" is missing"))?;
        let shard_count = shard_count.ok_or_else(|| invalid("the line \"shards\" is missing"))?;
        let mut shards: Vec<_> = nodes.iter().flat_map(Node::first_shards).collect();
        shards.sort();
        if !shards.into_iter().eq(shard_count.shards()) {
            return Err(invalid("each shard must be on exactly one node"));
        }
        let copies = copies.unwrap_or(1);
        let with_shards = nodes.iter().filter(|n| n.first_shards.is_some()).count();
        if with_shards < usize::from(copies) {
            let detail = format!("{copies} copies of each shard need {copies} nodes with shards");
            return Err(invalid(detail));
        }
        let (server, client) = tls(pem.as_bytes())?;
        Ok(Self {
            database,
            shard_count,
            copies,
            nodes,
            restored,
            server: Arc::new(server),
            client: Arc::new(client),
        })
    }

    fn parse_node(number: &str, address: &str, shards: &[&str]) -> Option<Node> {
        let first_shards = match shards {
            [] => None,
            [range] => {
                let (first, last) = range.split_once('-')?;
                let (first, last) = (first.parse().ok()?, last.parse().ok()?);
                (first <= last).then_some(Some(first..=last))?
            }
            _ => return None,
        };
        let (host, port) = address.rsplit_once(':')?;
        let port: u16 = port.parse().ok()?;
        Some(Node {
            number: number.parse().ok().filter(|n| *n > 0)?,
            address: (!host.is_empty() && port > 0).then(|| address.into())?,
            first_shards,
        })
    }

    pub(crate) fn node(&self, number: u16) -> Result<&Node, Error> {
        let node = self.nodes.iter().find(|n| n.number == number);
        node.ok_or_else(|| invalid(format!("the cluster file has no node {number}")))
    }

    /// The shards that a node is created with, and the numbers of all nodes that get a copy of each. That
    /// is nobody if there is only this one.
    ///
    /// The copies of a shard are on the nodes that follow the first one. All nodes work this out by
    /// themselves, so the order of the lines doesn't matter, nor do nodes that were added later.
    pub(crate) fn first_shards(&self, node: u16) -> Result<Vec<(ShardId, Vec<u16>)>, Error> {
        let own = self.node(node)?;
        if self.copies == 1 {
            let shards = own.first_shards().into_iter();
            return Ok(shards.map(|shard| (shard, Vec::new())).collect());
        }
        let mut nodes: Vec<_> = self.nodes.iter().collect();
        nodes.retain(|n| n.first_shards.is_some());
        nodes.sort_by_key(|n| n.number);
        let mut shards = Vec::new();
        for (i, first) in nodes.iter().enumerate() {
            let copies = nodes.iter().cycle().skip(i).take(self.copies.into());
            let copies: Vec<_> = copies.map(|n| n.number).collect();
            if copies.contains(&node) {
                let those = first.first_shards().into_iter();
                shards.extend(those.map(|shard| (shard, copies.clone())));
            }
        }
        shards.sort();
        Ok(shards)
    }

    /// The address where a node listens for the others.
    pub fn address(&self, node: u16) -> Result<&str, Error> {
        Ok(&self.node(node)?.address)
    }
}

/// Both sides of a connection show the cluster's certificate, and accept nothing else.
fn tls(pem: &[u8]) -> Result<(ServerConfig, ClientConfig), Error> {
    let certificate = CertificateDer::from_pem_slice(pem)
        .map_err(|e| invalid(format!("the certificate can't be read: {e}")))?;
    let key = PrivateKeyDer::from_pem_slice(pem)
        .map_err(|e| invalid(format!("the private key can't be read: {e}")))?;
    let fail = |e: &dyn std::fmt::Display| invalid(format!("the certificate can't be used: {e}"));
    let mut roots = RootCertStore::empty();
    roots.add(certificate.clone()).map_err(|e| fail(&e))?;
    let roots = Arc::new(roots);
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let versions = &[&rustls::version::TLS13];
    let verifier =
        WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone()).build();
    let server = ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(versions)
        .map_err(|e| fail(&e))?
        .with_client_cert_verifier(verifier.map_err(|e| fail(&e))?)
        .with_single_cert(vec![certificate.clone()], key.clone_key())
        .map_err(|e| fail(&e))?;
    let client = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .map_err(|e| fail(&e))?
        .with_root_certificates(roots)
        .with_client_auth_cert(vec![certificate], key)
        .map_err(|e| fail(&e))?;
    Ok((server, client))
}

#[cfg(test)]
mod tests {
    use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use rustls::pki_types::{ServerName, UnixTime};
    use rustls::{DigitallySignedStruct, SignatureScheme};

    use super::*;

    #[test]
    fn a_new_cluster_file_can_be_read() {
        let addresses = ["10.0.0.1:5433", "db2.internal:5433", "[::1]:5433"].map(String::from);
        let file = Cluster::generate(&addresses, 8).unwrap();
        let cluster = Cluster::parse(&file).unwrap();
        assert_eq!(cluster.shard_count, ShardCount::new(8).unwrap());
        let nodes: Vec<_> = cluster
            .nodes
            .iter()
            .map(|n| (n.number, n.address.clone(), n.first_shards().len()))
            .collect();
        let [a, b, c] = addresses;
        assert_eq!(nodes, [(1, a, 2), (2, b, 3), (3, c, 3)]);
        // A node that is added later starts without shards.
        let more = file.replace("shards 8\n", "shards 8\nnode 7 10.0.0.7:5433\n");
        let cluster = Cluster::parse(&more).unwrap();
        assert_eq!(cluster.first_shards(7).unwrap(), []);
        assert_eq!(cluster.address(7).unwrap(), "10.0.0.7:5433");
        assert!(cluster.node(4).is_err());
    }

    #[test]
    fn the_copies_of_a_shard_are_on_different_nodes() {
        let addresses = ["a:1", "b:1", "c:1", "d:1"].map(String::from);
        for copies in [1, 3] {
            let file = Cluster::generate_with_copies(&addresses, 9, copies).unwrap();
            // Neither the order nor a node that is added later makes a difference.
            let mut lines: Vec<_> = file.lines().collect();
            let last = lines.iter().position(|l| l.starts_with("node 4")).unwrap();
            lines.swap(last - 3, last);
            lines.insert(last, "node 9 e:1");
            for file in [file.clone(), lines.join("\n")] {
                let cluster = Cluster::parse(&file).unwrap();
                let mut found = std::collections::BTreeMap::<_, Vec<_>>::new();
                for node in 1..=4 {
                    for (shard, on) in cluster.first_shards(node).unwrap() {
                        assert_eq!(on.is_empty(), copies == 1);
                        assert!(copies == 1 || on.contains(&node));
                        found.entry(shard).or_default().push((node, on));
                    }
                }
                assert_eq!(found.len(), 9);
                for on in found.values() {
                    assert_eq!(on.len(), usize::from(copies));
                    assert!(on.iter().all(|(_, all)| *all == on[0].1));
                }
                if cluster.node(9).is_ok() {
                    assert_eq!(cluster.first_shards(9).unwrap(), []);
                }
            }
        }
        assert!(Cluster::generate_with_copies(&addresses, 9, 2).is_err());
        assert!(Cluster::generate_with_copies(&addresses, 9, 5).is_err());
    }

    #[test]
    fn a_wrong_cluster_file_is_refused() {
        let addresses = ["a:1".to_string(), "b:1".to_string()];
        let file = Cluster::generate(&addresses, 4).unwrap();
        for (from, to) in [
            ("shards 4", "shards 5"),
            ("shards 4", "shards 0"),
            ("shards 4", "shards 4\nshards 4"),
            ("shards 4", ""),
            ("shards 4", "shards 4\ncopies 2"),
            ("shards 4", "shards 4\ncopies 3"),
            ("shards 4", "shards 4\ncopies 1\ncopies 1"),
            ("database", "databases"),
            ("node 2", "node 1"),
            ("node 2", "node 0"),
            ("b:1", "a:1"),
            ("b:1", "b"),
            (" 2-3", " 1-3"),
            (" 2-3", " 3-2"),
            (" 2-3", " 2-3 4-5"),
            ("BEGIN CERTIFICATE", "BEGIN NOTHING"),
            ("BEGIN PRIVATE KEY", "BEGIN NOTHING"),
        ] {
            assert!(file.contains(from), "{from}");
            assert!(Cluster::parse(&file.replacen(from, to, 1)).is_err(), "{to}");
        }
    }

    /// Runs a handshake in memory, and says whether both sides are content.
    fn is_accepted(client: &Arc<ClientConfig>, server: &Arc<ServerConfig>) -> bool {
        let name = CERTIFICATE_NAME.try_into().unwrap();
        let mut client = rustls::ClientConnection::new(client.clone(), name).unwrap();
        let mut server = rustls::ServerConnection::new(server.clone()).unwrap();
        while client.is_handshaking() || server.is_handshaking() {
            let mut bytes = Vec::new();
            client.write_tls(&mut bytes).unwrap();
            server.read_tls(&mut &bytes[..]).unwrap();
            if server.process_new_packets().is_err() {
                return false;
            }
            bytes.clear();
            server.write_tls(&mut bytes).unwrap();
            client.read_tls(&mut &bytes[..]).unwrap();
            if client.process_new_packets().is_err() {
                return false;
            }
        }
        true
    }

    #[test]
    fn both_sides_need_the_key_of_the_cluster() {
        let addresses = ["a:1".to_string(), "b:1".to_string()];
        let make = || Cluster::parse(&Cluster::generate(&addresses, 2).unwrap()).unwrap();
        let (own, other) = (make(), make());
        assert!(is_accepted(&own.client, &own.server));
        assert!(!is_accepted(&own.client, &other.server));

        // Clients that don't care who they talk to.
        let mut careless = (*other.client).clone();
        let verifier = Arc::new(Careless);
        careless.dangerous().set_certificate_verifier(verifier);
        let mut right_key = (*own.client).clone();
        let verifier = Arc::new(Careless);
        right_key.dangerous().set_certificate_verifier(verifier);
        assert!(is_accepted(&Arc::new(right_key), &own.server));
        assert!(!is_accepted(&Arc::new(careless), &own.server));
        let without_key = ClientConfig::builder_with_provider(own.client.crypto_provider().clone())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(Careless))
            .with_no_client_auth();
        assert!(!is_accepted(&Arc::new(without_key), &own.server));
    }

    /// Accepts every server.
    #[derive(Debug)]
    struct Careless;

    impl ServerCertVerifier for Careless {
        fn verify_server_cert(
            &self,
            _: &CertificateDer,
            _: &[CertificateDer],
            _: &ServerName,
            _: &[u8],
            _: UnixTime,
        ) -> Result<ServerCertVerified, rustls::Error> {
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            _: &[u8],
            _: &CertificateDer,
            _: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn verify_tls13_signature(
            &self,
            _: &[u8],
            _: &CertificateDer,
            _: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            let provider = rustls::crypto::aws_lc_rs::default_provider();
            provider
                .signature_verification_algorithms
                .supported_schemes()
        }
    }
}
