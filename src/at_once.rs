//! Bytes in messages. Without this, serde takes each of them by itself, as it would for any other list. For the 20 MiB of a large
//! transaction that takes 0.15 s, and longer on a busy machine. Meanwhile, the network thread can't send anything else, such
//! as the signs of life of a leader.
//!
//! The encoded message is the same. Use it as `#[serde(with = "crate::at_once")]`.

use std::fmt;
use std::marker::PhantomData;

use serde::de::{Deserializer, Error, Visitor};
use serde::ser::Serializer;

pub(crate) fn serialize<S: Serializer>(
    bytes: &impl AsRef<[u8]>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_bytes(bytes.as_ref())
}

pub(crate) fn deserialize<'de, D: Deserializer<'de>, T: for<'a> From<&'a [u8]>>(
    deserializer: D,
) -> Result<T, D::Error> {
    deserializer.deserialize_bytes(Bytes(PhantomData))
}

struct Bytes<T>(PhantomData<T>);

impl<T: for<'a> From<&'a [u8]>> Visitor<'_> for Bytes<T> {
    type Value = T;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("bytes")
    }

    fn visit_bytes<E: Error>(self, bytes: &[u8]) -> Result<T, E> {
        Ok(bytes.into())
    }
}

/// The same for bytes that can be missing.
pub(crate) mod optional {
    use std::sync::Arc;

    use serde::{Deserialize, Serialize};

    use super::*;

    #[derive(Serialize, Deserialize)]
    struct Whole<T: AsRef<[u8]> + for<'a> From<&'a [u8]>>(#[serde(with = "crate::at_once")] T);

    pub(crate) fn serialize<S: Serializer>(
        bytes: &Option<Arc<[u8]>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        bytes.clone().map(Whole).serialize(serializer)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Arc<[u8]>>, D::Error> {
        let bytes = Option::<Whole<_>>::deserialize(deserializer)?;
        Ok(bytes.map(|Whole(bytes)| bytes))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde::{Deserialize, Serialize};

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Slow(
        Vec<u8>,
        Arc<[u8]>,
        Option<Arc<[u8]>>,
        Option<Arc<[u8]>>,
        u16,
    );

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Quick(
        #[serde(with = "crate::at_once")] Vec<u8>,
        #[serde(with = "crate::at_once")] Arc<[u8]>,
        #[serde(with = "crate::at_once::optional")] Option<Arc<[u8]>>,
        #[serde(with = "crate::at_once::optional")] Option<Arc<[u8]>>,
        u16,
    );

    #[test]
    fn the_message_is_the_same() {
        for len in [0, 1, 127, 128, 100_000] {
            let bytes: Vec<u8> = (0..len).map(|i| i as u8).collect();
            let shared: Arc<[u8]> = bytes.as_slice().into();
            let (a, b, c) = (bytes, shared.clone(), Some(shared));
            let slow = Slow(a.clone(), b.clone(), c.clone(), None, 300);
            let quick = Quick(a, b, c, None, 300);
            let encoded = postcard::to_stdvec(&slow).unwrap();
            assert_eq!(postcard::to_stdvec(&quick).unwrap(), encoded);
            assert_eq!(postcard::from_bytes::<Quick>(&encoded).unwrap(), quick);
            assert!(postcard::from_bytes::<Quick>(&encoded[..encoded.len() - 3]).is_err());
        }
    }
}
