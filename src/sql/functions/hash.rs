//! The hash of texts that Postgres has, because applications make numbers for locks with it.

fn mix(mut a: u32, mut b: u32, mut c: u32) -> [u32; 3] {
    for [first, second, third] in [[4, 6, 8], [16, 19, 4]] {
        a = a.wrapping_sub(c) ^ c.rotate_left(first);
        c = c.wrapping_add(b);
        b = b.wrapping_sub(a) ^ a.rotate_left(second);
        a = a.wrapping_add(c);
        c = c.wrapping_sub(b) ^ b.rotate_left(third);
        b = b.wrapping_add(a);
    }
    [a, b, c]
}

/// `hashtextextended`. Without a seed, the lower half is `hashtext`.
pub(crate) fn hash(bytes: &[u8], seed: u64) -> u64 {
    let first = 0x9e37_79b9_u32
        .wrapping_add(bytes.len() as u32)
        .wrapping_add(3_923_095);
    let [mut a, mut b, mut c] = [first; 3];
    if seed != 0 {
        [a, b, c] = mix(
            a.wrapping_add((seed >> 32) as u32),
            b.wrapping_add(seed as u32),
            c,
        );
    }
    let word = |bytes: &[u8]| {
        let mut word = [0; 4];
        word[..bytes.len()].copy_from_slice(bytes);
        u32::from_le_bytes(word)
    };
    let (parts, rest) = bytes.as_chunks::<12>();
    for part in parts {
        [a, b, c] = mix(
            a.wrapping_add(word(&part[..4])),
            b.wrapping_add(word(&part[4..8])),
            c.wrapping_add(word(&part[8..])),
        );
    }
    let mut words = rest.chunks(4).map(word);
    let mut next = || words.next().unwrap_or(0);
    a = a.wrapping_add(next());
    b = b.wrapping_add(next());
    // The lowest byte is where the length was at first.
    c = c.wrapping_add(next() << 8);
    c = (c ^ b).wrapping_sub(b.rotate_left(14));
    a = (a ^ c).wrapping_sub(c.rotate_left(11));
    b = (b ^ a).wrapping_sub(a.rotate_left(25));
    c = (c ^ b).wrapping_sub(b.rotate_left(16));
    a = (a ^ c).wrapping_sub(c.rotate_left(4));
    b = (b ^ a).wrapping_sub(a.rotate_left(14));
    c = (c ^ b).wrapping_sub(b.rotate_left(24));
    u64::from(b) << 32 | u64::from(c)
}
