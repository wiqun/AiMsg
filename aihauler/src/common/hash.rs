pub const NUM_VSLOTS: usize = 256;

/// Deterministic FNV-1a 64-bit hash (cross-language stable, zero seed randomness).
#[inline]
pub fn fnv1a_64(data: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in data {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

/// Logical partition index within `(app_id, QueueKind)`.
#[inline]
pub fn calc_part(msg_key: &str, part_count: u8) -> u8 {
    let pc = part_count.max(1) as u64;
    (fnv1a_64(msg_key.as_bytes()) % pc) as u8
}

/// Virtual slot (`0..256`) mapping a `QueueShard` onto a `QueueGroup`.
#[inline]
pub fn vslot_of(app_hash: u64, kind: u8, part: u8) -> usize {
    let mixed = app_hash ^ ((kind as u64) << 8) ^ (part as u64);
    (mixed as usize) % NUM_VSLOTS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_and_vslot_are_deterministic_and_bounded() {
        let h1 = fnv1a_64(b"OrderService");
        let h2 = fnv1a_64(b"OrderService");
        assert_eq!(h1, h2);
        assert_ne!(h1, fnv1a_64(b"PaymentService"));
        for p in 0..16u8 {
            assert!(vslot_of(h1, 1, p) < NUM_VSLOTS);
        }
        assert!(calc_part("msg_1", 16) < 16);
    }
}
