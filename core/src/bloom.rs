//! Deterministic adaptive Bloom filters for spatial chunk, actor, and symbol pruning.
//!
//! Uses adaptive sizing (`min_bytes..=max_bytes` power of two) per segment so small
//! segments stay tiny on disk while 65K-event segments get full 32,768-bit spatial
//! selectivity.

/// Compact power-of-two Bloom filter using SplitMix64 double hashing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdaptiveBloom {
    pub hashes: u8,
    pub bits: Vec<u8>,
}

impl AdaptiveBloom {
    /// Allocate a Bloom filter with `num_bytes` bytes (rounded up to power of two,
    /// clamped to `min_bytes..=max_bytes`) and `hashes` probes.
    pub fn sized_for(unique_items: usize, min_bytes: usize, max_bytes: usize, hashes: u8) -> Self {
        // ~16 bits per unique item gives <0.2% false-positive rate with 4 hashes.
        let desired_bytes = unique_items.saturating_mul(2).max(min_bytes);
        let pow2 = desired_bytes.next_power_of_two().clamp(min_bytes, max_bytes);
        Self {
            hashes: hashes.max(1),
            bits: vec![0u8; pow2],
        }
    }

    pub fn from_raw(hashes: u8, bits: Vec<u8>) -> Result<Self, String> {
        if bits.is_empty() || !bits.len().is_power_of_two() || bits.len() > 16_384 {
            return Err(format!("invalid bloom byte length: {}", bits.len()));
        }
        Ok(Self {
            hashes: hashes.max(1),
            bits,
        })
    }

    #[inline]
    pub fn bit_len(&self) -> u64 {
        (self.bits.len() as u64) * 8
    }

    #[inline]
    pub fn insert_u64(&mut self, key: u64) {
        let mask = self.bit_len() - 1;
        let (h1, h2) = double_hash(key);
        for i in 0..u64::from(self.hashes) {
            let idx = (h1.wrapping_add(i.wrapping_mul(h2))) & mask;
            self.bits[(idx >> 3) as usize] |= 1u8 << (idx & 7);
        }
    }

    #[inline]
    pub fn may_contain_u64(&self, key: u64) -> bool {
        let mask = self.bit_len() - 1;
        let (h1, h2) = double_hash(key);
        for i in 0..u64::from(self.hashes) {
            let idx = (h1.wrapping_add(i.wrapping_mul(h2))) & mask;
            if (self.bits[(idx >> 3) as usize] & (1u8 << (idx & 7))) == 0 {
                return false;
            }
        }
        true
    }

    pub fn encode(&self, out: &mut Vec<u8>) {
        out.push(self.hashes);
        out.extend_from_slice(&(self.bits.len() as u16).to_le_bytes());
        out.extend_from_slice(&self.bits);
    }

    pub fn decode(data: &[u8], cursor: &mut usize) -> Result<Self, String> {
        if 3 > data.len().saturating_sub(*cursor) {
            return Err("truncated bloom header".into());
        }
        let hashes = data[*cursor];
        let len = u16::from_le_bytes([data[*cursor + 1], data[*cursor + 2]]) as usize;
        *cursor += 3;
        if len > data.len().saturating_sub(*cursor) {
            return Err("truncated bloom payload".into());
        }
        let bits = data[*cursor..*cursor + len].to_vec();
        *cursor += len;
        Self::from_raw(hashes, bits)
    }
}

/// Pack a `(chunk_x, chunk_z)` coordinate pair into a canonical `u64` Bloom key.
#[inline]
pub const fn chunk_key(cx: i32, cz: i32) -> u64 {
    ((cx as u32 as u64) << 32) | (cz as u32 as u64)
}

/// Convert block `(x, z)` into chunk `(cx, cz)` via arithmetic shift.
#[inline]
pub const fn block_to_chunk(x: i32, z: i32) -> (i32, i32) {
    (x >> 4, z >> 4)
}

#[inline]
fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[inline]
fn double_hash(key: u64) -> (u64, u64) {
    let h1 = splitmix64(key ^ 0xA24B_AED4_963E_E407);
    let h2 = splitmix64(key.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x9FB2_1C65_1E98_DF25) | 1;
    (h1, h2)
}
