//! Compressed interval ledger (`rb.bin`) tracking which per-world `seq_id`s are
//! currently rolled back — without ever rewriting immutable `.bcp` segments.

const RB_MAGIC: &[u8; 4] = b"BCPR";
const RB_VERSION: u8 = 1;

/// Sorted, non-overlapping inclusive ranges `(start, end)` of rolled-back event IDs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RollbackLedger {
    ranges: Vec<(u64, u64)>,
    dirty: bool,
}

impl RollbackLedger {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_dirty(&self) -> bool {
        self.dirty
    }

    pub fn clear_dirty(&mut self) {
        self.dirty = false;
    }

    pub fn range_count(&self) -> usize {
        self.ranges.len()
    }

    pub fn rolled_back_count(&self) -> u64 {
        self.ranges
            .iter()
            .map(|(a, b)| b.saturating_sub(*a).saturating_add(1))
            .sum()
    }

    #[inline]
    pub fn is_rolled_back(&self, seq_id: u64) -> bool {
        match self.ranges.binary_search_by_key(&seq_id, |(start, _)| *start) {
            Ok(_) => true,
            Err(0) => false,
            Err(i) => {
                let (_, end) = self.ranges[i - 1];
                seq_id <= end
            }
        }
    }

    /// Mark a batch of event sequence IDs as rolled back, coalescing adjacent IDs.
    pub fn mark_many(&mut self, ids: &[u64]) {
        if ids.is_empty() {
            return;
        }
        let mut sorted = ids.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        // Convert to intervals then merge with existing sorted ranges.
        let mut added: Vec<(u64, u64)> = Vec::new();
        for id in sorted {
            if let Some(last) = added.last_mut()
                && id <= last.1.saturating_add(1)
            {
                last.1 = last.1.max(id);
                continue;
            }
            added.push((id, id));
        }
        let mut combined = Vec::with_capacity(self.ranges.len() + added.len());
        combined.extend_from_slice(&self.ranges);
        combined.extend_from_slice(&added);
        combined.sort_unstable_by_key(|r| r.0);

        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(combined.len());
        for (s, e) in combined {
            if let Some(last) = merged.last_mut()
                && s <= last.1.saturating_add(1)
            {
                last.1 = last.1.max(e);
                continue;
            }
            merged.push((s, e));
        }
        if merged != self.ranges {
            self.ranges = merged;
            self.dirty = true;
        }
    }

    /// Clear rolled-back state for a batch of event IDs (used by `/co restore`).
    pub fn clear_many(&mut self, ids: &[u64]) {
        if ids.is_empty() || self.ranges.is_empty() {
            return;
        }
        let mut sorted = ids.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        let mut to_remove: Vec<(u64, u64)> = Vec::new();
        for id in sorted {
            if let Some(last) = to_remove.last_mut()
                && id <= last.1.saturating_add(1)
            {
                last.1 = last.1.max(id);
                continue;
            }
            to_remove.push((id, id));
        }

        let mut out: Vec<(u64, u64)> = Vec::with_capacity(self.ranges.len());
        let mut ri = 0usize;
        for &(mut s, e) in &self.ranges {
            while ri < to_remove.len() && to_remove[ri].1 < s {
                ri += 1;
            }
            let mut k = ri;
            while k < to_remove.len() && to_remove[k].0 <= e {
                let (rs, re) = to_remove[k];
                if rs > s {
                    out.push((s, rs - 1));
                }
                if re >= e {
                    s = u64::MAX;
                    break;
                }
                s = re + 1;
                k += 1;
            }
            if s <= e {
                out.push((s, e));
            }
        }
        if out != self.ranges {
            self.ranges = out;
            self.dirty = true;
        }
    }

    /// Drop any rollback markers strictly older than `min_seq_id` (after `/co purge`).
    pub fn prune_below(&mut self, min_seq_id: u64) {
        let mut out = Vec::with_capacity(self.ranges.len());
        for &(s, e) in &self.ranges {
            if e < min_seq_id {
                continue;
            }
            out.push((s.max(min_seq_id), e));
        }
        if out != self.ranges {
            self.ranges = out;
            self.dirty = true;
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(13 + self.ranges.len() * 16);
        out.extend_from_slice(RB_MAGIC);
        out.push(RB_VERSION);
        out.extend_from_slice(&(self.ranges.len() as u32).to_le_bytes());
        for &(s, e) in &self.ranges {
            out.extend_from_slice(&s.to_le_bytes());
            out.extend_from_slice(&e.to_le_bytes());
        }
        let crc = crc32fast::hash(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    pub fn decode(data: &[u8]) -> Result<Self, String> {
        if data.len() < 13 {
            return Err("rb.bin too short".into());
        }
        let body = &data[..data.len() - 4];
        let crc = u32::from_le_bytes(data[data.len() - 4..].try_into().unwrap());
        if crc32fast::hash(body) != crc {
            return Err("rb.bin crc mismatch".into());
        }
        if &body[0..4] != RB_MAGIC || body[4] != RB_VERSION {
            return Err("rb.bin bad header".into());
        }
        let count = u32::from_le_bytes(body[5..9].try_into().unwrap()) as usize;
        let expected_len = count.checked_mul(16).and_then(|n| n.checked_add(9));
        if expected_len != Some(body.len()) {
            return Err("rb.bin length mismatch".into());
        }
        let mut ranges = Vec::with_capacity(count);
        let mut c = 9;
        for _ in 0..count {
            let s = u64::from_le_bytes(body[c..c + 8].try_into().unwrap());
            let e = u64::from_le_bytes(body[c + 8..c + 16].try_into().unwrap());
            c += 16;
            if s <= e {
                ranges.push((s, e));
            }
        }
        Ok(Self {
            ranges,
            dirty: false,
        })
    }
}
