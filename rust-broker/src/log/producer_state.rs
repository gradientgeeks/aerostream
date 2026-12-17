use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

const SNAPSHOT_MAGIC: &[u8; 4] = b"APST";
const SNAPSHOT_VERSION: u16 = 1;
const SNAPSHOT_FILE: &str = "producer_state.snapshot";

/// State for a specific producer ID and epoch on a partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducerEpochState {
    pub epoch: i16,
    pub last_sequence: i32,
    pub last_offset: u64,
    pub last_timestamp: i64,
}

impl ProducerEpochState {
    pub fn new(epoch: i16, last_sequence: i32, last_offset: u64, last_timestamp: i64) -> Self {
        Self {
            epoch,
            last_sequence,
            last_offset,
            last_timestamp,
        }
    }
}

/// Result of checking a sequence number for an idempotent producer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SequenceCheckResult {
    /// Valid next sequence. Tracker updated; proceed with write.
    ValidNext,
    /// Duplicate sequence (network retry). Bypass log append; return cached last_offset.
    Duplicate { last_offset: u64 },
    /// Out-of-order sequence. Reject with error code 45 (OutOfOrderSequenceNumber).
    OutOfOrder { error_code: i16 },
}

impl SequenceCheckResult {
    pub fn is_valid_next(&self) -> bool {
        matches!(self, Self::ValidNext)
    }

    pub fn is_duplicate(&self) -> bool {
        matches!(self, Self::Duplicate { .. })
    }

    pub fn is_out_of_order(&self) -> bool {
        matches!(self, Self::OutOfOrder { .. })
    }

    pub fn duplicate_offset(&self) -> Option<u64> {
        match self {
            Self::Duplicate { last_offset } => Some(*last_offset),
            _ => None,
        }
    }

    pub fn error_code(&self) -> Option<i16> {
        match self {
            Self::OutOfOrder { error_code } => Some(*error_code),
            _ => None,
        }
    }
}

/// Tracks idempotent producer sequence numbers per active partition head.
#[derive(Debug, Clone, Default)]
pub struct ProducerStateTracker {
    pub producers: HashMap<i64, ProducerEpochState>,
    pub sequence_offsets: HashMap<(i64, i32), u64>,
}

impl ProducerStateTracker {
    pub fn new() -> Self {
        Self {
            producers: HashMap::new(),
            sequence_offsets: HashMap::new(),
        }
    }

    pub fn get_producer_state(&self, producer_id: i64) -> Option<&ProducerEpochState> {
        self.producers.get(&producer_id)
    }

    /// Atomically persists the tracker state to `<partition_dir>/producer_state.snapshot`
    /// with a CRC32C checksum so idempotent producer epochs/sequences survive broker restarts.
    pub fn save_snapshot(&self, partition_dir: &Path) -> io::Result<()> {
        let mut payload = Vec::new();
        payload.extend_from_slice(&(self.producers.len() as u32).to_be_bytes());
        for (&pid, st) in &self.producers {
            payload.extend_from_slice(&pid.to_be_bytes());
            payload.extend_from_slice(&st.epoch.to_be_bytes());
            payload.extend_from_slice(&st.last_sequence.to_be_bytes());
            payload.extend_from_slice(&st.last_offset.to_be_bytes());
            payload.extend_from_slice(&st.last_timestamp.to_be_bytes());
        }
        payload.extend_from_slice(&(self.sequence_offsets.len() as u32).to_be_bytes());
        for (&(pid, seq), &off) in &self.sequence_offsets {
            payload.extend_from_slice(&pid.to_be_bytes());
            payload.extend_from_slice(&seq.to_be_bytes());
            payload.extend_from_slice(&off.to_be_bytes());
        }

        let crc = crc32c::crc32c(&payload);
        let mut out = Vec::with_capacity(10 + payload.len());
        out.extend_from_slice(SNAPSHOT_MAGIC);
        out.extend_from_slice(&SNAPSHOT_VERSION.to_be_bytes());
        out.extend_from_slice(&crc.to_be_bytes());
        out.extend_from_slice(&payload);

        fs::create_dir_all(partition_dir)?;
        let tmp_path = partition_dir.join(format!("{}.tmp", SNAPSHOT_FILE));
        let final_path = partition_dir.join(SNAPSHOT_FILE);
        {
            let mut f = File::create(&tmp_path)?;
            f.write_all(&out)?;
            f.sync_all()?;
        }
        fs::rename(&tmp_path, &final_path)?;
        Ok(())
    }

    /// Loads `<partition_dir>/producer_state.snapshot` on startup. Returns an empty tracker
    /// if no snapshot exists or if the file is corrupt.
    pub fn load_snapshot(partition_dir: &Path) -> Self {
        let path = partition_dir.join(SNAPSHOT_FILE);
        let bytes = match fs::read(&path) {
            Ok(b) => b,
            Err(_) => return Self::new(),
        };
        match Self::decode_snapshot(&bytes) {
            Some(tracker) => tracker,
            None => {
                tracing::warn!(
                    "[AeroMQ Broker] Corrupt producer_state snapshot at {:?}; starting fresh",
                    path
                );
                Self::new()
            }
        }
    }

    fn decode_snapshot(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 10 || &bytes[0..4] != SNAPSHOT_MAGIC {
            return None;
        }
        let ver = u16::from_be_bytes(bytes[4..6].try_into().ok()?);
        if ver != SNAPSHOT_VERSION {
            return None;
        }
        let stored_crc = u32::from_be_bytes(bytes[6..10].try_into().ok()?);
        let payload = &bytes[10..];
        if crc32c::crc32c(payload) != stored_crc {
            return None;
        }
        let mut pos = 0usize;
        let read_slice = |p: &mut usize, n: usize| -> Option<&[u8]> {
            if *p + n > payload.len() {
                return None;
            }
            let s = &payload[*p..*p + n];
            *p += n;
            Some(s)
        };
        let num_producers = u32::from_be_bytes(read_slice(&mut pos, 4)?.try_into().ok()?) as usize;
        let mut producers = HashMap::with_capacity(num_producers);
        for _ in 0..num_producers {
            let pid = i64::from_be_bytes(read_slice(&mut pos, 8)?.try_into().ok()?);
            let epoch = i16::from_be_bytes(read_slice(&mut pos, 2)?.try_into().ok()?);
            let last_sequence = i32::from_be_bytes(read_slice(&mut pos, 4)?.try_into().ok()?);
            let last_offset = u64::from_be_bytes(read_slice(&mut pos, 8)?.try_into().ok()?);
            let last_timestamp = i64::from_be_bytes(read_slice(&mut pos, 8)?.try_into().ok()?);
            producers.insert(
                pid,
                ProducerEpochState {
                    epoch,
                    last_sequence,
                    last_offset,
                    last_timestamp,
                },
            );
        }
        let num_seq = u32::from_be_bytes(read_slice(&mut pos, 4)?.try_into().ok()?) as usize;
        let mut sequence_offsets = HashMap::with_capacity(num_seq);
        for _ in 0..num_seq {
            let pid = i64::from_be_bytes(read_slice(&mut pos, 8)?.try_into().ok()?);
            let seq = i32::from_be_bytes(read_slice(&mut pos, 4)?.try_into().ok()?);
            let off = u64::from_be_bytes(read_slice(&mut pos, 8)?.try_into().ok()?);
            sequence_offsets.insert((pid, seq), off);
        }
        if pos != payload.len() {
            return None;
        }
        Some(Self {
            producers,
            sequence_offsets,
        })
    }

    /// Validates sequence number against tracker state:
    /// returns ValidNext for expected sequence, Duplicate for retry, or OutOfOrder.
    pub fn check_and_update_sequence(
        &mut self,
        producer_id: i64,
        epoch: i16,
        base_sequence: i32,
        record_count: i32,
        offset: u64,
    ) -> SequenceCheckResult {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        let count = record_count.max(1);
        let last_seq = base_sequence + count - 1;

        match self.producers.get_mut(&producer_id) {
            None => {
                // First sequence from a new PID.
                // Standard Kafka producer starts at sequence 0.
                if base_sequence == 0 {
                    self.producers.insert(
                        producer_id,
                        ProducerEpochState {
                            epoch,
                            last_sequence: last_seq,
                            last_offset: offset,
                            last_timestamp: now,
                        },
                    );
                    for s in base_sequence..=last_seq {
                        self.sequence_offsets.insert((producer_id, s), offset);
                    }
                    SequenceCheckResult::ValidNext
                } else {
                    SequenceCheckResult::OutOfOrder { error_code: 45 }
                }
            }
            Some(state) => {
                if epoch > state.epoch {
                    // Epoch bumped: sequences reset starting from 0.
                    if base_sequence == 0 {
                        state.epoch = epoch;
                        state.last_sequence = last_seq;
                        state.last_offset = offset;
                        state.last_timestamp = now;
                        self.sequence_offsets.retain(|&(p, _), _| p != producer_id);
                        for s in base_sequence..=last_seq {
                            self.sequence_offsets.insert((producer_id, s), offset);
                        }
                        SequenceCheckResult::ValidNext
                    } else {
                        SequenceCheckResult::OutOfOrder { error_code: 45 }
                    }
                } else if epoch < state.epoch {
                    // Stale/fenced epoch
                    let cached = self
                        .sequence_offsets
                        .get(&(producer_id, base_sequence))
                        .copied()
                        .unwrap_or(state.last_offset);
                    SequenceCheckResult::Duplicate { last_offset: cached }
                } else if base_sequence == state.last_sequence + 1 {
                    // Valid next sequential batch
                    state.last_sequence = last_seq;
                    state.last_offset = offset;
                    state.last_timestamp = now;
                    for s in base_sequence..=last_seq {
                        self.sequence_offsets.insert((producer_id, s), offset);
                    }
                    SequenceCheckResult::ValidNext
                } else if base_sequence <= state.last_sequence {
                    // Duplicate / network retry
                    let cached = self
                        .sequence_offsets
                        .get(&(producer_id, base_sequence))
                        .copied()
                        .unwrap_or(state.last_offset);
                    SequenceCheckResult::Duplicate { last_offset: cached }
                } else {
                    // base_sequence > state.last_sequence + 1
                    SequenceCheckResult::OutOfOrder { error_code: 45 }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sequence_progression_0_1_2_accepted() {
        let mut tracker = ProducerStateTracker::new();
        let pid = 1000i64;
        let epoch = 0i16;

        // Sequence 0
        let res0 = tracker.check_and_update_sequence(pid, epoch, 0, 1, 0);
        assert_eq!(res0, SequenceCheckResult::ValidNext);
        assert_eq!(tracker.get_producer_state(pid).unwrap().last_sequence, 0);
        assert_eq!(tracker.get_producer_state(pid).unwrap().last_offset, 0);

        // Sequence 1
        let res1 = tracker.check_and_update_sequence(pid, epoch, 1, 1, 1);
        assert_eq!(res1, SequenceCheckResult::ValidNext);
        assert_eq!(tracker.get_producer_state(pid).unwrap().last_sequence, 1);
        assert_eq!(tracker.get_producer_state(pid).unwrap().last_offset, 1);

        // Sequence 2
        let res2 = tracker.check_and_update_sequence(pid, epoch, 2, 1, 2);
        assert_eq!(res2, SequenceCheckResult::ValidNext);
        assert_eq!(tracker.get_producer_state(pid).unwrap().last_sequence, 2);
        assert_eq!(tracker.get_producer_state(pid).unwrap().last_offset, 2);
    }

    #[test]
    fn test_duplicate_sequence_returns_cached_offset() {
        let mut tracker = ProducerStateTracker::new();
        let pid = 1000i64;
        let epoch = 0i16;

        // Produce 0 and 1
        assert_eq!(
            tracker.check_and_update_sequence(pid, epoch, 0, 1, 10),
            SequenceCheckResult::ValidNext
        );
        assert_eq!(
            tracker.check_and_update_sequence(pid, epoch, 1, 1, 11),
            SequenceCheckResult::ValidNext
        );

        // Retrying sequence 1 with a hypothetical new offset 12
        let retry_res = tracker.check_and_update_sequence(pid, epoch, 1, 1, 12);
        assert_eq!(
            retry_res,
            SequenceCheckResult::Duplicate { last_offset: 11 }
        );
        // Tracker state remains at sequence 1, offset 11
        assert_eq!(tracker.get_producer_state(pid).unwrap().last_sequence, 1);
        assert_eq!(tracker.get_producer_state(pid).unwrap().last_offset, 11);
    }

    #[test]
    fn test_out_of_order_sequence_after_sequence_1() {
        let mut tracker = ProducerStateTracker::new();
        let pid = 1000i64;
        let epoch = 0i16;

        // Produce 0 and 1
        assert_eq!(
            tracker.check_and_update_sequence(pid, epoch, 0, 1, 0),
            SequenceCheckResult::ValidNext
        );
        assert_eq!(
            tracker.check_and_update_sequence(pid, epoch, 1, 1, 1),
            SequenceCheckResult::ValidNext
        );

        // Sequence 5 after sequence 1
        let ooo_res = tracker.check_and_update_sequence(pid, epoch, 5, 1, 2);
        assert_eq!(
            ooo_res,
            SequenceCheckResult::OutOfOrder { error_code: 45 }
        );
        // State remains at sequence 1
        assert_eq!(tracker.get_producer_state(pid).unwrap().last_sequence, 1);
        assert_eq!(tracker.get_producer_state(pid).unwrap().last_offset, 1);
    }

    #[test]
    fn test_new_pid_out_of_order_start() {
        let mut tracker = ProducerStateTracker::new();
        let pid = 2000i64;
        let epoch = 0i16;

        // Starting with sequence > 0 on new PID
        let res = tracker.check_and_update_sequence(pid, epoch, 3, 1, 0);
        assert_eq!(res, SequenceCheckResult::OutOfOrder { error_code: 45 });
        assert!(tracker.get_producer_state(pid).is_none());
    }

    #[test]
    fn test_snapshot_persistence_and_restart_reload() {
        let dir = tempfile::tempdir().unwrap();
        let mut tracker = ProducerStateTracker::new();
        assert_eq!(tracker.check_and_update_sequence(101, 2, 0, 3, 10), SequenceCheckResult::ValidNext);
        assert_eq!(tracker.check_and_update_sequence(101, 2, 3, 2, 13), SequenceCheckResult::ValidNext);
        assert_eq!(tracker.check_and_update_sequence(202, 0, 0, 1, 15), SequenceCheckResult::ValidNext);

        tracker.save_snapshot(dir.path()).unwrap();

        // Reload into a brand-new tracker (simulating broker restart)
        let mut reloaded = ProducerStateTracker::load_snapshot(dir.path());
        assert_eq!(reloaded.get_producer_state(101).unwrap().epoch, 2);
        assert_eq!(reloaded.get_producer_state(101).unwrap().last_sequence, 4);
        assert_eq!(reloaded.get_producer_state(101).unwrap().last_offset, 13);
        assert_eq!(reloaded.get_producer_state(202).unwrap().last_sequence, 0);

        // Duplicate retry after restart returns cached offset instead of appending
        assert_eq!(
            reloaded.check_and_update_sequence(101, 2, 3, 2, 99),
            SequenceCheckResult::Duplicate { last_offset: 13 }
        );
        // Next expected sequence succeeds
        assert_eq!(
            reloaded.check_and_update_sequence(101, 2, 5, 1, 20),
            SequenceCheckResult::ValidNext
        );

        // Corrupt snapshot file falls back safely to empty tracker
        fs::write(dir.path().join(SNAPSHOT_FILE), b"APST\x00\x01corruptdata").unwrap();
        let corrupt = ProducerStateTracker::load_snapshot(dir.path());
        assert!(corrupt.producers.is_empty());
    }
}
