use std::collections::{HashMap, VecDeque};

/// Maximum number of recent batches retained per producer ID (matches Kafka's
/// 5-batch sliding window for `max.in.flight.requests.per.connection <= 5`).
pub const MAX_BATCH_WINDOW: usize = 5;

/// Metadata for a single appended batch within a producer's sliding window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchMetadata {
    pub base_sequence: i32,
    pub last_sequence: i32,
    pub base_offset: u64,
    pub last_offset: u64,
}

/// State for a specific producer ID and epoch on a partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducerEpochState {
    pub epoch: i16,
    pub last_sequence: i32,
    pub last_offset: u64,
    pub last_timestamp: i64,
    /// Bounded sliding window of the last `MAX_BATCH_WINDOW` (5) batches.
    pub batches: VecDeque<BatchMetadata>,
}

impl ProducerEpochState {
    pub fn new(epoch: i16, last_sequence: i32, last_offset: u64, last_timestamp: i64) -> Self {
        Self {
            epoch,
            last_sequence,
            last_offset,
            last_timestamp,
            batches: VecDeque::with_capacity(MAX_BATCH_WINDOW),
        }
    }

    pub fn add_batch(&mut self, batch: BatchMetadata) {
        if self.batches.len() >= MAX_BATCH_WINDOW {
            self.batches.pop_front();
        }
        self.batches.push_back(batch);
    }

    /// Looks up a duplicate batch within the 5-batch sliding window.
    pub fn find_duplicate(&self, base_sequence: i32) -> Option<&BatchMetadata> {
        self.batches
            .iter()
            .rev()
            .find(|b| b.base_sequence <= base_sequence && base_sequence <= b.last_sequence)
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
/// Bounded to a 5-batch sliding window per PID so memory usage is O(active PIDs).
#[derive(Debug, Clone, Default)]
pub struct ProducerStateTracker {
    pub producers: HashMap<i64, ProducerEpochState>,
}

impl ProducerStateTracker {
    pub fn new() -> Self {
        Self {
            producers: HashMap::new(),
        }
    }

    pub fn get_producer_state(&self, producer_id: i64) -> Option<&ProducerEpochState> {
        self.producers.get(&producer_id)
    }

    /// Looks up the cached base offset for a duplicate sequence within the 5-batch window.
    pub fn lookup_duplicate_offset(&self, producer_id: i64, base_sequence: i32) -> Option<u64> {
        self.producers
            .get(&producer_id)
            .and_then(|st| st.find_duplicate(base_sequence))
            .map(|b| b.base_offset)
    }

    /// Validates sequence number against tracker state:
    /// returns ValidNext for expected sequence, Duplicate for retry within the
    /// 5-batch sliding window, or OutOfOrder (45) for gaps or sequences older than the window.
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
        let last_off = offset + (count as u64).saturating_sub(1);

        match self.producers.get_mut(&producer_id) {
            None => {
                // First sequence from a new PID.
                // Standard Kafka producer starts at sequence 0.
                if base_sequence == 0 {
                    let mut state = ProducerEpochState::new(epoch, last_seq, offset, now);
                    state.add_batch(BatchMetadata {
                        base_sequence,
                        last_sequence: last_seq,
                        base_offset: offset,
                        last_offset: last_off,
                    });
                    self.producers.insert(producer_id, state);
                    SequenceCheckResult::ValidNext
                } else {
                    SequenceCheckResult::OutOfOrder { error_code: 45 }
                }
            }
            Some(state) => {
                if epoch > state.epoch {
                    // Epoch bumped: sequences reset starting from 0 and sliding window clears.
                    if base_sequence == 0 {
                        state.epoch = epoch;
                        state.last_sequence = last_seq;
                        state.last_offset = offset;
                        state.last_timestamp = now;
                        state.batches.clear();
                        state.add_batch(BatchMetadata {
                            base_sequence,
                            last_sequence: last_seq,
                            base_offset: offset,
                            last_offset: last_off,
                        });
                        SequenceCheckResult::ValidNext
                    } else {
                        SequenceCheckResult::OutOfOrder { error_code: 45 }
                    }
                } else if epoch < state.epoch {
                    // Stale/fenced epoch
                    let cached = state
                        .find_duplicate(base_sequence)
                        .map(|b| b.base_offset)
                        .unwrap_or(state.last_offset);
                    SequenceCheckResult::Duplicate { last_offset: cached }
                } else if base_sequence == state.last_sequence + 1 {
                    // Valid next sequential batch
                    state.last_sequence = last_seq;
                    state.last_offset = offset;
                    state.last_timestamp = now;
                    state.add_batch(BatchMetadata {
                        base_sequence,
                        last_sequence: last_seq,
                        base_offset: offset,
                        last_offset: last_off,
                    });
                    SequenceCheckResult::ValidNext
                } else if base_sequence <= state.last_sequence {
                    // Duplicate / network retry — must match a batch in the 5-batch sliding window.
                    if let Some(dup) = state.find_duplicate(base_sequence) {
                        SequenceCheckResult::Duplicate { last_offset: dup.base_offset }
                    } else {
                        // Older than the 5-batch sliding window: reject as OutOfOrderSequenceNumber (45).
                        SequenceCheckResult::OutOfOrder { error_code: 45 }
                    }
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
    fn test_sliding_window_bounded_to_5_batches() {
        let mut tracker = ProducerStateTracker::new();
        let pid = 42i64;
        let epoch = 0i16;

        // Append 100 batches of 2 records each
        for i in 0..100 {
            let base_seq = i * 2;
            let base_off = (i * 2) as u64;
            assert_eq!(
                tracker.check_and_update_sequence(pid, epoch, base_seq, 2, base_off),
                SequenceCheckResult::ValidNext
            );
            assert!(
                tracker.get_producer_state(pid).unwrap().batches.len() <= MAX_BATCH_WINDOW,
                "window must never exceed 5 batches"
            );
        }

        let st = tracker.get_producer_state(pid).unwrap();
        assert_eq!(st.batches.len(), MAX_BATCH_WINDOW);
        // Window holds batches 95, 96, 97, 98, 99 (base_seq 190..=198)
        for i in 95..100 {
            let base_seq = i * 2;
            let expected_off = (i * 2) as u64;
            assert_eq!(
                tracker.check_and_update_sequence(pid, epoch, base_seq, 2, 9999),
                SequenceCheckResult::Duplicate { last_offset: expected_off }
            );
        }

        // Batch 94 (base_seq 188) was evicted from the 5-batch window -> OutOfOrder(45)
        assert_eq!(
            tracker.check_and_update_sequence(pid, epoch, 94 * 2, 2, 9999),
            SequenceCheckResult::OutOfOrder { error_code: 45 }
        );
    }

    #[test]
    fn test_epoch_bump_clears_sliding_window() {
        let mut tracker = ProducerStateTracker::new();
        let pid = 7i64;
        for i in 0..5 {
            assert_eq!(
                tracker.check_and_update_sequence(pid, 0, i, 1, i as u64),
                SequenceCheckResult::ValidNext
            );
        }
        assert_eq!(tracker.get_producer_state(pid).unwrap().batches.len(), 5);

        // Epoch bump resets sequence to 0 and clears old window
        assert_eq!(
            tracker.check_and_update_sequence(pid, 1, 0, 1, 100),
            SequenceCheckResult::ValidNext
        );
        let st = tracker.get_producer_state(pid).unwrap();
        assert_eq!(st.epoch, 1);
        assert_eq!(st.batches.len(), 1);
        assert_eq!(
            tracker.check_and_update_sequence(pid, 1, 0, 1, 200),
            SequenceCheckResult::Duplicate { last_offset: 100 }
        );
    }
}
