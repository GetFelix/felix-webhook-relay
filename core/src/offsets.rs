//! What a source's offsets say about lost and waiting records. An offset need
//! not hold a record: Felix spends some on its own entries, after a restart or
//! a change of leader.

/// The offsets of a hole, between the record handled last and the one at
/// `offset`, that retention may have taken. `oldest` is the first offset the
/// stream still holds: at or above it nothing was trimmed. `None` when it is
/// not known, and the whole hole is in doubt.
pub fn possibly_lost(last: u64, offset: u64, oldest: Option<u64>) -> Option<(u64, u64)> {
    let from = last + 1;
    let end = oldest.map_or(offset, |oldest| oldest.min(offset));
    (from < end).then(|| (from, end - 1))
}

/// Offsets an endpoint still has to get through in `[oldest, tail)`. Nothing
/// below `oldest` is left to send, whatever was acknowledged.
pub fn lag(last_acked: Option<u64>, start_offset: u64, oldest: u64, tail: u64) -> u64 {
    let next = last_acked.map_or(start_offset, |acked| acked + 1);
    tail.saturating_sub(next.max(oldest))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hole_the_stream_still_covers_loses_nothing() {
        assert_eq!(possibly_lost(5, 7, Some(0)), None);
        assert_eq!(possibly_lost(5, 9, Some(6)), None);
        assert_eq!(possibly_lost(5, 6, Some(6)), None);
    }

    #[test]
    fn a_trimmed_hole_is_reported_up_to_the_oldest_record() {
        assert_eq!(possibly_lost(5, 100, Some(100)), Some((6, 99)));
        assert_eq!(possibly_lost(5, 100, Some(40)), Some((6, 39)));
        // Retention moved on again before it was asked.
        assert_eq!(possibly_lost(5, 100, Some(500)), Some((6, 99)));
        assert_eq!(possibly_lost(5, 100, None), Some((6, 99)));
    }

    #[test]
    fn lag_leaves_out_offsets_below_the_oldest_record() {
        assert_eq!(lag(None, 0, 900, 1000), 100);
        assert_eq!(lag(Some(10), 0, 900, 1000), 100);
        assert_eq!(lag(None, 950, 900, 1000), 50);
        assert_eq!(lag(Some(999), 0, 900, 1000), 0);
    }
}
