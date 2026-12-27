use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::num::NonZeroUsize;
use std::ops::Range;

use crate::{Result, TarEntry};

/// Limits for combining requests within a single archive.
#[derive(Clone, Copy, Debug)]
pub struct RangePlanner {
    /// Maximum unused bytes to fetch between consecutive members.
    pub max_gap_bytes: u64,
    /// Hard limit per read, including gaps.
    pub max_range_bytes: NonZeroUsize,
}

impl Default for RangePlanner {
    fn default() -> Self {
        Self {
            max_gap_bytes: 256 * 1024,
            max_range_bytes: NonZeroUsize::new(8 * 1024 * 1024).unwrap(),
        }
    }
}

/// One half-open byte range in the archive and its consumers.
#[derive(Debug, PartialEq, Eq)]
pub struct ReadRange {
    pub range: Range<u64>,
    pub slices: Vec<ReadSlice>,
}

/// A portion of a read buffer destined for one requested member.
#[derive(Debug, PartialEq, Eq)]
pub struct ReadSlice {
    /// Position in the original request, independent of archive order.
    pub request_index: usize,
    /// Byte range relative to the start of the read buffer.
    pub range: Range<usize>,
    /// Destination offset in the member, nonzero for continuation slices.
    pub member_offset: u64,
}

impl RangePlanner {
    /// Validate all [`super::TarIndex::get_many`] results before issuing any reads.
    /// Missing and empty members require no I/O. Ranges are yielded in ascending
    /// order without overlap, even when requests repeat or span several reads.
    pub fn plan(
        self,
        archive_size: u64,
        entries: &[Option<TarEntry>],
    ) -> Result<impl Iterator<Item = ReadRange> + use<>> {
        let mut pending = BinaryHeap::new();
        for (index, entry) in entries.iter().enumerate() {
            let Some(entry) = entry else { continue };
            let range = entry.data_range(archive_size)?;
            if !range.is_empty() {
                pending.push(Reverse((range.start, range.end, index, range.start)));
            }
        }

        // Requeue only the unread tail of a split member. This bounds the queue
        // by the number of requests, even for very large archives.
        Ok(std::iter::from_fn(move || {
            let &Reverse((start, ..)) = pending.peek()?;
            let limit = start.saturating_add(self.max_range_bytes.get() as u64);
            let mut end = start;
            let mut slices = Vec::new();
            while let Some(&Reverse((pos, stop, index, origin))) = pending.peek() {
                if pos >= limit || pos.saturating_sub(end) > self.max_gap_bytes {
                    break;
                }
                // Avoid splitting a separate member just to fill the window.
                if pos >= end && end > start && stop > limit {
                    break;
                }
                pending.pop();
                let until = stop.min(limit);
                slices.push(ReadSlice {
                    request_index: index,
                    range: (pos - start) as usize..(until - start) as usize,
                    member_offset: pos - origin,
                });
                end = end.max(until);
                if until < stop {
                    pending.push(Reverse((until, stop, index, origin)));
                }
            }
            Some(ReadRange {
                range: start..end,
                slices,
            })
        }))
    }
}
