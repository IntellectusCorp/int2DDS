//! Reception status of a writer's changes, stored per range of consecutive sequence numbers.
//! The ranges are divided over pages, and an insert or a removal moves the ranges of one page.

use std::{
    cmp::{max, min},
    time::Instant,
};

use super::{ChangeFromWriterStatusKind, FragmentInfo, NotAvailable};
use crate::rtps::common::sequence::SequenceNumber;

/// Maximum number of `ChangeRange`s in one `ChangeRangePage`.
const MAX_RANGES_PER_PAGE: usize = 16;

/// The changes `first_sn..=last_sn`, which all have the same status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ChangeRange {
    pub(crate) first_sn: SequenceNumber,
    pub(crate) last_sn: SequenceNumber,
    pub(crate) status: ChangeFromWriterStatusKind,
    /// Received fragments of a change sent as DATA_FRAG, `None` for any other change.
    /// When it is `Some`, `first_sn` equals `last_sn`.
    pub(crate) fragment_info: Option<FragmentInfo>,
    /// When an ACKNACK last requested these changes, `None` if none did.
    pub(crate) last_acknack: Option<Instant>,
}

impl ChangeRange {
    pub(crate) fn new(
        first_sn: SequenceNumber,
        last_sn: SequenceNumber,
        status: ChangeFromWriterStatusKind,
    ) -> Self {
        Self { first_sn, last_sn, status, fragment_info: None, last_acknack: None }
    }

    pub(crate) fn with_fragment_info(
        seq_num: SequenceNumber,
        status: ChangeFromWriterStatusKind,
        fragment_info: FragmentInfo,
    ) -> Self {
        Self {
            first_sn: seq_num,
            last_sn: seq_num,
            status,
            fragment_info: Some(fragment_info),
            last_acknack: None,
        }
    }

    /// Whether the changes are received with all their fragments, irrelevant, or removed by the
    /// writer.
    pub(crate) fn is_settled(&self) -> bool {
        match self.status {
            ChangeFromWriterStatusKind::Received => {
                self.fragment_info.as_ref().map(|info| info.is_complete).unwrap_or(true)
            }
            ChangeFromWriterStatusKind::Irrelevant
            | ChangeFromWriterStatusKind::NotAvailable(NotAvailable::Removed) => true,
            _ => false,
        }
    }

    pub(crate) fn has_incomplete_fragments(&self) -> bool {
        self.fragment_info.as_ref().is_some_and(|info| !info.is_complete)
    }

    /// Number of sequence numbers in both this range and `first_sn..=last_sn`.
    pub(crate) fn count_between(&self, first_sn: SequenceNumber, last_sn: SequenceNumber) -> i64 {
        let first = max(self.first_sn, first_sn).to_i64();
        let last = min(self.last_sn, last_sn).to_i64();

        last.saturating_sub(first).saturating_add(1).max(0)
    }

    /// Whether the two ranges are stored as one range when they are consecutive.
    fn can_merge_with(&self, other: &Self) -> bool {
        self.status == other.status
            && self.last_acknack == other.last_acknack
            && self.fragment_info.is_none()
            && other.fragment_info.is_none()
    }
}

/// Consecutive sequence numbers that no range holds, or that one `Missing` range holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MissingSpan {
    pub(crate) first_sn: SequenceNumber,
    pub(crate) last_sn: SequenceNumber,
    /// Whether the range that holds the span has a `fragment_info`.
    pub(crate) has_fragment_info: bool,
    /// `last_acknack` of the range that holds the span, `None` if no range holds it.
    pub(crate) last_acknack: Option<Instant>,
}

impl MissingSpan {
    /// Creates a span that no range holds.
    fn new_unrecorded(first_sn: SequenceNumber, last_sn: SequenceNumber) -> Self {
        Self { first_sn, last_sn, has_fragment_info: false, last_acknack: None }
    }

    /// Whether the changes have no fragment and no ACKNACK requested them within `interval`.
    pub(crate) fn is_due_for_acknack(&self, now: Instant, interval: std::time::Duration) -> bool {
        !self.has_fragment_info
            && self.last_acknack.is_none_or(|at| now.duration_since(at) >= interval)
    }
}

/// 1 to `MAX_RANGES_PER_PAGE` ranges of a `ChangeRangeList`.
#[derive(Debug, Clone)]
struct ChangeRangePage {
    /// `first_sn` of the first range in `ranges`. `ChangeRangeList::find` selects a page by it.
    first_sn: SequenceNumber,
    /// In ascending order of sequence number.
    ranges: Vec<ChangeRange>,
}

impl ChangeRangePage {
    /// Creates a page that holds `range` and has capacity for that one range.
    fn new(range: ChangeRange) -> Self {
        Self { first_sn: range.first_sn, ranges: vec![range] }
    }

    /// Creates a page that holds `range` and has capacity for `MAX_RANGES_PER_PAGE` ranges.
    fn with_full_capacity(range: ChangeRange) -> Self {
        let first_sn = range.first_sn;
        let mut ranges = Vec::with_capacity(MAX_RANGES_PER_PAGE);
        ranges.push(range);

        Self { first_sn, ranges }
    }
}

/// Index into `ChangeRangeList::pages`, and index into `ChangeRangePage::ranges` of that page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RangePosition {
    page: usize,
    index: usize,
}

/// Non-overlapping `ChangeRange`s in ascending order of sequence number. Consecutive ranges with
/// the same status and `last_acknack` and no `fragment_info` are stored as one range.
#[derive(Debug, Clone, Default)]
pub(crate) struct ChangeRangeList {
    /// In ascending order of sequence number. Every page holds at least one range.
    pages: Vec<ChangeRangePage>,
}

impl ChangeRangeList {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn first(&self) -> Option<&ChangeRange> {
        self.pages.first().and_then(|page| page.ranges.first())
    }

    pub(crate) fn last(&self) -> Option<&ChangeRange> {
        self.pages.last().and_then(|page| page.ranges.last())
    }

    /// Returns the range that contains `seq_num`.
    pub(crate) fn get(&self, seq_num: SequenceNumber) -> Option<&ChangeRange> {
        self.find(seq_num).ok().and_then(|position| self.get_range_at(position))
    }

    pub(crate) fn fragment_info_mut(
        &mut self,
        seq_num: SequenceNumber,
    ) -> Option<&mut FragmentInfo> {
        let position = self.find(seq_num).ok()?;

        self.get_range_at_mut(position)?.fragment_info.as_mut()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &ChangeRange> {
        self.pages.iter().flat_map(|page| page.ranges.iter())
    }

    pub(crate) fn iter_mut(&mut self) -> impl Iterator<Item = &mut ChangeRange> {
        self.pages.iter_mut().flat_map(|page| page.ranges.iter_mut())
    }

    /// Iterates over the ranges whose `last_sn` is `seq_num` or higher.
    pub(crate) fn iter_from(&self, seq_num: SequenceNumber) -> impl Iterator<Item = &ChangeRange> {
        let start = self.find_position_or_insertion_point(seq_num);

        ChangeRangeIter { pages: &self.pages, next_position: start }
    }

    /// Iterates over the parts of `first_sn..=last_sn` that no range holds or that a `Missing`
    /// range holds, in ascending order.
    pub(crate) fn iter_missing_spans(
        &self,
        first_sn: SequenceNumber,
        last_sn: SequenceNumber,
    ) -> impl Iterator<Item = MissingSpan> + '_ {
        let mut ranges = self.iter_from(first_sn).peekable();
        // The first sequence number not examined yet, `None` after `last_sn`.
        let mut next_sn = (first_sn <= last_sn).then_some(first_sn);

        std::iter::from_fn(move || loop {
            let span_first_sn = next_sn?;

            // No range holds `span_first_sn..=last_sn`.
            let Some(&range) = ranges.peek().filter(|range| range.first_sn <= last_sn) else {
                next_sn = None;
                return Some(MissingSpan::new_unrecorded(span_first_sn, last_sn));
            };

            // No range holds the numbers below `range`.
            if range.first_sn > span_first_sn {
                next_sn = Some(range.first_sn);
                return Some(MissingSpan::new_unrecorded(span_first_sn, range.first_sn.previous()));
            }

            ranges.next();
            let span_last_sn = min(range.last_sn, last_sn);
            next_sn = (span_last_sn < last_sn).then(|| span_last_sn.next());

            if range.status == ChangeFromWriterStatusKind::Missing {
                return Some(MissingSpan {
                    first_sn: span_first_sn,
                    last_sn: span_last_sn,
                    has_fragment_info: range.fragment_info.is_some(),
                    last_acknack: range.last_acknack,
                });
            }
        })
    }

    /// Sets the status of `seq_num` to `Received`. Returns `false` and changes nothing if it is
    /// `Irrelevant`. Stores `fragment_info` only if `seq_num` had no stored status.
    pub(crate) fn mark_received(
        &mut self,
        seq_num: SequenceNumber,
        fragment_info: Option<FragmentInfo>,
    ) -> bool {
        let received = ChangeFromWriterStatusKind::Received;

        match self.find(seq_num) {
            // No range contains `seq_num`.
            Err(position) => {
                let range = ChangeRange {
                    first_sn: seq_num,
                    last_sn: seq_num,
                    status: received,
                    fragment_info,
                    last_acknack: None,
                };
                self.insert_and_merge(position, range);
            }
            // `range` contains `seq_num`.
            Ok(position) => {
                let Some(range) = self.get_range_at_mut(position) else {
                    return true;
                };

                if range.status == ChangeFromWriterStatusKind::Irrelevant {
                    return false;
                }

                if range.fragment_info.is_some() {
                    // A range with `fragment_info` holds only `seq_num`.
                    range.status = received;
                } else if range.status != received {
                    // Divides the range of another status around `seq_num`.
                    self.replace_range(ChangeRange::new(seq_num, seq_num, received));
                }
            }
        }

        true
    }

    /// Removes the stored status of every sequence number in `range`, then stores `range`.
    pub(crate) fn replace_range(&mut self, range: ChangeRange) {
        match self.find(range.first_sn) {
            // No stored range overlaps `range`.
            Err(position)
                if self
                    .get_range_at(self.get_position_of_next_range(position))
                    .is_none_or(|next| next.first_sn > range.last_sn) =>
            {
                self.insert_and_merge(position, range);
                return;
            }
            // A stored range already holds this status for all of `range`.
            Ok(position)
                if self.get_range_at(position).is_some_and(|stored| {
                    stored.last_sn >= range.last_sn && stored.can_merge_with(&range)
                }) =>
            {
                return;
            }
            // A stored range holds exactly the numbers of `range`, and `range` merges with
            // neither neighbour.
            Ok(position) if self.can_overwrite_range_at(position, &range) => {
                if let Some(stored) = self.get_range_at_mut(position) {
                    *stored = range;
                }
                return;
            }
            _ => {}
        }

        // `range` overlaps stored ranges of another status or with `fragment_info`.
        self.remove_range(range.first_sn, range.last_sn);

        let position = self.find_position_or_insertion_point(range.first_sn);
        self.insert_and_merge(position, range);
    }

    /// Removes `first_sn..=last_sn`. A range that is only partly inside is shortened or split.
    pub(crate) fn remove_range(&mut self, first_sn: SequenceNumber, last_sn: SequenceNumber) {
        if first_sn > last_sn {
            return;
        }

        // Each pass handles the first stored range whose `last_sn` is `first_sn` or higher.
        loop {
            let insertion_point = self.find_position_or_insertion_point(first_sn);
            let position = self.get_position_of_next_range(insertion_point);
            let Some(range) = self.get_range_at_mut(position) else {
                return;
            };
            if range.first_sn > last_sn {
                return;
            }

            let starts_before = range.first_sn < first_sn;
            let ends_after = range.last_sn > last_sn;
            match (starts_before, ends_after) {
                // Keeps the part below `first_sn` and inserts the part above `last_sn`.
                (true, true) => {
                    let after = ChangeRange {
                        last_acknack: range.last_acknack,
                        ..ChangeRange::new(last_sn.next(), range.last_sn, range.status)
                    };
                    range.last_sn = first_sn.previous();

                    let position = self.find_position_or_insertion_point(after.first_sn);
                    self.insert(position, after);
                    return;
                }
                // Keeps the part below `first_sn`. The next pass handles the range after it.
                (true, false) => range.last_sn = first_sn.previous(),
                // Keeps the part above `last_sn`.
                (false, true) => {
                    self.set_first_sn_at(position, last_sn.next());
                    return;
                }
                // Removes the range, and the ranges after it in its page that also end at
                // `last_sn` or lower.
                (false, false) => self.remove_ranges_ending_at_or_below(position, last_sn),
            }
        }
    }

    /// Removes every sequence number below `seq_num`.
    pub(crate) fn remove_below(&mut self, seq_num: SequenceNumber) {
        let Some(first_sn) = self.first().map(|range| range.first_sn) else {
            return;
        };

        if first_sn < seq_num {
            self.remove_range(first_sn, seq_num.previous());
        }
    }

    /// Returns `Ok` with the position of the range that contains `seq_num`, otherwise `Err` with
    /// its insertion point. The insertion point can be one past the last range of a page.
    fn find(&self, seq_num: SequenceNumber) -> Result<RangePosition, RangePosition> {
        let Some(last_page) = self.pages.len().checked_sub(1) else {
            return Err(RangePosition { page: 0, index: 0 });
        };

        // Compares `seq_num` with the last range of the list before the binary searches.
        if let Some(ranges) = self.pages.get(last_page).map(|page| &page.ranges) {
            if let Some(last_range) = ranges.last() {
                if seq_num > last_range.last_sn {
                    return Err(RangePosition { page: last_page, index: ranges.len() });
                }
                if seq_num >= last_range.first_sn {
                    return Ok(RangePosition {
                        page: last_page,
                        index: ranges.len().saturating_sub(1),
                    });
                }
            }
        }

        // The last page whose `first_sn` is `seq_num` or lower, or page 0 if there is none.
        let is_in_first_page = self.pages.get(1).is_none_or(|second| seq_num < second.first_sn);
        let searched_sn = seq_num.to_i64();
        let page = if is_in_first_page {
            0
        } else {
            self.pages
                .partition_point(|page| page.first_sn.to_i64() <= searched_sn)
                .saturating_sub(1)
        };

        // In that page, the first range whose `last_sn` is `seq_num` or higher.
        let index = self
            .pages
            .get(page)
            .map(|page| page.ranges.partition_point(|range| range.last_sn.to_i64() < searched_sn))
            .unwrap_or_default();
        let position = RangePosition { page, index };

        match self.get_range_at(position) {
            Some(range) if range.first_sn <= seq_num => Ok(position),
            _ => Err(position),
        }
    }

    /// Returns the position from `find`, whether it is `Ok` or `Err`.
    fn find_position_or_insertion_point(&self, seq_num: SequenceNumber) -> RangePosition {
        self.find(seq_num).unwrap_or_else(|position| position)
    }

    fn get_range_at(&self, position: RangePosition) -> Option<&ChangeRange> {
        self.pages.get(position.page)?.ranges.get(position.index)
    }

    fn get_range_at_mut(&mut self, position: RangePosition) -> Option<&mut ChangeRange> {
        self.pages.get_mut(position.page)?.ranges.get_mut(position.index)
    }

    /// Returns the position of the range stored before `position`. It is the last range of the
    /// previous page if `position.index` is 0.
    fn get_position_before(&self, position: RangePosition) -> Option<RangePosition> {
        if let Some(index) = position.index.checked_sub(1) {
            return Some(RangePosition { page: position.page, index });
        }

        let page = position.page.checked_sub(1)?;
        let index = self.pages.get(page)?.ranges.len().checked_sub(1)?;

        Some(RangePosition { page, index })
    }

    /// Returns the position of the first range at or after the insertion point `position`:
    /// `position` if a range is stored there, otherwise the first position of the next page.
    fn get_position_of_next_range(&self, position: RangePosition) -> RangePosition {
        if self.get_range_at(position).is_some() {
            return position;
        }

        RangePosition { page: position.page.saturating_add(1), index: 0 }
    }

    /// Whether the range at `position` holds exactly the numbers of `range`, and `range` merges
    /// with neither the range before it nor the range after it.
    fn can_overwrite_range_at(&self, position: RangePosition, range: &ChangeRange) -> bool {
        let holds_same_numbers = self.get_range_at(position).is_some_and(|stored| {
            stored.first_sn == range.first_sn && stored.last_sn == range.last_sn
        });

        if !holds_same_numbers {
            return false;
        }

        let merges_with_previous = self
            .get_position_before(position)
            .and_then(|previous| self.get_range_at(previous))
            .is_some_and(|previous| {
                previous.last_sn == range.first_sn.previous() && previous.can_merge_with(range)
            });
        let after = RangePosition { page: position.page, index: position.index.saturating_add(1) };
        let merges_with_next =
            self.get_range_at(self.get_position_of_next_range(after)).is_some_and(|next| {
                next.first_sn.previous() == range.last_sn && next.can_merge_with(range)
            });

        !merges_with_previous && !merges_with_next
    }

    /// Inserts `range` at `position`. If the range before or after it is consecutive and
    /// `can_merge_with` allows it, extends that range instead.
    fn insert_and_merge(&mut self, position: RangePosition, range: ChangeRange) {
        let previous = self.get_position_before(position).filter(|previous| {
            self.get_range_at(*previous).is_some_and(|previous| {
                previous.last_sn == range.first_sn.previous() && previous.can_merge_with(&range)
            })
        });
        let next = self.get_position_of_next_range(position);
        let next_last_sn = self
            .get_range_at(next)
            .filter(|next| next.first_sn.previous() == range.last_sn && next.can_merge_with(&range))
            .map(|next| next.last_sn);

        match (previous, next_last_sn) {
            // Both merge: the previous range is extended to the end of the next range.
            (Some(previous), Some(next_last_sn)) => {
                self.remove(next);
                if let Some(previous) = self.get_range_at_mut(previous) {
                    previous.last_sn = next_last_sn;
                }
            }
            // The previous range is extended to the end of `range`.
            (Some(previous), None) => {
                if let Some(previous) = self.get_range_at_mut(previous) {
                    previous.last_sn = range.last_sn;
                }
            }
            // The next range is extended to the start of `range`.
            (None, Some(_)) => self.set_first_sn_at(next, range.first_sn),
            (None, None) => self.insert(position, range),
        }
    }

    /// Stores `range` at `position` without merging. Splits the page in half if it is full and
    /// `position` is not after its last range.
    fn insert(&mut self, position: RangePosition, range: ChangeRange) {
        // The list has no page at `position.page`.
        let Some(page) = self.pages.get_mut(position.page) else {
            self.pages.push(ChangeRangePage::new(range));
            return;
        };
        let range_count = page.ranges.len();
        let index = min(position.index, range_count);

        if range_count < MAX_RANGES_PER_PAGE {
            if index == 0 {
                page.first_sn = range.first_sn;
            }
            page.ranges.insert(index, range);
            return;
        }

        // A range after the last range of a full page goes into a new page.
        if index == range_count {
            let new_page = ChangeRangePage::with_full_capacity(range);
            self.pages.insert(position.page.saturating_add(1), new_page);
            return;
        }

        // A full page is split in half before the range is inserted.
        let lower_count = range_count / 2;
        let mut upper_ranges = Vec::with_capacity(MAX_RANGES_PER_PAGE);
        upper_ranges.extend(page.ranges.drain(lower_count..));

        // Inserts `range` into the lower half if `index` is inside it or at its end, otherwise
        // into the upper half.
        if index <= lower_count {
            if index == 0 {
                page.first_sn = range.first_sn;
            }
            page.ranges.insert(index, range);
        } else {
            upper_ranges.insert(index.saturating_sub(lower_count), range);
        }

        let upper_first_sn = upper_ranges.first().map(|range| range.first_sn);
        if let Some(first_sn) = upper_first_sn {
            let upper_page = ChangeRangePage { first_sn, ranges: upper_ranges };
            self.pages.insert(position.page.saturating_add(1), upper_page);
        }
    }

    /// Sets `first_sn` of the range at `position`, and `ChangeRangePage::first_sn` if it is the
    /// first range of its page.
    fn set_first_sn_at(&mut self, position: RangePosition, first_sn: SequenceNumber) {
        let Some(page) = self.pages.get_mut(position.page) else {
            return;
        };
        let Some(range) = page.ranges.get_mut(position.index) else {
            return;
        };

        range.first_sn = first_sn;
        if position.index == 0 {
            page.first_sn = first_sn;
        }
    }

    /// Removes the range at `position`, and its page if that was the page's only range.
    fn remove(&mut self, position: RangePosition) {
        let Some(page) = self.pages.get_mut(position.page) else {
            return;
        };

        if position.index < page.ranges.len() {
            page.ranges.remove(position.index);
        }
        self.update_first_sn_or_remove_page(position.page);
    }

    /// Removes the ranges of one page, from `position` on, whose `last_sn` is `last_sn` or lower.
    fn remove_ranges_ending_at_or_below(
        &mut self,
        position: RangePosition,
        last_sn: SequenceNumber,
    ) {
        let Some(page) = self.pages.get_mut(position.page) else {
            return;
        };
        let Some(ranges_from_position) = page.ranges.get(position.index..) else {
            return;
        };
        let removed_count = ranges_from_position.partition_point(|range| range.last_sn <= last_sn);

        page.ranges.drain(position.index..position.index.saturating_add(removed_count));
        self.update_first_sn_or_remove_page(position.page);
    }

    /// Sets `ChangeRangePage::first_sn` from the first range of the page. Removes the page if it
    /// has no range.
    fn update_first_sn_or_remove_page(&mut self, page_index: usize) {
        let Some(page) = self.pages.get_mut(page_index) else {
            return;
        };

        match page.ranges.first().map(|range| range.first_sn) {
            Some(first_sn) => page.first_sn = first_sn,
            None => {
                self.pages.remove(page_index);
            }
        }
    }
}

/// Iterates over the ranges of `pages` from `next_position` on.
struct ChangeRangeIter<'a> {
    pages: &'a [ChangeRangePage],
    next_position: RangePosition,
}

impl<'a> Iterator for ChangeRangeIter<'a> {
    type Item = &'a ChangeRange;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let page = self.pages.get(self.next_position.page)?;

            if let Some(range) = page.ranges.get(self.next_position.index) {
                self.next_position.index = self.next_position.index.saturating_add(1);

                return Some(range);
            }

            // The page has no range at `index`. Continue at the first range of the next page.
            self.next_position =
                RangePosition { page: self.next_position.page.saturating_add(1), index: 0 };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Status of each sequence number and whether a `fragment_info` is stored for it.
    type Record = Vec<Option<(ChangeFromWriterStatusKind, bool)>>;

    fn sn(value: i64) -> SequenceNumber {
        SequenceNumber::from_i64(value)
    }

    fn stored_ranges(list: &ChangeRangeList) -> Vec<(i64, i64)> {
        list.iter().map(|range| (range.first_sn.to_i64(), range.last_sn.to_i64())).collect()
    }

    /// Asserts that `list` holds what `record` holds for each sequence number, and that the
    /// ranges and pages of `list` are ordered, merged and within `MAX_RANGES_PER_PAGE`.
    fn assert_list_matches_record(list: &ChangeRangeList, record: &Record) {
        for (value, expected) in record.iter().enumerate() {
            let stored = list
                .get(sn(value as i64))
                .map(|range| (range.status, range.fragment_info.is_some()));
            assert_eq!(stored, *expected, "sequence number {value}");
        }

        // Neighbouring ranges are ascending, do not overlap, and are merged when they can be.
        let ranges: Vec<&ChangeRange> = list.iter().collect();
        for pair in ranges.windows(2) {
            assert!(pair[0].last_sn < pair[1].first_sn, "{:?} overlaps {:?}", pair[0], pair[1]);

            let is_consecutive = pair[0].last_sn.next() == pair[1].first_sn;
            assert!(
                !(is_consecutive && pair[0].can_merge_with(pair[1])),
                "{:?} and {:?} are not merged",
                pair[0],
                pair[1]
            );
        }
        assert_eq!(list.first(), ranges.first().copied());
        assert_eq!(list.last(), ranges.last().copied());

        for page in &list.pages {
            assert!(page.ranges.len() <= MAX_RANGES_PER_PAGE, "{} ranges", page.ranges.len());
            assert_eq!(Some(page.first_sn), page.ranges.first().map(|range| range.first_sn));
        }

        // `iter_from` starts at the first range whose `last_sn` is `value` or higher.
        for value in (0..record.len() as i64).step_by(37) {
            let expected = ranges.iter().find(|range| range.last_sn >= sn(value)).copied();
            assert_eq!(list.iter_from(sn(value)).next(), expected, "iter_from {value}");
        }
    }

    #[test]
    fn single_numbers_that_fill_every_hole_leave_one_range() {
        let mut list = ChangeRangeList::new();
        let last = MAX_RANGES_PER_PAGE as i64 * 6;
        for value in (0..=last).step_by(2) {
            assert!(list.mark_received(sn(value), None));
        }
        assert_eq!(list.iter().count(), (last / 2 + 1) as usize);

        for index in (0..last / 2).rev() {
            assert!(list.mark_received(sn(index * 2 + 1), None));
        }

        assert_eq!(stored_ranges(&list), vec![(0, last)]);
    }

    #[test]
    fn single_numbers_received_in_ascending_order_between_two_ranges_are_merged() {
        let mut list = ChangeRangeList::new();
        let last = MAX_RANGES_PER_PAGE as i64 * 4;
        list.replace_range(ChangeRange::new(sn(0), sn(0), ChangeFromWriterStatusKind::Received));
        list.replace_range(ChangeRange::new(
            sn(last),
            sn(last),
            ChangeFromWriterStatusKind::Received,
        ));

        for value in (2..last).step_by(2) {
            assert!(list.mark_received(sn(value), None));
        }
        assert_eq!(list.iter().count(), (last / 2 + 1) as usize);

        for value in (1..last).step_by(2) {
            assert!(list.mark_received(sn(value), None));
        }

        assert_eq!(stored_ranges(&list), vec![(0, last)]);
    }

    #[test]
    fn removing_below_a_number_shortens_the_range_that_contains_it() {
        let mut list = ChangeRangeList::new();
        let range_count = MAX_RANGES_PER_PAGE as i64 * 4;
        for index in 0..range_count {
            list.replace_range(ChangeRange::new(
                sn(index * 3),
                sn(index * 3 + 1),
                ChangeFromWriterStatusKind::Irrelevant,
            ));
        }
        let removed_count = MAX_RANGES_PER_PAGE as i64 * 2 + 5;

        list.remove_below(sn(removed_count * 3 + 1));

        let kept = stored_ranges(&list);
        assert_eq!(kept.len() as i64, range_count - removed_count);
        assert_eq!(kept.first(), Some(&(removed_count * 3 + 1, removed_count * 3 + 1)));
        assert!(list.get(sn(removed_count * 3)).is_none());
    }

    #[test]
    fn a_range_that_covers_many_stored_ranges_replaces_them() {
        let mut list = ChangeRangeList::new();
        let last = MAX_RANGES_PER_PAGE as i64 * 6;
        for value in (0..=last).step_by(2) {
            assert!(list.mark_received(sn(value), None));
        }

        list.replace_range(ChangeRange::new(
            sn(3),
            sn(last - 3),
            ChangeFromWriterStatusKind::Irrelevant,
        ));

        assert_eq!(
            stored_ranges(&list),
            vec![(0, 0), (2, 2), (3, last - 3), (last - 2, last - 2), (last, last)]
        );
        assert_eq!(
            list.get(sn(last / 2)).map(|range| range.status),
            Some(ChangeFromWriterStatusKind::Irrelevant)
        );
    }

    fn missing_range(first: i64, last: i64, last_acknack: Option<Instant>) -> ChangeRange {
        ChangeRange {
            last_acknack,
            ..ChangeRange::new(sn(first), sn(last), ChangeFromWriterStatusKind::Missing)
        }
    }

    #[test]
    fn missing_ranges_are_merged_only_if_last_acknack_is_the_same() {
        let mut list = ChangeRangeList::new();
        let requested_at = Some(Instant::now());

        list.replace_range(missing_range(1, 3, requested_at));
        list.replace_range(missing_range(4, 6, None));
        assert_eq!(stored_ranges(&list), vec![(1, 3), (4, 6)]);

        list.replace_range(missing_range(4, 6, requested_at));
        assert_eq!(stored_ranges(&list), vec![(1, 6)]);
    }

    #[test]
    fn a_number_received_inside_a_missing_range_keeps_last_acknack_on_both_sides() {
        let mut list = ChangeRangeList::new();
        let requested_at = Some(Instant::now());
        list.replace_range(missing_range(1, 5, requested_at));

        assert!(list.mark_received(sn(3), None));

        assert_eq!(stored_ranges(&list), vec![(1, 2), (3, 3), (4, 5)]);
        assert_eq!(list.get(sn(1)).map(|range| range.last_acknack), Some(requested_at));
        assert_eq!(list.get(sn(3)).map(|range| range.last_acknack), Some(None));
        assert_eq!(list.get(sn(5)).map(|range| range.last_acknack), Some(requested_at));
    }

    #[test]
    fn a_range_replaced_by_one_with_the_same_numbers_leaves_the_other_ranges() {
        let mut list = ChangeRangeList::new();
        let requested_at = Some(Instant::now());
        list.replace_range(ChangeRange::new(sn(1), sn(2), ChangeFromWriterStatusKind::Received));
        list.replace_range(missing_range(3, 4, None));
        list.replace_range(ChangeRange::new(sn(5), sn(6), ChangeFromWriterStatusKind::Irrelevant));

        list.replace_range(missing_range(3, 4, requested_at));

        assert_eq!(stored_ranges(&list), vec![(1, 2), (3, 4), (5, 6)]);
        assert_eq!(list.get(sn(3)).map(|range| range.last_acknack), Some(requested_at));
        assert_eq!(
            list.get(sn(2)).map(|range| range.status),
            Some(ChangeFromWriterStatusKind::Received)
        );
        assert_eq!(
            list.get(sn(5)).map(|range| range.status),
            Some(ChangeFromWriterStatusKind::Irrelevant)
        );
    }

    #[test]
    fn a_range_replaced_by_one_with_the_same_numbers_is_merged_with_the_next_range() {
        let mut list = ChangeRangeList::new();
        let requested_at = Some(Instant::now());
        list.replace_range(missing_range(1, 3, None));
        list.replace_range(missing_range(4, 6, requested_at));

        list.replace_range(missing_range(1, 3, requested_at));

        assert_eq!(stored_ranges(&list), vec![(1, 6)]);
        assert_eq!(list.get(sn(1)).map(|range| range.last_acknack), Some(requested_at));
    }

    #[test]
    fn missing_spans_are_the_unrecorded_numbers_and_the_missing_ranges() {
        let mut list = ChangeRangeList::new();
        let requested_at = Some(Instant::now());
        list.replace_range(ChangeRange::new(sn(3), sn(4), ChangeFromWriterStatusKind::Received));
        list.replace_range(missing_range(5, 6, requested_at));
        list.replace_range(ChangeRange::new(sn(9), sn(20), ChangeFromWriterStatusKind::Irrelevant));

        let spans: Vec<(i64, i64, Option<Instant>)> = list
            .iter_missing_spans(sn(1), sn(12))
            .map(|span| (span.first_sn.to_i64(), span.last_sn.to_i64(), span.last_acknack))
            .collect();

        assert_eq!(spans, vec![(1, 2, None), (5, 6, requested_at), (7, 8, None)]);
        assert_eq!(list.iter_missing_spans(sn(21), sn(22)).count(), 1);
        assert_eq!(list.iter_missing_spans(sn(4), sn(3)).count(), 0);
    }

    #[test]
    fn operations_agree_with_a_record_kept_per_sequence_number() {
        const NUMBER_COUNT: i64 = 1_000;
        let mut list = ChangeRangeList::new();
        let mut record: Record = vec![None; NUMBER_COUNT as usize];

        // Returns the same pseudo-random numbers below `bound` on every run.
        let mut random_state: u64 = 1;
        let mut next_random = move |bound: i64| {
            random_state = random_state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);

            ((random_state >> 33) as i64) % bound
        };
        let mut highest_range_count = 0;

        // Applies one operation to `list` and to `record`, then compares the two.
        for _ in 0..6_000 {
            let first = next_random(NUMBER_COUNT);
            let last = min(first + next_random(6), NUMBER_COUNT - 1);
            let covered = first as usize..=last as usize;

            match next_random(12) {
                0..=6 => {
                    let has_fragment_info = next_random(4) == 0;
                    let fragment_info = has_fragment_info.then(|| FragmentInfo::new(2));
                    let is_marked = list.mark_received(sn(first), fragment_info);

                    let entry = &mut record[first as usize];
                    match *entry {
                        Some((ChangeFromWriterStatusKind::Irrelevant, _)) => assert!(!is_marked),
                        Some((_, had_fragment_info)) => {
                            assert!(is_marked);
                            *entry =
                                Some((ChangeFromWriterStatusKind::Received, had_fragment_info));
                        }
                        None => {
                            assert!(is_marked);
                            *entry =
                                Some((ChangeFromWriterStatusKind::Received, has_fragment_info));
                        }
                    }
                }
                7..=8 => {
                    let status = ChangeFromWriterStatusKind::Irrelevant;
                    list.replace_range(ChangeRange::new(sn(first), sn(last), status));
                    record[covered].fill(Some((status, false)));
                }
                9 => {
                    let status = ChangeFromWriterStatusKind::Missing;
                    list.replace_range(ChangeRange::new(sn(first), sn(last), status));
                    record[covered].fill(Some((status, false)));
                }
                10 => {
                    list.remove_range(sn(first), sn(last));
                    record[covered].fill(None);
                }
                _ => {
                    let removed_below = next_random(NUMBER_COUNT / 20);
                    list.remove_below(sn(removed_below));
                    record[..removed_below as usize].fill(None);
                }
            }

            assert_list_matches_record(&list, &record);
            highest_range_count = highest_range_count.max(list.iter().count());
        }

        assert!(highest_range_count > MAX_RANGES_PER_PAGE * 3, "{highest_range_count} ranges");
    }
}
