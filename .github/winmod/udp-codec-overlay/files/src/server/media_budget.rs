//! Whole-frame admission before framing/encryption. Accepted reliable bytes are
//! never removed from the transport; a rejected reference retires its GOP.
use hbb_common::bytes_codec::SendQueueSnapshot;
use std::{collections::HashMap, time::{Duration, Instant}};

#[cfg(test)]
mod tests {
    use super::*;
    fn queue(bytes: usize) -> SendQueueSnapshot {
        SendQueueSnapshot { pending_bytes: bytes, delivery_bytes_per_second: 1_000_000, ..Default::default() }
    }
    #[test]
    fn recovery_counts_interactive_bytes_without_file_backlog() {
        let mut snapshot = SendQueueSnapshot { pending_bytes: 1_000_000, bulk_pending_bytes: 1_000_000, ..Default::default() };
        assert_eq!(interactive_backlog(Some(snapshot), (900, 1_000_000)), (0, 0));
        snapshot.pending_bytes += 28 * 1024;
        assert_eq!(interactive_backlog(Some(snapshot), (900, 1_000_000)), (25, 28 * 1024));
        assert_eq!(interactive_backlog(None, (31, 41_000)), (31, 41_000));
    }

    #[test]
    fn complete_frame_and_keyframe_have_finite_budgets() {
        assert!(within_budget(queue(0), 20_000, Duration::ZERO, false));
        assert!(!within_budget(queue(20_000), 20_000, Duration::ZERO, false));
        assert!(!within_budget(queue(0), 160_000, Duration::ZERO, true));
        assert!(within_budget(queue(0), 100_000, Duration::ZERO, true));
        assert!(!within_budget(queue(0), 100, Duration::from_millis(26), false));
    }
    #[test]
    fn recovery_is_per_display_and_one_request_per_interval() {
        let now = Instant::now();
        let mut budget = MediaBudget::default();
        let drop = budget.admit(1, false, false, true, now);
        assert!(!drop.send && drop.request_keyframe);
        assert!(budget.admit(2, false, true, true, now).send);
        assert!(!budget.admit(1, false, true, true, now).request_keyframe);
        assert!(!budget.admit(1, false, true, true, now).send);
        assert!(budget.admit(1, true, true, true, now).send);
        assert!(budget.admit(1, false, true, true, now).send);
    }
    #[test]
    fn producer_overflow_records_an_ordered_gap_and_idle_can_recover() {
        let at = hbb_common::tokio::time::Instant::now();
        let mut queue = QueuedFrames::default();
        for _ in 0..64 { assert!(queue.fits(100)); queue.push(at, 100); }
        assert!(!queue.fits(100));
        queue.note_gap(2, at + Duration::from_millis(1));
        assert!(queue.take_gaps_before(at).is_empty());
        for _ in 0..64 { queue.pop(); }
        assert!(queue.is_empty());
        assert_eq!(queue.take_gaps_before(at + Duration::from_millis(2)), vec![2]);
        let mut budget = MediaBudget::default();
        let now = Instant::now();
        budget.retire(2);
        assert_eq!(budget.recovery_requests(now, true), vec![2]);
        assert!(budget.recovery_requests(now, true).is_empty());
        assert!(!budget.admit(2, false, true, true, now).send);
    }

    #[test]
    fn rejected_keyframe_does_not_clear_recovery_or_start_grace() {
        let now = Instant::now();
        let mut budget = MediaBudget::default();
        assert!(!budget.admit(0, true, false, false, now).send);
        assert!(!budget.admit(0, false, true, true, now).send);
        assert!(budget.admit(0, false, true, true, now).request_keyframe == false);
        assert!(budget.admit(0, false, true, true, now + Duration::from_secs(1)).request_keyframe);
    }
}

pub(super) fn interactive_backlog(queue: Option<SendQueueSnapshot>, legacy: (usize, usize)) -> (usize, usize) {
    queue.map_or(legacy, |queue| {
        let bytes = queue.pending_bytes.saturating_sub(queue.bulk_pending_bytes);
        (bytes.saturating_add(1155) / 1156, bytes)
    })
}

pub(super) fn within_budget(
    queue: SendQueueSnapshot, payload_bytes: usize, age: Duration, keyframe: bool,
) -> bool {
    let limit_ms: u128 = if keyframe { 150 } else { 25 };
    // Include encryption/frame headers, per-fragment KCP and relay/IPv6 UDP
    // overhead. Use integer ceiling so tiny frames do not get a zero-time pass.
    let fragments = payload_bytes.saturating_add(1155) / 1156;
    let wire = payload_bytes.saturating_add(36).saturating_add(fragments.saturating_mul(94));
    // QUIC bulk has independent low-priority scheduling and reserved control
    // credit. Counting its whole file backlog as video HOL would suppress video
    // throughout a file transfer. Legacy KCP sets bulk_pending_bytes to zero.
    let interactive = queue.pending_bytes.saturating_sub(queue.bulk_pending_bytes);
    let existing_fragments = interactive.saturating_add(1155) / 1156;
    let pending = interactive.saturating_add(existing_fragments.saturating_mul(94))
        .saturating_add(wire) as u128;
    let rate = queue.delivery_bytes_per_second.max(16_000) as u128;
    let drain_ms = pending.saturating_mul(1000).saturating_add(rate - 1) / rate;
    age.as_millis().max(queue.oldest_ms as u128).saturating_add(drain_ms) <= limit_ms
}

#[derive(Default)]
struct Recovery {
    awaiting: bool,
    requested_at: Option<Instant>,
}
#[derive(Default)]
pub(super) struct MediaBudget { displays: HashMap<u32, Recovery> }
pub(super) struct Admission { pub send: bool, pub request_keyframe: bool }
impl MediaBudget {
    pub fn retire(&mut self, display: u32) {
        self.displays.entry(display).or_default().awaiting = true;
    }

    pub fn recovery_requests(&mut self, now: Instant, drained: bool) -> Vec<u32> {
        if !drained { return Vec::new(); }
        let mut requests = Vec::new();
        for (&display, state) in self.displays.iter_mut() {
            if state.awaiting && state.requested_at.map_or(true, |at| now.duration_since(at) >= Duration::from_secs(1)) {
                state.requested_at = Some(now);
                requests.push(display);
            }
        }
        requests
    }

    pub fn admit(
        &mut self, display: u32, keyframe: bool, fits: bool, drained: bool, now: Instant,
    ) -> Admission {
        let state = self.displays.entry(display).or_default();
        if fits && keyframe {
            state.awaiting = false;
            state.requested_at = None;
            return Admission { send: true, request_keyframe: false };
        }
        if fits && !state.awaiting {
            return Admission { send: true, request_keyframe: false };
        }
        state.awaiting = true;
        let request = drained && state.requested_at.map_or(true, |at| now.duration_since(at) >= Duration::from_secs(1));
        if request { state.requested_at = Some(now); }
        Admission { send: false, request_keyframe: request }
    }
}

/// Frames waiting in the application subscriber channel, before admission.
#[derive(Default)]
pub(super) struct QueuedFrames {
    frames: std::collections::VecDeque<(hbb_common::tokio::time::Instant, usize)>,
    bytes: usize,
    gaps: HashMap<u32, hbb_common::tokio::time::Instant>,
}
impl QueuedFrames {
    pub fn fits(&self, bytes: usize) -> bool {
        self.frames.len() < 64 && self.bytes.saturating_add(bytes) <= 8 * 1024 * 1024
    }
    pub fn note_gap(&mut self, display: u32, at: hbb_common::tokio::time::Instant) {
        self.gaps.entry(display).or_insert(at);
    }
    pub fn take_gaps_before(&mut self, before: hbb_common::tokio::time::Instant) -> Vec<u32> {
        let mut displays = Vec::new();
        self.gaps.retain(|&display, at| {
            if *at <= before { displays.push(display); false } else { true }
        });
        displays
    }
    pub fn is_empty(&self) -> bool { self.frames.is_empty() }

    pub fn push(&mut self, at: hbb_common::tokio::time::Instant, bytes: usize) {
        self.frames.push_back((at, bytes));
        self.bytes = self.bytes.saturating_add(bytes);
    }
    pub fn pop(&mut self) {
        if let Some((_, bytes)) = self.frames.pop_front() { self.bytes = self.bytes.saturating_sub(bytes); }
    }
    pub fn snapshot(&self) -> (usize, u64) {
        (self.bytes, self.frames.front().map_or(0, |(at, _)| at.elapsed().as_millis().min(u64::MAX as u128) as u64))
    }
}
