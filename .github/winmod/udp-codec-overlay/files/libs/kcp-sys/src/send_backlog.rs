//! Relay-only accounting. In-flight bytes are reported separately from bytes
//! which have not yet reached the UDP sender. No lock is held across an await.
use parking_lot::Mutex;
use std::{collections::{BTreeMap, VecDeque}, sync::Arc, task::{Context, Poll, Waker}, time::Instant};

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn delayed_wire_queue_cannot_mint_a_catchup_burst() {
        use std::time::Duration;
        let now = Instant::now();
        let mut pacer = WirePacer::new(2500, 512_000, now);
        assert_eq!(pacer.reserve(now, 0), 2500);
        pacer.assigned(2500);
        pacer.finish();
        assert_eq!(pacer.reserve(now + Duration::from_millis(20), 2500), 0);
        // Complete old TX only after refreshing against its still-held bytes.
        pacer.refresh(now + Duration::from_millis(20), 2500);
        assert_eq!(pacer.reserve(now + Duration::from_millis(20), 0), 0);
        assert_eq!(pacer.reserve(now + Duration::from_millis(21), 0), 512);
    }

    #[test]
    fn unused_flush_credit_is_refunded_for_small_control_packets() {
        let now = Instant::now();
        let mut pacer = WirePacer::new(2500, 16_000, now);
        assert_eq!(pacer.reserve(now, 0), 2500);
        pacer.assigned(94);
        pacer.finish();
        assert_eq!(pacer.reserve(now, 94), 2406);
        pacer.finish();
    }

    #[test]
    fn large_write_remainder_and_output_are_counted_once() {
        let q = SendBacklog::new(true);
        let mut lease = q.application(200_000);
        assert_eq!(q.snapshot().0, 200_000);
        lease.submitted(40_000);
        q.reconcile(40_000, 0);
        assert_eq!(q.snapshot().0, 200_000);
        let out = q.output(1_200);
        q.reconcile(38_844, 1_156);
        assert_eq!(q.snapshot().0, 200_044);
        assert_eq!(q.snapshot().2, 1_156);
        drop(out);
        assert_eq!(q.snapshot().0, 198_844);
        drop(lease);
        assert_eq!(q.snapshot().0, 38_844);
    }
    #[test]
    fn teardown_and_cloned_output_release_their_own_bytes() {
        let q = SendBacklog::new(true);
        let app = q.application(100);
        let wire = Arc::new(q.output(1_200));
        let clone = wire.clone();
        drop(wire);
        assert_eq!(q.snapshot().0, 1_300);
        drop(clone);
        drop(app);
        assert_eq!(q.snapshot().0, 0);
    }
    #[test]
    fn in_flight_never_counts_as_unsent() {
        let q = SendBacklog::new(true);
        q.reconcile(0, 1_000_000);
        assert_eq!(q.snapshot().0, 0);
        assert_eq!(q.snapshot().2, 1_000_000);
    }
}

const MAX_APP_BYTES: usize = 512 * 1024;
const WIRE_UNIT: u128 = 1_000_000_000;
struct WirePacer {
    burst: usize, rate: u32, credit: u128, last: Instant, reserved: usize,
}
impl WirePacer {
    fn new(burst: usize, rate: u32, now: Instant) -> Self {
        Self { burst, rate, credit: burst as u128 * WIRE_UNIT, last: now, reserved: 0 }
    }
    fn refresh(&mut self, now: Instant, pending: usize) {
        let capacity = self.burst.saturating_sub(pending.saturating_add(self.reserved)) as u128 * WIRE_UNIT;
        let elapsed = now.saturating_duration_since(self.last).as_nanos();
        self.credit = self.credit.saturating_add(elapsed.saturating_mul(self.rate as u128)).min(capacity);
        self.last = self.last.max(now);
    }
    fn reserve(&mut self, now: Instant, pending: usize) -> usize {
        self.refresh(now, pending);
        let bytes = (self.credit / WIRE_UNIT).min(usize::MAX as u128) as usize;
        self.credit -= bytes as u128 * WIRE_UNIT;
        self.reserved = bytes;
        bytes
    }
    fn assigned(&mut self, bytes: usize) { self.reserved = self.reserved.saturating_sub(bytes); }
    fn finish(&mut self) {
        self.credit = self.credit.saturating_add(self.reserved as u128 * WIRE_UNIT);
        self.reserved = 0;
    }
}
#[derive(Clone, Copy)]
struct Entry { bytes: usize, at: Instant }
#[derive(Default)]
struct State {
    next: u64,
    app: BTreeMap<u64, Entry>,
    unsent: VecDeque<Entry>,
    unsent_bytes: usize,
    output: BTreeMap<u64, Entry>,
    inflight: usize,
    rate: u32,
    writer: Option<Waker>,
    wire: Option<WirePacer>,
}
pub struct SendBacklog { enabled: bool, state: Mutex<State> }
impl SendBacklog {
    pub fn new(enabled: bool) -> Arc<Self> {
        Arc::new(Self { enabled, state: Mutex::new(State::default()) })
    }
    pub fn enabled(&self) -> bool { self.enabled }
    pub fn configure_output(&self, burst: usize, rate: u32) {
        if self.enabled { self.state.lock().wire = Some(WirePacer::new(burst, rate, Instant::now())); }
    }
    pub fn reserve_output(&self) -> Option<usize> {
        let mut s = self.state.lock();
        let pending = s.output.values().map(|entry| entry.bytes).sum();
        let credit = s.wire.as_mut()?.reserve(Instant::now(), pending);
        if credit == 0 { None } else { Some(credit) }
    }
    pub fn release_output_reservation(&self) {
        if let Some(wire) = self.state.lock().wire.as_mut() { wire.finish(); }
    }
    pub fn write_credit(&self, cx: &Context<'_>, wanted: usize) -> Poll<usize> {
        if !self.enabled { return Poll::Ready(wanted); }
        let mut s = self.state.lock();
        let bytes: usize = s.app.values().map(|e| e.bytes).sum();
        let available = MAX_APP_BYTES.saturating_sub(bytes);
        if available == 0 {
            s.writer = Some(cx.waker().clone());
            Poll::Pending
        } else {
            Poll::Ready(wanted.min(available).min(16 * 1024))
        }
    }
    pub fn application(self: &Arc<Self>, bytes: usize) -> ApplicationLease {
        let mut s = self.state.lock();
        let id = s.next;
        s.next = s.next.wrapping_add(1);
        if self.enabled && bytes != 0 { s.app.insert(id, Entry { bytes, at: Instant::now() }); }
        ApplicationLease { owner: self.clone(), id }
    }
    pub fn output(self: &Arc<Self>, bytes: usize) -> OutputLease {
        let mut s = self.state.lock();
        let id = s.next;
        s.next = s.next.wrapping_add(1);
        // Preserve the application origin through promotion. For a retransmit
        // this is conservative; its queued copy is still separately accounted.
        let at = s.unsent.front().map_or_else(Instant::now, |e| e.at);
        if self.enabled {
            if let Some(wire) = s.wire.as_mut() { wire.assigned(bytes); }
            s.output.insert(id, Entry { bytes, at });
        }
        OutputLease { owner: self.clone(), id }
    }
    pub fn reconcile(&self, unsent: usize, inflight: usize) {
        if !self.enabled { return; }
        let wake = {
            let mut s = self.state.lock();
            let mut removed = s.unsent_bytes.saturating_sub(unsent);
            while removed > 0 {
                let Some(mut front) = s.unsent.pop_front() else { break; };
                let n = front.bytes.min(removed);
                removed -= n;
                front.bytes -= n;
                if front.bytes > 0 { s.unsent.push_front(front); }
            }
            if unsent > s.unsent_bytes {
                let missing = unsent - s.unsent_bytes;
                s.unsent.push_back(Entry { bytes: missing, at: Instant::now() });
            }
            s.unsent_bytes = unsent;
            s.inflight = inflight;
            s.writer.take()
        };
        if let Some(wake) = wake { wake.wake(); }
    }
    pub fn set_rate(&self, rate: u32) {
        let mut s = self.state.lock();
        let pending = s.output.values().map(|entry| entry.bytes).sum();
        if let Some(wire) = s.wire.as_mut() {
            wire.refresh(Instant::now(), pending);
            wire.rate = rate;
        }
        s.rate = rate;
    }
    /// (unsent bytes, oldest age ms, in-flight payload bytes, paced bytes/sec).
    pub fn snapshot(&self) -> (usize, u64, usize, u32) {
        let s = self.state.lock();
        let mut bytes = s.unsent_bytes;
        let mut oldest = s.unsent.front().map(|e| e.at);
        for entry in s.app.values().chain(s.output.values()) {
            bytes = bytes.saturating_add(entry.bytes);
            oldest = Some(oldest.map_or(entry.at, |at| at.min(entry.at)));
        }
        (bytes, oldest.map_or(0, |at| at.elapsed().as_millis().min(u64::MAX as u128) as u64), s.inflight, s.rate)
    }
}
pub struct ApplicationLease { owner: Arc<SendBacklog>, id: u64 }
impl ApplicationLease {
    pub fn submitted(&mut self, bytes: usize) {
        if !self.owner.enabled { return; }
        let wake = {
            let mut s = self.owner.state.lock();
            if let Some(entry) = s.app.get_mut(&self.id) {
                let n = bytes.min(entry.bytes);
                let at = entry.at;
                entry.bytes -= n;
                let empty = entry.bytes == 0;
                if empty { s.app.remove(&self.id); }
                s.unsent.push_back(Entry { bytes: n, at });
                s.unsent_bytes = s.unsent_bytes.saturating_add(n);
            }
            s.writer.take()
        };
        if let Some(wake) = wake { wake.wake(); }
    }
}
impl Drop for ApplicationLease {
    fn drop(&mut self) {
        let wake = {
            let mut s = self.owner.state.lock();
            s.app.remove(&self.id);
            s.writer.take()
        };
        if let Some(wake) = wake { wake.wake(); }
    }
}
pub struct OutputLease { owner: Arc<SendBacklog>, id: u64 }
impl Drop for OutputLease {
    fn drop(&mut self) {
        let mut state = self.owner.state.lock();
        let pending = state.output.values().map(|entry| entry.bytes).sum();
        // Refill while this datagram still consumes physical output capacity.
        // Removing it first would let a delayed TX mint another whole burst.
        if let Some(wire) = state.wire.as_mut() { wire.refresh(Instant::now(), pending); }
        state.output.remove(&self.id);
    }
}
