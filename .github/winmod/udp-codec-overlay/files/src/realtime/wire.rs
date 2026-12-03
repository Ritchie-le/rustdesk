//! V2 video datagrams. QUIC authenticates each datagram; this header describes
//! dependency and bounded reassembly, never an independently trusted identity.
use hbb_common::bytes::Bytes;
use std::{collections::{BTreeMap, HashMap}, time::{Duration, Instant}};

pub(super) const HEADER: usize = 56;
pub(super) const FRAGMENT: usize = 900;
pub(super) const MAX_FRAME: usize = 2 * 1024 * 1024;
const MAX_MEMORY: usize = 8 * 1024 * 1024;
const MAX_PARTIAL: usize = 64;
const MAX_DISPLAYS: usize = 32;
const MAX_LIFETIME_MS: u16 = 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct FrameId { pub display: u32, pub epoch: u32, pub frame: u64 }
#[derive(Debug, Clone, Copy)]
pub(super) struct FrameEnvelope {
    pub id: FrameId,
    pub reference: u64,
    pub key: bool,
    pub retransmit: bool,
    pub index: u16,
    pub count: u16,
    pub total: u32,
    pub remaining_ms: u16,
    pub expires_tick_us: u64,
    pub configuration: u32,
}
impl FrameEnvelope {
    pub fn encode(self, payload: &[u8]) -> Result<Bytes, &'static str> {
        self.validate(payload.len())?;
        let mut bytes = Vec::with_capacity(HEADER + payload.len());
        bytes.extend_from_slice(b"PDV2");
        bytes.push(u8::from(self.key) | (u8::from(self.retransmit) << 1));
        bytes.push(0);
        bytes.extend_from_slice(&(HEADER as u16).to_be_bytes());
        bytes.extend_from_slice(&self.id.display.to_be_bytes());
        bytes.extend_from_slice(&self.id.epoch.to_be_bytes());
        bytes.extend_from_slice(&self.id.frame.to_be_bytes());
        bytes.extend_from_slice(&self.reference.to_be_bytes());
        bytes.extend_from_slice(&self.index.to_be_bytes());
        bytes.extend_from_slice(&self.count.to_be_bytes());
        bytes.extend_from_slice(&self.total.to_be_bytes());
        bytes.extend_from_slice(&self.remaining_ms.to_be_bytes());
        bytes.extend_from_slice(&[0, 0]);
        bytes.extend_from_slice(&self.expires_tick_us.to_be_bytes());
        bytes.extend_from_slice(&self.configuration.to_be_bytes());
        bytes.extend_from_slice(payload);
        Ok(bytes.into())
    }
    pub fn decode(bytes: &Bytes) -> Result<(Self, Bytes), &'static str> {
        if bytes.len() < HEADER || &bytes[..4] != b"PDV2" || bytes[4] & !3 != 0
            || bytes[5] != 0 || bytes[6..8] != (HEADER as u16).to_be_bytes()
            || bytes[42..44] != [0, 0] {
            return Err("invalid media header");
        }
        // Every indexed read follows the fixed-size header check above.
        let u16_at = |i| u16::from_be_bytes([bytes[i], bytes[i+1]]);
        let u32_at = |i| u32::from_be_bytes([bytes[i], bytes[i+1], bytes[i+2], bytes[i+3]]);
        let u64_at = |i| u64::from_be_bytes([bytes[i], bytes[i+1], bytes[i+2], bytes[i+3], bytes[i+4], bytes[i+5], bytes[i+6], bytes[i+7]]);
        let header = Self {
            id: FrameId { display: u32_at(8), epoch: u32_at(12), frame: u64_at(16) },
            reference: u64_at(24), key: bytes[4] & 1 != 0, retransmit: bytes[4] & 2 != 0,
            index: u16_at(32), count: u16_at(34), total: u32_at(36), remaining_ms: u16_at(40), expires_tick_us: u64_at(44), configuration: u32_at(52),
        };
        header.validate(bytes.len() - HEADER)?;
        Ok((header, bytes.slice(HEADER..)))
    }
    fn validate(self, payload: usize) -> Result<(), &'static str> {
        let total = self.total as usize;
        let count = total.saturating_add(FRAGMENT-1) / FRAGMENT;
        if total == 0 || total > MAX_FRAME || count != self.count as usize || self.index >= self.count
            || self.id.epoch == 0 || self.id.frame == 0 || self.remaining_ms == 0 || self.remaining_ms > MAX_LIFETIME_MS
            || (self.key && self.reference != 0)
            || (!self.key && (self.reference == 0 || self.reference >= self.id.frame)) {
            return Err("invalid media bounds or reference");
        }
        let expected = if self.index + 1 == self.count { total - self.index as usize * FRAGMENT } else { FRAGMENT };
        if payload != expected { return Err("invalid media fragment length"); }
        Ok(())
    }
    fn same_frame(self, other: Self) -> bool {
        self.id == other.id && self.reference == other.reference && self.key == other.key
            && self.count == other.count && self.total == other.total && self.expires_tick_us == other.expires_tick_us && self.configuration == other.configuration
    }
}

struct PartialFrame {
    header: FrameEnvelope,
    parts: Vec<Option<Bytes>>,
    received: usize,
    first: Instant,
    deadline: Instant,
    nack_sent: bool,
    reservation: usize,
}
#[derive(Default)]
struct DisplayState {
    epoch: u32,
    delivered: u64,
    retired: u64,
    retired_epoch: u32,
    awaiting_key: bool,
    idr_requested: Option<Instant>,
}
#[derive(Debug)]
pub(super) enum Recovery {
    Missing { id: FrameId, fragments: Vec<u16> },
    Keyframe { display: u32 },
}
pub(super) struct AssembledFrame { pub header: FrameEnvelope, pub data: Bytes, pub deadline: Instant }
pub(super) struct Reassembler {
    frames: BTreeMap<FrameId, PartialFrame>,
    displays: HashMap<u32, DisplayState>,
    reserved: usize,
    events: Vec<Recovery>,
    clock: Option<std::sync::Arc<std::sync::RwLock<super::clock::Clock>>>,
}
impl Reassembler {
    pub fn new() -> Self {
        Self { frames: BTreeMap::new(), displays: HashMap::new(), reserved: 0, events: Vec::new(), clock: None }
    }
    pub fn with_clock(clock:std::sync::Arc<std::sync::RwLock<super::clock::Clock>>)->Self {
        let mut result=Self::new();result.clock=Some(clock);result
    }
    fn remove(&mut self, id: FrameId) -> Option<PartialFrame> {
        let frame = self.frames.remove(&id)?;
        self.reserved = self.reserved.saturating_sub(frame.reservation);
        Some(frame)
    }
    fn request_key(&mut self, display: u32, now: Instant) {
        let Some(state) = self.displays.get_mut(&display) else { return; };
        state.awaiting_key = true;
        // One outstanding request per display. A lost request is retried at a
        // bounded interval over the reliable control stream, never per fragment.
        if state.idr_requested.map_or(true, |at| now.saturating_duration_since(at) >= Duration::from_secs(1)) {
            state.idr_requested = Some(now);
            if !self.events.iter().any(|event| matches!(event, Recovery::Keyframe { display: pending } if *pending == display)) {
                // Key requests have priority over diagnostic NACK work, but the
                // recovery mailbox stays bounded even if its consumer stalls.
                if self.events.len() >= MAX_PARTIAL + MAX_DISPLAYS {
                    if let Some(index) = self.events.iter().position(|event| matches!(event, Recovery::Missing { .. })) {
                        self.events.swap_remove(index);
                    }
                }
                if self.events.len() < MAX_PARTIAL + MAX_DISPLAYS { self.events.push(Recovery::Keyframe { display }); }
            }
        }
    }
    pub fn insert(&mut self, bytes: Bytes, now: Instant, rtt: Duration) -> Result<(), &'static str> {
        let (header, payload) = FrameEnvelope::decode(&bytes)?;
        let id = header.id;
        if !self.displays.contains_key(&id.display) && self.displays.len() >= MAX_DISPLAYS { return Err("media display limit"); }
        let state = self.displays.entry(id.display).or_default();
        if id.epoch < state.epoch || (id.epoch == state.epoch && id.frame <= state.delivered)
            || id.epoch < state.retired_epoch || (id.epoch == state.retired_epoch && id.frame <= state.retired) {
            return Ok(());
        }
        // Relative lifetime avoids comparing clocks on two computers. RTT/2 is
        // only a transit estimate, not a claim of synchronized one-way latency.
        let remaining = Duration::from_millis(header.remaining_ms as u64).saturating_sub(rtt / 2);
        if remaining.is_zero() { self.request_key(id.display, now); return Ok(()); }
        let mut deadline = now + remaining;
        if let Some(clock)=&self.clock {
            let mapped=clock.read().unwrap().peer_deadline(header.expires_tick_us);
            let Some(mapped)=mapped else{self.request_key(id.display,now);return Ok(());};
            deadline=deadline.min(mapped);
            if now>=deadline {self.request_key(id.display,now);return Ok(());}
        }
        if !self.frames.contains_key(&id) {
            let reservation = header.total as usize + header.count as usize * (std::mem::size_of::<Option<Bytes>>() + HEADER);
            if self.frames.len() >= MAX_PARTIAL || self.reserved.saturating_add(reservation) > MAX_MEMORY {
                self.request_key(id.display, now);
                return Ok(());
            }
            self.reserved += reservation;
            self.frames.insert(id, PartialFrame {
                header, parts: vec![None; header.count as usize], received: 0, first: now, deadline,
                nack_sent: false, reservation,
            });
        }
        let Some(frame) = self.frames.get_mut(&id) else { return Err("media insertion lost"); };
        if !frame.header.same_frame(header) {
            self.remove(id);
            self.request_key(id.display, now);
            return Err("conflicting media envelope");
        }
        frame.deadline = frame.deadline.min(deadline);
        if now >= frame.deadline {
            self.remove(id);
            self.request_key(id.display, now);
            return Ok(());
        }
        let part = &mut frame.parts[header.index as usize];
        if let Some(previous) = part {
            if previous != &payload {
                self.remove(id);
                self.request_key(id.display, now);
                return Err("conflicting media fragment");
            }
        } else {
            *part = Some(payload);
            frame.received += 1;
        }
        Ok(())
    }
    pub fn tick(&mut self, now: Instant, rtt: Duration) {
        let expired: Vec<_> = self.frames.iter().filter_map(|(&id, frame)| (now >= frame.deadline).then_some(id)).collect();
        for id in expired {
            self.remove(id);
            if let Some(state) = self.displays.get_mut(&id.display) {
                if id.epoch > state.retired_epoch {
                    state.retired_epoch = id.epoch;
                    state.retired = id.frame;
                } else if id.epoch == state.retired_epoch {
                    state.retired = state.retired.max(id.frame);
                }
            }
            self.request_key(id.display, now);
        }
        let reorder_grace = (rtt / 8).max(Duration::from_millis(3)).min(Duration::from_millis(10));
        for (&id, frame) in self.frames.iter_mut() {
            if !frame.nack_sent && frame.received < frame.parts.len()
                && now.saturating_duration_since(frame.first) >= reorder_grace
                && frame.deadline.saturating_duration_since(now) > rtt.saturating_add(Duration::from_millis(5)) {
                let fragments = frame.parts.iter().enumerate().filter_map(|(index, part)| part.is_none().then_some(index as u16)).collect();
                frame.nack_sent = true;
                if self.events.len() < MAX_PARTIAL + MAX_DISPLAYS { self.events.push(Recovery::Missing { id, fragments }); }
            }
        }
        let retry: Vec<_> = self.displays.iter().filter_map(|(&display, state)| state.awaiting_key.then_some(display)).collect();
        for display in retry { self.request_key(display, now); }
    }
    pub fn application_lost(&mut self, display:u32, now:Instant) {
        let obsolete:Vec<_>=self.frames.iter().filter_map(|(&id, frame)|
            (id.display==display && !frame.header.key).then_some(id)).collect();
        for id in obsolete {self.remove(id);}
        self.request_key(display,now);
    }

    pub fn take_recovery(&mut self) -> Vec<Recovery> { std::mem::take(&mut self.events) }
    pub fn pop_ready(&mut self, now: Instant) -> Option<AssembledFrame> {
        // Prefer the newest complete independent frame; it supersedes an older
        // incomplete GOP. Otherwise only an exact delivered reference qualifies.
        let key = self.frames.iter().rev().find_map(|(&id, frame)| {
            let state = self.displays.get(&id.display)?;
            (frame.header.key && frame.received == frame.parts.len() && now < frame.deadline
                && (id.epoch > state.retired_epoch || (id.epoch == state.retired_epoch && id.frame > state.retired))
                && (id.epoch > state.epoch || (id.epoch == state.epoch && id.frame > state.delivered))).then_some(id)
        });
        let id = key.or_else(|| self.frames.iter().find_map(|(&id, frame)| {
            let state = self.displays.get(&id.display)?;
            (!state.awaiting_key && !frame.header.key && frame.received == frame.parts.len() && now < frame.deadline
                && id.epoch == state.epoch && frame.header.reference == state.delivered).then_some(id)
        }))?;
        let frame = self.remove(id)?;
        let mut data = Vec::with_capacity(frame.header.total as usize);
        for part in frame.parts {
            let Some(part) = part else { return None; };
            data.extend_from_slice(&part);
        }
        let state = self.displays.get_mut(&id.display)?;
        if frame.header.key {
            state.epoch = id.epoch;
            state.retired = 0;
            state.retired_epoch = id.epoch;
            state.awaiting_key = false;
            state.idr_requested = None;
        }
        state.delivered = id.frame;
        let obsolete: Vec<_> = self.frames.keys().filter(|other| other.display == id.display
            && (other.epoch < id.epoch || (other.epoch == id.epoch && other.frame <= id.frame))).copied().collect();
        for other in obsolete { self.remove(other); }
        Some(AssembledFrame { header: frame.header, data: data.into(), deadline: frame.deadline })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn packet(frame: u64, reference: u64, index: u16, total: usize, ttl: u16) -> Bytes {
        let count = (total + FRAGMENT - 1) / FRAGMENT;
        let len = (total - index as usize * FRAGMENT).min(FRAGMENT);
        FrameEnvelope { id: FrameId { display: 0, epoch: 1, frame }, reference,
            key: reference == 0, retransmit: false, index, count: count as u16, total: total as u32,
            remaining_ms: ttl, expires_tick_us: 1_000_000, configuration: 0 }.encode(&vec![frame as u8; len]).unwrap()
    }
    #[test]
    fn delayed_first_fragment_is_rejected_by_authenticated_session_clock() {
        let origin=Instant::now();
        let clock=std::sync::Arc::new(std::sync::RwLock::new(super::super::clock::Clock::new(origin)));
        let mut queue=Reassembler::with_clock(clock);
        queue.insert(packet(1,0,0,1,200),origin+Duration::from_secs(2),Duration::ZERO).unwrap();
        assert!(queue.frames.is_empty());
    }

    #[test]
    fn truncated_and_oversized_headers_are_rejected_before_allocation() {
        for len in 0..HEADER { assert!(FrameEnvelope::decode(&Bytes::from(vec![0; len])).is_err()); }
        let mut bytes = packet(1, 0, 0, 1, 100).to_vec();
        bytes[36..40].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(FrameEnvelope::decode(&bytes.into()).is_err());
    }
    #[test]
    fn tail_before_head_and_duplicate_fragments_reassemble_once() {
        let mut queue = Reassembler::new(); let now = Instant::now();
        queue.insert(packet(1,0,1,1000,200),now,Duration::ZERO).unwrap();
        queue.insert(packet(1,0,1,1000,200),now,Duration::ZERO).unwrap();
        assert!(queue.pop_ready(now).is_none());
        queue.insert(packet(1,0,0,1000,200),now,Duration::ZERO).unwrap();
        assert_eq!(queue.pop_ready(now).unwrap().data.len(),1000);
        assert!(queue.pop_ready(now).is_none());
        assert_eq!(queue.reserved,0);
    }
    #[test]
    fn dependency_waits_for_reference_and_loss_requests_one_keyframe() {
        let mut queue = Reassembler::new(); let now = Instant::now();
        queue.insert(packet(2,1,0,1,100),now,Duration::ZERO).unwrap();
        assert!(queue.pop_ready(now).is_none());
        queue.insert(packet(1,0,0,1,100),now,Duration::ZERO).unwrap();
        assert_eq!(queue.pop_ready(now).unwrap().header.id.frame,1);
        assert_eq!(queue.pop_ready(now).unwrap().header.id.frame,2);
        queue.insert(packet(3,2,0,1000,50),now,Duration::ZERO).unwrap();
        queue.tick(now+Duration::from_millis(60),Duration::ZERO);
        assert_eq!(queue.take_recovery().iter().filter(|e| matches!(e,Recovery::Keyframe{..})).count(),1);
        queue.tick(now+Duration::from_millis(70),Duration::ZERO);
        assert!(queue.take_recovery().is_empty());
    }
    #[test]
    fn nack_once_and_no_nack_without_a_round_trip_of_lifetime() {
        let mut queue = Reassembler::new(); let now = Instant::now(); let rtt=Duration::from_millis(40);
        queue.insert(packet(1,0,0,1000,200),now,rtt).unwrap();
        queue.tick(now+Duration::from_millis(10),rtt);
        assert_eq!(queue.take_recovery().iter().filter(|e| matches!(e,Recovery::Missing{..})).count(),1);
        queue.tick(now+Duration::from_millis(20),rtt);
        assert!(queue.take_recovery().is_empty());
    }
    #[test]
    fn expired_initial_key_cannot_be_resurrected_by_late_fragments() {
        let mut queue=Reassembler::new(); let now=Instant::now();
        queue.insert(packet(1,0,0,1000,20),now,Duration::ZERO).unwrap();
        queue.tick(now+Duration::from_millis(30),Duration::ZERO);
        queue.insert(packet(1,0,1,1000,200),now+Duration::from_millis(40),Duration::ZERO).unwrap();
        assert!(queue.frames.is_empty());
    }
    #[test]
    fn stalled_recovery_consumer_does_not_grow_an_unbounded_mailbox() {
        let mut queue=Reassembler::new(); let now=Instant::now();
        for n in 0..200 {
            let time=now+Duration::from_millis(n*20);
            queue.insert(packet(n+1,0,0,1000,10),time,Duration::ZERO).unwrap();
            queue.tick(time+Duration::from_millis(15),Duration::ZERO);
        }
        assert!(queue.events.len()<=MAX_PARTIAL+MAX_DISPLAYS);
    }

    #[test]
    fn metadata_and_payload_reservations_share_the_same_memory_limit() {
        let mut queue = Reassembler::new(); let now=Instant::now();
        for id in 1..100 { queue.insert(packet(id,0,0,MAX_FRAME,200),now,Duration::ZERO).unwrap(); }
        assert!(queue.reserved<=MAX_MEMORY);
        assert!(queue.frames.len()<=MAX_PARTIAL);
        queue.tick(now+Duration::from_secs(1),Duration::ZERO);
        assert_eq!(queue.reserved,0);
    }
}
