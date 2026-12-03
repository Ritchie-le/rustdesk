use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::io;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio_util::codec::{Decoder, Encoder};

// Bound speculative allocation from untrusted frame headers.
const MAX_PREALLOCATED_PAYLOAD_LEN: usize = 256 * 1024;
/// Largest payload representable by the four-byte RustDesk frame header.
pub const MAX_FRAME_LENGTH: usize = 0x3FFF_FFFF;

/// Relay queue payloads plus queued wire copies; in-flight is separate.
#[derive(Debug, Clone, Copy, Default)]
pub struct SendQueueSnapshot {
    pub pending_bytes: usize,
    /// Separately scheduled bulk bytes, already included in pending_bytes.
    pub bulk_pending_bytes: usize,
    pub bulk_oldest_ms: u64,
    pub oldest_ms: u64,
    pub inflight_bytes: usize,
    pub delivery_bytes_per_second: u32,
}

/// Feedback for reliable transports without an unsent-range probe. TCP write
/// throughput is an acceptance estimate; RTT growth adds a short-lived queue
/// penalty because the kernel's accepted bytes are not proof of wire delivery.
#[derive(Debug)]
pub struct ReliableSendMonitor {
    rate: u32,
    base_rtt: Option<u32>,
    penalty: Option<(std::time::Instant, u64)>,
    sampled_at: std::time::Instant,
    sampled_pending: usize,
    submitted: usize,
}
impl Default for ReliableSendMonitor {
    fn default() -> Self { Self { rate: 8_000_000, base_rtt: None, penalty: None,
        sampled_at: std::time::Instant::now(), sampled_pending: 0, submitted: 0 } }
}
impl ReliableSendMonitor {
    fn rate_sample(&mut self, bytes: usize, elapsed: std::time::Duration) {
        let sample = ((bytes as u128 * 1_000_000_000) / elapsed.as_nanos().max(1_000_000))
            .clamp(16_000, 64_000_000) as u32;
        // Decrease quickly under backpressure, increase cautiously after draining.
        self.rate = if sample < self.rate { (self.rate / 2).saturating_add(sample / 2) }
            else { self.rate.saturating_add((sample - self.rate) / 16) };
    }
    pub fn sent(&mut self, bytes: usize, elapsed: std::time::Duration) {
        self.rate_sample(bytes, elapsed);
        if elapsed.as_millis() > 10 {
            self.penalty = Some((std::time::Instant::now(), elapsed.as_millis().min(250) as u64));
        }
    }
    pub fn submitted(&mut self, bytes: usize) { self.submitted = self.submitted.saturating_add(bytes); }
    pub fn buffered(&mut self, pending: usize) {
        let elapsed = self.sampled_at.elapsed();
        if elapsed < std::time::Duration::from_millis(20) { return; }
        let drained = self.sampled_pending.saturating_add(self.submitted).saturating_sub(pending);
        if drained > 0 { self.rate_sample(drained, elapsed); }
        self.sampled_pending = pending; self.submitted = 0; self.sampled_at = std::time::Instant::now();
    }
    pub fn rtt(&mut self, milliseconds: u32) {
        let base = self.base_rtt.map_or(milliseconds, |base| base.min(milliseconds));
        self.base_rtt = Some(base);
        let excess = milliseconds.saturating_sub(base).saturating_sub(5);
        // Consume each observation as a finite impulse, not a permanently old queue.
        if excess > 0 { self.penalty = Some((std::time::Instant::now(), excess.min(250) as u64)); }
    }
    pub fn snapshot(&self, pending_bytes: usize) -> SendQueueSnapshot {
        let oldest_ms = self.penalty.map_or(0, |(at, debt)| debt.saturating_sub(at.elapsed().as_millis().min(u64::MAX as u128) as u64));
        SendQueueSnapshot { pending_bytes, oldest_ms, delivery_bytes_per_second: self.rate, ..Default::default() }
    }
}

#[cfg(test)]
mod reliable_feedback_tests {
    use super::*;
    #[test] fn rtt_gradient_penalty_expires_and_does_not_fake_unsent_bytes() {
        let mut monitor = ReliableSendMonitor::default();
        monitor.rtt(20); monitor.rtt(100);
        assert!(monitor.snapshot(12).oldest_ms >= 70);
        assert_eq!(monitor.snapshot(12).pending_bytes, 12);
        monitor.penalty = Some((std::time::Instant::now() - std::time::Duration::from_secs(1), 75));
        assert_eq!(monitor.snapshot(0).oldest_ms, 0);
    }
    #[test] fn a_slow_write_reduces_the_next_complete_frame_budget() {
        let mut monitor = ReliableSendMonitor::default();
        let before = monitor.snapshot(0).delivery_bytes_per_second;
        monitor.sent(4096, std::time::Duration::from_millis(100));
        assert!(monitor.snapshot(0).delivery_bytes_per_second < before);
        assert!(monitor.snapshot(0).oldest_ms >= 90);
    }
}

#[derive(Clone)]
pub struct SendQueueProbe(pub Arc<dyn Fn() -> SendQueueSnapshot + Send + Sync>);
impl std::fmt::Debug for SendQueueProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SendQueueProbe")
    }
}

#[derive(Debug, Clone)]
pub struct BytesCodec {
    state: DecodeState,
    raw: bool,
    max_packet_length: usize,
    backlog_pkts: Option<Arc<AtomicUsize>>,
    send_queue: Option<SendQueueProbe>,
    reliable_send: Arc<std::sync::Mutex<ReliableSendMonitor>>,
    secure_realtime_progress: Option<Arc<std::sync::atomic::AtomicU64>>,
    realtime_receive_age: Option<Arc<std::sync::atomic::AtomicU64>>,
}

#[derive(Debug, Clone, Copy)]
enum DecodeState {
    Head,
    Data(usize),
}

impl Default for BytesCodec {
    fn default() -> Self {
        Self::new()
    }
}

impl BytesCodec {
    pub fn new() -> Self {
        Self {
            state: DecodeState::Head,
            raw: false,
            max_packet_length: usize::MAX,
            backlog_pkts: None,
            send_queue: None,
            reliable_send: Default::default(),
            secure_realtime_progress: None,
            realtime_receive_age: None,
        }
    }

    /// Called only after the application has completed mutually authenticated
    /// QUIC setup; this marks the local byte adapter, not an arbitrary TCP peer.
    pub fn mark_secure_realtime(&mut self, progress: Arc<std::sync::atomic::AtomicU64>, receive_age: Arc<std::sync::atomic::AtomicU64>) {
        self.secure_realtime_progress = Some(progress);
        self.realtime_receive_age = Some(receive_age);
    }
    pub fn realtime_receive_age_ms(&self) -> u64 {
        self.realtime_receive_age.as_ref().map_or(0, |age| age.load(Ordering::Relaxed))
    }
    pub fn realtime_progress(&self) -> Option<u64> {
        self.secure_realtime_progress.as_ref().map(|n| n.load(Ordering::Relaxed))
    }

    pub fn set_send_queue_probe(&mut self, probe: SendQueueProbe) {
        self.send_queue = Some(probe);
    }

    pub fn send_queue_snapshot(&self) -> Option<SendQueueSnapshot> {
        self.send_queue.as_ref().map(|probe| (probe.0)())
            .or_else(|| self.backlog_pkts.is_none().then(|| self.reliable_send.lock().unwrap().snapshot(0)))
    }

    pub fn record_reliable_send(&self, bytes: usize, elapsed: std::time::Duration) {
        if self.send_queue.is_none() { self.reliable_send.lock().unwrap().sent(bytes, elapsed); }
    }
    pub fn record_rtt(&self, milliseconds: u32) {
        if self.send_queue.is_none() { self.reliable_send.lock().unwrap().rtt(milliseconds); }
    }

    pub fn set_backlog_probe(&mut self, pkts: Arc<AtomicUsize>) {
        self.backlog_pkts = Some(pkts);
    }

    #[inline]
    pub fn pending_send_backlog(&self) -> (usize, usize) {
        if let Some(queue) = self.send_queue_snapshot() {
            (queue.pending_bytes.saturating_add(1155) / 1156, queue.pending_bytes)
        } else if let Some(ref p) = self.backlog_pkts {
            let pkts = p.load(Ordering::Relaxed);
            (pkts, pkts.saturating_mul(1180))
        } else {
            (0, 0)
        }
    }

    pub fn set_raw(&mut self) {
        self.raw = true;
    }

    pub fn set_max_packet_length(&mut self, n: usize) {
        self.max_packet_length = n;
    }

    fn decode_head(&mut self, src: &mut BytesMut) -> io::Result<Option<usize>> {
        if src.is_empty() {
            return Ok(None);
        }
        let head_len = ((src[0] & 0x3) + 1) as usize;
        if src.len() < head_len {
            return Ok(None);
        }
        let mut n = src[0] as usize;
        if head_len > 1 {
            n |= (src[1] as usize) << 8;
        }
        if head_len > 2 {
            n |= (src[2] as usize) << 16;
        }
        if head_len > 3 {
            n |= (src[3] as usize) << 24;
        }
        n >>= 2;
        if n > self.max_packet_length {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "Too big packet"));
        }
        src.advance(head_len);
        // Do not reserve the full header-declared length: a peer can advertise a huge
        // frame and force excessive allocation before sending the payload.
        src.reserve(
            n.saturating_sub(src.len())
                .min(MAX_PREALLOCATED_PAYLOAD_LEN),
        );
        Ok(Some(n))
    }

    fn decode_data(&self, n: usize, src: &mut BytesMut) -> io::Result<Option<BytesMut>> {
        if src.len() < n {
            return Ok(None);
        }
        Ok(Some(src.split_to(n)))
    }
}

impl Decoder for BytesCodec {
    type Item = BytesMut;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<BytesMut>, io::Error> {
        if self.raw {
            if !src.is_empty() {
                let len = src.len();
                return Ok(Some(src.split_to(len)));
            } else {
                return Ok(None);
            }
        }
        let n = match self.state {
            DecodeState::Head => match self.decode_head(src)? {
                Some(n) => {
                    self.state = DecodeState::Data(n);
                    n
                }
                None => return Ok(None),
            },
            DecodeState::Data(n) => n,
        };

        match self.decode_data(n, src)? {
            Some(data) => {
                self.state = DecodeState::Head;
                Ok(Some(data))
            }
            None => Ok(None),
        }
    }
}

impl Encoder<Bytes> for BytesCodec {
    type Error = io::Error;

    fn encode(&mut self, data: Bytes, buf: &mut BytesMut) -> Result<(), io::Error> {
        if self.raw {
            buf.reserve(data.len());
            buf.put(data);
            return Ok(());
        }
        if data.len() <= 0x3F {
            buf.put_u8((data.len() << 2) as u8);
        } else if data.len() <= 0x3FFF {
            buf.put_u16_le((data.len() << 2) as u16 | 0x1);
        } else if data.len() <= 0x3FFFFF {
            let h = (data.len() << 2) as u32 | 0x2;
            buf.put_u16_le((h & 0xFFFF) as u16);
            buf.put_u8((h >> 16) as u8);
        } else if data.len() <= MAX_FRAME_LENGTH {
            buf.put_u32_le((data.len() << 2) as u32 | 0x3);
        } else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "Overflow"));
        }
        buf.extend(data);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_codec1() {
        let mut codec = BytesCodec::new();
        let mut buf = BytesMut::new();
        let mut bytes: Vec<u8> = Vec::new();
        bytes.resize(0x3F, 1);
        assert!(codec.encode(bytes.into(), &mut buf).is_ok());
        let buf_saved = buf.clone();
        assert_eq!(buf.len(), 0x3F + 1);
        if let Ok(Some(res)) = codec.decode(&mut buf) {
            assert_eq!(res.len(), 0x3F);
            assert_eq!(res[0], 1);
        } else {
            panic!();
        }
        let mut codec2 = BytesCodec::new();
        let mut buf2 = BytesMut::new();
        if let Ok(None) = codec2.decode(&mut buf2) {
        } else {
            panic!();
        }
        buf2.extend(&buf_saved[0..1]);
        if let Ok(None) = codec2.decode(&mut buf2) {
        } else {
            panic!();
        }
        buf2.extend(&buf_saved[1..]);
        if let Ok(Some(res)) = codec2.decode(&mut buf2) {
            assert_eq!(res.len(), 0x3F);
            assert_eq!(res[0], 1);
        } else {
            panic!();
        }
    }

    #[test]
    fn test_codec2() {
        let mut codec = BytesCodec::new();
        let mut buf = BytesMut::new();
        let mut bytes: Vec<u8> = Vec::new();
        assert!(codec.encode("".into(), &mut buf).is_ok());
        assert_eq!(buf.len(), 1);
        bytes.resize(0x3F + 1, 2);
        assert!(codec.encode(bytes.into(), &mut buf).is_ok());
        assert_eq!(buf.len(), 0x3F + 2 + 2);
        if let Ok(Some(res)) = codec.decode(&mut buf) {
            assert_eq!(res.len(), 0);
        } else {
            panic!();
        }
        if let Ok(Some(res)) = codec.decode(&mut buf) {
            assert_eq!(res.len(), 0x3F + 1);
            assert_eq!(res[0], 2);
        } else {
            panic!();
        }
    }

    #[test]
    fn test_codec3() {
        let mut codec = BytesCodec::new();
        let mut buf = BytesMut::new();
        let mut bytes: Vec<u8> = Vec::new();
        bytes.resize(0x3F - 1, 3);
        assert!(codec.encode(bytes.into(), &mut buf).is_ok());
        assert_eq!(buf.len(), 0x3F + 1 - 1);
        if let Ok(Some(res)) = codec.decode(&mut buf) {
            assert_eq!(res.len(), 0x3F - 1);
            assert_eq!(res[0], 3);
        } else {
            panic!();
        }
    }
    #[test]
    fn test_codec4() {
        let mut codec = BytesCodec::new();
        let mut buf = BytesMut::new();
        let mut bytes: Vec<u8> = Vec::new();
        bytes.resize(0x3FFF, 4);
        assert!(codec.encode(bytes.into(), &mut buf).is_ok());
        assert_eq!(buf.len(), 0x3FFF + 2);
        if let Ok(Some(res)) = codec.decode(&mut buf) {
            assert_eq!(res.len(), 0x3FFF);
            assert_eq!(res[0], 4);
        } else {
            panic!();
        }
    }

    #[test]
    fn test_codec5() {
        let mut codec = BytesCodec::new();
        let mut buf = BytesMut::new();
        let mut bytes: Vec<u8> = Vec::new();
        bytes.resize(0x3FFFFF, 5);
        assert!(codec.encode(bytes.into(), &mut buf).is_ok());
        assert_eq!(buf.len(), 0x3FFFFF + 3);
        if let Ok(Some(res)) = codec.decode(&mut buf) {
            assert_eq!(res.len(), 0x3FFFFF);
            assert_eq!(res[0], 5);
        } else {
            panic!();
        }
    }

    #[test]
    fn test_codec6() {
        let mut codec = BytesCodec::new();
        let mut buf = BytesMut::new();
        let mut bytes: Vec<u8> = Vec::new();
        bytes.resize(0x3FFFFF + 1, 6);
        assert!(codec.encode(bytes.into(), &mut buf).is_ok());
        let buf_saved = buf.clone();
        assert_eq!(buf.len(), 0x3FFFFF + 4 + 1);
        if let Ok(Some(res)) = codec.decode(&mut buf) {
            assert_eq!(res.len(), 0x3FFFFF + 1);
            assert_eq!(res[0], 6);
        } else {
            panic!();
        }
        let mut codec2 = BytesCodec::new();
        let mut buf2 = BytesMut::new();
        buf2.extend(&buf_saved[0..1]);
        if let Ok(None) = codec2.decode(&mut buf2) {
        } else {
            panic!();
        }
        buf2.extend(&buf_saved[1..6]);
        if let Ok(None) = codec2.decode(&mut buf2) {
        } else {
            panic!();
        }
        buf2.extend(&buf_saved[6..]);
        if let Ok(Some(res)) = codec2.decode(&mut buf2) {
            assert_eq!(res.len(), 0x3FFFFF + 1);
            assert_eq!(res[0], 6);
        } else {
            panic!();
        }
    }

    #[test]
    fn decode_large_frame_header_caps_preallocation() {
        let mut codec = BytesCodec::new();
        let mut buf = BytesMut::new();
        let n = MAX_FRAME_LENGTH;
        const MAX_REASONABLE_CAPACITY: usize = MAX_PREALLOCATED_PAYLOAD_LEN * 4;

        buf.put_u32_le((n << 2) as u32 | 0x3);

        assert!(matches!(codec.decode(&mut buf), Ok(None)));
        assert!(buf.capacity() <= MAX_REASONABLE_CAPACITY);
    }

    #[test]
    fn max_packet_length_refuses_on_the_header() {
        const CAP: usize = 128 * 1024;
        let decode_header_for = |n: usize| {
            let mut codec = BytesCodec::new();
            codec.set_max_packet_length(CAP);
            let mut buf = BytesMut::new();
            buf.put_u32_le((n << 2) as u32 | 0x3);
            codec.decode(&mut buf)
        };

        // At the cap the header is accepted and the payload awaited.
        assert!(matches!(decode_header_for(CAP), Ok(None)));
        // One byte over, and the frame dies on its header - before any of it has been buffered.
        assert!(decode_header_for(CAP + 1).is_err());
    }
}
