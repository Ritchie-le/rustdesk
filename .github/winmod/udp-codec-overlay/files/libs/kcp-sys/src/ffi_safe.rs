use crate::{error::Error, ffi::*};
use std::time::Instant;

use bytes::BytesMut;

const MTU_SIZE: i32 = 1200;

#[derive(Debug, Clone, Copy)]
pub struct KcpConfig {
    pub conv: IUINT32,
    pub mtu: Option<i32>,

    pub sndwnd: Option<i32>,
    pub rcvwnd: Option<i32>,

    pub nodelay: Option<i32>,
    pub interval: Option<i32>,
    pub resend: Option<i32>,
    pub nc: Option<i32>,
    /// Optional explicit minimum RTO floor in ms (applied after `ikcp_nodelay`).
    pub minrto: Option<i32>,
    /// Install the relay delivery-rate / RTT-epoch controller (`IKCPOPS`).
    pub use_relay_cc: bool,
    pub relay_pacing: bool,
}

impl KcpConfig {
    pub fn new(conv: IUINT32) -> Self {
        Self {
            conv,
            mtu: None,
            sndwnd: None,
            rcvwnd: None,
            nodelay: None,
            interval: None,
            resend: None,
            nc: None,
            minrto: None,
            use_relay_cc: false,
            relay_pacing: false,
        }
    }

    pub fn new_turbo(conv: IUINT32) -> Self {
        Self {
            conv,
            mtu: Some(MTU_SIZE),
            sndwnd: Some(1024),
            rcvwnd: Some(1024),
            nodelay: Some(1),
            interval: Some(10),
            resend: Some(2),
            nc: Some(1),
            minrto: None,
            use_relay_cc: false,
            relay_pacing: false,
        }
    }
}

/// Relay controller paired with pre-transmit pacing. RTT includes the network
/// and bounded local output residence; a sleeping UDP writer is not used to pace.
/// Congestion reductions require distinct RTT epochs and keep a four-segment
/// floor. Exact application, KCP-unsent and wire-output bytes are tracked by
/// send_backlog, while in-flight payload bytes remain a separate observation.
#[repr(C)]
struct RelayCcState {
    min_rtt_ms: u32,
    min_rtt_window_ts: u32,
    window_min_rtt_ms: u32,
    previous_min_rtt_ms: u32,
    last_queue_epoch_ts: u32,
    rate_epoch_ts: u32,
    acked_bytes: u64,
    delivery_rate: u32,
    last_reduce_ts: u32,
    high_queue_streak: u32,
    acked_accum: u32,
}

const RELAY_CC_INIT_CWND: u32 = 10;
const RELAY_CC_MIN_CWND: u32 = 4;
const RELAY_CC_TIMEOUT_FLOOR_CWND: u32 = 4;
const RELAY_CC_MIN_RTT_WINDOW_MS: u32 = 15_000;
const RELAY_CC_HIGH_QUEUE_MS: u32 = 40;
const RELAY_CC_LOW_QUEUE_MS: u32 = 22;

#[inline]
fn kcp_time_diff(later: u32, earlier: u32) -> i32 {
    later.wrapping_sub(earlier) as i32
}

unsafe extern "C" fn relay_cc_init(kcp: *mut ikcpcb) -> ::std::os::raw::c_int {
    if kcp.is_null() {
        return -1;
    }
    let state = Box::new(RelayCcState {
        min_rtt_ms: 0,
        min_rtt_window_ts: (*kcp).current,
        window_min_rtt_ms: 0,
        previous_min_rtt_ms: 0,
        last_queue_epoch_ts: (*kcp).current,
        rate_epoch_ts: (*kcp).current,
        acked_bytes: 0,
        delivery_rate: 512_000,
        last_reduce_ts: (*kcp).current,
        high_queue_streak: 0,
        acked_accum: 0,
    });
    (*kcp).congest = Box::into_raw(state) as *mut ::std::os::raw::c_void;
    let max_wnd = (*kcp).snd_wnd.max(RELAY_CC_MIN_CWND);
    (*kcp).cwnd = RELAY_CC_INIT_CWND.min(max_wnd).max(RELAY_CC_MIN_CWND);
    (*kcp).ssthresh = max_wnd;
    0
}

unsafe extern "C" fn relay_cc_release(kcp: *mut ikcpcb) {
    if !kcp.is_null() && !(*kcp).congest.is_null() {
        let ptr = (*kcp).congest as *mut RelayCcState;
        (*kcp).congest = std::ptr::null_mut();
        drop(Box::from_raw(ptr));
    }
}

unsafe extern "C" fn relay_cc_on_rtt(kcp: *mut ikcpcb, rtt: IINT32) {
    if kcp.is_null() || (*kcp).congest.is_null() || rtt <= 0 {
        return;
    }
    let st = &mut *((*kcp).congest as *mut RelayCcState);
    let rtt_u = rtt as u32;
    let now = (*kcp).current;
    let age = kcp_time_diff(now, st.min_rtt_window_ts);
    if age >= RELAY_CC_MIN_RTT_WINDOW_MS as i32 {
        st.previous_min_rtt_ms = if age < (2 * RELAY_CC_MIN_RTT_WINDOW_MS) as i32 {
            st.window_min_rtt_ms
        } else { 0 };
        st.window_min_rtt_ms = rtt_u;
        st.min_rtt_window_ts = now;
    } else if st.window_min_rtt_ms == 0 || rtt_u < st.window_min_rtt_ms {
        st.window_min_rtt_ms = rtt_u;
    }
    st.min_rtt_ms = if st.previous_min_rtt_ms == 0 {
        st.window_min_rtt_ms
    } else { st.window_min_rtt_ms.min(st.previous_min_rtt_ms) };
}

unsafe extern "C" fn relay_cc_on_ack(
    kcp: *mut ikcpcb,
    acked_segs: IUINT32,
    _prior_in_flight: IUINT32,
) {
    if kcp.is_null() || (*kcp).congest.is_null() || acked_segs == 0 {
        return;
    }
    let st = &mut *((*kcp).congest as *mut RelayCcState);
    let now = (*kcp).current;
    let max_wnd = (*kcp).snd_wnd.max(RELAY_CC_MIN_CWND);
    let srtt = (*kcp).rx_srtt.max(0) as u32;
    let min_rtt = if st.min_rtt_ms > 0 { st.min_rtt_ms } else { srtt };
    let queuing_ms = srtt.saturating_sub(min_rtt);
    let cooldown_ms = min_rtt.max(40) as i32;

    if queuing_ms >= RELAY_CC_HIGH_QUEUE_MS {
        if kcp_time_diff(now, st.last_queue_epoch_ts) >= cooldown_ms {
            st.last_queue_epoch_ts = now;
            st.high_queue_streak = st.high_queue_streak.saturating_add(1);
            if st.high_queue_streak >= 3 {
                st.last_reduce_ts = now;
                st.high_queue_streak = 0;
                st.acked_accum = 0;
                let reduced = ((*kcp).cwnd.saturating_mul(7) / 8).max(RELAY_CC_MIN_CWND);
                (*kcp).cwnd = reduced.min(max_wnd);
            }
        }
    } else if queuing_ms <= RELAY_CC_LOW_QUEUE_MS {
        st.high_queue_streak = 0;
        st.acked_accum = st.acked_accum.saturating_add(acked_segs);
        let step_threshold = if (*kcp).cwnd < 80 {
            ((*kcp).cwnd / 4).max(4)
        } else {
            ((*kcp).cwnd / 2).max(8)
        };
        if st.acked_accum >= step_threshold {
            st.acked_accum = 0;
            let bump = if (*kcp).cwnd < 80 { 2 } else { 1 };
            (*kcp).cwnd = (*kcp).cwnd.saturating_add(bump).min(max_wnd);
        }
    } else {
        st.high_queue_streak = 0;
    }
}

unsafe extern "C" fn relay_cc_on_fast_retransmit(
    kcp: *mut ikcpcb,
    fast_retrans: IUINT32,
    _inflight: IUINT32,
    prior_cwnd: IUINT32,
) {
    if kcp.is_null() || (*kcp).congest.is_null() {
        return;
    }
    let st = &mut *((*kcp).congest as *mut RelayCcState);
    let srtt = (*kcp).rx_srtt.max(0) as u32;
    let min_rtt = if st.min_rtt_ms > 0 { st.min_rtt_ms } else { srtt };
    let queuing_ms = srtt.saturating_sub(min_rtt);
    // BBR-Lite principle: ignore isolated single-packet random WAN loss when there is no
    // standing router queue (`queuing_ms < 25 ms`), preventing cwnd from starving below BDP.
    if fast_retrans <= 1 && queuing_ms < 25 {
        return;
    }
    let now = (*kcp).current;
    let cooldown_ms = st.min_rtt_ms.max(40) as i32;
    if kcp_time_diff(now, st.last_reduce_ts) < cooldown_ms {
        return;
    }
    st.last_reduce_ts = now;
    st.high_queue_streak = 0;
    st.acked_accum = 0;
    let max_wnd = (*kcp).snd_wnd.max(RELAY_CC_MIN_CWND);
    let base = prior_cwnd.max((*kcp).cwnd);
    (*kcp).cwnd = (base.saturating_mul(7) / 8)
        .max(RELAY_CC_MIN_CWND)
        .min(max_wnd);
    (*kcp).ssthresh = (*kcp).cwnd;
}

unsafe extern "C" fn relay_cc_on_timeout(kcp: *mut ikcpcb, prior_cwnd: IUINT32) {
    if kcp.is_null() || (*kcp).congest.is_null() {
        return;
    }
    let st = &mut *((*kcp).congest as *mut RelayCcState);
    let now = (*kcp).current;
    let cooldown_ms = st.min_rtt_ms.max(50) as i32;
    if kcp_time_diff(now, st.last_reduce_ts) < cooldown_ms {
        return;
    }
    st.last_reduce_ts = now;
    st.high_queue_streak = 0;
    st.acked_accum = 0;
    let max_wnd = (*kcp).snd_wnd.max(RELAY_CC_MIN_CWND);
    let base = prior_cwnd.max((*kcp).cwnd);
    (*kcp).cwnd = (base.saturating_mul(3) / 4)
        .max(RELAY_CC_TIMEOUT_FLOOR_CWND)
        .min(max_wnd);
    (*kcp).ssthresh = (*kcp).cwnd;
}

unsafe extern "C" fn relay_cc_on_pkt_acked(
    kcp: *mut ikcpcb, _sn: IUINT32, _ts: IUINT32, len: IUINT32,
    _rtt: IINT32, xmit: IUINT32,
) {
    if kcp.is_null() || (*kcp).congest.is_null() || xmit != 1 { return; }
    let st = &mut *((*kcp).congest as *mut RelayCcState);
    st.acked_bytes = st.acked_bytes.saturating_add(len as u64);
    let elapsed = kcp_time_diff((*kcp).current, st.rate_epoch_ts);
    if elapsed < st.min_rtt_ms.max(20) as i32 { return; }
    if (*kcp).nsnd_que > 0 && st.acked_bytes >= ((*kcp).mss as u64) * 4 {
        let sample = (st.acked_bytes.saturating_mul(1000) / elapsed.max(1) as u64)
            .clamp(16_000, 64_000_000) as u32;
        let sample = sample.min(st.delivery_rate.saturating_mul(5) / 4);
        st.delivery_rate = ((st.delivery_rate as u64 * 7 + sample as u64) / 8) as u32;
    }
    st.acked_bytes = 0;
    st.rate_epoch_ts = (*kcp).current;
}

unsafe extern "C" fn relay_cc_pacing_rate(kcp: *mut ikcpcb) -> IUINT32 {
    if kcp.is_null() || (*kcp).congest.is_null() { return 512_000; }
    let st = &*((*kcp).congest as *const RelayCcState);
    let queue = ((*kcp).rx_srtt.max(0) as u32).saturating_sub(st.min_rtt_ms);
    let gain = if queue > RELAY_CC_HIGH_QUEUE_MS { 85 } else { 110 };
    ((st.delivery_rate as u64 * gain / 100).clamp(16_000, 64_000_000)) as u32
}

struct SyncKcpOps(IKCPOPS);
unsafe impl Sync for SyncKcpOps {}

static RELAY_CC_NAME: &[u8] = b"pocketdesk_relay_bbr_lite\0";

static POCKETDESK_RELAY_CC_OPS: SyncKcpOps = SyncKcpOps(IKCPOPS {
    name: RELAY_CC_NAME.as_ptr() as *const ::std::os::raw::c_char,
    init: Some(relay_cc_init),
    release: Some(relay_cc_release),
    on_ack: Some(relay_cc_on_ack),
    on_fast_retransmit: Some(relay_cc_on_fast_retransmit),
    on_timeout: Some(relay_cc_on_timeout),
    on_tick: None,
    on_app_limited: None,
    on_rtt: Some(relay_cc_on_rtt),
    on_pkt_sent: None,
    on_pkt_acked: Some(relay_cc_on_pkt_acked),
    get_info: None,
    pacing_rate: Some(relay_cc_pacing_rate),
});

pub type OutputCb = Box<dyn Fn(u32, BytesMut) -> Result<(), Error>>;

pub struct Kcp {
    kcp: *mut ikcpcb,
    config: KcpConfig,
    now: Instant,
    output_cb: Option<OutputCb>,
    reserve_output: Option<Box<dyn Fn(usize) -> Option<usize>>>,
    release_output: Option<Box<dyn Fn()>>,
    output_blocked: bool,

    _marker: core::marker::PhantomData<(*mut u8, core::marker::PhantomPinned)>,
}

unsafe impl Send for Kcp {}

unsafe extern "C" fn ikcp_output(
    buf: *const ::std::os::raw::c_char,
    len: ::std::os::raw::c_int,
    kcp: *mut ikcpcb,
    this: *mut ::std::os::raw::c_void,
) -> i32 {
    // convert this to KcpConnection. A shared reborrow, not `&mut`: the flush()/update()
    // caller already holds `&mut Kcp` through the mutex guard, so a second live `&mut`
    // to the same object would be aliasing UB; `handle_output_callback` only needs `&self`.
    let kcp_connection = &*(this as *const Kcp);
    if kcp_connection.kcp != kcp {
        // Defensive: a mismatched callback context means the packet cannot be routed;
        // drop it instead of aborting the process (panic = abort in release builds).
        // Throttled: this runs per packet from inside ikcp_flush, so if the invariant
        // ever did break it would write a line per outgoing datagram.
        crate::log_throttle::throttled_log!(error, "kcp output callback context mismatch");
        return 0;
    }

    let buf = BytesMut::from(std::slice::from_raw_parts(buf as *const u8, len as usize));

    // TODO: handle output error
    let _ = kcp_connection.handle_output_callback(buf);

    // kcp doesn't care about the return value
    0
}

impl Kcp {
    pub fn new(config: KcpConfig) -> Result<Box<Self>, Error> {
        unsafe {
            let conv = config.conv;
            let mut ret = Box::new(Self {
                kcp: std::ptr::null_mut(),
                config,
                now: Instant::now(),
                output_cb: None,
                reserve_output: None,
                release_output: None,
                output_blocked: false,
                _marker: core::marker::PhantomData,
            });

            let kcp = ikcp_create(conv, &mut *ret as *mut Kcp as *mut ::std::os::raw::c_void);
            if kcp.is_null() {
                return Err(Error::CreateConnectionFailed);
            }

            (*kcp).stream = 1;

            ret.kcp = kcp;

            ikcp_setoutput(kcp, Some(ikcp_output));

            ret.apply_config()?;

            Ok(ret)
        }
    }

    pub fn set_output_cb(&mut self, output_cb: OutputCb) {
        self.output_cb = Some(output_cb);
    }

    /// Installs a KCP 2.0 congestion control implementation.
    ///
    /// # Safety
    ///
    /// KCP stores the provided operations pointer and calls it from C. The caller must ensure the
    /// `IKCPOPS` value outlives every `Kcp` using it, and that its callbacks preserve KCP's aliasing
    /// and thread-safety requirements.
    pub unsafe fn set_congestion_control(
        &mut self,
        ops: Option<&'static IKCPOPS>,
    ) -> Result<(), Error> {
        let ops = ops.map_or(std::ptr::null(), |ops| ops as *const IKCPOPS);
        let ret = unsafe { ikcp_setcc(self.kcp, ops) };
        if ret < 0 {
            Err(anyhow::anyhow!("setcc failed, return: {}", ret).into())
        } else {
            Ok(())
        }
    }

    pub fn reset_congestion_control(&mut self) -> Result<(), Error> {
        let ret = unsafe { ikcp_setcc(self.kcp, std::ptr::null()) };
        if ret < 0 {
            Err(anyhow::anyhow!("reset setcc failed, return: {}", ret).into())
        } else {
            Ok(())
        }
    }

    /// Processes an incoming KCP UDP datagram and returns `true` if `flush()` should be invoked
    /// immediately (out-of-order ACK gap for fast-retransmit, newly opened cwnd for `snd_queue`,
    /// or >= 8 accumulated ACKs) instead of waiting for the next timer tick.
    pub fn handle_input(&mut self, data: &[u8]) -> Result<bool, Error> {
        let current = self.now.elapsed().as_millis() as IUINT32;
        let (ret, should_flush) = unsafe {
            let kcp = &mut *self.kcp;
            let prev_snd_una = kcp.snd_una;
            let prev_nsnd_buf = kcp.nsnd_buf;
            kcp.current = current;
            let ret = ikcp_input(self.kcp, data.as_ptr() as *const _, data.len() as _);
            if ret < 0 {
                (ret, false)
            } else {
                let ack_batch_ready = kcp.ackcount >= 4;
                let window_opened = if kcp.nsnd_que > 0 {
                    let mut cwnd = kcp.snd_wnd.min(kcp.rmt_wnd);
                    if !kcp.ccops.is_null() || kcp.nocwnd == 0 {
                        cwnd = cwnd.min(kcp.cwnd);
                    }
                    kcp.nsnd_buf < cwnd
                } else {
                    false
                };
                // Out-of-order ACK shrunk snd_buf without advancing snd_una => hole at snd_una
                // whose `fastack` counter just incremented; flush immediately for fast-retransmit.
                let ooo_ack_gap = kcp.fastresend > 0
                    && kcp.nsnd_buf < prev_nsnd_buf
                    && kcp.snd_una == prev_snd_una;
                (ret, ack_batch_ready || window_opened || ooo_ack_gap)
            }
        };
        if ret < 0 {
            Err(anyhow::anyhow!("input failed, return: {}", ret).into())
        } else {
            Ok(should_flush)
        }
    }

    pub fn is_relay_paced(&self) -> bool { self.config.relay_pacing }

    pub fn set_output_reservations(
        &mut self, reserve: Box<dyn Fn(usize) -> Option<usize>>, release: Box<dyn Fn()>,
    ) {
        self.reserve_output = Some(reserve);
        self.release_output = Some(release);
    }

    fn reserve_flush(&mut self) -> bool {
        if !self.config.relay_pacing { return true; }
        let slots = unsafe {
            let kcp = &*self.kcp;
            let acks_per_packet = (kcp.mtu / 24).max(1) as usize;
            (kcp.ackcount.min(64) as usize).saturating_add(acks_per_packet - 1) / acks_per_packet
                + 2 * (kcp.pacing_burst as usize / (kcp.mtu as usize).max(1) + 1) + 4
        };
        let reservation = self.reserve_output.as_ref().map(|reserve| reserve(slots));
        self.output_blocked = matches!(reservation, Some(None));
        unsafe {
            (*self.kcp).pacing_output_tokens = match reservation {
                Some(Some(bytes)) => bytes.min(u32::MAX as usize) as u32,
                _ => u32::MAX,
            };
        }
        !self.output_blocked
    }

    fn release_flush(&self) {
        if let Some(release) = &self.release_output { release(); }
    }

    pub fn update(&mut self) {
        if !self.reserve_flush() { return; }
        let current = self.now.elapsed().as_millis() as IUINT32;
        unsafe {
            ikcp_update(self.kcp, current);
            if ((*self.kcp).pacing_pending != 0 && kcp_time_diff(current, (*self.kcp).pacing_next) >= 0)
                || (self.config.relay_pacing && (*self.kcp).ackcount > 0) {
                ikcp_flush(self.kcp);
            }
        }
        self.release_flush();
    }

    pub fn next_update_delay_ms(&mut self) -> IUINT32 {
        let current = self.now.elapsed().as_millis() as IUINT32;
        let next = unsafe { ikcp_check(self.kcp, current) };
        // KCP timestamps are modular u32; ikcp_check returns `current + minimal`, which wraps
        // below `current` once elapsed-ms crosses the u32 boundary (~49.7 days uptime). A plain
        // subtraction would panic there under overflow checks; wrapping_sub yields the correct
        // delay in every build mode.
        if self.output_blocked { return 1; }
        if self.config.relay_pacing && unsafe { (*self.kcp).ackcount > 0 } { return 1; }
        let normal = if self.config.relay_pacing { next.wrapping_sub(current).max(1) }
            else { next.wrapping_sub(current) };
        unsafe {
            if (*self.kcp).pacing_pending != 0 {
                return normal.min(kcp_time_diff((*self.kcp).pacing_next, current).max(1) as u32);
            }
        }
        normal
    }

    pub fn send(&mut self, data: &[u8]) -> Result<usize, Error> {
        let ret = unsafe { ikcp_send(self.kcp, data.as_ptr() as *const _, data.len() as _) };
        if ret < 0 {
            Err(anyhow::anyhow!("send failed, return: {}", ret).into())
        } else {
            Ok(ret as usize)
        }
    }

    pub fn flush(&mut self) {
        if !self.reserve_flush() { return; }
        let current = self.now.elapsed().as_millis() as IUINT32;
        unsafe {
            (*self.kcp).current = current;
            if (*self.kcp).updated == 0 {
                (*self.kcp).updated = 1;
                (*self.kcp).ts_flush = current.wrapping_add((*self.kcp).interval);
            }
            ikcp_flush(self.kcp);
        }
        self.release_flush();
    }

    pub fn peeksize(&self) -> i32 {
        unsafe { ikcp_peeksize(self.kcp) }
    }

    pub fn recv(&mut self, buf: &mut BytesMut) -> Result<(), Error> {
        let ret = unsafe { ikcp_recv(self.kcp, buf.as_mut_ptr() as *mut _, buf.capacity() as _) };
        if ret < 0 {
            Err(anyhow::anyhow!("recv failed, return: {}", ret).into())
        } else {
            unsafe {
                buf.set_len(ret as usize);
            }
            Ok(())
        }
    }

    pub fn waitsnd(&self) -> i32 {
        unsafe { ikcp_waitsnd(self.kcp) }
    }

    /// True unsent segment queue depth (`nsnd_que`), excluding packets already in flight
    /// (`nsnd_buf`) so healthy BDP bursts never trigger false send-backpressure.
    pub fn snd_que_len(&self) -> usize {
        unsafe { (*self.kcp).nsnd_que as usize }
    }

    pub fn pending_bytes(&self) -> (usize, usize) {
        unsafe {
            (ikcp_pendingbytes(self.kcp, 0).min(usize::MAX as u64) as usize,
             ikcp_pendingbytes(self.kcp, 1).min(usize::MAX as u64) as usize)
        }
    }

    pub fn pacing_burst_bytes(&self) -> usize { unsafe { (*self.kcp).pacing_burst as usize } }

    pub fn pacing_bytes_per_second(&self) -> u32 {
        unsafe { (*self.kcp).pacing_bps }
    }

    pub fn srtt_ms(&self) -> u32 {
        unsafe { (*self.kcp).rx_srtt.max(0) as u32 }
    }

    pub fn cwnd(&self) -> u32 {
        unsafe { (*self.kcp).cwnd }
    }

    pub fn sendwnd(&self) -> i32 {
        // KCP's actual window (IKCP_WND_SND = 32 when unset), not the raw config
        // value: ikcp_wndsize silently ignores non-positive values and keeps its
        // default, so echoing the config would let sndwnd Some(-1)/Some(0) make
        // the flow-control comparison `waitsnd() > 2 * sendwnd()` permanently
        // true and stall sending forever.
        unsafe { (*self.kcp).snd_wnd as i32 }
    }

    fn handle_output_callback(&self, buf: BytesMut) -> Result<(), Error> {
        if let Some(output_cb) = self.output_cb.as_ref() {
            output_cb(self.config.conv, buf)
        } else {
            Err(anyhow::anyhow!("no output callback set").into())
        }
    }

    pub fn max_chunk_size(&self) -> usize {
        // https://github.com/skywind3000/kcp/blob/f4f3a89cc632647dabdcb146932d2afd5591e62e/ikcp.c#L512
        // https://github.com/skywind3000/kcp/issues/428
        const IKCP_WND_RCV: u32 = 128; // kcp uses IKCP_WND_RCV -1 as the max count of mss
        const MIN_CHUNK_SIZE: usize = 1024;
        let mss = unsafe { (*self.kcp).mss };
        let sndwnd = unsafe { (*self.kcp).snd_wnd };
        let rcvwnd = unsafe { (*self.kcp).rcv_wnd };
        let max_count = std::cmp::min(IKCP_WND_RCV - 1, std::cmp::min(sndwnd, rcvwnd));
        let truncate_size = (max_count as usize) * (mss as usize);
        truncate_size.max(MIN_CHUNK_SIZE)
    }

    fn apply_config(&mut self) -> Result<(), Error> {
        unsafe {
            let ret = ikcp_setmtu(self.kcp, self.config.mtu.unwrap_or(MTU_SIZE));
            if ret < 0 {
                return Err(anyhow::anyhow!("setmtu failed, return: {}", ret).into());
            }

            let ret = ikcp_wndsize(
                self.kcp,
                self.config.sndwnd.unwrap_or(-1),
                self.config.rcvwnd.unwrap_or(-1),
            );
            if ret < 0 {
                return Err(anyhow::anyhow!("wndsize failed, return: {}", ret).into());
            }

            let ret = ikcp_nodelay(
                self.kcp,
                self.config.nodelay.unwrap_or(-1),
                self.config.interval.unwrap_or(-1),
                self.config.resend.unwrap_or(-1),
                self.config.nc.unwrap_or(-1),
            );
            if ret < 0 {
                return Err(anyhow::anyhow!("nodelay failed, return: {}", ret).into());
            }

            if let Some(interval) = self.config.interval {
                if interval > 0 {
                    (*self.kcp).interval = interval as _;
                }
            }

            if let Some(minrto) = self.config.minrto {
                if minrto > 0 {
                    (*self.kcp).rx_minrto = minrto as _;
                }
            }

            if self.config.relay_pacing {
                let overhead = 70;
                let burst = 2 * ((*self.kcp).mtu + overhead);
                ikcp_setpacing(self.kcp, 512_000, burst, overhead);
            }

            if self.config.use_relay_cc {
                // Start RTO at 80 ms instead of KCP's 200 ms default so early tail-packet loss
                // (e.g. an isolated PONG or frame tail before srtt converges) recovers in ~80 ms
                // instead of stalling for 200+ ms.
                (*self.kcp).rx_rto = 80;
                let ret = ikcp_setcc(self.kcp, &POCKETDESK_RELAY_CC_OPS.0);
                if ret < 0 {
                    return Err(anyhow::anyhow!("setcc relay failed, return: {}", ret).into());
                }
            }
        }

        Ok(())
    }
}

impl Drop for Kcp {
    fn drop(&mut self) {
        unsafe {
            ikcp_release(self.kcp);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relay_pacing_bounds_initial_and_catchup_bursts() {
        use std::sync::{Arc, Mutex};
        let mut config = KcpConfig::new_turbo(7);
        config.mtu = Some(1180);
        config.sndwnd = Some(160);
        config.rcvwnd = Some(256);
        config.use_relay_cc = true;
        config.relay_pacing = true;
        let mut kcp = Kcp::new(config).unwrap();
        let packets = Arc::new(Mutex::new(Vec::new()));
        let captured = packets.clone();
        kcp.set_output_cb(Box::new(move |_, data| {
            captured.lock().unwrap().push(data);
            Ok(())
        }));
        let data = vec![1; 128 * (1180 - 24)];
        for chunk in data.chunks(kcp.max_chunk_size()) { kcp.send(chunk).unwrap(); }
        unsafe { ikcp_update(kcp.kcp, 0); }
        assert_eq!(packets.lock().unwrap().len(), 2);
        assert_eq!(kcp.snd_que_len(), 126);
        unsafe { ikcp_update(kcp.kcp, 20_000); }
        assert_eq!(packets.lock().unwrap().len(), 4, "a late timer cannot replenish more than one burst");
        assert_eq!(kcp.snd_que_len(), 126, "only the two transmitted segments are retransmitted");
    }

    #[test]
    fn acknowledgements_and_probes_wait_for_the_shared_wire_credit() {
        use std::sync::{Arc, Mutex};
        let mut config = KcpConfig::new_turbo(7);
        config.mtu = Some(1180);
        config.relay_pacing = true;
        let mut kcp = Kcp::new(config).unwrap();
        let packets = Arc::new(Mutex::new(Vec::new()));
        let captured = packets.clone();
        kcp.set_output_cb(Box::new(move |_, bytes| { captured.lock().unwrap().push(bytes); Ok(()) }));
        let mut push = Vec::new();
        push.extend_from_slice(&7u32.to_le_bytes());
        push.extend_from_slice(&[81, 0]); // PUSH, last fragment
        push.extend_from_slice(&256u16.to_le_bytes());
        push.extend_from_slice(&100u32.to_le_bytes());
        push.extend_from_slice(&0u32.to_le_bytes());
        push.extend_from_slice(&0u32.to_le_bytes());
        push.extend_from_slice(&1u32.to_le_bytes());
        push.push(1);
        kcp.handle_input(&push).unwrap();
        unsafe {
            (*kcp.kcp).updated = 1;
            (*kcp.kcp).current = 100;
            (*kcp.kcp).pacing_last = 100;
            (*kcp.kcp).pacing_tokens = 0;
            (*kcp.kcp).probe = 3;
            ikcp_flush(kcp.kcp);
            assert!(packets.lock().unwrap().is_empty());
            assert_eq!((*kcp.kcp).ackcount, 1);
            assert_eq!((*kcp.kcp).probe, 3);
            (*kcp.kcp).current = 110;
            ikcp_flush(kcp.kcp);
            assert_eq!((*kcp.kcp).ackcount, 0);
            assert_eq!((*kcp.kcp).probe, 0);
        }
        assert!(!packets.lock().unwrap().is_empty());
    }

    #[test]
    fn ack_backlog_and_data_never_exceed_the_same_two_packet_burst() {
        use std::sync::{Arc, Mutex};
        let mut config = KcpConfig::new_turbo(7);
        config.mtu = Some(1180);
        config.relay_pacing = true;
        let mut kcp = Kcp::new(config).unwrap();
        let packets = Arc::new(Mutex::new(Vec::new()));
        let captured = packets.clone();
        kcp.set_output_cb(Box::new(move |_, bytes| { captured.lock().unwrap().push(bytes); Ok(()) }));
        for sequence in 0..64u32 {
            let mut push = Vec::new();
            push.extend_from_slice(&7u32.to_le_bytes());
            push.extend_from_slice(&[81, 0]);
            push.extend_from_slice(&256u16.to_le_bytes());
            push.extend_from_slice(&0u32.to_le_bytes());
            push.extend_from_slice(&sequence.to_le_bytes());
            push.extend_from_slice(&0u32.to_le_bytes());
            push.extend_from_slice(&1u32.to_le_bytes());
            push.push(1);
            kcp.handle_input(&push).unwrap();
        }
        for _ in 0..128 { kcp.send(&vec![1; 1156]).unwrap(); }
        unsafe { ikcp_update(kcp.kcp, 0); }
        let wire: usize = packets.lock().unwrap().iter().map(|packet| packet.len() + 70).sum();
        assert!(wire <= 2500, "ACKs and payload must share the two-full-wire-packet burst: {wire}");
        let before = packets.lock().unwrap().len();
        unsafe { ikcp_flush(kcp.kcp); }
        assert_eq!(packets.lock().unwrap().len(), before, "same-timestamp flush has no new credit");
    }

    #[test]
    fn relay_congestion_requires_distinct_rtt_epochs() {
        let mut config = KcpConfig::new_turbo(7);
        config.use_relay_cc = true;
        let kcp = Kcp::new(config).unwrap();
        unsafe {
            let state = &mut *((*kcp.kcp).congest as *mut RelayCcState);
            state.min_rtt_ms = 40;
            state.window_min_rtt_ms = 40;
            (*kcp.kcp).rx_srtt = 100;
            (*kcp.kcp).cwnd = 100;
            (*kcp.kcp).current = 100;
            for _ in 0..10 { relay_cc_on_ack(kcp.kcp, 1, 0); }
            assert_eq!(kcp.cwnd(), 100);
            (*kcp.kcp).current = 140;
            relay_cc_on_ack(kcp.kcp, 1, 0);
            (*kcp.kcp).current = 180;
            relay_cc_on_ack(kcp.kcp, 1, 0);
            assert!(kcp.cwnd() < 100);
        }
    }

    #[test]
    fn reset_congestion_control_uses_builtin_algorithm() {
        let mut kcp = Kcp::new(KcpConfig::new(1)).unwrap();

        kcp.reset_congestion_control().unwrap();
    }

    #[test]
    fn sendwnd_reports_the_effective_window() {
        // ikcp_wndsize accepts non-positive values as "keep the default", so a
        // factory config of Some(-1)/Some(0) passes apply_config while KCP runs
        // on IKCP_WND_SND = 32. sendwnd() must report what KCP actually uses:
        // echoing the raw config made `waitsnd() > 2 * sendwnd()` permanently
        // true and stalled sending forever.
        for bad in [Some(-1), Some(0), None] {
            let mut config = KcpConfig::new_turbo(1);
            config.sndwnd = bad;
            let kcp = Kcp::new(config).expect("non-positive sndwnd is accepted");
            assert_eq!(kcp.sendwnd(), 32, "effective default for {bad:?}");
            assert!(
                kcp.waitsnd() <= 2 * kcp.sendwnd(),
                "flow control must be satisfiable on an idle conn ({bad:?})"
            );
        }

        let mut config = KcpConfig::new_turbo(1);
        config.sndwnd = Some(1024);
        assert_eq!(Kcp::new(config).unwrap().sendwnd(), 1024);

        // Extreme factory value: ikcp_wndsize accepts it, and the flow-control
        // comparison must still be satisfiable - `2 * sendwnd()` would wrap
        // negative (or panic under overflow checks) without saturation.
        let mut config = KcpConfig::new_turbo(1);
        config.sndwnd = Some(i32::MAX);
        let kcp = Kcp::new(config).unwrap();
        assert_eq!(kcp.sendwnd(), i32::MAX);
        assert!(kcp.waitsnd() <= kcp.sendwnd().saturating_mul(2));
    }
}
