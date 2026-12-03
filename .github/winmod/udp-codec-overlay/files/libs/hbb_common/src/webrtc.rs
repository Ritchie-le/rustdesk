//! WebRTC transport for RustDesk streams.
//!
//! # Bumping the webrtc crate
//!
//! This module depends on webrtc-rs internals its public API does not promise. Re-verify each
//! against the new sources (last checked: webrtc 0.13, -data 0.11, -sctp 0.12), then run
//! `cargo test --features webrtc webrtc::tests`.
//!
//! - `DataChannel::write` parks on a full PendingQueue instead of buffering without bound.
//! - SCTP max message size is 65536: `MAX_FRAGMENT_PAYLOAD` + 1 must stay below it.
//! - `read_sctp` does not await after dequeuing, so a dropped `next()` cannot lose a fragment.
//! - `detach()` is an idempotent Arc clone that does not close on drop.
//! - `on_*` handlers live in the pc: one holding a strong `Arc<RTCPeerConnection>` leaks it.
//! - `close()` latches `is_closed` before its first await, so a cancelled close is unretryable.
//! - `Disconnected` is transient; only `Failed`/`Closed` are terminal.
//! - `RTCIceCandidatePair`'s `Display` layout — `is_relayed()` parses it because 0.13 keeps the
//!   candidates private. 0.17+ exposes them; switch and delete the parse.

use std::collections::HashMap;
use std::io::{Error, ErrorKind};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use webrtc::api::setting_engine::SettingEngine;
use webrtc::api::APIBuilder;
use webrtc::data::data_channel::DataChannel as DetachedDataChannel;
use webrtc::data_channel::RTCDataChannel;
use webrtc::ice::mdns::MulticastDnsMode;
use webrtc::ice_transport::ice_candidate::RTCIceCandidateInit;
use webrtc::ice_transport::ice_candidate_type::RTCIceCandidateType;
use webrtc::ice_transport::ice_server::RTCIceServer;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::peer_connection::peer_connection_state::RTCPeerConnectionState;
use webrtc::peer_connection::policy::ice_transport_policy::RTCIceTransportPolicy;
use webrtc::peer_connection::sdp::sdp_type::RTCSdpType;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::peer_connection::RTCPeerConnection;

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use percent_encoding::percent_decode_str;
use tokio::sync::{mpsc, watch, Mutex, Semaphore};
use tokio::time::{timeout, timeout_at, Instant};
use url::Url;

use crate::config;
use crate::protobuf::Message;
use crate::rx_probe::RxProbe;
use crate::sodiumoxide::crypto::secretbox::Key;
use crate::ResultType;

/// Compile-time proof that `hbb_common` linked against PocketDesk's vendored `webrtc-ice`.
/// If Cargo ever resolves upstream/crates.io `webrtc-ice`, compilation fails immediately.
pub const POCKETDESK_WEBRTC_SINGLE_BASE_ICE: bool = webrtc::ice::POCKETDESK_SINGLE_BASE_ICE;
pub const POCKETDESK_WEBRTC_PERSISTENT_BASE_POOL: bool =
    webrtc::ice::POCKETDESK_PERSISTENT_BASE_POOL;

pub use webrtc::ice::persistent_base::{
    peek_retained_winner, purge_retained_winner, set_retained_winner_ttl_for_test,
    BaseObservationRecord, PersistentBaseDispatchStats, RetainedWinnerMeta,
};

/// Session-scoped pool retaining OS UDP base sockets across foreground->background handoff
/// and background ICE upgrade rounds.
/// Dropping this handle unregisters the pool and closes every remaining unpromoted OS UDP socket.
pub struct PersistentIceBasePool {
    net: Arc<webrtc::util::vnet::net::Net>,
    guard: webrtc::ice::persistent_base::PersistentBasePoolGuard,
}

impl PersistentIceBasePool {
    pub fn new() -> Self {
        let net = Arc::new(webrtc::util::vnet::net::Net::new(None));
        let guard = webrtc::ice::persistent_base::register_session_pool(&net);
        Self { net, guard }
    }

    pub(crate) fn net(&self) -> Arc<webrtc::util::vnet::net::Net> {
        Arc::clone(&self.net)
    }

    pub fn promote_winner(&self, local_addr: SocketAddr) -> Option<u64> {
        self.guard.promote_winner(local_addr)
    }

    pub fn promote_winner_retainable(
        &self,
        local_addr: SocketAddr,
        peer_key: String,
        role: String,
        remote_addr: SocketAddr,
        local_net_gen: u64,
    ) -> Option<(u64, Arc<AtomicBool>)> {
        self.guard.promote_winner_retainable(
            local_addr,
            peer_key,
            role,
            remote_addr,
            local_net_gen,
        )
    }

    pub fn claim_retained_winner_into_pool(
        &self,
        peer_key: &str,
        role: &str,
        expected_local: Option<SocketAddr>,
        expected_remote: Option<SocketAddr>,
        current_local_net_gen: u64,
    ) -> Option<RetainedWinnerMeta> {
        self.guard.claim_retained_winner_into_pool(
            peer_key,
            role,
            expected_local,
            expected_remote,
            current_local_net_gen,
        )
    }

    pub async fn detach_all_leases_and_wait_quiesce(&self) {
        self.guard.detach_all_leases_and_wait_quiesce().await;
    }

    pub fn set_ice_gen(&self, gen: u32) {
        self.guard.set_ice_gen(gen);
    }

    pub fn observations_snapshot(&self) -> Vec<BaseObservationRecord> {
        self.guard.observations_snapshot()
    }

    pub async fn pause_and_drain_base(&self, sock_id: u64, frozen_target: SocketAddr) -> bool {
        self.guard.pause_and_drain_base(sock_id, frozen_target).await
    }

    pub fn resume_base_tx(&self, sock_id: u64) {
        self.guard.resume_base_tx(sock_id);
    }

    pub async fn send_frozen_probe_on_base(
        &self,
        sock_id: u64,
        target: SocketAddr,
    ) -> Option<(bool, u64)> {
        self.guard.send_frozen_probe_on_base(sock_id, target).await
    }

    pub fn first_auth_rx_info(&self) -> Option<(u64, Option<SocketAddr>)> {
        self.guard.first_auth_rx_info()
    }

    pub fn active_sockets(&self) -> Vec<(u64, SocketAddr)> {
        self.guard.active_sockets()
    }

    pub fn stale_packets_dropped(&self) -> u64 {
        self.guard.stale_packets_dropped()
    }

    pub fn dispatch_stats(&self) -> webrtc::ice::persistent_base::PersistentBaseDispatchStats {
        self.guard.dispatch_stats()
    }

    pub fn set_checking_timeout(&self, timeout: Option<Duration>) {
        self.guard.set_checking_timeout(timeout);
    }

    pub async fn refresh_srflx_now(&self) -> usize {
        self.guard.refresh_srflx_now().await
    }

    pub async fn refresh_srflx_cancellable(
        &self,
        cancel_rx: &mut tokio::sync::watch::Receiver<bool>,
    ) -> usize {
        self.guard.refresh_srflx_cancellable(cancel_rx).await
    }

    pub async fn send_layer1_punch_batch(&self, targets: Vec<SocketAddr>) -> usize {
        self.guard.send_layer1_punch_batch(targets).await
    }
}

/// Deterministic local physical-network generation fingerprint (64-bit FNV-1a).
/// Compared strictly against the SAME host's own previous `local_net_gen` on foreground->background
/// handoff and 20s fast-reconnect claims.
pub fn current_local_net_gen() -> u64 {
    let mut v4s = webrtc::util::vnet::net::list_physical_v4_addrs();
    v4s.sort_unstable();
    v4s.dedup();
    let has_v6 = webrtc::util::vnet::net::has_physical_ipv6_gua();
    let mut h: u64 = 0xcbf29ce484222325;
    for ip in v4s {
        for b in ip.octets() {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
    }
    h ^= if has_v6 { 1u64 } else { 0u64 };
    h = h.wrapping_mul(0x100000001b3);
    h
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AttemptRole {
    Controller,
    Controlled,
}

const MAX_FOREGROUND_ATTEMPTS: usize = 16;
const FOREGROUND_ATTEMPT_TTL: Duration = Duration::from_secs(45);

struct ForegroundAttemptEntry {
    bound_peer_id: Option<String>,
    local_net_gen: u64,
    created_at: Instant,
    pool: Arc<PersistentIceBasePool>,
    fg_stream: Option<WebRTCStream>,
}

static FG_ATTEMPT_POOLS: std::sync::OnceLock<
    std::sync::Mutex<HashMap<(String, AttemptRole), ForegroundAttemptEntry>>,
> = std::sync::OnceLock::new();

fn fg_attempt_pools(
) -> &'static std::sync::Mutex<HashMap<(String, AttemptRole), ForegroundAttemptEntry>> {
    FG_ATTEMPT_POOLS.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

pub fn generate_attempt_id() -> String {
    let bytes: [u8; 16] = rand::random();
    let mut out = String::with_capacity(32);
    for b in bytes {
        out.push_str(&format!("{:02x}", b));
    }
    out
}

fn prune_expired_fg_attempts(map: &mut HashMap<(String, AttemptRole), ForegroundAttemptEntry>) {
    map.retain(|_, v| v.created_at.elapsed() < FOREGROUND_ATTEMPT_TTL);
    while map.len() >= MAX_FOREGROUND_ATTEMPTS {
        if let Some(oldest_key) = map
            .iter()
            .min_by_key(|(_, v)| v.created_at)
            .map(|(k, _)| k.clone())
        {
            map.remove(&oldest_key);
        } else {
            break;
        }
    }
}

/// Register a foreground WebRTC attempt's `PersistentIceBasePool` for handoff to the
/// authenticated background upgrader of the SAME attempt.
pub fn register_foreground_attempt(
    attempt_id: String,
    role: AttemptRole,
    bound_peer_id: Option<String>,
    pool: Arc<PersistentIceBasePool>,
    fg_stream: Option<WebRTCStream>,
) -> u64 {
    let local_net_gen = current_local_net_gen();
    let mut map = match fg_attempt_pools().lock() {
        Ok(g) => g,
        Err(e) => e.into_inner(),
    };
    prune_expired_fg_attempts(&mut map);
    map.insert(
        (attempt_id, role),
        ForegroundAttemptEntry {
            bound_peer_id,
            local_net_gen,
            created_at: Instant::now(),
            pool,
            fg_stream,
        },
    );
    local_net_gen
}

/// Look up or create the controlled-side foreground pool for `attempt_id` so duplicate
/// `PunchHole` offers for the same foreground attempt share ONE pool and never rebind sockets.
pub fn get_or_create_controlled_fg_pool(attempt_id: &str) -> (Arc<PersistentIceBasePool>, u64) {
    let mut map = match fg_attempt_pools().lock() {
        Ok(g) => g,
        Err(e) => e.into_inner(),
    };
    prune_expired_fg_attempts(&mut map);
    let key = (attempt_id.to_owned(), AttemptRole::Controlled);
    if let Some(existing) = map.get(&key) {
        return (Arc::clone(&existing.pool), existing.local_net_gen);
    }
    let pool = Arc::new(PersistentIceBasePool::new());
    let local_net_gen = current_local_net_gen();
    map.insert(
        key,
        ForegroundAttemptEntry {
            bound_peer_id: None,
            local_net_gen,
            created_at: Instant::now(),
            pool: Arc::clone(&pool),
            fg_stream: None,
        },
    );
    (pool, local_net_gen)
}

/// Attach the foreground `WebRTCStream` handle to an already-registered attempt so claiming
/// can deterministically close/quiesce foreground ICE before handing over the pool.
pub fn attach_foreground_stream_to_attempt(
    attempt_id: &str,
    role: AttemptRole,
    fg_stream: WebRTCStream,
) {
    let mut map = match fg_attempt_pools().lock() {
        Ok(g) => g,
        Err(e) => e.into_inner(),
    };
    if let Some(entry) = map.get_mut(&(attempt_id.to_owned(), role)) {
        entry.fg_stream = Some(fg_stream);
    }
}

/// Revoke a foreground attempt entry (e.g. foreground WebRTC won directly or session cancelled).
pub fn revoke_foreground_attempt(attempt_id: &str, role: AttemptRole) -> bool {
    let mut map = match fg_attempt_pools().lock() {
        Ok(g) => g,
        Err(e) => e.into_inner(),
    };
    map.remove(&(attempt_id.to_owned(), role)).is_some()
}

/// Promote a winning foreground WebRTC stream's OS UDP socket out of its attempt pool and remove
/// the attempt from the handoff registry so background never claims it.
pub fn promote_and_revoke_foreground_winner(
    attempt_id: &str,
    role: AttemptRole,
    local_base_addr: Option<SocketAddr>,
    retain_meta: Option<(String, SocketAddr)>,
) -> Option<(u64, Option<Arc<AtomicBool>>)> {
    let entry = {
        let mut map = match fg_attempt_pools().lock() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        map.remove(&(attempt_id.to_owned(), role))
    }?;
    let local = local_base_addr?;
    if let Some((peer_key, remote_addr)) = retain_meta {
        let role_str = match role {
            AttemptRole::Controller => "controller",
            AttemptRole::Controlled => "controlled",
        };
        entry
            .pool
            .promote_winner_retainable(
                local,
                peer_key,
                role_str.to_owned(),
                remote_addr,
                entry.local_net_gen,
            )
            .map(|(sid, armed)| (sid, Some(armed)))
    } else {
        entry.pool.promote_winner(local).map(|sid| (sid, None))
    }
}

/// Claim a foreground attempt's `PersistentIceBasePool` for the authenticated background upgrader.
/// Strictly verifies:
/// 1. `attempt_id` exists and is within TTL (single-claim atomic removal).
/// 2. If `bound_peer_id` was recorded, it matches `authenticated_peer_id`.
/// 3. THIS host's `local_net_gen` matches `current_local_net_gen()`.
/// 4. Ownership barrier: closes foreground `WebRTCStream` and drains/detaches all foreground
///    leases on the pool before returning ownership to the background generation.
pub async fn claim_foreground_attempt(
    attempt_id: &str,
    role: AttemptRole,
    authenticated_peer_id: &str,
) -> std::result::Result<(Arc<PersistentIceBasePool>, u64), &'static str> {
    let now_net_gen = current_local_net_gen();
    let entry = {
        let mut map = match fg_attempt_pools().lock() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        prune_expired_fg_attempts(&mut map);
        let key = (attempt_id.to_owned(), role);
        let Some(peek) = map.get(&key) else {
            return Err("attempt_not_found_or_expired");
        };
        if let Some(ref bound) = peek.bound_peer_id {
            if !bound.is_empty() && !authenticated_peer_id.is_empty() && bound != authenticated_peer_id
            {
                return Err("peer_identity_mismatch");
            }
        }
        if peek.local_net_gen != now_net_gen {
            map.remove(&key);
            return Err("local_net_gen_changed");
        }
        map.remove(&key).ok_or("attempt_already_claimed")?
    };

    if let Some(fg_stream) = entry.fg_stream {
        fg_stream.close_for_handoff().await;
    }
    entry.pool.detach_all_leases_and_wait_quiesce().await;
    Ok((entry.pool, entry.local_net_gen))
}

/// Scoped interface & IP selection policy for WebRTC ICE gathering.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IceInterfacePolicy {
    /// Regular WAN/ID sessions: exclude non-routable virtual bridges and built-in WG adapters.
    DefaultPublic,
    /// User-selected WG / direct-IP path (`LanWgHostOnly`): explicitly permit the route-selected
    /// interface/IP (covering built-in `PocketDeskWG`, renamed WG adapters, and home-gateway
    /// routed LAN interfaces where the peer has no local WG NIC).
    SelectedRoute {
        allowed_ips: Vec<IpAddr>,
        allowed_ifaces: Vec<String>,
    },
}

impl Default for IceInterfacePolicy {
    fn default() -> Self {
        Self::DefaultPublic
    }
}

/// Pure testable interface filter helper.
pub fn should_allow_ice_interface(
    name: &str,
    policy: &IceInterfacePolicy,
    include_loopback: bool,
) -> bool {
    let low = name.to_ascii_lowercase();
    if low.starts_with("lo") || low.contains("loopback") {
        return include_loopback;
    }
    match policy {
        IceInterfacePolicy::DefaultPublic => {
            let blocked_prefixes = [
                "awdl", "llw", "anpi", "ap", "gif", "stf", "bridge", "docker", "veth", "virbr",
                "vmnet", "vboxnet", "utun", "ts0", "zt",
            ];
            if blocked_prefixes.iter().any(|p| low.starts_with(p)) {
                return false;
            }
            let blocked_contains = [
                "vethernet",
                "teredo",
                "isatap",
                "pocketdeskwg",
                "rustdeskwg",
                "tailscale",
                "wintun",
                "zerotier",
                "hamachi",
                "radmin",
                "clash",
                "mihomo",
                "sing-box",
            ];
            !blocked_contains.iter().any(|s| low.contains(s))
        }
        IceInterfacePolicy::SelectedRoute { allowed_ifaces, .. } => {
            if !allowed_ifaces.is_empty() {
                return allowed_ifaces
                    .iter()
                    .any(|a| a.eq_ignore_ascii_case(name));
            }
            // Route IP known but OS interface name could not be resolved: allow real NICs and
            // WG tunnels (including `PocketDeskWG` / renamed adapters) while still rejecting
            // hypervisor/container bridges; `should_allow_ice_ip` enforces exact IP pinning.
            let blocked_prefixes = [
                "awdl", "llw", "anpi", "ap", "gif", "stf", "bridge", "docker", "veth", "virbr",
                "vmnet", "vboxnet",
            ];
            if blocked_prefixes.iter().any(|p| low.starts_with(p)) {
                return false;
            }
            let blocked_contains = ["vethernet", "teredo", "isatap"];
            !blocked_contains.iter().any(|s| low.contains(s))
        }
    }
}

/// Pure testable IP filter helper.
pub fn should_allow_ice_ip(
    ip: IpAddr,
    policy: &IceInterfacePolicy,
    include_loopback: bool,
) -> bool {
    should_allow_ice_ip_with_primary(ip, policy, include_loopback, None)
}

/// PocketDesk v4.7: Exclude link-local, benchmark/TUN (198.18.0.0/15), and overlay/CGNAT
/// (100.64.0.0/10, e.g. Windows Tailscale 100.64.0.9) from `DefaultPublic` WAN ICE while
/// preserving all distinct physical NICs (removing v4.3's same-/24 hard filter so Mac en0+en1
/// both retain their independent WAN egress paths).
pub fn should_allow_ice_ip_with_primary(
    ip: IpAddr,
    policy: &IceInterfacePolicy,
    include_loopback: bool,
    _primary_v4: Option<Ipv4Addr>,
) -> bool {
    if ip.is_loopback() {
        return include_loopback;
    }
    if let IceInterfacePolicy::SelectedRoute { allowed_ips, .. } = policy {
        if !allowed_ips.is_empty() {
            return allowed_ips.contains(&ip);
        }
    }
    match ip {
        IpAddr::V6(v6) => {
            let seg0 = v6.segments()[0];
            (seg0 & 0xffc0) != 0xfe80 && (seg0 & 0xfe00) != 0xfc00
        }
        IpAddr::V4(v4) => {
            let octets = v4.octets();
            if (octets[0] == 169 && octets[1] == 254)
                || (octets[0] == 198 && (octets[1] == 18 || octets[1] == 19))
            {
                return false;
            }
            if matches!(policy, IceInterfacePolicy::DefaultPublic)
                && octets[0] == 100
                && (octets[1] & 0xc0) == 64
            {
                // Tailscale / CGNAT overlay range (100.64.0.0/10): excluded from public WAN ICE
                // to eliminate Windows 10051 send errors; SelectedRoute still permits it explicitly.
                return false;
            }
            true
        }
    }
}

/// Non-blocking OS routing table lookup: binds an unbound UDP socket and calls `connect` to
/// `target_ip:21118` (zero packets sent) to learn the local interface IP the OS selects.
pub fn probe_udp_route_local_ip(target_ip: IpAddr) -> Option<IpAddr> {
    let bind_addr = match target_ip {
        IpAddr::V4(_) => SocketAddr::from(([0, 0, 0, 0], 0)),
        IpAddr::V6(_) => SocketAddr::from(([0u16; 8], 0)),
    };
    let sock = std::net::UdpSocket::bind(bind_addr).ok()?;
    sock.connect(SocketAddr::new(target_ip, 21118)).ok()?;
    let local = sock.local_addr().ok()?.ip();
    if local.is_unspecified() {
        None
    } else {
        Some(local)
    }
}

/// Resolve a `SelectedRoute` ICE policy for one or more route-selected local IPs by inspecting
/// live OS interfaces (handles `PocketDeskWG`, renamed WG adapters, and gateway-routed LAN NICs).
pub async fn build_selected_route_policy(local_ips: Vec<IpAddr>) -> IceInterfacePolicy {
    let mut allowed_ips = Vec::new();
    for ip in local_ips {
        let normalized = match ip {
            IpAddr::V6(v6) => {
                let segs = v6.segments();
                if segs[0..5] == [0, 0, 0, 0, 0] && segs[5] == 0xffff {
                    let b = v6.octets();
                    IpAddr::V4(Ipv4Addr::new(b[12], b[13], b[14], b[15]))
                } else {
                    IpAddr::V6(v6)
                }
            }
            v4 => v4,
        };
        if !normalized.is_unspecified() && !allowed_ips.contains(&normalized) {
            allowed_ips.push(normalized);
        }
    }
    let mut allowed_ifaces = Vec::new();
    if !allowed_ips.is_empty() {
        let net = webrtc::util::vnet::net::Net::new(None);
        let ifaces = net.get_interfaces().await;
        for iface in ifaces {
            let matched = iface.addrs().iter().any(|ipnet| {
                let addr = ipnet.addr();
                allowed_ips.contains(&addr)
            });
            if matched && !allowed_ifaces.iter().any(|n: &String| n.eq_ignore_ascii_case(iface.name())) {
                allowed_ifaces.push(iface.name().to_owned());
            }
        }
    }
    IceInterfacePolicy::SelectedRoute {
        allowed_ips,
        allowed_ifaces,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum WebRTCConnectionState {
    Pending,
    Open,
    Closed(String),
}

/// Lightweight token-bucket micro-pacer for large multi-fragment WebRTC DataChannel writes.
/// Prevents SCTP `cwnd` releases from blasting an entire I-frame back-to-back in 0 ms into
/// cross-WAN / WireGuard queues while letting small control packets (`<= 1024 B`) pass instantly.
struct WebRtcMicroPacer {
    rate_bytes_per_sec: f64,
    burst_cap: f64,
    tokens: f64,
    last_refill: Instant,
}

impl WebRtcMicroPacer {
    fn new() -> Self {
        Self {
            rate_bytes_per_sec: 1_800_000.0, // 14.4 Mbps smooth fragment pacing ceiling
            burst_cap: 16_384.0,             // ~14 SCTP MTU chunks max instant burst
            tokens: 16_384.0,
            last_refill: Instant::now(),
        }
    }

    fn consume(&mut self, bytes: usize, now: Instant) -> Option<Duration> {
        if bytes <= 1024 {
            return None;
        }
        let dt = now.duration_since(self.last_refill).as_secs_f64();
        self.last_refill = now;
        self.tokens = (self.tokens + dt * self.rate_bytes_per_sec).min(self.burst_cap);
        self.tokens -= bytes as f64;
        if self.tokens >= 0.0 {
            None
        } else {
            let deficit_secs = (-self.tokens) / self.rate_bytes_per_sec;
            let wait_us = ((deficit_secs * 1_000_000.0) as u64).min(2_500);
            if wait_us >= 250 {
                Some(Duration::from_micros(wait_us))
            } else {
                None
            }
        }
    }
}

/// Spawn a tiny reader task for the optional dedicated `"ctrl"` DataChannel so small control
/// messages (`TestDelay`, input, cursor, audio) never queue behind large video frames on `"bootstrap"`.
fn spawn_ctrl_dc_reader(
    dc: Arc<DetachedDataChannel>,
    tx: mpsc::Sender<BytesMut>,
    rx_probe: RxProbe,
    max_recv_message: Arc<AtomicUsize>,
    ctrl_open: Arc<AtomicBool>,
) {
    let Some(rt) = WEBRTC_RT.as_ref() else {
        return;
    };
    rt.spawn(async move {
        let mut scratch = vec![0u8; SCRATCH_REFILL];
        let mut acc = BytesMut::new();
        loop {
            let n = match dc.read(&mut scratch[..RECV_BUF_SIZE]).await {
                Ok(n) if n > 0 => n,
                _ => {
                    ctrl_open.store(false, Ordering::Release);
                    break;
                }
            };
            rx_probe.add(n);
            let header = scratch[0];
            let payload = &scratch[1..n];
            let max_msg = max_recv_message.load(Ordering::Relaxed);
            if acc.len().saturating_add(payload.len()) > max_msg {
                acc.clear();
                ctrl_open.store(false, Ordering::Release);
                break;
            }
            match header {
                FRAG_MORE if n > 1 => {
                    acc.extend_from_slice(payload);
                }
                FRAG_END => {
                    let msg = if acc.is_empty() {
                        BytesMut::from(payload)
                    } else {
                        acc.extend_from_slice(payload);
                        std::mem::take(&mut acc)
                    };
                    if tx.send(msg).await.is_err() {
                        break;
                    }
                }
                _ => {
                    acc.clear();
                    ctrl_open.store(false, Ordering::Release);
                    break;
                }
            }
        }
    });
}

/// A shared handle, not an owner: every clone points at the same `pc`, and `SESSIONS` holds one
/// of those clones. Hence no `Drop` — closing per clone would kill a live session as soon as a
/// losing race future is dropped, and closing on the last clone would wait on the very close
/// that evicts the cache entry. Ownership is `OffererGuard` until a connection attempt adopts
/// the stream and `Stream::WebRTC` after; holding one outside those two means closing it by hand.
pub struct WebRTCStream {
    pc: Arc<RTCPeerConnection>,
    stream: Arc<Mutex<Arc<RTCDataChannel>>>,
    state_notify: watch::Receiver<WebRTCConnectionState>,
    local_ice_rx: Arc<StdMutex<Option<mpsc::UnboundedReceiver<String>>>>,
    session_key: String,
    send_timeout: u64,
    // Built with Relay-only ICE policy (force_relay): every selected pair goes through TURN.
    relay_only: bool,
    // Detached data channel, cached after the first `detach()` so send/recv do not re-lock and
    // re-fetch it per message. Shared across clones; `detach()` is idempotent.
    detached: Arc<Mutex<Option<Arc<DetachedDataChannel>>>>,
    // PocketDesk v4.2 (V4): Optional dedicated high-priority control DataChannel ("ctrl")
    // eliminating head-of-line blocking behind 60fps video frames (gracefully falls back to
    // "bootstrap" on older peers that ignore extra channels).
    ctrl_detached: Arc<Mutex<Option<Arc<DetachedDataChannel>>>>,
    ctrl_open: Arc<AtomicBool>,
    ctrl_send_gate: Arc<Semaphore>,
    ctrl_rx: Arc<Mutex<mpsc::Receiver<BytesMut>>>,
    micro_pacer: Arc<StdMutex<WebRtcMicroPacer>>,
    send_monitor: Arc<StdMutex<crate::bytes_codec::ReliableSendMonitor>>,
    // Serialize a complete logical message across clones. Each fragment is a separate SCTP
    // message, so serializing only individual writes would allow two large messages to interleave.
    send_gate: Arc<Semaphore>,
    // Behind the Arc, not in the future, so a cancelled `next()` keeps the partial message.
    // SINGLE READER ONLY: reassembly spans calls and the fragment header carries no length or
    // sequence number, so two readers splice unrelated fragments into one wrong-but-valid message.
    recv_state: Arc<Mutex<RecvState>>,
    // True once the controller has completed the RustDesk identity binding (DTLS fingerprint
    // matched to the signed peer id, via `set_key`). DTLS always encrypts; this flag mirrors TCP's
    // "secured after key exchange" so key-less / unbound WebRTC is not shown as peer-authenticated.
    peer_verified: Arc<AtomicBool>,
    // Whether anyone still wants this pc — see `HandoffState`. Shared by every clone, the
    // `SESSIONS` entry included, because that question is about the pc, not about one handle.
    handoff: Arc<HandoffState>,
    // Taken once at construction: `pc.local_description()` grows with every gathered candidate
    // and this must not (why: `UDP_ENDPOINT_BUDGET`). Shared so cloning the struct stays cheap.
    local_endpoint: Arc<String>,
    // Counts arriving fragments, which `recv_state` cannot answer for: that lock is deliberately
    // held across the whole reassembly (see the field), so a sampler would block on it.
    rx_probe: RxProbe,
    // ICE has stopped hearing from the peer but the connection is not terminal yet. Kept out of
    // `state_notify` on purpose - see where it is set.
    disconnected: Arc<AtomicBool>,
    // The largest message this stream will reassemble, lowered while the peer is unauthenticated.
    // Shared by every clone, the `SESSIONS` entry included, because the receive path runs off a
    // clone and the bound is about the pc, not about one handle.
    max_recv_message: Arc<AtomicUsize>,
    // Tracks remote `typ srflx` IPv4 candidates observed during trickle ICE so the UDP KCP punch
    // engine can probe every discovered WAN egress IP and WebRTC can synthesize sequential-NAT
    // predicted port candidates on the fly.
    remote_srflx: Arc<StdMutex<RemoteSrflxTracker>>,
}

/// Fine-grained NAT behavior discovered by probing 2+ independent STUN servers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NatBehavior {
    Unknown,
    Cone,
    SequentialSymmetric(i16),
    RandomSymmetric,
    MultiIpCgnat,
}

/// Cached local NAT profile across physical NICs.
#[derive(Clone, Debug)]
pub struct NatProfile {
    pub behavior: NatBehavior,
    pub mapped_addrs: Vec<SocketAddr>,
    pub updated_at: std::time::Instant,
}

/// Per-candidate observation carrying its owning local socket (`raddr:rport`) and freshness
/// so cross-socket STUN replies are never conflated into bogus sequential-stride predictions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CandidateObservation {
    pub addr: SocketAddr,
    pub related_addr: Option<SocketAddr>,
    pub observed_at: std::time::Instant,
}

/// Separate real vs predicted candidate counts for clean per-session telemetry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IceCandidateStats {
    pub local_host: usize,
    pub local_srflx: usize,
    pub local_relay: usize,
    pub remote_host: usize,
    pub remote_srflx: usize,
    pub remote_prflx: usize,
    pub remote_relay: usize,
    pub predicted_srflx: usize,
    /// Max number of distinct public IPs observed on a single local base socket (`raddr:rport`).
    /// `>= 2` proves carrier multi-IP random symmetric CGNAT.
    pub local_distinct_srflx_ips_per_base: usize,
    /// Max number of distinct public IPs observed on a single remote base socket (`raddr:rport`).
    pub remote_distinct_srflx_ips_per_base: usize,
}

#[derive(Default)]
struct RemoteSrflxTracker {
    observed: Vec<CandidateObservation>,
    predicted_bases: Vec<(Ipv4Addr, u16)>,
    local_srflx_ips_by_base: std::collections::HashMap<String, Vec<String>>,
    remote_srflx_ips_by_base: std::collections::HashMap<String, Vec<String>>,
    stats: IceCandidateStats,
    subscribers: Vec<mpsc::UnboundedSender<SocketAddr>>,
}

impl RemoteSrflxTracker {
    const MAX_PREDICTED_TOTAL: usize = 6;
    const MAX_PREDICTED_PER_BASE: usize = 3;

    fn record_local_candidate(
        &mut self,
        typ: RTCIceCandidateType,
        address: &str,
        related_address: &str,
        related_port: u16,
    ) {
        match typ {
            RTCIceCandidateType::Host => self.stats.local_host += 1,
            RTCIceCandidateType::Srflx => {
                self.stats.local_srflx += 1;
                if !address.is_empty() && !related_address.is_empty() && related_port > 0 {
                    let base_key = format!("{}:{}", related_address, related_port);
                    let ips = self.local_srflx_ips_by_base.entry(base_key).or_default();
                    if !ips.iter().any(|ip| ip == address) {
                        ips.push(address.to_owned());
                    }
                    if ips.len() > self.stats.local_distinct_srflx_ips_per_base {
                        self.stats.local_distinct_srflx_ips_per_base = ips.len();
                    }
                }
            }
            RTCIceCandidateType::Relay => self.stats.local_relay += 1,
            _ => {}
        }
    }

    fn record_and_predict(&mut self, cand: &RTCIceCandidateInit) -> Vec<RTCIceCandidateInit> {
        let Some((typ, addr, related_addr)) = parse_ice_candidate_meta(&cand.candidate) else {
            return Vec::new();
        };
        match typ {
            "host" => {
                self.stats.remote_host += 1;
                return Vec::new();
            }
            "prflx" => {
                self.stats.remote_prflx += 1;
                return Vec::new();
            }
            "relay" => {
                self.stats.remote_relay += 1;
                return Vec::new();
            }
            "srflx" => {
                self.stats.remote_srflx += 1;
                if let Some(rel) = related_addr {
                    let base_key = rel.to_string();
                    let ip_s = addr.ip().to_string();
                    let ips = self.remote_srflx_ips_by_base.entry(base_key).or_default();
                    if !ips.iter().any(|ip| ip == &ip_s) {
                        ips.push(ip_s);
                    }
                    if ips.len() > self.stats.remote_distinct_srflx_ips_per_base {
                        self.stats.remote_distinct_srflx_ips_per_base = ips.len();
                    }
                }
            }
            _ => return Vec::new(),
        }

        // Only public IPv4 srflx observations are forwarded to the UDP KCP punch engine.
        let SocketAddr::V4(v4) = addr else {
            return Vec::new();
        };
        let ip = *v4.ip();
        let port = v4.port();
        if port == 0
            || ip.is_loopback()
            || ip.is_private()
            || ip.is_link_local()
            || ip.is_unspecified()
        {
            return Vec::new();
        }
        if !self.observed.iter().any(|o| o.addr == addr) {
            self.observed.push(CandidateObservation {
                addr,
                related_addr,
                observed_at: std::time::Instant::now(),
            });
            self.subscribers.retain(|tx| tx.send(addr).is_ok());
        }

        // Step 3 (strict path-owned validation):
        // `webrtc-ice` binds an independent UDP socket per STUN server (`agent_gather.rs:619`),
        // so arrival order of STUN replies from DIFFERENT `raddr:rport` sockets does NOT imply
        // a sequential NAT port stride. Only synthesize predicted candidates when 2+ real srflx
        // observations share the EXACT SAME owning local socket (`related_addr`) on the same
        // public IP with a small, consistent non-zero stride (`1 <= |delta| <= 8`).
        let Some(base_raddr) = related_addr else {
            return Vec::new();
        };
        if port <= 1024 || self.stats.predicted_srflx >= Self::MAX_PREDICTED_TOTAL {
            return Vec::new();
        }
        let same_socket_ports: Vec<u16> = self
            .observed
            .iter()
            .filter_map(|o| match o.addr {
                SocketAddr::V4(s) if *s.ip() == ip && o.related_addr == Some(base_raddr) => {
                    Some(s.port())
                }
                _ => None,
            })
            .collect();
        if same_socket_ports.len() < 2 {
            return Vec::new();
        }
        let mut stride: Option<i16> = None;
        for w in same_socket_ports.windows(2) {
            let d = w[1] as i32 - w[0] as i32;
            if d == 0 || d.abs() > 8 {
                return Vec::new();
            }
            let d16 = d as i16;
            match stride {
                None => stride = Some(d16),
                Some(prev) if prev != d16 => return Vec::new(),
                _ => {}
            }
        }
        let Some(verified_stride) = stride else {
            return Vec::new();
        };
        if self
            .predicted_bases
            .iter()
            .any(|(pip, pport)| *pip == ip && (*pport as i32 - port as i32).abs() <= 8)
        {
            return Vec::new();
        }
        self.predicted_bases.push((ip, port));
        let budget = (Self::MAX_PREDICTED_TOTAL - self.stats.predicted_srflx)
            .min(Self::MAX_PREDICTED_PER_BASE);
        let preds = synthesize_predicted_srflx_candidates(cand, ip, port, verified_stride, budget);
        self.stats.predicted_srflx += preds.len();
        preds
    }

    fn subscribe(&mut self) -> mpsc::UnboundedReceiver<SocketAddr> {
        let (tx, rx) = mpsc::unbounded_channel();
        for obs in &self.observed {
            let _ = tx.send(obs.addr);
        }
        self.subscribers.push(tx);
        rx
    }

    fn stats_snapshot(&self) -> IceCandidateStats {
        self.stats.clone()
    }
}

/// Parse an SDP ICE candidate line into `(typ, addr, optional_raddr)` without logging credentials.
pub fn parse_ice_candidate_meta(line: &str) -> Option<(&str, SocketAddr, Option<SocketAddr>)> {
    let trimmed = line.strip_prefix("a=").unwrap_or(line);
    let body = trimmed.strip_prefix("candidate:").unwrap_or(trimmed);
    let parts: Vec<&str> = body.split_whitespace().collect();
    // Standard RFC 5245 layout:
    // 0:foundation 1:component 2:proto 3:priority 4:ip 5:port 6:"typ" 7:type [raddr IP rport PORT]
    if parts.len() < 8 || !parts[2].eq_ignore_ascii_case("udp") || parts[6] != "typ" {
        return None;
    }
    let ip: IpAddr = parts[4].parse().ok()?;
    let port: u16 = parts[5].parse().ok()?;
    if port == 0 {
        return None;
    }
    let mut raddr_ip: Option<IpAddr> = None;
    let mut rport: Option<u16> = None;
    let mut i = 8;
    while i + 1 < parts.len() {
        match parts[i] {
            "raddr" => {
                raddr_ip = parts[i + 1].parse().ok();
                i += 2;
            }
            "rport" => {
                rport = parts[i + 1].parse().ok();
                i += 2;
            }
            _ => i += 1,
        }
    }
    let related = match (raddr_ip, rport) {
        (Some(rip), Some(rp)) if rp > 0 => Some(SocketAddr::new(rip, rp)),
        _ => None,
    };
    Some((parts[7], SocketAddr::new(ip, port), related))
}

/// Parse an SDP ICE candidate line's IPv4 address & port if it is `typ srflx` (and public).
pub fn parse_srflx_v4_candidate(line: &str) -> Option<SocketAddr> {
    let (typ, addr, _) = parse_ice_candidate_meta(line)?;
    if typ != "srflx" {
        return None;
    }
    let SocketAddr::V4(v4) = addr else {
        return None;
    };
    let ip = *v4.ip();
    if v4.port() == 0
        || ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_unspecified()
    {
        return None;
    }
    Some(addr)
}

/// Synthesize predicted sequential-NAT `srflx` candidates (`port + k*stride`) from a real remote
/// `srflx` candidate init. Uses a distinct foundation suffix and slightly lower priority so real
/// candidates are always preferred first.
pub fn synthesize_predicted_srflx_candidates(
    base: &RTCIceCandidateInit,
    ip: Ipv4Addr,
    port: u16,
    stride: i16,
    count: usize,
) -> Vec<RTCIceCandidateInit> {
    if count == 0 || stride == 0 {
        return Vec::new();
    }
    let trimmed = base.candidate.strip_prefix("a=").unwrap_or(&base.candidate);
    let has_prefix = trimmed.starts_with("candidate:");
    let body = trimmed.strip_prefix("candidate:").unwrap_or(trimmed);
    let parts: Vec<&str> = body.split_whitespace().collect();
    if parts.len() < 8 {
        return Vec::new();
    }
    let base_prio: u32 = parts[3].parse().unwrap_or(1_694_498_815);
    let mut out = Vec::with_capacity(count);
    for step in 1..=(count as i32) {
        let next_port = port as i32 + step * (stride as i32);
        if !(1025..=65535).contains(&next_port) {
            continue;
        }
        let mut cloned: Vec<String> = parts.iter().map(|s| (*s).to_owned()).collect();
        cloned[0] = format!("{}p{}", parts[0], step);
        cloned[3] = base_prio.saturating_sub((step as u32) * 16).to_string();
        cloned[4] = ip.to_string();
        cloned[5] = next_port.to_string();
        let rebuilt = if has_prefix {
            format!("candidate:{}", cloned.join(" "))
        } else {
            cloned.join(" ")
        };
        out.push(RTCIceCandidateInit {
            candidate: rebuilt,
            sdp_mid: base.sdp_mid.clone(),
            sdp_mline_index: base.sdp_mline_index,
            username_fragment: base.username_fragment.clone(),
        });
    }
    out
}

/// Classify NAT behavior from 2+ STUN reflexive addresses collected across independent STUN targets.
pub fn classify_nat_behavior(samples: &[SocketAddr]) -> NatBehavior {
    let v4s: Vec<(Ipv4Addr, u16)> = samples
        .iter()
        .filter_map(|s| match s {
            SocketAddr::V4(v4) if v4.port() > 0 => Some((*v4.ip(), v4.port())),
            _ => None,
        })
        .collect();
    if v4s.len() < 2 {
        return NatBehavior::Unknown;
    }
    let first_ip = v4s[0].0;
    if v4s.iter().any(|(ip, _)| *ip != first_ip) {
        return NatBehavior::MultiIpCgnat;
    }
    let first_port = v4s[0].1;
    if v4s.iter().all(|(_, p)| *p == first_port) {
        return NatBehavior::Cone;
    }
    let mut deltas: Vec<i16> = Vec::new();
    for w in v4s.windows(2) {
        let d = w[1].1 as i32 - w[0].1 as i32;
        if d != 0 && d.abs() <= 16 {
            deltas.push(d as i16);
        } else if d != 0 {
            return NatBehavior::RandomSymmetric;
        }
    }
    if let Some(&d) = deltas.first() {
        NatBehavior::SequentialSymmetric(d)
    } else {
        NatBehavior::RandomSymmetric
    }
}

/// Build a 20-byte RFC 5389 STUN Binding Request.
pub fn build_stun_binding_request(txid: [u8; 12]) -> [u8; 20] {
    let mut req = [0u8; 20];
    req[0] = 0x00;
    req[1] = 0x01; // Binding Request
    req[2] = 0x00;
    req[3] = 0x00; // Length = 0
    req[4..8].copy_from_slice(&0x2112_A442u32.to_be_bytes());
    req[8..20].copy_from_slice(&txid);
    req
}

/// Parse an RFC 5389 STUN Binding Success Response (XOR-MAPPED-ADDRESS / MAPPED-ADDRESS, IPv4).
pub fn parse_stun_mapped_v4(data: &[u8], expected_txid: &[u8; 12]) -> Option<SocketAddr> {
    if data.len() < 20 {
        return None;
    }
    let msg_type = u16::from_be_bytes([data[0], data[1]]);
    let msg_len = u16::from_be_bytes([data[2], data[3]]) as usize;
    let magic = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);
    if msg_type != 0x0101 || magic != 0x2112_A442 || &data[8..20] != expected_txid {
        return None;
    }
    let end = (20 + msg_len).min(data.len());
    let mut i = 20;
    let mut mapped_fallback = None;
    while i + 4 <= end {
        let attr_type = u16::from_be_bytes([data[i], data[i + 1]]);
        let attr_len = u16::from_be_bytes([data[i + 2], data[i + 3]]) as usize;
        let val_start = i + 4;
        let val_end = val_start + attr_len;
        if val_end > end {
            break;
        }
        let val = &data[val_start..val_end];
        if attr_type == 0x0020 && val.len() >= 8 && val[1] == 0x01 {
            // XOR-MAPPED-ADDRESS (IPv4)
            let port = u16::from_be_bytes([val[2], val[3]]) ^ 0x2112;
            let ip_u32 = u32::from_be_bytes([val[4], val[5], val[6], val[7]]) ^ 0x2112_A442;
            return Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::from(ip_u32)), port));
        } else if attr_type == 0x0001 && val.len() >= 8 && val[1] == 0x01 {
            // MAPPED-ADDRESS (IPv4)
            let port = u16::from_be_bytes([val[2], val[3]]);
            let ip_u32 = u32::from_be_bytes([val[4], val[5], val[6], val[7]]);
            mapped_fallback = Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::from(ip_u32)), port));
        }
        i = val_start + ((attr_len + 3) & !3);
    }
    mapped_fallback
}

lazy_static::lazy_static! {
    static ref NAT_PROFILE_CACHE: StdMutex<Option<NatProfile>> = StdMutex::new(None);
}

/// Probe local NAT behavior across 2 independent STUN servers on a physical UDP socket
/// (bypassing TUN/VPN), cached for 60 seconds so repeat connections pay 0ms.
pub async fn probe_nat_profile(primary_stun_host_port: Option<&str>) -> NatProfile {
    const CACHE_TTL: Duration = Duration::from_secs(60);
    if let Ok(guard) = NAT_PROFILE_CACHE.lock() {
        if let Some(cached) = guard.as_ref() {
            if cached.updated_at.elapsed() < CACHE_TTL {
                return cached.clone();
            }
        }
    }
    let mut targets: Vec<String> = Vec::new();
    if let Some(primary) = primary_stun_host_port {
        if !primary.is_empty() {
            targets.push(primary.to_owned());
        }
    }
    targets.push("stun.chat.bilibili.com:3478".to_owned());
    targets.push("stun.cloudflare.com:3478".to_owned());

    let mut resolved: Vec<SocketAddr> = Vec::new();
    for t in &targets {
        if resolved.len() >= 2 {
            break;
        }
        let lookup = timeout(Duration::from_millis(200), tokio::net::lookup_host(t.as_str())).await;
        if let Ok(Ok(addrs)) = lookup {
            if let Some(v4) = addrs.into_iter().find(|a| match a {
                SocketAddr::V4(s) => !crate::webrtc_fake_ip_v4(*s.ip()),
                _ => false,
            }) {
                if !resolved.iter().any(|r| r.ip() == v4.ip()) {
                    resolved.push(v4);
                }
            }
        }
    }
    let mut samples: Vec<SocketAddr> = Vec::new();
    if resolved.len() >= 2 {
        let sock_opt = crate::webrtc_bind_physical_udp_v4(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            0,
        ));
        let sock = match sock_opt {
            Some(s) => Some(s),
            None => tokio::net::UdpSocket::bind("0.0.0.0:0").await.ok(),
        };
        if let Some(sock) = sock {
            let mut txids: Vec<[u8; 12]> = Vec::new();
            let now_ns = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0x55AA_55AA);
            for (idx, dst) in resolved.iter().enumerate() {
                let mut txid = [0u8; 12];
                txid[..8].copy_from_slice(&(now_ns.wrapping_add(idx as u64 + 1)).to_le_bytes());
                txid[8..12].copy_from_slice(&(0x5044_3335u32.wrapping_add(idx as u32)).to_le_bytes());
                let req = build_stun_binding_request(txid);
                let _ = sock.send_to(&req, dst).await;
                txids.push(txid);
            }
            let deadline = Instant::now() + Duration::from_millis(350);
            let mut buf = [0u8; 512];
            let mut matched = vec![false; txids.len()];
            while samples.len() < txids.len() {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    break;
                }
                match timeout(rem, sock.recv_from(&mut buf)).await {
                    Ok(Ok((n, _))) => {
                        for (i, txid) in txids.iter().enumerate() {
                            if !matched[i] {
                                if let Some(mapped) = parse_stun_mapped_v4(&buf[..n], txid) {
                                    matched[i] = true;
                                    samples.push(mapped);
                                    break;
                                }
                            }
                        }
                    }
                    _ => break,
                }
            }
        }
    }
    let behavior = classify_nat_behavior(&samples);
    log::info!(
        "Dual-STUN NAT profile: {:?} (samples: {:?})",
        behavior,
        samples
    );
    let profile = NatProfile {
        behavior,
        mapped_addrs: samples,
        updated_at: std::time::Instant::now(),
    };
    if let Ok(mut guard) = NAT_PROFILE_CACHE.lock() {
        *guard = Some(profile.clone());
    }
    profile
}

/// Probe a single STUN server using a UDP socket explicitly pinned to `nic_ip`.
async fn probe_single_stun_v4_on_nic(
    nic_ip: Ipv4Addr,
    stun_host_port: &str,
    timeout_ms: u64,
) -> Option<SocketAddr> {
    let lookup = timeout(
        Duration::from_millis(timeout_ms.min(400)),
        tokio::net::lookup_host(stun_host_port),
    )
    .await;
    let dst = lookup
        .ok()?
        .ok()?
        .find(|a| match a {
            SocketAddr::V4(s) => !crate::webrtc_fake_ip_v4(*s.ip()),
            _ => false,
        })?;
    let sock = crate::bind_physical_udp_v4(nic_ip)?;
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0x5044_3336);
    let mut txid = [0u8; 12];
    txid[..8].copy_from_slice(&now_ns.to_le_bytes());
    txid[8..12].copy_from_slice(&nic_ip.octets());
    let req = build_stun_binding_request(txid);
    sock.send_to(&req, dst).await.ok()?;
    let mut buf = [0u8; 512];
    let (n, _) = timeout(
        Duration::from_millis(timeout_ms),
        sock.recv_from(&mut buf),
    )
    .await
    .ok()?
    .ok()?;
    parse_stun_mapped_v4(&buf[..n], &txid)
}

/// Whether a pc `new_inner` built is still wanted, shared by every `NewStreamHandoff` handed out
/// for it. `new_inner` caches the pc before its `new()` returns, so the builder's handoff and any
/// number of cache hits are in flight at once; a pc is abandoned only when the last of them is
/// dropped with none adopted, and closing on any single Drop would kill a live caller's session.
#[derive(Default)]
struct HandoffState {
    // Handoffs handed out and neither adopted nor dropped yet. Incremented under the `SESSIONS`
    // lock so a hit that is still arriving cannot be overtaken by the abandon-close below.
    pending: AtomicUsize,
    // Latched by the first `into_inner`: some caller owns the stream, and since `WebRTCStream`
    // has no `Drop` there is nothing that could un-own it. Abandoning any later hit is then a
    // no-op, which is what keeps a cached pc alive across a cancelled caller.
    adopted: AtomicBool,
    // Set under the `SESSIONS` lock once the abandon-close commits, so a hit that locks the map
    // afterwards (eviction only happens later, from the state handler) rejects the entry instead
    // of adopting a pc that is already going away.
    closing: AtomicBool,
}

#[derive(Default)]
struct RecvState {
    // Accumulated payload of the logical message currently being reassembled. Only multi-fragment
    // messages reach it; a message that arrives whole is split straight out of `scratch`.
    acc: BytesMut,
    // Read buffer, refilled in `SCRATCH_REFILL` chunks rather than per read. A whole-message
    // fragment is handed to the caller with `split_to`, which shares this allocation instead of
    // copying, so the buffer is consumed from the front and re-initialized only when what is left
    // can no longer hold one fragment — amortizing that cost over many small messages.
    scratch: BytesMut,
}

// The SCTP data channel's 65536-byte max message size is handled by
// splitting a logical message into fragments carrying a 1-byte header. Fragment payload is kept
// well under the limit so header+payload never reaches the exact-65536 boundary that the
// receiver's reassembly would truncate with data loss.
const MAX_FRAGMENT_PAYLOAD: usize = 60000;
/// Receive scratch size: must be >= 1 (fragment header) + `MAX_FRAGMENT_PAYLOAD` and fit the
/// negotiated SCTP max message size.
const RECV_BUF_SIZE: usize = 64 * 1024;
/// How much read buffer to initialize at a time. Whole messages are split out of it without
/// copying, so it is consumed rather than reused; refilling in chunks spreads the one cost that
/// remains — zeroing — across every small message that fits. Slices handed to the caller keep the
/// whole chunk alive, so this trades a bounded amount of retention for the copy.
const SCRATCH_REFILL: usize = 4 * RECV_BUF_SIZE;
/// Fragment header byte: more fragments follow for this logical message.
const FRAG_MORE: u8 = 1;
/// Fragment header byte: final (or only) fragment of a logical message.
const FRAG_END: u8 = 0;
/// Largest logical message this transport will send or reassemble, and the memory an
/// unauthenticated peer can make a receiver hold. Kept at parity with TCP on purpose: one session
/// moves between both paths, so a transport-specific ceiling would kill it on the other one.
const MAX_RECV_MESSAGE: usize = crate::bytes_codec::MAX_FRAME_LENGTH;
// Multi-ISP CN + Global STUN pool (empirically verified zero-timeout, zero hardcoded user domains).
// PocketDesk v4.1: Includes China Unicom AS4808 (`stun.miwifi.com:3478`) alongside multi-A
// Douyu/Bilibili/HiTV/Twilio/Cloudflare so multi-WAN enterprise routers expose Telecom + Unicom
// + Mobile exits on the exact same live ICE Host base socket (`agent_gather.rs` expands all A records).
static DEFAULT_ICE_SERVERS: [&str; 7] = [
    "stun:stun.miwifi.com:3478",
    "stun:stun.douyucdn.cn:18000",
    "stun:stun.chat.bilibili.com:3478",
    "stun:stun.hitv.com:3478",
    "stun:global.stun.twilio.com:3478",
    "stun:stun.cloudflare.com:443",
    "stun:stun.cloudflare.com:3478",
];

lazy_static::lazy_static! {
    static ref SESSIONS: Arc::<Mutex<HashMap<String, WebRTCStream>>> = Default::default();

    // The process-lifetime runtime that owns ALL WebRTC I/O. A pc's UDP sockets register with
    // the reactor — and its ICE/DTLS/SCTP pump tasks spawn on the runtime — that is current
    // while `new_inner` and the handlers it installs execute; if that were a session's
    // `#[tokio::main]` runtime (dropped the moment io_loop returns), the sockets and pumps
    // would die with it and even a close driven elsewhere would "succeed" without ever putting
    // close_notify on the wire — the peer then waits out ICE decay. So `new()` runs its body
    // here, and detached closes run here too: as independent tasks (a deadline-free `close()`
    // must not head-of-line block other sessions' teardown) that are never cancelled (a close
    // cancelled after `RTCPeerConnection::close` latches `is_closed` is unretryable, stranding
    // the pc in SESSIONS). Data-plane futures (send/recv/close) may be polled from any caller
    // runtime — cross-runtime polling is fine; only the OWNING driver must stay alive. Two
    // workers so one busy session cannot starve the rest. This is the one deliberate exception
    // to AGENTS.md's no-runtime-in-libraries rule: a single lazily-built runtime for I/O whose
    // lifetime exceeds any caller's.
    static ref WEBRTC_RT: Option<tokio::runtime::Runtime> = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("webrtc-io")
        .enable_all()
        .build()
        .map_err(|err| log::error!("failed to build the WebRTC I/O runtime: {}", err))
        .ok();
}

/// Hands a stream from `new_inner` (running detached on `WEBRTC_RT`) back to its `new()`
/// caller. If that caller was cancelled while awaiting, the runtime drops the task's output —
/// this guard — and an unanswered offerer never reaches a terminal ICE state on its own, so
/// without the Drop-close its pc, sockets and pump tasks would sit in SESSIONS forever. Claims
/// are counted in the shared `HandoffState`, so only the last one dropped with the stream still
/// unadopted closes it; a hit another caller is already using is left alone.
struct NewStreamHandoff {
    stream: Option<WebRTCStream>,
}

impl NewStreamHandoff {
    /// Take a claim on `stream`. Call under the `SESSIONS` lock: a claim registered after the map
    /// is unlocked can land behind the abandon-close of the claim that was last outstanding.
    fn claim(stream: WebRTCStream) -> Self {
        stream.handoff.pending.fetch_add(1, Ordering::AcqRel);
        Self {
            stream: Some(stream),
        }
    }

    fn into_inner(mut self) -> Option<WebRTCStream> {
        let stream = self.stream.take()?;
        // Before releasing the claim, or a concurrent Drop can see the count reach zero without
        // seeing that this caller took ownership.
        stream.handoff.adopted.store(true, Ordering::Release);
        stream.handoff.pending.fetch_sub(1, Ordering::AcqRel);
        Some(stream)
    }
}

impl Drop for NewStreamHandoff {
    fn drop(&mut self) {
        if let Some(stream) = self.stream.take() {
            let last = stream.handoff.pending.fetch_sub(1, Ordering::AcqRel) == 1;
            if last && !stream.handoff.adopted.load(Ordering::Acquire) {
                stream.close_if_abandoned();
            }
        }
    }
}

impl Clone for WebRTCStream {
    fn clone(&self) -> Self {
        WebRTCStream {
            pc: self.pc.clone(),
            stream: self.stream.clone(),
            state_notify: self.state_notify.clone(),
            local_ice_rx: self.local_ice_rx.clone(),
            session_key: self.session_key.clone(),
            send_timeout: self.send_timeout,
            relay_only: self.relay_only,
            detached: self.detached.clone(),
            ctrl_detached: self.ctrl_detached.clone(),
            ctrl_open: self.ctrl_open.clone(),
            ctrl_send_gate: self.ctrl_send_gate.clone(),
            ctrl_rx: self.ctrl_rx.clone(),
            micro_pacer: self.micro_pacer.clone(),
            send_monitor: self.send_monitor.clone(),
            send_gate: self.send_gate.clone(),
            recv_state: self.recv_state.clone(),
            peer_verified: self.peer_verified.clone(),
            handoff: self.handoff.clone(),
            local_endpoint: self.local_endpoint.clone(),
            rx_probe: self.rx_probe.clone(),
            disconnected: self.disconnected.clone(),
            max_recv_message: self.max_recv_message.clone(),
            remote_srflx: self.remote_srflx.clone(),
        }
    }
}

impl WebRTCStream {
    #[inline]
    fn get_remote_offer(endpoint: &str) -> ResultType<String> {
        // Ensure the endpoint starts with the "webrtc://" prefix
        if !endpoint.starts_with("webrtc://") {
            return Err(
                Error::new(ErrorKind::InvalidInput, "Invalid WebRTC endpoint format").into(),
            );
        }

        // Extract the Base64-encoded SDP part
        let encoded_sdp = &endpoint["webrtc://".len()..];
        // Decode the Base64 string
        let decoded_bytes = BASE64_STANDARD
            .decode(encoded_sdp)
            .map_err(|_| Error::new(ErrorKind::InvalidInput, "Failed to decode Base64 SDP"))?;
        Ok(String::from_utf8(decoded_bytes).map_err(|_| {
            Error::new(
                ErrorKind::InvalidInput,
                "Failed to convert decoded bytes to UTF-8",
            )
        })?)
    }

    #[inline]
    fn sdp_to_endpoint(sdp: &str) -> String {
        let encoded_sdp = BASE64_STANDARD.encode(sdp);
        format!("webrtc://{}", encoded_sdp)
    }

    // Envelope JSON key carrying the local description's ICE transport policy, alongside the
    // RTCSessionDescription fields (see `local_endpoint`).
    // `'static` spelled out: an elided lifetime here is a warn-by-default future hard error on
    // the 1.75 toolchain CI pins (elided_lifetimes_in_associated_constant).
    const ICE_POLICY_KEY: &'static str = "ice_policy";
    const ICE_POLICY_ALL: &'static str = "all";
    const ATTEMPT_ID_KEY: &'static str = "attempt_id";

    #[inline]
    fn get_key_for_sdp(sdp: &RTCSessionDescription) -> ResultType<String> {
        let binding = sdp.unmarshal()?;
        let Some(fingerprint) = binding.attribute("fingerprint") else {
            // find fingerprint attribute in media descriptions
            for media in &binding.media_descriptions {
                if media.media_name.media != "application" {
                    continue;
                }
                if let Some(fp) = media
                    .attributes
                    .iter()
                    .find(|x| x.key == "fingerprint")
                    .and_then(|x| x.value.clone())
                {
                    return Ok(fp);
                }
            }
            return Err(anyhow::anyhow!("SDP fingerprint attribute not found"));
        };
        Ok(fingerprint.to_string())
    }

    /// Process-local SESSIONS-map key: the DTLS fingerprint prefixed by role. An offerer and an
    /// answerer that share a fingerprint (a single process connecting to its own id) would
    /// otherwise collide, handing the offerer back as the answerer. The wire-level `session_key`
    /// used for ICE-candidate routing stays the bare fingerprint so both peers still match.
    #[inline]
    fn cache_key(fingerprint: &str, is_offerer: bool) -> String {
        format!(
            "{}:{}",
            if is_offerer { "offer" } else { "answer" },
            fingerprint
        )
    }

    /// Reject a data channel from inside `on_data_channel`, where closing it directly does not
    /// work: webrtc-rs runs that handler to completion BEFORE `handle_open` binds the SCTP stream,
    /// so `close()` only flips the ready state and `handle_open` then sets it back to Open.
    fn close_unbound_channel(dc: Arc<RTCDataChannel>) {
        let dc_for_close = dc.clone();
        dc.on_open(Box::new(move || {
            let dc = dc_for_close.clone();
            Box::pin(async move {
                if let Err(err) = dc.close().await {
                    log::debug!("failed to close rejected data channel: {}", err);
                }
            })
        }));
    }

    /// Whether a cached `SESSIONS` entry may be handed to a caller asking for `force_relay`: it
    /// was built for the first caller, so its ICE policy may not match, and the state handler
    /// evicts late enough that dead entries linger. Both the lookup and the insert must use it.
    fn is_reusable_for(&self, force_relay: bool) -> bool {
        self.relay_only == force_relay
            && !self.handoff.closing.load(Ordering::Acquire)
            // ICE has stopped hearing from the peer on this one. Not terminal, so nothing else
            // rejects it, but handing it to a caller that is about to judge liveness starts them
            // off already suspecting a pc they never used.
            && !self.is_disconnected()
            && !matches!(
                *self.state_notify.borrow(),
                WebRTCConnectionState::Closed(_)
            )
    }

    #[inline]
    fn get_key_for_sdp_json(sdp_json: &str) -> ResultType<String> {
        if sdp_json.is_empty() {
            return Ok("".to_string());
        }
        let sdp = serde_json::from_str::<RTCSessionDescription>(sdp_json)?;
        Self::get_key_for_sdp(&sdp)
    }

    fn remove_sessions_for_peer(
        sessions: &mut HashMap<String, WebRTCStream>,
        pc: &Arc<RTCPeerConnection>,
    ) -> Vec<String> {
        let keys: Vec<String> = sessions
            .iter()
            .filter_map(|(key, session)| {
                Arc::ptr_eq(&session.pc, pc).then(|| key.clone())
            })
            .collect();
        for key in &keys {
            sessions.remove(key);
        }
        keys
    }

    #[inline]
    async fn get_key_for_peer(pc: &Arc<RTCPeerConnection>, is_local: bool) -> ResultType<String> {
        let Some(desc) = (match is_local {
            true => pc.local_description().await,
            false => pc.remote_description().await,
        }) else {
            return Err(anyhow::anyhow!("PeerConnection description is not set"));
        };
        Self::get_key_for_sdp(&desc)
    }

    #[inline]
    fn get_ice_server_from_url(url: &str) -> Option<RTCIceServer> {
        let u = Url::parse(url).ok()?;
        if !matches!(u.scheme(), "turn" | "turns" | "stun" | "stuns") {
            return None;
        }
        // Two accepted spellings parse differently: `turn://user:pass@host:port` has an authority
        // and is the only form that can carry credentials, while the RFC 7065 `turn:host:port` is
        // cannot-be-a-base, so `host_str()` is None and the whole `host:port` lands in the path.
        let (host, port) = match u.host_str() {
            Some(host) => (host.to_owned(), u.port().unwrap_or(3478)),
            None => Self::split_host_port(u.path())?,
        };
        if host.is_empty() {
            return None;
        }
        // `Url` hands userinfo back percent-encoded; the TURN server expects the value,
        // so `p%40ss` must reach it as `p@ss` for the long-term credential to verify.
        let username = percent_decode_str(u.username())
            .decode_utf8_lossy()
            .into_owned();
        let credential = percent_decode_str(u.password().unwrap_or_default())
            .decode_utf8_lossy()
            .into_owned();
        // A TURN server without credentials is not merely useless: webrtc-rs validates every
        // configured server in `new_peer_connection`, so one credential-less entry makes EVERY
        // peer connection fail — including plain non-relay ones that never wanted TURN. The
        // RFC 7065 spelling has nowhere to put credentials, so drop such entries here rather
        // than let them poison the whole configuration; `turn://user:pass@host:port` carries them.
        if matches!(u.scheme(), "turn" | "turns") && (username.is_empty() || credential.is_empty())
        {
            log::warn!(
                "Ignoring TURN server without credentials: {}:{}:{} (use {}://user:pass@host:port)",
                u.scheme(),
                host,
                port,
                u.scheme()
            );
            return None;
        }
        Some(RTCIceServer {
            urls: vec![format!("{}:{}:{}", u.scheme(), host, port)],
            username,
            credential,
            ..Default::default()
        })
    }

    /// Split `host[:port]` from an RFC 7065 URL path, defaulting the port. Bracketed IPv6
    /// literals keep their brackets, which is the form webrtc-rs re-parses.
    fn split_host_port(path: &str) -> Option<(String, u16)> {
        let rest = path.split(['?', '#']).next().unwrap_or_default();
        if rest.is_empty() {
            return None;
        }
        if let Some(after_open) = rest.strip_prefix('[') {
            let (host, tail) = after_open.split_once(']')?;
            let port = tail
                .strip_prefix(':')
                .and_then(|p| p.parse().ok())
                .unwrap_or(3478);
            return Some((format!("[{host}]"), port));
        }
        // An unbracketed IPv6 literal has no unambiguous split point — `2001:db8::1` would be cut
        // at its last colon into host `2001:db8:` port `1` — so require the bracketed form for
        // those rather than emit a host webrtc-ice cannot resolve.
        if rest.matches(':').count() > 1 {
            log::warn!("Ignoring ICE server {rest}: bracket IPv6 literals as [addr]:port");
            return None;
        }
        match rest.rsplit_once(':') {
            Some((host, port)) if !host.is_empty() => match port.parse() {
                Ok(port) => Some((host.to_owned(), port)),
                // A port that is present but unusable is a typo, not a host: folding it back in
                // would produce `host:99999:3478`, which webrtc-ice rejects outright — taking
                // every peer connection down with it, not just this server.
                Err(_) => {
                    log::warn!("Ignoring ICE server {rest}: invalid port");
                    None
                }
            },
            _ => Some((rest.to_owned(), 3478)),
        }
    }

    /// Whether the ICE configuration contains a usable TURN server. A Relay-policy peer
    /// connection (force_relay) can only gather relay candidates, so without a TURN server it can
    /// never connect — callers use this to skip building a guaranteed-dead pc.
    pub fn has_turn_server() -> bool {
        // `get_ice_server_from_url` is what makes a bare scheme test sufficient: it drops entries
        // with no host and TURN entries with no credentials, i.e. exactly the ones that would
        // answer `true` here while being unusable — which is worse than answering `false`, since
        // the caller skips its "don't build a guaranteed-dead Relay-only pc" guard on our word.
        Self::get_ice_servers().iter().any(|s| {
            s.urls
                .iter()
                .any(|u| u.starts_with("turn:") || u.starts_with("turns:"))
        })
    }

    #[inline]
    pub fn parse_cc_enabled(raw: &str) -> bool {
        let trimmed = raw.trim();
        !(trimmed.eq_ignore_ascii_case("N")
            || trimmed.eq_ignore_ascii_case("false")
            || trimmed == "0")
    }

    #[inline]
    fn get_cc_enabled() -> bool {
        let k = config::keys::OPTION_ALLOW_WEBRTC_CC;
        Self::parse_cc_enabled(&config::Config::get_option(k))
    }

    /// Real-time WebRTC SCTP pending send backlog `(estimated_packets, bytes)` for
    /// shallow-queue video backpressure and HOL avoidance on WG / direct paths.
    pub fn record_rtt(&self, milliseconds: u32) {
        self.send_monitor.lock().unwrap().rtt(milliseconds);
    }
    pub async fn send_queue_snapshot(&self) -> crate::bytes_codec::SendQueueSnapshot {
        let (_, bytes) = self.pending_send_backlog().await;
        let mut monitor = self.send_monitor.lock().unwrap();
        monitor.buffered(bytes);
        monitor.snapshot(bytes)
    }

    pub async fn pending_send_backlog(&self) -> (usize, usize) {
        let bytes = {
            let detached_guard = self.detached.lock().await;
            if let Some(ref d) = *detached_guard {
                d.buffered_amount()
            } else {
                drop(detached_guard);
                let dc = self.stream.lock().await.clone();
                dc.buffered_amount().await
            }
        };
        let pkts = bytes.saturating_add(1179) / 1180;
        (pkts, bytes)
    }

    #[inline]
    fn get_ice_servers() -> Vec<RTCIceServer> {
        let mut servers = Self::parse_ice_servers(&config::Config::get_option(
            config::keys::OPTION_ICE_SERVERS,
        ));
        // Dynamically prepend first-party rendezvous server STUN (:21116 or configured port)
        // when no user-configured STUN server overrode DEFAULT_ICE_SERVERS.
        if servers
            .first()
            .and_then(|s| s.urls.first())
            .map(String::as_str)
            == Some(DEFAULT_ICE_SERVERS[0])
        {
            if let Some(first_party) = Self::extract_first_party_stun_url(
                &config::Config::get_option("custom-rendezvous-server"),
            ) {
                servers[0].urls.insert(0, first_party);
            }
        }
        servers
    }

    fn extract_first_party_stun_url(custom_rz: &str) -> Option<String> {
        let rz_raw = custom_rz.trim();
        if rz_raw.is_empty() {
            return None;
        }
        let first = rz_raw.split(',').next().unwrap_or("").trim();
        let lower = first.to_ascii_lowercase();
        if lower.starts_with("ws://") || lower.starts_with("wss://") {
            return None;
        }
        let (host, port) = if first.starts_with('[') {
            let end = first.find(']')?;
            let h = &first[..=end];
            let p = first[end + 1..]
                .strip_prefix(':')
                .and_then(|s| s.parse::<u16>().ok())
                .unwrap_or(config::RENDEZVOUS_PORT as u16);
            (h.to_owned(), p)
        } else if let Some((h, p_str)) = first.rsplit_once(':') {
            let p = p_str
                .parse::<u16>()
                .unwrap_or(config::RENDEZVOUS_PORT as u16);
            (h.trim().to_owned(), p)
        } else {
            (first.to_owned(), config::RENDEZVOUS_PORT as u16)
        };
        if host.is_empty()
            || host == "localhost"
            || host == "127.0.0.1"
            || host == "::1"
            || host == "[::1]"
            || port == 0
        {
            return None;
        }
        Some(format!("stun:{host}:{port}"))
    }

    /// The default UDP STUN servers as bare `host:port`, for application-level address probes.
    pub fn default_stun_servers() -> Vec<String> {
        DEFAULT_ICE_SERVERS
            .iter()
            .filter_map(|url| url.strip_prefix("stun:").map(str::to_owned))
            .collect()
    }

    /// Split out from `get_ice_servers` so parsing can be exercised without touching the
    /// process-global, on-disk-persisted option — the tests run in parallel threads of one
    /// process, so a test that rewrote it raced every peer connection another test was building.
    fn parse_ice_servers(cfg: &str) -> Vec<RTCIceServer> {
        let mut ice_servers = Vec::new();
        let mut has_stun = false;

        for url in cfg.split(',').map(str::trim) {
            if let Some(ice_server) = Self::get_ice_server_from_url(url) {
                // Detect STUN in user config
                if ice_server
                    .urls
                    .iter()
                    .any(|u| u.starts_with("stun:") || u.starts_with("stuns:"))
                {
                    has_stun = true;
                }

                ice_servers.push(ice_server);
            }
        }

        // If there is no STUN (either TURN-only or empty config) → prepend defaults
        if !has_stun {
            let urls: Vec<String> = DEFAULT_ICE_SERVERS.iter().map(|s| s.to_string()).collect();
            ice_servers.insert(
                0,
                RTCIceServer {
                    urls,
                    ..Default::default()
                },
            );
        }
        ice_servers
    }

    /// PocketDesk v4.1 (D3): Fast 60ms ICE connectivity check interval (no longer clamped to 200ms).
    const ICE_CHECK_INTERVAL_MS: u64 = 60;

    /// PocketDesk v4.1 (D2/D4): Allow up to 240 binding requests per pair so single-gen 480s
    /// background ICE keeps pairs alive across slow NAT windows (plus RFC 8445 §7.3.1.4 recovery).
    const ICE_MAX_BINDING_REQUESTS: u16 = 240;

    /// Built and driven on `WEBRTC_RT`: every socket and background task the pc creates must
    /// belong to a runtime that outlives the session (see `WEBRTC_RT`). A caller that abandons
    /// this future mid-await leaves the setup task to finish there; the abandoned result then
    /// closes a freshly built pc (and leaves a shared cache hit alone) — see `NewStreamHandoff`.
    pub async fn new(
        remote_endpoint: &str,
        force_relay: bool,
        ms_timeout: u64,
    ) -> ResultType<Self> {
        Self::new_foreground_with_pool(remote_endpoint, force_relay, ms_timeout, None, None).await
    }

    /// Foreground WebRTC constructor optionally backed by an attempt-scoped `PersistentIceBasePool`
    /// and carrying an optional one-time `attempt_id` in the Offer JSON envelope for authenticated
    /// foreground->background socket handoff.
    pub async fn new_foreground_with_pool(
        remote_endpoint: &str,
        force_relay: bool,
        ms_timeout: u64,
        pool: Option<&PersistentIceBasePool>,
        attempt_id: Option<&str>,
    ) -> ResultType<Self> {
        let Some(rt) = WEBRTC_RT.as_ref() else {
            return Err(anyhow::anyhow!("WebRTC I/O runtime unavailable"));
        };
        let remote_endpoint = remote_endpoint.to_owned();
        let vnet = pool.map(|p| p.net());
        let attempt_id = attempt_id.map(|s| s.to_owned());
        rt.spawn(Self::new_inner(
            remote_endpoint,
            force_relay,
            ms_timeout,
            true,
            false,
            false,
            cfg!(test),
            IceInterfacePolicy::DefaultPublic,
            vnet,
            attempt_id,
        ))
        .await
        .map_err(|err| anyhow::anyhow!("WebRTC setup task failed: {}", err))??
        .into_inner()
        .ok_or_else(|| anyhow::anyhow!("WebRTC setup handoff was empty"))
    }

    /// Build an independent, direct-only (STUN-only, no TURN relay servers, bypasses `SESSIONS`
    /// cache) `WebRTCStream` for authenticated in-session background P2P verification and upgrade.
    pub async fn new_direct_only(remote_endpoint: &str, ms_timeout: u64) -> ResultType<Self> {
        Self::new_direct_only_opts(remote_endpoint, ms_timeout, false).await
    }

    /// Direct-only (STUN-only, no TURN) builder with optional loopback enablement for tests.
    #[doc(hidden)]
    pub async fn new_direct_only_opts(
        remote_endpoint: &str,
        ms_timeout: u64,
        include_loopback: bool,
    ) -> ResultType<Self> {
        Self::new_direct_only_with_pool(remote_endpoint, ms_timeout, include_loopback, None).await
    }

    /// Direct-only (STUN-only, no TURN) builder optionally backed by a session-scoped
    /// `PersistentIceBasePool` for cross-round base-socket reuse A/B experiments.
    pub async fn new_direct_only_with_pool(
        remote_endpoint: &str,
        ms_timeout: u64,
        include_loopback: bool,
        pool: Option<&PersistentIceBasePool>,
    ) -> ResultType<Self> {
        let Some(rt) = WEBRTC_RT.as_ref() else {
            return Err(anyhow::anyhow!("WebRTC I/O runtime unavailable"));
        };
        let remote_endpoint = remote_endpoint.to_owned();
        let vnet = pool.map(|p| p.net());
        rt.spawn(Self::new_inner(
            remote_endpoint,
            false,
            ms_timeout,
            false,
            true,
            false,
            include_loopback,
            IceInterfacePolicy::DefaultPublic,
            vnet,
            None,
        ))
        .await
        .map_err(|err| anyhow::anyhow!("WebRTC direct-only setup task failed: {}", err))??
        .into_inner()
        .ok_or_else(|| anyhow::anyhow!("WebRTC direct-only handoff was empty"))
    }

    /// Host-only (zero STUN/TURN servers, LAN/WireGuard direct host candidates only) builder
    /// for instant in-session upgrade of manual-IP / WireGuard direct TCP sessions.
    pub async fn new_host_only_opts(
        remote_endpoint: &str,
        ms_timeout: u64,
        include_loopback: bool,
    ) -> ResultType<Self> {
        Self::new_host_only_with_policy(
            remote_endpoint,
            ms_timeout,
            include_loopback,
            IceInterfacePolicy::DefaultPublic,
        )
        .await
    }

    /// Host-only builder with explicit `IceInterfacePolicy` (e.g. `SelectedRoute` for WG/LAN).
    pub async fn new_host_only_with_policy(
        remote_endpoint: &str,
        ms_timeout: u64,
        include_loopback: bool,
        policy: IceInterfacePolicy,
    ) -> ResultType<Self> {
        let Some(rt) = WEBRTC_RT.as_ref() else {
            return Err(anyhow::anyhow!("WebRTC I/O runtime unavailable"));
        };
        let remote_endpoint = remote_endpoint.to_owned();
        rt.spawn(Self::new_inner(
            remote_endpoint,
            false,
            ms_timeout,
            false,
            true,
            true,
            include_loopback,
            policy,
            None,
            None,
        ))
        .await
        .map_err(|err| anyhow::anyhow!("WebRTC host-only setup task failed: {}", err))??
        .into_inner()
        .ok_or_else(|| anyhow::anyhow!("WebRTC host-only handoff was empty"))
    }

    /// Return only STUN servers (stripping any TURN/TURNS relay servers) for direct-only ICE probes.
    fn get_stun_only_ice_servers() -> Vec<RTCIceServer> {
        let mut servers: Vec<RTCIceServer> = Self::get_ice_servers()
            .into_iter()
            .filter_map(|mut s| {
                s.urls
                    .retain(|u| u.starts_with("stun:") || u.starts_with("stuns:"));
                if s.urls.is_empty() {
                    None
                } else {
                    s.username.clear();
                    s.credential.clear();
                    Some(s)
                }
            })
            .collect();
        if servers.is_empty() {
            servers.push(RTCIceServer {
                urls: DEFAULT_ICE_SERVERS.iter().map(|s| s.to_string()).collect(),
                ..Default::default()
            });
        }
        servers
    }

    async fn new_inner(
        remote_endpoint: String,
        force_relay: bool,
        ms_timeout: u64,
        use_session_cache: bool,
        stun_only: bool,
        host_only: bool,
        include_loopback: bool,
        interface_policy: IceInterfacePolicy,
        persistent_vnet: Option<Arc<webrtc::util::vnet::net::Net>>,
        attempt_id: Option<String>,
    ) -> ResultType<NewStreamHandoff> {
        let _ = (
            POCKETDESK_WEBRTC_SINGLE_BASE_ICE,
            POCKETDESK_WEBRTC_PERSISTENT_BASE_POOL,
        );
        // The endpoint contains a Base64-encoded SDP with host addresses and live ICE
        // credentials. Log only its size so debug logs cannot disclose that information.
        log::debug!(
            "New webrtc stream (remote endpoint: {} bytes, direct_only={}, host_only={}, policy={:?}, pooled_base={})",
            remote_endpoint.len(),
            stun_only,
            host_only,
            interface_policy,
            persistent_vnet.is_some()
        );
        let remote_offer = if remote_endpoint.is_empty() {
            "".into()
        } else {
            Self::get_remote_offer(&remote_endpoint)?
        };

        let mut key = Self::get_key_for_sdp_json(&remote_offer)?;
        let start_local_offer = remote_offer.is_empty();
        if use_session_cache && !key.is_empty() {
            // Claim inside the lock: `close_if_abandoned` commits under it too, so this hit
            // either registers in time to call that close off, or finds the entry already rejected.
            let cached = {
                let sessions_lock = SESSIONS.lock().await;
                match sessions_lock.get(&Self::cache_key(&key, start_local_offer)) {
                    Some(session) if session.is_reusable_for(force_relay) => {
                        Some(NewStreamHandoff::claim(session.clone()))
                    }
                    Some(session) => {
                        log::debug!(
                            "Ignoring cached webrtc peer (relay_only {}, wanted {})",
                            session.relay_only,
                            force_relay
                        );
                        None
                    }
                    None => None,
                }
            };
            if let Some(handoff) = cached {
                log::debug!("Start webrtc with cached peer");
                return Ok(handoff);
            }
        }
        // Create a SettingEngine and enable Detach
        let mut s = SettingEngine::default();
        s.detach_data_channels();
        s.set_ice_multicast_dns_mode(MulticastDnsMode::Disabled);
        s.set_ice_check_interval(Some(Duration::from_millis(Self::ICE_CHECK_INTERVAL_MS)));
        s.set_ice_max_binding_requests(Some(Self::ICE_MAX_BINDING_REQUESTS));
        s.set_srflx_acceptance_min_wait(Some(Duration::from_millis(120)));
        s.set_prflx_acceptance_min_wait(Some(Duration::from_millis(150)));
        s.set_relay_acceptance_min_wait(Some(Duration::from_millis(1800)));
        if include_loopback {
            s.set_include_loopback_candidate(true);
        }

        let has_persistent_vnet = persistent_vnet.is_some();
        if let Some(vnet) = persistent_vnet {
            s.set_vnet(Some(vnet));
        }

        // Upgrade 3A: 仅当物理网卡存在公网 IPv6 (2000::/3) 时启用 Udp6，
        // 避免纯 IPv4 宿主白等 5 秒 Udp6 STUN 超时，同时保留双栈/5G 热点 IPv6 直连优势。
        if !webrtc::util::vnet::net::has_physical_ipv6_gua() {
            s.set_network_types(vec![webrtc::ice::network_type::NetworkType::Udp4]);
        }

        // Upgrade 3B (v3.8): 按 IceInterfacePolicy 区分公网与用户选定 WG/直连路径。
        let policy_for_iface = interface_policy.clone();
        s.set_interface_filter(Box::new(move |name: &str| {
            should_allow_ice_interface(name, &policy_for_iface, include_loopback)
        }));

        let primary_v4 = if matches!(interface_policy, IceInterfacePolicy::DefaultPublic) {
            match probe_udp_route_local_ip(IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1))) {
                Some(IpAddr::V4(v4)) => Some(v4),
                _ => None,
            }
        } else {
            None
        };
        let policy_for_ip = interface_policy;
        s.set_ip_filter(Box::new(move |ip: IpAddr| {
            should_allow_ice_ip_with_primary(ip, &policy_for_ip, include_loopback, primary_v4)
        }));

        // PocketDesk v4.0: Enable WebRTC SCTP congestion control by default to eliminate
        // cross-WAN / WireGuard bufferbloat; explicit `allow-webrtc-congestion-control=N`
        // keeps an A/B rollback toggle.
        let sctp_cc = Self::get_cc_enabled();
        webrtc::sctp::association::set_no_congestion_control(!sctp_cc);
        log::info!(
            "WEBRTC_SCTP_CONFIG sctp_cc={} direct_only={} host_only={} pooled_base={}",
            sctp_cc,
            stun_only,
            host_only,
            has_persistent_vnet
        );

        // Create the API object
        let api = APIBuilder::new().with_setting_engine(s).build();

        // Prepare the configuration, get ICE servers from config
        let config = RTCConfiguration {
            ice_servers: if host_only {
                Vec::new()
            } else if stun_only {
                Self::get_stun_only_ice_servers()
            } else {
                Self::get_ice_servers()
            },
            ice_transport_policy: if force_relay {
                RTCIceTransportPolicy::Relay
            } else {
                RTCIceTransportPolicy::All
            },
            ..Default::default()
        };

        let (notify_tx, notify_rx) = watch::channel(WebRTCConnectionState::Pending);
        let (ice_tx, ice_rx) = mpsc::unbounded_channel::<String>();
        let remote_srflx = Arc::new(StdMutex::new(RemoteSrflxTracker::default()));
        let remote_srflx_for_local = remote_srflx.clone();
        // Create a new RTCPeerConnection
        let pc = Arc::new(api.new_peer_connection(config).await?);
        // Pooled public ICE can refresh mappings after the first gathering pass.
        // For other modes, release the forwarder at gathering completion.
        // The terminal-state handler releases a sender still held by this closure.
        let refreshes_candidates = stun_only && has_persistent_vnet && !host_only;
        let mut local_ice_tx = Some(ice_tx);
        pc.on_ice_candidate(Box::new(move |candidate| {
            let Some(candidate) = candidate else {
                if !refreshes_candidates {
                    local_ice_tx = None;
                }
                return Box::pin(async {});
            };
            let Some(local_ice_tx) = local_ice_tx.clone() else {
                return Box::pin(async {});
            };
            let tracker_ref = remote_srflx_for_local.clone();
            Box::pin(async move {
                if let Ok(mut t) = tracker_ref.lock() {
                    t.record_local_candidate(
                        candidate.typ,
                        &candidate.address,
                        &candidate.related_address,
                        candidate.related_port,
                    );
                }
                if candidate.typ == RTCIceCandidateType::Srflx
                    || candidate.typ == RTCIceCandidateType::Relay
                {
                    log::info!(
                        "WebRTC local ICE candidate gathered: typ={:?} {}:{} raddr={}:{}",
                        candidate.typ,
                        candidate.address,
                        candidate.port,
                        candidate.related_address,
                        candidate.related_port
                    );
                } else {
                    log::debug!(
                        "WebRTC local ICE candidate gathered: typ={:?} {}:{}",
                        candidate.typ,
                        candidate.address,
                        candidate.port
                    );
                }
                match candidate.to_json() {
                    Ok(candidate) => match serde_json::to_string(&candidate) {
                        Ok(candidate_json) => {
                            let _ = local_ice_tx.send(candidate_json);
                        }
                        Err(err) => {
                            log::warn!("failed to serialize local ICE candidate: {}", err);
                        }
                    },
                    Err(err) => {
                        log::warn!("failed to convert local ICE candidate to JSON: {}", err);
                    }
                }
            })
        }));

        let detached: Arc<Mutex<Option<Arc<DetachedDataChannel>>>> = Arc::new(Mutex::new(None));
        let ctrl_detached: Arc<Mutex<Option<Arc<DetachedDataChannel>>>> =
            Arc::new(Mutex::new(None));
        let ctrl_open = Arc::new(AtomicBool::new(false));
        let (ctrl_tx, ctrl_rx) = mpsc::channel::<BytesMut>(128);
        let rx_probe = RxProbe::new();
        let max_recv_message = Arc::new(AtomicUsize::new(MAX_RECV_MESSAGE));

        let bootstrap_dc = if start_local_offer {
            let dc_open_notify = notify_tx.clone();
            // Create a data channel with label "bootstrap"
            let dc = match pc.create_data_channel("bootstrap", None).await {
                Ok(dc) => dc,
                Err(e) => {
                    // Close before propagating: the pc is live and would otherwise leak.
                    pc.close().await.ok();
                    return Err(e.into());
                }
            };
            // PocketDesk v4.2 (C-Win-4): Detach immediately inside `on_open` per webrtc-rs
            // contract so `DetachDataChannels enabled but didn't Detach` never fires on offerers.
            let dc_for_open = dc.clone();
            let detached_for_open = detached.clone();
            dc.on_open(Box::new(move || {
                let dc_for_open = dc_for_open.clone();
                let detached_for_open = detached_for_open.clone();
                let dc_open_notify = dc_open_notify.clone();
                Box::pin(async move {
                    if let Ok(d) = dc_for_open.detach().await {
                        let mut cache = detached_for_open.lock().await;
                        if cache.is_none() {
                            *cache = Some(d);
                        }
                    }
                    log::debug!("Local data channel bootstrap open.");
                    let _ = dc_open_notify.send(WebRTCConnectionState::Open);
                })
            }));
            // PocketDesk v4.2 (V4): Create secondary ordered "ctrl" DataChannel for zero-HOL
            // TestDelay / input / cursor / audio. Older peers safely ignore and close it.
            if let Ok(ctrl_dc) = pc.create_data_channel("ctrl", None).await {
                let ctrl_dc_open = ctrl_dc.clone();
                let ctrl_detached_open = ctrl_detached.clone();
                let ctrl_open_flag = ctrl_open.clone();
                let ctrl_tx_open = ctrl_tx.clone();
                let rx_probe_ctrl = rx_probe.clone();
                let max_msg_ctrl = max_recv_message.clone();
                ctrl_dc.on_open(Box::new(move || {
                    let ctrl_dc_open = ctrl_dc_open.clone();
                    let ctrl_detached_open = ctrl_detached_open.clone();
                    let ctrl_open_flag = ctrl_open_flag.clone();
                    let ctrl_tx_open = ctrl_tx_open.clone();
                    let rx_probe_ctrl = rx_probe_ctrl.clone();
                    let max_msg_ctrl = max_msg_ctrl.clone();
                    Box::pin(async move {
                        if let Ok(d) = ctrl_dc_open.detach().await {
                            {
                                let mut cache = ctrl_detached_open.lock().await;
                                *cache = Some(d.clone());
                            }
                            ctrl_open_flag.store(true, Ordering::Release);
                            spawn_ctrl_dc_reader(
                                d,
                                ctrl_tx_open,
                                rx_probe_ctrl,
                                max_msg_ctrl,
                                ctrl_open_flag,
                            );
                            log::debug!("Local data channel ctrl open (dual-channel active).");
                        }
                    })
                }));
                let ctrl_open_close = ctrl_open.clone();
                ctrl_dc.on_close(Box::new(move || {
                    ctrl_open_close.store(false, Ordering::Release);
                    Box::pin(async {})
                }));
            }
            dc
        } else {
            // Wait for the data channel to be created by the remote peer
            // Here we create a dummy data channel to satisfy the type system
            Arc::new(RTCDataChannel::default())
        };

        let stream = Arc::new(Mutex::new(bootstrap_dc));
        if !start_local_offer {
            // Register data channel creation handling
            let dc_open_notify = notify_tx.clone();
            let stream_for_dc = stream.clone();
            let detached_for_dc = detached.clone();
            let ctrl_detached_for_dc = ctrl_detached.clone();
            let ctrl_open_for_dc = ctrl_open.clone();
            let ctrl_tx_for_dc = ctrl_tx.clone();
            let rx_probe_for_dc = rx_probe.clone();
            let max_msg_for_dc = max_recv_message.clone();
            // The remote may open any number of channels; bind "bootstrap" (first) and optional "ctrl".
            let dc_bound = Arc::new(AtomicBool::new(false));
            let ctrl_bound = Arc::new(AtomicBool::new(false));
            pc.on_data_channel(Box::new(move |dc: Arc<RTCDataChannel>| {
                let d_label = dc.label().to_owned();
                let dc_open_notify2 = dc_open_notify.clone();
                let stream_for_dc_clone = stream_for_dc.clone();
                let detached_for_dc_clone = detached_for_dc.clone();
                let ctrl_detached_clone = ctrl_detached_for_dc.clone();
                let ctrl_open_clone = ctrl_open_for_dc.clone();
                let ctrl_tx_clone = ctrl_tx_for_dc.clone();
                let rx_probe_clone = rx_probe_for_dc.clone();
                let max_msg_clone = max_msg_for_dc.clone();
                let dc_bound = dc_bound.clone();
                let ctrl_bound = ctrl_bound.clone();
                Box::pin(async move {
                    // Reassembly is sound only on an ordered, fully-reliable channel: the fragment
                    // header has no sequence number, so a reorder or a loss silently merges
                    // messages. webrtc-rs takes these from the unauthenticated REMOTE's DCEP OPEN.
                    if !dc.ordered()
                        || dc.max_retransmits().is_some()
                        || dc.max_packet_lifetime().is_some()
                    {
                        log::warn!(
                            "Rejecting WebRTC data channel {}: not ordered and fully reliable",
                            d_label
                        );
                        Self::close_unbound_channel(dc);
                        return;
                    }
                    if d_label == "ctrl" && !ctrl_bound.swap(true, Ordering::SeqCst) {
                        log::debug!("Remote data channel ctrl ready");
                        let ctrl_dc_open = dc.clone();
                        let ctrl_open_close = ctrl_open_clone.clone();
                        dc.on_open(Box::new(move || {
                            let ctrl_dc_open = ctrl_dc_open.clone();
                            let ctrl_detached_clone = ctrl_detached_clone.clone();
                            let ctrl_open_clone = ctrl_open_clone.clone();
                            let ctrl_tx_clone = ctrl_tx_clone.clone();
                            let rx_probe_clone = rx_probe_clone.clone();
                            let max_msg_clone = max_msg_clone.clone();
                            Box::pin(async move {
                                if let Ok(d) = ctrl_dc_open.detach().await {
                                    {
                                        let mut cache = ctrl_detached_clone.lock().await;
                                        *cache = Some(d.clone());
                                    }
                                    ctrl_open_clone.store(true, Ordering::Release);
                                    spawn_ctrl_dc_reader(
                                        d,
                                        ctrl_tx_clone,
                                        rx_probe_clone,
                                        max_msg_clone,
                                        ctrl_open_clone,
                                    );
                                    log::debug!("Remote data channel ctrl open (dual-channel active).");
                                }
                            })
                        }));
                        dc.on_close(Box::new(move || {
                            ctrl_open_close.store(false, Ordering::Release);
                            Box::pin(async {})
                        }));
                        return;
                    }
                    // Bind the first channel only. `detached` caches the first detached handle
                    // for the life of the stream, so rebinding would leave teardown closing a
                    // channel that send/recv no longer use; worse, a second channel's `on_open`
                    // would push Open onto the same watch and re-arm a session already latched
                    // Closed — and that watch gates both `send_bytes_inner` and `next()`.
                    if dc_bound.swap(true, Ordering::SeqCst) {
                        log::warn!("Ignoring extra WebRTC data channel {}", d_label);
                        Self::close_unbound_channel(dc);
                        return;
                    }
                    log::debug!("Remote data channel {} ready", d_label);
                    let mut stream_lock = stream_for_dc_clone.lock().await;
                    *stream_lock = dc.clone();
                    drop(stream_lock);
                    let dc_for_open = dc.clone();
                    dc.on_open(Box::new(move || {
                        let dc_for_open = dc_for_open.clone();
                        let detached_for_dc_clone = detached_for_dc_clone.clone();
                        let dc_open_notify2 = dc_open_notify2.clone();
                        Box::pin(async move {
                            if let Ok(d) = dc_for_open.detach().await {
                                let mut cache = detached_for_dc_clone.lock().await;
                                if cache.is_none() {
                                    *cache = Some(d);
                                }
                            }
                            let _ = dc_open_notify2.send(WebRTCConnectionState::Open);
                        })
                    }));
                })
            }));
        }

        // This will notify you when the peer has connected/disconnected
        let stream_for_close = stream.clone();
        // Weak, not strong: a handler stored inside the pc that captured a strong
        // `Arc<RTCPeerConnection>` forms a pc -> internal -> handler -> pc cycle that `close()`
        // never breaks (it only fires the handler) and no `Drop` clears, permanently leaking every
        // pc and the ICE-candidate sender's forwarding task. Upgrade inside the handler; if the pc
        // is already gone there is nothing left in SESSIONS to evict.
        let pc_for_close = Arc::downgrade(&pc);
        // Deliberately NOT a `WebRTCConnectionState` variant: that enum gates send and receive
        // readiness (`wait_for_connect_result`) and session-cache admissibility, so a fourth state
        // would have to be given a meaning at each of those. `Disconnected` is transient and must
        // change neither, so it is reported beside them instead of through them.
        let disconnected = Arc::new(AtomicBool::new(false));
        let disconnected_for_state = disconnected.clone();
        pc.on_peer_connection_state_change(Box::new(move |s: RTCPeerConnectionState| {
            let stream_for_close2 = stream_for_close.clone();
            let on_connection_notify = notify_tx.clone();
            let pc_for_close2 = pc_for_close.clone();
            let disconnected_for_state = disconnected_for_state.clone();
            Box::pin(async move {
                log::debug!("WebRTC session peer connection state: {}", s);
                Self::note_health(&disconnected_for_state, s);
                match s {
                    // `Disconnected` is a transient, recoverable ICE state (webrtc-ice fires it
                    // after ~5s without consent and returns to `Connected` when traffic resumes).
                    // Only tear down on the terminal states so a short network blip (Wi-Fi roam,
                    // sleep/wake, cell handover) does not permanently kill an established session.
                    RTCPeerConnectionState::Connected => {
                        if let Some(pc_ref) = pc_for_close2.upgrade() {
                            let dtls = pc_ref.sctp().transport();
                            if let Some(pair) = dtls.ice_transport().get_selected_candidate_pair().await {
                                log::info!("WebRTC ICE connected selected pair: {}", pair);
                            }
                        }
                    }
                    RTCPeerConnectionState::Failed | RTCPeerConnectionState::Closed => {
                        let _ =
                            on_connection_notify.send(WebRTCConnectionState::Closed(s.to_string()));
                        log::debug!("WebRTC session closing due to {}", s);
                        let stream = stream_for_close2.lock().await.clone();
                        let _ = stream.close().await;
                        log::debug!("WebRTC session stream closed");

                        let Some(pc_for_close2) = pc_for_close2.upgrade() else {
                            return;
                        };

                        // Nothing else ever drops this sender (`close()` clears no handler), so
                        // replace the handler to close the channel: a caller's forwarder loop then
                        // ends instead of parking on `recv()` and holding this pc alive.
                        pc_for_close2.on_ice_candidate(Box::new(|_| Box::pin(async {})));

                        // By pc identity, not by re-deriving the key: a duplicate offer shares
                        // the key with the live winner, and this must not evict that one.
                        let mut sessions_lock = SESSIONS.lock().await;
                        for key in Self::remove_sessions_for_peer(
                            &mut sessions_lock,
                            &pc_for_close2,
                        ) {
                            log::debug!("WebRTC session removed key: {}", key);
                        }
                    }
                    _ => {}
                }
            })
        }));

        // Trickle ICE: local-only work, no gathering wait — the controlled side awaits answer
        // creation inline on its punch-reply critical path. A failure below leaves a live pc whose
        // state handler only fires on a terminal ICE state, so close before propagating.
        // Encode each endpoint before `set_local_description`, which is what starts gathering, so
        // there is nothing for `trickle_endpoint` to strip in the first place.
        let offer_answer: ResultType<(String, String)> = async {
            if start_local_offer {
                let sdp = pc.create_offer(None).await?;
                let endpoint =
                    Self::trickle_endpoint_with_attempt(&sdp, force_relay, attempt_id.as_deref())?;
                pc.set_local_description(sdp.clone()).await?;
                // SDP carries host/srflx IPs and ICE ufrag/pwd; log only its size, not the body.
                log::debug!(
                    "local offer SDP built ({} bytes, endpoint {} bytes)",
                    sdp.sdp.len(),
                    endpoint.len()
                );
                let k = Self::get_key_for_sdp(&sdp)?;
                log::debug!("Start webrtc with local key: {}", k);
                Ok((k, endpoint))
            } else {
                let sdp = serde_json::from_str::<RTCSessionDescription>(&remote_offer)?;
                pc.set_remote_description(sdp.clone()).await?;
                let answer = pc.create_answer(None).await?;
                let endpoint = Self::trickle_endpoint_with_attempt(
                    &answer,
                    force_relay,
                    attempt_id.as_deref(),
                )?;
                pc.set_local_description(answer).await?;
                log::debug!(
                    "remote offer SDP received ({} bytes), local answer endpoint {} bytes",
                    sdp.sdp.len(),
                    endpoint.len()
                );
                let k = Self::get_key_for_sdp(&sdp)?;
                log::debug!("Start webrtc with remote key: {}", k);
                Ok((k, endpoint))
            }
        }
        .await;
        let (new_key, local_endpoint) = match offer_answer {
            Ok(x) => x,
            Err(e) => {
                pc.close().await.ok();
                return Err(e);
            }
        };
        // Only the UDP leg has a ceiling, and which leg carries this is the rendezvous server's
        // to decide, so this reports rather than refuses: over a TCP/WS route a larger endpoint is
        // delivered fine, and failing here would cost WebRTC for no reason.
        if local_endpoint.len() > Self::UDP_ENDPOINT_BUDGET {
            log::warn!(
                "WebRTC endpoint is {} bytes, over the {} byte UDP budget; a peer reached over UDP \
                 may never receive it",
                local_endpoint.len(),
                Self::UDP_ENDPOINT_BUDGET
            );
        }
        key = new_key;

        let webrtc_stream = Self {
            pc,
            stream,
            state_notify: notify_rx,
            local_ice_rx: Arc::new(StdMutex::new(Some(ice_rx))),
            session_key: key.clone(),
            send_timeout: ms_timeout,
            relay_only: force_relay,
            detached,
            ctrl_detached,
            ctrl_open,
            ctrl_send_gate: Arc::new(Semaphore::new(1)),
            ctrl_rx: Arc::new(Mutex::new(ctrl_rx)),
            micro_pacer: Arc::new(StdMutex::new(WebRtcMicroPacer::new())),
            send_monitor: Default::default(),
            send_gate: Arc::new(Semaphore::new(1)),
            recv_state: Arc::new(Mutex::new(RecvState::default())),
            peer_verified: Arc::new(AtomicBool::new(false)),
            handoff: Default::default(),
            local_endpoint: Arc::new(local_endpoint),
            rx_probe,
            disconnected,
            max_recv_message,
            remote_srflx,
        };
        if !use_session_cache {
            return Ok(NewStreamHandoff::claim(webrtc_stream));
        }
        // Insert into the session cache, but never `await pc.close()` while holding this lock:
        // `close()` fires the peer-connection-state handler inline, which itself locks SESSIONS,
        // self-deadlocking the whole process. Resolve any duplicate off-lock.
        let cache_key = Self::cache_key(&key, start_local_offer);
        // Claim inside the lock, the insert included: with the pc cached but unclaimed, a hit
        // could take the only claim on it and release it again, closing it under this caller.
        let mut duplicate = None;
        let handoff = {
            let mut final_lock = SESSIONS.lock().await;
            // Same admissibility test as the lookup above, or that lookup is dead code: an entry
            // rejected there is still in the map when we get here, so returning it unconditionally
            // would discard the pc we just built precisely because the cached one was unusable.
            match final_lock.get(&cache_key) {
                Some(session) if session.is_reusable_for(force_relay) => {
                    duplicate = Some(webrtc_stream.clone());
                    NewStreamHandoff::claim(session.clone())
                }
                _ => {
                    final_lock.insert(cache_key, webrtc_stream.clone());
                    NewStreamHandoff::claim(webrtc_stream)
                }
            }
        };
        if let Some(loser) = duplicate {
            // A concurrent `new()` already cached an equivalent stream; discard this pc's
            // resources (on the closer thread — awaiting here would strand the pc if this
            // `new()` were cancelled mid-close) and return the cached one.
            loser.close_detached();
        }
        Ok(handoff)
    }

    /// One-shot endpoint: waits for ICE gathering so the SDP already carries the candidates.
    /// The wait is deliberately unbounded — a deadline here would return a half-gathered SDP and
    /// defeat the contract; callers needing one should wrap the call or use the trickle variant,
    /// which both rustdesk signaling paths do. Remaining callers are the loopback tests and
    /// `examples/webrtc.rs`, neither of which bounds it.
    #[inline]
    pub async fn get_local_endpoint(&self) -> ResultType<String> {
        // Preserve the original one-shot endpoint contract: callers that only exchange this SDP
        // do not have a separate path for `take_local_ice_rx`, so their endpoint must contain the
        // gathered host/srflx/relay candidates.
        let mut gather_complete = self.pc.gathering_complete_promise().await;
        let _gathering_channel_closed = gather_complete.recv().await;
        let Some(local_desc) = self.pc.local_description().await else {
            return Err(anyhow::anyhow!("Local desc is not set"));
        };
        Self::encode_endpoint(local_desc.sdp_type, &local_desc.sdp, self.relay_only)
    }

    /// The offer/answer exactly as it was created, for callers that signal candidates via
    /// `take_local_ice_rx`. Taken at construction, so this cannot fail and cannot block — unlike
    /// `get_local_endpoint`, which reads the live description and waits for gathering.
    ///
    /// Deliberately not `pc.local_description()`, which runs `populate_local_candidates` and so
    /// returns the SDP plus every candidate gathered up to that moment — and callers read this a
    /// network round trip after `new`, by which time gathering has filled it in. Why the size
    /// matters: `UDP_ENDPOINT_BUDGET`.
    #[inline]
    pub fn local_endpoint(&self) -> &str {
        self.local_endpoint.as_str()
    }

    /// The size a trickle endpoint must stay under for the UDP leg of its route to be safe. It is
    /// the one signaling message that can grow: a peer registered over UDP receives it inside
    /// `PunchHole` — with the mangled addresses and the permission blobs — as a single datagram,
    /// and one that needs IP fragmentation is dropped without a trace on paths that discard
    /// fragments. The candidates that follow are one small message each and never approach it.
    ///
    /// Not an MTU calculation: `PunchHole`'s other fields are not bounded here, so a value near
    /// this number could still fragment. It is a tripwire on a quantity `trickle_endpoint` pins at
    /// ~700 bytes, sized to leave that headroom while still catching a regression that lets
    /// candidates back in — as a log line rather than another silent drop. Nothing enforces it: a
    /// TCP/WS leg has no packet ceiling.
    const UDP_ENDPOINT_BUDGET: usize = 1024;

    /// The endpoint a trickling peer signals: the session parameters needed to start ICE and DTLS
    /// (ice-ufrag, ice-pwd, fingerprint, setup, the sctp m-line), without the candidates — those
    /// ride `take_local_ice_rx` and arrive as individual `IceCandidate` messages.
    ///
    /// Candidates are the only part of a local description that grows. Stripping them makes the
    /// size a property of the value rather than of when it was taken, so it cannot drift with
    /// gathering however this is later refactored.
    fn trickle_endpoint(local_desc: &RTCSessionDescription, relay_only: bool) -> ResultType<String> {
        Self::trickle_endpoint_with_attempt(local_desc, relay_only, None)
    }

    fn trickle_endpoint_with_attempt(
        local_desc: &RTCSessionDescription,
        relay_only: bool,
        attempt_id: Option<&str>,
    ) -> ResultType<String> {
        let mut sdp = String::with_capacity(local_desc.sdp.len());
        for line in local_desc.sdp.lines() {
            // `end-of-candidates` would tell the remote agent to stop waiting for the trickle.
            if line.starts_with("a=candidate:") || line.starts_with("a=end-of-candidates") {
                continue;
            }
            sdp.push_str(line);
            sdp.push_str("\r\n");
        }
        Self::encode_endpoint_with_attempt(local_desc.sdp_type, &sdp, relay_only, attempt_id)
    }

    /// Base64 envelope of a local description, carrying its ICE transport policy unless the pc is
    /// Relay-only (see `ICE_POLICY_KEY`), plus an optional one-time `attempt_id` for foreground
    /// -> background base-socket pool handoff (older peers ignore unknown JSON keys).
    fn encode_endpoint_with_attempt(
        sdp_type: RTCSdpType,
        sdp: &str,
        relay_only: bool,
        attempt_id: Option<&str>,
    ) -> ResultType<String> {
        let mut envelope = serde_json::Map::new();
        envelope.insert("type".to_owned(), serde_json::to_value(sdp_type)?);
        envelope.insert("sdp".to_owned(), serde_json::Value::from(sdp));
        if !relay_only {
            // Rides in the envelope, not a proto field the rendezvous server would forward,
            // because it is the offer's own property: the receiver must know whether
            // force_relay was policy (stay Relay-only) or transport. Older peers ignore it.
            envelope.insert(
                Self::ICE_POLICY_KEY.to_owned(),
                serde_json::Value::from(Self::ICE_POLICY_ALL),
            );
        }
        if let Some(aid) = attempt_id.filter(|s| !s.is_empty() && s.len() <= 64) {
            envelope.insert(
                Self::ATTEMPT_ID_KEY.to_owned(),
                serde_json::Value::from(aid),
            );
        }
        Ok(Self::sdp_to_endpoint(&serde_json::to_string(&envelope)?))
    }

    #[allow(dead_code)]
    fn encode_endpoint(sdp_type: RTCSdpType, sdp: &str, relay_only: bool) -> ResultType<String> {
        Self::encode_endpoint_with_attempt(sdp_type, sdp, relay_only, None)
    }

    /// Extract the optional one-time `attempt_id` carried inside a foreground `webrtc://` envelope.
    pub fn endpoint_attempt_id(endpoint: &str) -> Option<String> {
        let sdp_json = Self::get_remote_offer(endpoint).ok()?;
        let val = serde_json::from_str::<serde_json::Value>(&sdp_json).ok()?;
        let raw = val.get(Self::ATTEMPT_ID_KEY)?.as_str()?.trim();
        if raw.is_empty()
            || raw.len() > 64
            || !raw.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return None;
        }
        Some(raw.to_owned())
    }

    /// Extract this stream's local `a=ice-ufrag:` value for handoff / reconnect logging.
    pub fn local_ice_ufrag(&self) -> String {
        let Ok(sdp_json) = Self::get_remote_offer(self.local_endpoint()) else {
            return String::new();
        };
        let Ok(val) = serde_json::from_str::<serde_json::Value>(&sdp_json) else {
            return String::new();
        };
        let Some(sdp) = val.get("sdp").and_then(|v| v.as_str()) else {
            return String::new();
        };
        for line in sdp.lines() {
            if let Some(rest) = line.trim().strip_prefix("a=ice-ufrag:") {
                return rest.trim().to_owned();
            }
        }
        String::new()
    }

    /// Deterministically close a foreground PeerConnection on `WEBRTC_RT` and await completion
    /// (bounded to 1500ms) as part of the foreground -> background pool handoff ownership barrier.
    pub async fn close_for_handoff(&self) {
        let Some(rt) = WEBRTC_RT.as_ref() else {
            return;
        };
        let pc = self.pc.clone();
        let handle = rt.spawn(async move {
            let _ = pc.close().await;
        });
        let _ = tokio::time::timeout(Duration::from_millis(1500), handle).await;
    }

    /// Whether the peer's endpoint declares it was built with ICE transport policy `all`
    /// (W3C RTCIceTransportPolicy), i.e. it gathers host/srflx/relay candidates and a direct
    /// pair may form even though the request carries force_relay. Absent key, foreign format
    /// or parse failure all mean "not declared" — the old Relay-only reading.
    pub fn endpoint_declares_all_ice(endpoint: &str) -> bool {
        let Ok(sdp_json) = Self::get_remote_offer(endpoint) else {
            return false;
        };
        serde_json::from_str::<serde_json::Value>(&sdp_json)
            .ok()
            .and_then(|v| {
                v.get(Self::ICE_POLICY_KEY)?
                    .as_str()
                    .map(|p| p == Self::ICE_POLICY_ALL)
            })
            .unwrap_or(false)
    }

    #[inline]
    pub async fn set_remote_endpoint(&self, endpoint: &str) -> ResultType<()> {
        let offer = Self::get_remote_offer(endpoint)?;
        log::debug!("WebRTC set remote sdp ({} bytes)", offer.len());
        let sdp = serde_json::from_str::<RTCSessionDescription>(&offer)?;
        self.pc.set_remote_description(sdp).await?;
        Ok(())
    }

    /// DTLS certificate fingerprint of the local description (this endpoint's own cert).
    #[inline]
    pub async fn local_dtls_fingerprint(&self) -> ResultType<String> {
        Self::get_key_for_peer(&self.pc, true).await
    }

    /// DTLS certificate fingerprint of the remote description (the peer's cert). webrtc-rs
    /// verifies the negotiated peer certificate against this fingerprint during the DTLS
    /// handshake, so once the channel is open a matching fingerprint identifies the peer's cert.
    #[inline]
    pub async fn remote_dtls_fingerprint(&self) -> ResultType<String> {
        Self::get_key_for_peer(&self.pc, false).await
    }

    /// Whether the connection runs through a TURN relay; feeds the UI's direct/relayed flag.
    /// Under Relay policy the answer is known by construction, so that arm returns `Some(true)`
    /// without consulting ICE — including before a pair is selected, unlike the `None` the other
    /// arm returns then. Both callers ask post-connection, where the arms agree; making the relay
    /// arm await a pair would only add a stats round trip.
    pub async fn is_relayed(&self) -> Option<bool> {
        if self.relay_only {
            return Some(true);
        }
        let dtls = self.pc.sctp().transport();
        let pair = dtls.ice_transport().get_selected_candidate_pair().await?;

        // Not the stats report's `nominated` flag: webrtc-ice never clears it per checklist entry,
        // so after a pair switch several entries carry it and map order decides the answer.
        // 0.13 keeps the candidates private, so read the types out of `Display` by position.
        let relay = RTCIceCandidateType::Relay.to_string();
        Some(
            pair.to_string()
                .split(" <-> ")
                .filter_map(|side| side.split_whitespace().nth(2))
                .any(|typ| typ == relay),
        )
    }

    /// Whether the nominated pair reaches the peer over IPv6 — `None` before one is selected.
    /// The remote side on purpose: it is the address the peer is actually reached at, which the
    /// rendezvous-observed address the session is otherwise identified by cannot report.
    pub async fn is_remote_ipv6(&self) -> Option<bool> {
        let dtls = self.pc.sctp().transport();
        let pair = dtls.ice_transport().get_selected_candidate_pair().await?;
        // Same `Display` parse as `is_relayed`, one token over: a side renders as
        // `(remote) <protocol> <typ> <address>:<port>`, and `protocol` is only udp/tcp, so the
        // family has to come from the address — an IPv6 literal is the only one with two colons.
        let pair = pair.to_string();
        let remote = pair.split(" <-> ").nth(1)?;
        Some(remote.split_whitespace().nth(3)?.matches(':').count() > 1)
    }

    #[inline]
    pub fn take_local_ice_rx(&self) -> Option<mpsc::UnboundedReceiver<String>> {
        self.local_ice_rx.lock().ok().and_then(|mut rx| rx.take())
    }

    /// Subscribe to remote `typ srflx` IPv4 candidates observed on this WebRTC stream (replaying
    /// any already-received ones immediately), so the UDP KCP punch engine can probe all of the
    /// remote peer's discovered WAN egress IPs in real time.
    pub fn subscribe_remote_srflx(&self) -> mpsc::UnboundedReceiver<SocketAddr> {
        if let Ok(mut tracker) = self.remote_srflx.lock() {
            tracker.subscribe()
        } else {
            let (_tx, rx) = mpsc::unbounded_channel();
            rx
        }
    }

    /// Mark this WebRTC stream as peer-authenticated after its DTLS fingerprint and challenge
    /// nonce have been bound to an already-authenticated session.
    #[inline]
    pub fn mark_peer_verified(&self) {
        self.peer_verified.store(true, Ordering::Release);
    }

    /// Return the nominated ICE candidate pair string (if connected), e.g.
    /// `(local) udp host 192.168.5.2:60880 <-> (remote) udp host 10.13.13.3:60673`.
    pub async fn selected_pair_info(&self) -> Option<String> {
        let dtls = self.pc.sctp().transport();
        dtls.ice_transport()
            .get_selected_candidate_pair()
            .await
            .map(|p| p.to_string())
    }

    /// Return the local UDP base `SocketAddr` (host address or srflx related address) backing
    /// the currently selected ICE candidate pair, for base-socket promotion and telemetry.
    pub async fn selected_local_base_addr(&self) -> Option<SocketAddr> {
        let dtls = self.pc.sctp().transport();
        let pair = dtls.ice_transport().get_selected_candidate_pair().await?;
        Self::parse_local_base_from_pair_str(&pair.to_string())
    }

    pub fn parse_local_base_from_pair_str(pair_str: &str) -> Option<SocketAddr> {
        let local_part = pair_str.split("->").next().unwrap_or(pair_str);
        if let Some(after_rel) = local_part.split("related ").nth(1) {
            let token = after_rel.split_whitespace().next()?;
            if let Ok(addr) = token.parse::<SocketAddr>() {
                return Some(addr);
            }
        }
        for tok in local_part.split_whitespace() {
            if let Ok(addr) = tok.parse::<SocketAddr>() {
                return Some(addr);
            }
        }
        None
    }

    /// Return the remote candidate `SocketAddr` of the currently selected ICE candidate pair.
    pub async fn selected_remote_addr(&self) -> Option<SocketAddr> {
        let dtls = self.pc.sctp().transport();
        let pair = dtls.ice_transport().get_selected_candidate_pair().await?;
        Self::parse_remote_addr_from_pair_str(&pair.to_string())
    }

    pub fn parse_remote_addr_from_pair_str(pair_str: &str) -> Option<SocketAddr> {
        let remote_part = pair_str.split("->").nth(1)?;
        for tok in remote_part.split_whitespace() {
            if let Ok(addr) = tok.parse::<SocketAddr>() {
                return Some(addr);
            }
        }
        None
    }

    /// Return a structured snapshot of real vs predicted ICE candidate counts for telemetry.
    pub fn ice_candidate_stats(&self) -> IceCandidateStats {
        self.remote_srflx
            .lock()
            .map(|t| t.stats_snapshot())
            .unwrap_or_default()
    }

    /// Probe each local physical IPv4 NIC's own UDP STUN mapping (bound explicitly to that NIC)
    /// so authenticated in-session upgrade signaling can exchange per-NIC public mappings with
    /// full local-socket provenance.
    pub async fn probe_nic_stun_mappings(timeout_ms: u64) -> Vec<(Ipv4Addr, SocketAddr)> {
        let nics = crate::list_physical_v4_addrs();
        let stuns = Self::default_stun_servers();
        let Some(stun_target) = stuns.first().cloned() else {
            return Vec::new();
        };
        let mut results = Vec::new();
        for nic_ip in nics.into_iter().take(4) {
            if let Some(mapped) = probe_single_stun_v4_on_nic(nic_ip, &stun_target, timeout_ms).await
            {
                results.push((nic_ip, mapped));
            }
        }
        results
    }

    #[inline]
    pub async fn add_remote_ice_candidate(&self, candidate_json: &str) -> ResultType<()> {
        if candidate_json.is_empty() {
            return Ok(());
        }
        let candidate = serde_json::from_str::<RTCIceCandidateInit>(candidate_json)?;
        if let Some((typ, addr, related)) = parse_ice_candidate_meta(&candidate.candidate) {
            match related {
                Some(r) => log::debug!(
                    "WebRTC adding remote ICE candidate: typ={} addr={} raddr={}",
                    typ,
                    addr,
                    r
                ),
                None => log::debug!(
                    "WebRTC adding remote ICE candidate: typ={} addr={}",
                    typ,
                    addr
                ),
            }
        }
        let predicted = if !self.relay_only {
            self.remote_srflx
                .lock()
                .ok()
                .map(|mut t| t.record_and_predict(&candidate))
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        self.pc.add_ice_candidate(candidate).await?;
        for pred in predicted {
            if let Err(err) = self.pc.add_ice_candidate(pred).await {
                log::debug!("WebRTC predicted srflx candidate ignored: {}", err);
            }
        }
        Ok(())
    }

    #[inline]
    pub fn session_key(&self) -> &str {
        &self.session_key
    }

    pub async fn wait_connected(&mut self, ms: u64) -> ResultType<()> {
        if ms > 0 {
            match timeout(Duration::from_millis(ms), self.wait_for_connect_result()).await {
                Ok(result) => result?,
                Err(_) => return Err(anyhow::anyhow!("WebRTC wait_connected timeout")),
            }
        } else {
            self.wait_for_connect_result().await?;
        }
        Ok(())
    }

    /// Explicitly tear down the peer connection. Dropping the handle is not enough: `SESSIONS`
    /// holds a clone, so the pc and its ICE/DTLS resources survive until it happens to reach a
    /// terminal ICE state. Closing fires the state handler, which evicts the `SESSIONS` entry —
    /// callers that abandon a stream (e.g. an offerer that lost the transport race) must call it.
    #[inline]
    pub async fn close(&self) {
        self.pc.close().await.ok();
    }

    /// Tear the pc down as an independent task on `WEBRTC_RT` — the runtime that owns the
    /// pc's sockets and pump tasks, so the close can actually reach the wire no matter which
    /// caller runtimes have died — keeping `keep` alive until the teardown finishes. Callable
    /// from any context, `Drop` on a runtime-less thread included, and never cancelled, so
    /// `close()`'s `is_closed` latch is only ever set by a close that finishes. The send path
    /// passes its permit as `keep`.
    pub fn close_detached_with<T: Send + 'static>(&self, keep: T) {
        // If the runtime never built, no pc exists either (`new` fails first); nothing to close.
        let Some(rt) = WEBRTC_RT.as_ref() else {
            return;
        };
        let pc = self.pc.clone();
        rt.spawn(async move {
            if let Err(err) = pc.close().await {
                log::debug!("WebRTC close failed: {}", err);
            }
            drop(keep);
        });
    }

    #[inline]
    pub fn close_detached(&self) {
        self.close_detached_with(());
    }

    /// Close a pc no caller ever took. Spawned on `WEBRTC_RT` like `close_detached`, but the
    /// decision is remade under the `SESSIONS` lock that a cache hit claims under: either the hit
    /// registers first and this call stands down, or `closing` commits first and
    /// `is_reusable_for` rejects the entry, which the state handler evicts only later.
    fn close_if_abandoned(&self) {
        let Some(rt) = WEBRTC_RT.as_ref() else {
            return;
        };
        let stream = self.clone();
        rt.spawn(async move {
            {
                let _sessions_lock = SESSIONS.lock().await;
                if stream.handoff.pending.load(Ordering::Acquire) != 0
                    || stream.handoff.adopted.load(Ordering::Acquire)
                {
                    return;
                }
                stream.handoff.closing.store(true, Ordering::Release);
            }
            // Off-lock: `close()` fires the state handler inline and that handler locks SESSIONS.
            if let Err(err) = stream.pc.close().await {
                log::debug!("WebRTC close of an abandoned peer failed: {}", err);
            }
        });
    }

    #[inline]
    pub fn set_raw(&mut self) {
        // not-supported
    }

    /// See `Stream::set_max_packet_length`. Clamped to `MAX_RECV_MESSAGE`: the send path checks
    /// against that constant, so a bound above it would only accept what no peer will ever send.
    #[inline]
    pub fn set_max_packet_length(&mut self, n: usize) {
        self.max_recv_message
            .store(n.min(MAX_RECV_MESSAGE), Ordering::Relaxed);
    }

    #[inline]
    pub fn local_addr(&self) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
    }

    #[inline]
    pub fn set_send_timeout(&mut self, ms: u64) {
        self.send_timeout = ms;
    }

    /// See `Stream::rx_progress`.
    #[inline]
    pub fn rx_progress(&self) -> u64 {
        self.rx_probe.get()
    }

    /// Track whether ICE still hears from the peer. `Disconnected` is raised about 5s after it
    /// stops and is cleared again when traffic resumes, so it is a hint to be acted on by whoever
    /// asks, never a terminal state; the terminal ones are handled by the caller of this and
    /// deliberately leave the flag alone, since a closed session has no use for a hint.
    fn note_health(disconnected: &AtomicBool, s: RTCPeerConnectionState) {
        match s {
            RTCPeerConnectionState::Disconnected => disconnected.store(true, Ordering::SeqCst),
            RTCPeerConnectionState::Connected => disconnected.store(false, Ordering::SeqCst),
            _ => {}
        }
    }

    /// See `Stream::webrtc_disconnected`.
    #[inline]
    pub fn is_disconnected(&self) -> bool {
        self.disconnected.load(Ordering::SeqCst)
    }

    #[inline]
    pub fn set_key(&mut self, _key: Key) {
        // WebRTC traffic is DTLS-encrypted regardless; the secretbox key is unused.
        // Callers invoke set_key only after the controller has bound the DTLS fingerprint to the
        // verified peer identity (or the controlled side has completed the matching handshake).
        // Mark peer-verified so is_secured() matches TCP's post-key-exchange meaning.
        self.peer_verified.store(true, Ordering::Release);
    }

    #[inline]
    pub fn is_secured(&self) -> bool {
        self.peer_verified.load(Ordering::Acquire)
    }

    #[inline]
    pub async fn send(&mut self, msg: &impl Message) -> ResultType<()> {
        self.send_raw(msg.write_to_bytes()?).await
    }

    #[inline]
    pub async fn send_ctrl(&mut self, msg: &impl Message) -> ResultType<()> {
        self.send_ctrl_bytes(Bytes::from(msg.write_to_bytes()?)).await
    }

    #[inline]
    pub async fn send_raw(&mut self, msg: Vec<u8>) -> ResultType<()> {
        self.send_bytes(Bytes::from(msg)).await
    }

    #[inline]
    async fn wait_for_connect_result(&mut self) -> ResultType<()> {
        loop {
            match self.state_notify.borrow().clone() {
                WebRTCConnectionState::Open => return Ok(()),
                WebRTCConnectionState::Closed(reason) => {
                    return Err(anyhow::anyhow!("WebRTC connection closed: {}", reason));
                }
                WebRTCConnectionState::Pending => {}
            }
            self.state_notify.changed().await?;
        }
    }

    /// Fetch (and cache) the detached data channel. `detach()` is idempotent and returns a
    /// clone of the same underlying channel, so caching it just avoids re-locking per message.
    async fn detached_dc(&self) -> ResultType<Arc<DetachedDataChannel>> {
        {
            let cache = self.detached.lock().await;
            if let Some(dc) = cache.as_ref() {
                return Ok(dc.clone());
            }
        }
        let raw = self.stream.lock().await.clone();
        let dc = raw.detach().await?;
        let mut cache = self.detached.lock().await;
        // Another task may have cached it while we were detaching.
        if let Some(existing) = cache.as_ref() {
            return Ok(existing.clone());
        }
        *cache = Some(dc.clone());
        Ok(dc)
    }

    /// NOT cancel-safe: dropping this future mid-message (e.g. wrapping it in `select!`/`timeout`)
    /// can leave a partial fragment sequence on the wire, corrupting reassembly of every later
    /// message on this stream. A caller that abandons a send must treat the stream as dead and
    /// close it; the built-in `send_timeout` path below already does (it closes the pc).
    pub async fn send_bytes(&mut self, bytes: Bytes) -> ResultType<()> {
        let send_timeout = self.send_timeout;
        let send_gate = self.send_gate.clone();
        // Bound the WHOLE send (wait-for-open, queueing behind another clone, every write) by
        // send_timeout: otherwise a write parks indefinitely on SCTP backpressure and
        // connection.rs's timer never runs. That parking is also what bounds sender memory —
        // PendingQueue admits 128 KiB and inflight is cwnd/rwnd-capped — so this timeout is the
        // TCP-send-timeout equivalent. See the checklist entry on send backpressure.
        if send_timeout > 0 {
            // Waiting for the connection to open is not this message's progress. Charging it to
            // the send clock meant that on the first send after signaling, a slow ICE/DTLS
            // completion ate most of the budget and the write inherited the remainder — then
            // timed out and closed a peer connection that was an RTT from working. Give it its
            // own budget and start the send clock once the channel is actually usable.
            timeout(
                Duration::from_millis(send_timeout),
                self.wait_for_connect_result(),
            )
            .await
            .map_err(|_| Error::new(ErrorKind::TimedOut, "WebRTC connect timeout"))??;

            let gate_deadline = Instant::now() + Duration::from_millis(send_timeout);
            let send_permit = match timeout_at(gate_deadline, send_gate.acquire_owned()).await {
                Ok(Ok(permit)) => permit,
                Ok(Err(err)) => {
                    return Err(Error::new(
                        ErrorKind::BrokenPipe,
                        format!("WebRTC send gate closed: {}", err),
                    )
                    .into());
                }
                Err(_) => {
                    // Deliberately no teardown: this task never held the permit, so all that
                    // happened is that another clone is legitimately mid-message. Closing from
                    // here would abort a healthy sender's fragment sequence — precisely the
                    // corruption the permit exists to prevent.
                    return Err(Error::new(ErrorKind::TimedOut, "WebRTC send gate timeout").into());
                }
            };
            // Fresh budget once the permit is held: queueing behind another clone's message is
            // not this message's progress, so charging it here meant a caller that only just lost
            // the gate race got a few milliseconds to write in — and then tore the whole peer
            // connection down for missing them. The narrower the miss, the more certain the
            // teardown, which is precisely backwards.
            let write_deadline = Instant::now() + Duration::from_millis(send_timeout);
            let mut desynced = false;
            match timeout_at(write_deadline, self.send_bytes_inner(bytes, &mut desynced)).await {
                // A write that failed part-way leaves the same orphaned prefix a timeout does, so
                // it needs the same teardown — and the same handoff of the permit, or a waiting
                // clone appends its message to that prefix while the close is still in flight.
                Ok(res) => {
                    if desynced {
                        self.close_detached_with(send_permit);
                    }
                    res
                }
                Err(_) => {
                    // Hand the logical-message permit to the teardown so no waiting clone can
                    // append a new message after a partially-written fragment sequence. Holding
                    // it across an awaited close would drop both on cancellation.
                    self.close_detached_with(send_permit);
                    Err(Error::new(ErrorKind::TimedOut, "WebRTC send timeout").into())
                }
            }
        } else {
            let send_permit = send_gate.acquire_owned().await.map_err(|err| {
                Error::new(
                    ErrorKind::BrokenPipe,
                    format!("WebRTC send gate closed: {}", err),
                )
            })?;
            let mut desynced = false;
            let res = self.send_bytes_inner(bytes, &mut desynced).await;
            if desynced {
                self.close_detached_with(send_permit);
            }
            res
        }
    }

    /// Send a high-priority control message (`TestDelay`, input, cursor, audio) over the
    /// dedicated `"ctrl"` DataChannel when negotiated, seamlessly falling back to `"bootstrap"`.
    pub async fn send_ctrl_bytes(&mut self, bytes: Bytes) -> ResultType<()> {
        if self.ctrl_open.load(Ordering::Acquire) && bytes.len() <= MAX_FRAGMENT_PAYLOAD {
            let maybe_dc = self.ctrl_detached.lock().await.clone();
            if let Some(ctrl_dc) = maybe_dc {
                let _permit = self.ctrl_send_gate.acquire().await.map_err(|err| {
                    Error::new(
                        ErrorKind::BrokenPipe,
                        format!("WebRTC ctrl send gate closed: {}", err),
                    )
                })?;
                let mut framed = BytesMut::with_capacity(1 + bytes.len());
                framed.put_u8(FRAG_END);
                framed.put_slice(bytes.as_ref());
                if ctrl_dc.write(&framed.freeze()).await.is_ok() {
                    return Ok(());
                }
                self.ctrl_open.store(false, Ordering::Release);
            }
        }
        self.send_bytes(bytes).await
    }

    pub fn has_ctrl_channel(&self) -> bool {
        self.ctrl_open.load(Ordering::Acquire)
    }

    /// `desynced` is set when the failure left a partial fragment sequence on the wire, i.e. when
    /// the stream can no longer be made consistent and the caller must close it.
    async fn send_bytes_inner(&mut self, bytes: Bytes, desynced: &mut bool) -> ResultType<()> {
        // Same bound the receiver enforces, so we never emit a message a same-version peer
        // would have to kill the connection over.
        if bytes.len() > MAX_RECV_MESSAGE {
            return Err(Error::new(ErrorKind::InvalidInput, "Overflow").into());
        }
        self.wait_for_connect_result().await?;
        let dc = self.detached_dc().await?;
        let data = bytes.as_ref();
        let mut offset = 0;
        // Always emit at least one fragment (a lone FRAG_END header for an empty message), so a
        // zero-length data-channel message — which the receiver cannot distinguish from EOF — is
        // never sent.
        let mut wrote_any = false;
        let pace_large = data.len() > 4096;
        loop {
            let end = (offset + MAX_FRAGMENT_PAYLOAD).min(data.len());
            let is_last = end >= data.len();
            let chunk = &data[offset..end];
            if pace_large && wrote_any {
                let wait = self
                    .micro_pacer
                    .lock()
                    .ok()
                    .and_then(|mut p| p.consume(chunk.len(), Instant::now()));
                if let Some(d) = wait {
                    tokio::time::sleep(d).await;
                }
            } else if pace_large {
                if let Ok(mut p) = self.micro_pacer.lock() {
                    let _ = p.consume(chunk.len(), Instant::now());
                }
            }
            let mut framed = BytesMut::with_capacity(1 + chunk.len());
            framed.put_u8(if is_last { FRAG_END } else { FRAG_MORE });
            framed.put_slice(chunk);
            if let Err(err) = dc.write(&framed.freeze()).await {
                // Fragments already on the wire leave the peer an unterminated prefix, and this
                // framing has no length for it to notice with, so the next message is appended
                // to it. Callers wrap sends in `allow_err!`, so the error alone is not enough.
                *desynced = wrote_any;
                return Err(err.into());
            }
            wrote_any = true;
            offset = end;
            if is_last {
                break;
            }
        }
        self.send_monitor.lock().unwrap().submitted(bytes.len());
        Ok(())
    }

    #[inline]
    pub async fn next(&mut self) -> Option<Result<BytesMut, Error>> {
        if let Err(err) = self.wait_for_connect_result().await {
            self.close_detached();
            return Some(Err(Error::new(ErrorKind::Other, err.to_string())));
        }
        // Fast path: drain any ready control message before waiting on media channel.
        {
            let mut ctrl_rx = self.ctrl_rx.lock().await;
            if let Ok(ctrl_msg) = ctrl_rx.try_recv() {
                return Some(Ok(ctrl_msg));
            }
        }
        let dc = match self.detached_dc().await {
            Ok(dc) => dc,
            Err(err) => {
                self.close_detached();
                return Some(Err(Error::new(ErrorKind::Other, err.to_string())));
            }
        };
        // Held across `dc.read().await` on purpose, against the usual "no locks across await"
        // rule: it is what makes the single reader this reassembly requires (see the field) an
        // exclusion rather than a convention. Releasing it around the read would admit exactly
        // the second reader that corrupts `acc`. The cost — a would-be second reader blocking
        // until a packet arrives — is a state the design does not permit anyway.
        let mut st = self.recv_state.lock().await;
        let mut ctrl_rx = self.ctrl_rx.lock().await;
        let mut ctrl_rx_open = true;
        loop {
            let RecvState { acc, scratch } = &mut *st;
            if scratch.len() < RECV_BUF_SIZE {
                scratch.resize(SCRATCH_REFILL, 0);
            }
            let read_res = tokio::select! {
                biased;
                maybe_ctrl = ctrl_rx.recv(), if acc.is_empty() && ctrl_rx_open => {
                    if let Some(ctrl_msg) = maybe_ctrl {
                        return Some(Ok(ctrl_msg));
                    }
                    ctrl_rx_open = false;
                    continue;
                }
                res = dc.read(&mut scratch[..RECV_BUF_SIZE]) => res,
            };
            let n = match read_res {
                Ok(n) => n,
                Err(err) => {
                    // Release the partial message, as the framing-violation paths below do: the
                    // buffer can hold up to the cap and `recv_state` outlives this call through
                    // the `SESSIONS` clone.
                    *acc = BytesMut::new();
                    self.close_detached();
                    return Some(Err(Error::new(
                        ErrorKind::Other,
                        format!("data channel read error: {}", err),
                    )));
                }
            };
            // Before the framing checks below: a fragment that turns out to be malformed still
            // proves the peer sent it, which is all this counter claims.
            if n > 0 {
                self.rx_probe.add(n);
            }
            if n == 0 {
                // Not exclusively a stream reset: webrtc-data maps the empty-message PPIDs to
                // n == 0 as well and `read` drops the flag that would separate them. Both mean
                // nothing frameable follows, so treat them alike but not as a clean remote close.
                log::debug!("WebRTC data channel ended (reset or empty message)");
                *acc = BytesMut::new();
                self.close_detached();
                return None;
            }
            // Both would otherwise read as "more fragments". The payload-less FRAG_MORE is the
            // nastier one: it adds nothing to `acc`, so the cap below never trips and the loop
            // spins for as long as the peer keeps sending.
            let header = scratch[0];
            let bad = match header {
                FRAG_END => None,
                FRAG_MORE if n > 1 => None,
                FRAG_MORE => Some("FRAG_MORE fragment carries no payload".to_owned()),
                other => Some(format!(
                    "fragment header {other} is neither FRAG_END nor FRAG_MORE"
                )),
            };
            if let Some(why) = bad {
                *acc = BytesMut::new();
                self.close_detached();
                return Some(Err(Error::new(
                    ErrorKind::InvalidData,
                    format!("WebRTC {why}"),
                )));
            }
            // Bound BEFORE growing: this framing carries no length, so an oversize message is only
            // discovered by accumulating it, and checking after the append would let `BytesMut`'s
            // reallocate-and-copy hold the old and the new buffer at once.
            if acc.len() + (n - 1) > self.max_recv_message.load(Ordering::Relaxed) {
                // Release the buffer, don't just truncate it: by definition it is near the cap
                // here, and `recv_state` outlives this call through the `SESSIONS` clone.
                *acc = BytesMut::new();
                self.close_detached();
                return Some(Err(Error::new(
                    ErrorKind::InvalidData,
                    "WebRTC reassembled message exceeded maximum frame size",
                )));
            }
            // A message that arrived whole is handed over as a slice of the read buffer: no
            // allocation and no copy, which is every input event and most audio packets.
            if header == FRAG_END && acc.is_empty() {
                scratch.advance(1);
                return Some(Ok(scratch.split_to(n - 1)));
            }
            acc.extend_from_slice(&scratch[1..n]);
            if header == FRAG_END {
                // Split, not take: the caller has dropped the message by the time the next
                // fragment lands, so `reserve` reclaims this allocation instead of regrowing it
                // from nothing for every fragmented frame.
                let msg = acc.split();
                return Some(Ok(msg));
            }
        }
    }

    #[inline]
    pub async fn next_timeout(&mut self, ms: u64) -> Option<Result<BytesMut, Error>> {
        match timeout(Duration::from_millis(ms), self.next()).await {
            Ok(res) => res,
            Err(_) => None,
        }
    }
}

pub fn is_webrtc_endpoint(endpoint: &str) -> bool {
    // use sdp base64 json string as endpoint, or prefix webrtc:
    endpoint.starts_with("webrtc://")
}

#[cfg(test)]
mod tests {
    use crate::webrtc::WebRTCStream;
    use crate::webrtc::{NewStreamHandoff, DEFAULT_ICE_SERVERS, FRAG_MORE, SESSIONS, WEBRTC_RT};
    use bytes::{BufMut, Bytes, BytesMut};
    use std::{collections::HashMap, sync::Arc, time::Duration};
    use tokio::sync::Barrier;
    use tokio::time::timeout;
    use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;

    async fn new_test_stream() -> WebRTCStream {
        WebRTCStream::new("", false, 10000).await.unwrap()
    }

    #[test]
    fn test_webrtc_ice_url() {
        let turn = WebRTCStream::get_ice_server_from_url("turn://123:321@example.com:3478")
            .expect("credentialed turn is usable");
        assert_eq!(turn.urls[0], "turn:example.com:3478");
        assert_eq!(turn.username, "123");
        assert_eq!(turn.credential, "321");

        assert_eq!(
            WebRTCStream::get_ice_server_from_url("turn://123:321@example.com")
                .unwrap_or_default()
                .urls[0],
            "turn:example.com:3478"
        );

        // Userinfo arrives percent-encoded from the URL parser; the TURN server wants the
        // value, so a password written `p%40ss` authenticates as `p@ss`.
        let encoded =
            WebRTCStream::get_ice_server_from_url("turn://us%20er:p%40s%2Fs%25@example.com")
                .expect("encoded credentials are usable");
        assert_eq!(encoded.username, "us er");
        assert_eq!(encoded.credential, "p@s/s%");

        // TURN without both halves of the credential is dropped rather than passed on:
        // webrtc-rs validates every configured server when the peer connection is built, so
        // one such entry fails EVERY connection, including those that never wanted TURN.
        for missing in [
            "turn://example.com:3478",
            "turn://example.com",
            "turn://123@example.com",
            "turns://example.com:5349",
            "turn:example.com:3478",
        ] {
            assert_eq!(
                WebRTCStream::get_ice_server_from_url(missing),
                None,
                "credential-less {missing} must not reach the configuration"
            );
        }

        // STUN needs no credentials, so both spellings stay usable.
        assert_eq!(
            WebRTCStream::get_ice_server_from_url("stun://example.com:3478")
                .unwrap_or_default()
                .urls[0],
            "stun:example.com:3478"
        );

        assert_eq!(
            WebRTCStream::get_ice_server_from_url("http://123:123@example.com:3478"),
            None
        );

        // RFC 7065 spelling (`scheme:host:port`, no authority) — what STUN/TURN docs hand out.
        // `url` cannot-be-a-base's it, so host and port come out of the path; getting this wrong
        // produced a hostless "stun::3478" no ICE agent can resolve.
        for (input, expected) in [
            ("stun:example.com:19302", "stun:example.com:19302"),
            ("stun:example.com", "stun:example.com:3478"),
            ("stun:[2001:db8::1]:19302", "stun:[2001:db8::1]:19302"),
            ("stun:[2001:db8::1]", "stun:[2001:db8::1]:3478"),
            (
                "stun:example.com:19302?transport=udp",
                "stun:example.com:19302",
            ),
        ] {
            assert_eq!(
                WebRTCStream::get_ice_server_from_url(input)
                    .unwrap_or_default()
                    .urls[0],
                expected,
                "parsing {input}"
            );
        }

        // Malformed entries are dropped, never repaired into something webrtc-ice will choke
        // on: a folded-in bad port ("host:99999:3478") or an unbracketed IPv6 split at its last
        // colon fails peer-connection construction outright, taking every server down with it.
        for bad in [
            "stun:",
            "stun:example.com:99999",
            "stun:example.com:abc",
            "stun:2001:db8::1",
        ] {
            assert_eq!(
                WebRTCStream::get_ice_server_from_url(bad),
                None,
                "malformed {bad} must be dropped"
            );
        }
    }

    // Parsing is exercised through `parse_ice_servers`, never by rewriting the global
    // `ice-servers` option: `set_option` persists to the real config file and the tests share
    // one process, so mutating it raced every peer connection the loopback tests were building.
    #[test]
    fn test_webrtc_ice_server_list() {
        assert_eq!(
            WebRTCStream::parse_ice_servers("")[0].urls[0],
            DEFAULT_ICE_SERVERS[0].to_string()
        );

        // Unusable entries drop out of the list; the rest of the config still applies.
        let parsed = WebRTCStream::parse_ice_servers(
            ",stun://example.com,turn://u:p@example.com,turn://nocreds.example.com,sdf",
        );
        assert_eq!(parsed[0].urls[0], "stun:example.com:3478");
        assert_eq!(parsed[1].urls[0], "turn:example.com:3478");
        assert_eq!(parsed.len(), 2);

        // TURN-only config still gets the default STUN servers prepended.
        let turn_only = WebRTCStream::parse_ice_servers("turn://u:p@example.com:3478");
        assert_eq!(turn_only[0].urls[0], DEFAULT_ICE_SERVERS[0].to_string());
        assert_eq!(turn_only[1].urls[0], "turn:example.com:3478");
    }

    #[test]
    fn test_endpoint_ice_policy_declaration() {
        // An envelope with the marker declares full ICE; everything else — no marker,
        // wrong value, foreign scheme, garbage — reads as the old Relay-only semantics.
        let marked =
            WebRTCStream::sdp_to_endpoint(r#"{"type":"offer","sdp":"v=0","ice_policy":"all"}"#);
        assert!(WebRTCStream::endpoint_declares_all_ice(&marked));

        let unmarked = WebRTCStream::sdp_to_endpoint(r#"{"type":"offer","sdp":"v=0"}"#);
        assert!(!WebRTCStream::endpoint_declares_all_ice(&unmarked));

        let wrong =
            WebRTCStream::sdp_to_endpoint(r#"{"type":"offer","sdp":"v=0","ice_policy":"relay"}"#);
        assert!(!WebRTCStream::endpoint_declares_all_ice(&wrong));

        assert!(!WebRTCStream::endpoint_declares_all_ice(""));
        assert!(!WebRTCStream::endpoint_declares_all_ice(
            "webrtc://not-base64!"
        ));
        assert!(!WebRTCStream::endpoint_declares_all_ice(
            "https://example.com"
        ));

        // The marker must be invisible to the plain RTCSessionDescription parse old peers do.
        let sdp_json = WebRTCStream::get_remote_offer(&marked).unwrap();
        serde_json::from_str::<
            webrtc::peer_connection::sdp::session_description::RTCSessionDescription,
        >(&sdp_json)
        .expect("extra envelope key must not break RTCSessionDescription parsing");
    }

    /// The live description once it has gathered something. Polls instead of awaiting
    /// `gathering_complete_promise`: a stream sits in the global `SESSIONS` for the whole wait, and
    /// waiting out gathering there is long enough to trip `test_cancelled_new_does_not_leak_the_pc`
    /// when the suite runs its tests in parallel. One candidate is all these tests need.
    /// Returns `None` on timeout rather than panicking: the caller must get to `close()` before
    /// it asserts, or a stranded pc fails `test_cancelled_new_does_not_leak_the_pc` as well and
    /// one root failure is reported as two.
    async fn first_gathered_description(stream: &WebRTCStream) -> Option<RTCSessionDescription> {
        timeout(Duration::from_secs(10), async {
            loop {
                if let Some(desc) = stream.pc.local_description().await {
                    if desc.sdp.contains("a=candidate:") {
                        return desc;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .ok()
    }

    /// The signalled endpoint and the live description must diverge. `pc.local_description()`
    /// appends every candidate gathered so far; the endpoint the peer is handed must not grow with
    /// them, because the rendezvous server delivers it to a UDP-registered peer as one datagram
    /// and a fragmented one is dropped without a trace on paths that discard fragments.
    #[tokio::test]
    async fn test_stored_endpoint_does_not_grow_with_the_live_description() {
        let offerer = WebRTCStream::new("", false, 20000).await.unwrap();
        let live = first_gathered_description(&offerer).await;
        let endpoint = offerer.local_endpoint().to_owned();
        offerer.close().await;

        // Some(_) is the assertion that the live description grew: the helper only returns once it
        // carries a candidate, so the endpoint below really had something to grow by.
        live.expect("no ICE candidate gathered within 10s");
        assert!(
            !WebRTCStream::get_remote_offer(&endpoint)
                .unwrap()
                .contains("a=candidate"),
            "the signalled endpoint grew candidates alongside the live description"
        );
        assert!(
            endpoint.len() <= WebRTCStream::UDP_ENDPOINT_BUDGET,
            "signalled endpoint is {} bytes, over the {} byte budget",
            endpoint.len(),
            WebRTCStream::UDP_ENDPOINT_BUDGET
        );
    }

    /// The split itself: candidates out, everything ICE and DTLS need to start in. A stripped
    /// endpoint the peer cannot consume would trade a silent drop for a silent failure.
    #[tokio::test]
    async fn test_trickle_endpoint_splits_candidates_off() {
        let offerer = WebRTCStream::new("", false, 20000).await.unwrap();
        let gathered = first_gathered_description(&offerer).await;
        offerer.close().await;
        let gathered = gathered.expect("no ICE candidate gathered within 10s");

        let endpoint = WebRTCStream::trickle_endpoint(&gathered, false).unwrap();
        let json = WebRTCStream::get_remote_offer(&endpoint).unwrap();
        assert!(!json.contains("a=candidate:"), "candidate survived the split");
        assert!(
            !json.contains("a=end-of-candidates"),
            "end-of-candidates would stop the remote agent waiting for the trickle"
        );
        for keep in [
            "m=application",
            "a=ice-ufrag:",
            "a=ice-pwd:",
            "a=fingerprint:",
            "a=setup:",
            "a=mid:",
            "a=sctp-port:",
        ] {
            assert!(json.contains(keep), "trickle endpoint dropped {}", keep);
        }
        assert!(
            endpoint.len() <= WebRTCStream::UDP_ENDPOINT_BUDGET,
            "stripped endpoint is {} bytes",
            endpoint.len()
        );
        // `parsed` is #[serde(skip)], so deserializing alone would accept any string as the SDP
        // body. Unmarshal it, which is also what the peer does, and require the fingerprint the
        // session key is derived from to have survived.
        let desc: RTCSessionDescription =
            serde_json::from_str(&json).expect("a stripped endpoint must deserialize");
        WebRTCStream::get_key_for_sdp(&desc)
            .expect("a stripped endpoint must still parse as SDP and keep its fingerprint");

        // `encode_endpoint`, which `get_local_endpoint` also goes through, holds the opposite
        // contract: carry whatever it is handed, candidates included. (What `get_local_endpoint`
        // adds on top — the gathering wait — is covered by test_webrtc_loopback_gathered_endpoints.)
        let kept = WebRTCStream::encode_endpoint(gathered.sdp_type, &gathered.sdp, false).unwrap();
        assert!(
            WebRTCStream::get_remote_offer(&kept)
                .unwrap()
                .contains("a=candidate:"),
            "encode_endpoint dropped the candidates it was handed"
        );
    }

    #[test]
    fn test_webrtc_session_key() {
        let mut sdp_str = "".to_owned();
        assert_eq!(
            WebRTCStream::get_key_for_sdp(
                &RTCSessionDescription::offer(sdp_str).unwrap_or_default()
            )
            .unwrap_or_default(),
            ""
        );

        sdp_str = "\
v=0
o=- 7400546379179479477 208696200 IN IP4 0.0.0.0
s=-
t=0 0
a=fingerprint:sha-256 97:52:D6:1F:1E:87:6C:DA:B8:21:95:64:A5:85:89:FA:02:71:C7:4D:B3:FD:25:92:40:FB:6B:65:24:3C:79:88
a=group:BUNDLE 0
a=extmap-allow-mixed
m=application 9 UDP/DTLS/SCTP webrtc-datachannel
c=IN IP4 0.0.0.0
a=setup:actpass
a=mid:0
a=sendrecv
a=sctp-port:5000
a=ice-ufrag:RMWjjpXfpXbDPdMz
a=ice-pwd:BtIqlWHfwhsJdFiBROeLuEbNmYfHxRfT".to_owned();
        assert_eq!(
            WebRTCStream::get_key_for_sdp(
                &RTCSessionDescription::offer(sdp_str).unwrap_or_default()
            ).unwrap_or_default(),
            "sha-256 97:52:D6:1F:1E:87:6C:DA:B8:21:95:64:A5:85:89:FA:02:71:C7:4D:B3:FD:25:92:40:FB:6B:65:24:3C:79:88"
        );

        sdp_str = "\
v=0
o=- 7400546379179479477 208696200 IN IP4 0.0.0.0
s=-
t=0 0
a=group:BUNDLE 0
a=extmap-allow-mixed
m=application 9 UDP/DTLS/SCTP webrtc-datachannel
c=IN IP4 0.0.0.0
a=fingerprint:sha-256 97:52:D6:1F:1E:87:6C:DA:B8:21:95:64:A5:85:89:FA:02:71:C7:4D:B3:FD:25:92:40:FB:6B:65:24:3C:79:88
a=setup:actpass
a=mid:0
a=sendrecv
a=sctp-port:5000
a=ice-ufrag:RMWjjpXfpXbDPdMz
a=ice-pwd:BtIqlWHfwhsJdFiBROeLuEbNmYfHxRfT".to_owned();
        assert_eq!(
            WebRTCStream::get_key_for_sdp(
                &RTCSessionDescription::offer(sdp_str).unwrap_or_default()
            ).unwrap_or_default(),
            "sha-256 97:52:D6:1F:1E:87:6C:DA:B8:21:95:64:A5:85:89:FA:02:71:C7:4D:B3:FD:25:92:40:FB:6B:65:24:3C:79:88"
        );

        sdp_str = "\
v=0
o=- 7400546379179479477 208696200 IN IP4 0.0.0.0
s=-
t=0 0
a=group:BUNDLE 0
a=extmap-allow-mixed
m=application 9 UDP/DTLS/SCTP webrtc-datachannel
c=IN IP4 0.0.0.0
a=setup:actpass
a=mid:0
a=sendrecv
a=sctp-port:5000
a=ice-ufrag:RMWjjpXfpXbDPdMz
a=ice-pwd:BtIqlWHfwhsJdFiBROeLuEbNmYfHxRfT"
            .to_owned();
        assert!(
            WebRTCStream::get_key_for_sdp(
                &RTCSessionDescription::offer(sdp_str).unwrap_or_default()
            )
            .is_err(),
            "can not find fingerprint attribute"
        );

        sdp_str = "\
v=0
o=- 7400546379179479477 208696200 IN IP4 0.0.0.0
s=-
t=0 0
a=group:BUNDLE 0
a=extmap-allow-mixed
m=audio 9 UDP/DTLS/SCTP webrtc-datachannel
c=IN IP4 0.0.0.0
a=fingerprint:sha-256 97:52:D6:1F:1E:87:6C:DA:B8:21:95:64:A5:85:89:FA:02:71:C7:4D:B3:FD:25:92:40:FB:6B:65:24:3C:79:88
a=setup:actpass
a=mid:0
a=sendrecv
a=sctp-port:5000
a=ice-ufrag:RMWjjpXfpXbDPdMz
a=ice-pwd:BtIqlWHfwhsJdFiBROeLuEbNmYfHxRfT".to_owned();
        assert!(
            WebRTCStream::get_key_for_sdp(
                &RTCSessionDescription::offer(sdp_str).unwrap_or_default()
            )
            .is_err(),
            "can not find datachannel fingerprint attribute"
        );

        assert!(
            WebRTCStream::get_key_for_sdp(
                &RTCSessionDescription::offer("".to_owned()).unwrap_or_default()
            )
            .is_err(),
            "invalid sdp should error"
        );

        assert!(
            WebRTCStream::get_key_for_sdp_json("{}").is_err(),
            "empty sdp json should error"
        );

        assert!(
            WebRTCStream::get_key_for_sdp_json("{ss}").is_err(),
            "invalid sdp json should error"
        );

        let endpoint = "webrtc://eyJ0eXBlIjoiYW5zd2VyIiwic2RwIjoidj0wXHJcbm89LSA0MTA1NDk3NTY2NDgyMTQzODEwIDYwMzk1NzQw\
MCBJTiBJUDQgMC4wLjAuMFxyXG5zPS1cclxudD0wIDBcclxuYT1maW5nZXJwcmludDpzaGEtMjU2IDYxOjYwOjc0OjQwOjI4OkNFOjBCOjBDOjc1OjRCOj\
EwOjlBOkVFOjc3OkY1OjQ0OjU3Ojg0OjUxOkRCOjA0OjkyOjRBOjEwOjFDOjRFOjVGOjdFOkYxOkIzOjcxOjIyXHJcbmE9Z3JvdXA6QlVORExFIDBcclxu\
YT1leHRtYXAtYWxsb3ctbWl4ZWRcclxubT1hcHBsaWNhdGlvbiA5IFVEUC9EVExTL1NDVFAgd2VicnRjLWRhdGFjaGFubmVsXHJcbmM9SU4gSVA0IDAuMC\
4wLjBcclxuYT1zZXR1cDphY3RpdmVcclxuYT1taWQ6MFxyXG5hPXNlbmRyZWN2XHJcbmE9c2N0cC1wb3J0OjUwMDBcclxuYT1pY2UtdWZyYWc6SHlnU1Rr\
V2RsRlpHRG1XWlxyXG5hPWljZS1wd2Q6SkJneFZWaGZveVhHdHZha1VWcnBQeHVOSVpMU3llS1pcclxuYT1jYW5kaWRhdGU6OTYzOTg4MzQ4IDEgdWRwID\
IxMzA3MDY0MzEgMTkyLjE2OC4xLjIgNjQwMDcgdHlwIGhvc3RcclxuYT1jYW5kaWRhdGU6OTYzOTg4MzQ4IDIgdWRwIDIxMzA3MDY0MzEgMTkyLjE2OC4x\
LjIgNjQwMDcgdHlwIGhvc3RcclxuYT1jYW5kaWRhdGU6MTg2MTA0NTE5MCAxIHVkcCAxNjk0NDk4ODE1IDE0LjIxMi42OC4xMiAyNzAwNCB0eXAgc3JmbH\
ggcmFkZHIgMC4wLjAuMCBycG9ydCA2NDAwOFxyXG5hPWNhbmRpZGF0ZToxODYxMDQ1MTkwIDIgdWRwIDE2OTQ0OTg4MTUgMTQuMjEyLjY4LjEyIDI3MDA0\
IHR5cCBzcmZseCByYWRkciAwLjAuMC4wIHJwb3J0IDY0MDA4XHJcbmE9ZW5kLW9mLWNhbmRpZGF0ZXNcclxuIn0=".to_owned();
        assert_eq!(
            WebRTCStream::get_key_for_sdp_json(
                &WebRTCStream::get_remote_offer(&endpoint).unwrap_or_default()
            ).unwrap_or_default(),
            "sha-256 61:60:74:40:28:CE:0B:0C:75:4B:10:9A:EE:77:F5:44:57:84:51:DB:04:92:4A:10:1C:4E:5F:7E:F1:B3:71:22"
        );
    }

    #[tokio::test]
    async fn test_webrtc_new_stream() {
        let mut endpoint = "webrtc://sdfsdf".to_owned();
        assert!(
            WebRTCStream::new(&endpoint, false, 10000).await.is_err(),
            "invalid webrtc endpoint should error"
        );

        endpoint = "wss://sdfsdf".to_owned();
        assert!(
            WebRTCStream::new(&endpoint, false, 10000).await.is_err(),
            "invalid webrtc endpoint should error"
        );

        let stream = WebRTCStream::new("", false, 10000)
            .await
            .expect("local webrtc endpoint should ok");
        // A raw WebRTCStream has no Drop: close it, or its session stays cached in SESSIONS
        // and pollutes cross-test assertions about the cache.
        stream.close().await;

        endpoint = "webrtc://eyJ0eXBlIjoiYW5zd2VyIiwic2RwIjoidj0wXHJcbm89LSA0MTA1NDk3NTY2NDgyMTQzODEwIDYwMzk1NzQw\
MCBJTiBJUDQgMC4wLjAuMFxyXG5zPS1cclxudD0wIDBcclxuYT1maW5nZXJwcmludDpzaGEtMjU2IDYxOjYwOjc0OjQwOjI4OkNFOjBCOjBDOjc1OjRCOj\
EwOjlBOkVFOjc3OkY1OjQ0OjU3Ojg0OjUxOkRCOjA0OjkyOjRBOjEwOjFDOjRFOjVGOjdFOkYxOkIzOjcxOjIyXHJcbmE9Z3JvdXA6QlVORExFIDBcclxu\
YT1leHRtYXAtYWxsb3ctbWl4ZWRcclxubT1hcHBsaWNhdGlvbiA5IFVEUC9EVExTL1NDVFAgd2VicnRjLWRhdGFjaGFubmVsXHJcbmM9SU4gSVA0IDAuMC\
4wLjBcclxuYT1zZXR1cDphY3RpdmVcclxuYT1taWQ6MFxyXG5hPXNlbmRyZWN2XHJcbmE9c2N0cC1wb3J0OjUwMDBcclxuYT1pY2UtdWZyYWc6SHlnU1Rr\
V2RsRlpHRG1XWlxyXG5hPWljZS1wd2Q6SkJneFZWaGZveVhHdHZha1VWcnBQeHVOSVpMU3llS1pcclxuYT1jYW5kaWRhdGU6OTYzOTg4MzQ4IDEgdWRwID\
IxMzA3MDY0MzEgMTkyLjE2OC4xLjIgNjQwMDcgdHlwIGhvc3RcclxuYT1jYW5kaWRhdGU6OTYzOTg4MzQ4IDIgdWRwIDIxMzA3MDY0MzEgMTkyLjE2OC4x\
LjIgNjQwMDcgdHlwIGhvc3RcclxuYT1jYW5kaWRhdGU6MTg2MTA0NTE5MCAxIHVkcCAxNjk0NDk4ODE1IDE0LjIxMi42OC4xMiAyNzAwNCB0eXAgc3JmbH\
ggcmFkZHIgMC4wLjAuMCBycG9ydCA2NDAwOFxyXG5hPWNhbmRpZGF0ZToxODYxMDQ1MTkwIDIgdWRwIDE2OTQ0OTg4MTUgMTQuMjEyLjY4LjEyIDI3MDA0\
IHR5cCBzcmZseCByYWRkciAwLjAuMC4wIHJwb3J0IDY0MDA4XHJcbmE9ZW5kLW9mLWNhbmRpZGF0ZXNcclxuIn0=".to_owned();
        assert!(
            WebRTCStream::new(&endpoint, false, 10000).await.is_err(),
            "connect to an 'answer' webrtc endpoint should error"
        );
    }

    #[tokio::test]
    async fn test_session_cleanup_only_removes_matching_peer() {
        let key = "test-session-cleanup".to_owned();
        let old_key = "test-session-cleanup-old".to_owned();
        let old = new_test_stream().await;
        let replacement = new_test_stream().await;
        let mut sessions = HashMap::new();
        sessions.insert(key.clone(), replacement.clone());

        assert!(WebRTCStream::remove_sessions_for_peer(&mut sessions, &old.pc).is_empty());
        assert!(Arc::ptr_eq(
            &sessions.get(&key).unwrap().pc,
            &replacement.pc,
        ));

        sessions.insert(old_key.clone(), old.clone());
        assert_eq!(
            WebRTCStream::remove_sessions_for_peer(&mut sessions, &old.pc),
            vec![old_key.clone()],
        );
        assert!(!sessions.contains_key(&old_key));
        assert!(Arc::ptr_eq(
            &sessions.get(&key).unwrap().pc,
            &replacement.pc,
        ));

        assert_eq!(
            WebRTCStream::remove_sessions_for_peer(&mut sessions, &replacement.pc),
            vec![key.clone()],
        );
        assert!(!sessions.contains_key(&key));

        old.pc.close().await.ok();
        replacement.pc.close().await.ok();
    }

    #[tokio::test]
    async fn test_webrtc_wait_connected_timeout() {
        let mut stream = WebRTCStream::new("", false, 100).await.unwrap();
        let err = stream.wait_connected(10).await.unwrap_err();
        assert!(err.to_string().contains("timeout"));
        stream.close().await; // see test_webrtc_new_stream: no Drop on a raw WebRTCStream
    }

    async fn connect_loopback() -> (WebRTCStream, WebRTCStream) {
        let mut offerer = WebRTCStream::new("", false, 20000).await.unwrap();
        let offer = offerer.local_endpoint().to_owned();
        let answerer = WebRTCStream::new(&offer, false, 20000).await.unwrap();
        let answer = answerer.local_endpoint().to_owned();
        offerer.set_remote_endpoint(&answer).await.unwrap();

        // Bridge trickle candidates directly between the two peers, both directions.
        let mut off_ice = offerer.take_local_ice_rx().unwrap();
        let mut ans_ice = answerer.take_local_ice_rx().unwrap();
        let answerer_for_ice = answerer.clone();
        let offerer_for_ice = offerer.clone();
        tokio::spawn(async move {
            while let Some(c) = off_ice.recv().await {
                let _ = answerer_for_ice.add_remote_ice_candidate(&c).await;
            }
        });
        tokio::spawn(async move {
            while let Some(c) = ans_ice.recv().await {
                let _ = offerer_for_ice.add_remote_ice_candidate(&c).await;
            }
        });

        offerer.wait_connected(20000).await.unwrap();
        let mut answerer = answerer;
        answerer.wait_connected(20000).await.unwrap();
        (offerer, answerer)
    }

    // next()'s teardown must not be cancellable: an awaited close that loses the select! race
    // against a consumer's timer strands the pc (is_closed already latched) and its SESSIONS
    // entry. `close_detached` is non-async, so what needs proving is that the handoff completes.
    #[tokio::test]
    async fn test_close_detached_completes_without_the_caller() {
        let (offerer, answerer) = connect_loopback().await;
        let key = format!("offer:{}", offerer.session_key());
        assert!(
            SESSIONS.lock().await.contains_key(&key),
            "offerer should be cached while live"
        );

        offerer.close_detached();
        drop(offerer);

        for _ in 0..200 {
            if !SESSIONS.lock().await.contains_key(&key) {
                answerer.close().await;
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("detached close never evicted the peer connection from SESSIONS");
    }

    // Whole messages are split out of the read buffer instead of copied, so the buffer is
    // consumed from the front and periodically re-initialized. Alternating whole and fragmented
    // messages exercises that against the accumulator path, and running well past one refill
    // exercises the refill itself — a boundary the fixed-size buffer never had.
    #[tokio::test]
    async fn test_webrtc_mixed_message_sizes_survive_scratch_refill() {
        let (mut offerer, mut answerer) = connect_loopback().await;

        // Sized either side of MAX_FRAGMENT_PAYLOAD, and enough rounds to consume several
        // SCRATCH_REFILL chunks.
        let sizes = [1usize, 64, 60_000, 60_001, 130_000, 7];
        for round in 0..40u8 {
            for &len in &sizes {
                let payload = Bytes::from(vec![round; len]);
                offerer.send_bytes(payload.clone()).await.unwrap();
                let got = timeout(Duration::from_secs(10), answerer.next())
                    .await
                    .expect("receiver starved")
                    .expect("stream ended")
                    .expect("read failed");
                assert_eq!(got.len(), len, "round {round}, len {len}");
                assert!(
                    got.iter().all(|&b| b == round),
                    "round {}, len {}: content or boundary corrupted",
                    round,
                    len
                );
            }
        }

        offerer.close().await;
        answerer.close().await;
    }

    // Owning the Stream owns the peer connection: dropping it must close the pc and evict the
    // session, without the owner having to remember to. Every exit path used to carry that
    // obligation, and the controlled side never honoured it.
    #[tokio::test]
    async fn dropping_the_stream_closes_the_peer_connection() {
        let offerer = WebRTCStream::new("", false, 20000).await.unwrap();
        let key = format!("offer:{}", offerer.session_key());
        assert!(
            SESSIONS.lock().await.contains_key(&key),
            "offerer should be cached while live"
        );

        // No explicit close anywhere: the stream simply goes out of scope, as it does on the
        // exits that forget.
        drop(crate::Stream::WebRTC(offerer));

        for _ in 0..200 {
            if !SESSIONS.lock().await.contains_key(&key) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("dropping the stream left the peer connection in SESSIONS");
    }

    // A replayed offer asking for a different ICE policy must not be handed the cached peer
    // connection. The lookup and the insert-time duplicate check read the same key, so the test
    // fails if either one stops applying `is_reusable_for` — which is how the guard was dead
    // code: the lookup rejected the entry, and the insert handed back the very same one.
    #[tokio::test]
    async fn test_cached_peer_is_not_reused_across_ice_policies() {
        let offerer = WebRTCStream::new("", false, 20000).await.unwrap();
        let offer = offerer.local_endpoint().to_owned();

        let all_ice = WebRTCStream::new(&offer, false, 20000).await.unwrap();
        assert!(!all_ice.relay_only);

        let relay_only = WebRTCStream::new(&offer, true, 20000).await.unwrap();
        assert!(
            relay_only.relay_only,
            "a Relay-only request was answered with the cached All-policy peer connection"
        );

        relay_only.close().await;
        all_ice.close().await;
        offerer.close().await;
    }

    // The local-candidate channel must close when the pc does. Its only sender lives inside the
    // on_ice_candidate handler, which close() does not clear, so without the teardown the
    // receiver stays open forever — and the forwarder loop this API asks callers to write holds
    // a stream clone while parked on recv(), keeping the pc alive past its own close. Gathering
    // complete drops the sender as well, and may beat the close here; a pc closed before that
    // has only the teardown, which is what this pins.
    #[tokio::test]
    async fn test_local_ice_channel_closes_with_the_peer_connection() {
        let offerer = WebRTCStream::new("", false, 20000).await.unwrap();
        let mut ice_rx = offerer.take_local_ice_rx().unwrap();

        // Exactly the loop every consumer writes, holding a clone of the stream.
        let forwarder_stream = offerer.clone();
        let forwarder = tokio::spawn(async move {
            while let Some(candidate) = ice_rx.recv().await {
                let _ = forwarder_stream.add_remote_ice_candidate(&candidate).await;
            }
        });

        offerer.close().await;
        drop(offerer);

        tokio::time::timeout(Duration::from_secs(20), forwarder)
            .await
            .expect("forwarder task outlived the peer connection")
            .unwrap();
    }

    // The channel must close when gathering does, with the pc still open: nothing can follow the
    // agent's last candidate, and a forwarder parked on recv() until the session ends holds its
    // signaling connection for that whole time — long after the server's idle close, as a socket
    // left in CLOSE_WAIT.
    #[tokio::test]
    async fn test_local_ice_channel_closes_when_gathering_completes() {
        let offerer = WebRTCStream::new("", false, 20000).await.unwrap();
        let mut ice_rx = offerer.take_local_ice_rx().unwrap();
        let drained = timeout(Duration::from_secs(20), async {
            while ice_rx.recv().await.is_some() {}
        })
        .await;
        // Close before asserting, or a failure here strands the pc and fails
        // `test_cancelled_new_does_not_leak_the_pc` as well.
        offerer.close().await;
        drained.expect("local ICE channel outlived gathering");
    }

    // Extra channels must not displace the bound one: the newcomer's on_open would push Open onto
    // the watch that gates send and recv, re-arming a session already latched Closed. Only the
    // bind-once guard is exercised; the ordered+reliable check cannot decide anything here.
    #[tokio::test]
    async fn test_webrtc_answerer_binds_only_the_first_data_channel() {
        use webrtc::data_channel::data_channel_init::RTCDataChannelInit;

        let mut offerer = WebRTCStream::new("", false, 20000).await.unwrap();
        // Replace the bootstrap channel's siblings: an unordered one and a duplicate.
        let unordered = offerer
            .pc
            .create_data_channel(
                "unordered",
                Some(RTCDataChannelInit {
                    ordered: Some(false),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        let duplicate = offerer
            .pc
            .create_data_channel("duplicate", None)
            .await
            .unwrap();

        let offer = offerer.local_endpoint().to_owned();
        let answerer = WebRTCStream::new(&offer, false, 20000).await.unwrap();
        let answer = answerer.local_endpoint().to_owned();
        offerer.set_remote_endpoint(&answer).await.unwrap();

        let mut off_ice = offerer.take_local_ice_rx().unwrap();
        let mut ans_ice = answerer.take_local_ice_rx().unwrap();
        let answerer_for_ice = answerer.clone();
        let offerer_for_ice = offerer.clone();
        tokio::spawn(async move {
            while let Some(c) = off_ice.recv().await {
                let _ = answerer_for_ice.add_remote_ice_candidate(&c).await;
            }
        });
        tokio::spawn(async move {
            while let Some(c) = ans_ice.recv().await {
                let _ = offerer_for_ice.add_remote_ice_candidate(&c).await;
            }
        });

        offerer.wait_connected(20000).await.unwrap();
        let mut answerer = answerer;
        answerer.wait_connected(20000).await.unwrap();

        // The bootstrap channel still carries data: the rejected siblings did not displace it.
        let payload = Bytes::from_static(b"bootstrap still bound");
        offerer.send_bytes(payload.clone()).await.unwrap();
        let got = tokio::time::timeout(Duration::from_secs(10), answerer.next())
            .await
            .expect("answerer starved")
            .expect("stream ended")
            .expect("read failed");
        assert_eq!(&got[..], &payload[..]);

        drop(unordered);
        drop(duplicate);
        offerer.close().await;
        answerer.close().await;
    }

    // One-shot callers exchange only the endpoints and never consume `take_local_ice_rx`.
    #[tokio::test]
    async fn test_webrtc_loopback_gathered_endpoints() {
        let connect = async {
            let mut offerer = WebRTCStream::new("", false, 20000).await.unwrap();
            let offer = offerer.get_local_endpoint().await.unwrap();
            let mut answerer = WebRTCStream::new(&offer, false, 20000).await.unwrap();
            let answer = answerer.get_local_endpoint().await.unwrap();
            offerer.set_remote_endpoint(&answer).await.unwrap();

            offerer.wait_connected(20000).await.unwrap();
            answerer.wait_connected(20000).await.unwrap();
            offerer.close().await;
            answerer.close().await;
        };
        timeout(Duration::from_secs(40), connect)
            .await
            .expect("gathered-endpoint WebRTC loopback did not complete in time");
    }

    // The state mapping the health flag is built from. ICE raises `Disconnected` only on a real
    // consent failure, which an in-process loopback cannot produce, so this drives the mapping
    // directly; the loopback test below covers the wiring from the flag out to callers.
    #[test]
    fn test_note_health_maps_only_the_transient_states() {
        use crate::webrtc::RTCPeerConnectionState;
        use std::sync::atomic::{AtomicBool, Ordering};
        let flag = AtomicBool::new(false);

        WebRTCStream::note_health(&flag, RTCPeerConnectionState::Disconnected);
        assert!(flag.load(Ordering::SeqCst), "Disconnected must raise the hint");

        WebRTCStream::note_health(&flag, RTCPeerConnectionState::Connected);
        assert!(!flag.load(Ordering::SeqCst), "Connected must clear it");

        // The terminal states have their own path and must not touch the hint: a session that
        // ends has no use for one, and clearing it here would hide a peer that went silent first.
        for terminal in [
            RTCPeerConnectionState::Failed,
            RTCPeerConnectionState::Closed,
        ] {
            WebRTCStream::note_health(&flag, RTCPeerConnectionState::Disconnected);
            WebRTCStream::note_health(&flag, terminal);
            assert!(
                flag.load(Ordering::SeqCst),
                "{} must leave the hint as it found it",
                terminal
            );
        }
    }

    // Pins the wiring and the polarity of the health flag: a pair that just connected must not
    // look suspect.
    #[tokio::test]
    async fn test_webrtc_disconnected_is_false_on_a_live_pair() {
        let body = async {
            let (offerer, answerer) = connect_loopback().await;
            assert!(!offerer.is_disconnected());
            assert!(!answerer.is_disconnected());
            offerer.close().await;
            answerer.close().await;
        };
        timeout(Duration::from_secs(30), body)
            .await
            .expect("WebRTC loopback did not complete in time");
    }

    // A message far above the fragment size must show as activity while it is still arriving:
    // `next()` yields nothing until the last fragment, so a receiver watching only completed
    // messages cannot tell a peer mid-transfer from one that died.
    #[tokio::test]
    async fn test_webrtc_rx_progress_moves_before_a_large_message_completes() {
        let body = async {
            let (mut offerer, mut answerer) = connect_loopback().await;

            offerer.send_raw(b"warmup".to_vec()).await.unwrap();
            assert_eq!(&answerer.next().await.unwrap().unwrap()[..], b"warmup");
            let baseline = answerer.rx_progress();

            // Large enough that it cannot land inside one poll of the loop below, so a probe
            // that only counted whole messages would leave the counter untouched throughout.
            let big = vec![0x5Au8; 4 * 1024 * 1024];
            let expected = big.len();
            let sender = tokio::spawn(async move { offerer.send_raw(big).await.map(|_| offerer) });

            // `next_timeout` returning None leaves the partial message in place, so the counter
            // is read at a point where nothing has been delivered. No select and no sleeping
            // sibling: the assertion cannot turn on which branch a poll happened to take.
            let mut moved_early = false;
            let mut got = None;
            for _ in 0..600 {
                match answerer.next_timeout(20).await {
                    Some(msg) => {
                        got = Some(msg);
                        break;
                    }
                    None => {
                        if answerer.rx_progress() > baseline {
                            moved_early = true;
                        }
                    }
                }
            }

            assert!(
                moved_early,
                "rx_progress must advance while the message is still incomplete"
            );
            assert_eq!(
                got.expect("message never completed").unwrap().len(),
                expected
            );
            let offerer = sender.await.unwrap().expect("send");
            // `WebRTCStream` has no `Drop`, so both pcs stay in `SESSIONS` unless closed here;
            // `test_cancelled_new_does_not_leak_the_pc` scans that map and would report them.
            offerer.close().await;
            answerer.close().await;
        };
        timeout(Duration::from_secs(60), body)
            .await
            .expect("WebRTC loopback did not complete in time");
    }

    // The bound `Stream::set_max_packet_length` lowers before authorization: a message above it
    // must end the connection as it arrives, not be reassembled. Only the receiver's bound moves,
    // so the sender still puts it on the wire, exactly as an unauthenticated peer would.
    #[tokio::test]
    async fn test_webrtc_max_packet_length_bounds_reassembly() {
        let body = async {
            let (mut offerer, mut answerer) = connect_loopback().await;
            answerer.set_max_packet_length(16 * 1024);

            offerer.send_raw(vec![0xCDu8; 8 * 1024]).await.unwrap();
            let got = answerer.next().await.unwrap().unwrap();
            assert_eq!(got.len(), 8 * 1024, "a message under the bound still arrives");

            offerer.send_raw(vec![0xCDu8; 200_000]).await.unwrap();
            match timeout(Duration::from_secs(10), answerer.next()).await {
                Ok(Some(Err(e))) => assert!(
                    e.to_string().contains("maximum frame size"),
                    "unexpected error: {}",
                    e
                ),
                Ok(Some(Ok(b))) => panic!("expected a refusal, got {} bytes", b.len()),
                Ok(None) => panic!("expected a refusal, got EOF"),
                Err(_) => panic!("answerer.next() hung on an oversize message"),
            }

            offerer.close().await;
            answerer.close().await;
        };
        timeout(Duration::from_secs(60), body)
            .await
            .expect("WebRTC loopback did not complete in time");
    }

    // The other half of the same lifecycle: what was refused while the bound was low arrives once
    // it is lifted, which is what authorization does on the server.
    #[tokio::test]
    async fn test_webrtc_max_packet_length_restores() {
        let body = async {
            let (mut offerer, mut answerer) = connect_loopback().await;
            answerer.set_max_packet_length(16 * 1024);

            offerer.send_raw(vec![0xCDu8; 8 * 1024]).await.unwrap();
            let got = answerer.next().await.unwrap().unwrap();
            assert_eq!(got.len(), 8 * 1024);

            answerer.set_max_packet_length(usize::MAX);
            offerer.send_raw(vec![0xCDu8; 200_000]).await.unwrap();
            let got = timeout(Duration::from_secs(10), answerer.next())
                .await
                .expect("answerer.next() hung after the bound was lifted")
                .unwrap()
                .unwrap();
            assert_eq!(got.len(), 200_000, "lifting the bound lets a large message through again");

            offerer.close().await;
            answerer.close().await;
        };
        timeout(Duration::from_secs(60), body)
            .await
            .expect("WebRTC loopback did not complete in time");
    }

    // In-process offerer<->answerer loopback exercising the send/next data plane that the framing,
    // empty-message, and EOF fixes live in. Connects over host candidates (works offline; any
    // configured/default STUN just fails in the background without blocking the host pair).
    #[tokio::test]
    async fn test_webrtc_loopback_roundtrip() {
        let connect = async {
            let (mut offerer, mut answerer) = connect_loopback().await;

            // Host-candidate loopback is direct, never TURN-relayed.
            assert_eq!(offerer.is_relayed().await, Some(false));

            // Small message.
            offerer.send_raw(b"hello".to_vec()).await.unwrap();
            let got = answerer.next().await.unwrap().unwrap();
            assert_eq!(&got[..], b"hello");

            // Empty message: must round-trip as an empty frame, not be seen as EOF.
            offerer.send_raw(Vec::new()).await.unwrap();
            let got = answerer.next().await.unwrap().unwrap();
            assert_eq!(got.len(), 0, "empty message must not be treated as EOF");

            // Payload far above the 64KB single-message cap: must be fragmented and reassembled.
            let big = vec![0xABu8; 200_000];
            offerer.send_raw(big.clone()).await.unwrap();
            let got = answerer.next().await.unwrap().unwrap();
            assert_eq!(
                got.len(),
                big.len(),
                "large message must survive fragmentation"
            );
            assert_eq!(&got[..], &big[..]);

            // Reverse direction.
            answerer.send_raw(b"world".to_vec()).await.unwrap();
            let got = offerer.next().await.unwrap().unwrap();
            assert_eq!(&got[..], b"world");

            // Peer close: the other side observes a clean EOF (None) or a close error, never a hang.
            offerer.close().await;
            match timeout(Duration::from_secs(10), answerer.next()).await {
                Ok(None) | Ok(Some(Err(_))) => {}
                Ok(Some(Ok(b))) => panic!("expected EOF after peer close, got {} bytes", b.len()),
                Err(_) => panic!("answerer.next() hung after peer close"),
            }
            answerer.close().await;
        };
        timeout(Duration::from_secs(40), connect)
            .await
            .expect("webrtc loopback did not complete in time");
    }

    // A client session runs on its own `#[tokio::main(flavor = "current_thread")]` runtime that
    // is dropped the moment io_loop returns, so a close spawned or awaited there can be killed
    // before (or worse, after) `close()` latches `is_closed`. Pin the production sequence over
    // `Stream::WebRTC`: `close_webrtc()` from a thread with no runtime at all, then Drop; the
    // peer must still see EOF — the closer thread, not any caller runtime, delivers it.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_session_end_close_reaches_the_peer() {
        let (offerer, mut answerer) = connect_loopback().await;
        let stream = crate::Stream::WebRTC(offerer);
        tokio::task::spawn_blocking(move || {
            stream.close_webrtc();
            drop(stream);
        })
        .await
        .expect("session thread");

        match timeout(Duration::from_secs(5), answerer.next()).await {
            Ok(None) | Ok(Some(Err(_))) => {}
            Ok(Some(Ok(b))) => panic!("expected EOF after session close, got {} bytes", b.len()),
            Err(_) => panic!("peer never observed the session-end close"),
        }
        answerer.close().await;
    }

    // The shared count, not any one handoff, decides: with a second claim outstanding on a pc
    // no one has adopted, dropping the first must leave it open for that caller, and dropping
    // the last must close it — an unanswered offerer never reaches a terminal ICE state itself.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_last_abandoned_claim_closes_an_unadopted_pc() {
        let builder = WEBRTC_RT
            .as_ref()
            .expect("WebRTC I/O runtime")
            .spawn(WebRTCStream::new_inner(
                String::new(),
                false,
                20000,
                true,
                false,
                false,
                true,
                crate::webrtc::IceInterfacePolicy::DefaultPublic,
                None,
                None,
            ))
            .await
            .expect("setup task")
            .expect("offerer builds");
        let stream = builder
            .stream
            .as_ref()
            .expect("a fresh handoff carries its stream")
            .clone();
        let key = format!("offer:{}", stream.session_key());
        let hit = NewStreamHandoff::claim(stream);

        drop(builder);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            SESSIONS.lock().await.contains_key(&key),
            "a claim was still outstanding, so the pc had to stay open"
        );

        drop(hit);
        for _ in 0..200 {
            if !SESSIONS.lock().await.contains_key(&key) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the last abandoned claim never closed the unadopted pc");
    }

    // `new_inner` caches the pc BEFORE its own `new()` returns, so a concurrent caller can hit
    // that cache and adopt the stream while the builder's handoff is still outstanding. Closing
    // on the builder's Drop then tears down a connection another caller is already using, so
    // abandonment has to be a property of the pc, not of one handoff.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_abandoned_builder_handoff_spares_an_adopted_pc() {
        // Exactly what `new()` does, minus the adoption: the setup task runs on WEBRTC_RT and
        // hands back a fresh, still-unadopted handoff.
        let builder = WEBRTC_RT
            .as_ref()
            .expect("WebRTC I/O runtime")
            .spawn(WebRTCStream::new_inner(
                String::new(),
                false,
                20000,
                true,
                false,
                false,
                true,
                crate::webrtc::IceInterfacePolicy::DefaultPublic,
                None,
                None,
            ))
            .await
            .expect("setup task")
            .expect("offerer builds");
        let stream = builder
            .stream
            .as_ref()
            .expect("a fresh handoff carries its stream")
            .clone();
        let key = format!("offer:{}", stream.session_key());
        assert!(
            SESSIONS.lock().await.contains_key(&key),
            "new_inner must cache the pc it built"
        );

        // The concurrent `new()`: a cache hit that takes the stream and goes on using it.
        let adopted = NewStreamHandoff::claim(stream)
            .into_inner()
            .expect("a cache hit hands the stream back");
        // ...and now the builder's `new()` is cancelled, so the runtime drops its handoff.
        drop(builder);

        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            SESSIONS.lock().await.contains_key(&key),
            "abandoning the builder's handoff closed a pc another caller had already adopted"
        );
        adopted.close_detached();
    }

    // End-to-end: cancel `new()` itself after its first poll (the spawn is already in flight)
    // and every session it transiently created must be closed and evicted again.
    //
    // The cancelled attempt's own key is unknowable here — its DTLS fingerprint is generated
    // inside the task that was abandoned — so what is watched for is a key that OUTLASTS the
    // window, not an instant with no new keys at all. Concurrent tests each close what they
    // create, so their keys come and go and drop out of the running intersection; a leaked pc
    // never does. Waiting for an empty difference instead made this test depend on the suite
    // having an idle moment, which `--test-threads=2` never gives it: one lane is this test for
    // the whole wait while the other keeps starting sessions.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_cancelled_new_does_not_leak_the_pc() {
        use std::collections::HashSet;
        let before: HashSet<String> = SESSIONS.lock().await.keys().cloned().collect();
        // Zero timeout: polls the future exactly once (spawning new_inner), then cancels it —
        // usually. The setup task runs on its own runtime and can finish inside that single poll,
        // and then `new()` hands back a live stream instead. `WebRTCStream` has no `Drop`, so
        // discarding that one is itself a leak, and this test would go on to report it as the
        // cancelled attempt's. Close what comes back and try for a real cancellation. Fewer test
        // threads make the setup task likelier to win, which is why this surfaced under
        // `--test-threads=2` and not at the default.
        let mut cancelled = false;
        for _ in 0..20 {
            match timeout(Duration::ZERO, WebRTCStream::new("", false, 20000)).await {
                Err(_) => {
                    cancelled = true;
                    break;
                }
                Ok(Ok(stream)) => stream.close().await,
                Ok(Err(_)) => {}
            }
        }
        assert!(cancelled, "new() never lost the race with its own cancellation");
        // Let the detached setup task finish (and insert its session) before sampling, or the
        // first sample is taken before the leak has formed and every later one intersects to
        // nothing.
        tokio::time::sleep(Duration::from_millis(500)).await;
        const ATTEMPTS: usize = 600; // 30s
        let mut persisted: Option<HashSet<String>> = None;
        for attempt in 1..=ATTEMPTS {
            let now: HashSet<String> = SESSIONS.lock().await.keys().cloned().collect();
            let new_keys: HashSet<String> = now.difference(&before).cloned().collect();
            persisted = Some(match persisted {
                None => new_keys,
                Some(prev) => prev.intersection(&new_keys).cloned().collect(),
            });
            let persisted_keys = persisted.as_ref().map_or(0, HashSet::len);
            if persisted_keys == 0 {
                return;
            }
            // Positional, not an inline `{persisted:?}`: on edition 2018 a lone-literal `panic!`
            // does not go through format_args and would print the placeholder verbatim.
            assert!(
                attempt < ATTEMPTS,
                "cancelled new() left a pc cached in SESSIONS (persisted: {:?})",
                persisted
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    // The production shape of a controller session end: the offerer was created on a session's
    // own current-thread runtime, the session queues its detached close and the runtime is
    // destroyed immediately after (io_loop returning drops it). The pc's sockets and its
    // ICE/DTLS/SCTP pump tasks must not die with that runtime, or the queued close completes
    // without ever putting close_notify on the wire and the peer waits out ICE decay. Gathered
    // (non-trickle) endpoints keep the cross-runtime signaling to two string handoffs.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_close_survives_creator_runtime_destruction() {
        // tokio oneshots for every handoff: their sends are synchronous, and the session side
        // awaits them INSIDE block_on — a current_thread runtime only drives its tasks while
        // being block_on-driven, and the offerer's SCTP/ICE pumps must stay live until the
        // answerer has confirmed the channel is open.
        let (offer_tx, offer_rx) = tokio::sync::oneshot::channel::<String>();
        let (answer_tx, answer_rx) = tokio::sync::oneshot::channel::<String>();
        let (go_tx, go_rx) = tokio::sync::oneshot::channel::<()>();
        let session = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("session runtime");
            let offerer = rt.block_on(async {
                let mut offerer = WebRTCStream::new("", false, 20000).await.unwrap();
                offer_tx
                    .send(offerer.get_local_endpoint().await.unwrap())
                    .unwrap();
                let answer = answer_rx.await.unwrap();
                offerer.set_remote_endpoint(&answer).await.unwrap();
                offerer.wait_connected(20000).await.unwrap();
                // Keep driving the runtime until the answerer confirms open, so the EOF
                // assertion — not connection setup — is what discriminates.
                go_rx.await.unwrap();
                offerer
            });
            // The session ends: queue the close, then destroy the runtime the pc was created
            // on — exactly what io_loop returning does.
            drop(crate::Stream::WebRTC(offerer));
            drop(rt);
        });

        let offer = offer_rx.await.expect("offer from session thread");
        let mut answerer = WebRTCStream::new(&offer, false, 20000).await.unwrap();
        answer_tx
            .send(answerer.get_local_endpoint().await.unwrap())
            .expect("answer to session thread");
        answerer.wait_connected(20000).await.unwrap();
        go_tx.send(()).expect("release session thread");
        session.join().expect("session thread");

        match timeout(Duration::from_secs(5), answerer.next()).await {
            Ok(None) | Ok(Some(Err(_))) => {}
            Ok(Some(Ok(b))) => panic!("expected EOF after session close, got {} bytes", b.len()),
            Err(_) => panic!("peer never observed the close after the creator runtime died"),
        }
        answerer.close().await;
    }

    // The peer-initiated end: `next()` hits EOF and fires its own `close_detached` before the
    // session's final close (here via `Stream`'s Drop) is issued. Both land on the serialized
    // closer thread, so the first runs to completion and the second is a benign no-op — the pc
    // must end up closed and evicted, never stranded by one closer cancelling the other.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_eof_close_then_drop_still_evicts() {
        let (mut offerer, answerer) = connect_loopback().await;
        let key = format!("offer:{}", offerer.session_key());
        answerer.close().await;
        match timeout(Duration::from_secs(5), offerer.next()).await {
            Ok(None) | Ok(Some(Err(_))) => {} // EOF path fired close_detached internally
            Ok(Some(Ok(b))) => panic!("expected EOF after peer close, got {} bytes", b.len()),
            Err(_) => panic!("offerer.next() hung after peer close"),
        }
        drop(crate::Stream::WebRTC(offerer)); // second close via Drop

        for _ in 0..200 {
            if !SESSIONS.lock().await.contains_key(&key) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("pc still cached after EOF close + Drop close");
    }

    // Both framing violations must end the stream. The empty-FRAG_MORE case is the one that
    // cannot be caught downstream: it adds nothing to the accumulator, so the MAX_FRAME_LENGTH
    // cap never trips and `next()` would otherwise spin for as long as the peer keeps writing.
    // The bad frame is injected mid-message so the branch's `acc` reset is exercised too.
    #[tokio::test]
    async fn test_webrtc_rejects_bad_fragment_framing() {
        // (raw frame, expected substring)
        let cases: [(&[u8], &str); 2] = [
            (&[0x2A, b'x'], "fragment header 42"),
            (&[FRAG_MORE], "carries no payload"),
        ];
        for (frame, want) in cases {
            let connect = async {
                let (offerer, mut answerer) = connect_loopback().await;
                let dc = offerer.detached_dc().await.unwrap();

                // Leave a partial message in the accumulator first, so the rejection has
                // something to discard. `send_bytes` only ever emits valid headers, so the bad
                // frame itself has to be written through the raw channel below it.
                let mut lead = BytesMut::with_capacity(1 + 8);
                lead.put_u8(FRAG_MORE);
                lead.put_slice(b"leading!");
                dc.write(&lead.freeze()).await.unwrap();
                dc.write(&bytes::Bytes::copy_from_slice(frame))
                    .await
                    .unwrap();

                let err = answerer
                    .next()
                    .await
                    .expect("bad framing must surface as an error, not EOF")
                    .expect_err("bad framing must be rejected");
                assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
                assert!(err.to_string().contains(want), "unexpected error: {}", err);

                offerer.close().await;
                answerer.close().await;
            };
            timeout(Duration::from_secs(40), connect)
                .await
                .expect("webrtc loopback did not complete in time");
        }
    }

    #[tokio::test]
    async fn test_webrtc_concurrent_large_sends_preserve_boundaries() {
        let connect = async {
            let (offerer, mut answerer) = connect_loopback().await;
            let mut sender_a = offerer.clone();
            let mut sender_b = offerer.clone();
            let expected_a = vec![0xAA; 200_000];
            let expected_b = vec![0xBB; 200_000];
            let payload_a = expected_a.clone();
            let payload_b = expected_b.clone();
            let barrier = Arc::new(Barrier::new(3));

            let barrier_a = barrier.clone();
            let send_a = tokio::spawn(async move {
                barrier_a.wait().await;
                sender_a.send_raw(payload_a).await
            });
            let barrier_b = barrier.clone();
            let send_b = tokio::spawn(async move {
                barrier_b.wait().await;
                sender_b.send_raw(payload_b).await
            });

            barrier.wait().await;
            let receive = async {
                let first = answerer.next().await.unwrap().unwrap();
                let second = answerer.next().await.unwrap().unwrap();
                (first, second)
            };
            let (send_a, send_b, (first, second)) = tokio::join!(send_a, send_b, receive);
            send_a.unwrap().unwrap();
            send_b.unwrap().unwrap();

            let boundaries_preserved = (first.as_ref() == expected_a.as_slice()
                && second.as_ref() == expected_b.as_slice())
                || (first.as_ref() == expected_b.as_slice()
                    && second.as_ref() == expected_a.as_slice());
            assert!(boundaries_preserved, "concurrent messages were interleaved");

            offerer.close().await;
            answerer.close().await;
        };
        timeout(Duration::from_secs(40), connect)
            .await
            .expect("concurrent WebRTC sends did not complete in time");
    }

    #[test]
    fn test_classify_nat_behavior() {
        use super::{classify_nat_behavior, NatBehavior};
        assert_eq!(classify_nat_behavior(&[]), NatBehavior::Unknown);
        assert_eq!(
            classify_nat_behavior(&["1.2.3.4:10000".parse().unwrap()]),
            NatBehavior::Unknown
        );
        assert_eq!(
            classify_nat_behavior(&[
                "1.2.3.4:10000".parse().unwrap(),
                "1.2.3.4:10000".parse().unwrap(),
            ]),
            NatBehavior::Cone
        );
        assert_eq!(
            classify_nat_behavior(&[
                "219.131.199.30:9860".parse().unwrap(),
                "219.131.199.30:9861".parse().unwrap(),
                "219.131.199.30:9862".parse().unwrap(),
            ]),
            NatBehavior::SequentialSymmetric(1)
        );
        assert_eq!(
            classify_nat_behavior(&[
                "27.42.98.156:2449".parse().unwrap(),
                "27.42.98.156:2451".parse().unwrap(),
            ]),
            NatBehavior::SequentialSymmetric(2)
        );
        assert_eq!(
            classify_nat_behavior(&[
                "219.131.199.30:9860".parse().unwrap(),
                "219.131.199.30:45123".parse().unwrap(),
            ]),
            NatBehavior::RandomSymmetric
        );
        assert_eq!(
            classify_nat_behavior(&[
                "27.42.98.156:2449".parse().unwrap(),
                "58.254.69.173:18710".parse().unwrap(),
            ]),
            NatBehavior::MultiIpCgnat
        );
    }

    #[test]
    fn test_stun_binding_request_and_xor_mapped_parse() {
        use super::{build_stun_binding_request, parse_stun_mapped_v4, IpAddr, Ipv4Addr, SocketAddr};
        let txid = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
        let req = build_stun_binding_request(txid);
        assert_eq!(&req[0..4], &[0x00, 0x01, 0x00, 0x00]);
        assert_eq!(&req[4..8], &0x2112_A442u32.to_be_bytes());
        assert_eq!(&req[8..20], &txid);

        // Craft a valid Binding Success Response with XOR-MAPPED-ADDRESS = 219.131.199.30:9862
        let ip = Ipv4Addr::new(219, 131, 199, 30);
        let port: u16 = 9862;
        let xport = port ^ 0x2112;
        let xip = u32::from(ip) ^ 0x2112_A442;
        let mut resp = Vec::new();
        resp.extend_from_slice(&0x0101u16.to_be_bytes());
        resp.extend_from_slice(&12u16.to_be_bytes());
        resp.extend_from_slice(&0x2112_A442u32.to_be_bytes());
        resp.extend_from_slice(&txid);
        resp.extend_from_slice(&0x0020u16.to_be_bytes());
        resp.extend_from_slice(&8u16.to_be_bytes());
        resp.extend_from_slice(&[0x00, 0x01]);
        resp.extend_from_slice(&xport.to_be_bytes());
        resp.extend_from_slice(&xip.to_be_bytes());

        assert_eq!(
            parse_stun_mapped_v4(&resp, &txid),
            Some(SocketAddr::new(IpAddr::V4(ip), port))
        );
        // Wrong txid rejected
        let wrong_txid = [9u8; 12];
        assert_eq!(parse_stun_mapped_v4(&resp, &wrong_txid), None);
    }

    #[test]
    fn test_parse_and_predict_remote_srflx_candidates() {
        use super::{parse_srflx_v4_candidate, RTCIceCandidateInit, RemoteSrflxTracker};
        let raw_sock_a_1 = "candidate:3531813286 1 udp 1694498815 219.131.199.30 9863 typ srflx raddr 192.168.1.179 rport 58688";
        let raw_sock_b_1 = "candidate:3531813287 1 udp 1694498815 219.131.199.30 9864 typ srflx raddr 192.168.1.179 rport 58689";
        let raw_sock_a_2 = "candidate:3531813288 1 udp 1694498815 219.131.199.30 9865 typ srflx raddr 192.168.1.179 rport 58688";
        assert_eq!(
            parse_srflx_v4_candidate(raw_sock_a_1),
            Some("219.131.199.30:9863".parse().unwrap())
        );
        // Private host candidate must NOT be parsed as public srflx
        assert_eq!(
            parse_srflx_v4_candidate("candidate:1 1 udp 2122260223 192.168.5.2 60880 typ host"),
            None
        );

        let mut tracker = RemoteSrflxTracker::default();
        let mut rx = tracker.subscribe();
        let mk = |c: &str| RTCIceCandidateInit {
            candidate: c.to_owned(),
            sdp_mid: Some("0".to_owned()),
            sdp_mline_index: Some(0),
            username_fragment: None,
        };

        // Host candidate increments remote_host counter only
        assert!(tracker
            .record_and_predict(&mk("candidate:1 1 udp 2122260223 10.13.13.3 60673 typ host"))
            .is_empty());

        // Single srflx observation: must NOT blindly synthesize +1..+6 predicted candidates
        assert!(tracker.record_and_predict(&mk(raw_sock_a_1)).is_empty());
        assert_eq!(
            rx.try_recv().ok(),
            Some("219.131.199.30:9863".parse().unwrap())
        );

        // Second srflx from a DIFFERENT local socket (different rport): must NOT infer stride!
        assert!(tracker.record_and_predict(&mk(raw_sock_b_1)).is_empty());
        assert_eq!(
            rx.try_recv().ok(),
            Some("219.131.199.30:9864".parse().unwrap())
        );

        // Second srflx from the EXACT SAME local socket (192.168.1.179:58688) with stride +2:
        // now verified same-socket stride synthesizes bounded predictions (+2, +4, +6).
        let preds = tracker.record_and_predict(&mk(raw_sock_a_2));
        assert_eq!(preds.len(), 3);
        assert!(preds[0].candidate.contains("219.131.199.30 9867 typ srflx"));
        assert!(preds[1].candidate.contains("219.131.199.30 9869 typ srflx"));
        assert!(preds[2].candidate.contains("219.131.199.30 9871 typ srflx"));

        // Duplicate candidate near same port bucket does not re-flood predictions
        assert!(tracker.record_and_predict(&mk(raw_sock_a_2)).is_empty());

        let stats = tracker.stats_snapshot();
        assert_eq!(stats.remote_host, 1);
        assert_eq!(stats.remote_srflx, 4);
        assert_eq!(stats.predicted_srflx, 3);
    }

    #[test]
    fn test_wg_selected_adapter_filter_regression() {
        use crate::webrtc::{
            should_allow_ice_interface, should_allow_ice_ip, IceInterfacePolicy,
        };
        // 1. Reproduce the exact v3.7 bug: DefaultPublic excludes PocketDeskWG so WAN ICE
        //    never leaks virtual tunnel interfaces.
        assert!(!should_allow_ice_interface(
            "PocketDeskWG",
            &IceInterfacePolicy::DefaultPublic,
            false
        ));
        assert!(!should_allow_ice_interface(
            "vEthernet (Default Switch)",
            &IceInterfacePolicy::DefaultPublic,
            false
        ));

        // 2. Fix: SelectedRoute admits built-in PocketDeskWG when selected by route/address.
        let wg_ip: std::net::IpAddr = "10.13.13.3".parse().unwrap();
        let lan_ip: std::net::IpAddr = "192.168.1.179".parse().unwrap();
        let wg_policy = IceInterfacePolicy::SelectedRoute {
            allowed_ips: vec![wg_ip],
            allowed_ifaces: vec!["PocketDeskWG".to_owned()],
        };
        assert!(should_allow_ice_interface("PocketDeskWG", &wg_policy, false));
        assert!(should_allow_ice_interface("pocketdeskwg", &wg_policy, false));
        assert!(!should_allow_ice_interface("Ethernet", &wg_policy, false));
        assert!(!should_allow_ice_interface("vEthernet (WSL)", &wg_policy, false));
        assert!(should_allow_ice_ip(wg_ip, &wg_policy, false));
        assert!(!should_allow_ice_ip(lan_ip, &wg_policy, false));

        // 3. Renamed WG adapter (e.g. "HomeTunnel0") with IP-only fallback (no iface name):
        let renamed_policy = IceInterfacePolicy::SelectedRoute {
            allowed_ips: vec![wg_ip],
            allowed_ifaces: Vec::new(),
        };
        assert!(should_allow_ice_interface("HomeTunnel0", &renamed_policy, false));
        assert!(should_allow_ice_interface("PocketDeskWG", &renamed_policy, false));
        assert!(!should_allow_ice_interface("docker0", &renamed_policy, false));
        assert!(!should_allow_ice_interface("vEthernet (WSL)", &renamed_policy, false));
        assert!(should_allow_ice_ip(wg_ip, &renamed_policy, false));
        assert!(!should_allow_ice_ip(lan_ip, &renamed_policy, false));

        // 4. Home gateway routed Mac LAN (Mac has no WG interface, accepts WG traffic on en0):
        let mac_lan_ip: std::net::IpAddr = "192.168.5.2".parse().unwrap();
        let mac_other_ip: std::net::IpAddr = "192.168.5.108".parse().unwrap();
        let mac_gw_policy = IceInterfacePolicy::SelectedRoute {
            allowed_ips: vec![mac_lan_ip],
            allowed_ifaces: vec!["en0".to_owned()],
        };
        assert!(should_allow_ice_interface("en0", &mac_gw_policy, false));
        assert!(!should_allow_ice_interface("en7", &mac_gw_policy, false));
        assert!(should_allow_ice_ip(mac_lan_ip, &mac_gw_policy, false));
        assert!(!should_allow_ice_ip(mac_other_ip, &mac_gw_policy, false));

        // 4b. PocketDesk v4.7: DefaultPublic preserves BOTH physical same-/24 NICs (en0 + en1)
        //     while excluding Tailscale / CGNAT overlay adapters & 100.64.0.0/10 IPs (eliminating
        //     Windows 10051 send errors without dropping Mac dual-NIC public egress paths).
        let primary_v4 = std::net::Ipv4Addr::new(192, 168, 5, 2);
        let other_subnet_ip: std::net::IpAddr = "10.0.0.5".parse().unwrap();
        let tailscale_ip: std::net::IpAddr = "100.64.0.9".parse().unwrap();
        let tailscale_ip2: std::net::IpAddr = "100.100.100.100".parse().unwrap();
        assert!(crate::webrtc::should_allow_ice_ip_with_primary(
            mac_lan_ip,
            &IceInterfacePolicy::DefaultPublic,
            false,
            Some(primary_v4)
        ));
        assert!(crate::webrtc::should_allow_ice_ip_with_primary(
            mac_other_ip,
            &IceInterfacePolicy::DefaultPublic,
            false,
            Some(primary_v4)
        ));
        assert!(crate::webrtc::should_allow_ice_ip_with_primary(
            other_subnet_ip,
            &IceInterfacePolicy::DefaultPublic,
            false,
            Some(primary_v4)
        ));
        assert!(!crate::webrtc::should_allow_ice_ip_with_primary(
            tailscale_ip,
            &IceInterfacePolicy::DefaultPublic,
            false,
            Some(primary_v4)
        ));
        assert!(!crate::webrtc::should_allow_ice_ip_with_primary(
            tailscale_ip2,
            &IceInterfacePolicy::DefaultPublic,
            false,
            Some(primary_v4)
        ));
        assert!(!should_allow_ice_interface(
            "Tailscale",
            &IceInterfacePolicy::DefaultPublic,
            false
        ));
        assert!(!should_allow_ice_interface(
            "utun3",
            &IceInterfacePolicy::DefaultPublic,
            false
        ));
        // SelectedRoute can still explicitly admit Tailscale / overlay when chosen by route.
        let ts_policy = IceInterfacePolicy::SelectedRoute {
            allowed_ips: vec![tailscale_ip],
            allowed_ifaces: vec!["Tailscale".to_owned()],
        };
        assert!(should_allow_ice_interface("Tailscale", &ts_policy, false));
        assert!(should_allow_ice_ip(tailscale_ip, &ts_policy, false));

        // 5. Pair local base addr parser (host & srflx related forms)
        assert_eq!(
            WebRTCStream::parse_local_base_from_pair_str(
                "(local) udp4 host 192.168.5.2:50488 -> (remote) udp4 host 10.13.13.3:57037"
            ),
            Some("192.168.5.2:50488".parse().unwrap())
        );
        assert_eq!(
            WebRTCStream::parse_local_base_from_pair_str(
                "(local) udp4 srflx 58.254.69.38:12148 related 192.168.5.2:50488 -> (remote) udp4 srflx 218.204.216.125:2174"
            ),
            Some("192.168.5.2:50488".parse().unwrap())
        );
    }

    #[tokio::test]
    async fn test_persistent_base_pool_integration_across_two_rounds() {
        use crate::webrtc::{
            PersistentIceBasePool, POCKETDESK_WEBRTC_PERSISTENT_BASE_POOL,
            POCKETDESK_WEBRTC_SINGLE_BASE_ICE,
        };
        assert!(POCKETDESK_WEBRTC_SINGLE_BASE_ICE);
        assert!(POCKETDESK_WEBRTC_PERSISTENT_BASE_POOL);

        let pool = PersistentIceBasePool::new();
        // Round 1 creates a pooled host socket on loopback (and any local NICs)
        let r1 = WebRTCStream::new_direct_only_with_pool("", 4000, true, Some(&pool))
            .await
            .expect("round 1 direct-only stream");
        // Allow gathering a brief moment so host base sockets populate
        tokio::time::sleep(Duration::from_millis(120)).await;
        let socks_r1 = pool.active_sockets();
        assert!(!socks_r1.is_empty(), "pool should retain at least one base socket");

        // Close Round 1 without migration -> pool MUST retain the exact same base sockets
        let _ = r1.close().await;
        let socks_after_r1 = pool.active_sockets();
        assert_eq!(socks_after_r1.len(), socks_r1.len());

        // Round 2 on the SAME pool MUST reuse the exact same (sock_id, local_addr) entries
        let r2 = WebRTCStream::new_direct_only_with_pool("", 4000, true, Some(&pool))
            .await
            .expect("round 2 direct-only stream");
        tokio::time::sleep(Duration::from_millis(120)).await;
        let socks_r2 = pool.active_sockets();
        for s1 in &socks_r1 {
            assert!(
                socks_r2.contains(s1),
                "round 2 should reuse base socket {:?}, got {:?}",
                s1,
                socks_r2
            );
        }

        let _ = r2.close().await;
        drop(pool);
    }

    #[tokio::test]
    async fn test_webrtc_cc_default_enabled_and_udp_buf_tuning() {
        // PocketDesk v4.0: WebRTC SCTP congestion control defaults to ON unless explicitly "N"/"false"/"0".
        assert!(WebRTCStream::parse_cc_enabled(""));
        assert!(WebRTCStream::parse_cc_enabled("Y"));
        assert!(WebRTCStream::parse_cc_enabled("true"));
        assert!(!WebRTCStream::parse_cc_enabled("N"));
        assert!(!WebRTCStream::parse_cc_enabled("false"));
        assert!(!WebRTCStream::parse_cc_enabled("0"));

        // Verify UDP socket buffer tuning runs cleanly on a bound socket without error.
        let sock = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        webrtc::util::vnet::net::tune_udp_socket_buffers_tokio(&sock);
    }

    #[tokio::test]
    async fn test_v47_foreground_attempt_handoff_registry_invariants() {
        use crate::webrtc::{
            claim_foreground_attempt, generate_attempt_id, get_or_create_controlled_fg_pool,
            register_foreground_attempt, revoke_foreground_attempt, AttemptRole,
            PersistentIceBasePool, WebRTCStream,
        };

        // 1. Endpoint attempt_id roundtrip (unknown JSON field safely parsed & bounded)
        let aid = generate_attempt_id();
        assert_eq!(aid.len(), 32);
        let ep = WebRTCStream::encode_endpoint_with_attempt(
            webrtc::peer_connection::sdp::sdp_type::RTCSdpType::Offer,
            "v=0\r\na=ice-ufrag:test1234\r\n",
            false,
            Some(&aid),
        )
        .unwrap();
        assert_eq!(WebRTCStream::endpoint_attempt_id(&ep).as_deref(), Some(aid.as_str()));

        // 2. Peer identity mismatch is rejected without consuming the entry
        let pool = Arc::new(PersistentIceBasePool::new());
        let _ng = register_foreground_attempt(
            aid.clone(),
            AttemptRole::Controller,
            Some("peer-A".to_owned()),
            Arc::clone(&pool),
            None,
        );
        assert_eq!(
            claim_foreground_attempt(&aid, AttemptRole::Controller, "peer-B").await.err(),
            Some("peer_identity_mismatch")
        );

        // 3. Matching authenticated peer claims once; second claim fails cleanly
        let (claimed, _ng2) = claim_foreground_attempt(&aid, AttemptRole::Controller, "peer-A")
            .await
            .expect("first claim succeeds");
        assert!(Arc::ptr_eq(&claimed, &pool));
        assert_eq!(
            claim_foreground_attempt(&aid, AttemptRole::Controller, "peer-A").await.err(),
            Some("attempt_not_found_or_expired")
        );

        // 4. Duplicate controlled PunchHole returns the EXACT same pool
        let aid_ctrl = generate_attempt_id();
        let (p1, _) = get_or_create_controlled_fg_pool(&aid_ctrl);
        let (p2, _) = get_or_create_controlled_fg_pool(&aid_ctrl);
        assert!(Arc::ptr_eq(&p1, &p2));
        assert!(revoke_foreground_attempt(&aid_ctrl, AttemptRole::Controlled));
        assert!(!revoke_foreground_attempt(&aid_ctrl, AttemptRole::Controlled));
    }
}
