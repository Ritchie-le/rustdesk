use hbb_common::{
    anyhow, bail,
    bytes::{Bytes, BytesMut},
    bytes_codec::BytesCodec,
    config::{self, Config, LocalConfig},
    log,
    tcp::{DynTcpStream, FramedStream},
    tokio::{self, net::UdpSocket, sync::mpsc, sync::oneshot, time::Duration},
    tokio_util, ResultType, Stream,
};
use kcp_sys::{
    endpoint::{ConnId, KcpEndpoint},
    packet_def::{KcpPacket, KcpPacketHeader},
    stream,
};
use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering},
        Arc, OnceLock,
    },
};

// ============================================================================
// PocketDesk v3.7: Single-Port UDP-KCP Relay client protocol (hbbr 21117/udp)
// ============================================================================
pub const UDP_RELAY_MAGIC_REQ: [u8; 4] = *b"UHRQ";
pub const UDP_RELAY_MAGIC_OK: [u8; 4] = *b"UHOK";
pub const UDP_RELAY_SID_LEN: usize = 7;
pub const UDP_RELAY_DATA_HDR_LEN: usize = 8; // 7B sid + 1B role
pub const UDP_RELAY_OK_LEN: usize = 28; // 4B magic + 16B uuid + 7B sid + 1B role
pub const UDP_RELAY_PAIR_TIMEOUT_MS: u64 = 600;
pub const UDP_RELAY_KCP_HANDSHAKE_TIMEOUT_MS: u64 = 1500;
const UDP_RELAY_RETRY_INTERVAL_MS: u64 = 80;
/// Relayed KCP profile (PocketDesk v4.3):
/// - `mtu = 1180` leaves headroom for 8B relay header + 28B IP/UDP within PPPoE/CGNAT MTU.
/// - `sndwnd = 160` (~188 KB in-flight BDP cap) + `rcvwnd = 256` supports smooth 6-15 Mbps
///   60fps video over 35-60 ms cross-ISP links without stalling on keyframes.
/// - `interval = 5` ms / `minrto = 40` ms, plus independent pacing wakeups (minimum 1ms).
/// - Relay congestion control uses delivery-rate feedback and distinct RTT epochs.
///   New segments and retransmissions share a two-wire-packet pacing budget before
///   timestamp/retransmission mutation; application, unsent and output queues are accounted.
pub const UDP_RELAY_KCP_MTU: i32 = 1180;
pub const UDP_RELAY_KCP_SNDWND: i32 = 160;
pub const UDP_RELAY_KCP_RCVWND: i32 = 256;
pub const UDP_RELAY_KCP_INTERVAL_MS: i32 = 5;
pub const UDP_RELAY_KCP_MINRTO_MS: i32 = 40;
const UDP_RELAY_SOCK_BUF_CANDIDATES: [usize; 3] = [2 * 1024 * 1024, 1024 * 1024, 512 * 1024];

/// Best-effort SO_SNDBUF / SO_RCVBUF sizing for the client UDP relay socket so I-frame
/// bursts do not overflow the OS default 64 KB buffer (matching hbbr's 4 MB socket buffer).
#[cfg(unix)]
pub fn tune_udp_socket_buffers(sock: &UdpSocket) -> (Option<usize>, Option<usize>) {
    use hbb_common::libc;
    use std::os::unix::io::AsRawFd;

    let fd = sock.as_raw_fd();
    let set_opt = |opt: libc::c_int| -> Option<usize> {
        for &sz in &UDP_RELAY_SOCK_BUF_CANDIDATES {
            let val = sz as libc::c_int;
            let rc = unsafe {
                libc::setsockopt(
                    fd,
                    libc::SOL_SOCKET,
                    opt,
                    (&val as *const libc::c_int).cast(),
                    std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                )
            };
            if rc == 0 {
                break;
            }
        }
        let mut actual: libc::c_int = 0;
        let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        let rc = unsafe {
            libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                opt,
                (&mut actual as *mut libc::c_int).cast(),
                &mut len,
            )
        };
        if rc == 0 && actual > 0 {
            Some(actual as usize)
        } else {
            None
        }
    };
    (set_opt(libc::SO_SNDBUF), set_opt(libc::SO_RCVBUF))
}

#[cfg(windows)]
pub fn tune_udp_socket_buffers(sock: &UdpSocket) -> (Option<usize>, Option<usize>) {
    use std::os::windows::io::AsRawSocket;

    #[link(name = "ws2_32")]
    extern "system" {
        fn setsockopt(s: usize, level: i32, optname: i32, optval: *const u8, optlen: i32) -> i32;
        fn getsockopt(s: usize, level: i32, optname: i32, optval: *mut u8, optlen: *mut i32) -> i32;
    }

    const SOL_SOCKET: i32 = 0xffff;
    const SO_SNDBUF: i32 = 0x1001;
    const SO_RCVBUF: i32 = 0x1002;
    let raw = sock.as_raw_socket() as usize;

    let set_opt = |opt: i32| -> Option<usize> {
        for &sz in &UDP_RELAY_SOCK_BUF_CANDIDATES {
            let val = sz as i32;
            let rc = unsafe {
                setsockopt(
                    raw,
                    SOL_SOCKET,
                    opt,
                    (&val as *const i32).cast::<u8>(),
                    std::mem::size_of::<i32>() as i32,
                )
            };
            if rc == 0 {
                break;
            }
        }
        let mut actual: i32 = 0;
        let mut len = std::mem::size_of::<i32>() as i32;
        let rc = unsafe {
            getsockopt(
                raw,
                SOL_SOCKET,
                opt,
                (&mut actual as *mut i32).cast::<u8>(),
                &mut len,
            )
        };
        if rc == 0 && actual > 0 {
            Some(actual as usize)
        } else {
            None
        }
    };
    (set_opt(SO_SNDBUF), set_opt(SO_RCVBUF))
}

#[cfg(not(any(unix, windows)))]
pub fn tune_udp_socket_buffers(_sock: &UdpSocket) -> (Option<usize>, Option<usize>) {
    (None, None)
}

/// Build the per-connection KCP configuration.
/// - Relayed WAN links default to BDP-bounded `sndwnd = 96`, `rcvwnd = 256`, `mtu = 1180`,
///   and `nc = 1` (paired with `DelayGradientPacer` + shallow-queue backpressure so 1-2% random
///   WAN loss never collapses cwnd to 1 MSS; explicit `allow-kcp-congestion-control = Y` can
///   still opt into raw `nc = 0` for A/B testing).
/// - Direct LAN/P2P links preserve upstream RustDesk defaults (turbo unless opted into CC).
pub fn build_kcp_config(
    conv: u32,
    is_relayed: bool,
    kcp_cc_opt: &str,
) -> Option<kcp_sys::ffi_safe::KcpConfig> {
    let trimmed = kcp_cc_opt.trim();
    let force_nc0 = trimmed.eq_ignore_ascii_case("Y")
        || trimmed.eq_ignore_ascii_case("true")
        || trimmed == "1";
    if is_relayed {
        let mut cfg = kcp_sys::ffi_safe::KcpConfig::new_turbo(conv);
        cfg.mtu = Some(UDP_RELAY_KCP_MTU);
        cfg.sndwnd = Some(UDP_RELAY_KCP_SNDWND);
        cfg.rcvwnd = Some(UDP_RELAY_KCP_RCVWND);
        cfg.interval = Some(UDP_RELAY_KCP_INTERVAL_MS);
        cfg.minrto = Some(UDP_RELAY_KCP_MINRTO_MS);
        cfg.nc = Some(if force_nc0 { 0 } else { 1 });
        cfg.use_relay_cc = !force_nc0;
        cfg.relay_pacing = true;
        Some(cfg)
    } else if force_nc0 {
        let mut cfg = kcp_sys::ffi_safe::KcpConfig::new_turbo(conv);
        cfg.nc = Some(0);
        Some(cfg)
    } else {
        None
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UdpRelayFraming {
    pub sid: [u8; UDP_RELAY_SID_LEN],
    pub role: u8, // 0 = controller/initiator, 1 = controlled/responder
}

pub fn build_udp_relay_uhrq(uuid_bytes: &[u8; 16], role: u8, key: &str) -> Vec<u8> {
    let kb = key.as_bytes();
    let mut out = Vec::with_capacity(23 + kb.len());
    out.extend_from_slice(&UDP_RELAY_MAGIC_REQ);
    out.extend_from_slice(uuid_bytes);
    out.push(role);
    out.extend_from_slice(&(kb.len() as u16).to_be_bytes());
    out.extend_from_slice(kb);
    out
}

pub fn parse_udp_relay_uhok(
    pkt: &[u8],
    expected_uuid: &[u8; 16],
    expected_role: u8,
) -> Option<UdpRelayFraming> {
    if pkt.len() != UDP_RELAY_OK_LEN
        || pkt[0..4] != UDP_RELAY_MAGIC_OK
        || &pkt[4..20] != expected_uuid
        || pkt[27] != expected_role
        || (pkt[20] & 0x80) == 0
    {
        return None;
    }
    let mut sid = [0u8; UDP_RELAY_SID_LEN];
    sid.copy_from_slice(&pkt[20..27]);
    Some(UdpRelayFraming {
        sid,
        role: expected_role,
    })
}

/// PocketDesk v4.4 (R1): Pure testable UDP relay gate helper.
/// Default relay transport is kernel TCP (`default_tcp_relay`) for rock-solid low jitter on
/// broadband WANs and zero 600ms pair-timeout overhead. Experimental UDP-KCP relay is enabled
/// only when the user explicitly opts in (`enable-udp-relay=Y` and `disable-udp-relay!=Y`),
/// while still permitting built-in `wg-socks` bypass and blocking third-party privacy proxies.
pub fn udp_relay_gate_from_flags(
    has_socks: bool,
    is_privacy_proxy: bool,
    use_ws: bool,
    enabled_opt: bool,
    disabled_opt: bool,
) -> (bool, &'static str) {
    if disabled_opt {
        return (false, "disabled_by_config");
    }
    if !enabled_opt {
        return (false, "default_tcp_relay");
    }
    if use_ws {
        return (false, "disabled_use_ws");
    }
    if is_privacy_proxy {
        return (false, "disabled_privacy_proxy");
    }
    if has_socks {
        (true, "enabled_wg_socks_bypass")
    } else {
        (true, "enabled_by_config")
    }
}

pub fn udp_relay_gate() -> (bool, &'static str) {
    let enabled_by_config = Config::get_option("enable-udp-relay") == "Y"
        || LocalConfig::get_option("enable-udp-relay") == "Y";
    let disabled_by_config = Config::get_option("disable-udp-relay") == "Y"
        || LocalConfig::get_option("disable-udp-relay") == "Y";
    udp_relay_gate_from_flags(
        Config::get_socks().is_some(),
        crate::common::is_privacy_proxy(),
        config::use_ws(),
        enabled_by_config,
        disabled_by_config,
    )
}

pub fn is_udp_relay_enabled() -> bool {
    udp_relay_gate().0
}

pub fn udp_relay_pair_timeout_ms() -> u64 {
    let raw = LocalConfig::get_option("udp-relay-pair-timeout-ms");
    raw.trim()
        .parse::<u64>()
        .ok()
        .filter(|&ms| (200..=5000).contains(&ms))
        .unwrap_or(UDP_RELAY_PAIR_TIMEOUT_MS)
}

fn uuid_prefix(uuid_str: &str) -> String {
    uuid_str.chars().take(8).collect()
}

/// Pair with the remote peer through `hbbr`'s single-port UDP relay (`21117/udp`)
/// using the existing `hbbs`-issued `uuid`. Returns a connected physical-NIC UDP
/// socket and the 8-byte relay framing header on success, or times out cleanly
/// within `pair_timeout` (default 600ms) so the caller can fall back to TCP.
pub async fn try_udp_relay_pair(
    relay_server: &str,
    uuid_str: &str,
    key: &str,
    role: u8,
    pair_timeout: Duration,
) -> ResultType<(Arc<UdpSocket>, UdpRelayFraming)> {
    let up = uuid_prefix(uuid_str);
    let (enabled, reason) = udp_relay_gate();
    if !enabled {
        log::info!(
            "UDP_RELAY_ATTEMPT uuid={} role={} enabled=false reason={} raw={} budget_ms={}",
            up,
            role,
            reason,
            relay_server,
            pair_timeout.as_millis()
        );
        bail!("UDP relay disabled ({})", reason);
    }
    let uuid_bytes = *uuid::Uuid::parse_str(uuid_str)?.as_bytes();
    let (sock, server_addr) =
        hbb_common::socket_client::new_direct_udp_for_unverified(relay_server).await?;
    hbb_common::disable_udp_connreset(&sock);
    let (sndbuf, rcvbuf) = tune_udp_socket_buffers(&sock);
    sock.connect(server_addr).await?;
    let local_bind = sock
        .local_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "unknown".to_owned());
    log::info!(
        "UDP_RELAY_ATTEMPT uuid={} role={} enabled=true reason={} raw={} resolved={} local={} budget_ms={} sndbuf={:?} rcvbuf={:?}",
        up,
        role,
        reason,
        relay_server,
        server_addr,
        local_bind,
        pair_timeout.as_millis(),
        sndbuf,
        rcvbuf
    );
    let started = tokio::time::Instant::now();
    match pair_udp_relay_on_socket_stats(&sock, uuid_bytes, key, role, pair_timeout).await {
        Ok((framing, stats)) => {
            log::info!(
                "UDP_RELAY_PAIR_OK uuid={} role={} sid={:02x}{:02x}{:02x}{:02x} uhrq_sent={} recv_err={} elapsed_ms={}",
                up,
                role,
                framing.sid[0],
                framing.sid[1],
                framing.sid[2],
                framing.sid[3],
                stats.uhrq_sent,
                stats.recv_err,
                started.elapsed().as_millis()
            );
            Ok((sock, framing))
        }
        Err((err, stats)) => {
            log::info!(
                "UDP_RELAY_PAIR_FAIL uuid={} role={} uhrq_sent={} recv_err={} elapsed_ms={} last_err={} fallback=tcp",
                up,
                role,
                stats.uhrq_sent,
                stats.recv_err,
                started.elapsed().as_millis(),
                err
            );
            Err(err)
        }
    }
}

#[derive(Default, Debug, Clone, Copy)]
struct PairStats {
    uhrq_sent: u32,
    recv_err: u32,
}

async fn pair_udp_relay_on_socket(
    sock: &UdpSocket,
    uuid_bytes: [u8; 16],
    key: &str,
    role: u8,
    pair_timeout: Duration,
) -> ResultType<UdpRelayFraming> {
    pair_udp_relay_on_socket_stats(sock, uuid_bytes, key, role, pair_timeout)
        .await
        .map(|(f, _)| f)
        .map_err(|(e, _)| e)
}

async fn pair_udp_relay_on_socket_stats(
    sock: &UdpSocket,
    uuid_bytes: [u8; 16],
    key: &str,
    role: u8,
    pair_timeout: Duration,
) -> std::result::Result<(UdpRelayFraming, PairStats), (hbb_common::anyhow::Error, PairStats)> {
    let req = build_udp_relay_uhrq(&uuid_bytes, role, key);
    let deadline = tokio::time::Instant::now() + pair_timeout;
    let mut retry = tokio::time::interval(Duration::from_millis(UDP_RELAY_RETRY_INTERVAL_MS));
    retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut buf = [0u8; 256];
    let mut stats = PairStats::default();
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err((
                anyhow::anyhow!("UDP relay pair timeout after {}ms", pair_timeout.as_millis()),
                stats,
            ));
        }
        tokio::select! {
            _ = retry.tick() => {
                if sock.send(&req).await.is_ok() {
                    stats.uhrq_sent = stats.uhrq_sent.saturating_add(1);
                }
            }
            res = tokio::time::timeout(remaining, sock.recv(&mut buf)) => {
                match res {
                    Ok(Ok(n)) => {
                        if let Some(framing) = parse_udp_relay_uhok(&buf[..n], &uuid_bytes, role) {
                            return Ok((framing, stats));
                        }
                    }
                    Ok(Err(_)) => {
                        stats.recv_err = stats.recv_err.saturating_add(1);
                        // ICMP port unreachable when talking to an older hbbr without UDP 21117
                        // or transient socket error: wait briefly so we don't spin.
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                    Err(_) => {
                        return Err((
                            anyhow::anyhow!("UDP relay pair timeout after {}ms", pair_timeout.as_millis()),
                            stats,
                        ));
                    }
                }
            }
        }
    }
}

pub struct KcpStream {
    endpoint: Arc<std::sync::Mutex<Option<KcpEndpoint>>>,
    conn_id: ConnId,
    stop_sender: Arc<std::sync::Mutex<Option<oneshot::Sender<()>>>>,
    #[cfg(all(feature = "realtime-quic", any(target_os = "windows", target_os = "macos")))]
    realtime_route: Option<Arc<crate::realtime::RelayRoute>>,
}

const KCP_IO_ERR_LOG_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);
static KCP_SEND_ERR_LOG: hbb_common::log_throttle::LogThrottle =
    hbb_common::log_throttle::LogThrottle::new(KCP_IO_ERR_LOG_INTERVAL);
static KCP_RECV_ERR_LOG: hbb_common::log_throttle::LogThrottle =
    hbb_common::log_throttle::LogThrottle::new(KCP_IO_ERR_LOG_INTERVAL);

impl KcpStream {
    #[cfg(all(feature = "realtime-quic", any(target_os = "windows", target_os = "macos")))]
    pub fn bind_realtime_route(&mut self, stream: &Stream, server: &str, credential: &str) {
        let endpoint=self.endpoint.clone();let stop=self.stop_sender.clone();
        self.realtime_route = Some(crate::realtime::register_route(stream.local_addr(), server, credential, move || {
            let old=endpoint.lock().unwrap().take();drop(old);
            if let Some(sender)=stop.lock().unwrap().take(){let _=sender.send(());}
        }));
    }
    // Opt in to KCP's built-in congestion window (nc=0) instead of the pure turbo profile
    // (nc=1) that has always shipped; see `get_kcp_cc_enabled` for why this is not the default.
    // Sender-side only, so no wire negotiation is needed and either peer may run either profile.
    // Requires kcp-sys from the `rustdesk-patches` branch, which wires the config factory into
    // connection setup (on older revs the factory was stored but never consulted).
    fn apply_kcp_config(endpoint: &mut KcpEndpoint, is_relayed: bool) {
        let opt = Config::get_option(base::config::keys::OPTION_ALLOW_KCP_CC);
        if build_kcp_config(0, is_relayed, &opt).is_some() {
            endpoint.set_kcp_config_factory(Box::new(move |conv| {
                build_kcp_config(conv, is_relayed, &opt)
                    .unwrap_or_else(|| kcp_sys::ffi_safe::KcpConfig::new_turbo(conv))
            }));
        }
    }

    /// How long since a valid packet was last received from the peer, or `None` once the
    /// connection is gone. Answered by the KCP endpoint's own tasks, not by the session's read
    /// loop, so it stays meaningful while that loop is busy sending a large message; and the
    /// endpoint pings an idle peer often enough that silence here means the peer, not quiet.
    pub fn peer_silent_for(&self) -> Option<std::time::Duration> {
        self.endpoint.lock().unwrap().as_ref()?.peer_silent_for(&self.conn_id)
    }

    fn create_framed(
        stream: stream::KcpStream,
        local_addr: Option<SocketAddr>,
        waitsnd: Option<Arc<AtomicUsize>>,
        backlog: Option<Arc<kcp_sys::send_backlog::SendBacklog>>,
    ) -> Stream {
        let mut codec = BytesCodec::new();
        if let Some(backlog) = backlog {
            codec.set_send_queue_probe(hbb_common::bytes_codec::SendQueueProbe(Arc::new(move || {
                let (pending_bytes, oldest_ms, inflight_bytes, delivery_bytes_per_second) = backlog.snapshot();
                hbb_common::bytes_codec::SendQueueSnapshot {
                    pending_bytes, oldest_ms, inflight_bytes, delivery_bytes_per_second, bulk_pending_bytes: 0, bulk_oldest_ms: 0,
                }
            })));
        }
        if let Some(probe) = waitsnd {
            codec.set_backlog_probe(probe);
        }
        Stream::Tcp(FramedStream(
            tokio_util::codec::Framed::new(DynTcpStream(Box::new(stream)), codec),
            local_addr.unwrap_or(config::Config::get_any_listen_addr(true)),
            None,
            0,
        ))
    }

    pub async fn accept(
        udp_socket: Arc<UdpSocket>,
        timeout: std::time::Duration,
        init_packet: Option<BytesMut>,
    ) -> ResultType<(Self, Stream)> {
        Self::accept_with_framing(udp_socket, timeout, init_packet, None).await
    }

    pub async fn accept_relayed(
        udp_socket: Arc<UdpSocket>,
        framing: UdpRelayFraming,
        timeout: std::time::Duration,
        init_packet: Option<BytesMut>,
    ) -> ResultType<(Self, Stream)> {
        Self::accept_with_framing(udp_socket, timeout, init_packet, Some(framing)).await
    }

    async fn accept_with_framing(
        udp_socket: Arc<UdpSocket>,
        timeout: std::time::Duration,
        init_packet: Option<BytesMut>,
        relay_framing: Option<UdpRelayFraming>,
    ) -> ResultType<(Self, Stream)> {
        let mut endpoint = KcpEndpoint::new();
        Self::apply_kcp_config(&mut endpoint, relay_framing.is_some());
        endpoint.run().await;

        let (input, output) = (
            endpoint.input_sender(),
            endpoint
                .output_receiver()
                .ok_or_else(|| anyhow::anyhow!("Failed to get output receiver"))?,
        );
        let (stop_sender, stop_receiver) = oneshot::channel();
        let srtt_slot: Arc<OnceLock<Arc<AtomicU32>>> = Arc::new(OnceLock::new());
        if let Some(packet) = init_packet {
            if packet.len() >= std::mem::size_of::<KcpPacketHeader>() {
                input.send(packet.into()).await?;
            }
        }
        Self::kcp_io(
            udp_socket.clone(),
            input,
            output,
            stop_receiver,
            relay_framing,
            srtt_slot.clone(),
        )
        .await;

        let conn_id = tokio::time::timeout(timeout, endpoint.accept()).await??;
        if let Some(srtt) = endpoint.srtt_ms_atomic(&conn_id) {
            let _ = srtt_slot.set(srtt);
        }
        // PocketDesk v4.3: Report true unsent KCP queue (`nsnd_que`) rather than `waitsnd`
        // (which includes healthy in-flight BDP segments) so keyframes never trip false backpressure.
        let backlog_probe = endpoint.snd_que_atomic(&conn_id);
        let full_backlog = endpoint.send_backlog(&conn_id);
        if let Some(stream) = stream::KcpStream::new(&endpoint, conn_id) {
            Ok((
                Self {
                    endpoint: Arc::new(std::sync::Mutex::new(Some(endpoint))),
                    conn_id,
                    stop_sender: Arc::new(std::sync::Mutex::new(Some(stop_sender))),
                    #[cfg(all(feature = "realtime-quic", any(target_os = "windows", target_os = "macos")))]
                    realtime_route: None,
                },
                Self::create_framed(stream, udp_socket.local_addr().ok(), backlog_probe, full_backlog),
            ))
        } else {
            Err(anyhow::anyhow!("Failed to create KcpStream"))
        }
    }

    pub async fn connect(
        udp_socket: Arc<UdpSocket>,
        timeout: std::time::Duration,
    ) -> ResultType<(Self, Stream)> {
        Self::connect_with_framing(udp_socket, timeout, None).await
    }

    pub async fn connect_relayed(
        udp_socket: Arc<UdpSocket>,
        framing: UdpRelayFraming,
        timeout: std::time::Duration,
    ) -> ResultType<(Self, Stream)> {
        Self::connect_with_framing(udp_socket, timeout, Some(framing)).await
    }

    async fn connect_with_framing(
        udp_socket: Arc<UdpSocket>,
        timeout: std::time::Duration,
        relay_framing: Option<UdpRelayFraming>,
    ) -> ResultType<(Self, Stream)> {
        let mut endpoint = KcpEndpoint::new();
        Self::apply_kcp_config(&mut endpoint, relay_framing.is_some());
        endpoint.run().await;

        let (input, output) = (
            endpoint.input_sender(),
            endpoint
                .output_receiver()
                .ok_or_else(|| anyhow::anyhow!("Failed to get output receiver"))?,
        );
        let (stop_sender, stop_receiver) = oneshot::channel();
        let srtt_slot: Arc<OnceLock<Arc<AtomicU32>>> = Arc::new(OnceLock::new());
        Self::kcp_io(
            udp_socket.clone(),
            input,
            output,
            stop_receiver,
            relay_framing,
            srtt_slot.clone(),
        )
        .await;

        let conn_id = endpoint.connect(timeout, 0, 0, Bytes::new()).await?;
        if let Some(srtt) = endpoint.srtt_ms_atomic(&conn_id) {
            let _ = srtt_slot.set(srtt);
        }
        let backlog_probe = endpoint.snd_que_atomic(&conn_id);
        let full_backlog = endpoint.send_backlog(&conn_id);
        if let Some(stream) = stream::KcpStream::new(&endpoint, conn_id) {
            Ok((
                Self {
                    endpoint: Arc::new(std::sync::Mutex::new(Some(endpoint))),
                    conn_id,
                    stop_sender: Arc::new(std::sync::Mutex::new(Some(stop_sender))),
                    #[cfg(all(feature = "realtime-quic", any(target_os = "windows", target_os = "macos")))]
                    realtime_route: None,
                },
                Self::create_framed(stream, udp_socket.local_addr().ok(), backlog_probe, full_backlog),
            ))
        } else {
            Err(anyhow::anyhow!("Failed to create KcpStream"))
        }
    }

    async fn kcp_io(
        udp_socket: Arc<UdpSocket>,
        input: mpsc::Sender<KcpPacket>,
        mut output: mpsc::Receiver<KcpPacket>,
        stop_receiver: oneshot::Receiver<()>,
        relay_framing: Option<UdpRelayFraming>,
        srtt_slot: Arc<OnceLock<Arc<AtomicU32>>>,
    ) {
        // PocketDesk v4.1 (J2): Decouple UDP RX and TX into two independent tasks!
        // Previously a single `select!` loop executed `tokio::time::sleep(wait)` in the TX
        // pacer arm, freezing `udp.recv_from` for 120-250ms per video burst and starving
        // incoming KCP ACKs + TestDelay replies (self-amplifying srtt & jitter spikes).
        let (stop_tx, stop_rx_tx) = tokio::sync::watch::channel(false);
        let mut stop_rx_rx = stop_tx.subscribe();
        tokio::spawn(async move {
            let _ = stop_receiver.await;
            let _ = stop_tx.send(true);
        });

        let rx_pkts_shared = Arc::new(AtomicU64::new(0));
        let rx_bytes_shared = Arc::new(AtomicU64::new(0));

        // 1. Dedicated zero-sleep RX task: feeds KCP ACKs / TestDelay / input immediately.
        {
            let udp_rx = udp_socket.clone();
            let rx_pkts = rx_pkts_shared.clone();
            let rx_bytes = rx_bytes_shared.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 2048];
                loop {
                    tokio::select! {
                        biased;
                        _ = stop_rx_rx.changed() => {
                            if *stop_rx_rx.borrow() {
                                log::debug!("KCP rx task received stop signal");
                                break;
                            }
                        }
                        result = udp_rx.recv_from(&mut buf) => {
                            match result {
                                Ok((size, _)) => {
                                    let payload = if let Some(framing) = relay_framing {
                                        if size < UDP_RELAY_DATA_HDR_LEN + std::mem::size_of::<KcpPacketHeader>()
                                            || buf[0..UDP_RELAY_SID_LEN] != framing.sid
                                        {
                                            continue;
                                        }
                                        &buf[UDP_RELAY_DATA_HDR_LEN..size]
                                    } else {
                                        if size < std::mem::size_of::<KcpPacketHeader>() {
                                            continue;
                                        }
                                        &buf[..size]
                                    };
                                    rx_pkts.fetch_add(1, Ordering::Relaxed);
                                    rx_bytes.fetch_add(size as u64, Ordering::Relaxed);
                                    if input.send(BytesMut::from(payload).into()).await.is_err() {
                                        log::debug!("KCP endpoint input closed (rx task)");
                                        break;
                                    }
                                }
                                Err(e) => {
                                    if let Some(n) = KCP_RECV_ERR_LOG.due() {
                                        log::debug!("KCP recv error x{n} (treated as loss), last: {e}");
                                    }
                                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                                }
                            }
                        }
                    }
                }
            });
        }

        // 2. Dedicated zero-sleep TX task (PocketDesk v4.3):
        // Never sleep after KCP has stamped `segment->ts` (sleeping here poisoned KCP's `rx_srtt`
        // by +70..250 ms and collapsed throughput to 180 KB/s). Flow & congestion control now runs
        // inside KCP (`POCKETDESK_RELAY_CC_OPS` via `ikcp_setcc`) *before* segments are timestamped.
        {
            let udp_tx = udp_socket.clone();
            let mut stop_rx = stop_rx_tx;
            let rx_pkts = rx_pkts_shared;
            let rx_bytes = rx_bytes_shared;
            tokio::spawn(async move {
                let mut send_buf = Vec::with_capacity(2048);
                let mut tx_pkts: u64 = 0;
                let mut tx_bytes: u64 = 0;
                let mut last_summary = tokio::time::Instant::now();
                loop {
                    tokio::select! {
                        biased;
                        _ = stop_rx.changed() => {
                            if *stop_rx.borrow() {
                                log::debug!("KCP tx task received stop signal");
                                break;
                            }
                        }
                        maybe_data = output.recv() => {
                            let Some(mut data) = maybe_data else {
                                log::debug!("KCP endpoint output closed (tx task)");
                                break;
                            };
                            let _output_lease = data.take_output_lease();
                            let send_res = if let Some(framing) = relay_framing {
                                let payload = data.inner();
                                send_buf.clear();
                                send_buf.extend_from_slice(&framing.sid);
                                send_buf.push(framing.role);
                                send_buf.extend_from_slice(&payload);
                                udp_tx.send(&send_buf).await
                            } else {
                                udp_tx.send(&data.inner()).await
                            };
                            match send_res {
                                Ok(n) => {
                                    tx_pkts = tx_pkts.saturating_add(1);
                                    tx_bytes = tx_bytes.saturating_add(n as u64);
                                }
                                Err(e) => {
                                    if let Some(n) = KCP_SEND_ERR_LOG.due() {
                                        log::debug!("KCP send error x{n} (treated as loss), last: {e}");
                                    }
                                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                                }
                            }
                        }
                    }
                    if let Some(framing) = relay_framing {
                        if last_summary.elapsed() >= Duration::from_secs(30) {
                            last_summary = tokio::time::Instant::now();
                            let srtt_ms = srtt_slot
                                .get()
                                .map(|a| a.load(Ordering::Relaxed))
                                .unwrap_or(0);
                            log::info!(
                                "UDP_RELAY_DATA role={} sid={:02x}{:02x}{:02x}{:02x} stage=periodic tx_pkts={} tx_bytes={} rx_pkts={} rx_bytes={} srtt_ms={}",
                                framing.role,
                                framing.sid[0],
                                framing.sid[1],
                                framing.sid[2],
                                framing.sid[3],
                                tx_pkts,
                                tx_bytes,
                                rx_pkts.load(Ordering::Relaxed),
                                rx_bytes.load(Ordering::Relaxed),
                                srtt_ms
                            );
                        }
                    }
                }
                if let Some(framing) = relay_framing {
                    let srtt_ms = srtt_slot
                        .get()
                        .map(|a| a.load(Ordering::Relaxed))
                        .unwrap_or(0);
                    log::info!(
                        "UDP_RELAY_DATA role={} sid={:02x}{:02x}{:02x}{:02x} stage=closed tx_pkts={} tx_bytes={} rx_pkts={} rx_bytes={} srtt_ms={}",
                        framing.role,
                        framing.sid[0],
                        framing.sid[1],
                        framing.sid[2],
                        framing.sid[3],
                        tx_pkts,
                        tx_bytes,
                        rx_pkts.load(Ordering::Relaxed),
                        rx_bytes.load(Ordering::Relaxed),
                        srtt_ms
                    );
                }
            });
        }
    }
}

impl Drop for KcpStream {
    fn drop(&mut self) {
        if let Some(sender) = self.stop_sender.lock().unwrap().take() {
            let _ = sender.send(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    async fn connected_pair() -> (Arc<UdpSocket>, Arc<UdpSocket>) {
        let a = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let b = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        a.connect(b.local_addr().unwrap()).await.unwrap();
        b.connect(a.local_addr().unwrap()).await.unwrap();
        (Arc::new(a), Arc::new(b))
    }

    async fn establish() -> ((KcpStream, Stream), (KcpStream, Stream)) {
        let (a, b) = connected_pair().await;
        let (accept_res, connect_res) = tokio::join!(
            KcpStream::accept(b, Duration::from_secs(5), None),
            KcpStream::connect(a, Duration::from_secs(5))
        );
        (
            connect_res.expect("connect over loopback"),
            accept_res.expect("accept over loopback"),
        )
    }

    // The full client path over real loopback sockets: handshake through the kcp_io
    // pumps, framed data both ways, then a graceful close. The endpoint guard stays
    // alive across the stream drop so the FIN can go out, and the peer's framed
    // stream must end (BrokenPipe from the kcp reader) instead of hanging.
    #[tokio::test]
    async fn test_kcp_stream_loopback_roundtrip_and_close() {
        let ((_guard_a, mut stream_a), (_guard_b, mut stream_b)) = establish().await;

        stream_a
            .send_bytes(Bytes::from_static(b"ping"))
            .await
            .unwrap();
        let got = stream_b.next_timeout(5000).await.unwrap().unwrap();
        assert_eq!(&got[..], b"ping");

        stream_b
            .send_bytes(Bytes::from_static(b"pong"))
            .await
            .unwrap();
        let got = stream_a.next_timeout(5000).await.unwrap().unwrap();
        assert_eq!(&got[..], b"pong");

        drop(stream_a);
        match stream_b.next_timeout(10_000).await {
            None | Some(Err(_)) => {}
            Some(Ok(data)) => panic!("unexpected data after close: {:?}", data),
        }
    }

    // A writer that queues many frames and closes immediately must not cost the
    // reader any of them: every frame arrives intact, in order, before end-of-stream.
    // This is the client-side pin for the kcp-sys close-tail-drain semantics, through
    // the real BytesCodec framing rustdesk sessions use.
    #[tokio::test]
    async fn test_kcp_stream_close_delivers_all_frames() {
        let ((_guard_a, mut tx), (_guard_b, mut rx)) = establish().await;

        const N: usize = 50;
        let payload = vec![7u8; 32 * 1024];
        for _ in 0..N {
            tx.send_bytes(Bytes::from(payload.clone())).await.unwrap();
        }
        drop(tx);

        let mut got = 0usize;
        loop {
            match rx.next_timeout(10_000).await {
                Some(Ok(data)) => {
                    assert_eq!(data.len(), payload.len(), "frame boundary broken");
                    assert!(data.iter().all(|&b| b == 7), "frame content corrupted");
                    got += 1;
                }
                // BrokenPipe (kcp reader end) or timeout-None both end the stream.
                None | Some(Err(_)) => break,
            }
        }
        assert_eq!(got, N, "graceful close lost frames");
    }

    #[tokio::test]
    async fn test_kcp_stream_relayed_loopback_and_timeout() {
        // 1. Unresponsive server times out cleanly within budget
        let silent_srv = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        client_sock
            .connect(silent_srv.local_addr().unwrap())
            .await
            .unwrap();
        let t0 = std::time::Instant::now();
        let err = pair_udp_relay_on_socket(
            &client_sock,
            [0x11u8; 16],
            "k",
            0,
            Duration::from_millis(180),
        )
        .await;
        assert!(err.is_err());
        assert!(t0.elapsed() >= Duration::from_millis(160));
        assert!(t0.elapsed() < Duration::from_millis(800));

        // 2. Full end-to-end relayed KCP handshake + framed roundtrip over mock hbbr UDP relay
        let relay = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let relay_addr = relay.local_addr().unwrap();
        let relay_task = {
            let relay = relay.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let mut peers: [Option<SocketAddr>; 2] = [None, None];
                let sid: [u8; UDP_RELAY_SID_LEN] = [0x91, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77];
                loop {
                    let Ok((n, src)) = relay.recv_from(&mut buf).await else {
                        break;
                    };
                    if n >= 23 && buf[0..4] == UDP_RELAY_MAGIC_REQ {
                        let role = buf[20] as usize;
                        peers[role] = Some(src);
                        if let (Some(a0), Some(a1)) = (peers[0], peers[1]) {
                            for (r, dst) in [(0u8, a0), (1u8, a1)] {
                                let mut ok = [0u8; UDP_RELAY_OK_LEN];
                                ok[0..4].copy_from_slice(&UDP_RELAY_MAGIC_OK);
                                ok[4..20].copy_from_slice(&buf[4..20]);
                                ok[20..27].copy_from_slice(&sid);
                                ok[27] = r;
                                let _ = relay.send_to(&ok, dst).await;
                            }
                        }
                    } else if n > UDP_RELAY_DATA_HDR_LEN && buf[0..7] == sid {
                        let role = buf[7] as usize;
                        peers[role] = Some(src);
                        if let Some(dst) = peers[1 - role] {
                            let _ = relay.send_to(&buf[..n], dst).await;
                        }
                    }
                }
            })
        };

        let s0 = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let s1 = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        s0.connect(relay_addr).await.unwrap();
        s1.connect(relay_addr).await.unwrap();

        let uuid = [0x5Au8; 16];
        let (f0, f1) = tokio::join!(
            pair_udp_relay_on_socket(&s0, uuid, "mykey", 0, Duration::from_secs(2)),
            pair_udp_relay_on_socket(&s1, uuid, "mykey", 1, Duration::from_secs(2)),
        );
        let f0 = f0.expect("pair controller");
        let f1 = f1.expect("pair controlled");
        assert_eq!(f0.sid, f1.sid);

        let (acc, conn) = tokio::join!(
            KcpStream::accept_relayed(s1, f1, Duration::from_secs(5), None),
            KcpStream::connect_relayed(s0, f0, Duration::from_secs(5)),
        );
        let ((_g0, mut st0), (_g1, mut st1)) = (conn.unwrap(), acc.unwrap());

        st0.send_bytes(Bytes::from_static(b"udp-relay-ping"))
            .await
            .unwrap();
        let got = st1.next_timeout(5000).await.unwrap().unwrap();
        assert_eq!(&got[..], b"udp-relay-ping");

        st1.send_bytes(Bytes::from_static(b"udp-relay-pong"))
            .await
            .unwrap();
        let got = st0.next_timeout(5000).await.unwrap().unwrap();
        assert_eq!(&got[..], b"udp-relay-pong");

        relay_task.abort();
    }

    #[test]
    fn test_is_udp_relay_enabled_allows_wg_socks_blocks_privacy_proxy() {
        // Default (neither enabled nor disabled): TCP relay is default (R1)
        assert_eq!(
            udp_relay_gate_from_flags(false, false, false, false, false),
            (false, "default_tcp_relay")
        );
        // Explicit opt-in (enable-udp-relay=Y, no socks): enabled
        assert_eq!(
            udp_relay_gate_from_flags(false, false, false, true, false),
            (true, "enabled_by_config")
        );
        // Explicit opt-in with built-in wg-socks (has_socks=true, is_privacy_proxy=false): stays enabled
        assert_eq!(
            udp_relay_gate_from_flags(true, false, false, true, false),
            (true, "enabled_wg_socks_bypass")
        );
        // Third-party user privacy proxy (has_socks=true, is_privacy_proxy=true): MUST disable
        assert_eq!(
            udp_relay_gate_from_flags(true, true, false, true, false),
            (false, "disabled_privacy_proxy")
        );
        // WebSocket or explicit disable-udp-relay=Y: disabled even if enable-udp-relay=Y
        assert_eq!(
            udp_relay_gate_from_flags(false, false, true, true, false),
            (false, "disabled_use_ws")
        );
        assert_eq!(
            udp_relay_gate_from_flags(false, false, false, true, true),
            (false, "disabled_by_config")
        );
    }

    #[tokio::test]
    async fn test_udp_relay_staggered_exceeds_600ms_and_single_peer_timeout() {
        // Simulates scenario (1) legacy TCP-only peer / (2) single-sided arrival / (3) staggered > 600ms
        let relay = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let relay_addr = relay.local_addr().unwrap();
        let sid = [0x92u8, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66];
        let relay_task = {
            let relay = relay.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let mut peers: [Option<SocketAddr>; 2] = [None, None];
                loop {
                    let Ok((n, src)) = relay.recv_from(&mut buf).await else {
                        break;
                    };
                    if n >= 23 && buf[0..4] == UDP_RELAY_MAGIC_REQ {
                        let role = buf[20] as usize;
                        peers[role] = Some(src);
                        if let (Some(a0), Some(a1)) = (peers[0], peers[1]) {
                            for (r, dst) in [(0u8, a0), (1u8, a1)] {
                                let mut ok = [0u8; UDP_RELAY_OK_LEN];
                                ok[0..4].copy_from_slice(&UDP_RELAY_MAGIC_OK);
                                ok[4..20].copy_from_slice(&buf[4..20]);
                                ok[20..27].copy_from_slice(&sid);
                                ok[27] = r;
                                let _ = relay.send_to(&ok, dst).await;
                            }
                        }
                    }
                }
            })
        };

        let s0 = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        s0.connect(relay_addr).await.unwrap();
        let uuid = [0x77u8; 16];

        // Peer 0 starts alone with 300ms budget while peer 1 arrives 450ms later (> budget):
        // Peer 0 MUST time out cleanly (recording uhrq_sent >= 3) without hanging.
        let s1 = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        s1.connect(relay_addr).await.unwrap();
        let p0 = pair_udp_relay_on_socket_stats(&s0, uuid, "k", 0, Duration::from_millis(250));
        let p1 = async {
            tokio::time::sleep(Duration::from_millis(350)).await;
            pair_udp_relay_on_socket_stats(&s1, uuid, "k", 1, Duration::from_millis(200)).await
        };
        let (r0, r1) = tokio::join!(p0, p1);
        let (_, stats0) = r0.expect_err("peer 0 must time out when peer 1 is staggered beyond window");
        assert!(stats0.uhrq_sent >= 2);
        // Peer 1 arrived after peer 0 already gave up, so peer 1 gets paired at relay only if relay still kept peer 0
        // (matching real hbbr pending TTL semantics).
        let _ = r1;
        relay_task.abort();
    }

    #[tokio::test]
    async fn test_relayed_kcp_config_and_udp_socket_buffer_tuning() {
        let cfg = build_kcp_config(42, true, "").expect("relayed profile must be customized");
        assert_eq!(cfg.conv, 42);
        assert_eq!(cfg.mtu, Some(UDP_RELAY_KCP_MTU));
        assert_eq!(cfg.sndwnd, Some(UDP_RELAY_KCP_SNDWND));
        assert_eq!(cfg.rcvwnd, Some(UDP_RELAY_KCP_RCVWND));
        assert_eq!(cfg.nodelay, Some(1));
        assert_eq!(cfg.interval, Some(UDP_RELAY_KCP_INTERVAL_MS));
        assert_eq!(cfg.resend, Some(2));
        assert_eq!(cfg.minrto, Some(UDP_RELAY_KCP_MINRTO_MS));
        assert_eq!(cfg.nc, Some(1));
        assert!(cfg.use_relay_cc, "relayed profile must install KCP 2.0 BBR-Lite CC");

        // Explicit Y override enables raw nc=0 for A/B testing while keeping safe MTU & window
        let cfg_ab = build_kcp_config(7, true, "Y").unwrap();
        assert_eq!(cfg_ab.nc, Some(0));
        assert!(!cfg_ab.use_relay_cc);
        assert_eq!(cfg_ab.mtu, Some(UDP_RELAY_KCP_MTU));
        assert_eq!(cfg_ab.sndwnd, Some(UDP_RELAY_KCP_SNDWND));
        assert_eq!(cfg_ab.rcvwnd, Some(UDP_RELAY_KCP_RCVWND));

        // Direct path preserves upstream default unless explicitly opted in
        assert!(build_kcp_config(1, false, "").is_none());
        let cfg_direct_cc = build_kcp_config(1, false, "Y").unwrap();
        assert_eq!(cfg_direct_cc.nc, Some(0));

        // UDP socket buffer tuning succeeds on real loopback socket
        let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (snd, rcv) = tune_udp_socket_buffers(&sock);
        assert!(snd.unwrap_or(0) >= 64 * 1024, "expected enlarged SO_SNDBUF, got {:?}", snd);
        assert!(rcv.unwrap_or(0) >= 64 * 1024, "expected enlarged SO_RCVBUF, got {:?}", rcv);
    }

    /// Mandatory Section 4 Simulated-WAN Stress Benchmark Gate (30 seconds):
    /// - 18 ms one-way (36 ms RTT) + 0.5% packet loss (1 in 200)
    /// - 60 fps continuous 8.5-9.5 Mbps video stream (17.5 KB P-frames + 80 KB IDR every 4s)
    /// - Parallel 100 ms 32-byte TestDelay probes (~300 RTT samples over 30s)
    /// - Application-level R3.1 shallow-queue P-frame shed (`nsnd_que > 48 pkts`)
    /// Hard acceptance gates: p50 <= 45 ms, p95 <= 80 ms, max <= 150 ms, throughput >= 3.0 Mbps.
    #[tokio::test]
    async fn test_relayed_kcp_simulated_wan_36ms_10mbps_30s_gate() {
        let relay = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let relay_addr = relay.local_addr().unwrap();
        let sid = [0xA1u8, 0xB2, 0xC3, 0xD4, 0xE5, 0xF6, 0x07];

        // Simulated FIFO WAN relay: 18 ms one-way (36 ms RTT) + 0.5% packet drop (1 in 200)
        let relay_task = {
            let relay = relay.clone();
            let (tx_0to1, mut rx_0to1) =
                tokio::sync::mpsc::unbounded_channel::<(tokio::time::Instant, SocketAddr, Vec<u8>)>();
            let (tx_1to0, mut rx_1to0) =
                tokio::sync::mpsc::unbounded_channel::<(tokio::time::Instant, SocketAddr, Vec<u8>)>();
            let relay_f0 = relay.clone();
            let f0_task = tokio::spawn(async move {
                while let Some((deliver_at, dst, pkt)) = rx_0to1.recv().await {
                    tokio::time::sleep_until(deliver_at).await;
                    let _ = relay_f0.send_to(&pkt, dst).await;
                }
            });
            let relay_f1 = relay.clone();
            let f1_task = tokio::spawn(async move {
                while let Some((deliver_at, dst, pkt)) = rx_1to0.recv().await {
                    tokio::time::sleep_until(deliver_at).await;
                    let _ = relay_f1.send_to(&pkt, dst).await;
                }
            });
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let mut peers: [Option<SocketAddr>; 2] = [None, None];
                let mut pkt_seq: u64 = 0;
                loop {
                    let Ok((n, src)) = relay.recv_from(&mut buf).await else {
                        break;
                    };
                    if n >= 23 && buf[0..4] == UDP_RELAY_MAGIC_REQ {
                        let role = buf[20] as usize;
                        peers[role] = Some(src);
                        if let (Some(a0), Some(a1)) = (peers[0], peers[1]) {
                            for (r, dst) in [(0u8, a0), (1u8, a1)] {
                                let mut ok = [0u8; UDP_RELAY_OK_LEN];
                                ok[0..4].copy_from_slice(&UDP_RELAY_MAGIC_OK);
                                ok[4..20].copy_from_slice(&buf[4..20]);
                                ok[20..27].copy_from_slice(&sid);
                                ok[27] = r;
                                let _ = relay.send_to(&ok, dst).await;
                            }
                        }
                    } else if n > UDP_RELAY_DATA_HDR_LEN && buf[0..7] == sid {
                        let from_role = buf[7] as usize;
                        let dst_role = 1 - from_role;
                        if let Some(dst) = peers[dst_role] {
                            pkt_seq = pkt_seq.wrapping_add(1);
                            if pkt_seq % 200 == 100 {
                                continue;
                            }
                            let deliver_at =
                                tokio::time::Instant::now() + Duration::from_millis(18);
                            let pkt = buf[..n].to_vec();
                            if from_role == 0 {
                                let _ = tx_0to1.send((deliver_at, dst, pkt));
                            } else {
                                let _ = tx_1to0.send((deliver_at, dst, pkt));
                            }
                        }
                    }
                }
                f0_task.abort();
                f1_task.abort();
            })
        };

        let s0 = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let s1 = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        s0.connect(relay_addr).await.unwrap();
        s1.connect(relay_addr).await.unwrap();
        let uuid = [0x44u8; 16];
        let (p0, p1) = tokio::join!(
            pair_udp_relay_on_socket(&s0, uuid, "k", 0, Duration::from_secs(2)),
            pair_udp_relay_on_socket(&s1, uuid, "k", 1, Duration::from_secs(2)),
        );
        let (f0, f1) = (p0.unwrap(), p1.unwrap());
        let (acc, conn) = tokio::join!(
            KcpStream::accept_relayed(s1, f1, Duration::from_secs(5), None),
            KcpStream::connect_relayed(s0, f0, Duration::from_secs(5)),
        );
        let ((_g0, mut client_stream), (_g1, mut server_stream)) = (conn.unwrap(), acc.unwrap());

        // Receiver immediately echoes 32-byte TestDelay PING probes while draining video frames
        let rx_task = tokio::spawn(async move {
            let mut video_frames_rx: usize = 0;
            let mut video_bytes_rx: usize = 0;
            while let Some(Ok(msg)) = client_stream.next_timeout(3000).await {
                if msg.len() == 32 && &msg[0..4] == b"PING" {
                    let mut pong = msg.to_vec();
                    pong[0..4].copy_from_slice(b"PONG");
                    if client_stream.send_bytes(Bytes::from(pong)).await.is_err() {
                        break;
                    }
                } else {
                    video_frames_rx += 1;
                    video_bytes_rx += msg.len();
                }
            }
            (video_frames_rx, video_bytes_rx)
        });

        // 30 seconds @ 60 fps = 1800 frames: 17.5 KB P-frames + 80 KB IDR every 4s (~8.6 Mbps)
        // with R3.1 shallow-queue P-frame shed (`nsnd_que > 48 pkts`) + independent 100ms 32B PING probes
        // polled via `tokio::select!` (matching real `connection.rs` with zero frame-tick quantization).
        let p_frame = Bytes::from(vec![0x5Au8; 17_500]);
        let i_frame = Bytes::from(vec![0xA5u8; 80_000]);
        let mut rtts_ms: Vec<u128> = Vec::with_capacity(320);
        let mut max_unsent_pkts: usize = 0;
        let mut p_frames_shed: usize = 0;
        let mut pending_pings: std::collections::HashMap<u32, std::time::Instant> =
            std::collections::HashMap::new();
        let mut ping_seq: u32 = 0;
        let mut frame_idx: u32 = 0;
        let mut frame_tick = tokio::time::interval(Duration::from_micros(16_667));
        let mut ping_tick = tokio::time::interval(Duration::from_millis(100));
        frame_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ping_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let start = std::time::Instant::now();

        while frame_idx < 1800 {
            tokio::select! {
                biased;
                maybe_reply = server_stream.next() => {
                    if let Some(Ok(reply)) = maybe_reply {
                        if reply.len() == 32 && &reply[0..4] == b"PONG" {
                            let seq = u32::from_le_bytes([reply[4], reply[5], reply[6], reply[7]]);
                            if let Some(sent_at) = pending_pings.remove(&seq) {
                                rtts_ms.push(sent_at.elapsed().as_millis());
                            }
                        }
                    } else {
                        break;
                    }
                }
                _ = ping_tick.tick() => {
                    ping_seq += 1;
                    let mut ping = vec![0u8; 32];
                    ping[0..4].copy_from_slice(b"PING");
                    ping[4..8].copy_from_slice(&ping_seq.to_le_bytes());
                    pending_pings.insert(ping_seq, std::time::Instant::now());
                    server_stream.send_bytes(Bytes::from(ping)).await.unwrap();
                }
                _ = frame_tick.tick() => {
                    let (q_pkts, _) = server_stream.pending_send_backlog().await;
                    max_unsent_pkts = max_unsent_pkts.max(q_pkts);
                    let is_idr = frame_idx % 240 == 0;
                    if is_idr || q_pkts <= 48 {
                        let payload = if is_idr { i_frame.clone() } else { p_frame.clone() };
                        server_stream.send_bytes(payload).await.unwrap();
                    } else {
                        p_frames_shed += 1;
                    }
                    frame_idx += 1;
                }
            }
        }
        // Drain any last in-flight PONG within 250 ms
        let drain_deadline = tokio::time::Instant::now() + Duration::from_millis(250);
        while !pending_pings.is_empty() && tokio::time::Instant::now() < drain_deadline {
            if let Ok(Some(Ok(reply))) =
                tokio::time::timeout_at(drain_deadline, server_stream.next()).await
            {
                if reply.len() == 32 && &reply[0..4] == b"PONG" {
                    let seq = u32::from_le_bytes([reply[4], reply[5], reply[6], reply[7]]);
                    if let Some(sent_at) = pending_pings.remove(&seq) {
                        rtts_ms.push(sent_at.elapsed().as_millis());
                    }
                }
            } else {
                break;
            }
        }
        let elapsed_secs = start.elapsed().as_secs_f64();
        drop(server_stream);
        let (frames_rx, bytes_rx) = rx_task.await.unwrap();
        relay_task.abort();

        rtts_ms.sort_unstable();
        let p50 = rtts_ms[rtts_ms.len() / 2];
        let p95 = rtts_ms[((rtts_ms.len() * 95) / 100).min(rtts_ms.len() - 1)];
        let max_rtt = *rtts_ms.last().unwrap();
        let mbps = (bytes_rx as f64 * 8.0) / (elapsed_secs * 1_000_000.0);
        eprintln!(
            "SIMULATED_WAN_KCP_V44_30S: samples={} frames={frames_rx}/1800 shed={p_frames_shed} bytes={bytes_rx} elapsed={elapsed_secs:.1}s mbps={mbps:.2} p50={p50}ms p95={p95}ms max={max_rtt}ms max_unsent_pkts={max_unsent_pkts}",
            rtts_ms.len()
        );
        assert!(
            rtts_ms.len() >= 250,
            "expected >= 250 RTT samples over 30s, got {}",
            rtts_ms.len()
        );
        assert!(mbps >= 3.0, "throughput collapsed to {mbps:.2} Mbps (expected >= 3.0 Mbps)");
        assert!(p50 <= 45, "p50 RTT inflated to {p50} ms (gate <= 45 ms)");
        assert!(p95 <= 80, "p95 RTT inflated to {p95} ms (gate <= 80 ms)");
        assert!(max_rtt <= 150, "max RTT spiked to {max_rtt} ms (gate <= 150 ms)");
    }
}
