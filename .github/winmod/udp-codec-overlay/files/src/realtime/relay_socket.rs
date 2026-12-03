//! Quinn's UDP boundary. NAS sees the existing SID/role envelope and forwards
//! opaque QUIC packets; it never holds an end-to-end TLS key.
use crate::kcp_stream::{try_udp_relay_pair, UdpRelayFraming};
use hbb_common::{tokio::{net::UdpSocket, io::ReadBuf}, ResultType};
use quinn::{AsyncUdpSocket, UdpPoller, udp::{RecvMeta, Transmit}};
use std::{fmt, io::{self, IoSliceMut}, net::SocketAddr, pin::Pin, sync::Arc, task::{Context, Poll}, time::Duration};

const WIRE_HEADER: usize = 8;
pub(super) const QUIC_MTU: usize = 1200;

pub(super) struct RelaySocket { socket: Arc<UdpSocket>, framing: UdpRelayFraming, relay: SocketAddr }
impl fmt::Debug for RelaySocket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.debug_struct("RelaySocket").field("role", &self.framing.role).finish_non_exhaustive() }
}
impl RelaySocket {
    pub async fn pair(server: &str, id: &str, credential: &str, role: u8) -> ResultType<Arc<Self>> {
        let (socket, framing) = try_udp_relay_pair(server, id, credential, role, Duration::from_secs(3)).await?;
        let relay = socket.peer_addr()?;
        Ok(Arc::new(Self { socket, framing, relay }))
    }
    pub fn relay_addr(&self) -> SocketAddr { self.relay }
    fn payload<'a>(&self, packet: &'a [u8]) -> Option<&'a [u8]> {
        if packet.len() <= WIRE_HEADER || packet[..7] != self.framing.sid
            || packet[7] != (self.framing.role ^ 1) { return None; }
        Some(&packet[WIRE_HEADER..])
    }
}
#[derive(Debug)]
struct Poller(Arc<RelaySocket>);
impl UdpPoller for Poller {
    fn poll_writable(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.socket.poll_send_ready(cx)
    }
}
impl AsyncUdpSocket for RelaySocket {
    fn create_io_poller(self: Arc<Self>) -> Pin<Box<dyn UdpPoller>> { Box::pin(Poller(self)) }
    fn try_send(&self, transmit: &Transmit<'_>) -> io::Result<()> {
        if transmit.destination != self.relay || transmit.contents.len() > QUIC_MTU
            || transmit.segment_size.is_some() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid relay QUIC transmit"));
        }
        let mut packet = [0u8; QUIC_MTU + WIRE_HEADER];
        packet[..7].copy_from_slice(&self.framing.sid);
        packet[7] = self.framing.role;
        let length = WIRE_HEADER + transmit.contents.len();
        packet[WIRE_HEADER..length].copy_from_slice(transmit.contents);
        let sent = self.socket.try_send(&packet[..length])?;
        if sent != length { return Err(io::Error::new(io::ErrorKind::WriteZero, "short relay UDP send")); }
        Ok(())
    }
    fn poll_recv(&self, cx: &mut Context<'_>, bufs: &mut [IoSliceMut<'_>], meta: &mut [RecvMeta]) -> Poll<io::Result<usize>> {
        if bufs.is_empty() || meta.is_empty() { return Poll::Ready(Err(io::Error::new(io::ErrorKind::InvalidInput, "empty QUIC receive batch"))); }
        for _ in 0..8 {
            let mut packet = [0u8; 2048];
            let mut read = ReadBuf::new(&mut packet);
            let address = match self.socket.poll_recv_from(cx, &mut read) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(address)) => address,
            };
            if address != self.relay { continue; }
            let Some(payload) = self.payload(read.filled()) else { continue; };
            if payload.len() > QUIC_MTU || payload.len() > bufs[0].len() { continue; }
            bufs[0][..payload.len()].copy_from_slice(payload);
            meta[0] = RecvMeta { addr: address, len: payload.len(), stride: payload.len(), ecn: None, dst_ip: None };
            return Poll::Ready(Ok(1));
        }
        // Invalid/late pairing responses cannot monopolize an executor poll.
        cx.waker().wake_by_ref();
        Poll::Pending
    }
    fn local_addr(&self) -> io::Result<SocketAddr> { self.socket.local_addr() }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[hbb_common::tokio::test]
    async fn outer_header_requires_exact_sid_and_opposite_role() {
        let socket=Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let relay=socket.local_addr().unwrap();
        let wrapped=RelaySocket { socket, framing: UdpRelayFraming { sid: [0x80;7], role:0 }, relay };
        let mut packet=vec![0x80;9]; packet[7]=1;
        assert_eq!(wrapped.payload(&packet).unwrap().len(),1);
        packet[7]=0; assert!(wrapped.payload(&packet).is_none());
        packet[7]=1;packet[0]=0x81;assert!(wrapped.payload(&packet).is_none());
        assert!(wrapped.payload(&[0;7]).is_none());
    }
}
