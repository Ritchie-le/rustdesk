//! A unique peer certificate learned over the authenticated old session is the
//! only trust anchor. Both normal certificate verification and TLS handshake
//! signatures run; no dangerous verifier or accept-any-certificate mode exists.
use super::relay_socket::{RelaySocket, QUIC_MTU};
use hbb_common::{anyhow::{anyhow, bail}, ResultType};
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};

pub(super) const SERVER_NAME: &str = "pocketdesk-realtime.local";
const ALPN: &[u8] = b"pocketdesk-rt-v2";
pub(super) struct Identity { pub certificate: Vec<u8>, private_key: Vec<u8> }
impl Drop for Identity { fn drop(&mut self) { self.private_key.fill(0); } }
impl Identity {
    pub fn new() -> ResultType<Self> {
        let mut params = rcgen::CertificateParams::new(vec![SERVER_NAME.to_owned()])?;
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth, rcgen::ExtendedKeyUsagePurpose::ClientAuth];
        let key = rcgen::KeyPair::generate()?;
        let certificate = params.self_signed(&key)?.der().to_vec();
        Ok(Self { certificate, private_key: key.serialize_der() })
    }
    pub fn fingerprint(&self) -> [u8; 32] { Sha256::digest(&self.certificate).into() }
}
pub(super) struct Connected { pub endpoint: quinn::Endpoint, pub connection: quinn::Connection }
impl Drop for Connected {
    fn drop(&mut self) { self.connection.close(0u32.into(), b"session closed"); self.endpoint.close(0u32.into(), b"session closed"); }
}

pub(super) async fn connect(
    identity: Arc<Identity>, peer_certificate: Vec<u8>, fingerprint: [u8;32],
    server: String, credential: String, id: String, role: u8,
) -> ResultType<Connected> {
    if role > 1 || peer_certificate.is_empty() || peer_certificate.len() > 4096
        || <[u8;32]>::from(Sha256::digest(&peer_certificate)) != fingerprint {
        bail!("invalid authenticated QUIC certificate offer");
    }
    let mut roots = rustls::RootCertStore::empty();
    roots.add(CertificateDer::from(peer_certificate.clone()))?;
    let roots = Arc::new(roots);
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut transport = quinn::TransportConfig::default();
    transport.initial_mtu(QUIC_MTU as u16).min_mtu(QUIC_MTU as u16).mtu_discovery_config(None)
        .max_concurrent_bidi_streams(2u32.into()).max_concurrent_uni_streams(0u32.into())
        .stream_receive_window(262_144u32.into()).receive_window(1_048_576u32.into()).send_window(1_048_576)
        .streams_before_datagrams(Some(100)).interactive_send_reserve(64 * 1024).send_fairness(true)
        .datagram_receive_buffer_size(Some(512 * 1024)).datagram_send_buffer_size(2 * 1024)
        .keep_alive_interval(Some(Duration::from_secs(2)))
        .max_idle_timeout(Some(Duration::from_secs(8).try_into()?));
    // Keep the native QUIC pacer/congestion feedback. BBR avoids intentionally
    // filling a loss-based router queue before reacting to remote-desktop delay.
    // The explicit option supports the controlled BBR/Cubic A/B validation.
    if hbb_common::config::Config::get_option("realtime-quic-cc") != "cubic" {
        transport.congestion_controller_factory(Arc::new(quinn::congestion::BbrConfig::default()));
    }
    let transport = Arc::new(transport);
    let own_cert = vec![CertificateDer::from(identity.certificate.clone())];
    let key = || PrivatePkcs8KeyDer::from(identity.private_key.clone()).into();
    let socket = RelaySocket::pair(&server, &id, &credential, role).await?;
    let relay = socket.relay_addr();
    let server_config = if role == 1 {
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone()).build()?;
        let mut tls = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_client_cert_verifier(verifier).with_single_cert(own_cert.clone(), key())?;
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let mut config = quinn::ServerConfig::with_crypto(Arc::new(quinn::crypto::rustls::QuicServerConfig::try_from(tls)?));
        config.transport_config(transport.clone());
        Some(config)
    } else { None };
    let mut endpoint = quinn::Endpoint::new_with_abstract_socket(
        quinn::EndpointConfig::default(), server_config, socket, Arc::new(quinn::TokioRuntime),
    )?;
    let connection = if role == 0 {
        let mut tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])?.with_root_certificates(roots)
            .with_client_auth_cert(own_cert, key())?;
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let mut config = quinn::ClientConfig::new(Arc::new(quinn::crypto::rustls::QuicClientConfig::try_from(tls)?));
        config.transport_config(transport);
        endpoint.set_default_client_config(config);
        endpoint.connect(relay, SERVER_NAME)?.await?
    } else {
        // An invalid incoming certificate does not consume the one permitted
        // valid connection. The caller applies the overall negotiation deadline.
        loop {
            let incoming = endpoint.accept().await.ok_or_else(|| anyhow!("QUIC endpoint closed"))?;
            match incoming.await {
                Ok(connection) => break connection,
                Err(error) => { hbb_common::throttled_log!(Duration::from_secs(5), debug, "QUIC candidate handshake rejected: {error}"); }
            }
        }
    };
    let peer_identity = connection.peer_identity().ok_or_else(|| anyhow!("QUIC peer certificate absent"))?;
    let chain = peer_identity.downcast::<Vec<CertificateDer<'static>>>().map_err(|_| anyhow!("QUIC certificate type mismatch"))?;
    if chain.first().map(|leaf| leaf.as_ref()) != Some(peer_certificate.as_slice()) {
        connection.close(1u32.into(), b"certificate binding mismatch");
        bail!("QUIC peer certificate differs from authenticated old session");
    }
    Ok(Connected { endpoint, connection })
}
