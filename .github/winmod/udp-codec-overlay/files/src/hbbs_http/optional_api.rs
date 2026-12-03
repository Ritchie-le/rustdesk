//! Probe an implicitly derived API before sending optional management traffic.
//! A timeout/refusal is not evidence of an OSS server. It only defers probing;
//! a definitive missing HTTP endpoint is cached until server configuration changes.
use hbb_common::config::Config;
use std::{sync::{Mutex, OnceLock}, time::{Duration, Instant}};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Capability { Unknown, Available, Missing }
struct State { server: String, capability: Capability, next_probe: Option<Instant> }
fn state() -> &'static Mutex<State> {
    static STATE: OnceLock<Mutex<State>> = OnceLock::new();
    STATE.get_or_init(|| Mutex::new(State { server: String::new(), capability: Capability::Unknown, next_probe: None }))
}
fn implicit_server() -> Option<String> {
    if !Config::get_option("api-server").trim().is_empty() { return None; }
    let custom = Config::get_option("custom-rendezvous-server");
    if custom.trim().is_empty() { return None; }
    let url = crate::common::get_api_server(String::new(), custom);
    if url.is_empty() || crate::is_public(&url) { None } else { Some(url) }
}
fn refresh<'a>(state: &'a mut State, server: &str) -> &'a mut State {
    if state.server != server {
        state.server = server.to_owned(); state.capability = Capability::Unknown; state.next_probe = None;
    }
    state
}
pub fn allowed() -> bool {
    let Some(server) = implicit_server() else { return true; };
    refresh(&mut state().lock().unwrap(), &server).capability == Capability::Available
}
pub fn blocks_url(url: &str) -> bool {
    let Some(server) = implicit_server() else { return false; };
    let belongs = match (url::Url::parse(url), url::Url::parse(&server)) {
        (Ok(target), Ok(api)) => target.origin() == api.origin() && target.path().starts_with("/api/"),
        _ => false,
    };
    belongs && !allowed()
}
fn classify_status(status: u16) -> Capability {
    match status { 404 | 405 | 501 => Capability::Missing, 200..=499 => Capability::Available, _ => Capability::Unknown }
}
pub async fn probe() {
    let Some(server) = implicit_server() else { return; };
    {
        let mut guard = state().lock().unwrap();
        let s = refresh(&mut guard, &server);
        if s.capability != Capability::Unknown || s.next_probe.is_some_and(|at| at > Instant::now()) { return; }
        // Also serialize simultaneous probe requests without holding a lock over I/O.
        s.next_probe = Some(Instant::now() + Duration::from_secs(300));
    }
    let url = format!("{}/api/heartbeat", server.trim_end_matches('/'));
    // Direct HTTP only: probing a missing API must not trigger TCP proxy fallback.
    let result = hbb_common::tokio::time::timeout(Duration::from_secs(3), async {
        let client = if url.starts_with("https://") {
            super::create_http_client_async_with_url_strict(&url).await?
        } else {
            super::http_client::create_http_client_async_with_url(&url).await
        };
        let response = client.post(&url).header("Content-Type", "application/json").body("{}").send().await?;
        Ok::<u16, hbb_common::anyhow::Error>(response.status().as_u16())
    }).await;
    let capability = match result { Ok(Ok(status)) => classify_status(status), _ => Capability::Unknown };
    let mut guard = state().lock().unwrap();
    if guard.server == server { guard.capability = capability; }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn authentication_failures_preserve_pro_and_transient_failures_do_not_mark_oss() {
        assert_eq!(classify_status(401), Capability::Available);
        assert_eq!(classify_status(403), Capability::Available);
        assert_eq!(classify_status(503), Capability::Unknown);
        assert_eq!(classify_status(404), Capability::Missing);
        let mut s = State {server: "old".into(), capability: Capability::Missing, next_probe: None};
        assert_eq!(refresh(&mut s, "old").capability, Capability::Missing);
        assert_eq!(refresh(&mut s, "new").capability, Capability::Unknown);
    }
}
