//! Online key-service source: the client of the key service protocol, version 1 (PROTOCOL.md).

use std::collections::BTreeMap;
use std::io::Read;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::time::{Duration, Instant};

use ureq::config::Config;
use ureq::http::Uri;
use ureq::unversioned::resolver::{ResolvedSocketAddrs, Resolver};
use ureq::unversioned::transport::time::Duration as UreqDuration;
use ureq::unversioned::transport::{
    Buffers, ConnectionDetails, Connector, DefaultConnector, NextTimeout, Transport,
};

use crate::halt::{self, WAIT_SLICE};
use crate::source::{DiscFile, Halt, KeySource, MIN_SAMPLE_UNITS, Progress, ResolveCtx};
use crate::{Error, exact_hex, lock};
use aacs::types::{HostCert, UnitKey};

mod disc;
use disc::{KeyKind, Known, Lookup, Upload, protocol_hash};

/// Connect bound, TLS handshake included (stop-design-v5 T15: "10 s with no answer").
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Stall bound for the key-service send and receive phases (stop-design-v5 T16, D3).
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
/// Server-side upload processing allowance in the first-byte budget, bytes per second (T17, D3).
const FIRST_BYTE_RATE: u64 = 256 * 1024;
/// Queries in flight per key-service host (stop-design-v5 §2.7), and host lookups.
const MAX_THREADS_PER_HOST: usize = 4;
/// The most content samples a key service is given at once.
const MAX_SAMPLE_UNITS: usize = 64;
/// Hard cap on the key-service response body. A real unit-key reply is a few
/// hundred bytes; bound the read so a malicious/compromised server can't drive
/// the client to OOM with an unbounded body.
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
/// Hard cap on a host-certificate reply, which is about 250 bytes.
const MAX_HOST_CERT_BYTES: usize = 4 * 1024;
/// How long a scan waits for the service's host certificate before it goes on without one.
const HOST_CERT_WAIT: Duration = Duration::from_secs(15);

/// Why a key-service URL was rejected; `message` is [`validate_keyserver_url`]'s text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyserverUrlRejection {
    temporary: bool,
    pub message: String,
}

impl KeyserverUrlRejection {
    // Malformed, a bad scheme, or an invalid address: retrying changes nothing.
    fn permanent(message: impl Into<String>) -> Self {
        Self {
            temporary: false,
            message: message.into(),
        }
    }

    // The host did not resolve, which says nothing about a disc's key.
    fn temporary(message: impl Into<String>) -> Self {
        Self {
            temporary: true,
            message: message.into(),
        }
    }

    /// Whether the URL can start working without a config change: only the host lookup failed
    /// (DNS failure, timeout, lookup cap).
    pub fn is_temporary(&self) -> bool {
        self.temporary
    }
}

impl std::fmt::Display for KeyserverUrlRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for KeyserverUrlRejection {}

// What follows `http://` in the address of a mock key service on this machine, `None` for every
// other address. Only with the test feature `http-on-loopback`, which no release is built with.
fn http_on_loopback(url: &str) -> Option<&str> {
    let authority = url.strip_prefix("http://")?;
    let is_mock = authority.starts_with("127.0.0.1:") && !authority.contains('@');
    (cfg!(feature = "http-on-loopback") && is_mock).then_some(authority)
}

// The `(host, port)` a key-service URL names; a permanent rejection when it is not an https URL
// with a host.
fn split_authority(url: &str) -> Result<(&str, u16), KeyserverUrlRejection> {
    let reject = KeyserverUrlRejection::permanent;
    // ONLY https: a key request carries key material and a replayable bearer token, so
    // cleartext `http://` is refused here, once at config time and not per rip.
    let https = url.strip_prefix("https://");
    let authority = https
        .or_else(|| http_on_loopback(url))
        .ok_or_else(|| reject("URL scheme must be https:// (cleartext http:// is refused)"))?;
    let authority = authority.split(['/', '?', '#']).next().unwrap_or(authority);
    let authority = authority.rsplit('@').next().unwrap_or(authority);
    let (host, port) = if let Some(bracketed) = authority.strip_prefix('[') {
        let (host, after) = bracketed
            .split_once(']')
            .ok_or_else(|| reject("malformed IPv6 host"))?;
        let port = after.strip_prefix(':');
        // `[::1]extra` is refused, not silently connected to on the default port.
        if port.is_none() && !after.is_empty() {
            return Err(reject("malformed IPv6 authority"));
        }
        (host, port)
    } else {
        match authority.rsplit_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        }
    };
    let port = port
        .map_or(Ok(443), |p| p.parse::<u16>())
        .map_err(|_| reject("invalid port"))?;
    if host.is_empty() {
        return Err(reject("URL has no host"));
    }
    if url.contains(['?', '#']) {
        return Err(reject("the URL must be a base address, without ? or #"));
    }
    // The HTTP client's own parser, so a URL that passes here is one it will send to.
    if url.parse::<Uri>().is_err() {
        return Err(reject("URL contains a character that is not allowed"));
    }
    Ok((host, port))
}

/// `text` as pasted into a settings field, without what a paste brings along and no URL or
/// token holds: line breaks, control and invisible formatting characters anywhere, and
/// white space at either end.
pub fn clean_pasted(text: &str) -> String {
    let invisible = |c: char| {
        c.is_control()
            || matches!(c, '\u{ad}' | '\u{61c}' | '\u{200b}'..='\u{200f}'
                | '\u{202a}'..='\u{202e}' | '\u{2060}'..='\u{2064}'
                | '\u{2066}'..='\u{2069}' | '\u{feff}')
    };
    let kept: String = text.chars().filter(|c| !invisible(*c)).collect();
    kept.trim().to_string()
}

// The base address in `text` as pasted: an `https` scheme in any case (RFC 3986 §3.1) is written
// lower case and trailing slashes go. So does the `/decode` that addresses ended in before 1.9.0.
fn to_base_url(text: &str) -> String {
    let url = clean_pasted(text);
    let (scheme, rest) = match url.get(..8) {
        Some(s) if s.eq_ignore_ascii_case("https://") => ("https://", &url[8..]),
        _ => ("", url.as_str()),
    };
    let rest = rest.trim_end_matches('/');
    let rest = rest.strip_suffix("/decode").unwrap_or(rest);
    format!("{scheme}{}", rest.trim_end_matches('/'))
}

// Whether `token` can go into the `Authorization` header: visible ASCII only (RFC 6750 §2.1
// allows less). An empty one is sent as no header at all.
fn token_is_sendable(token: &str) -> bool {
    token.bytes().all(|b| b.is_ascii_graphic())
}

// Host lookups this thread started, for the tests that prove a check made none.
#[cfg(test)]
thread_local! {
    static DNS_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The threads at work per host.
type InFlight = Mutex<BTreeMap<String, usize>>;

// A lookup can hang for the OS resolver's timeout, and is never joined. Capped PER HOST: with a
// global cap one dead key service would starve a healthy one.
static DNS_INFLIGHT: InFlight = Mutex::new(BTreeMap::new());

// Per spec, stop-design-v5 §2.7: "a worker capped at 4 per host … When the cap is full, the
// caller waits halt-aware for a slot (D4)." A slot is freed only when its worker ends.
static QUERY_INFLIGHT: InFlight = Mutex::new(BTreeMap::new());

/// One of a host's [`MAX_THREADS_PER_HOST`] places in an [`InFlight`], released on drop.
struct Slot {
    of: &'static InFlight,
    host: String,
}

impl Slot {
    // `None` while all of them are taken.
    fn take(of: &'static InFlight, host: &str) -> Option<Self> {
        let host = host.to_owned();
        let mut in_flight = lock(of);
        let n = in_flight.entry(host.clone()).or_insert(0);
        if *n >= MAX_THREADS_PER_HOST {
            return None;
        }
        *n += 1;
        Some(Self { of, host })
    }

    // Runs `work` on a thread that holds the slot until it ends, also when nobody waits for it
    // any more. `false`, and a free slot, when the thread could not be started.
    fn spawn(self, name: &str, work: impl FnOnce() + Send + 'static) -> bool {
        let named = std::thread::Builder::new().name(name.into());
        let spawned = named.spawn(move || {
            let _slot = self;
            work();
        });
        spawned.is_ok()
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut in_flight = lock(self.of);
        if let Some(n) = in_flight.get_mut(&self.host) {
            *n -= 1;
            if *n == 0 {
                in_flight.remove(&self.host);
            }
        }
    }
}

// Resolve `url`'s host, validating every address against the SSRF guard; returns pinned socket
// addrs or a rejection. SECURITY: the message names the address — log only at config time,
// never in `query`.
fn resolve_and_guard(url: &str) -> Result<Vec<SocketAddr>, KeyserverUrlRejection> {
    const DNS_TIMEOUT: Duration = Duration::from_secs(10);
    let down = KeyserverUrlRejection::temporary;
    let (host, port) = split_authority(url)?;
    // `to_socket_addrs` blocks for as long as the OS resolver likes, so it has its own thread
    // and the caller a deadline.
    let slot = Slot::take(&DNS_INFLIGHT, host)
        .ok_or_else(|| down("too many concurrent DNS resolutions in flight for this host"))?;
    let (tx, rx) = mpsc::channel::<std::io::Result<Vec<SocketAddr>>>();
    #[cfg(test)]
    DNS_LOOKUPS.set(DNS_LOOKUPS.get() + 1);
    let host = host.to_owned();
    let started = slot.spawn("keysource-dns", move || {
        let found = (host.as_str(), port).to_socket_addrs();
        let _ = tx.send(found.map(Iterator::collect));
    });
    if !started {
        return Err(down("could not start the DNS lookup"));
    }
    let addrs = rx
        .recv_timeout(DNS_TIMEOUT)
        .map_err(|_| down("DNS resolution timed out"))?
        .map_err(|e| KeyserverUrlRejection::temporary(format!("could not resolve host: {e}")))?;
    if addrs.is_empty() {
        return Err(down("host did not resolve to any address"));
    }
    addrs.iter().try_for_each(|a| guard(a.ip()))?;
    Ok(addrs)
}

/// Whether no connection can reach `ip`: an unspecified, multicast, broadcast or reserved (Class E)
/// address. Those of a home network and of this machine are fine.
pub fn is_blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_multicast() || v4.octets()[0] == 0 || v4.octets()[0] >= 240,
        // An IPv4-mapped address (::ffff:x.x.x.x) is judged as its IPv4 address.
        IpAddr::V6(v6) => {
            v6.is_unspecified()
                || v6.is_multicast()
                || v6
                    .to_ipv4_mapped()
                    .is_some_and(|v4| is_blocked_ip(v4.into()))
        }
    }
}

fn guard(ip: IpAddr) -> Result<(), KeyserverUrlRejection> {
    if is_blocked_ip(ip) {
        let message = format!("refusing to connect to invalid address {ip}");
        return Err(KeyserverUrlRejection::permanent(message));
    }
    Ok(())
}

/// Validate a key-service base URL before it is handed to [`OnlineSource`].
/// Requires `https` (cleartext `http` is refused), extracts the host, and rejects any host that
/// is — or resolves to — an unspecified / multicast / broadcast / reserved address. The error
/// string says why.
///
/// The *config-time* check; [`OnlineSource`] re-guards before each request, closing the DNS-rebind window.
pub fn validate_keyserver_url(url: &str) -> Result<(), String> {
    resolve_and_guard(&to_base_url(url))
        .map(drop)
        .map_err(|rejection| rejection.message)
}

/// The key-service URL checks that need no DNS lookup: `https`, a host, a valid port, and
/// no literal invalid address (unspecified, multicast, broadcast, Class E). No rejection is
/// temporary. For a factory build, which no Stop can reach: the host lookup (and its guard) runs
/// at the first query, which is Stop-aware (`ctx.halt()`, ST-K1b, J10).
pub fn check_keyserver_url_static(url: &str) -> Result<(), KeyserverUrlRejection> {
    let url = to_base_url(url);
    let (host, _) = split_authority(&url)?;
    host.parse::<IpAddr>().map_or(Ok(()), guard)
}

// ureq's `ResolvedSocketAddrs` is a fixed 16-slot array; `push`ing a 17th
// address panics (out of bounds) on a host with many A records. Keep the
// first 16 — each already validated by `resolve_and_guard`.
const MAX_PINNED_ADDRS: usize = 16;

// The pinned-address resolver behind `hardened_agent`. Must be wired via `Agent::with_parts` —
// `new_with_config` silently keeps live DNS and reopens the rebind window.
#[derive(Debug)]
struct PinnedResolver(Vec<SocketAddr>);

impl Resolver for PinnedResolver {
    fn resolve(
        &self,
        _uri: &Uri,
        _config: &Config,
        _timeout: NextTimeout,
    ) -> Result<ResolvedSocketAddrs, ureq::Error> {
        let mut out = self.empty();
        for addr in self.0.iter().take(MAX_PINNED_ADDRS) {
            out.push(*addr);
        }
        if out.is_empty() {
            // The trait's contract: at least one address, or this error.
            return Err(ureq::Error::HostNotFound);
        }
        Ok(out)
    }
}

// Per spec, stop-design-v5 T17: "**60 s + body / 256 KiB/s (D3)**". `request_bytes` is all
// that was written for the request: the body plus a few hundred header bytes.
fn first_byte_budget(idle: Duration, request_bytes: u64) -> Duration {
    let micros = u128::from(request_bytes) * 1_000_000 / u128::from(FIRST_BYTE_RATE);
    idle.saturating_add(Duration::from_micros(
        u64::try_from(micros).unwrap_or(u64::MAX),
    ))
}

// Per spec, stop-design-v5 §2.7: "a ureq connector chained after `DefaultConnector` that
// re-arms a rolling per-read and per-write idle bound". It owns every bound after connect.
#[derive(Debug)]
struct IdleConnector {
    idle: Duration,
}

impl<In: Transport> Connector<In> for IdleConnector {
    type Out = IdleTransport<In>;

    fn connect(
        &self,
        _details: &ConnectionDetails,
        chained: Option<In>,
    ) -> Result<Option<Self::Out>, ureq::Error> {
        if let Some(inner) = &chained {
            let wire = on_wire(|w| w.connected = true);
            tracing::info!(
                target: "freemkv::keysource",
                phase = "keyserver_request",
                tls = inner.is_tls(),
                elapsed_ms = wire.elapsed_ms(),
                "connected to the key service"
            );
        }
        Ok(chained.map(|inner| IdleTransport {
            inner,
            idle: self.idle,
            request_bytes: 0,
            awaiting_reply: false,
        }))
    }
}

/// A transport whose every write and read gets a fresh stall bound (T16), except the wait
/// for a reply's first byte, which gets the upload-scaled budget (T17).
#[derive(Debug)]
struct IdleTransport<In> {
    inner: In,
    idle: Duration,
    /// Bytes written for the request now awaiting its reply.
    request_bytes: u64,
    /// A request was written and no reply byte has arrived yet.
    awaiting_reply: bool,
}

thread_local! {
    // Who hears of the query in flight on THIS thread (§2.7, T29), bumped by
    // IdleTransport on every byte moved. Thread-local: ureq's cached Agent
    // reuses one connector across queries whose ctx.progress() differs.
    static ACTIVE_QUERY_PROGRESS: std::cell::RefCell<Option<Arc<dyn Progress>>> =
        const { std::cell::RefCell::new(None) };
}

/// How far the request in flight on this thread got: what tells a refused connection from
/// a cut upload from an answer that never came.
#[derive(Debug, Clone, Copy, Default)]
struct Wire {
    /// The request's path for the log, with `<id>` for a disc's id.
    path: &'static str,
    started: Option<Instant>,
    /// The body's size; the headers sent with it are not counted.
    body_bytes: u64,
    /// A new connection was made, TLS included.
    connected: bool,
    /// Bytes written, headers included.
    sent: u64,
    /// The first byte of the answer arrived. Set above TLS: a handshake is no answer.
    answered: bool,
    /// The connection ended or failed while the answer was read.
    ended: bool,
}

thread_local! {
    static WIRE: std::cell::Cell<Wire> = std::cell::Cell::new(Wire::default());
}

// Changes this thread's `Wire` and returns it as it then is.
fn on_wire(change: impl FnOnce(&mut Wire)) -> Wire {
    let mut wire = WIRE.get();
    change(&mut wire);
    WIRE.set(wire);
    wire
}

/// Upload progress is logged once per this many bytes.
const UPLOAD_LOG_STEP: u64 = 1024 * 1024;

impl Wire {
    fn elapsed_ms(&self) -> u64 {
        self.started.map_or(0, |t| t.elapsed().as_millis() as u64)
    }

    // A pooled connection is used without a new `connect`, so bytes sent prove one too.
    fn was_connected(&self) -> bool {
        self.connected || self.sent > 0
    }

    // Where a failed request stopped, for the log.
    fn stage(&self) -> &'static str {
        match self {
            w if !w.was_connected() => "connecting",
            w if w.answered => "reading the answer",
            w if w.sent < w.body_bytes => "uploading the request",
            _ => "waiting for the answer",
        }
    }

    // The upload's log lines for a write of `amount` bytes, already counted in `sent`.
    fn log_upload(&self, amount: u64) {
        let before = self.sent.saturating_sub(amount);
        if self.body_bytes == 0 || before >= self.body_bytes {
            return;
        }
        if self.sent >= self.body_bytes {
            tracing::info!(
                target: "freemkv::keysource",
                phase = "keyserver_request",
                body_bytes = self.body_bytes,
                elapsed_ms = self.elapsed_ms(),
                "request uploaded; waiting for the key service's answer"
            );
        } else if before / UPLOAD_LOG_STEP != self.sent / UPLOAD_LOG_STEP {
            tracing::debug!(
                target: "freemkv::keysource",
                phase = "keyserver_request",
                sent_bytes = self.sent,
                body_bytes = self.body_bytes,
                elapsed_ms = self.elapsed_ms(),
                "uploading to the key service"
            );
        }
    }
}

// Bump this thread's active query progress, if `Lookup::start` set one; a no-op
// off a worker thread (or with no ctx.progress()).
fn bump_active_progress() {
    ACTIVE_QUERY_PROGRESS.with_borrow(|progress| {
        if let Some(progress) = progress {
            progress.bump();
        }
    });
}

// ureq hands an unconfigured phase `NotHappening`; the tighter of that and `bound` wins.
fn within(timeout: NextTimeout, bound: Duration) -> NextTimeout {
    let bound = UreqDuration::Exact(bound);
    NextTimeout {
        after: if timeout.after < bound {
            timeout.after
        } else {
            bound
        },
        ..timeout
    }
}

impl<In: Transport> Transport for IdleTransport<In> {
    fn buffers(&mut self) -> &mut dyn Buffers {
        self.inner.buffers()
    }

    fn transmit_output(&mut self, amount: usize, timeout: NextTimeout) -> Result<(), ureq::Error> {
        // T16: "60 s with no bytes written"; the first write after a reply starts a request.
        if !self.awaiting_reply {
            self.awaiting_reply = true;
            self.request_bytes = 0;
        }
        self.request_bytes = self.request_bytes.saturating_add(amount as u64);
        let result = self
            .inner
            .transmit_output(amount, within(timeout, self.idle));
        // §2.7, T29: "bumps it on every byte moved."
        if result.is_ok() && amount > 0 {
            bump_active_progress();
            on_wire(|w| w.sent = w.sent.saturating_add(amount as u64)).log_upload(amount as u64);
        }
        result
    }

    fn await_input(&mut self, timeout: NextTimeout) -> Result<bool, ureq::Error> {
        // T17 until the reply's first byte, then T16: "60 s with no bytes read".
        let bound = if self.awaiting_reply {
            first_byte_budget(self.idle, self.request_bytes)
        } else {
            self.idle
        };
        let result = self.inner.await_input(within(timeout, bound));
        if !matches!(result, Ok(true)) {
            on_wire(|w| w.ended = true);
        }
        let progressed = result?;
        if progressed {
            if self.awaiting_reply {
                let wire = on_wire(|w| w.answered = true);
                tracing::info!(
                    target: "freemkv::keysource",
                    phase = "keyserver_request",
                    sent_bytes = wire.sent,
                    elapsed_ms = wire.elapsed_ms(),
                    "the key service started to answer"
                );
            }
            self.awaiting_reply = false;
            // §2.7, T29: "bumps it on every byte moved."
            bump_active_progress();
        }
        Ok(progressed)
    }

    fn is_open(&mut self) -> bool {
        self.inner.is_open()
    }

    fn is_tls(&self) -> bool {
        self.inner.is_tls()
    }
}

/// Build a ureq agent that follows zero redirects (so a public URL can't
/// 30x-redirect to an internal host) and pins DNS resolution to `pinned`
/// (the addresses already validated by [`resolve_and_guard`]).
fn hardened_agent(pinned: Vec<SocketAddr>) -> ureq::Agent {
    hardened_agent_with(pinned, IDLE_TIMEOUT)
}

// `hardened_agent` with a caller-chosen idle bound, so the stall rules are testable at scale.
// Per spec, stop-design-v5 §2.7: "There is **no total cap.**" — no phase total is configured.
fn hardened_agent_with(pinned: Vec<SocketAddr>, idle: Duration) -> ureq::Agent {
    let config = Config::builder()
        .max_redirects(0)
        // Every status is an answer, and this file says what it means.
        .http_status_as_error(false)
        .timeout_connect(Some(CONNECT_TIMEOUT))
        // Never the env proxy: PinnedResolver would also answer the proxy's lookup with the key
        // service's address, so with HTTP(S)_PROXY/ALL_PROXY set every key lookup failed.
        .proxy(None)
        .build();
    // `with_parts`, never `new_with_config` — see [`PinnedResolver`].
    ureq::Agent::with_parts(
        config,
        DefaultConnector::new().chain(IdleConnector { idle }),
        PinnedResolver(pinned),
    )
}

// Where `addrs` lead, for the log: a filter that answers the service's name with this machine
// or the local network makes every connection fail at once.
fn address_kinds(addrs: &[SocketAddr]) -> String {
    let kind = |ip: IpAddr| match ip.to_canonical() {
        ip if ip.is_loopback() => "this machine",
        ip if ip.is_unspecified() => "unspecified",
        IpAddr::V4(v4) if v4.is_private() || v4.is_link_local() => "local network",
        // RFC 6598 shared space: a carrier's NAT, or a VPN such as Tailscale.
        IpAddr::V4(v4) if v4.octets()[0] == 100 && v4.octets()[1] & 0xc0 == 64 => {
            "carrier NAT or VPN"
        }
        IpAddr::V6(v6) if v6.is_unique_local() || v6.is_unicast_link_local() => "local network",
        _ => "internet",
    };
    let mut kinds: Vec<&str> = addrs.iter().map(|a| kind(a.ip())).collect();
    kinds.sort_unstable();
    kinds.dedup();
    kinds.join(", ")
}

#[cfg(test)]
type TestResolve = Arc<dyn Fn() -> Result<Vec<SocketAddr>, KeyserverUrlRejection> + Send + Sync>;

// Test seam: replaces the host lookup and the base URL, so a loopback stub can play the service.
#[cfg(test)]
#[derive(Clone)]
struct TestNet {
    resolve: TestResolve,
    base_url: String,
    idle: Duration,
}

// What `ready` gives, asked again every slice; `None` once `deadline` has passed. A Stop ends the
// wait as `Halted`.
fn poll<T>(
    halt: &Halt,
    deadline: Option<Instant>,
    ready: impl Fn() -> Option<T>,
) -> Result<Option<T>, Error> {
    loop {
        halt::check(halt)?;
        if let Some(value) = ready() {
            return Ok(Some(value));
        }
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Ok(None);
        }
        std::thread::sleep(WAIT_SLICE);
    }
}

fn acquire_query_slot(host: &str, halt: &Halt) -> Result<Slot, Error> {
    // Without a deadline only a Stop ends the wait.
    poll(halt, None, || Slot::take(&QUERY_INFLIGHT, host))?.ok_or(Error::Halted)
}

// The key a URL's worker slots are counted under. One with no parsable host still gets slots
// (keyed by the URL); its worker then fails the address guard at once.
fn slot_host(url: &str) -> String {
    split_authority(url)
        .map_or(url, |(host, _)| host)
        .to_owned()
}

// Runs `work` (DNS and request) on a worker in one of `host`'s slots.
fn start_worker<T: Send + 'static>(
    host: &str,
    halt: &Halt,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<mpsc::Receiver<T>, Error> {
    let waited = Instant::now();
    let slot = acquire_query_slot(host, halt)?;
    tracing::info!(target: "freemkv::keysource", phase = "keyserver_slot", waited_ms = waited.elapsed().as_millis() as u64, "key-service connection slot acquired");
    let (tx, rx) = mpsc::channel();
    let started = slot.spawn("keysource-online", move || {
        let _ = tx.send(work());
    });
    if !started {
        tracing::warn!(
            target: "freemkv::keysource",
            phase = "keyserver_request",
            "could not start the key-service worker; the service was not asked"
        );
        return Err(Error::KeyServiceUnavailable);
    }
    Ok(rx)
}

// What a worker came back with. Per spec, stop-design-v5 §2.7: "The caller never blocks inside
// ureq"; on Stop it returns `Halted` within a slice, and the worker is abandoned: its answer is
// dropped with the channel.
fn worker_answer<T>(answer: &mpsc::Receiver<T>, halt: &Halt) -> Result<T, Error> {
    if let Some(answer) = halt::recv(halt, answer)? {
        return Ok(answer);
    }
    tracing::warn!(
        target: "freemkv::keysource",
        phase = "keyserver_request",
        "the key-service worker ended without an answer"
    );
    Err(Error::KeyServiceUnavailable)
}

/// The last agent built, with the address set (sorted, deduped — an order-insensitive SET KEY)
/// it was pinned to. Reused only when a fresh resolve + SSRF-guard of the host yields the
/// identical address set: only the pooled TLS connection is reused, never an un-reguarded address.
type AgentCache = Arc<Mutex<Option<(Vec<SocketAddr>, Arc<ureq::Agent>)>>>;

pub struct OnlineSource {
    service: Endpoint,
    /// KU-K1 (J15): whether the most recent `query` failure was transport-class
    /// (`DecodeReachability::Transport`). Reset on every success.
    last_failure_transport: AtomicBool,
    known: Mutex<Known>,
    /// The UTC day, which ends a host-certificate session; the tests move it.
    utc_day: fn() -> u64,
}

// The agent pinned to `pinned`: the cached one when the address SET is unchanged, else a fresh one.
fn pinned_agent(cache: &AgentCache, pinned: Vec<SocketAddr>) -> Arc<ureq::Agent> {
    let mut key = pinned.clone();
    key.sort();
    key.dedup();
    let mut guard = lock(cache);
    if let Some((cached_key, agent)) = guard.as_ref()
        && *cached_key == key
    {
        return agent.clone();
    }
    let agent = Arc::new(hardened_agent(pinned));
    *guard = Some((key, agent.clone()));
    agent
}

impl OnlineSource {
    /// `base_url` is the service's base address, to which the protocol's paths are added; one
    /// saved before 1.9.0 may end in `/decode`, which is dropped. Both are taken as
    /// [`clean_pasted`] leaves them; an `https` scheme may be written in any case.
    pub fn new(base_url: impl Into<String>, secret: impl Into<String>) -> Self {
        let (pasted_url, pasted_secret) = (base_url.into(), secret.into());
        let (url, secret) = (clean_pasted(&pasted_url), clean_pasted(&pasted_secret));
        if url != pasted_url || secret != pasted_secret {
            tracing::info!(
                target: "freemkv::keysource",
                url_bytes_removed = pasted_url.len() - url.len(),
                token_bytes_removed = pasted_secret.len() - secret.len(),
                "removed spaces, line breaks or invisible characters pasted with the \
                 key-service URL or token"
            );
        }
        Self {
            service: Endpoint {
                base_url: to_base_url(&url),
                secret,
                agents: AgentCache::default(),
                #[cfg(test)]
                test_net: None,
            },
            last_failure_transport: AtomicBool::new(false),
            known: Mutex::default(),
            utc_day: today_utc,
        }
    }

    // Refuses a URL or token no request can be made with, before anything is read or sent.
    fn check_config(&self) -> Result<(), Error> {
        // The requests carry key material and, when configured, a replayable bearer token:
        // never over plaintext.
        if !self.service.base_url.starts_with("https://")
            && http_on_loopback(&self.service.base_url).is_none()
        {
            tracing::error!(
                target: "freemkv::keysource",
                error = %Error::KeyServiceUrlInvalid,
                "key-service URL is not https:// — refusing to send key material \
                 and credentials in cleartext; the service was NOT asked about this disc \
                 (fix the URL scheme), which is not the same as this disc having no key"
            );
            return Err(Error::KeyServiceUrlInvalid);
        }
        if !token_is_sendable(&self.service.secret) {
            tracing::error!(
                target: "freemkv::keysource",
                error = %Error::KeyServiceTokenInvalid,
                token_chars = self.service.secret.chars().count(),
                bad_chars = self.service.secret.chars().filter(|c| !c.is_ascii_graphic()).count(),
                "key-service token holds characters no token has (a space or a non-ASCII \
                 character); the service was NOT asked (paste the token again)"
            );
            return Err(Error::KeyServiceTokenInvalid);
        }
        Ok(())
    }

    /// Asks `/v1/status`, with the token and nothing about a disc. `Err` is the failure a rip
    /// would get; [`take_last_decode_reachability`] has the HTTP status.
    pub fn check_service(&self) -> Result<KeyserverAnswer, Error> {
        tracing::info!(
            target: "freemkv::keysource",
            url_chars = self.service.base_url.chars().count(),
            has_token = !self.service.secret.is_empty(),
            token_chars = self.service.secret.len(),
            "testing the key-service connection"
        );
        set_last_decode_reachability(None);
        self.check_config()?;
        let (status, answer) = match self.service.get("/v1/status", || true) {
            Ok(sent) => (http_status(&sent), interpret_status(sent)),
            Err(e) => (None, Err(e)),
        };
        set_last_decode_reachability(reachability(status, answer.as_ref().err()));
        answer
    }

    // One lookup of this disc's keys. `Ok(empty)`: the service has no key, or was not asked for
    // lack of disc data. `Err`: it gave no answer. `halt` stops it.
    fn query_with(
        &self,
        kind: KeyKind,
        ctx: &dyn ResolveCtx,
        halt: &Halt,
    ) -> Result<Vec<UnitKey>, Error> {
        // So that the slot tells of this query only: `None` when nothing was sent.
        set_last_decode_reachability(None);
        // No configured service: nothing to resolve.
        if self.service.base_url.is_empty() {
            return Ok(Vec::new());
        }
        self.check_config()?;
        // A pending Stop returns before any disc material is read.
        halt::check(halt)?;
        let Some(disc_hash) = protocol_hash(ctx.disc_hash()) else {
            tracing::info!(
                target: "freemkv::keysource",
                "the disc's key file was not read, so it has no disc hash to ask about; skipping \
                 the online source"
            );
            return Ok(Vec::new());
        };
        let mut samples = ctx.samples(MAX_SAMPLE_UNITS);
        samples.truncate(MAX_SAMPLE_UNITS);
        let n = samples.len();
        if n < MIN_SAMPLE_UNITS {
            tracing::info!(
                target: "freemkv::keysource",
                samples = n,
                min = MIN_SAMPLE_UNITS,
                "too few content samples to ask a key service with; skipping the online source"
            );
            return Ok(Vec::new());
        }
        tracing::info!(
            target: "freemkv::keysource",
            phase = "keyserver_request",
            kind = kind.name(),
            samples = n,
            url_chars = self.service.base_url.chars().count(),
            has_token = !self.service.secret.is_empty(),
            token_chars = self.service.secret.len(),
            "asking the key service about this disc"
        );
        let lookup = Lookup {
            source: self,
            kind,
            disc_hash,
            ctx,
            samples,
            halt,
            bdplus_unreadable: Default::default(),
        };
        let (answer, reachability) = match lookup.run() {
            Ok((keys, reachability)) => (Ok(keys), Some(reachability)),
            Err((e, reachability)) => (Err(e), reachability),
        };
        // "Reachability is recorded on the caller's thread, and only when the
        // worker's result arrives" (stop-design-v5 §2.7); on a Stop, nothing is.
        set_last_decode_reachability(reachability);
        answer
    }

    // `query_with` under the ctx's own Stop (ST-K1b); a ctx without one cannot be stopped.
    fn query(&self, kind: KeyKind, ctx: &dyn ResolveCtx) -> Result<Vec<UnitKey>, Error> {
        let halt = ctx.halt().cloned().unwrap_or_default();
        let result = self.query_with(kind, ctx, &halt);
        // KU-K1 (J15): a PEEK at the slot, never a `take`: a caller downstream of `resolve` (the
        // server) still reads the same verdict once.
        let transport = result.is_err()
            && LAST_DECODE_REACHABILITY.get() == Some(DecodeReachability::Transport);
        self.last_failure_transport
            .store(transport, Ordering::Relaxed);
        result
    }
}

/// What a request carries, which gives its method too.
enum Payload<'a> {
    /// A GET.
    None,
    /// A POST.
    Json(&'a str),
    /// A PUT.
    Upload(&'a mut Upload),
}

/// Where a request goes and with what token.
#[derive(Clone)]
struct Endpoint {
    base_url: String,
    secret: String,
    agents: AgentCache,
    #[cfg(test)]
    test_net: Option<TestNet>,
}

impl Endpoint {
    // Resolve + SSRF-guard the host just before the request and pin the validated addresses, so
    // a DNS rebind after config time can't redirect it to an internal host. Also the base URL.
    fn guarded_agent(&self) -> Result<(Arc<ureq::Agent>, &str), KeyserverUrlRejection> {
        #[cfg(test)]
        let guarded = match &self.test_net {
            Some(t) => (t.resolve)(),
            None => resolve_and_guard(&self.base_url),
        };
        #[cfg(not(test))]
        let guarded = {
            let t0 = Instant::now();
            let g = resolve_and_guard(&self.base_url);
            // Count and kind only: the addresses themselves are never logged.
            tracing::info!(
                target: "freemkv::keysource",
                phase = "keyserver_dns",
                ok = g.is_ok(),
                addrs = g.as_ref().map(|a| a.len()).unwrap_or(0),
                kinds = %g.as_ref().map(|a| address_kinds(a)).unwrap_or_default(),
                ipv6 = g.as_ref().map_or(0, |a| a.iter().filter(|a| a.is_ipv6()).count()),
                elapsed_ms = t0.elapsed().as_millis() as u64,
                "key-service host lookup finished"
            );
            g
        };
        let pinned = guarded?;
        #[cfg(test)]
        if let Some(t) = &self.test_net {
            let agent = Arc::new(hardened_agent_with(pinned, t.idle));
            return Ok((agent, t.base_url.as_str()));
        }
        Ok((pinned_agent(&self.agents, pinned), self.base_url.as_str()))
    }

    // `request` with the token, when there is one.
    fn authorised<B>(&self, request: ureq::RequestBuilder<B>) -> ureq::RequestBuilder<B> {
        if self.secret.is_empty() {
            return request;
        }
        request.header("Authorization", format!("Bearer {}", self.secret))
    }

    fn get(&self, path: &'static str, may_send: impl FnOnce() -> bool) -> Result<Sent, Error> {
        self.request(path, path, Payload::None, may_send)
    }

    // One request to `url_path`, which is `path` in the log. `may_send` is asked once, right
    // before the connection; on a no nothing is sent and this is `Halted`. SECURITY: never log
    // the body, the token, or `url_path`, which may hold a disc's id.
    fn request(
        &self,
        path: &'static str,
        url_path: &str,
        body: Payload,
        may_send: impl FnOnce() -> bool,
    ) -> Result<Sent, Error> {
        let (agent, base_url) = match self.guarded_agent() {
            Ok(ready) => ready,
            // Did-not-RESOLVE is the service unreachable, not a bad URL.
            Err(rejection) if rejection.is_temporary() => {
                let err = Error::KeyServiceHostNotFound;
                tracing::warn!(
                    target: "freemkv::keysource",
                    phase = "keyserver_request",
                    path,
                    error = %err,
                    "the key service's host was not found (DNS failure or timeout), so the \
                     service was not asked"
                );
                return Err(err);
            }
            Err(_) => {
                // THAT the URL was rejected, never WHY (the message names the address).
                let err = Error::KeyServiceUrlInvalid;
                tracing::error!(
                    target: "freemkv::keysource",
                    phase = "keyserver_request",
                    path,
                    error = %err,
                    "the key service's URL cannot be used, so the service was not asked (fix \
                     the URL)"
                );
                return Err(err);
            }
        };
        if !may_send() {
            return Err(Error::Halted);
        }
        let url = format!("{base_url}{url_path}");
        let body_bytes = match &body {
            Payload::None => 0,
            Payload::Json(text) => text.len() as u64,
            Payload::Upload(upload) => upload.bytes,
        };
        tracing::info!(
            target: "freemkv::keysource",
            phase = "keyserver_request",
            path,
            body_bytes,
            "begin"
        );
        on_wire(|w| {
            *w = Wire {
                path,
                started: Some(Instant::now()),
                body_bytes,
                ..Wire::default()
            };
        });
        Ok(match body {
            Payload::None => self.authorised(agent.get(&url)).call(),
            Payload::Json(text) => self
                .authorised(agent.post(&url))
                .header("Content-Type", "application/json")
                .send(text.as_bytes()),
            Payload::Upload(upload) => self
                .authorised(agent.put(&url))
                .header("Content-Type", "application/octet-stream")
                .header("Content-Length", upload.bytes)
                .send(ureq::SendBody::from_reader(upload)),
        })
    }
}

/// What the HTTP client made of one request. Every HTTP status is an `Ok`.
type Sent = Result<ureq::http::Response<ureq::Body>, ureq::Error>;

/// What a key service said to [`OnlineSource::check_service`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum KeyserverAnswer {
    /// The address and the token are good (HTTP 204).
    TokenAccepted,
    /// It said no with this HTTP status (404), which does not tell a wrong token from a wrong
    /// address.
    TokenNotConfirmed(u16),
}

fn interpret_status(sent: Sent) -> Result<KeyserverAnswer, Error> {
    let status = sent.map_err(|e| send_failure(&e))?.status().as_u16();
    let answer = match status {
        204 => KeyserverAnswer::TokenAccepted,
        404 => KeyserverAnswer::TokenNotConfirmed(status),
        _ => return Err(http_failure(status)),
    };
    tracing::info!(
        target: "freemkv::keysource",
        phase = "keyserver_request",
        http_status = status,
        elapsed_ms = WIRE.get().elapsed_ms(),
        ?answer,
        "key-service test answered"
    );
    Ok(answer)
}

/// How a lookup of a disc's keys ended: what a caller needs to tell a *genuine no-key* (the
/// service answered) from a *transient outage* (no answer, or a 5xx) WITHOUT a second request.
/// Recorded per thread by [`OnlineSource`] for every lookup and connection test; read (and
/// cleared) with [`take_last_decode_reachability`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeReachability {
    /// The service answered. 200: it said whether it has keys for the disc (a 404 to the request
    /// for the keys is the same as an empty list of them). 404: it does not accept the token, or
    /// gives no keys. Any other: the HTTP status of the request that failed.
    Status(u16),
    /// No whole HTTP answer: connection refused, timeout, DNS or TLS failure.
    Transport,
}

fn http_status(sent: &Sent) -> Option<u16> {
    sent.as_ref().ok().map(|r| r.status().as_u16())
}

// Whether `failure` says that no whole HTTP answer came: one that stops half way is none.
fn is_no_answer(failure: &Error) -> bool {
    matches!(
        failure,
        Error::KeyServiceHostNotFound
            | Error::KeyServiceTls
            | Error::KeyServiceTimeout
            | Error::KeyServiceUnavailable
    )
}

fn reachability(status: Option<u16>, failure: Option<&Error>) -> Option<DecodeReachability> {
    if failure.is_some_and(is_no_answer) {
        return Some(DecodeReachability::Transport);
    }
    status.map(DecodeReachability::Status)
}

thread_local! {
    // The reachability of the most recent request on THIS thread. A
    // thread-local (not a struct field) because resolution runs synchronously on
    // the caller's thread while `OnlineSource` is boxed behind `dyn KeySource`.
    static LAST_DECODE_REACHABILITY: std::cell::Cell<Option<DecodeReachability>> =
        const { std::cell::Cell::new(None) };
}

/// Take — read and clear — the reachability of the most recent key request made ON THIS
/// THREAD. `None` if there was none since the last take, nothing was sent, or the head of the
/// answer could not be read.
pub fn take_last_decode_reachability() -> Option<DecodeReachability> {
    LAST_DECODE_REACHABILITY.take()
}

/// Set this thread's reachability slot, as every key request does. Exported with the feature
/// `test-hooks`: lets a caller test its [`take_last_decode_reachability`] handling offline.
pub fn set_last_decode_reachability(outcome: Option<DecodeReachability>) {
    LAST_DECODE_REACHABILITY.set(outcome);
}

// The operator action an HTTP status implies, as PROTOCOL.md lists them: 401/403 fix the token,
// 429 back off, 408/425/5xx wait, any other check the URL. None is "no key".
fn classify_http_status(code: u16) -> Error {
    match code {
        401 | 403 => Error::KeyServiceUnauthorized,
        429 => Error::KeyServiceRateLimited,
        408 | 425 | 500..=599 => Error::KeyServiceServerError,
        _ => Error::KeyServiceBadReply,
    }
}

// Logs an HTTP status that is a failure of the service, and returns its error.
fn http_failure(code: u16) -> Error {
    let err = classify_http_status(code);
    let wire = WIRE.get();
    tracing::warn!(
        target: "freemkv::keysource",
        phase = "keyserver_request",
        path = wire.path,
        http_status = code,
        error = %err,
        elapsed_ms = wire.elapsed_ms(),
        "{}",
        match err {
            Error::KeyServiceUnauthorized => "the key service does not accept the token",
            Error::KeyServiceRateLimited => "too many requests to the key service",
            Error::KeyServiceServerError => "the key service has a fault of its own",
            _ => "not an answer of a key service: the URL may be wrong",
        }
    );
    err
}

// The error of a request that got no HTTP status, by what failed and how far it got.
fn classify_send_error(e: &ureq::Error, wire: Wire) -> Error {
    use std::io::ErrorKind;
    use ureq::Error as U;
    match e {
        // Refused by the HTTP client before a connection: the token was checked already.
        U::Http(_) | U::BadUri(_) | U::RequireHttpsOnly(_) => Error::KeyServiceUrlInvalid,
        U::HostNotFound => Error::KeyServiceHostNotFound,
        U::Tls(_) | U::Rustls(_) | U::TlsRequired => Error::KeyServiceTls,
        U::Timeout(_) if wire.was_connected() => Error::KeyServiceTimeout,
        // A compressed answer that is damaged, or that ends too early on a connection that
        // did not. One the network cut has the kind of the cut, and is judged by it below.
        U::Decompress(_, io)
            if io.kind() == ErrorKind::InvalidInput
                || (io.kind() == ErrorKind::UnexpectedEof && !wire.ended) =>
        {
            Error::KeyServiceBadReply
        }
        U::Io(io) | U::Decompress(_, io) => match io.kind() {
            // rustls reports a failed handshake (an untrusted certificate) and a later fault
            // of the secure connection through this one kind.
            ErrorKind::InvalidData if wire.answered => Error::KeyServiceBadReply,
            ErrorKind::InvalidData if !wire.was_connected() => Error::KeyServiceTls,
            ErrorKind::TimedOut if wire.was_connected() => Error::KeyServiceTimeout,
            _ => Error::KeyServiceUnavailable,
        },
        U::Protocol(_) | U::LargeResponseHeader(..) => Error::KeyServiceBadReply,
        // ureq's enum is non_exhaustive; what is left all means no connection, or a cut one.
        _ => Error::KeyServiceUnavailable,
    }
}

// What failed, for the log: the error's type names only, never a text that could hold the
// host, its address or a header.
fn failure_label(e: &ureq::Error) -> String {
    let names = |debug: String| -> String {
        debug
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '(')
            .take(80)
            .collect()
    };
    match e {
        ureq::Error::Io(io) => {
            let inner = io.get_ref().map(|i| names(format!("{i:?}")));
            let os = io.raw_os_error().map(|n| format!(" os={n}"));
            format!(
                "Io({:?}) {}{}",
                io.kind(),
                inner.unwrap_or_default(),
                os.unwrap_or_default()
            )
            .trim_end()
            .to_string()
        }
        // Which part of the request the HTTP client refused to send: its own text is not used.
        ureq::Error::Http(http) => {
            let part = if http.is::<ureq::http::header::InvalidHeaderValue>() {
                "token header"
            } else if http.is::<ureq::http::uri::InvalidUri>() {
                "URL"
            } else {
                "request"
            };
            format!("Http(invalid {part})")
        }
        other => names(format!("{other:?}")),
    }
}

// Logs a request that got no whole HTTP answer, and returns its error.
fn send_failure(e: &ureq::Error) -> Error {
    let wire = WIRE.get();
    let err = classify_send_error(e, wire);
    let stage = if matches!(err, Error::KeyServiceUrlInvalid) {
        "building the request (nothing was sent)"
    } else {
        wire.stage()
    };
    tracing::warn!(
        target: "freemkv::keysource",
        phase = "keyserver_request",
        path = wire.path,
        error = %err,
        cause = %failure_label(e),
        stage,
        sent_bytes = wire.sent,
        body_bytes = wire.body_bytes,
        elapsed_ms = wire.elapsed_ms(),
        "the request to the key service failed"
    );
    err
}

// The body of an answer, or `None` when it is longer than `cap`: a hostile server cannot make
// the client run out of memory.
fn read_capped(
    resp: &mut ureq::http::Response<ureq::Body>,
    cap: usize,
) -> Result<Option<Vec<u8>>, Error> {
    let mut body = Vec::new();
    resp.body_mut()
        .as_reader()
        .take(cap as u64 + 1)
        .read_to_end(&mut body)
        .map_err(|e| send_failure(&ureq::Error::from(e)))?;
    Ok((body.len() <= cap).then_some(body))
}

// Days since 1970-01-01 UTC.
fn today_utc() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() / 86_400)
}

/// The base URL and the token: what one session's answer belongs to.
type CertKey = (String, String);

/// This process's host-certificate answers, in memory only. Each call costs quota, so every
/// drive and scan shares them.
static HOST_CERTS: Mutex<BTreeMap<CertKey, CertSession>> = Mutex::new(BTreeMap::new());

/// What is known of one service and token on one UTC day.
struct CertSession {
    day: u64,
    /// A request got no answer, so the next one is the last.
    unanswered: bool,
    state: CertState,
}

enum CertState {
    /// The next scan that needs a certificate asks for it.
    Idle,
    InFlight(Arc<CertFlight>),
    /// Settled for the rest of the session: a certificate, or that there is none.
    Settled(Option<HostCert>),
}

/// One request for a certificate, shared by every caller that waits for it.
#[derive(Default)]
struct CertFlight {
    /// Callers waiting now: a request nobody waits for any more is not sent.
    waiting: AtomicUsize,
    outcome: OnceLock<CertOutcome>,
}

/// How a request for a certificate ended.
#[derive(Clone)]
enum CertOutcome {
    /// Nothing was sent, so it does not count as a request.
    NotSent,
    /// No answer, or a fault of the service's own: one more try in this session.
    Unanswered,
    /// The session's answer.
    Settled(Option<HostCert>),
}

/// Counts its caller in [`CertFlight::waiting`] until dropped.
struct CertWaiter<'a>(&'a CertFlight);

impl<'a> CertWaiter<'a> {
    fn on(flight: &'a CertFlight) -> Self {
        flight.waiting.fetch_add(1, Ordering::SeqCst);
        Self(flight)
    }
}

impl Drop for CertWaiter<'_> {
    fn drop(&mut self) {
        self.0.waiting.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The duty to make one request. Dropping it stores the outcome and wakes the waiters, also
/// when its worker never started or panicked.
struct CertRequest {
    key: CertKey,
    flight: Arc<CertFlight>,
    utc_day: fn() -> u64,
    outcome: CertOutcome,
}

impl CertRequest {
    fn run(mut self, endpoint: &Endpoint) {
        self.outcome = fetch_host_cert(endpoint, || self.may_send());
    }

    // Whether anyone still waits. From here on the request counts, even if the worker panics.
    fn may_send(&mut self) -> bool {
        if self.flight.waiting.load(Ordering::SeqCst) == 0 {
            return false;
        }
        self.outcome = CertOutcome::Unanswered;
        true
    }
}

impl Drop for CertRequest {
    fn drop(&mut self) {
        let outcome = std::mem::replace(&mut self.outcome, CertOutcome::NotSent);
        let mut sessions = lock(&HOST_CERTS);
        if let Some(session) = sessions.get_mut(&self.key) {
            session.state = match &outcome {
                CertOutcome::NotSent => CertState::Idle,
                CertOutcome::Unanswered if !session.unanswered => CertState::Idle,
                CertOutcome::Unanswered => CertState::Settled(None),
                CertOutcome::Settled(cert) => CertState::Settled(cert.clone()),
            };
            // The day of the answer, not of the question: a 429 just after midnight is
            // about the new day's quota.
            if !matches!(outcome, CertOutcome::NotSent) {
                session.day = (self.utc_day)();
                session.unanswered = matches!(outcome, CertOutcome::Unanswered);
            }
        }
        // After the state, so a waiter that asks again never finds this request.
        let _ = self.flight.outcome.set(outcome);
    }
}

/// What a caller that needs a certificate does next.
enum CertTurn {
    /// The session's answer is known.
    Known(Option<HostCert>),
    /// Wait for this request; with a [`CertRequest`], make it first.
    Wait(Arc<CertFlight>, Option<CertRequest>),
}

fn cert_turn(key: &CertKey, utc_day: fn() -> u64) -> CertTurn {
    let today = utc_day();
    let new_session = || CertSession {
        day: today,
        unanswered: false,
        state: CertState::Idle,
    };
    let mut sessions = lock(&HOST_CERTS);
    let session = sessions.entry(key.clone()).or_insert_with(new_session);
    if session.day != today && !matches!(session.state, CertState::InFlight(_)) {
        *session = new_session();
    }
    match &session.state {
        CertState::Settled(cert) => return CertTurn::Known(cert.clone()),
        CertState::InFlight(flight) => return CertTurn::Wait(flight.clone(), None),
        CertState::Idle => {}
    }
    let flight = Arc::new(CertFlight::default());
    session.state = CertState::InFlight(flight.clone());
    let request = CertRequest {
        key: key.clone(),
        flight: flight.clone(),
        utc_day,
        outcome: CertOutcome::NotSent,
    };
    CertTurn::Wait(flight, Some(request))
}

// Hands `request` to a worker in one of the host's slots. `false` when that was not possible
// before `deadline`; the request is then not made.
fn start_cert_request(
    request: CertRequest,
    endpoint: Endpoint,
    halt: &Halt,
    deadline: Instant,
) -> Result<bool, Error> {
    let host = slot_host(&endpoint.base_url);
    let slot = poll(halt, Some(deadline), || Slot::take(&QUERY_INFLIGHT, &host))?;
    Ok(slot.is_some_and(|slot| slot.spawn("keysource-cert", move || request.run(&endpoint))))
}

// Asks `endpoint` for a certificate, on the worker, and says what the answer means for the
// session.
fn fetch_host_cert(endpoint: &Endpoint, may_send: impl FnOnce() -> bool) -> CertOutcome {
    let answer = endpoint.get("/v1/host-cert", may_send);
    match answer.and_then(interpret_host_cert) {
        Ok(cert) => CertOutcome::Settled(cert),
        Err(Error::Halted) => CertOutcome::NotSent,
        Err(e) if is_no_answer(&e) || matches!(e, Error::KeyServiceServerError) => {
            CertOutcome::Unanswered
        }
        Err(_) => CertOutcome::Settled(None),
    }
}

// The certificate in the service's answer; `None` when it has none. SECURITY: never log the
// body.
fn interpret_host_cert(sent: Sent) -> Result<Option<HostCert>, Error> {
    let mut resp = sent.map_err(|e| send_failure(&e))?;
    let cert = match resp.status().as_u16() {
        200 => {
            let body = read_capped(&mut resp, MAX_HOST_CERT_BYTES)?;
            let Some(cert) = body.and_then(|b| parse_host_cert(&b)) else {
                let err = Error::KeyServiceBadReply;
                tracing::warn!(
                    target: "freemkv::keysource",
                    phase = "keyserver_hostcert",
                    error = %err,
                    "the key service's answer holds no readable host certificate"
                );
                return Err(err);
            };
            Some(cert)
        }
        404 => None,
        status => return Err(http_failure(status)),
    };
    tracing::info!(
        target: "freemkv::keysource",
        phase = "keyserver_hostcert",
        http_status = resp.status().as_u16(),
        elapsed_ms = WIRE.get().elapsed_ms(),
        "{}",
        match &cert {
            Some(_) => "certificate received",
            None => "the key service gave no host certificate",
        }
    );
    Ok(cert)
}

// The certificate in an answer; unknown fields are ignored.
fn parse_host_cert(body: &[u8]) -> Option<HostCert> {
    let json: serde_json::Value = serde_json::from_slice(body).ok()?;
    let certificate = hex_field::<92>(&json, "certificate")?;
    let private_key = hex_field::<20>(&json, "private_key")?;
    // The type byte of an AACS 1.0 host certificate.
    (certificate[0] == 0x02).then(|| HostCert {
        private_key,
        certificate: certificate.to_vec(),
        private_key_v2: None,
        certificate_v2: None,
    })
}

fn hex_field<const N: usize>(json: &serde_json::Value, name: &str) -> Option<[u8; N]> {
    exact_hex(json.get(name)?.as_str()?)
}

impl OnlineSource {
    // The session's certificate, asked for if need be, waiting `limit` at most. The worker
    // stores the answer, so a caller that leaves early does not cause a second request.
    fn host_cert_within(&self, halt: &Halt, limit: Duration) -> Result<Option<HostCert>, Error> {
        if self.service.base_url.is_empty()
            || self.service.secret.is_empty()
            || self.check_config().is_err()
        {
            return Ok(None);
        }
        let key = (self.service.base_url.clone(), self.service.secret.clone());
        let deadline = Instant::now() + limit;
        loop {
            halt::check(halt)?;
            let (flight, request) = match cert_turn(&key, self.utc_day) {
                CertTurn::Known(cert) => return Ok(cert),
                CertTurn::Wait(flight, request) => (flight, request),
            };
            let _waiter = CertWaiter::on(&flight);
            let asked_here = request.is_some();
            if let Some(request) = request
                && !start_cert_request(request, self.service.clone(), halt, deadline)?
            {
                return Ok(None);
            }
            match wait_for_cert(&flight, halt, deadline)? {
                Some(CertOutcome::Settled(cert)) => return Ok(cert),
                // The caller it was made for had gone: this one asks for itself.
                Some(CertOutcome::NotSent) if !asked_here => {}
                _ => return Ok(None),
            }
        }
    }
}

// The flight's outcome, or `None` once `deadline` has passed.
fn wait_for_cert(
    flight: &CertFlight,
    halt: &Halt,
    deadline: Instant,
) -> Result<Option<CertOutcome>, Error> {
    let outcome = poll(halt, Some(deadline), || flight.outcome.get().cloned())?;
    if outcome.is_none() {
        tracing::info!(
            target: "freemkv::keysource",
            phase = "keyserver_hostcert",
            "no host certificate from the key service in time; going on without it"
        );
    }
    Ok(outcome)
}

impl KeySource for OnlineSource {
    fn get_unit_keys(&self, ctx: &dyn ResolveCtx) -> Result<Vec<UnitKey>, Error> {
        self.query(KeyKind::Unit, ctx)
    }

    fn get_fmts_indexes(&self, ctx: &dyn ResolveCtx) -> Result<Vec<UnitKey>, Error> {
        self.query(KeyKind::Segment, ctx)
    }

    fn label(&self) -> &'static str {
        "online"
    }

    // The service's one certificate, asked for at most once per session. Only a Stop is an
    // error, and a disc's key lookup learns nothing from it: no verdict is recorded.
    fn host_certs(&self, halt: Option<&Halt>) -> Result<Vec<HostCert>, Error> {
        let halt = halt.cloned().unwrap_or_default();
        let cert = self.host_cert_within(&halt, HOST_CERT_WAIT)?;
        Ok(cert.into_iter().collect())
    }

    // KU-K1 (J15): only a transport-class failure (no answer at all) is retried by `resolve`.
    fn last_failure_was_transport(&self) -> bool {
        self.last_failure_transport.load(Ordering::Relaxed)
    }

    // KU J23: the VID is part of the request, so a Missing piece might open with the
    // disc's VID in hand.
    fn uses_vid(&self) -> bool {
        true
    }
}

#[cfg(test)]
#[path = "online_tests.rs"]
mod tests;
