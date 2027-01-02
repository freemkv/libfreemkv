use super::disc::{Keys, ask_keys, read_keys};
use super::*;
use crate::test_fixtures::log_of;
use std::io::Write as _;
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::sync::atomic::AtomicU64;

#[path = "online/disc_tests.rs"]
mod disc_exchange;

/// Counts the progress it hears of.
#[derive(Default)]
struct Beats {
    count: AtomicU64,
    // Each call under way holds a clone.
    busy: Arc<()>,
}

impl Beats {
    fn get(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }
    fn is_busy(&self) -> bool {
        Arc::strong_count(&self.busy) > 1
    }
}

impl Progress for Beats {
    fn bump(&self) {
        self.count.fetch_add(1, Ordering::Relaxed);
    }
    fn busy(&self) -> Box<dyn std::any::Any> {
        Box::new(self.busy.clone())
    }
}

// ── The address and the token as entered ───────────────────────────────

// Settings saved before 1.9.0 hold a `/decode` URL: they work on without a change.
#[test]
fn an_address_becomes_the_base_the_paths_are_added_to() {
    for (entered, base) in [
        ("https://k.test", "https://k.test"),
        ("https://k.test/", "https://k.test"),
        ("https://k.test/decode", "https://k.test"),
        ("https://k.test/decode/", "https://k.test"),
        (
            "HTTPS://k.test:8443/my-keys/decode",
            "https://k.test:8443/my-keys",
        ),
        ("https://k.test/my-keys//", "https://k.test/my-keys"),
        ("https://decode/decode", "https://decode"),
        // Not the last part of the path, or no path at all.
        ("https://decode", "https://decode"),
        ("https://k.test/decode/v2", "https://k.test/decode/v2"),
        ("https://k.test/predecode", "https://k.test/predecode"),
        ("", ""),
    ] {
        let src = OnlineSource::new(entered, "");
        assert_eq!(src.service.base_url, base, "{entered}");
    }
}

// A line break pasted with the token or the URL used to fail every request (E7028). Bidi
// isolates and the Arabic letter mark come along from web pages and chats and show nothing.
#[test]
fn what_a_paste_brings_along_is_removed() {
    for mark in [
        " ", "\r\n", "\u{feff}", "\u{200b}", "\u{61c}", "\u{2066}", "\u{2067}", "\u{2068}",
        "\u{2069}",
    ] {
        let pasted = |text: &str| format!("{mark}{text}{mark}");
        assert_eq!(clean_pasted(&pasted("s3cr3t")), "s3cr3t", "{mark:?}");
        let src = OnlineSource::new(pasted("https://8.8.8.8/keys"), pasted("s3cr3t"));
        assert_eq!(src.service.base_url, "https://8.8.8.8/keys", "{mark:?}");
        assert_eq!(src.service.secret, "s3cr3t", "{mark:?}");
    }
    assert_eq!(clean_pasted("s3c\nr3t"), "s3cr3t", "inside it too");
}

// ── The checks of a key-service URL ────────────────────────────────────

// A standing fault, which retrying does not change, is found without a host lookup: a factory
// build has no Stop that could end one (ST-K1b, J10).
#[test]
fn a_url_that_cannot_work_is_refused_without_a_lookup() {
    for (url, why) in [
        ("", "scheme"),
        ("not a url", "scheme"),
        ("ftp://example.com/keys", "scheme"),
        ("file:///etc/passwd", "scheme"),
        // Cleartext would show the key material and a token that can be replayed.
        ("http://8.8.8.8/keys", "scheme"),
        ("HTTP://8.8.8.8/keys", "scheme"),
        #[cfg(not(feature = "http-on-loopback"))]
        ("http://127.0.0.1:8787", "scheme"),
        ("https://", "no host"),
        ("https:///keys", "no host"),
        ("https://:8080/keys", "no host"),
        ("https://[::1/keys", "malformed IPv6 host"),
        // Not silently connected to on the default port.
        ("https://[::1]junk/keys", "malformed IPv6 authority"),
        ("https://example.com:notaport/keys", "invalid port"),
        ("https://example.com:99999/keys", "invalid port"),
        ("https://example.com:/keys", "invalid port"),
        // A path added behind a query or a fragment would never reach the service.
        ("https://8.8.8.8/keys?a=b", "base address"),
        ("https://8.8.8.8/#/decode", "base address"),
        ("https://8.8.8.8/a b", "not allowed"),
        ("https://0.0.0.0/keys", "invalid address"),
        ("https://224.0.0.1/keys", "invalid address"),
        ("https://240.0.0.1/latest/meta-data", "invalid address"),
        ("https://255.255.255.255/keys", "invalid address"),
        ("https://[::]/keys", "invalid address"),
        ("https://[ff02::1]:8443/keys", "invalid address"),
    ] {
        let lookups = DNS_LOOKUPS.get();
        let refused = check_keyserver_url_static(url).expect_err(url);
        assert_eq!(DNS_LOOKUPS.get(), lookups, "{url}");
        assert!(refused.message.contains(why), "{url}: {refused}");
        assert!(!refused.is_temporary(), "{url}");
        assert_eq!(refused.to_string(), refused.message);
        // The check with a lookup finds the same.
        assert_eq!(validate_keyserver_url(url), Err(refused.message.clone()));
        assert_eq!(resolve_and_guard(&to_base_url(url)), Err(refused), "{url}");
    }
}

// A home app: services on this machine and on the local network are valid. An address in
// numbers needs no DNS.
#[test]
fn a_url_with_an_address_that_can_be_reached_is_accepted() {
    let lan = |octets: [u8; 4]| format!("https://{}:8080/keys", IpAddr::from(octets));
    for (url, port) in [
        ("https://8.8.8.8/keys", 443),
        ("https://8.8.8.8:8443/keys", 8443),
        ("https://[2606:4700:4700::1111]/keys", 443),
        ("https://[2606:4700:4700::1111]:8443/keys", 8443),
        ("https://127.0.0.1/keys", 443),
        ("https://169.254.169.254/keys", 443),
        ("https://[::1]:9000/keys", 9000),
        (&lan([192, 168, 0, 1]), 8080),
        (&lan([10, 0, 0, 5]), 8080),
        // RFC 3986 §3.1: a scheme's case does not matter.
        ("HTTPS://8.8.8.8/keys", 443),
        ("Https://8.8.8.8/keys", 443),
        (" https://8.8.8.8/keys\n", 443),
    ] {
        assert_eq!(check_keyserver_url_static(url), Ok(()), "{url}");
        assert_eq!(validate_keyserver_url(url), Ok(()), "{url}");
        let addrs = resolve_and_guard(&to_base_url(url)).expect(url);
        assert!(addrs.iter().all(|a| a.port() == port), "{url}: {addrs:?}");
    }
}

// Only a failed host lookup can pass by itself. `.test` (RFC 6761) never resolves.
#[test]
fn a_host_that_is_not_found_is_a_temporary_rejection() {
    let url = "https://this-host-does-not-exist.test/keys";
    let lookups = DNS_LOOKUPS.get();
    assert_eq!(check_keyserver_url_static(url), Ok(()), "not looked up");
    assert_eq!(DNS_LOOKUPS.get(), lookups);
    let failed = resolve_and_guard(url).expect_err("a .test host");
    assert_eq!(DNS_LOOKUPS.get(), lookups + 1, "the counter does count");
    assert!(failed.is_temporary());
    assert!(failed.message.contains("resolve"), "{failed}");

    let host = "busy-dns.test";
    let slots = [(); MAX_THREADS_PER_HOST].map(|()| Slot::take(&DNS_INFLIGHT, host));
    assert!(slots.iter().all(Option::is_some));
    let failed = resolve_and_guard(&format!("https://{host}/keys")).expect_err("no slot");
    assert!(failed.is_temporary());
    assert!(failed.message.contains("too many concurrent"), "{failed}");
}

// ── The HTTP client ────────────────────────────────────────────────────

// An EMPTY set of pinned addresses fails: it does not silently fall back to live DNS.
#[test]
fn pinned_resolver_with_no_addresses_fails_the_connection() {
    let request = hardened_agent(Vec::new()).post("http://keyserver.test/keys");
    assert!(request.send("{}").is_err());
}

// KT9 (replaces the 180 s totals test). Per spec, stop-design-v5 §2.7: "There is
// **no total cap.**" Every phase bound is a stall bound owned by the idle connector.
// Guard: do not change without a spec citation proving otherwise.
#[test]
fn agent_timeouts_are_idle_not_totals() {
    let agent = hardened_agent(Vec::new());
    let t = agent.config().timeouts();
    assert_eq!(t.global, None, "no whole-request total");
    assert_eq!(t.per_call, None, "no per-call total");
    assert_eq!(t.send_request, None, "request headers: idle only");
    assert_eq!(t.send_body, None, "request body: idle only");
    assert_eq!(
        t.recv_response, None,
        "first byte: the T17 budget, not a total"
    );
    assert_eq!(t.recv_body, None, "reply body: idle only");
    // T15: "Connect | 10 s with no answer (existing)".
    assert_eq!(t.connect, Some(Duration::from_secs(10)));
    // T16: "**60 s (D3)**. This replaces the 180 s totals".
    assert_eq!(IDLE_TIMEOUT, Duration::from_secs(60));
}

// G12. Per spec, RFC 9110 §15.4 (SS-20): "The 3xx (Redirection) class of status code
// indicates that further action needs to be taken by the user agent". Never followed.
// Guard: do not change without a spec citation proving otherwise.
#[test]
fn the_agent_keeps_zero_redirects_and_no_proxy_after_the_timeout_change() {
    for agent in [
        hardened_agent(Vec::new()),
        hardened_agent_with(Vec::new(), T_IDLE),
    ] {
        assert_eq!(agent.config().max_redirects(), 0);
        assert!(agent.config().proxy().is_none());
    }
}

// G13. Per stop-design-v5 §5.9 G13: "the byte caps are unchanged: keysources
// `MAX_RESPONSE_BYTES`". Guard: do not change without a spec citation proving otherwise.
#[test]
fn the_reply_byte_cap_is_unchanged() {
    assert_eq!(MAX_RESPONSE_BYTES, 1024 * 1024);
}

// The pin is used, or a DNS rebind between the guard and the request could still redirect the
// key material: a `.test` host CANNOT resolve. The request still names the host.
#[test]
fn hardened_agent_connects_to_the_pinned_address_not_dns() {
    let (addr, seen) = key_service(|_| (200, NO_KEYS.into()));
    let sent = hardened_agent(vec![addr])
        .post("http://keyserver.test/keys")
        .send("{}");
    assert_eq!(sent.expect("an answer").status(), 200);
    let head = &lock(&seen)[0].head;
    assert_eq!(header_values(head, "host"), ["keyserver.test"]);
}

// ureq 3 defaults to `Proxy::try_from_env()`; PinnedResolver would send the proxy connection to
// the key service's address, failing every lookup. Checked in a child so no test mutates env.
#[test]
fn the_key_service_agent_never_uses_an_environment_proxy() {
    const CHILD: &str = "FMKV_KS_PROXY_CHILD";
    const NAME: &str = "online::tests::the_key_service_agent_never_uses_an_environment_proxy";
    if std::env::var_os(CHILD).is_some() {
        assert!(hardened_agent(Vec::new()).config().proxy().is_none());
        return;
    }
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    for name in ["ALL_PROXY", "HTTPS_PROXY", "HTTP_PROXY"] {
        child.env(name, "http://proxy.example:3128");
    }
    let child = child.args([NAME, "--exact", "--test-threads=1"]);
    let out = child.env(CHILD, "1").output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && stdout.contains("1 passed"),
        "child run failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

// A lookup makes several requests: the agent and its pooled TLS connection are used again, but
// only while the freshly guarded address SET is the same. A round-robin DNS reorders it.
#[test]
fn the_agent_is_reused_per_address_set_only() {
    let cache = AgentCache::default();
    let agent = |ips: &[&str]| {
        let addrs = ips.iter().map(|ip| (ip.parse::<IpAddr>().unwrap(), 443));
        pinned_agent(&cache, addrs.map(SocketAddr::from).collect())
    };
    let first = agent(&["8.8.8.8", "8.8.4.4"]);
    assert!(Arc::ptr_eq(&first, &agent(&["8.8.8.8", "8.8.4.4"])));
    assert!(Arc::ptr_eq(&first, &agent(&["8.8.4.4", "8.8.8.8"])));
    // As many addresses, and one of them another.
    let other = agent(&["8.8.8.8", "1.1.1.1"]);
    assert!(!Arc::ptr_eq(&first, &other));
    // That one is pinned now, so going back builds a new one.
    assert!(!Arc::ptr_eq(&first, &agent(&["8.8.8.8", "8.8.4.4"])));
}

#[test]
fn only_addresses_that_no_connection_can_reach_are_blocked() {
    // The private ranges are built from their octets.
    let v4 = |octets: [u8; 4]| IpAddr::from(octets).to_string();
    for ip in [
        "0.0.0.0",
        "0.1.2.3",
        "224.0.0.1",
        "239.255.255.255",
        "240.0.0.1",
        "255.255.255.255",
        "::",
        "ff02::1",
        "::ffff:224.0.0.1",
        "::ffff:0.0.0.0",
    ] {
        assert!(is_blocked_ip(ip.parse().unwrap()), "{ip}");
    }
    for ip in [
        "127.0.0.1",
        "169.254.10.10",
        "100.64.0.1",
        "8.8.8.8",
        "223.255.255.255",
        &v4([10, 0, 0, 1]),
        &v4([172, 16, 5, 5]),
        &v4([192, 168, 1, 1]),
        &format!("::ffff:{}", v4([10, 0, 0, 1])),
        "::ffff:127.0.0.1",
        "::1",
        "fd12:3456::1",
        "fe80::1",
        "2606:2800:220:1::1",
    ] {
        assert!(!is_blocked_ip(ip.parse().unwrap()), "{ip}");
    }
}

// ── What an answer means ───────────────────────────────────────────────

fn reply(status: u16, body: &str) -> ureq::http::Response<ureq::Body> {
    ureq::http::Response::builder()
        .status(status)
        .body(ureq::Body::builder().data(body))
        .expect("stub response")
}

fn answer(kind: KeyKind, status: u16, body: &str) -> Result<Vec<UnitKey>, Error> {
    match read_keys(reply(status, body), kind) {
        Ok(Keys::Given(keys)) => Ok(keys),
        Ok(Keys::Missing(names)) => panic!("a 409 was not expected: {names:?}"),
        Err(e) => Err(e),
    }
}

// A 5xx was once read as "no key", which sent users looking for a key that was not missing.
#[test]
fn a_404_is_a_miss_and_every_other_refusal_a_failure_with_its_own_action() {
    for kind in [KeyKind::Unit, KeyKind::Segment] {
        assert_eq!(answer(kind, 404, ""), Ok(Vec::new()));
        for (want, statuses) in [
            (Error::KeyServiceUnauthorized, &[401, 403][..]),
            (Error::KeyServiceRateLimited, &[429]),
            (Error::KeyServiceServerError, &[408, 425, 500, 502, 599]),
            // No key service answers like this, so the URL is wrong. A redirect is not followed.
            (Error::KeyServiceBadReply, &[204, 302, 400, 405, 422]),
        ] {
            for &status in statuses {
                assert_eq!(answer(kind, status, NO_KEYS).unwrap_err(), want, "{status}");
            }
        }
    }
}

const KEY: &str = "00112233445566778899aabbccddeeff";

#[test]
fn unit_keys_keep_the_order_of_the_answer_and_unknown_fields_are_ignored() {
    let body = format!(
        r#"{{"v":2,"keys":[{{"key":"{KEY}","index":9}},{{"key":"{}","x":[1]}}]}}"#,
        "FF".repeat(16)
    );
    let keys = answer(KeyKind::Unit, 200, &body).expect("two keys");
    assert_eq!(keys.iter().map(|k| k.idx).collect::<Vec<_>>(), [0, 1]);
    assert_eq!(keys[0].key[..3], [0x00, 0x11, 0x22]);
    assert_eq!(keys[1].key, [0xff; 16]);
    assert_eq!(answer(KeyKind::Unit, 200, NO_KEYS), Ok(Vec::new()));
}

// A caller takes the set for complete, so one unreadable key spoils the whole answer.
#[test]
fn an_answer_with_anything_unreadable_is_a_fault_and_gives_no_key() {
    let with = |entry: &str| format!(r#"{{"keys":[{{"key":"{KEY}"}},{entry}]}}"#);
    let with_key = |key: &str| with(&format!(r#"{{"key":"{key}"}}"#));
    for body in [
        "",
        "<html>gateway</html>",
        "[]",
        "{}",
        r#"{"keys":null}"#,
        &format!(r#"{{"keys":"{KEY}"}}"#),
        // The answers of the protocol before version 1.
        &format!(r#"{{"UK":["{KEY}"]}}"#),
        &format!(r#"{{"VUK":"{KEY}"}}"#),
        &with("{}"),
        &with("7"),
        &with(&format!(r#""{KEY}""#)),
        &with_key(&format!("0x{KEY}")),
        // The right length, with a prefix, a sign or a space in it.
        &with_key(&format!("0x{}", &KEY[2..])),
        &with_key(&format!("+{}", &KEY[1..])),
        &with_key(&format!(" {}", &KEY[1..])),
        &with_key("0011"),
    ] {
        let got = answer(KeyKind::Unit, 200, body);
        assert_eq!(got, Err(Error::KeyServiceBadReply), "{body}");
    }
}

// The mux trusts the set of segment keys to be whole.
#[test]
fn segment_keys_are_placed_by_their_index_and_must_be_complete() {
    let answer = |indexes: &[&str]| {
        let keys: Vec<String> = (1..)
            .zip(indexes)
            .map(|(n, i)| format!(r#"{{{i}"key":"{}"}}"#, format!("{n:02x}").repeat(16)))
            .collect();
        answer(
            KeyKind::Segment,
            200,
            &format!(r#"{{"keys":[{}]}}"#, keys.join(",")),
        )
    };
    let whole = [r#""index":2,"#, r#""index":1,"#, r#""index":3,"#];
    let keys = answer(&whole).expect("a whole set");
    let got: Vec<_> = keys.iter().map(|k| (k.idx, k.key[0])).collect();
    assert_eq!(got, [(0, 2), (1, 1), (2, 3)]);

    for indexes in [
        &[r#""index":1,"#, r#""index":3,"#][..],
        &[r#""index":2,"#],
        &[r#""index":1,"#, r#""index":1,"#],
        &[r#""index":0,"#, r#""index":1,"#],
        &[r#""index":-1,"#],
        &[r#""index":"1","#],
        &[r#""index":null,"#],
        &[r#""index":4294967297,"#],
        // No index at all.
        &[""],
    ] {
        let got = answer(indexes);
        assert_eq!(got, Err(Error::KeyServiceBadReply), "{indexes:?}");
    }
}

// The body is valid JSON with a key in it, so only its length can be why it is refused.
#[test]
fn an_answer_over_the_size_cap_is_refused_and_one_at_the_cap_is_read() {
    let keys = format!(r#"{{"keys":[{{"key":"{KEY}"}}]}}"#);
    let padded = |len: usize| format!("{keys}{}", " ".repeat(len - keys.len()));
    let at_cap = answer(KeyKind::Unit, 200, &padded(MAX_RESPONSE_BYTES));
    assert_eq!(at_cap.map(|k| k.len()), Ok(1));
    let over = answer(KeyKind::Unit, 200, &padded(MAX_RESPONSE_BYTES + 1));
    assert_eq!(over, Err(Error::KeyServiceBadReply));
}

// ── The disc and the service of these tests ────────────────────────────

/// The disc hash as a scan gives it.
const DISC_HASH: &str = "0xABABABABABABABABABABABABABABABABABABABAB";

/// A disc whose MKB size and number of samples a test sets.
struct GuardCtx {
    hash: &'static str,
    key_file: &'static [u8],
    mkb: Vec<u8>,
    samples: usize,
    bdplus: fn() -> Result<Vec<DiscFile>, Error>,
    halt: Option<Halt>,
    progress: Option<Arc<Beats>>,
}
impl Default for GuardCtx {
    fn default() -> Self {
        Self {
            hash: DISC_HASH,
            key_file: b"key file",
            mkb: Vec::new(),
            samples: MIN_SAMPLE_UNITS,
            bdplus: || Ok(Vec::new()),
            halt: None,
            progress: None,
        }
    }
}
impl ResolveCtx for GuardCtx {
    fn disc_hash(&self) -> &str {
        self.hash
    }
    fn vid(&self) -> Option<aacs::types::Vid> {
        None
    }
    fn mkb(&self) -> &[u8] {
        &self.mkb
    }
    fn enc_title_keys(&self) -> &[[u8; 16]] {
        &[]
    }
    fn samples(&self, _n: usize) -> Vec<Vec<u8>> {
        vec![vec![0u8; 16]; self.samples]
    }
    fn unit_key_ro(&self) -> &[u8] {
        self.key_file
    }
    fn bdplus_files(&self) -> Result<Vec<DiscFile>, Error> {
        (self.bdplus)()
    }
    fn halt(&self) -> Option<&Halt> {
        self.halt.as_ref()
    }
    fn progress(&self) -> Option<Arc<dyn Progress>> {
        Some(self.progress.clone()?)
    }
}

fn ctx_with_mkb(len: usize) -> GuardCtx {
    GuardCtx {
        mkb: vec![0x5a; len],
        ..Default::default()
    }
}

/// A disc of which nothing but the samples may be read, and not even those with a Stop pending.
struct Unread(Option<Halt>);

impl ResolveCtx for Unread {
    fn disc_hash(&self) -> &str {
        DISC_HASH
    }
    fn vid(&self) -> Option<aacs::types::Vid> {
        panic!("the Volume ID was read")
    }
    fn mkb(&self) -> &[u8] {
        panic!("the MKB was read")
    }
    fn enc_title_keys(&self) -> &[[u8; 16]] {
        panic!("the title keys were read")
    }
    fn samples(&self, n: usize) -> Vec<Vec<u8>> {
        assert!(self.0.is_none(), "the samples were read");
        vec![vec![0xc0; 6144]; n + 6]
    }
    fn unit_key_ro(&self) -> &[u8] {
        panic!("the key file was read")
    }
    fn bdplus_files(&self) -> Result<Vec<DiscFile>, Error> {
        panic!("the BD+ files were read")
    }
    fn halt(&self) -> Option<&Halt> {
        self.0.as_ref()
    }
}

/// Scaled T16 idle bound for the loopback tests (60 s in production).
const T_IDLE: Duration = Duration::from_secs(1);
/// Idle bound for a Stop test against a silent stub: well past the Stop, so only the Stop
/// can end the query, and short enough for the abandoned worker to drain within the test.
const T_STOP_IDLE: Duration = Duration::from_secs(2);
/// How long a stub holds a stalled connection; far past every bound under test.
const STUB_HOLD: Duration = Duration::from_secs(20);
/// An address that refuses every connection.
const REFUSED: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);

fn source_via(
    host: &str,
    idle: Duration,
    resolve: impl Fn() -> Result<Vec<SocketAddr>, KeyserverUrlRejection> + Send + Sync + 'static,
) -> OnlineSource {
    let mut src = OnlineSource::new(format!("https://{host}/my-keys/decode"), "s3cr3t");
    src.service.test_net = Some(TestNet {
        resolve: Arc::new(resolve),
        base_url: format!("http://{host}/my-keys"),
        idle,
    });
    src
}

/// A source for the service at `addr`, which goes by the name `host`.
fn source_at(host: &str, addr: SocketAddr) -> OnlineSource {
    source_via(host, T_IDLE, move || Ok(vec![addr]))
}

fn not_found() -> KeyserverUrlRejection {
    KeyserverUrlRejection::temporary("no such host")
}

fn keys_of(
    src: &OnlineSource,
    kind: KeyKind,
    disc: &dyn ResolveCtx,
) -> Result<Vec<UnitKey>, Error> {
    match kind {
        KeyKind::Unit => src.get_unit_keys(disc),
        KeyKind::Segment => src.get_fmts_indexes(disc),
    }
}

/// How many Unit Keys `src` has for `disc`.
fn ask(src: &OnlineSource, disc: &dyn ResolveCtx) -> Result<usize, Error> {
    let keys = src.get_unit_keys(disc);
    keys.map(|k| k.len())
}

fn workers_of(host: &str) -> usize {
    lock(&QUERY_INFLIGHT).get(host).copied().unwrap_or(0)
}

/// Polls `cond` every 10 ms until it holds or `within` passes.
fn eventually(within: Duration, cond: impl Fn() -> bool) -> bool {
    let t0 = Instant::now();
    while t0.elapsed() < within {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    cond()
}

/// Holds `after` a time.
fn passed(after: Duration) -> impl Fn() -> bool {
    let t0 = Instant::now();
    move || t0.elapsed() >= after
}

/// Asks for the keys of `disc`, whose own Stop comes once `when` holds. Per spec,
/// stop-design-v5 §2.7: "On Stop, the call returns `Halted` and records nothing", at once.
fn ask_and_stop(src: &OnlineSource, mut disc: GuardCtx, when: impl Fn() -> bool + Send) {
    let halt = Halt::default();
    disc.halt = Some(halt.clone());
    let (out, took) = std::thread::scope(|scope| {
        let canceller = scope.spawn(move || {
            let held = eventually(Duration::from_secs(5), when);
            halt.store(true, Ordering::Release);
            (held, Instant::now())
        });
        let out = ask(src, &disc);
        let returned = Instant::now();
        let (held, cancelled) = canceller.join().expect("canceller");
        assert!(held, "the query never got as far as the Stop");
        (out, returned.saturating_duration_since(cancelled))
    });
    assert_eq!(out, Err(Error::Halted));
    assert!(took <= Duration::from_secs(1), "Halted took {took:?}");
    assert_eq!(take_last_decode_reachability(), None);
}

/// A server on loopback: each connection gets a thread with `answer`.
fn serve(answer: impl Fn(TcpStream) + Send + Sync + 'static) -> SocketAddr {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind");
    let addr = listener.local_addr().expect("address");
    let answer = Arc::new(answer);
    std::thread::spawn(move || {
        for sock in listener.incoming().flatten() {
            let answer = answer.clone();
            std::thread::spawn(move || answer(sock));
        }
    });
    addr
}

// Reads one request head and returns it as sent; empty when none came.
fn read_head(sock: &mut TcpStream) -> String {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        match sock.read(&mut byte) {
            Ok(0) | Err(_) => return String::new(),
            Ok(_) => head.push(byte[0]),
        }
    }
    String::from_utf8_lossy(&head).into_owned()
}

// Every value a request head gives the header `name`.
fn header_values<'a>(head: &'a str, name: &str) -> Vec<&'a str> {
    head.lines()
        .filter_map(|l| l.split_once(':'))
        .filter(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.trim())
        .collect()
}

fn read_body(sock: &mut TcpStream, head: &str) -> Vec<u8> {
    let length = header_values(head, "content-length");
    let length = length.first().map_or(0, |v| v.parse().expect("a length"));
    let mut body = vec![0u8; length];
    let _ = sock.read_exact(&mut body);
    body
}

// The head of an answer with a body of `length` bytes. A redirect leads to this same server.
fn reply_head(status: u16, length: usize) -> String {
    let location = match status {
        300..400 => "Location: /elsewhere\r\n",
        _ => "",
    };
    format!(
        "HTTP/1.1 {status} X\r\n{location}Content-Length: {length}\r\nConnection: close\r\n\r\n"
    )
}

fn write_reply(sock: &mut TcpStream, status: u16, body: &str) {
    let _ = sock.write_all((reply_head(status, body.len()) + body).as_bytes());
}

/// One request as [`key_service`] received it.
#[derive(Clone)]
struct Request {
    head: String,
    body: Vec<u8>,
}

impl Request {
    /// The method and the path, as `PUT /v1/disc/<id>/mkb`.
    fn asked(&self) -> String {
        let line = self.head.split(" HTTP/").next().unwrap_or_default();
        line.replace("/my-keys", "").replace(ID, "<id>")
    }
    fn method(&self) -> &str {
        self.head.split(' ').next().unwrap_or_default()
    }
}

type Seen = Arc<Mutex<Vec<Request>>>;

/// A key service on loopback. It keeps each request and gives it the status and body that
/// `answer` says; status 0 never answers.
fn key_service(
    answer: impl Fn(&Request) -> (u16, String) + Send + Sync + 'static,
) -> (SocketAddr, Seen) {
    let seen = Seen::default();
    let requests = seen.clone();
    let addr = serve(move |mut sock| {
        let head = read_head(&mut sock);
        let body = read_body(&mut sock, &head);
        let request = Request { head, body };
        lock(&requests).push(request.clone());
        match answer(&request) {
            (0, _) => std::thread::sleep(STUB_HOLD),
            (status, body) => write_reply(&mut sock, status, &body),
        }
    });
    (addr, seen)
}

/// What [`key_service`] was asked, in order.
fn asked(seen: &Seen) -> Vec<String> {
    lock(seen).iter().map(Request::asked).collect()
}

fn count(seen: &Seen) -> usize {
    lock(seen).len()
}

/// The id of every disc in these tests.
const ID: &str = "EXAMPLE0id0EXAMPLE0id0EXAMPLE0id";

/// An answer of a service that has no key, as a 200.
const NO_KEYS: &str = r#"{"keys":[]}"#;

/// An answer to `POST /v1/disc`.
fn opened(need: &[&str], later: &[&str]) -> String {
    serde_json::json!({ "id": ID, "need": need, "later": later }).to_string()
}

/// What the loopback stub does with the request it is about.
#[derive(Clone, Copy)]
enum Stub {
    /// Answer with this status and [`NO_KEYS`].
    Answer(u16),
    /// Read the whole request, then never answer.
    NeverAnswer,
    /// The same, for the upload of the MKB.
    NeverStored,
    /// Read the head of the MKB's upload only, then stop reading.
    StallUpload,
    /// Answer 200 with a 100-byte body, send 5 bytes of it, then stall.
    StallBody,
    /// Answer 200, then [`NO_KEYS`], then `n` spaces, one per `gap`.
    TrickleBody { n: usize, gap: Duration },
    /// Read the MKB `chunk` bytes per `gap`, then answer 204.
    SlowReader { chunk: usize, gap: Duration },
}

/// A key service on loopback that needs everything for a disc and takes it. `kind` is how it
/// answers the request for the keys or, for the three that are about an upload, the one that
/// brings the MKB.
fn stub_server(kind: Stub) -> SocketAddr {
    use Stub::*;
    let about = match kind {
        StallUpload | NeverStored | SlowReader { .. } => "/mkb",
        _ => "/keys",
    };
    serve(move |mut sock| {
        let head = read_head(&mut sock);
        let path = head.split(' ').nth(1).unwrap_or_default();
        if !path.ends_with(about) {
            read_body(&mut sock, &head);
            let need = opened(&["samples", "key_file", "mkb", "volume_id"], &[]);
            return match head.split(' ').next() {
                Some("POST") => write_reply(&mut sock, 200, &need),
                Some("PUT") => write_reply(&mut sock, 204, ""),
                _ => write_reply(&mut sock, 200, NO_KEYS),
            };
        }
        match kind {
            Answer(status) => write_reply(&mut sock, status, NO_KEYS),
            NeverAnswer | NeverStored => {
                read_body(&mut sock, &head);
                std::thread::sleep(STUB_HOLD);
            }
            StallUpload => std::thread::sleep(STUB_HOLD),
            StallBody => {
                let _ = sock.write_all((reply_head(200, 100) + "{\"key").as_bytes());
                std::thread::sleep(STUB_HOLD);
            }
            TrickleBody { n, gap } => {
                let head = reply_head(200, NO_KEYS.len() + n);
                let _ = sock.write_all((head + NO_KEYS).as_bytes());
                for _ in 0..n {
                    std::thread::sleep(gap);
                    let _ = sock.write_all(b" ");
                }
            }
            SlowReader { chunk, gap } => {
                let length = header_values(&head, "content-length")[0].parse();
                let mut left: usize = length.expect("a length");
                let mut buf = vec![0u8; chunk];
                while left > 0 {
                    match sock.read(&mut buf[..left.min(chunk)]) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => left -= n,
                    }
                    std::thread::sleep(gap);
                }
                write_reply(&mut sock, 204, "");
            }
        }
    })
}

/// Reads one whole request, sends `reply` as it is and closes the connection.
fn raw_reply_stub(reply: Vec<u8>) -> SocketAddr {
    serve(move |mut sock| {
        let head = read_head(&mut sock);
        read_body(&mut sock, &head);
        let _ = sock.write_all(&reply);
    })
}

// ── Before anything is sent ────────────────────────────────────────────

#[test]
fn what_an_online_source_says_of_itself() {
    let src = OnlineSource::new("https://keyserver.test/keys", "s3cr3t");
    assert_eq!(src.label(), "online");
    // KU J23: the VID is part of the request, so a Missing piece might open with the disc's
    // VID in hand (E7034).
    assert!(src.uses_vid());
}

// The service was never asked, so this is a failure and never the `Ok(empty)` of a disc without
// a key. What the config is at fault for is no outage either: `resolve` must not retry it.
#[test]
fn a_service_that_cannot_be_asked_is_a_failure_with_its_own_code() {
    let url = || Error::KeyServiceUrlInvalid;
    let token = || Error::KeyServiceTokenInvalid;
    for (base_url, secret, want) in [
        ("http://keyserver.test/keys", "s3cr3t", url()),
        // The mock key service has no certificate, so a build for tests may reach it over http.
        #[cfg(not(feature = "http-on-loopback"))]
        ("http://127.0.0.1:8787", "", url()),
        ("https://example.com:notaport/keys", "s3cr3t", url()),
        ("https://0.0.0.0/keys", "s3cr3t", url()),
        ("https://keyserver.test/a b", "s3cr3t", url()),
        ("https://keyserver.test/k", "to ken", token()),
        ("https://keyserver.test/k", "tok\u{2026}", token()),
        (
            "https://this-host-does-not-exist.test/keys",
            "s3cr3t",
            Error::KeyServiceHostNotFound,
        ),
    ] {
        let src = OnlineSource::new(base_url, secret);
        let outage = want == Error::KeyServiceHostNotFound;
        let verdict = outage.then_some(DecodeReachability::Transport);
        assert_eq!(ask(&src, &ctx_with_mkb(0)).unwrap_err(), want, "{base_url}");
        assert_eq!(src.last_failure_was_transport(), outage, "{base_url}");
        assert_eq!(take_last_decode_reachability(), verdict, "{base_url}");
        assert_eq!(src.check_service().unwrap_err(), want);
        assert_eq!(take_last_decode_reachability(), verdict, "{base_url}");
    }
}

// Too few samples, or no disc hash: nothing is sent, and that is no failure of the service. Nor
// is it without a service at all. The verdict of an earlier lookup does not stay.
#[test]
fn a_lookup_without_what_it_needs_is_skipped() {
    let asked = || source_via("nothing-to-ask.test", T_IDLE, || panic!("asked"));
    let few = GuardCtx {
        samples: MIN_SAMPLE_UNITS - 1,
        ..Default::default()
    };
    let no_hash = GuardCtx {
        hash: "",
        ..Default::default()
    };
    for (src, disc) in [
        (asked(), few),
        (asked(), no_hash),
        (OnlineSource::new("", ""), GuardCtx::default()),
    ] {
        set_last_decode_reachability(Some(DecodeReachability::Transport));
        assert_eq!(ask(&src, &disc), Ok(0));
        assert_eq!(take_last_decode_reachability(), None);
    }
}

// Callers test their verdict mapping with the hook instead of a real DNS lookup.
#[test]
fn the_decode_reachability_hook_plants_what_take_reads_once() {
    let planted = Some(DecodeReachability::Status(404));
    set_last_decode_reachability(planted);
    assert_eq!(take_last_decode_reachability(), planted);
    assert_eq!(take_last_decode_reachability(), None);
}

#[test]
fn a_disc_hash_goes_out_as_40_hex_digits_or_not_at_all() {
    assert_eq!(protocol_hash(DISC_HASH), Some("ab".repeat(20)));
    for bad in ["", "0x", "0x422EB", &"g".repeat(40), &"0".repeat(41)] {
        assert_eq!(protocol_hash(bad), None, "{bad}");
    }
}

// ── How a lookup ends, and what it records ─────────────────────────────

// KT8, §2.7: recorded "on the caller's thread, and only when the worker's result arrives". Only a
// failure without any answer is transport-class, which `resolve` asks again (J13, J15).
#[test]
fn a_lookup_records_whether_the_service_answered() {
    use DecodeReachability::{Status, Transport};
    use KeyKind::{Segment, Unit};
    let mut long_head = b"HTTP/1.1 200 X\r\nX-Long: ".to_vec();
    long_head.resize(200_000, b'x');
    let (refuses_token, seen) = key_service(|_| (404, String::new()));
    let timeout = || Err(Error::KeyServiceTimeout);

    let target = Arc::new(Mutex::new(None));
    let now = target.clone();
    let src = source_via("verdict.test", T_IDLE, move || {
        let addr: Option<SocketAddr> = *lock(&now);
        Ok(vec![addr.ok_or_else(not_found)?])
    });
    assert!(!src.last_failure_was_transport(), "before any lookup");
    for (case, kind, addr, want, verdict) in [
        (
            "the host is not found",
            Unit,
            None,
            Err(Error::KeyServiceHostNotFound),
            Some(Transport),
        ),
        // The same status twice, and two different things to do for the user.
        (
            "a 404 to the first request",
            Unit,
            Some(refuses_token),
            Err(Error::KeyServiceUnauthorized),
            Some(Status(404)),
        ),
        (
            "the connection is refused",
            Unit,
            Some(REFUSED),
            Err(Error::KeyServiceUnavailable),
            Some(Transport),
        ),
        (
            "a 404 to the request for the keys",
            Unit,
            Some(stub_server(Stub::Answer(404))),
            Ok(0),
            Some(Status(200)),
        ),
        // KT5 (T16 b): "no bytes moved" for the idle bound, also in the middle of an answer.
        (
            "the answer stalls",
            Unit,
            Some(stub_server(Stub::StallBody)),
            timeout(),
            Some(Transport),
        ),
        // RFC 9110 §15.6 (SS-20): "the server is aware that it has erred".
        (
            "a fault of the service",
            Unit,
            Some(stub_server(Stub::Answer(503))),
            Err(Error::KeyServiceServerError),
            Some(Status(503)),
        ),
        (
            "no answer",
            Segment,
            Some(stub_server(Stub::NeverAnswer)),
            timeout(),
            Some(Transport),
        ),
        // An answer the client cannot read is still an answer.
        (
            "a head that is too long",
            Unit,
            Some(raw_reply_stub(long_head)),
            Err(Error::KeyServiceBadReply),
            None,
        ),
        (
            "no key",
            Segment,
            Some(stub_server(Stub::Answer(200))),
            Ok(0),
            Some(Status(200)),
        ),
    ] {
        *lock(&target) = addr;
        let t0 = Instant::now();
        let got = keys_of(&src, kind, &ctx_with_mkb(0));
        let took = t0.elapsed();
        assert_eq!(got.map(|k| k.len()), want, "{case}");
        assert!(took <= T_IDLE + Duration::from_secs(1), "{case}: {took:?}");
        let transport = verdict == Some(Transport);
        assert_eq!(src.last_failure_was_transport(), transport, "{case}");
        // The source only looks at it: its caller reads it after the lookup.
        assert_eq!(take_last_decode_reachability(), verdict, "{case}");
    }
    assert_eq!(asked(&seen), ["POST /v1/disc"], "nothing more is sent");
}

// ── ST-K1a: stall-only key-service timeouts, mid-flight Stop (stop-design-v5 §2.7, §5.3)

// KT1. A hung host lookup does not hold the caller. Stopped, it sends nothing: a reopen's query
// is the only one the service ever sees (keys-upfront-design §2.1 invariant 4).
#[test]
fn a_stop_during_the_lookup_never_reaches_the_service() {
    let host = "kt1.test";
    let (addr, seen) = key_service(|_| (200, NO_KEYS.into()));
    let src = source_via(host, T_IDLE, move || {
        std::thread::sleep(Duration::from_secs(2));
        Ok(vec![addr])
    });
    ask_and_stop(&src, ctx_with_mkb(0), passed(Duration::from_millis(100)));
    assert!(
        eventually(Duration::from_secs(8), || workers_of(host) == 0),
        "the abandoned worker frees its slot when its lookup returns"
    );
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(count(&seen), 0, "a stopped query must send nothing");
}

// KT3. Per spec, stop-design-v5 §2.7 (D4): "When the cap is full, the caller waits
// halt-aware for a slot." The cap is "4 per host".
#[test]
fn slot_cap_waits_halt_aware() {
    let host = "kt3.test";
    let entered = Arc::new(AtomicUsize::new(0));
    let (release, gate) = mpsc::channel::<()>();
    let gate = Mutex::new(gate);
    let count = entered.clone();
    let src = source_via(host, T_IDLE, move || {
        count.fetch_add(1, Ordering::SeqCst);
        let _ = lock(&gate).recv_timeout(Duration::from_secs(10));
        Err(not_found())
    });
    let entered = || entered.load(Ordering::SeqCst);
    std::thread::scope(|scope| {
        let query = || scope.spawn(|| ask(&src, &ctx_with_mkb(0)));
        let mut queries: Vec<_> = (0..4).map(|_| query()).collect();
        assert!(eventually(Duration::from_secs(2), || entered() == 4));
        queries.push(query());
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(entered(), 4, "the 5th query must wait for a slot");
        assert_eq!(workers_of(host), MAX_THREADS_PER_HOST);

        // A cancel while waiting for a slot returns Halted and starts nothing.
        ask_and_stop(&src, ctx_with_mkb(0), passed(Duration::from_millis(100)));

        // One slot frees, so exactly the waiting 5th proceeds.
        release.send(()).unwrap();
        assert!(eventually(Duration::from_secs(2), || entered() == 5));
        for _ in 0..4 {
            release.send(()).unwrap();
        }
        for query in queries {
            let got = query.join().expect("query");
            assert_eq!(got, Err(Error::KeyServiceHostNotFound));
        }
    });
    assert_eq!(entered(), 5, "the cancelled 6th never started");
}

// A thread that never starts drops its work, which must free the slot too.
#[test]
fn a_slot_is_free_again_when_its_holder_is_gone() {
    let host = "slot-release.test";
    let first = Slot::take(&QUERY_INFLIGHT, host).expect("a free slot");
    let second = Slot::take(&QUERY_INFLIGHT, host);
    assert_eq!(workers_of(host), 2);
    drop(second);
    assert_eq!(workers_of(host), 1);
    let never_run = move || {
        let _slot = first;
    };
    drop(never_run);
    assert!(!lock(&QUERY_INFLIGHT).contains_key(host));
}

// KT4 (T16 a). Per spec, stop-design-v5 §2.7: "Receive headers and body | **60 s with
// no bytes read** | every read that returns bytes". A slow reply that keeps moving lives, and
// T29: it bumps `ctx.progress()` WHILE the call is still running.
#[test]
fn a_slow_answer_that_moves_is_not_timed_out_and_is_progress() {
    let n = 8;
    let gap = T_IDLE / 2;
    assert!(gap * n as u32 > 3 * T_IDLE, "total must exceed 3 × idle");
    let src = source_at("kt4.test", stub_server(Stub::TrickleBody { n, gap }));
    let progress = Arc::new(Beats::default());
    let disc = GuardCtx {
        progress: Some(progress.clone()),
        ..Default::default()
    };
    std::thread::scope(|scope| {
        let query = scope.spawn(|| ask(&src, &disc));
        // The head has arrived by now, so what was counted includes the upload and the answer:
        // any further bump comes from reading the body.
        std::thread::sleep(gap + gap / 2);
        let mid_flight = progress.get();
        assert!(mid_flight > 0);
        assert_eq!(query.join().expect("query"), Ok(0));
        assert!(progress.get() > mid_flight);
    });
}

// KT6 (T16 a, send side). Per spec, stop-design-v5 §2.7: "Send request and body |
// **60 s with no bytes written** | every write that moves bytes".
#[test]
fn slow_upload_not_timed_out() {
    let (chunk, gap) = (1024 * 1024, T_IDLE / 2);
    let src = source_at("kt6.test", stub_server(Stub::SlowReader { chunk, gap }));
    let t0 = Instant::now();
    assert_eq!(ask(&src, &ctx_with_mkb(8 * chunk)), Ok(0));
    assert!(t0.elapsed() > 3 * T_IDLE, "too fast to prove anything");
}

// KT7a. Per spec, stop-design-v5 T17: "**60 s + body / 256 KiB/s (D3)**" — the one
// phase with no byte signal while the server processes the upload.
#[test]
fn await_first_byte_budget_scales_with_body() {
    let idle = Duration::from_secs(60);
    assert_eq!(FIRST_BYTE_RATE, 256 * 1024);
    for (bytes, budget) in [
        (0, 60_000),
        (128 * 1024, 60_500),
        (256 * 1024, 61_000),
        // The largest forwardable MKB (64 MiB) buys 256 s of server processing.
        (64 * 1024 * 1024, 316_000),
    ] {
        let want = Duration::from_millis(budget);
        assert_eq!(first_byte_budget(idle, bytes), want, "{bytes}");
    }
    // The largest request saturates instead of overflowing, and never undercuts idle.
    assert!(first_byte_budget(idle, u64::MAX) > Duration::from_secs(316));
}

// KT7b. Per spec, stop-design-v5 T17: a server that never answers after the body fails
// at "60 s + body / 256 KiB/s" as `Transport` — not at the bare idle bound.
#[test]
fn await_first_byte_budget_expires_without_first_byte() {
    let mkb = 128 * 1024;
    // A lower bound on the bytes written: the MKB without the headers.
    let floor = first_byte_budget(T_IDLE, mkb as u64);
    assert!(floor >= T_IDLE + Duration::from_millis(400));
    let src = source_at("kt7.test", stub_server(Stub::NeverStored));
    let t0 = Instant::now();
    let got = ask(&src, &ctx_with_mkb(mkb));
    let took = t0.elapsed();
    assert_eq!(got, Err(Error::KeyServiceTimeout));
    assert!(took >= floor, "{took:?} is before {floor:?}");
    assert!(took <= floor + Duration::from_secs(1), "late: {took:?}");
    let verdict = take_last_decode_reachability();
    assert_eq!(verdict, Some(DecodeReachability::Transport));
}

// KT10, and KT2: "The worker is abandoned. It ends on its own at the next T15–T17 bound, and its
// slot is freed then." Per spec, stop-design-v5 §2.7: "a Stop … lands within one slice even
// while DNS, connect, upload or download is in progress."
#[test]
fn stop_mid_flight_returns_within_a_slice() {
    for (host, stub, mkb) in [
        ("kt10a.test", Stub::NeverAnswer, 0),
        ("kt10b.test", Stub::StallUpload, 8 * 1024 * 1024),
        ("kt10c.test", Stub::StallBody, 0),
    ] {
        let addr = stub_server(stub);
        let src = source_via(host, T_STOP_IDLE, move || Ok(vec![addr]));
        ask_and_stop(&src, ctx_with_mkb(mkb), passed(Duration::from_millis(300)));
        let bound = first_byte_budget(T_STOP_IDLE, mkb as u64 + 4096) + Duration::from_secs(2);
        assert!(eventually(bound, || workers_of(host) == 0), "{host}");
        // KT8: the late result of the worker reaches no caller.
        assert_eq!(take_last_decode_reachability(), None, "{host}");
    }
}

// A Stop that is already pending costs nothing: nothing of the disc is read.
#[test]
fn a_pending_stop_returns_before_anything_is_read() {
    let src = source_via("kt1c.test", T_IDLE, || panic!("asked"));
    let halt = Halt::default();
    halt.store(true, Ordering::Release);
    assert_eq!(ask(&src, &Unread(Some(halt))), Err(Error::Halted));
    assert_eq!(take_last_decode_reachability(), None);
}

// §2.1 bullet 3: "The K1 worker holds `busy()` while a key-service call is in
// flight", also while nothing moves, and no longer.
#[test]
fn busy_is_held_during_the_call() {
    let src = source_at("stk1b3.test", stub_server(Stub::NeverAnswer));
    let progress = Arc::new(Beats::default());
    let disc = GuardCtx {
        progress: Some(progress.clone()),
        ..Default::default()
    };
    assert!(!progress.is_busy());
    std::thread::scope(|scope| {
        scope.spawn(|| ask(&src, &disc));
        assert!(eventually(T_IDLE, || progress.get() > 0));
        std::thread::sleep(T_IDLE / 10);
        let uploaded = progress.get();
        std::thread::sleep(T_IDLE / 2);
        assert_eq!(progress.get(), uploaded, "nothing moves");
        assert!(progress.is_busy());
    });
    assert!(!progress.is_busy());
}

// ── Mutation-hardening ─────────────────────────────────────────────────

#[derive(Debug)]
struct FakeInner {
    buffers: ureq::unversioned::transport::LazyBuffers,
    works: bool,
}
impl Transport for FakeInner {
    fn buffers(&mut self) -> &mut dyn Buffers {
        &mut self.buffers
    }
    fn transmit_output(&mut self, _amount: usize, _t: NextTimeout) -> Result<(), ureq::Error> {
        match self.works {
            true => Ok(()),
            false => Err(ureq::Error::Io(std::io::ErrorKind::BrokenPipe.into())),
        }
    }
    fn await_input(&mut self, _t: NextTimeout) -> Result<bool, ureq::Error> {
        Ok(true)
    }
    fn is_open(&mut self) -> bool {
        self.works
    }
    fn is_tls(&self) -> bool {
        self.works
    }
}

#[test]
fn the_idle_transport_passes_on_and_bumps_progress_only_for_bytes_that_moved() {
    let progress = Arc::new(Beats::default());
    ACTIVE_QUERY_PROGRESS.set(Some(progress.clone()));
    for works in [false, true] {
        let mut idle = IdleTransport {
            inner: FakeInner {
                buffers: ureq::unversioned::transport::LazyBuffers::new(16, 16),
                works,
            },
            idle: T_IDLE,
            request_bytes: 0,
            awaiting_reply: false,
        };
        assert_eq!((idle.is_open(), idle.is_tls()), (works, works));
        for amount in [0, 5] {
            let before = progress.get();
            let sent = idle.transmit_output(amount, NextTimeout::default());
            assert_eq!(sent.is_ok(), works);
            assert_eq!(progress.get() > before, works && amount > 0, "{amount}");
        }
    }
    ACTIVE_QUERY_PROGRESS.set(None);
}

#[test]
fn within_takes_the_tighter_of_timeout_and_bound() {
    for (after, want) in [
        (UreqDuration::from_secs(1), 1),
        (UreqDuration::from_secs(9), 5),
        (UreqDuration::NotHappening, 5),
    ] {
        let timeout = NextTimeout {
            after,
            ..NextTimeout::default()
        };
        let got = within(timeout, Duration::from_secs(5)).after;
        assert_eq!(got, UreqDuration::from_secs(want), "{after:?}");
    }
}

// ── The connection test, and one code per failure ──────────────────────

// Each way a request can end without an HTTP status has its own code.
#[test]
fn a_failed_request_is_told_apart_by_what_failed() {
    use std::io::{Error as Io, ErrorKind as K};
    use ureq::Error::{BadUri, Decompress, HostNotFound, Tls};
    let nothing = Wire::default();
    let connected = Wire {
        connected: true,
        ..nothing
    };
    let sent = Wire {
        sent: 99,
        ..connected
    };
    let answered = Wire {
        answered: true,
        ..sent
    };
    let io = |kind| ureq::Error::Io(Io::from(kind));
    let gzip = |kind| Decompress("gzip", Io::from(kind));
    use Error::{
        KeyServiceBadReply as Bad, KeyServiceTimeout as Late, KeyServiceTls as NoTls,
        KeyServiceUnavailable as Down,
    };
    for (e, wire, want) in [
        (io(K::ConnectionRefused), nothing, Down),
        (io(K::ConnectionReset), connected, Down),
        (io(K::InvalidData), nothing, NoTls),
        (Tls("x"), nothing, NoTls),
        // A TLS fault after the request went out: something was sent, so never E7038.
        (io(K::InvalidData), answered, Bad),
        (io(K::InvalidData), sent, Down),
        // A compressed reply: damaged, or cut off or stalled on the way.
        (gzip(K::InvalidInput), answered, Bad),
        (gzip(K::ConnectionReset), answered, Down),
        (gzip(K::TimedOut), answered, Late),
        (HostNotFound, nothing, Error::KeyServiceHostNotFound),
        (io(K::TimedOut), connected, Late),
        (io(K::TimedOut), nothing, Down),
        (BadUri("x".into()), nothing, Error::KeyServiceUrlInvalid),
    ] {
        assert_eq!(classify_send_error(&e, wire), want, "{e:?}");
    }
}

// The log names the kind of failure, never a text that could hold the host or the token. Of a
// request that was not built it names the part: a line break in the token looked like an outage.
#[test]
fn the_logged_cause_names_what_failed_and_holds_no_host_or_text() {
    let agent = hardened_agent(Vec::new());
    let bad_token = agent
        .post("https://key.example/")
        .header("Authorization", "Bearer s3cr3t\n")
        .send_empty();
    let bad_url = agent.post("https://key.example/a b").send_empty();
    let refused = std::io::Error::other("key.example refused s3cr3t");
    for (e, label) in [
        (ureq::Error::Io(refused), "Io(Other)"),
        (ureq::Error::BadUri("https://key.example".into()), "BadUri("),
        (bad_token.unwrap_err(), "Http(invalid token header)"),
        (bad_url.unwrap_err(), "Http(invalid URL)"),
    ] {
        assert_eq!(failure_label(&e), label);
    }
}

#[test]
fn a_failure_names_how_far_the_request_got() {
    for (connected, sent, answered, stage) in [
        (false, 0, false, "connecting"),
        (true, 4, false, "uploading the request"),
        (true, 99, false, "waiting for the answer"),
        (true, 99, true, "reading the answer"),
    ] {
        let wire = Wire {
            body_bytes: 10,
            connected,
            sent,
            answered,
            ..Wire::default()
        };
        assert_eq!(wire.stage(), stage);
    }
}

#[test]
fn the_connection_test_reports_what_the_service_said() {
    for (status, want) in [
        (204, Ok(KeyserverAnswer::TokenAccepted)),
        (404, Ok(KeyserverAnswer::TokenNotConfirmed(404))),
        // A web site of some other kind.
        (200, Err(Error::KeyServiceBadReply)),
        (302, Err(Error::KeyServiceBadReply)),
        (401, Err(Error::KeyServiceUnauthorized)),
        (429, Err(Error::KeyServiceRateLimited)),
        (503, Err(Error::KeyServiceServerError)),
    ] {
        let got = interpret_status(Ok(reply(status, "")));
        assert_eq!(got, want, "HTTP {status}");
    }
    let refused = source_at("check2.test", REFUSED).check_service();
    assert_eq!(refused, Err(Error::KeyServiceUnavailable));
    let verdict = take_last_decode_reachability();
    assert_eq!(verdict, Some(DecodeReachability::Transport));
}

#[test]
fn the_logged_address_kinds_tell_a_local_filter_from_the_internet() {
    // The private IPv4 ranges and the addresses just outside them, built from their octets.
    let v4 = |octets: [u8; 4]| IpAddr::from(octets).to_string();
    for (ips, kinds) in [
        (&["127.0.0.1", "::1"][..], "this machine"),
        (&["::ffff:127.0.0.1"], "this machine"),
        (&["0.0.0.0"], "unspecified"),
        (&["169.254.1.2", "fe80::1", "fd00::1"], "local network"),
        (&[&v4([10, 0, 0, 5])], "local network"),
        (&[&v4([172, 16, 0, 1])], "local network"),
        (&[&v4([172, 31, 255, 1])], "local network"),
        (&[&v4([172, 32, 0, 1])], "internet"),
        (&[&v4([192, 168, 0, 1])], "local network"),
        (&[&v4([192, 167, 0, 1])], "internet"),
        (&["100.64.0.1"], "carrier NAT or VPN"),
        (&["100.128.0.1", "2606:4700::1"], "internet"),
        (&["1.1.1.1", "fd00::1"], "internet, local network"),
        (&[], ""),
    ] {
        let addrs = ips.iter().map(|ip| (ip.parse::<IpAddr>().unwrap(), 443));
        let addrs: Vec<SocketAddr> = addrs.map(SocketAddr::from).collect();
        assert_eq!(address_kinds(&addrs), kinds, "{ips:?}");
    }
}

// ── Compressed answers and faults of the secure connection ─────────────

// A damaged compressed body is an answer that cannot be read (E7041): only one that the
// network cut off is a failed connection, which is asked again.
#[test]
fn a_damaged_compressed_answer_is_told_apart_from_a_cut_one() {
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(format!(r#"{{"keys":[{{"key":"{KEY}"}}]}}"#).as_bytes())
        .unwrap();
    let whole = gz.finish().unwrap();
    let n = whole.len();
    // The checksum is in the last eight bytes.
    let mut damaged = whole.clone();
    damaged[n - 8] ^= 0xff;
    let bad = || Err((Error::KeyServiceBadReply, false));
    let cut = Err((Error::KeyServiceUnavailable, true));
    for (host, body, promised, want) in [
        ("gz-whole.test", &whole[..], n, Ok(1)),
        ("gz-damaged.test", &damaged, n, bad()),
        // The reply is complete; what it holds is not.
        ("gz-short.test", &whole[..n - 10], n - 10, bad()),
        ("gz-not.test", b"<html>gateway</html>", 20, bad()),
        ("gz-cut.test", &whole[..n / 2], n, cut),
    ] {
        let head = reply_head(200, promised);
        let head = head.replace("Connection", "Content-Encoding: gzip\r\nConnection");
        let addr = raw_reply_stub([head.as_bytes(), body].concat());
        let src = source_at(host, addr);
        let got = ask_keys(&src.service, KeyKind::Unit, ID, &Halt::default());
        let keys = got.map(|answer| match answer {
            Keys::Given(keys) => keys.len(),
            Keys::Missing(_) => 0,
        });
        let transport =
            |reach: Option<DecodeReachability>| reach == Some(DecodeReachability::Transport);
        let keys = keys.map_err(|(e, reach)| (e, transport(reach)));
        assert_eq!(keys, want, "{host}");
    }
}

// The bytes of a failed TLS handshake are no answer: nothing was sent, so this stays E7038.
#[test]
fn a_failed_tls_handshake_is_no_answer() {
    let addr = serve(|mut sock| {
        let mut buf = [0u8; 4096];
        let _ = sock.read(&mut buf);
        let _ = sock.write_all(b"HTTP/1.1 400 this is not TLS\r\n\r\n");
        // Until the client hangs up, so that no reset overtakes the reply.
        while matches!(sock.read(&mut buf), Ok(n) if n > 0) {}
    });
    let mut src = source_at("not-tls.test", addr);
    src.service.test_net.as_mut().unwrap().base_url = "https://not-tls.test".into();
    let got = ask(&src, &ctx_with_mkb(0));
    assert_eq!(got, Err(Error::KeyServiceTls));
}

// ── GET /v1/host-cert ──────────────────────────────────────────────────────

/// Long enough that only the test's own action ends a wait for a slow stub.
const T_CERT_IDLE: Duration = Duration::from_secs(15);

// A synthetic certificate and key as the service writes them.
fn cert_hex() -> String {
    format!("02{}", "c7".repeat(91))
}

fn priv_hex() -> String {
    "5e".repeat(20)
}

fn cert_json(cert: &str, private: &str) -> String {
    format!(r#"{{"certificate":"{cert}","private_key":"{private}"}}"#)
}

fn good_reply() -> (u16, String) {
    (200, cert_json(&cert_hex(), &priv_hex()))
}

fn bare(status: u16) -> (u16, String) {
    (status, String::new())
}

/// A service that answers each request `after` its arrival with the next of `replies`, then
/// with the last one again.
fn cert_service_after(after: Duration, replies: Vec<(u16, String)>) -> (SocketAddr, Seen) {
    let asked = AtomicUsize::new(0);
    key_service(move |_| {
        let n = asked.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(after);
        replies[n.min(replies.len() - 1)].clone()
    })
}

fn cert_service(replies: Vec<(u16, String)>) -> (SocketAddr, Seen) {
    cert_service_after(Duration::ZERO, replies)
}

// A source on a day that does not change. The store is shared by the whole process, so each
// test has its own hosts.
fn cert_source_via(
    host: &str,
    idle: Duration,
    resolve: impl Fn() -> Result<Vec<SocketAddr>, KeyserverUrlRejection> + Send + Sync + 'static,
) -> OnlineSource {
    let mut src = source_via(host, idle, resolve);
    src.utc_day = || 20_000;
    src
}

fn cert_source(host: &str, addr: SocketAddr) -> OnlineSource {
    cert_source_via(host, T_IDLE, move || Ok(vec![addr]))
}

// For a service that takes its time.
fn patient_cert_source(host: &str, addr: SocketAddr) -> OnlineSource {
    cert_source_via(host, T_CERT_IDLE, move || Ok(vec![addr]))
}

// What one scan gets from `src`.
fn scan_cert(src: &OnlineSource) -> Option<HostCert> {
    let mut certs = src.host_certs(Some(&Halt::default())).expect("never fatal");
    assert!(certs.len() <= 1);
    certs.pop()
}

fn cert_key(src: &OnlineSource) -> CertKey {
    (src.service.base_url.clone(), src.service.secret.clone())
}

// Whether `n` callers come to wait for the request in flight for `src`.
fn has_waiters(src: &OnlineSource, n: usize) -> bool {
    eventually(Duration::from_secs(10), || {
        match lock(&HOST_CERTS).get(&cert_key(src)).map(|s| &s.state) {
            Some(CertState::InFlight(flight)) => flight.waiting.load(Ordering::SeqCst) == n,
            _ => false,
        }
    })
}

// Without both a usable URL and a token nothing is looked up or sent, and the answer is "none".
#[test]
fn host_certs_sends_nothing_without_a_usable_url_and_token() {
    for (url, token) in [
        ("", "s3cr3t"),
        ("https://hc-noconfig.test", ""),
        ("http://hc-noconfig.test", "s3cr3t"),
        ("https://hc-noconfig.test", "s3c r3t"),
    ] {
        let src = OnlineSource::new(url, token);
        assert!(src.host_certs(None).unwrap().is_empty(), "{url}");
        // Each request belongs to a session.
        assert!(!lock(&HOST_CERTS).contains_key(&cert_key(&src)), "{url}");
    }
}

#[test]
fn a_host_cert_is_fetched_once_and_served_to_every_scan() {
    let (addr, seen) = cert_service(vec![good_reply()]);
    let src = cert_source("hc-ok.test", addr);
    for _ in 0..3 {
        let cert = scan_cert(&src).expect("a certificate");
        assert_eq!(cert.certificate.len(), 92);
        assert_eq!(cert.certificate[..2], [0x02, 0xc7]);
        assert_eq!(cert.private_key, [0x5e; 20]);
        assert!(cert.private_key_v2.is_none() && cert.certificate_v2.is_none());
    }
    // Another source for the same service and token, as a second drive has.
    let other = cert_source("hc-ok.test", addr);
    assert_eq!(other.host_certs(None).unwrap().len(), 1);

    let seen = lock(&seen);
    assert_eq!(seen.len(), 1, "one request for all of them");
    assert_eq!(seen[0].asked(), "GET /v1/host-cert");
    let head = &seen[0].head;
    assert_eq!(header_values(head, "authorization"), ["Bearer s3cr3t"]);
    for name in ["content-length", "transfer-encoding", "content-type"] {
        assert!(header_values(head, name).is_empty(), "{name}: no body");
    }
}

// A certificate, a refusal and an answer that cannot be read all settle the session: no second
// request before the next UTC day, and a redirect is never followed with the token.
#[test]
fn an_answer_is_not_asked_for_again_before_the_next_utc_day() {
    static DAY: AtomicU64 = AtomicU64::new(1);
    let refusals = [204, 302, 307, 400, 401, 403, 404, 429].map(bare);
    let unreadable = (200, cert_json(&cert_hex(), "5e"));
    let answers = [vec![good_reply(), unreadable], refusals.to_vec()].concat();
    for (n, answer) in answers.into_iter().enumerate() {
        DAY.store(1, Ordering::SeqCst);
        let (addr, seen) = cert_service(vec![answer, good_reply()]);
        let mut src = cert_source(&format!("hc-final-{n}.test"), addr);
        src.utc_day = || DAY.load(Ordering::SeqCst);
        for _ in 0..3 {
            assert_eq!(scan_cert(&src).is_some(), n == 0, "{n}");
        }
        assert_eq!(asked(&seen), ["GET /v1/host-cert"], "{n}");
        DAY.store(2, Ordering::SeqCst);
        for _ in 0..2 {
            assert!(scan_cert(&src).is_some(), "{n}: a new day");
        }
        assert_eq!(count(&seen), 2, "{n}");
    }
}

#[test]
fn a_new_token_asks_again() {
    let (addr, seen) = cert_service(vec![bare(404), good_reply()]);
    let src = cert_source("hc-token.test", addr);
    assert!(scan_cert(&src).is_none());
    let mut renewed = cert_source("hc-token.test", addr);
    renewed.service.secret = "n3w".into();
    assert!(scan_cert(&renewed).is_some());
    assert!(scan_cert(&src).is_none(), "the old token's answer stands");
    let seen = lock(&seen);
    assert_eq!(seen.len(), 2);
    let token = header_values(&seen[1].head, "authorization");
    assert_eq!(token, ["Bearer n3w"]);
}

// Silence, a fault of the service's own, a connection that is refused or cut, and a failed
// lookup: the next scan asks once more, then no scan does.
#[test]
fn no_answer_allows_one_more_request_by_the_next_scan() {
    let cut = b"HTTP/1.1 200 X\r\nContent-Length: 250\r\n\r\n{\"certificate\":\"02";
    let mut addrs = vec![None, Some(REFUSED), Some(raw_reply_stub(cut.to_vec()))];
    for status in [0, 408, 425, 500, 502, 503] {
        addrs.push(Some(cert_service(vec![bare(status)]).0));
    }
    for (n, addr) in addrs.into_iter().enumerate() {
        let lookups = Arc::new(AtomicUsize::new(0));
        let count = lookups.clone();
        let src = cert_source_via(&format!("hc-retry-{n}.test"), T_IDLE, move || {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(vec![addr.ok_or_else(not_found)?])
        });
        // There is one lookup for each request.
        for requests in [1, 2, 2, 2] {
            assert!(scan_cert(&src).is_none(), "{n}");
            assert_eq!(lookups.load(Ordering::SeqCst), requests, "{n}");
        }
    }
    let (addr, seen) = cert_service(vec![bare(500), good_reply()]);
    let src = cert_source("hc-recovers.test", addr);
    assert!(scan_cert(&src).is_none());
    for _ in 0..2 {
        assert!(scan_cert(&src).is_some());
    }
    assert_eq!(count(&seen), 2);
}

#[test]
fn a_reply_of_any_other_shape_is_no_certificate() {
    let (cert, private) = (cert_hex(), priv_hex());
    let settled = |body: &str| match interpret_host_cert(Ok(reply(200, body))) {
        Ok(cert) => Some(cert.expect("a 200 has one")),
        Err(e) => {
            assert_eq!(e, Error::KeyServiceBadReply);
            None
        }
    };
    let with_cert = |cert: &str| cert_json(cert, &private);
    let with_key = |key: &str| cert_json(&cert, key);
    for (what, body) in [
        ("short certificate", with_cert(&cert[..182])),
        ("long certificate", with_cert(&format!("{cert}00"))),
        ("short key", with_key(&private[..38])),
        ("long key", with_key(&format!("{private}00"))),
        ("type byte", with_cert(&format!("11{}", &cert[2..]))),
        ("bad hex", with_cert(&format!("{}zz", &cert[..182]))),
        ("bad key hex", with_key(&format!("{}zz", &private[..38]))),
        ("0x prefix", with_cert(&format!("0x{cert}"))),
        (
            "0x in the length",
            with_cert(&format!("0x{}", &cert[..182])),
        ),
        ("no key", format!(r#"{{"certificate":"{cert}"}}"#)),
        (
            "no certificate",
            format!(r#"{{"private_key":"{private}"}}"#),
        ),
        (
            "null",
            format!(r#"{{"certificate":null,"private_key":"{private}"}}"#),
        ),
        ("an array", format!(r#"["{cert}","{private}"]"#)),
        ("not JSON", "<html>gateway</html>".to_string()),
        ("cut JSON", with_cert(&cert).replace('}', "")),
        ("empty", String::new()),
    ] {
        assert!(settled(&body).is_none(), "{what}");
    }
    let extra =
        format!(r#"{{"v":2,"certificate":"{cert}","private_key":"{private}","x":{{"y":[1]}}}}"#);
    assert!(settled(&extra).is_some(), "unknown fields are ignored");

    // At the size cap it still counts; one byte more does not.
    let good = with_cert(&cert);
    let padded = |len: usize| format!("{good}{}", " ".repeat(len - good.len()));
    assert!(settled(&padded(MAX_HOST_CERT_BYTES)).is_some());
    assert!(settled(&padded(MAX_HOST_CERT_BYTES + 1)).is_none());
}

#[test]
fn two_scans_at_once_make_one_request() {
    let (addr, seen) = cert_service_after(Duration::from_millis(300), vec![good_reply()]);
    std::thread::scope(|scope| {
        let scan = || scan_cert(&patient_cert_source("hc-pair.test", addr)).is_some();
        for scan in [(); 4].map(|()| scope.spawn(scan)) {
            assert!(scan.join().expect("scan"), "each gets the certificate");
        }
    });
    assert_eq!(count(&seen), 1);
}

#[test]
fn a_pending_stop_asks_for_no_host_cert() {
    let (addr, seen) = cert_service(vec![good_reply()]);
    let src = cert_source("hc-stopped.test", addr);
    let halt = Halt::default();
    halt.store(true, Ordering::Release);
    let stopped = src.host_certs(Some(&halt));
    assert!(matches!(stopped, Err(Error::Halted)));
    assert_eq!(count(&seen), 0);
    assert!(scan_cert(&src).is_some(), "a Stop is not an answer");
}

// The request is out when the Stop comes: the caller leaves at once, and the answer it paid
// for is there for the next scan.
#[test]
fn a_stop_while_waiting_keeps_the_late_answer() {
    let (addr, seen) = cert_service_after(Duration::from_secs(1), vec![good_reply()]);
    let src = patient_cert_source("hc-late.test", addr);
    let halt = Halt::default();
    std::thread::scope(|scope| {
        let scan = scope.spawn(|| src.host_certs(Some(&halt)));
        assert!(eventually(Duration::from_secs(10), || count(&seen) == 1));
        halt.store(true, Ordering::Release);
        assert!(matches!(scan.join().expect("scan"), Err(Error::Halted)));
    });
    assert!(scan_cert(&src).is_some());
    assert_eq!(count(&seen), 1, "no second request");
}

#[test]
fn a_caller_at_its_time_limit_goes_on_and_the_answer_is_kept() {
    let (addr, seen) = cert_service_after(Duration::from_secs(2), vec![good_reply()]);
    let src = patient_cert_source("hc-limit.test", addr);
    let early = src.host_cert_within(&Halt::default(), Duration::from_millis(500));
    assert!(matches!(early, Ok(None)), "no certificate, and no error");
    assert!(scan_cert(&src).is_some());
    assert_eq!(count(&seen), 1, "no second request");
}

// A source whose lookup is held open by the returned sender.
fn held_lookup(addr: SocketAddr, host: &str) -> (Arc<OnlineSource>, mpsc::Sender<()>) {
    let (release, gate) = mpsc::channel::<()>();
    let gate = Mutex::new(gate);
    let src = cert_source_via(host, T_CERT_IDLE, move || {
        let _ = lock(&gate).recv_timeout(Duration::from_secs(10));
        Ok(vec![addr])
    });
    (Arc::new(src), release)
}

type Scan = std::thread::JoinHandle<Result<Option<HostCert>, Error>>;

fn spawn_scan(src: &Arc<OnlineSource>, halt: &Halt) -> Scan {
    let (src, halt) = (src.clone(), halt.clone());
    std::thread::spawn(move || src.host_cert_within(&halt, HOST_CERT_WAIT))
}

#[test]
fn a_stop_during_the_lookup_sends_no_host_cert_request() {
    let host = "hc-lookup.test";
    let (addr, seen) = cert_service(vec![good_reply()]);
    let (src, release) = held_lookup(addr, host);
    let halt = Halt::default();
    let scan = spawn_scan(&src, &halt);
    assert!(has_waiters(&src, 1));
    halt.store(true, Ordering::Release);
    assert!(matches!(scan.join().expect("scan"), Err(Error::Halted)));
    release.send(()).unwrap();
    assert!(eventually(Duration::from_secs(10), || workers_of(host) == 0));
    assert_eq!(count(&seen), 0, "nobody waited for it");

    // It did not count: the next scan asks.
    release.send(()).unwrap();
    assert!(scan_cert(&src).is_some());
    assert_eq!(count(&seen), 1);
}

// Each caller waits under its own Stop: the one that started the request leaves, the other
// still gets the answer.
#[test]
fn a_stop_of_one_scan_does_not_stop_the_other() {
    let (addr, seen) = cert_service(vec![good_reply()]);
    let (src, release) = held_lookup(addr, "hc-two-stops.test");
    let halt = Halt::default();
    let first = spawn_scan(&src, &halt);
    assert!(has_waiters(&src, 1));
    let second = spawn_scan(&src, &Halt::default());
    assert!(has_waiters(&src, 2));
    halt.store(true, Ordering::Release);
    assert!(matches!(first.join().expect("first"), Err(Error::Halted)));
    release.send(()).unwrap();
    assert!(matches!(second.join().expect("second"), Ok(Some(_))));
    assert_eq!(count(&seen), 1);
}

// A request whose worker never ran: a caller that waited for it asks for itself.
#[test]
fn a_request_that_was_never_made_passes_to_a_waiter() {
    let (addr, seen) = cert_service(vec![good_reply()]);
    let src = Arc::new(cert_source("hc-never-ran.test", addr));
    let CertTurn::Wait(_, Some(request)) = cert_turn(&cert_key(&src), src.utc_day) else {
        panic!("the first caller makes the request");
    };
    let waiter = spawn_scan(&src, &Halt::default());
    assert!(has_waiters(&src, 1));
    drop(request);
    assert!(matches!(waiter.join().expect("waiter"), Ok(Some(_))));
    assert_eq!(count(&seen), 1);
}

#[test]
fn a_worker_that_panics_leaves_nobody_waiting() {
    let host = "hc-panic.test";
    let (addr, seen) = cert_service(vec![good_reply()]);
    let lookups = AtomicUsize::new(0);
    let src = cert_source_via(host, T_IDLE, move || {
        assert!(lookups.fetch_add(1, Ordering::SeqCst) > 0, "first lookup");
        Ok(vec![addr])
    });
    let t0 = Instant::now();
    assert!(scan_cert(&src).is_none());
    assert!(t0.elapsed() < HOST_CERT_WAIT, "not held to the limit");
    assert!(scan_cert(&src).is_some(), "the next scan asks again");
    assert_eq!(count(&seen), 1);
    assert!(eventually(Duration::from_secs(5), || workers_of(host) == 0));
}

// After the request was sent, a panic counts as one without an answer: two at most.
#[test]
fn a_panic_after_sending_counts_as_a_request() {
    let src = cert_source("hc-panic-sent.test", REFUSED);
    let turn = || cert_turn(&cert_key(&src), src.utc_day);
    for _ in 0..2 {
        let CertTurn::Wait(flight, Some(mut request)) = turn() else {
            panic!("this caller makes the request");
        };
        let _waiter = CertWaiter::on(&flight);
        assert!(request.may_send());
        // What unwinding does.
        drop(request);
        let outcome = flight.outcome.get();
        assert!(matches!(outcome, Some(CertOutcome::Unanswered)));
    }
    assert!(matches!(turn(), CertTurn::Known(None)));
}

#[test]
fn with_every_worker_slot_taken_the_scan_goes_on_without_a_request() {
    let host = "hc-slots.test";
    let (addr, seen) = cert_service(vec![good_reply()]);
    let src = cert_source(host, addr);
    let take = || Slot::take(&QUERY_INFLIGHT, host);
    let slots = [(); MAX_THREADS_PER_HOST].map(|()| take().expect("a free slot"));
    assert!(take().is_none());
    let out = src.host_cert_within(&Halt::default(), Duration::from_millis(100));
    assert!(matches!(out, Ok(None)));
    assert_eq!(count(&seen), 0);
    drop(slots);
    assert!(scan_cert(&src).is_some());
}

// This request says nothing about a disc's key, so the last lookup's verdict stays as it was.
#[test]
fn a_host_cert_request_leaves_the_decode_verdict_alone() {
    for (host, reply) in [
        ("hc-verdict-ok.test", good_reply()),
        ("hc-verdict-500.test", bare(500)),
        ("hc-verdict-none.test", bare(0)),
    ] {
        let (addr, _seen) = cert_service(vec![reply]);
        let src = cert_source(host, addr);
        for transport in [true, false] {
            let verdict = Some(DecodeReachability::Status(404));
            set_last_decode_reachability(verdict);
            src.last_failure_transport
                .store(transport, Ordering::Relaxed);
            let _ = scan_cert(&src);
            assert_eq!(take_last_decode_reachability(), verdict, "{host}");
            assert_eq!(src.last_failure_was_transport(), transport, "{host}");
        }
    }
}

// The worker's part runs on this thread, where the subscriber is.
#[test]
fn the_log_holds_no_certificate_key_or_token() {
    let (cert, private) = (cert_hex(), priv_hex());
    let replies = vec![
        good_reply(),
        (200, cert_json(&format!("{cert}00"), &private)),
        (200, format!("{cert} {private}")),
        (404, cert_json(&cert, &private)),
        (500, cert_json(&cert, &private)),
        good_reply(),
    ];
    let requests = replies.len();
    let (addr, seen) = cert_service(replies);
    let src = cert_source("hc-log.test", addr);
    let down = cert_source("hc-log-down.test", REFUSED);
    let log = log_of(|| {
        for _ in 1..requests {
            fetch_host_cert(&src.service, || true);
        }
        fetch_host_cert(&down.service, || true);
        // The caller's own lines, with the certificate coming back through the store.
        assert!(scan_cert(&src).is_some());
    });
    assert_eq!(count(&seen), requests);
    assert!(log.contains("certificate received"), "nothing was captured");
    assert!(log.contains("http_status=404"));
    // As text, as hex, and as the numbers a debug-printed array shows.
    for secret in ["c7c7", "5e5e", "s3cr3t", "199, 199", "94, 94"] {
        assert!(!log.contains(secret), "the log holds secret material");
    }
}
