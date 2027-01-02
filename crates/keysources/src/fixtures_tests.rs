//! What the tests share: scratch folders, synthetic rows, the fields of the parsed types, which
//! have no `PartialEq`, and the log. NEVER put real, or real-looking, key material in them.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::keydb_format::{DiscEntry, KeydbHostCert};
use crate::source::{Halt, Progress, ResolveCtx};
use aacs::types::{DeviceKey, Vid};

/// Counts the progress it hears of.
#[derive(Default)]
pub(crate) struct Beats {
    count: AtomicU64,
    // Each call under way holds a clone.
    busy: Arc<()>,
}

impl Beats {
    pub(crate) fn get(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }
    pub(crate) fn is_busy(&self) -> bool {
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

/// A new, empty folder under the crate's gitignored `target/`, not `/tmp`.
pub(crate) fn scratch(tag: &str) -> PathBuf {
    static COUNT: AtomicU64 = AtomicU64::new(0);
    let n = COUNT.fetch_add(1, Ordering::Relaxed);
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/test-scratch")
        .join(format!("{}-{tag}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// `n` times the byte `b`, in hex.
pub(crate) fn hx(b: u8, n: usize) -> String {
    format!("{b:02x}").repeat(n)
}

/// The 16-byte key of `b`s as a keydb holds it.
pub(crate) fn key(b: u8) -> String {
    format!("0x{}", hx(b, 16))
}

/// An `HC` or `HC2` row with a private key of `b`s, and `note` at its end.
pub(crate) fn hc_row(tag: &str, b: u8, note: &str) -> String {
    let (private, cert) = if tag == "HC2" { (32, 132) } else { (20, 92) };
    let (private, cert) = (hx(b, private), hx(b, cert));
    format!("| {tag} | HOST_PRIV_KEY 0x{private} | HOST_CERT 0x{cert}{note}\n")
}

/// One disc row (`0xaa`, title `Film`) in the plain form first, then in others that say the same.
pub(crate) fn one_row_in_many_forms() -> Vec<String> {
    let plain = format!(
        "0xaa = Film | D | 2020-01-01 | M | {} | I | {} | V | {} | U | 1-{} 2-{} ; MKBv76 (UHD)",
        key(0x11),
        key(0x22),
        key(0x33),
        key(0x44),
        key(0x55)
    );
    let halves = |joint: &str| {
        (1..=5).fold(plain.clone(), |row, n| {
            let half = hx(n * 0x11, 8);
            row.replace(&key(n * 0x11), &format!("0x{half}{joint}{half}"))
        })
    };
    let tags = plain
        .replace(" | M | ", " | m | ")
        .replace(" | I | ", " | i | ");
    vec![
        plain.clone(),
        tags.replace(" | V | ", " | v | ")
            .replace(" | U | ", " | u | "),
        plain.replace(" | ", "|").replace(" = ", "="),
        plain.replace(" | ", "\t|\t").replace(" = ", "\t=\t"),
        plain.replace(" | ", "  |  "),
        halves(" "),
        halves(" 0x"),
        plain.replace("1-", "1 - ").replace(" 2-", " 2 - "),
        plain.replace(" 2-", " | 2-"),
        plain.replace(" ;", " | ;"),
        plain.replace(" | ", " | \\\n"),
        plain.replace(" | ", "\\\r\n  | "),
        halves(" \\\n"),
    ]
}

type EntryFields = (
    String,
    String,
    [Option<[u8; 16]>; 3],
    [Vec<(u32, [u8; 16])>; 2],
    Option<u32>,
    Option<u64>,
    bool,
);

pub(crate) fn entry_fields(e: &DiscEntry) -> EntryFields {
    (
        e.disc_hash.to_string(),
        e.title.clone(),
        [e.media_key, e.vid, e.vuk],
        [e.unit_keys.clone(), e.title_keys.clone()],
        e.mkb_version,
        e.volume_size,
        e.is_uhd,
    )
}

type CertFields = (
    [u8; 20],
    Vec<u8>,
    Option<[u8; 32]>,
    Option<Vec<u8>>,
    Option<u32>,
);

pub(crate) fn cert_fields(certs: &[KeydbHostCert]) -> Vec<CertFields> {
    certs
        .iter()
        .map(|c| {
            (
                c.cert.private_key,
                c.cert.certificate.clone(),
                c.cert.private_key_v2,
                c.cert.certificate_v2.clone(),
                c.revoked_at_mkb,
            )
        })
        .collect()
}

pub(crate) fn dk_fields(keys: &[DeviceKey]) -> Vec<([u8; 16], u16, u32, u8)> {
    keys.iter()
        .map(|d| (d.key, d.node, d.uv, d.u_mask_shift))
        .collect()
}

/// What `work` logs on this thread: each event's level and fields.
pub(crate) fn log_of(work: impl FnOnce()) -> String {
    let log = Arc::new(Mutex::new(String::new()));
    // A second live dispatcher keeps tracing from caching another test thread's "no one
    // is listening" for the callsite.
    let _other = tracing::Dispatch::new(LogCapture(Arc::default()));
    tracing::subscriber::with_default(LogCapture(log.clone()), work);
    crate::lock(&log).clone()
}

struct LogCapture(Arc<Mutex<String>>);

struct LogFields<'a>(&'a mut String);

impl tracing::field::Visit for LogFields<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!("{}={value:?} ", field.name()));
    }
}

impl tracing::Subscriber for LogCapture {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut log = crate::lock(&self.0);
        log.push_str(&format!("\n{} ", event.metadata().level()));
        event.record(&mut LogFields(&mut log));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// A disc, which gives a source exactly what a case needs.
#[derive(Default)]
pub(crate) struct Disc {
    pub(crate) hash: &'static str,
    pub(crate) vid: Option<Vid>,
    pub(crate) mkb: Vec<u8>,
    pub(crate) enc_title_keys: Vec<[u8; 16]>,
    pub(crate) unit_key_ro: Vec<u8>,
    pub(crate) halt: Option<Halt>,
}

impl ResolveCtx for Disc {
    fn disc_hash(&self) -> &str {
        self.hash
    }
    fn vid(&self) -> Option<Vid> {
        self.vid
    }
    fn mkb(&self) -> &[u8] {
        &self.mkb
    }
    fn enc_title_keys(&self) -> &[[u8; 16]] {
        &self.enc_title_keys
    }
    fn samples(&self, _n: usize) -> Vec<Vec<u8>> {
        Vec::new()
    }
    fn unit_key_ro(&self) -> &[u8] {
        &self.unit_key_ro
    }
    fn halt(&self) -> Option<&Halt> {
        self.halt.as_ref()
    }
}

// One record of an MKB: its type, its length with this head, and `body`.
fn mkb_record(kind: u8, body: &[u8]) -> Vec<u8> {
    let length = (4 + body.len() as u32).to_be_bytes();
    [&[kind], &length[1..], body].concat()
}

// Known answers, made outside this crate: the one C-value of an MKB opens with the processing
// key of `PK_ROW` (slot 0), or with what AES-G3 makes of the device key of `DK_ROW` (slot 0x17).
fn mkb(slot: u8, cvalue: u128) -> Vec<u8> {
    let verify = 0x05A7_4CC9_D02E_9F4B_42DF_2C0A_AD79_58F4_u128;
    [
        mkb_record(0x10, &[0, 0, 0, 0x20, 0, 0, 0, 0x52]),
        mkb_record(0x86, &verify.to_be_bytes()),
        mkb_record(0x04, &[slot, 0x00, 0x00, 0x04, 0x00]),
        mkb_record(0x05, &cvalue.to_be_bytes()),
    ]
    .concat()
}

/// What both MKBs open to.
pub(crate) const MEDIA_KEY: [u8; 16] = 0xA0A1_A2A3_A4A5_A6A7_A8A9_AAAB_ACAD_AEAF_u128.to_be_bytes();
pub(crate) const PK_ROW: &str = "| PK | 0x112233445566778899aabbccddeeff00";
pub(crate) const DK_ROW: &str = "| DK | DEVICE_KEY 0x22222222222222222222222222222222 \
    | DEVICE_NODE 0x0800 | KEY_UV 0x00000400 | KEY_U_MASK_SHIFT 0x17";

pub(crate) fn pk_mkb() -> Vec<u8> {
    mkb(0, 0x7223_9680_B5C5_2B9D_63E9_EC92_CFAF_DE1B)
}

pub(crate) fn dk_mkb() -> Vec<u8> {
    mkb(0x17, 0x5272_E2EB_E6B7_BCD5_2D4C_9043_AD26_2B55)
}
