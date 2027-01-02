//! A key service as PROTOCOL.md and openapi.json describe it, and a check of what a client sends.
//!
//! It is written from those two and shares no code with the client. It finds no keys and does
//! not try them on the samples: it gives those it was started with.

use serde_json::{Value, json};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{BuildHasher, RandomState};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

const MIB: u64 = 1 << 20;
const SAMPLE: usize = 6144;
const TAR_BLOCK: usize = 512;
const AT_ONCE: usize = 4;
/// The head of a request, and a body of JSON, are kept in memory.
const MAX_TEXT: u64 = 64 * 1024;
/// How long a connection may be silent: longer than the client's own limit.
const PATIENCE: Duration = Duration::from_secs(120);

/// What the service does not know from PROTOCOL.md.
pub struct Setup {
    /// What it needs for each disc, besides `samples`.
    pub need: Vec<String>,
    /// What it would like afterwards.
    pub later: Vec<String>,
    /// What it needs too, but names only in a 409.
    pub missing: Vec<String>,
    /// The only token it accepts. `None` accepts every request.
    pub token: Option<String>,
    /// `{"discs": {"<disc_hash>": {"unit": […], "segment": […]}}, "host_cert": {…}}`, with the
    /// lists and the certificate in the form of the protocol's answers. All of it may be absent.
    pub known: Value,
    pub id_lifetime: Duration,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            need: Vec::new(),
            later: Vec::new(),
            missing: Vec::new(),
            token: None,
            known: Value::Null,
            id_lifetime: Duration::from_secs(60 * 60),
        }
    }
}

/// What the service reports. It names no id, no token and no key.
pub enum Event {
    /// What was asked, and what it led to.
    Did(String),
    /// What in a request is against the protocol.
    Broke(String),
    /// A file of `bdplus`.
    File {
        name: String,
        bytes: u64,
        sha256: String,
    },
}

impl std::fmt::Display for Event {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Did(what) => f.write_str(what),
            Self::Broke(what) => write!(f, "RULE BROKEN: {what}"),
            Self::File {
                name,
                bytes,
                sha256,
            } => write!(f, "file {sha256}  {name}  {bytes} bytes"),
        }
    }
}

/// Why a request gets a 404.
struct No {
    why: String,
    broke_a_rule: bool,
}

impl No {
    fn just(why: impl Into<String>) -> Self {
        Self {
            why: why.into(),
            broke_a_rule: false,
        }
    }
}

impl From<String> for No {
    fn from(rule: String) -> Self {
        Self {
            why: rule,
            broke_a_rule: true,
        }
    }
}

impl From<&str> for No {
    fn from(rule: &str) -> Self {
        rule.to_string().into()
    }
}

/// A status, and its JSON if it has any.
type Answer = (u16, Option<Value>);

/// A disc that a client asked about, under its id.
struct Disc {
    label: String,
    hash: String,
    kind: String,
    since: Instant,
    got: BTreeSet<String>,
    /// The 409s in a row.
    refusals: u32,
    /// The request for the keys got its answer, so `later` may come.
    answered: bool,
}

pub struct Service {
    setup: Setup,
    discs: Mutex<BTreeMap<String, Disc>>,
    busy: AtomicUsize,
    report: Box<dyn Fn(Event) + Send + Sync>,
}

/// Serves until the listener fails, with a thread for each connection.
pub fn serve(listener: &TcpListener, service: &Arc<Service>) {
    for socket in listener.incoming().flatten() {
        let service = Arc::clone(service);
        std::thread::spawn(move || service.connection(socket));
    }
}

impl Service {
    pub fn new(setup: Setup, report: impl Fn(Event) + Send + Sync + 'static) -> Self {
        Self {
            setup,
            discs: Mutex::default(),
            busy: AtomicUsize::new(0),
            report: Box::new(report),
        }
    }

    fn did(&self, what: String) {
        (self.report)(Event::Did(what));
    }

    fn connection(&self, socket: TcpStream) {
        let _ = socket.set_read_timeout(Some(PATIENCE));
        let Ok(mut client) = socket.try_clone() else {
            return;
        };
        let mut requests = BufReader::new(socket);
        loop {
            let head = match Head::read(&mut requests) {
                Ok(Some(head)) => head,
                Ok(None) => return,
                Err(rule) => return (self.report)(Event::Broke(rule)),
            };
            let at_once = self.busy.fetch_add(1, Ordering::SeqCst) + 1;
            let mut body = Body {
                from: &mut requests,
                left: head.length,
            };
            let answer = self.answer(&head, &mut body);
            // What nobody read, so that the client gets as far as the answer.
            let whole = io::copy(&mut body, &mut io::sink()).is_ok();
            self.busy.fetch_sub(1, Ordering::SeqCst);

            if at_once > AT_ONCE {
                let rule = format!("{}: {at_once} requests are under way at once", head.shown);
                (self.report)(Event::Broke(rule));
            }
            let (status, json) = answer.unwrap_or_else(|no| {
                let why = format!("{}: {}", head.shown, no.why);
                (self.report)(match no.broke_a_rule {
                    true => Event::Broke(why),
                    false => Event::Did(format!("{why}: 404")),
                });
                (404, None)
            });
            if !whole || write_answer(&mut client, status, json.as_ref()).is_err() || head.last {
                return;
            }
        }
    }

    fn answer(&self, head: &Head, body: &mut Body) -> Result<Answer, No> {
        let token = head.only("authorization")?;
        let token = match token.map(|t| t.strip_prefix("Bearer ")) {
            Some(None) => return Err("Authorization is not `Bearer <token>`".into()),
            Some(token) => token,
            None => None,
        };
        if self.setup.token.is_some() && token != self.setup.token.as_deref() {
            return Err(No::just("the token is not accepted"));
        }
        let path: Vec<&str> = head.path.split('/').collect();
        match (head.method.as_str(), path.as_slice()) {
            ("GET", ["", "v1", "status"]) => {
                head.has_no_body()?;
                self.did(format!("{}: 204", head.shown));
                Ok((204, None))
            }
            ("GET", ["", "v1", "host-cert"]) => {
                head.has_no_body()?;
                if token.is_none() {
                    return Err("the client asks for it only when it has a token".into());
                }
                let cert = &self.setup.known["host_cert"];
                if cert.is_null() {
                    return Err(No::just("no host certificate"));
                }
                self.did(format!("{}: gave the host certificate", head.shown));
                Ok((200, Some(cert.clone())))
            }
            ("POST", ["", "v1", "disc"]) => self.open(head, body),
            ("PUT", ["", "v1", "disc", id, name]) => self.take(head, id, name, body),
            ("GET", ["", "v1", "disc", id, "keys"]) => self.keys(head, id),
            _ => Err("PROTOCOL.md has no such request".into()),
        }
    }

    // `POST /v1/disc`
    fn open(&self, head: &Head, body: &mut Body) -> Result<Answer, No> {
        head.has_body_of("application/json")?;
        if head.length > MAX_TEXT {
            return Err(format!("{} bytes are too many for its two fields", head.length).into());
        }
        let asked: Value =
            serde_json::from_reader(body).map_err(|e| format!("the body is not JSON: {e}"))?;
        let is_hash = |h: &&str| h.len() == 40 && h.bytes().all(|b| b.is_ascii_hexdigit());
        let Some(hash) = asked["disc_hash"].as_str().filter(is_hash) else {
            return Err("disc_hash is not 40 hex digits".into());
        };
        let Some(kind) = asked["type"]
            .as_str()
            .filter(|k| ["unit", "segment"].contains(k))
        else {
            return Err("type is neither unit nor segment".into());
        };

        let mut need = vec!["samples"];
        need.extend(self.setup.need.iter().map(String::as_str));
        let mut answer = json!({ "id": new_id(), "need": need });
        if !self.setup.later.is_empty() {
            answer["later"] = json!(self.setup.later);
        }
        let mut discs = self.discs.lock().unwrap_or_else(PoisonError::into_inner);
        let disc = Disc {
            label: format!("disc {} ({kind} keys)", discs.len() + 1),
            hash: hash.to_ascii_lowercase(),
            kind: kind.to_string(),
            since: Instant::now(),
            got: BTreeSet::new(),
            refusals: 0,
            answered: false,
        };
        self.did(format!(
            "{}: {} is {}; need {need:?}, later {:?}",
            head.shown, disc.label, disc.hash, self.setup.later
        ));
        discs.insert(answer["id"].as_str().unwrap_or_default().into(), disc);
        Ok((200, Some(answer)))
    }

    fn with_disc<T>(
        &self,
        id: &str,
        act: impl FnOnce(&mut Disc) -> Result<T, No>,
    ) -> Result<T, No> {
        let mut discs = self.discs.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(disc) = discs.get_mut(id) else {
            return Err("no disc has this id".into());
        };
        if disc.since.elapsed() > self.setup.id_lifetime {
            return Err(No::just(format!("the id of {} is too old", disc.label)));
        }
        act(disc)
    }

    // `PUT /v1/disc/<id>/<name>`
    fn take(&self, head: &Head, id: &str, name: &str, body: &mut Body) -> Result<Answer, No> {
        head.has_body_of("application/octet-stream")?;
        let (label, hash) = self.with_disc(id, |disc| {
            let in_list = |list: &[String]| list.iter().any(|n| n == name);
            let told = disc.refusals > 0 || disc.answered;
            let needed = name == "samples"
                || in_list(&self.setup.need)
                || (told && in_list(&self.setup.missing));
            if !needed && !in_list(&self.setup.later) {
                return Err("the service did not ask for it".into());
            }
            if !needed && !disc.answered {
                return Err("`later` comes after the request for the keys".into());
            }
            Ok((disc.label.clone(), disc.hash.clone()))
        })?;
        let what = self.check(name, &hash, body)?;
        self.with_disc(id, |disc| {
            disc.got.insert(name.to_string());
            Ok(())
        })?;
        self.did(format!("{}: {label}: took {what}", head.shown));
        Ok((204, None))
    }

    // Reads the whole body of `name`, and says what it is.
    fn check(&self, name: &str, disc_hash: &str, body: &mut Body) -> Result<String, No> {
        let size = body.left;
        let at_most = |mib: u64| match size > mib * MIB {
            true => Err(No::from(format!("{size} bytes are more than {mib} MiB"))),
            false => Ok(()),
        };
        match name {
            "samples" => {
                let pieces = size / SAMPLE as u64;
                if !size.is_multiple_of(SAMPLE as u64) || !(8..=64).contains(&pieces) {
                    return Err(format!("{size} bytes are not 8 to 64 pieces of 6,144").into());
                }
                let mut piece = [0; SAMPLE];
                for n in 1..=pieces {
                    body.read_exact(&mut piece).map_err(|e| e.to_string())?;
                    // An encrypted piece shows the sync byte of its first packet only.
                    if piece.chunks(192).all(|packet| packet[4] == 0x47) {
                        return Err(format!("piece {n} is not encrypted").into());
                    }
                }
                Ok(format!("{pieces} pieces"))
            }
            "key_file" if size == 0 => Err("the key file may not be missing".into()),
            "key_file" => match digest::<Sha1>(body)? == disc_hash {
                true => Ok(format!("{size} bytes, whose SHA-1 is the disc_hash")),
                false => Err("its SHA-1 is not the disc_hash".into()),
            },
            "volume_id" if ![0, 16].contains(&size) => {
                Err(format!("{size} bytes are no Volume ID").into())
            }
            "mkb" | "volume_id" | "bdplus" if size == 0 => Ok("an empty body".into()),
            "mkb" | "volume_id" => {
                at_most(64)?;
                io::copy(body, &mut io::sink()).map_err(|e| e.to_string())?;
                Ok(format!("{size} bytes"))
            }
            "bdplus" => {
                at_most(256)?;
                let files = self.read_tar(body)?;
                Ok(format!("{files} files in a tar of {size} bytes"))
            }
            _ if size == 0 => Ok("an empty body".into()),
            _ => Err(format!("{size} bytes for a name that PROTOCOL.md does not list").into()),
        }
    }

    // Reports each file of the tar while it arrives, and returns their number.
    fn read_tar(&self, body: &mut Body) -> Result<usize, No> {
        if !body.left.is_multiple_of(TAR_BLOCK as u64) {
            return Err("the tar does not end with a whole block".into());
        }
        let mut names = BTreeSet::new();
        loop {
            let header = tar_block(body)?;
            if header == [0; TAR_BLOCK] {
                break;
            }
            let (name, bytes) = tar_file(&header)?;
            if !names.insert(name.to_lowercase()) {
                return Err(format!("the tar has {name} twice").into());
            }
            let mut data = body.by_ref().take(bytes);
            let sha256 = digest::<Sha256>(&mut data)?;
            if data.limit() != 0 {
                return Err(format!("the tar ends within {name}").into());
            }
            (self.report)(Event::File {
                name,
                bytes,
                sha256,
            });
            let used = (bytes % TAR_BLOCK as u64) as usize;
            if used != 0 {
                let mut padding = [0; TAR_BLOCK];
                let padding = &mut padding[used..];
                body.read_exact(padding).map_err(|e| e.to_string())?;
                if padding.iter().any(|&b| b != 0) {
                    return Err("a file's last block is not filled up with zeros".into());
                }
            }
        }
        if names.is_empty() {
            return Err("the tar is empty, where a disc without these files has no body".into());
        }
        // The end is two empty blocks, and there may be more of them.
        loop {
            if tar_block(body)? != [0; TAR_BLOCK] {
                return Err("something comes after the end of the tar".into());
            }
            if body.left == 0 {
                return Ok(names.len());
            }
        }
    }

    // `GET /v1/disc/<id>/keys`
    fn keys(&self, head: &Head, id: &str) -> Result<Answer, No> {
        head.has_no_body()?;
        self.with_disc(id, |disc| {
            let setup = &self.setup;
            let wanted = setup.need.iter().chain(&setup.missing).map(String::as_str);
            let wanted = std::iter::once("samples").chain(wanted);
            let missing: Vec<&str> = wanted.filter(|n| !disc.got.contains(*n)).collect();
            if !missing.is_empty() {
                disc.refusals += 1;
                if disc.refusals > 2 {
                    return Err("after a 409 the client asks once more, not twice".into());
                }
                self.did(format!(
                    "{}: {}: 409, not sent: {missing:?}",
                    head.shown, disc.label
                ));
                return Ok((409, Some(json!({ "need": missing }))));
            }
            disc.refusals = 0;
            disc.answered = true;
            let later = |n: &&String| !disc.got.contains(*n);
            let later: Vec<&String> = setup.later.iter().filter(later).collect();
            let then = match later.is_empty() {
                true => String::new(),
                false => format!("; still to come: {later:?}"),
            };
            let keys = &setup.known["discs"][disc.hash.as_str()][disc.kind.as_str()];
            let count = keys.as_array().map_or(0, Vec::len);
            let what = match count {
                0 => "404, no key".to_string(),
                _ => format!("gave {count} keys"),
            };
            self.did(format!("{}: {}: {what}{then}", head.shown, disc.label));
            match count {
                0 => Ok((404, None)),
                _ => Ok((200, Some(json!({ "keys": keys })))),
            }
        })
    }
}

// 32 letters and digits that nobody can guess: the standard library's keys are random.
fn new_id() -> String {
    let random = || RandomState::new().hash_one(0);
    format!("{:016x}{:016x}", random(), random())
}

fn digest<D: Digest>(from: &mut impl Read) -> Result<String, String> {
    let mut hash = D::new();
    let mut buf = vec![0; 64 * 1024];
    loop {
        match from.read(&mut buf).map_err(|e| e.to_string())? {
            0 => break,
            n => hash.update(&buf[..n]),
        }
    }
    let hash = hash.finalize();
    Ok(hash.iter().map(|b| format!("{b:02x}")).collect())
}

fn tar_block(body: &mut Body) -> Result<[u8; TAR_BLOCK], String> {
    if body.left == 0 {
        return Err("the tar has no end".into());
    }
    let mut block = [0; TAR_BLOCK];
    body.read_exact(&mut block).map_err(|e| e.to_string())?;
    Ok(block)
}

// The name and the size of a file, from its header (POSIX ustar).
fn tar_file(header: &[u8; TAR_BLOCK]) -> Result<(String, u64), String> {
    let text = |at: Range<usize>| {
        let field = header[at].split(|&b| b == 0).next().unwrap_or_default();
        String::from_utf8_lossy(field).into_owned()
    };
    let octal = |at: Range<usize>| u64::from_str_radix(text(at).trim_matches(' '), 8).ok();
    // The checksum counts itself as spaces.
    let without_sum = header[..148].iter().chain(&[b' '; 8]).chain(&header[156..]);
    let sum: u64 = without_sum.map(|&b| u64::from(b)).sum();
    if octal(148..156) != Some(sum) {
        return Err("a header of the tar has a wrong checksum".into());
    }
    let name = text(0..100);
    if name.chars().any(|c| c.is_control() || c == '\u{fffd}') {
        return Err("the tar has a name that is not text".into());
    }
    if name.contains('/') || !text(345..500).is_empty() {
        return Err(format!("{name} is in a folder of the tar"));
    }
    if ![b'0', 0].contains(&header[156]) {
        return Err(format!("{name} is not a file"));
    }
    if !name.to_lowercase().ends_with(".svm") {
        return Err(format!("{name} is no *.svm"));
    }
    match octal(124..136) {
        Some(bytes) => Ok((name, bytes)),
        None => Err(format!("the size of {name} cannot be read")),
    }
}

fn write_answer(to: &mut impl Write, status: u16, json: Option<&Value>) -> io::Result<()> {
    let reason = match status {
        200 => "OK",
        204 => "No Content",
        409 => "Conflict",
        _ => "Not Found",
    };
    let body = json.map(Value::to_string).unwrap_or_default();
    let mut answer = format!("HTTP/1.1 {status} {reason}\r\n");
    if !body.is_empty() {
        answer += "Content-Type: application/json\r\n";
    }
    // HTTP allows no length with a 204.
    if status != 204 {
        answer += &format!("Content-Length: {}\r\n", body.len());
    }
    answer += "\r\n";
    to.write_all((answer + &body).as_bytes())
}

/// A request up to its body.
struct Head {
    method: String,
    path: String,
    /// The method and the path without the id, for the report.
    shown: String,
    headers: Vec<(String, String)>,
    length: u64,
    /// The client closes the connection after the answer.
    last: bool,
}

impl Head {
    // `None`: the client has no more requests.
    fn read(from: &mut impl BufRead) -> Result<Option<Self>, String> {
        let mut text = String::new();
        let mut lines = from.take(MAX_TEXT);
        while !text.ends_with("\r\n\r\n") {
            match lines.read_line(&mut text) {
                Ok(n) if n > 0 => {}
                _ if text.is_empty() => return Ok(None),
                _ => return Err("the head of a request does not end or is not text".into()),
            }
        }
        let mut lines = text.lines();
        let first: Vec<&str> = lines.next().unwrap_or_default().split(' ').collect();
        let [method, path, "HTTP/1.1"] = first[..] else {
            return Err("a request does not begin as HTTP/1.1 does".into());
        };
        let mut headers = Vec::new();
        for line in lines.filter(|l| !l.is_empty()) {
            let Some((name, value)) = line.split_once(':') else {
                return Err("a request has a header without a colon".into());
            };
            headers.push((name.to_ascii_lowercase(), value.trim().to_string()));
        }
        let shown: Vec<&str> = match path.split('/').collect::<Vec<_>>()[..] {
            ["", "v1", "disc", _, ref rest @ ..] => ["", "v1", "disc", "<id>"]
                .iter()
                .chain(rest)
                .copied()
                .collect(),
            _ => vec![path],
        };
        let mut head = Self {
            method: method.into(),
            path: path.into(),
            shown: format!("{method} {}", shown.join("/")),
            headers,
            length: 0,
            last: false,
        };
        if head.only("transfer-encoding")?.is_some() {
            return Err(format!("{}: a body without its length", head.shown));
        }
        if let Some(length) = head.only("content-length")? {
            let Ok(length) = length.parse() else {
                return Err(format!("{}: Content-Length is no number", head.shown));
            };
            head.length = length;
        }
        let connection = head.only("connection")?;
        head.last = connection.is_some_and(|c| c.eq_ignore_ascii_case("close"));
        Ok(Some(head))
    }

    fn only(&self, name: &str) -> Result<Option<&str>, String> {
        let mut values = self.headers.iter().filter(|(n, _)| n == name);
        let value = values.next().map(|(_, value)| value.as_str());
        match values.next() {
            Some(_) => Err(format!("{}: the header {name} twice", self.shown)),
            None => Ok(value),
        }
    }

    fn has_no_body(&self) -> Result<(), String> {
        match self.length == 0 && self.only("content-type")?.is_none() {
            true => Ok(()),
            false => Err("this request has no body".into()),
        }
    }

    fn has_body_of(&self, kind: &str) -> Result<(), String> {
        if self.only("content-type")? != Some(kind) {
            return Err(format!("Content-Type is not {kind}"));
        }
        match self.only("content-length")? {
            Some(_) => Ok(()),
            None => Err("there is no Content-Length".into()),
        }
    }
}

/// The rest of a request's body. To break off before its end is an error.
struct Body<'a> {
    from: &'a mut dyn Read,
    left: u64,
}

impl Read for Body<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let room = buf
            .len()
            .min(usize::try_from(self.left).unwrap_or(usize::MAX));
        if room == 0 {
            return Ok(0);
        }
        match self.from.read(&mut buf[..room]) {
            Ok(n) if n > 0 => {
                self.left -= n as u64;
                Ok(n)
            }
            _ => {
                let what = format!("the body broke off with {} bytes to come", self.left);
                Err(io::Error::other(what))
            }
        }
    }
}
