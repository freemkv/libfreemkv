//! The keys of a disc, as PROTOCOL.md has the client ask for them: what does the service need,
//! here it is, may I have the keys, and afterwards what it would like to have.

use super::*;
use std::cell::Cell;
use std::collections::VecDeque;
use std::io::{self, Cursor};

/// The most names one list of an answer may hold.
pub(super) const MAX_NAMES: usize = 32;
/// The longest name.
pub(super) const MAX_NAME_CHARS: usize = 64;
/// The largest `bdplus` body.
pub(super) const MAX_BDPLUS_BYTES: u64 = 256 * 1024 * 1024;
/// How long an id is used again; a service keeps it for an hour at least.
const ID_LIFETIME: Duration = Duration::from_secs(30 * 60);

/// What `type` of keys is asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum KeyKind {
    /// The Unit Keys of the disc.
    Unit,
    /// Those of its AACS 2.1 forensic segments.
    Segment,
}

impl KeyKind {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Unit => "unit",
            Self::Segment => "segment",
        }
    }
}

/// A step's result, or its error and what that says of the service's reachability.
pub(super) type Step<T> = Result<T, (Error, Option<DecodeReachability>)>;

/// The answer to `POST /v1/disc`. SECURITY: no `Debug`, as the id is never logged.
pub(super) struct Opened {
    pub(super) id: String,
    pub(super) need: Vec<String>,
    pub(super) later: Vec<String>,
}

/// The answer to `GET /v1/disc/<id>/keys`.
#[derive(Debug, PartialEq)]
pub(super) enum Keys {
    Given(Vec<UnitKey>),
    /// A 409: these were not sent.
    Missing(Vec<String>),
}

/// The id of each disc an [`OnlineSource`] asked about, so that other samples are asked about
/// without sending the rest again.
pub(super) type Known = BTreeMap<(KeyKind, String), (String, Instant)>;

/// A piece of a body, with the number of bytes still to come from it.
type Part = (u64, Box<dyn Read + Send>);

/// What a PUT carries, read while it is sent.
pub(super) struct Upload {
    pub(super) bytes: u64,
    parts: VecDeque<Part>,
    /// A part ended too early or could not be read, so the service did not get a whole body.
    broken: bool,
}

impl Upload {
    fn new(parts: VecDeque<Part>) -> Self {
        Self {
            bytes: parts.iter().map(|(bytes, _)| bytes).sum(),
            parts,
            broken: false,
        }
    }
}

impl From<Vec<u8>> for Upload {
    fn from(body: Vec<u8>) -> Self {
        let part: Part = (body.len() as u64, Box::new(Cursor::new(body)));
        Self::new(VecDeque::from([part]))
    }
}

impl Read for Upload {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while self.parts.front().is_some_and(|(left, _)| *left == 0) {
            self.parts.pop_front();
        }
        let Some((left, part)) = self.parts.front_mut() else {
            return Ok(0);
        };
        let room = buf.len().min(usize::try_from(*left).unwrap_or(usize::MAX));
        // The size is already promised, and the HTTP client would wait for the rest for ever.
        let read = match part.read(&mut buf[..room]) {
            Ok(0) if room > 0 => Err(io::ErrorKind::UnexpectedEof.into()),
            read => read,
        };
        match read {
            Ok(n) => *left -= n as u64,
            Err(_) => self.broken = true,
        }
        read
    }
}

/// What became of an upload that got an answer, or needs none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Given {
    Taken,
    /// A 404.
    NotTaken,
    /// The disc's bytes could not be read, so it was broken off.
    Unreadable,
}

/// What was sent for which service and disc, and when: as base URL, disc hash and name. It is
/// the program's, not an [`OnlineSource`]'s: each scan and rip has its own source, and an
/// upload of the same disc may still be on its way.
static TAKEN_UP: Mutex<BTreeMap<(String, String, String), Instant>> = Mutex::new(BTreeMap::new());

/// Whether `name` is to be sent now. Not when it was a short time ago, or still is being sent.
fn take_up(base_url: &str, disc_hash: &str, name: &str) -> bool {
    let mut taken = lock(&TAKEN_UP);
    taken.retain(|_, since| since.elapsed() < ID_LIFETIME);
    let of = (base_url.to_owned(), disc_hash.to_owned(), name.to_owned());
    let now = !taken.contains_key(&of);
    taken.entry(of).or_insert_with(Instant::now);
    now
}

/// It was not sent after all, so that a later scan does it.
fn give_up(base_url: &str, disc_hash: &str, name: &str) {
    let of = (base_url.to_owned(), disc_hash.to_owned(), name.to_owned());
    let mut taken = lock(&TAKEN_UP);
    taken.remove(&of);
}

/// One lookup of the keys of a disc. It runs on the caller's thread, where the disc can be
/// read, and hands each request to a worker.
pub(super) struct Lookup<'a> {
    pub(super) source: &'a OnlineSource,
    pub(super) kind: KeyKind,
    pub(super) disc_hash: String,
    pub(super) ctx: &'a dyn ResolveCtx,
    pub(super) samples: Vec<Vec<u8>>,
    pub(super) halt: &'a Halt,
    /// The BD+ files could not be read: not tried again.
    pub(super) bdplus_unreadable: Cell<bool>,
}

impl Lookup<'_> {
    pub(super) fn run(&self) -> Step<(Vec<UnitKey>, DecodeReachability)> {
        let opened = match self.known_id() {
            Some(id) => Opened {
                id,
                need: vec!["samples".into()],
                later: Vec::new(),
            },
            None => {
                let (kind, disc_hash) = (self.kind, self.disc_hash.clone());
                let asked = self.start(move |e, halt| open(e, kind, &disc_hash, halt))?;
                self.finish(&asked)?
            }
        };
        self.give(&opened.id, &opened.need, false)?;
        let answer = self.ask(&opened.id);
        if answer.is_ok() {
            self.remember(&opened.id);
        }
        // "Whatever the answer was": a Stop or a cut connection is none.
        if !matches!(answer, Err((_, None | Some(DecodeReachability::Transport)))) {
            self.send_later(&opened)?;
        }
        answer
    }

    // An id this source got for the disc a short time ago. It is taken out, so that one which
    // leads to a failure is not used again.
    fn known_id(&self) -> Option<String> {
        let mut known = lock(&self.source.known);
        let (id, since) = known.remove(&(self.kind, self.disc_hash.clone()))?;
        (since.elapsed() < ID_LIFETIME).then_some(id)
    }

    fn remember(&self, id: &str) {
        let of = (self.kind, self.disc_hash.clone());
        let mut known = lock(&self.source.known);
        known.insert(of, (id.to_owned(), Instant::now()));
    }

    // Asks for the keys, and once more after sending what a 409 says is missing.
    fn ask(&self, id: &str) -> Step<(Vec<UnitKey>, DecodeReachability)> {
        let ask = || {
            let (kind, id) = (self.kind, id.to_owned());
            self.finish(&self.start(move |e, halt| ask_keys(e, kind, &id, halt))?)
        };
        let mut answer = ask()?;
        if let Keys::Missing(names) = &answer {
            self.give(id, names, true)?;
            answer = ask()?;
        }
        match answer {
            Keys::Given(keys) => Ok((keys, DecodeReachability::Status(200))),
            Keys::Missing(_) => Err((
                unreadable("it says again that something was not sent"),
                Some(DecodeReachability::Status(409)),
            )),
        }
    }

    // Sends `names`, several at once within the host's limit, and waits for all of them. What
    // the disc has but cannot be read is left out; only when the service `insists` on it is its
    // body empty.
    fn give(&self, id: &str, names: &[String], insists: bool) -> Step<()> {
        let mut uploads = Vec::new();
        for name in names {
            let body = match self.part(name).map_err(|e| (e, None))? {
                Some(body) => body,
                None if insists => Vec::new().into(),
                None => continue,
            };
            // So that `later` does not send it again.
            take_up(&self.source.service.base_url, &self.disc_hash, name);
            let (id, name) = (id.to_owned(), name.clone());
            uploads.push(self.start(move |e, halt| put(e, &id, &name, body, halt))?);
        }
        let mut result = Ok(());
        for upload in &uploads {
            let given = self.finish(upload);
            if matches!(given, Ok(Given::Unreadable)) {
                self.bdplus_unreadable.set(true);
            }
            result = result.and(given.map(drop));
            halt::check(self.halt).map_err(|e| (e, None))?;
        }
        result
    }

    // The body of `name`, empty for what the disc does not have and for an unknown name.
    // `None`: it has it, but it cannot be read.
    fn part(&self, name: &str) -> Result<Option<Upload>, Error> {
        let bytes = match name {
            "samples" => self.samples.concat(),
            "key_file" => self.ctx.unit_key_ro().to_vec(),
            // A scan reads 64 MiB of an MKB at most, the protocol's limit.
            "mkb" => self.ctx.mkb().to_vec(),
            "volume_id" => self.ctx.vid().map(|v| v.0.to_vec()).unwrap_or_default(),
            "bdplus" if self.bdplus_unreadable.get() => return Ok(None),
            "bdplus" => match self.ctx.bdplus_files().map(tar) {
                Ok(Some(tar)) => return Ok(Some(tar)),
                Err(Error::Halted) => return Err(Error::Halted),
                failed => {
                    self.bdplus_unreadable.set(true);
                    log_unreadable(failed.err());
                    return Ok(None);
                }
            },
            _ => {
                tracing::info!(
                    target: "freemkv::keysource",
                    name,
                    "the key service asks for something this version does not know"
                );
                Vec::new()
            }
        };
        Ok(Some(bytes.into()))
    }

    // Gets what `later` names now, while nothing else reads the disc, and sends it in the
    // background. Only a Stop is an error.
    fn send_later(&self, opened: &Opened) -> Step<()> {
        let base_url = &self.source.service.base_url;
        let mut bodies = Vec::new();
        for name in &opened.later {
            if !take_up(base_url, &self.disc_hash, name) {
                continue;
            }
            match self.part(name) {
                Ok(Some(body)) => bodies.push((name.clone(), body)),
                other => {
                    give_up(base_url, &self.disc_hash, name);
                    other.map_err(|e| (e, None))?;
                }
            }
        }
        if !bodies.is_empty() {
            let (endpoint, disc_hash) = (self.source.service.clone(), self.disc_hash.clone());
            send_in_background(endpoint, disc_hash, opened.id.clone(), bodies);
        }
        Ok(())
    }

    // Starts one request on a worker, in one of the host's slots.
    fn start<T: Send + 'static>(
        &self,
        request: impl FnOnce(&Endpoint, &Halt) -> Step<T> + Send + 'static,
    ) -> Step<mpsc::Receiver<Step<T>>> {
        let endpoint = self.source.service.clone();
        let (halt, progress) = (self.halt.clone(), self.ctx.progress());
        start_worker(&slot_host(&endpoint.base_url), self.halt, move || {
            // §2.1 bullet 3: "The K1 worker holds busy() while a key-service call is
            // in flight", also past a Stop the caller already gave up on.
            let _busy = progress.as_ref().map(|p| p.busy());
            ACTIVE_QUERY_PROGRESS.set(progress.clone());
            request(&endpoint, &halt)
        })
        .map_err(|e| (e, None))
    }

    fn finish<T>(&self, answer: &mpsc::Receiver<Step<T>>) -> Step<T> {
        worker_answer(answer, self.halt).map_err(|e| (e, None))?
    }
}

/// The disc hash as the protocol has it, 40 hex digits; `None` for anything else.
pub(super) fn protocol_hash(disc_hash: &str) -> Option<String> {
    let hex = disc_hash.strip_prefix("0x").unwrap_or(disc_hash);
    exact_hex::<20>(hex).map(|_| hex.to_ascii_lowercase())
}

// What `read` makes of an answer, with the reachability when that is a failure.
fn step<T>(
    sent: Result<Sent, Error>,
    read: impl FnOnce(ureq::http::Response<ureq::Body>) -> Result<T, Error>,
) -> Step<T> {
    let status = sent.as_ref().ok().and_then(http_status);
    // §2.7, T29: "bumps it ... at answer": this IS the answer.
    sent.inspect(|_| bump_active_progress())
        .and_then(|s| s.map_err(|e| send_failure(&e)))
        .and_then(read)
        .map_err(|e| {
            let reachability = reachability(status, Some(&e));
            (e, reachability)
        })
}

// `POST /v1/disc`: what does the service need for this disc?
pub(super) fn open(
    endpoint: &Endpoint,
    kind: KeyKind,
    disc_hash: &str,
    halt: &Halt,
) -> Step<Opened> {
    let body = serde_json::json!({ "disc_hash": disc_hash, "type": kind.name() }).to_string();
    let (path, body) = ("/v1/disc", Payload::Json(&body));
    step(
        endpoint.request(path, path, body, || !halt::is_set(halt)),
        |resp| read_opened(resp, !endpoint.secret.is_empty()),
    )
}

pub(super) fn read_opened(
    mut resp: ureq::http::Response<ureq::Body>,
    has_token: bool,
) -> Result<Opened, Error> {
    let body = match resp.status().as_u16() {
        200 => read_capped(&mut resp, MAX_RESPONSE_BYTES)?,
        404 => {
            tracing::warn!(
                target: "freemkv::keysource",
                phase = "keyserver_request",
                path = WIRE.get().path,
                http_status = 404,
                has_token,
                "the key service does not accept the token, or gives no keys: a missing, wrong \
                 or expired token is the likely reason"
            );
            return Err(Error::KeyServiceUnauthorized);
        }
        status => return Err(http_failure(status)),
    };
    let opened = parse_opened(body.as_deref().unwrap_or_default()).map_err(unreadable)?;
    tracing::info!(
        target: "freemkv::keysource",
        phase = "keyserver_request",
        need = ?opened.need,
        later = ?opened.later,
        "the key service said what it needs"
    );
    Ok(opened)
}

// `PUT /v1/disc/<id>/<name>`: here it is.
pub(super) fn put(
    endpoint: &Endpoint,
    id: &str,
    name: &str,
    mut body: Upload,
    halt: &Halt,
) -> Step<Given> {
    // The id must not be logged, and a name the service made up need not be.
    let label = match name {
        "samples" => "/v1/disc/<id>/samples",
        "key_file" => "/v1/disc/<id>/key_file",
        "mkb" => "/v1/disc/<id>/mkb",
        "volume_id" => "/v1/disc/<id>/volume_id",
        "bdplus" => "/v1/disc/<id>/bdplus",
        _ => "/v1/disc/<id>/<unknown name>",
    };
    let path = format!("/v1/disc/{id}/{name}");
    let payload = Payload::Upload(&mut body);
    let sent = endpoint.request(label, &path, payload, || !halt::is_set(halt));
    if body.broken {
        log_unreadable(None);
        return Ok(Given::Unreadable);
    }
    step(sent, read_taken)
}

fn log_unreadable(err: Option<Error>) {
    tracing::warn!(
        target: "freemkv::keysource",
        error = err.map(tracing::field::display),
        "the disc's BD+ files cannot be read whole, so they are not sent to the key service; a \
         later scan can send them"
    );
}

pub(super) fn read_taken(resp: ureq::http::Response<ureq::Body>) -> Result<Given, Error> {
    match resp.status().as_u16() {
        204 => Ok(Given::Taken),
        404 => {
            tracing::info!(
                target: "freemkv::keysource",
                phase = "keyserver_request",
                path = WIRE.get().path,
                http_status = 404,
                "the key service did not take what it asked for"
            );
            Ok(Given::NotTaken)
        }
        status => Err(http_failure(status)),
    }
}

// `GET /v1/disc/<id>/keys`: may I have the keys? SECURITY: never log the body, nor an error of
// the JSON parser, which quotes it.
pub(super) fn ask_keys(endpoint: &Endpoint, kind: KeyKind, id: &str, halt: &Halt) -> Step<Keys> {
    let label = "/v1/disc/<id>/keys";
    let path = format!("/v1/disc/{id}/keys");
    step(
        endpoint.request(label, &path, Payload::None, || !halt::is_set(halt)),
        |resp| read_keys(resp, kind),
    )
}

pub(super) fn read_keys(
    mut resp: ureq::http::Response<ureq::Body>,
    kind: KeyKind,
) -> Result<Keys, Error> {
    let status = resp.status().as_u16();
    let answer = match status {
        200 | 409 => match read_capped(&mut resp, MAX_RESPONSE_BYTES)? {
            Some(body) if status == 200 => parse_keys(&body, kind).map(Keys::Given),
            Some(body) => parse_missing(&body).map(Keys::Missing),
            None => Err("it is longer than 1 MiB"),
        },
        404 => Ok(Keys::Given(Vec::new())),
        _ => return Err(http_failure(status)),
    }
    .map_err(unreadable)?;
    let (keys, missing) = match &answer {
        Keys::Given(keys) => (keys.len(), &[][..]),
        Keys::Missing(names) => (0, &names[..]),
    };
    tracing::info!(
        target: "freemkv::keysource",
        phase = "keyserver_request",
        http_status = status,
        kind = kind.name(),
        keys,
        ?missing,
        elapsed_ms = WIRE.get().elapsed_ms(),
        "{}",
        match &answer {
            Keys::Missing(_) => "the key service needs something that was not sent",
            Keys::Given(keys) if keys.is_empty() => "the key service has no key for this disc",
            Keys::Given(_) => "the key service gave keys",
        }
    );
    Ok(answer)
}

// Logs what is wrong with an answer, and returns its error.
fn unreadable(problem: &'static str) -> Error {
    let err = Error::KeyServiceBadReply;
    tracing::warn!(
        target: "freemkv::keysource",
        phase = "keyserver_request",
        path = WIRE.get().path,
        error = %err,
        problem,
        "the key service's answer cannot be read, so none of it is used"
    );
    err
}

// The answer to `POST /v1/disc`, or what is wrong with it. The id and the names go into the
// path of a request, so they are held to what the protocol says of them.
pub(super) fn parse_opened(body: &[u8]) -> Result<Opened, &'static str> {
    let json: serde_json::Value =
        serde_json::from_slice(body).map_err(|_| "it is not JSON of at most 1 MiB")?;
    let id = json.get("id").and_then(|id| id.as_str());
    let good =
        |id: &&str| (16..=64).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_alphanumeric());
    Ok(Opened {
        id: id
            .filter(good)
            .ok_or("its id is not 16 to 64 letters and digits")?
            .to_owned(),
        need: names(&json, "need")?,
        later: names(&json, "later")?,
    })
}

// The body of a 409.
pub(super) fn parse_missing(body: &[u8]) -> Result<Vec<String>, &'static str> {
    let json = serde_json::from_slice(body).map_err(|_| "it is a 409 and not JSON")?;
    let missing = names(&json, "need")?;
    if missing.is_empty() {
        return Err("it is a 409 and does not say what is missing");
    }
    Ok(missing)
}

// The names in the list `field`, each once; none when there is no such list.
fn names(json: &serde_json::Value, field: &str) -> Result<Vec<String>, &'static str> {
    let list = match json.get(field) {
        None | Some(serde_json::Value::Null) => return Ok(Vec::new()),
        Some(list) => list.as_array().ok_or("its names are not a list")?,
    };
    if list.len() > MAX_NAMES {
        return Err("it has too many names");
    }
    let mut names: Vec<String> = Vec::new();
    for name in list {
        let name = name
            .as_str()
            .filter(|n| is_path_part(n))
            .ok_or("it has a name that cannot be part of a path")?;
        if !names.iter().any(|n| n == name) {
            names.push(name.to_owned());
        }
    }
    Ok(names)
}

// Whether `name` is one harmless part of a path: no `/`, no `..`, nothing to escape.
fn is_path_part(name: &str) -> bool {
    (1..=MAX_NAME_CHARS).contains(&name.len())
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

// The keys in an answer, or what is wrong with it. Nothing is skipped: a caller takes the set
// for complete.
fn parse_keys(body: &[u8], kind: KeyKind) -> Result<Vec<UnitKey>, &'static str> {
    let json: serde_json::Value = serde_json::from_slice(body).map_err(|_| "it is not JSON")?;
    let list = json.get("keys").and_then(|k| k.as_array());
    let mut keys = Vec::new();
    for (at, entry) in (0..).zip(list.ok_or("it has no list of keys")?) {
        let idx = match kind {
            KeyKind::Unit => at,
            KeyKind::Segment => entry
                .get("index")
                .and_then(|i| u32::try_from(i.as_u64()?).ok()?.checked_sub(1))
                .ok_or("a segment key has no index from 1 on")?,
        };
        let key = hex_field::<16>(entry, "key").ok_or("a key is not 32 hex digits")?;
        keys.push(UnitKey::new(idx, key));
    }
    keys.sort_by_key(|k| k.idx);
    if (0..).zip(&keys).any(|(at, k)| k.idx != at) {
        return Err("the indexes of the segment keys have a gap or a repeat");
    }
    Ok(keys)
}

/// `files` as a tar without folders (POSIX ustar), which is empty when there are none. `None`:
/// it would be too large, or a name does not fit.
pub(super) fn tar(files: Vec<DiscFile>) -> Option<Upload> {
    const BLOCK: u64 = 512;
    if files.is_empty() {
        return Some(Vec::new().into());
    }
    let zeros = |n: u64| -> Part { (n, Box::new(io::repeat(0))) };
    let mut parts: VecDeque<Part> = VecDeque::new();
    for file in files {
        let (name, bytes) = (file.name.as_bytes(), file.bytes);
        if name.len() > 100 || name.contains(&b'/') || name.contains(&0) || bytes > MAX_BDPLUS_BYTES
        {
            return None;
        }
        let mut header = [0u8; BLOCK as usize];
        let mut field = |at: usize, text: &[u8]| header[at..at + text.len()].copy_from_slice(text);
        field(0, name);
        field(100, b"0000644\0"); // mode
        field(108, b"0000000\0"); // owner
        field(116, b"0000000\0"); // group
        field(124, format!("{bytes:011o}\0").as_bytes());
        field(136, b"00000000000\0"); // time
        field(148, b"        "); // the checksum is taken with spaces in its place
        field(156, b"0"); // a file
        field(257, b"ustar\x0000");
        let sum: u32 = header.iter().map(|&b| u32::from(b)).sum();
        header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        parts.push_back((BLOCK, Box::new(Cursor::new(header))));
        parts.push_back((bytes, file.data));
        parts.push_back(zeros(bytes.next_multiple_of(BLOCK) - bytes));
    }
    // Two empty blocks end it.
    parts.push_back(zeros(2 * BLOCK));
    Some(Upload::new(parts)).filter(|tar| tar.bytes <= MAX_BDPLUS_BYTES)
}

// One upload nobody waits for, and whether the service took it. It leaves one debug line,
// whatever becomes of it.
pub(super) fn send_one_later(endpoint: &Endpoint, id: &str, name: &str, body: Upload) -> bool {
    let halt = Halt::default();
    let Ok(_slot) = acquire_query_slot(&slot_host(&endpoint.base_url), &halt) else {
        return false;
    };
    let (start, bytes) = (Instant::now(), body.bytes);
    let sent = tracing::dispatcher::with_default(&tracing::Dispatch::none(), || {
        put(endpoint, id, name, body, &halt)
    });
    let given = sent.as_ref().ok();
    tracing::debug!(
        target: "freemkv::keysource",
        name,
        bytes,
        ?given,
        error = sent.as_ref().err().map(|(e, _)| tracing::field::display(e)),
        elapsed_ms = start.elapsed().as_millis() as u64,
        "sent the key service what it asked for afterwards, or tried to"
    );
    given == Some(&Given::Taken)
}

// Sends `bodies` on a thread nobody waits for: no Stop, no progress, and it ends with the
// program. One disc at a time, however long that takes, so that the lookups of other discs
// always have the host's other slots.
fn send_in_background(
    endpoint: Endpoint,
    disc_hash: String,
    id: String,
    bodies: Vec<(String, Upload)>,
) {
    static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
    let spawned = std::thread::Builder::new()
        .name("keysource-later".into())
        .spawn(move || {
            let _turn = lock(&ONE_AT_A_TIME);
            for (name, body) in bodies {
                if !send_one_later(&endpoint, &id, &name, body) {
                    give_up(&endpoint.base_url, &disc_hash, &name);
                }
            }
        });
    if spawned.is_err() {
        tracing::debug!(
            target: "freemkv::keysource",
            "could not start the thread that sends what the key service asked for afterwards"
        );
    }
}
