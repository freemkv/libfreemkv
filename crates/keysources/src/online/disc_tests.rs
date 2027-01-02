//! The exchange about one disc, with a key service on loopback that follows PROTOCOL.md.

use super::super::disc::{
    Given, MAX_BDPLUS_BYTES, MAX_NAMES, open, parse_missing, parse_opened, put, read_opened,
    read_taken, send_one_later, tar,
};
use super::*;
use std::collections::BTreeSet;
use std::io::Cursor;

// ── The examples of `tests/protocol` ───────────────────────────────────

/// An example for those who write a service. The client is tested with the same file.
fn example(name: &str) -> &'static str {
    std::str::from_utf8(example_bytes(name)).expect("UTF-8")
}

fn example_bytes(name: &str) -> &'static [u8] {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/protocol/").to_owned() + name;
    let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
    bytes.leak()
}

/// The disc of the examples.
struct ExampleDisc {
    hash: String,
    samples: &'static [u8],
}

impl ExampleDisc {
    fn of(request: &str, samples: &'static [u8]) -> Self {
        let request: serde_json::Value = serde_json::from_str(request).expect("JSON");
        let hash = request["disc_hash"].as_str().expect("a disc hash");
        Self {
            hash: format!("0x{}", hash.to_uppercase()),
            samples,
        }
    }
}

impl ResolveCtx for ExampleDisc {
    fn disc_hash(&self) -> &str {
        &self.hash
    }
    fn vid(&self) -> Option<aacs::types::Vid> {
        let vid = example_bytes("volume_id.bin").try_into().expect("16 bytes");
        Some(aacs::types::Vid(vid))
    }
    fn mkb(&self) -> &[u8] {
        example_bytes("mkb.bin")
    }
    fn enc_title_keys(&self) -> &[[u8; 16]] {
        &[]
    }
    fn samples(&self, n: usize) -> Vec<Vec<u8>> {
        let samples = self.samples.chunks(6144).take(n);
        samples.map(<[u8]>::to_vec).collect()
    }
    fn unit_key_ro(&self) -> &[u8] {
        example_bytes("key_file.bin")
    }
    fn bdplus_files(&self) -> Result<Vec<DiscFile>, Error> {
        Ok(disc_files(files_in(example_bytes("bdplus.tar"))))
    }
}

/// Files by name and bytes.
type Files = Vec<(String, Vec<u8>)>;

fn disc_files(files: Files) -> Vec<DiscFile> {
    let file = |(name, data): (String, Vec<u8>)| DiscFile {
        name,
        bytes: data.len() as u64,
        data: Box::new(Cursor::new(data)),
    };
    files.into_iter().map(file).collect()
}

// The files in a tar, read as any other program does.
fn files_in(tar: &[u8]) -> Files {
    let text = |b: &[u8]| {
        let end = b.iter().position(|&c| c == 0).unwrap_or(b.len());
        String::from_utf8(b[..end].to_vec()).expect("text")
    };
    let mut files = Vec::new();
    let mut rest = tar;
    while rest.first().is_some_and(|&b| b != 0) {
        let size = usize::from_str_radix(&text(&rest[124..136]), 8).expect("octal");
        files.push((text(&rest[..100]), rest[512..512 + size].to_vec()));
        rest = &rest[512 + size.next_multiple_of(512)..];
    }
    files
}

// The client sends each example, understands each answer, and the first key opens every sample.
// So the files are right, and a service can be tested with them.
#[test]
fn the_client_sends_the_examples_and_reads_the_example_answers() {
    for (kind, host, request, samples, answer) in [
        (
            KeyKind::Unit,
            "example-unit.test",
            example("unit-request.json"),
            example_bytes("unit-samples.bin"),
            example("unit-answer.json"),
        ),
        (
            KeyKind::Segment,
            "example-segment.test",
            example("segment-request.json"),
            example_bytes("segment-samples.bin"),
            example("segment-answer.json"),
        ),
    ] {
        let disc = ExampleDisc::of(request, samples);
        let (addr, seen) = key_service(move |r| match r.method() {
            "POST" => (200, example("disc-answer.json").into()),
            "PUT" => (204, String::new()),
            _ => (200, answer.into()),
        });
        let src = source_at(host, addr);
        let keys = keys_of(&src, kind, &disc).expect("keys");

        let sample_list = disc.samples(64);
        assert_eq!(sample_list.len(), MIN_SAMPLE_UNITS);
        for sample in &sample_list {
            let opened = |key: &[u8; 16]| {
                let mut unit = sample.clone();
                aacs::content::UnitCipher::new(key).decrypt(&mut unit);
                unit.chunks(192).all(|packet| packet[4] == 0x47)
            };
            assert!(opened(&keys[0].key) && !opened(&keys[1].key));
        }
        assert_eq!(keys.iter().map(|k| k.idx).collect::<Vec<_>>(), [0, 1]);

        // What `later` names comes too, after the answer.
        let all = || count(&seen) == 7;
        assert!(
            eventually(Duration::from_secs(5), all),
            "{:?}",
            asked(&seen)
        );
        let order = asked(&seen);
        assert_eq!(order[0], "POST /v1/disc");
        assert_eq!(order[5], "GET /v1/disc/<id>/keys");
        assert_eq!(order[6], "PUT /v1/disc/<id>/bdplus");
        let sent: Vec<Request> = lock(&seen).clone();
        let json = |body: &[u8]| serde_json::from_slice::<serde_json::Value>(body).expect("JSON");
        assert_eq!(json(&sent[0].body), json(request.as_bytes()));
        for (name, want) in [
            ("samples", samples),
            ("key_file", example_bytes("key_file.bin")),
            ("mkb", example_bytes("mkb.bin")),
            ("volume_id", example_bytes("volume_id.bin")),
            ("bdplus", example_bytes("bdplus.tar")),
        ] {
            let put = format!("PUT /v1/disc/<id>/{name}");
            let got: Vec<_> = sent.iter().filter(|r| r.asked() == put).collect();
            assert_eq!(got.len(), 1, "{name}");
            assert!(got[0].body == want, "{name} differs");
        }
    }
}

#[test]
fn the_client_reads_the_other_example_answers() {
    let sent = Ok(reply(200, example("host-cert-answer.json")));
    let cert = interpret_host_cert(sent).expect("an answer");
    assert_eq!(cert.expect("a certificate").certificate[..4], [2, 0, 0, 92]);

    let missing = read_keys(reply(409, example("missing-answer.json")), KeyKind::Unit);
    assert_eq!(missing.expect("a 409"), Keys::Missing(vec!["mkb".into()]));
}

// ── openapi.json ───────────────────────────────────────────────────────

// The fields of `value` are those of `schema`: all it requires, and none it does not know.
fn assert_fields(api: &serde_json::Value, schema: &serde_json::Value, value: &serde_json::Value) {
    if let Some(name) = schema["$ref"].as_str() {
        let target = api
            .pointer(&name[1..])
            .unwrap_or_else(|| panic!("no {name}"));
        return assert_fields(api, target, value);
    }
    let kind = &schema["type"];
    match kind.as_str().or(kind[0].as_str()) {
        Some("object") => {
            let value = value.as_object().expect("an object");
            for field in schema["required"].as_array().into_iter().flatten() {
                let field = field.as_str().expect("a name");
                assert!(value.contains_key(field), "{field} is missing in {value:?}");
            }
            for (field, value) in value {
                let schema = &schema["properties"][field];
                assert!(!schema.is_null(), "the schema does not know {field}");
                assert_fields(api, schema, value);
            }
        }
        Some("array") => {
            for value in value.as_array().expect("an array") {
                assert_fields(api, &schema["items"], value);
            }
        }
        Some("integer") => assert!(value.is_u64(), "{value}"),
        Some("string") => assert!(value.is_string(), "{value}"),
        other => panic!("{other:?} is no type used here"),
    }
}

// PROTOCOL.md is the text that counts. This keeps its description for tools true to the client.
#[test]
fn openapi_json_describes_what_the_client_sends_and_accepts() {
    const JSON: &str = "application/json";
    let api: serde_json::Value =
        serde_json::from_str(include_str!("../../openapi.json")).expect("JSON");
    let json = |text: &str| serde_json::from_str::<serde_json::Value>(text).expect("JSON");

    // The requests of one lookup, one connection test and one scan.
    let (addr, seen) = key_service(|r| match r.method() {
        "POST" => (200, example("disc-answer.json").into()),
        _ => (404, String::new()),
    });
    let src = cert_source("openapi.test", addr);
    assert_eq!(ask(&src, &ctx_with_mkb(0)), Ok(0));
    let _ = src.check_service();
    assert!(scan_cert(&src).is_none());
    let sent: BTreeSet<String> = asked(&seen)
        .iter()
        .map(|line| match line.split_once("<id>/") {
            Some((put, name)) if put.starts_with("PUT") && name != "keys" => {
                format!("{put}{{id}}/{{name}}")
            }
            _ => line.replace("<id>", "{id}"),
        })
        .collect();
    let described: BTreeSet<String> = api["paths"]
        .as_object()
        .expect("paths")
        .iter()
        .flat_map(|(path, item)| {
            let methods = item.as_object().expect("methods").keys();
            methods.map(move |m| format!("{} {path}", m.to_uppercase()))
        })
        .collect();
    assert_eq!(described, sent);

    // A status is described if, and only if, the client has a meaning for it.
    type Read = fn(u16) -> Result<(), Error>;
    let reads: [(&str, &str, Read); 5] = [
        ("/v1/status", "get", |s| {
            interpret_status(Ok(reply(s, ""))).map(drop)
        }),
        ("/v1/disc", "post", |s| {
            read_opened(reply(s, example("disc-answer.json")), true).map(drop)
        }),
        ("/v1/disc/{id}/{name}", "put", |s| {
            read_taken(reply(s, "")).map(drop)
        }),
        ("/v1/disc/{id}/keys", "get", |s| {
            let body = match s {
                409 => example("missing-answer.json"),
                _ => example("unit-answer.json"),
            };
            read_keys(reply(s, body), KeyKind::Unit).map(drop)
        }),
        ("/v1/host-cert", "get", |s| {
            interpret_host_cert(Ok(reply(s, example("host-cert-answer.json")))).map(drop)
        }),
    ];
    for (path, method, read) in reads {
        let answers = &api["paths"][path][method]["responses"];
        for status in 200..600 {
            let of_class = format!("{}XX", status / 100);
            let described =
                answers.get(status.to_string()).is_some() || answers.get(of_class).is_some();
            let wrong_address = matches!(read(status), Err(Error::KeyServiceBadReply));
            assert_eq!(described, !wrong_address, "{method} {path}: {status}");
        }
    }

    let request = &api["paths"]["/v1/disc"]["post"]["requestBody"]["content"][JSON]["schema"];
    for example in [
        example("unit-request.json"),
        example("segment-request.json"),
    ] {
        assert_fields(&api, request, &json(example));
    }
    for (path, method, status, example) in [
        ("/v1/disc", "post", "200", example("disc-answer.json")),
        (
            "/v1/disc/{id}/keys",
            "get",
            "200",
            example("unit-answer.json"),
        ),
        (
            "/v1/disc/{id}/keys",
            "get",
            "200",
            example("segment-answer.json"),
        ),
        (
            "/v1/disc/{id}/keys",
            "get",
            "409",
            example("missing-answer.json"),
        ),
        (
            "/v1/host-cert",
            "get",
            "200",
            example("host-cert-answer.json"),
        ),
    ] {
        let answer = &api["paths"][path][method]["responses"][status];
        assert_fields(&api, &answer["content"][JSON]["schema"], &json(example));
    }
    let names = &api["components"]["schemas"]["Names"];
    assert_eq!(names["maxItems"], MAX_NAMES);
}

// ── What is sent, and when ─────────────────────────────────────────────

type Names = &'static [&'static str];

// A service that needs `need`, would like `later`, answers the request for the keys with
// `keys`, and an upload, by its name, with `put`.
fn service_that(
    need: Names,
    later: Names,
    keys: (u16, &'static str),
    put: impl Fn(&str) -> u16 + Send + Sync + 'static,
) -> (SocketAddr, Seen) {
    key_service(move |r| match r.method() {
        "POST" => (200, opened(need, later)),
        "PUT" => (put(r.asked().rsplit('/').next().unwrap()), String::new()),
        _ => (keys.0, keys.1.into()),
    })
}

// One that takes each upload.
fn service(need: Names, later: Names, keys: (u16, &'static str)) -> (SocketAddr, Seen) {
    service_that(need, later, keys, |_| 204)
}

fn bodies_of(seen: &Seen, name: &str) -> Vec<Vec<u8>> {
    let put = format!("PUT /v1/disc/<id>/{name}");
    let seen = lock(seen);
    let of_name = seen.iter().filter(|r| r.asked() == put);
    of_name.map(|r| r.body.clone()).collect()
}

const KEYS: &str = r#"{"keys":[{"key":"00112233445566778899aabbccddeeff"}]}"#;

#[test]
fn only_what_the_service_needs_is_read_and_sent() {
    let (addr, seen) = service(&["samples"], &[], (200, KEYS));
    let src = source_at("only-needed.test", addr);
    assert_eq!(ask(&src, &Unread(None)), Ok(1));
    assert_eq!(
        asked(&seen),
        [
            "POST /v1/disc",
            "PUT /v1/disc/<id>/samples",
            "GET /v1/disc/<id>/keys"
        ]
    );
    // 64 samples at most.
    assert_eq!(bodies_of(&seen, "samples")[0].len(), 64 * 6144);
}

#[test]
fn what_the_disc_does_not_have_and_an_unknown_name_get_an_empty_body() {
    let need = &["key_file", "mkb", "volume_id", "bdplus", "x-new_thing.2"];
    let (addr, seen) = service(need, &[], (200, KEYS));
    let src = source_at("empty.test", addr);
    let disc = GuardCtx {
        key_file: b"",
        ..Default::default()
    };
    assert_eq!(ask(&src, &disc), Ok(1));
    for name in need {
        assert_eq!(bodies_of(&seen, name), [Vec::<u8>::new()], "{name}");
    }
}

#[test]
fn every_request_carries_the_token_and_the_type_of_its_body() {
    for (host, token) in [("headers.test", "s3cr3t"), ("no-token.test", "")] {
        let (addr, seen) = service(&["samples", "mkb"], &[], (404, ""));
        let mut src = source_at(host, addr);
        src.service.secret = token.into();
        assert_eq!(ask(&src, &ctx_with_mkb(0)), Ok(0));
        let _ = src.check_service();
        let seen = lock(&seen);
        assert_eq!(seen.len(), 5);
        for r in seen.iter() {
            let sent = |name| header_values(&r.head, name);
            let (auth, kind) = (sent("authorization"), sent("content-type"));
            match token {
                "" => assert!(auth.is_empty(), "{}", r.head),
                _ => assert_eq!(auth, ["Bearer s3cr3t"], "{}", r.head),
            }
            match r.method() {
                "POST" => assert_eq!(kind, ["application/json"]),
                "PUT" => {
                    assert_eq!(kind, ["application/octet-stream"]);
                    assert_eq!(sent("content-length").len(), 1, "an empty body too");
                }
                _ => assert!(r.body.is_empty() && kind.is_empty()),
            }
        }
    }
}

#[test]
fn uploads_go_at_once_but_never_more_than_four() {
    let now = Arc::new(AtomicUsize::new(0));
    let most = Arc::new(AtomicUsize::new(0));
    let need = &["a", "b", "c", "d", "e", "f", "g", "h"];
    let (count, max) = (now.clone(), most.clone());
    let (addr, _) = key_service(move |r| {
        if r.asked().starts_with("POST") {
            return (200, opened(need, &[]));
        }
        let at_once = count.fetch_add(1, Ordering::SeqCst) + 1;
        max.fetch_max(at_once, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(200));
        count.fetch_sub(1, Ordering::SeqCst);
        match r.asked().starts_with("PUT") {
            true => (204, String::new()),
            false => (200, KEYS.into()),
        }
    });
    let src = source_at("parallel.test", addr);
    assert_eq!(ask(&src, &ctx_with_mkb(0)), Ok(1));
    let most = most.load(Ordering::SeqCst);
    assert!((2..=MAX_THREADS_PER_HOST).contains(&most), "{most}");
}

// ── What an answer leads to ────────────────────────────────────────────

#[test]
fn a_409_gets_what_is_missing_and_one_more_question() {
    for (host, second, want) in [
        ("again-ok.test", (200, KEYS), Ok(1)),
        ("again-no.test", (404, ""), Ok(0)),
        (
            "again-409.test",
            (409, r#"{"need":["mkb"]}"#),
            Err(Error::KeyServiceBadReply),
        ),
    ] {
        let asks = AtomicUsize::new(0);
        let (addr, seen) = key_service(move |r| match r.method() {
            "POST" => (200, opened(&["samples"], &[])),
            "PUT" => (204, String::new()),
            _ if asks.fetch_add(1, Ordering::SeqCst) == 0 => (409, r#"{"need":["mkb"]}"#.into()),
            _ => (second.0, second.1.into()),
        });
        let src = source_at(host, addr);
        assert_eq!(ask(&src, &ctx_with_mkb(3)), want, "{host}");
        assert_eq!(
            asked(&seen),
            [
                "POST /v1/disc",
                "PUT /v1/disc/<id>/samples",
                "GET /v1/disc/<id>/keys",
                "PUT /v1/disc/<id>/mkb",
                "GET /v1/disc/<id>/keys",
            ],
            "{host}"
        );
        assert_eq!(bodies_of(&seen, "mkb"), [vec![0x5a; 3]]);
        assert!(!src.last_failure_was_transport());
    }
}

// The other half of a segment: the caller asks again with other samples.
#[test]
fn other_samples_of_the_same_disc_go_to_the_same_id_without_the_rest() {
    let (addr, seen) = service(&["samples", "mkb"], &[], (404, ""));
    let src = source_at("other-half.test", addr);
    for samples in [8, 9] {
        let half = GuardCtx {
            samples,
            ..Default::default()
        };
        assert!(src.get_fmts_indexes(&half).unwrap().is_empty());
    }
    let sizes: Vec<_> = bodies_of(&seen, "samples").iter().map(Vec::len).collect();
    assert_eq!(sizes, [8 * 16, 9 * 16]);
    assert_eq!(bodies_of(&seen, "mkb").len(), 1);
    let count = |what: &str| asked(&seen).iter().filter(|a| *a == what).count();
    assert_eq!(count("POST /v1/disc"), 1);
    assert_eq!(count("GET /v1/disc/<id>/keys"), 2);
    // Another type of key is another question.
    assert_eq!(ask(&src, &ctx_with_mkb(0)), Ok(0));
    assert_eq!(asked(&seen)[6], "POST /v1/disc");
}

#[test]
fn after_a_failure_the_exchange_starts_anew() {
    let (addr, seen) = service(&["samples"], &[], (503, ""));
    let src = source_at("anew.test", addr);
    for _ in 0..2 {
        assert_eq!(
            ask(&src, &ctx_with_mkb(0)),
            Err(Error::KeyServiceServerError)
        );
    }
    assert_eq!(asked(&seen)[3], "POST /v1/disc");
}

#[test]
fn an_upload_that_is_not_taken_is_no_failure_and_a_fault_is_one() {
    for (host, status, want, requests) in [
        ("put404.test", 404, Ok(1), 3),
        ("put503.test", 503, Err(Error::KeyServiceServerError), 2),
        ("put200.test", 200, Err(Error::KeyServiceBadReply), 2),
    ] {
        let put = move |name: &str| if name == "samples" { status } else { 204 };
        let (addr, seen) = service_that(&["samples"], &["bdplus"], (200, KEYS), put);
        let src = source_at(host, addr);
        assert_eq!(ask(&src, &ctx_with_mkb(0)), want, "{host}");
        let sent = asked(&seen);
        let first = sent.iter().filter(|a| !a.ends_with("bdplus")).count();
        assert_eq!(first, requests, "{host}");
    }
}

// The id and the names go into a path, so what the service made up is not trusted.
#[test]
fn an_id_or_a_name_that_is_not_safe_makes_the_answer_unreadable() {
    let with_id = |id: &str| serde_json::json!({ "id": id }).to_string();
    for id in [&"a".repeat(16), &"Z9".repeat(32)] {
        let opened = parse_opened(with_id(id).as_bytes()).expect("a good id");
        assert!(opened.id == **id && opened.need.is_empty() && opened.later.is_empty());
    }
    for id in [
        "",
        &"a".repeat(15),
        &"a".repeat(65),
        "aaaaaaaa/aaaaaaaa",
        "aaaaaaaa..aaaaaaaa",
        "aaaaaaaa%2faaaaaaaa",
        "aaaaaaaa?aaaaaaaa",
        "aaaaaaaa\r\naaaaaaaa",
        "ééééééééééééééééé",
    ] {
        assert!(parse_opened(with_id(id).as_bytes()).is_err(), "{id:?}");
    }
    for body in ["", "[]", "{}", r#"{"id":7}"#, r#"{"need":["mkb"]}"#] {
        assert!(parse_opened(body.as_bytes()).is_err(), "{body}");
    }

    let with_names = |names: &[&str]| {
        let need = serde_json::json!({ "need": names });
        parse_missing(need.to_string().as_bytes())
    };
    assert_eq!(with_names(&["mkb", "a-b_c.D9", "mkb"]).unwrap().len(), 2);
    for name in [
        "",
        ".",
        "..",
        ".x",
        "a/b",
        "a\\b",
        "a b",
        "a%2fb",
        "a?b",
        "a#b",
        "é",
        "a\n",
        &"n".repeat(65),
    ] {
        assert!(with_names(&["mkb", name]).is_err(), "{name:?}");
        let opened = serde_json::json!({ "id": ID, "later": [name] }).to_string();
        assert!(parse_opened(opened.as_bytes()).is_err(), "{name:?}");
    }
    assert!(with_names(&["mkb"; MAX_NAMES]).is_ok());
    assert!(with_names(&["mkb"; MAX_NAMES + 1]).is_err());
    assert!(with_names(&[]).is_err(), "a 409 that names nothing");
    assert!(parse_missing(br#"{"need":"mkb"}"#).is_err());
    assert!(parse_missing(br#"{"need":[7]}"#).is_err());
}

// ── A Stop, in every step ──────────────────────────────────────────────

#[test]
fn a_stop_ends_every_step_at_once() {
    for (host, silent) in [
        ("stop-disc.test", "POST /v1/disc"),
        ("stop-put.test", "PUT /v1/disc/<id>/mkb"),
        ("stop-keys.test", "GET /v1/disc/<id>/keys"),
    ] {
        let (addr, seen) = key_service(move |r| match r.asked() {
            asked if asked == silent => (0, String::new()),
            asked if asked.starts_with("POST") => (200, opened(&["samples", "mkb"], &["bdplus"])),
            _ => (204, String::new()),
        });
        let src = source_via(host, T_STOP_IDLE, move || Ok(vec![addr]));
        let there = || asked(&seen).iter().any(|a| a == silent);
        ask_and_stop(&src, ctx_with_mkb(1), there);
        assert!(bodies_of(&seen, "bdplus").is_empty(), "{silent}");
    }
}

#[test]
fn a_stop_while_the_bdplus_files_are_read_is_a_stop() {
    let (addr, seen) = service(&["samples"], &["bdplus"], (200, KEYS));
    let src = source_at("stop-read.test", addr);
    let disc = GuardCtx {
        bdplus: || Err(Error::Halted),
        ..Default::default()
    };
    assert_eq!(ask(&src, &disc), Err(Error::Halted));
    assert!(bodies_of(&seen, "bdplus").is_empty());
}

// ── Afterwards: what `later` names ─────────────────────────────────────

fn two_files() -> Files {
    vec![
        ("00000.svm".into(), vec![7; 1000]),
        ("00001.svm".into(), b"short".to_vec()),
    ]
}

fn bdplus_disc() -> GuardCtx {
    GuardCtx {
        bdplus: || Ok(disc_files(two_files())),
        ..Default::default()
    }
}

#[test]
fn the_bdplus_files_are_sent_whatever_the_answer_was() {
    for (host, keys) in [
        ("later-keys.test", (200, KEYS)),
        ("later-none.test", (404, "")),
        ("later-fault.test", (503, "")),
    ] {
        let (addr, seen) = service(&["samples"], &["bdplus"], keys);
        let src = source_at(host, addr);
        let _ = src.get_unit_keys(&bdplus_disc());
        let sent = || bodies_of(&seen, "bdplus").len() == 1;
        assert!(eventually(Duration::from_secs(5), sent), "{host}");
        assert_eq!(
            files_in(&bodies_of(&seen, "bdplus")[0]),
            two_files(),
            "{host}"
        );
    }
}

#[test]
fn a_service_that_needs_the_bdplus_files_gets_them_before_the_question() {
    let (addr, seen) = service(&["bdplus"], &["bdplus"], (200, KEYS));
    let src = source_at("need-bdplus.test", addr);
    assert_eq!(ask(&src, &bdplus_disc()), Ok(1));
    assert_eq!(
        asked(&seen)[1..],
        ["PUT /v1/disc/<id>/bdplus", "GET /v1/disc/<id>/keys"]
    );
    assert_eq!(files_in(&bodies_of(&seen, "bdplus")[0]), two_files());
}

#[test]
fn nobody_waits_for_what_is_sent_afterwards() {
    let put = |name: &str| if name == "bdplus" { 0 } else { 204 };
    let (addr, seen) = service_that(&["samples"], &["bdplus"], (200, KEYS), put);
    let src = source_via("no-wait.test", T_STOP_IDLE, move || Ok(vec![addr]));
    let start = Instant::now();
    assert_eq!(ask(&src, &bdplus_disc()), Ok(1));
    assert!(start.elapsed() < T_STOP_IDLE, "{:?}", start.elapsed());
    let hanging = || bodies_of(&seen, "bdplus").len() == 1;
    assert!(eventually(Duration::from_secs(5), hanging));
    // While it hangs, another lookup goes on.
    assert_eq!(ask(&src, &ctx_with_mkb(0)), Ok(1));
}

// A lookup of both types of key, and the rip after the scan with its own source, all are asked
// for the files again.
#[test]
fn the_bdplus_files_of_a_disc_are_read_and_sent_once() {
    let (addr, seen) = service(&["samples"], &["bdplus"], (404, ""));
    for _ in 0..2 {
        let src = source_at("once.test", addr);
        assert_eq!(ask(&src, &bdplus_disc()), Ok(0));
        assert!(src.get_fmts_indexes(&bdplus_disc()).unwrap().is_empty());
    }
    let sent = || bodies_of(&seen, "bdplus").len();
    assert!(eventually(Duration::from_secs(5), || sent() == 1));
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(sent(), 1);
}

#[test]
fn bdplus_files_that_did_not_arrive_are_sent_by_a_later_scan() {
    let put = |name: &str| if name == "bdplus" { 503 } else { 204 };
    let (addr, seen) = service_that(&["samples"], &["bdplus"], (404, ""), put);
    let sent_again = || {
        let src = source_at("sent-again.test", addr);
        assert_eq!(ask(&src, &bdplus_disc()), Ok(0));
        bodies_of(&seen, "bdplus").len() >= 2
    };
    assert!(eventually(Duration::from_secs(5), sent_again));
}

// "As if it were whole" would spoil what the service has of the disc: a later scan sends it.
#[test]
fn bdplus_files_that_cannot_be_read_are_not_sent() {
    let disc = GuardCtx {
        bdplus: || {
            Err(Error::DiscRead {
                reason: "E6000".into(),
            })
        },
        ..Default::default()
    };
    for (host, need, later) in [
        ("unread-later.test", &["samples"][..], &["bdplus"][..]),
        ("unread-need.test", &["samples", "bdplus"], &[]),
    ] {
        let (addr, seen) = service(need, later, (200, KEYS));
        let src = source_at(host, addr);
        assert_eq!(ask(&src, &disc), Ok(1), "{host}");
        std::thread::sleep(Duration::from_millis(200));
        assert!(bodies_of(&seen, "bdplus").is_empty(), "{host}");
    }
}

// The files of an image are read while they are sent, so a damaged one shows only then. The
// service has the size and misses the end: it cannot take the body for a whole one.
#[test]
fn an_upload_whose_file_turns_out_to_be_unreadable_is_broken_off() {
    let disc = GuardCtx {
        bdplus: || {
            let mut files = disc_files(two_files());
            files[1].bytes += 1;
            Ok(files)
        },
        ..Default::default()
    };
    let (addr, _) = service(&["samples", "bdplus"], &[], (200, KEYS));
    let src = source_at("broken-off.test", addr);
    assert_eq!(ask(&src, &disc), Ok(1));

    let tar = tar(disc.bdplus_files().unwrap()).expect("a tar");
    let given = put(&src.service, ID, "bdplus", tar, &Halt::default());
    assert!(matches!(given, Ok(Given::Unreadable)));
}

// `null` is no list, as if the field was not there.
#[test]
fn a_list_that_is_null_names_nothing() {
    let (addr, seen) = key_service(|r| match r.method() {
        "POST" => (
            200,
            format!(r#"{{"id":"{ID}","need":["samples"],"later":null}}"#),
        ),
        "PUT" => (204, String::new()),
        _ => (200, KEYS.into()),
    });
    let src = source_at("null.test", addr);
    assert_eq!(ask(&src, &bdplus_disc()), Ok(1));
    assert_eq!(asked(&seen).len(), 3);
    let nothing = format!(r#"{{"id":"{ID}","need":null,"later":null}}"#);
    assert!(parse_opened(nothing.as_bytes()).is_ok_and(|o| o.need.is_empty()));
    assert!(parse_missing(br#"{"need":null}"#).is_err());
}

#[test]
fn nothing_is_sent_afterwards_when_the_service_gave_no_answer() {
    let (addr, seen) = service(&["samples"], &["bdplus"], (0, ""));
    let src = source_at("no-answer.test", addr);
    assert!(src.get_unit_keys(&bdplus_disc()).is_err());
    assert!(src.last_failure_was_transport());
    std::thread::sleep(Duration::from_millis(200));
    assert!(bodies_of(&seen, "bdplus").is_empty());
}

// ── The tar ────────────────────────────────────────────────────────────

#[test]
fn the_tar_holds_each_file_byte_for_byte() {
    // Made by another program, with the same fields.
    let example = example_bytes("bdplus.tar");
    let files = files_in(example);
    assert_eq!(files.len(), 2);
    assert!(made_tar(files) == example);

    for size in [0, 1, 511, 512, 513] {
        let files = vec![("a.svm".to_string(), vec![9; size]); 2];
        let made = made_tar(files.clone());
        assert_eq!(files_in(&made), files, "{size}");
        assert_eq!(made.len() % 512, 0);
        assert!(made[made.len() - 1024..].iter().all(|&b| b == 0));
    }
    assert!(made_tar(Vec::new()).is_empty(), "a disc without BD+");
}

fn made_tar(files: Files) -> Vec<u8> {
    let mut upload = tar(disc_files(files)).expect("a tar");
    let (bytes, mut made) = (upload.bytes, Vec::new());
    upload.read_to_end(&mut made).expect("it can be read");
    assert_eq!(bytes, made.len() as u64);
    made
}

#[test]
fn a_tar_that_cannot_be_right_is_not_made() {
    let named = |name: &str| tar(disc_files(vec![(name.to_string(), vec![1])])).is_some();
    assert!(named(&"n".repeat(100)));
    for name in ["BACKUP/00000.svm", "a\0b", &"n".repeat(101)] {
        assert!(!named(name), "{name:?}");
    }
    let mut large = disc_files(vec![("a.svm".into(), Vec::new())]);
    large[0].bytes = MAX_BDPLUS_BYTES;
    assert!(tar(large).is_none());
}

// ── The log ────────────────────────────────────────────────────────────

#[test]
fn the_log_tells_the_two_refusals_apart_and_holds_no_id_token_or_key() {
    let halt = Halt::default();
    let (addr, _) = service(&["samples"], &["bdplus"], (200, KEYS));
    let good = source_at("log-good.test", addr).service;
    let (addr, _) = key_service(|_| (404, String::new()));
    let bad = source_at("log-bad.test", addr).service;

    let hash = "00112233445566778899aabbccddeeff00112233";
    let refused = log_of(|| {
        assert!(open(&bad, KeyKind::Unit, hash, &halt).is_err());
    });
    assert!(refused.contains("does not accept the token"), "{refused}");
    let no_key = log_of(|| {
        assert!(ask_keys(&bad, KeyKind::Unit, ID, &halt).is_ok());
    });
    assert!(no_key.contains("no key for this disc"), "{no_key}");
    let rest = log_of(|| {
        assert!(open(&good, KeyKind::Unit, hash, &halt).is_ok());
        let body = || vec![1, 2, 3].into();
        assert!(put(&good, ID, "samples", body(), &halt).is_ok_and(|g| g == Given::Taken));
        assert!(put(&bad, ID, "mkb", body(), &halt).is_ok_and(|g| g == Given::NotTaken));
        assert!(ask_keys(&good, KeyKind::Unit, ID, &halt).is_ok());
    });
    assert!(rest.contains("/v1/disc/<id>/samples"), "{rest}");
    let log = refused + &no_key + &rest;
    // The key as text, and as the numbers a debug-printed array shows.
    for secret in [
        ID,
        "s3cr3t",
        "00112233445566778899aabbccddeeff\"",
        "17, 34, 51",
    ] {
        assert!(!log.contains(secret), "the log holds a secret: {log}");
    }
}

#[test]
fn a_failed_upload_afterwards_is_one_debug_line() {
    let down = source_at("log-later.test", REFUSED).service;
    let log = log_of(|| {
        assert!(!send_one_later(&down, ID, "bdplus", vec![1, 2, 3].into()));
    });
    let lines: Vec<_> = log.lines().filter(|l| !l.is_empty()).collect();
    assert_eq!(lines.len(), 1, "{log}");
    assert!(lines[0].starts_with("DEBUG") && lines[0].contains("error=the connection"));
    assert!(!log.contains(ID), "{log}");
}
