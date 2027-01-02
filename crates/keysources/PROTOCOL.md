# The key service protocol, version 1

`OnlineSource` can ask any service that follows this page. freemkv names no service of its
own: the user enters an address and, if the service wants one, a token. This page is what the
client sends and accepts. How a service finds a key is its own business.

## Basics

- The user enters a base address, such as `https://keys.example` or
  `https://example.org/my-keys`. The paths below are added to it. It has no `?` or `#`. A `/` at
  its end is dropped, and so is `/decode`, with which addresses ended before version 1.
- HTTPS only. Redirects are not followed. HTTP proxies are not used.
- With a token, every request has `Authorization: Bearer <token>`.
- The body of a request is JSON, with `Content-Type: application/json`, unless this page says
  otherwise.
- Hashes, keys and certificates in JSON are hex without `0x`.
- Ignore fields you do not know. The client does the same.
- [tests/protocol](tests/protocol) has an example of every request and answer, to test a service
  with.
- [openapi.json](openapi.json) describes the requests and answers for tools. This page wins.

| Request | Purpose | Answer |
|---|---|---|
| `GET /v1/status` | Test the address and the token | 204 |
| `POST /v1/disc` | What the service needs for a disc | 200 and JSON |
| `PUT /v1/disc/<id>/<name>` | Give it that | 204 |
| `GET /v1/disc/<id>/keys` | The keys of the disc | 200 and JSON |
| `GET /v1/host-cert` | A host certificate (optional) | 200 and JSON |

## Saying no

**404 with an empty body is the answer to everything a service does not serve**: no key for
this disc, a token it does not accept, a request it does not understand, no host certificate. A
service need not say which, so that a stranger learns nothing. The client reads a 404 as "no"
and never as a fault. Only with an accepted token does it get as far as asking for keys, so a 404
there means that the disc has no key.

| Other status | The client takes it as |
|---|---|
| 401, 403 | The token is not accepted, for a service that wants to say so |
| 409 | Something the service needs was not sent, see below |
| 429 | Too many requests |
| 408, 425, 5xx | The service has a fault, which may pass |
| Anything else | The address is wrong |

## The keys of a disc

The client gives what the service needs for a disc, and then asks for its keys.

### 1. `POST /v1/disc`: what do you need?

```json
{ "disc_hash": "00112233445566778899aabbccddeeff00112233", "type": "unit" }
```

| Field | Content |
|---|---|
| `disc_hash` | The SHA-1 of the disc's key file |
| `type` | `unit` for the keys of the disc, `segment` for those of its AACS 2.1 forensic segments |

```json
{
  "id": "7f3a9c…",
  "need": ["samples", "key_file", "mkb", "volume_id"],
  "later": ["bdplus"]
}
```

`need` is what the service wants before it gives a key, and `later` what it would like
afterwards. Either may be absent. `samples` is always needed, also for a disc the service knows:
only someone with the disc has them. Ask for nothing else that you already have.

`id` is 16 to 64 letters and digits that nobody can guess. It belongs to this disc and this
token, and is good for at least an hour.

A 404 means that the service does not accept the token, or does not serve keys.

### 2. `PUT /v1/disc/<id>/<name>`: here it is

One request for each name, with the bytes themselves as its body and
`Content-Type: application/octet-stream`. The answer is 204, or 404 if the service does not
take it. Sending a name again replaces what was sent before.

| Name | Content | May be missing |
|---|---|---|
| `samples` | 8 to 64 encrypted pieces of the disc's content, 6,144 bytes each, one after the other. For `segment` they come from segments of index 1 | No |
| `key_file` | The disc's key file, unchanged: `Unit_Key_RO.inf`, or `VTKF*.AACS` on an HD DVD. Its SHA-1 must be `disc_hash` | No |
| `mkb` | The Media Key Block, at most 64 MiB | Yes, when it could not be read |
| `volume_id` | 16 bytes | Yes, when it is not known, as with many disc images |
| `bdplus` | The files `*.svm` of the folder `BDSVM`, unchanged, as a tar without folders, at most 256 MiB. Not those of `BDSVM/BACKUP` | Yes, when the disc has none |

For what it does not have, the client sends an empty body. It does the same for a name it does
not know, so a service may ask for more than this page lists.

### 3. `GET /v1/disc/<id>/keys`: may I have the keys?

Try a key on the samples before you return it.

Answer with the Unit Keys of the disc, all that the service has. Only Unit Keys are accepted, no
Volume Unique Key or any other key they are made from:

```json
{ "keys": [{ "key": "00112233445566778899aabbccddeeff" }] }
```

For `segment`, each key has the index of its segments, 1 to 32. The list must be complete, in any
order: a gap or a repeat makes it unreadable.

```json
{ "keys": [{ "index": 1, "key": "…" }, { "index": 2, "key": "…" }] }
```

The answer is at most 1 MiB. If any key in it cannot be read, the client uses none of them and
reports a fault of the service. An empty list means the same as 404: the service has no key for
this disc.

**409 means that something in `need` was not sent**, not even as an empty body. Its body names
what is missing: `{ "need": ["mkb"] }`. The client sends that and asks once more.

In a segment only every other piece opens with the segment's key, and the client does not know
which half: when one half gets no key, it sends the other as `samples` and asks again.

### 4. Afterwards

Whatever the answer was, the client then sends what `later` names, in the background. Nobody
waits for it, and a failure is not reported.

## `GET /v1/host-cert`

Some drives open a disc only for a host certificate. The client asks only when it has a token.

```json
{ "certificate": "02…", "private_key": "…" }
```

`certificate` is an AACS 1.0 host certificate of 92 bytes, and `private_key` its key of 20
bytes. The answer is at most 4 KiB. A scan waits up to 15 seconds and then goes on without one.
The client keeps the answer, a 404 too, for the rest of the UTC day. After a
408, a 425, a 5xx or no answer at all it asks once more, for the next scan that needs one.

## Limits

The client gives up after 10 seconds without a connection, or when nothing moves for 60
seconds. For the first byte of an answer it waits one more second for every 256 KiB it sent. At
most four requests to one host are under way at once.
