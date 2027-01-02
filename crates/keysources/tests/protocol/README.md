# Examples of the key service protocol

One example of each request and answer of [PROTOCOL.md](../../PROTOCOL.md), to test a service
with. The client's own tests send and read these same files. The disc, the keys, the BD+ files
and the certificate are invented; the certificate has no valid signature.

Give your service these keys for the disc whose key file has the SHA-1
`e764ef27571a5ad483affbf08b04438c36a891c0`:

- Unit Keys: those in `unit-answer.json`. The first opens the samples in `unit-samples.bin`.
- Segment keys: those in `segment-answer.json`. The first opens the samples in
  `segment-samples.bin`.

Then go through the steps, with your address and token. First the test of the address, and what
the service needs:

```sh
AUTH="Authorization: Bearer $TOKEN"
curl -i -H "$AUTH" "$BASE/v1/status"
curl -i -H "$AUTH" -H "Content-Type: application/json" \
  -d @unit-request.json "$BASE/v1/disc"
```

The first gives a 204 without a body, the second an answer in the form of `disc-answer.json`.
Take the `id` from it, send what `need` names, and ask for the keys:

```sh
ID="the id of the answer"
BYTES="Content-Type: application/octet-stream"
curl -i -H "$AUTH" -H "$BYTES" -T unit-samples.bin "$BASE/v1/disc/$ID/samples"
curl -i -H "$AUTH" -H "$BYTES" -T key_file.bin "$BASE/v1/disc/$ID/key_file"
curl -i -H "$AUTH" -H "$BYTES" -T mkb.bin "$BASE/v1/disc/$ID/mkb"
curl -i -H "$AUTH" -H "$BYTES" -T volume_id.bin "$BASE/v1/disc/$ID/volume_id"
curl -i -H "$AUTH" "$BASE/v1/disc/$ID/keys"
```

Each upload gives a 204, and the last request the keys in `unit-answer.json`. If you leave an
upload out, it gives a 409 in the form of `missing-answer.json`. For what a disc does not have,
the body is empty: `-X PUT -d ""` in place of `-T` and the file. What `later` names follows in the
same way:

```sh
curl -i -H "$AUTH" -H "$BYTES" -T bdplus.tar "$BASE/v1/disc/$ID/bdplus"
```

For the segment keys, do the same with `segment-request.json`, `segment-samples.bin` and the new
`id`; the answer is `segment-answer.json`. And the host certificate:

```sh
curl -i -H "$AUTH" "$BASE/v1/host-cert"
```

It gives a certificate in the form of `host-cert-answer.json`, or a 404 if your service has none.
