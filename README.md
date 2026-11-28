# FastKV

FastKV is a small in-memory key-value store written in Go. It supports `SET`,
`GET`, and `DELETE` over TCP and handles multiple client connections at once.

The store uses 32 shards, each with its own map and lock. Keys are assigned to
shards using a hash. Requests and responses use JSON with a four-byte length
prefix so the receiver knows where each message ends.

Data lives in memory and is lost when the server stops. This is currently a
single-server project; Raft and replication are future work.

## Run it

You'll need Go 1.25.6 or newer. From the project root, start the server:

```sh
go run ./cmd/server
```

It listens on `127.0.0.1:6379` by default. In another terminal, try:

```sh
go run ./cmd/client SET name Alice
go run ./cmd/client GET name
go run ./cmd/client DELETE name
go run ./cmd/client GET name
```

These print `OK`, `Alice`, `deleted`, and `(not found)`, respectively. Each
client command opens a connection, sends one request, and exits. Press Ctrl+C
in the server terminal to stop it.

The client also accepts lowercase commands. Quote values containing spaces:

```sh
go run ./cmd/client set msg "hello world"
```

To use another address, pass `-addr` before the command arguments:

```sh
go run ./cmd/server -addr 127.0.0.1:6380
go run ./cmd/client -addr 127.0.0.1:6380 GET name
```

Port 6379 is also Redis's default; use another port if it's already in use.

## Messages

Each TCP message has a four-byte big-endian length followed by JSON:

```text
[4-byte JSON length][JSON payload]
```

For example, a SET request and its response have these payloads:

```json
{"op":"SET","key":"name","value":"Alice"}
{"ok":true}
```

Keys cannot be empty. Each JSON payload is limited to 1 MiB; JSON fields and
escaping take up some of that space. A SET is also rejected if its value
would make a future GET response exceed the limit.

## Project layout

- `storage/` — sharded in-memory store.
- `protocol/` — message types, JSON encoding, and TCP framing.
- `command/` — runs requests against the store.
- `server/` — accepts and handles client connections.
- `cmd/` — server and command-line client entry points.

## Tests and benchmarks

Run the tests with the race detector:

```sh
go test -race ./...
```

Run the storage benchmarks:

```sh
go test ./storage -run '^$' -bench '^BenchmarkStore' -benchmem
```

Run the TCP GET benchmark:

```sh
go test ./server -run '^$' -bench '^BenchmarkServerGetTCP$' -benchmem
```

The storage benchmarks measure store operations directly. The TCP benchmark
uses one client and includes sending a request and receiving a response over
the same connection. See [the benchmark notes](benchmarks/README.md) for the
saved results, the full command, and a comparison with the single-map store.
