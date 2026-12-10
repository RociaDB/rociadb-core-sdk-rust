# Errors and retries

Every public method returns `rociadb_sdk::Result<T>`, an alias for
`std::result::Result<T, RociaDbError>`. `RociaDbError` is a typed
`#[non_exhaustive]` enum, not a boxed `dyn Error`, so a caller branches on
the failure kind with a `match` instead of downcasting — with a wildcard arm
to stay forward-compatible. Every variant implements `std::error::Error`, so
`RociaDbError` also composes normally with `?` inside a function returning
`anyhow::Result<..>`.

## The variants

| Variant | Raised when |
| ------- | ----------- |
| `Status { operation, status }` | a gRPC call returned a non-OK status; carries the raw `tonic::Status`, so nothing is lost compared with calling the generated client directly |
| `Config { message, source }` | the client is misconfigured, detected by `RociaDbBuilder` before any connection is attempted — except a missing `AUTH_*` value, a zero `request_timeout` or an OAuth2 HTTP client that cannot be built, which `build()` only checks once it has connected |
| `Connection { message, source }` | a genuine dial or transport failure: DNS, a refused or reset connection, a connect timeout, a TLS handshake |
| `Auth { message, source }` | obtaining or refreshing the upstream token failed |
| `Encode { context, source }` | a value could not be serialized to JSON before being sent |
| `Decode { context, source }` | a value received from upstream could not be decoded: a JSON payload (for a page of documents the message leads with `"item <index>: "`, naming the offending position; for `batch_get_documents`, with `"documents[<index>]: "`, its position among the documents found), or — with `context: "file timestamp"` — a `FileTimestamp` a caller asked to parse and that is not RFC 3339 |
| `Io { context, source }` | an I/O handle **you** handed over failed, carrying the `std::io::Error`: an `Err` item from `upload_file_chunked`'s chunk stream, or a writer that refused the bytes of a `download_file_verified_to` |
| `Validation(String)` | a client-side rule about the *data* of one call was violated — before any network call, except for an `upload_file_chunked` stream whose length disagrees with the declared size, which is only seen while the stream is read and sent |
| `ChecksumMismatch { expected, actual }` | a verified download's SHA-256 digest disagrees with the stored checksum |
| `SizeMismatch { expected, actual }` | a verified download's byte count disagrees with the stored `size_bytes` |
| `PathLengthMismatch { expected, actual }` | a `shortest_path` by steps came back with a path of another length than the number of steps: the server does not apply steps (rocia-db before 1.1.0-rc.2) |

`Config`, `Connection` and `Auth` fold their optional underlying cause into
`Display`, so a bare `.to_string()` already distinguishes a DNS failure from
a TLS mismatch from a refused connection. `Io` does the same with its
`std::io::Error`, which stays reachable as the `source` when you need to match on
its `kind()`.

`Decode` is the one variant a *successful* call can still hand you later:
`stat_file` never parses the timestamps it returns, so
`FileTimestamp::system_time()` (or `unix_nanos()`) is what reports a format this
SDK cannot read — and the raw string stays available through `as_str()`
regardless. See [files](files.md#what-filetimestamp-assumes-and-what-it-does-when-it-is-wrong).

### `Config` vs `Connection` vs `Validation`

Three variants carry no gRPC status because the SDK raised them itself, not
the server, and the boundary between them is the one worth knowing. A
`Config` error is fixed by changing how the client is built, a `Connection`
error by fixing the network or the server, a `Validation` error by changing
the arguments of one call.

| Failure | Variant |
| ------- | ------- |
| missing host; a host URL carrying a path, query string or fragment; an unparseable host URL | `Config` |
| missing `AUTH_TOKEN_URL` / `AUTH_CLIENT_ID` / `AUTH_CLIENT_SECRET` | `Config` |
| a `ClientTlsConfig` the endpoint rejects | `Config` |
| a zero `connect_timeout`, `request_timeout` or `max_file_bytes` | `Config` |
| a failed dial, a DNS failure, a refused connection | `Connection` |
| a file over `max_file_bytes`, a zero page limit, an empty batch to `batch_get_documents` or `batch_put_documents`, an empty `if_version` (a write condition or a `DownloadRange`), a zero `DownloadRange` length, a zero `max_hops`, path steps alongside a non-blank label, a waypoint or a smaller `max_hops`, a chunk stream whose length disagrees with the declared size | `Validation` |

Every `Validation` but the last is raised before anything is sent. The chunk
stream's can only be seen while the stream is read, so part of the file may
already have gone out — but never all of it: `upload_file_chunked` holds back
the chunk that would complete the declared size until the stream has ended, so
the server never receives a complete upload and publishes nothing; the file
already under that `file_id`, if any, is left as it was. See
[the upload tiers](files.md#the-three-upload-tiers).

### `Io`

A fourth variant carries no status, for a third reason: the failure is in an
I/O handle **you** handed over. Two calls can raise it, and the `context` field
says which:

- `"the upload chunk stream"` — `upload_file_chunked` takes a
  `Stream<Item = std::io::Result<Bytes>>`, and an `Err` item (a read that died
  on your file or socket) ends the upload, ahead of whatever status the server
  returned for the stream that then stopped early. Nothing is pulled from the
  stream after the error, and nothing is stored: the server only publishes a
  file once it has received and validated the whole stream.

  **With one exception, and it is a success rather than an error.** The SDK
  reads one item past your declared `size_bytes`, because that is how it
  catches a source handing over more data than it promised. So a source that
  fails *immediately after* its last declared byte — a socket that resets after
  its final data frame, a file truncated concurrently — has already had every
  byte **read**, so the upload finishes and the server has a complete, valid
  stream it commits. That call returns `Ok(())`, not `Io`: the file is stored and
  correct, and reporting the read failure would invite you to delete or re-queue
  it. The failure is logged at `warn!` so it is not silent.

  Read, not sent: a file smaller than one chunk has its whole content buffered
  and nothing emitted when the failure arrives, and it is forgiven just the same.
  The one `size_bytes` this does not cover is zero, where nothing was read at
  all — a source that fails there is always reported, because publishing an empty
  file would replace whatever is stored under that `file_id`.
- `"writing the downloaded file"` — `download_file_verified_to` writes into a
  `tokio::io::AsyncWrite` of yours, and a chunk it refuses (or a failing final
  flush) abandons the download there. Whatever was already written is yours to
  clean up.

See [files](files.md).

### `ChecksumMismatch` and `SizeMismatch`

These two are different again: the call *succeeded* and the data it returned
is wrong. They are raised only by the two verified downloads —
`download_file_verified` and `download_file_verified_to`, the only calls in
this SDK that check what they downloaded — and never by the server. The size
is checked first, because a truncated transfer fails both checks and the byte
count is the more actionable report. Both digests are carried raw rather than
hex-encoded, so a caller can compare or store them without decoding;
`Display` renders them as lowercase hex. See [files](files.md) for exactly
what a match does and does not prove — and, for the writer variant, for why a
mismatch leaves bytes behind for you to discard.

### `PathLengthMismatch`

The same kind of error for a graph path: `shortest_path` by steps succeeded,
and the path it returned has another length than the number of steps. A
server that applies steps returns exactly one hop per step, or no path; one
older than rocia-db 1.1.0-rc.2 drops the field without an error and answers
the plain shortest path over every label. The SDK returns this instead of that
path. Retrying changes nothing. It is a backstop, not a version check: a path
of the right length over other labels cannot be told apart from an answer. See
[Paths of a given shape](graph.md#paths-of-a-given-shape).

## Reading a status

For `Status`, `code()` and `status()` return `Some`; for every other variant
all three return `None`.

- `code()` — the `tonic::Code`.
- `status()` — the raw `tonic::Status`, for anything the other two do not
  cover.
- `reason()` — the `reason` trailing metadata the server attaches to every
  error.

For most errors the `reason` is exactly the snake_case name of the code
returned alongside it — `invalid_argument`, `not_found`, `already_exists`,
`permission_denied`, `unauthenticated`, `out_of_range`, `internal` — so
branching on
`reason()` partitions them no differently than branching on `code()`.
`ABORTED` carries `"conflict"` rather than the `"aborted"` the pattern would
predict; the naming carries no extra meaning.

Three codes are different: the code says what kind of refusal it is, and
only the `reason` says why — which decides what to do next. Branch on
`reason()` for these.

| Code | `reason` | What happened | Replay? |
| ---- | -------- | ------------- | ------- |
| `FAILED_PRECONDITION` | `version_mismatch` | a conditional write named a version the stored item no longer has — written or deleted by someone else since the read. Nothing was written, and the server did not keep the call's `request_id`. Or a `download_file_range` pinned to a file version that a new upload has replaced | **not as is** — read again with `get_document_versioned` / `get_node_versioned`, decide, and write with the new version (`is_version_mismatch()`); for a download, start over from byte 0 with the new version |
| `FAILED_PRECONDITION` | `tenant_purging` | the operator is erasing this tenant; any call naming it is refused, reads included | **no** — nothing it held will be served again; once the purge ends, the tenant starts over empty on its next write |
| `FAILED_PRECONDITION` | `installation_purging`, `installation_purged` | the whole installation is being decommissioned | **no**, not here and not on another node of the same installation |
| `RESOURCE_EXHAUSTED` | `storage_quota_exceeded` | the write would take the installation past `limits.max_storage_bytes`; the message gives usage and quota in bytes | **not as is** — reads, deletes and writes that do not grow still pass, so free space first |
| `RESOURCE_EXHAUSTED` | `disk_full` | a TiKV store is under its disk reserve and refuses every write, deletes included; reads pass | **not as is** — an operator has to add space |
| `RESOURCE_EXHAUSTED` | `path_budget_exhausted` | a `shortest_path` search would read more adjacency entries than `limits.max_path_visited` (100 000 by default) | **not as is** — the same request on the same graph fails the same way; narrow it with a label, a lower `max_hops` or fewer waypoints — with steps, a label, or a direction other than `Any`, on each step that has none |
| `UNAVAILABLE` | `range_index_building` | a `query_documents` whose only indexable filters are comparisons, while the server is still filling its range index after an upgrade | **yes**, later — or add an `Eq`, `In` or `Contains` filter, which the server serves at once |
| `UNAVAILABLE` | `write_timeout` | a TiKV write did not finish within `purge.write_timeout_ms` (10 s by default) | **yes**, spaced, with the **same `request_id`**: the write may have landed |
| `UNAVAILABLE` | `storage_unavailable` | the storage cluster did not answer — PD unreachable or leaderless, a store unreachable — after up to about thirty seconds | **yes**, spaced, with the **same `request_id`**: the write may have landed |
| `UNAVAILABLE` | `purge_marks_stale` | this node has not been able to re-read the purge marks for too long and serves nothing until it does | **yes**, spaced, here or on another node |

The SDK has no predicate for these three codes: compare `code()` with
`Code::FailedPrecondition`, `Code::ResourceExhausted` or `Code::Unavailable`
(`rociadb_sdk::Code` re-exports `tonic::Code`) and read `reason()`. A
`UNAVAILABLE` the SDK raised itself, because it could not reach a server at
all, carries no `reason`.

Not every `Status` comes from the server, and one that does not has no
`reason()` — there was no server trailer to read it from. Besides the
transport's `UNAVAILABLE` above, two are worth knowing: `DEADLINE_EXCEEDED`,
which is what a
[`request_timeout`](transport.md#request-timeout) expiring looks like, and
`OUT_OF_RANGE` for a response message over the client's
`max_decoding_message_size` (4 MiB unless the builder raised it), which tonic
refuses as it arrives. The server's `OUT_OF_RANGE` for an offset past the end
of a file carries `out_of_range`, but a missing `reason()` alone does not say
the client refused the message: the server's tonic refuses a *request* over
its own size limit (derived from the server's `limits.*` settings, never below
4 MiB) the same way, with no `reason()` and the same kind of "decoded message
length too large" message. A large write points at the request, which only a
smaller request fixes; a large read points at the response, which
`max_decoding_message_size` fixes; a `query_documents` with a large filter can
be either. The message names the limit it applied: when that is not the
client's ceiling, the server refused the request. The two can be equal —
rocia-db 1.0 at its default limits applies exactly 4 MiB, the client's default
— and then a retry from a client built with a higher
`max_decoding_message_size` tells: if it fails again naming the same limit, the
server refused the request. Anything branching on
`reason()` has to handle `None`, which is the second reason to prefer `code()`
for control flow.

## Predicates

```rust,no_run
# use rociadb_sdk::RociaDbBuilder;
# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
let outcome = client
    .get_document::<serde_json::Value>("tenant-1", "products", "sku-123")
    .await;

let document = match outcome {
    Ok(document) => Some(document),
    // Absent is usually a value in the caller's domain, not a failure.
    Err(error) if error.is_not_found() => None,
    // A bug in the caller: the arguments have to change, not the timing.
    Err(error) if error.is_invalid_argument() => return Err(error),
    Err(error) => return Err(error),
};
# let _ = document;
# Ok(())
# }
```

| Predicate | Code | What it means here |
| --------- | ---- | ------------------ |
| `is_unauthenticated()` | `UNAUTHENTICATED` | on every call but `upload_file_chunked` / `upload_file_stream`, a *refreshed* credential was rejected too — see [authentication](authentication.md) |
| `is_permission_denied()` | `PERMISSION_DENIED` | valid token, missing scope — a write with a read-only token, or any call at all, reads included, with a token from the server's `admin` account: final, a refresh will not help |
| `is_not_found()` | `NOT_FOUND` | every single-item read can return it, and so can `add_edge` when an endpoint node is missing, and `shortest_path` when `from`, `to` or a waypoint is not a node. Listings return an empty page instead, and the deletes are idempotent, so neither ever reports it |
| `is_invalid_argument()` | `INVALID_ARGUMENT` | a rule only the server knows; retrying changes nothing |
| `is_already_exists()` | `ALREADY_EXISTS` | `add_edge` / `add_edges`, from the `(from, label, to)` uniqueness rule, and a write under `with_if_absent()` whose id is taken |
| `is_version_mismatch()` | `FAILED_PRECONDITION`, reason `version_mismatch` | a write under `with_if_version()` whose version is no longer the stored one: nothing was written; read again, then decide. Also a `download_file_range` pinned with `DownloadRange::with_if_version` to a file replaced since: start the download over |
| `is_aborted()` | `ABORTED` | a transient storage conflict the caller is expected to replay — below |

## `ABORTED`: the code every caller must replay

`ABORTED` is the one status in this API a caller must retry automatically,
not merely may. It reports a transient storage conflict, never a terminal
refusal: the call was safe and the identical request would very likely
succeed moments later.

**It is not limited to writes.** On the `tikv` storage backend a write
conflict is only one of three causes — a lock held by a concurrent
transaction and a region error are the other two — and both of those can
surface on *any* call, reads included: `get_document`,
`batch_get_documents`, `list_documents`, `query_documents`,
`search_documents`, `list_collections`, `download_file` and
`download_file_range` can all return it. A retry policy that wraps only mutating
calls will be caught out by one on a plain read.

`put_document`, `batch_put_documents` and `delete_document` absorb a write
conflict on the document's own transaction: the server runs that transaction
**up to five times in all** — the first attempt and four retries, 10, 20, 40
and 80 ms apart plus a few milliseconds of jitter — before surfacing
`ABORTED`. Only a conflict is retried, and only on that transaction: not one
on the `request_id` bookkeeping around it (below), and no other error. Every
other write — `put_node` / `put_nodes`, `delete_node`, `add_edge` /
`add_edges`, `delete_edge`, `upload_file`, `delete_file` — and every read has
no such cushion and can return it on the very first conflict. What the
caller has to do is identical either way; the server's retries only raise
how much contention it takes to see one.

**"Transient" does not mean "nothing was written."** A document write, its
index entries, its collection counter and its idempotency marker commit
inside one transaction, so a conflict on that transaction really does leave
nothing behind. But confirming the idempotency marker is a separate step
that happens *after* that commit — so an `ABORTED` raised by that step
arrives on a document that is already durably written. Harmless to retry:
the replay, with the same `request_id`, is recognized as a duplicate of an
already-applied write and short-circuits to `Ok` instead of writing again.
It does mean `ABORTED` must never be read as proof that a write did not
happen.

A genuinely concurrent duplicate — a second call sharing a `request_id` with
one still in flight — also gets `ABORTED` rather than `Ok`, for the same
reason: the original has not finished, so the server cannot claim success on
its behalf. Replaying afterwards with that same `request_id` finds the
now-finished write and returns `Ok` without executing it again. The same
holds if the in-flight call was interrupted — a dropped connection, an
expired deadline, or the server dying between the write and the marker
confirmation: the pending reservation holds for `gc.request_lease_secs`
(**300 seconds by default**), every replay before that lease expires gets
`ABORTED` too, and the first one after it re-executes the write. Nothing is
corrupted or lost in either case: a reservation never returns `Ok`, so none
of these `ABORTED`s masks a write that silently failed to happen.

Space retries out under sustained contention rather than looping tightly —
several minutes of `ABORTED` on a call whose deadline already expired
client-side is expected there, not a sign of an outage.

### Edges around a busy node

Since rocia-db 1.1.0, an `add_edge` on the `tikv` backend holds a lock on
**both its endpoint nodes** until it commits, so that a concurrent
`delete_node` cannot leave an edge pointing at a node that is gone. The
conflict cuts **both ways**: of an edge write and a write to one of its
endpoints that overlap — `put_node`, `put_nodes`, the node binding of
`put_document`, `delete_node` — whichever commits second fails with
`ABORTED`. So a node write can now fail where it did not on 1.0, because an
edge to that node was being added, and an edge write because its node was
being rewritten. The busier the node — a hub whose own properties are
rewritten while edges are being added to it — the likelier that is, and an
`add_edges` batch around such a node can meet it more than once. The node
writes are retried the same way: the same call, the same `request_id`.

`add_edges` stops at the first error, so replay the whole batch under
`RociaDbClient::retry` with an explicit `request_id` on every `EdgeInput`:
each replay skips the edges that already landed and writes the rest.

Two different `ABORTED` can reach that loop, and they last very different
times. The lock conflict clears in milliseconds, which the first, quick
retries cover. The other is a key still reserved: an edge whose earlier
attempt was cut off on the client side — by `request_timeout`, a dropped
connection, a cancelled task — keeps its `request_id` reserved on the server
until that attempt finishes, or for up to `gc.request_lease_secs` (300 s by
default) if it never does, and every replay meanwhile is refused with
`ABORTED` ("already in flight"). A policy that gives up within a second turns
that into a failure the server would have resolved, so the one below starts
fast and grows to a minute between attempts, its last attempts landing past
the lease. `with_retry_unavailable(true)` is safe here because every edge
carries a key of its own.

```rust,no_run
# use rociadb_sdk::{EdgeInput, RetryPolicy, RociaDbBuilder};
# use serde_json::json;
# use std::time::Duration;
# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
// Quick at first, for the lock conflict; then up to a minute between
// attempts, so that the last ones outlast a key an interrupted attempt still
// holds (up to 300 s). About eight minutes in all on average, sixteen at most.
let policy = RetryPolicy::new()
    .with_max_attempts(25)
    .with_base_delay(Duration::from_millis(100))
    .with_max_delay(Duration::from_secs(60))
    .with_retry_unavailable(true);

// Every key is minted once, outside the closure: a replay carries the same
// ones, so the server recognizes the edges that already landed.
let edges: Vec<EdgeInput> = ["user:ada", "user:linus", "user:grace"]
    .into_iter()
    .map(|user| {
        EdgeInput::new(format!("member:{user}"), "team:core", user, "member", json!({}))
            .with_request_id(format!("import-7:member:{user}"))
    })
    .collect();

client
    .retry(&policy, || {
        let edges = edges.clone();
        async { client.add_edges("tenant-1", "org", edges).await }
    })
    .await?;
# Ok(())
# }
```

## `RetryPolicy` and `RociaDbClient::retry`

`RetryPolicy` describes *how long* to wait between attempts;
`RociaDbClient::retry(&policy, op)` runs a closure under it.

```rust,no_run
# use rociadb_sdk::{EdgeInput, RetryPolicy, RociaDbBuilder};
# use serde_json::json;
# use std::time::Duration;
# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
let policy = RetryPolicy::new()
    .with_max_attempts(5)
    .with_base_delay(Duration::from_millis(50))
    .with_max_delay(Duration::from_secs(1));

// The key is minted once, outside the closure, so every attempt carries the
// same one and the server can recognize a replay.
let edge = EdgeInput::new(
    "edge-1",
    "product:sku-1",
    "group:grp-1",
    "belongs_to",
    json!({"weight": 1}),
)
.with_request_id("import-batch-7:edge-1");

client
    .retry(&policy, || {
        let edge = edge.clone();
        async { client.add_edge("tenant-1", "catalog", edge).await }
    })
    .await?;
# Ok(())
# }
```

**Schedule.** Attempt *n* (zero-based, so retry *n* is attempt *n + 1*)
waits a random duration drawn uniformly from
`[0, min(base_delay * 2^n, max_delay)]` — exponential backoff with *full
jitter*. Full jitter rather than a fixed delay because the callers that see
`ABORTED` are usually contending with each other: identical backoffs would
collide again on the next attempt. With the defaults the ceilings are 100 ms,
200 ms, 400 ms, …, 2 s, 2 s, and the actual waits are uniform below each.
The jitter is drawn from a v4 UUID's random bytes, so no `rand` dependency
was added.

| Field | Setter | Default |
| ----- | ------ | ------- |
| `max_attempts` | `with_max_attempts` | 3 (so at most two retries; `1` disables retrying, `0` is read as `1`) |
| `base_delay` | `with_base_delay` | 100 ms (`Duration::ZERO` retries with no sleep at all) |
| `max_delay` | `with_max_delay` | 2 s (applied last, so a value below `base_delay` wins) |
| `retry_unavailable` | `with_retry_unavailable` | `false` |

**What is retried.** `ABORTED` always. `UNAVAILABLE` only when
`with_retry_unavailable(true)` is set. It has two sources: the SDK could not
reach a working server at all — tonic reports a failed dial that way, and so
does a server that is restarting or draining — or the server reached its
storage too slowly or not at all (`write_timeout`, `storage_unavailable`,
`purge_marks_stale`, [above](#reading-a-status)). Retrying it is safe for a
read, and safe for a write **that carries a caller-supplied `request_id`**;
it is off by default because for a write with an SDK-generated key a retry
is a second, distinct write as far as the server is concerned, and the
original may well have been applied — before the connection broke, or
before the server's own storage write timed out. Under
`storage_unavailable` the server has already waited up to about thirty
seconds before answering, so give this policy a `max_delay` measured in
seconds, not milliseconds. Nothing else is ever
retried — replaying an `INVALID_ARGUMENT` or a `NOT_FOUND` would only turn
one clear failure into several slow ones, a `FAILED_PRECONDITION` or a
`RESOURCE_EXHAUSTED` would be refused the same way until an operator acts (or,
for `path_budget_exhausted`, until the search is narrowed), and
`UNAUTHENTICATED` is already refreshed and retried inside the client.

**Reuse one `request_id` across every attempt.** Because `ABORTED` never
proves nothing was written, a retried write must carry the *same* key as the
attempt that failed. Build it once, outside the closure, and pass it in with
`WriteOptions::with_request_id` (or the equivalent setter on
`DocumentWriteOptions`, `FileUploadOptions`, `FileStreamUploadOptions`,
`NodeInput`, `EdgeInput`). A closure that leaves `request_id` unset gets a
*fresh* SDK-generated key on every attempt, which is exactly the case the
server cannot deduplicate. Reads need no such care.

`retry` never returns a synthetic "retries exhausted" error of its own: the
first error the policy does not retry is returned immediately, and so is the
last error once `max_attempts` is exhausted — so `code()` and `reason()`
still describe what the server actually said.
