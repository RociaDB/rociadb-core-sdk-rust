# Changelog

All notable changes to this crate are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.1.0] - 2026-12-10

The package published to crates.io as 2.1.0 was built from commit `33ffdd7`,
not from the commit the `v2.1.0` tag names (`3c8048c`). Their library code is
identical. The package also carries the corrections to the documentation and
the tests listed under *Fixed* below, which the tag does not: where an entry
there says what the documentation or these notes said, it means the tag's.

### Added

- **`RociaDbClient::shortest_path`**, for the server's new `ShortestPath` RPC:
  the path with the fewest hops between two nodes, found by the server in one
  call over a single snapshot of the graph, instead of a `neighbors_out` call
  per node visited. `shortest_path(tenant_id, graph, from, to,
  ShortestPathOptions)` returns `Option<GraphPath>`: `None` when no path exists
  within the hop limit, which is not an error, and otherwise the `node_ids` and
  `edge_ids` in order, `from` first. `ShortestPathOptions` adds waypoints the
  path goes through in order (`with_via`), a label every hop must carry
  (`with_label`), a hop limit over the whole path (`with_max_hops`: the
  server's 5 when unset, at most its `limits.max_path_hops`, 10 by default) and
  a `PathDirection` (`Out`, the default, `In` or `Any`). A zero `max_hops` is a
  `RociaDbError::Validation`, raised before any call. A missing `from`, `to` or
  waypoint is `NOT_FOUND`; a search that outgrows the server's budget is
  `RESOURCE_EXHAUSTED` with reason `path_budget_exhausted`. A server older than
  rocia-db 1.1.0-rc.1 does not have the RPC and answers `UNIMPLEMENTED`. See the
  *Shortest path* section of `docs/graph.md`.
- **Paths of a given shape: `ShortestPathOptions::with_steps` and
  `PathStep`.** A label on its own applies to every hop, so it cannot check a
  rule such as `task --team--> team --member--> user`. `with_steps(["team",
  "member"])` can: the path then has exactly one hop per step, and hop `i`
  follows an edge with `steps[i]`'s label, in its direction. A label converts
  into a `PathStep`; `PathStep::new()` accepts any label, and
  `with_label` / `with_direction` set one per step, a step without a direction
  taking the search's. Without `with_max_hops` the limit is the number of
  steps, not 5. Steps alongside a non-blank label, a waypoint or a smaller
  `max_hops` are a `RociaDbError::Validation` before any call; more steps than
  the server's ceiling is `INVALID_ARGUMENT`. **Steps need rocia-db
  1.1.0-rc.2 or later**: an older server drops them without an error and
  answers the plain shortest path over every label. See *Paths of a given
  shape* in `docs/graph.md`.
- **`RociaDbClient::delete_node`**, for the server's new `DeleteNode` RPC:
  `delete_node(tenant_id, graph, node_id, WriteOptions)` deletes a node and,
  in the same atomic write, every edge that touches it — outgoing, incoming and
  self-loops. Its cost follows the node's degree. Deleting an absent node
  succeeds, like `delete_edge`. The default idempotency key is
  `delete_node:<uuid>`. A server older than rocia-db 1.1.0 does not have the RPC
  and answers `UNIMPLEMENTED`. See *Deleting a node* in `docs/graph.md`.
- **Range comparisons in `query_documents`:** `DocumentQueryOperator::Gt`,
  `Gte`, `Lt` and `Lte`, for the `QUERY_OPERATOR_GT` … `_LTE` values of the
  1.1.0 contract. Each takes one bound, a number or a string, and keeps only
  values of that type — `Gt 3` never matches the string `"9"` — with strings
  compared byte by byte, so two of them on an ISO 8601 date select an interval.
  While a server upgraded from a release without the range index is still
  filling it, a query whose only indexable filters are comparisons is
  `UNAVAILABLE` with reason `range_index_building`. A server older than
  rocia-db 1.1.0 refuses the comparisons with `INVALID_ARGUMENT`. The enum is
  `#[non_exhaustive]`, so a `match` on it already has a wildcard arm. See
  *Comparisons* in `docs/documents.md`.
- **`FileMetadata::version`**, the `version` that `Stat` reports since the
  1.1.0 contract: an opaque name for the file's published version, new on every
  committed upload, identical bytes included. Compare it for equality only. A
  server older than rocia-db 1.1.0 sends none, and the field is `None`.
  `FileMetadata` is `#[non_exhaustive]`, so the new field breaks nothing. See
  *Metadata, listing and deletion* in `docs/files.md`.
- **Conditional writes: `WriteCondition`, and `with_if_version` /
  `with_if_absent` on `DocumentWriteOptions` and `NodeInput`**, for the
  `oneof condition` the 1.1.0 contract adds to `PutDoc` and `PutNode`.
  `with_if_version(version)` writes only if the stored item still has that
  version, and otherwise fails with `FAILED_PRECONDITION`, reason
  `version_mismatch`, which the new `RociaDbError::is_version_mismatch()`
  tests; `with_if_absent()` creates and never replaces, and otherwise fails with
  `ALREADY_EXISTS`. A refused write writes nothing, and the server does not keep
  its `request_id`, while a replay of a write that landed is normally absorbed
  before its condition is judged — not when the server let that key go (a
  write committed without its done marker, an `UNAVAILABLE` that may have
  landed, a call cancelled past its lease), so a read-modify-write loop should
  also record in the item what it applied, as the guide's example does. With a
  node binding, the condition applies to the
  document and the node is not written when the document is refused. `put_node`
  takes no condition: a single conditional node is a one-item `put_nodes`. An
  empty version is a `RociaDbError::Validation` before any call. **A server
  older than rocia-db 1.1.0 ignores the condition and writes anyway.**
  `DocumentWriteOptions` and `NodeInput` are `#[non_exhaustive]`, so the new
  `condition` field breaks nothing. See *Writing without overwriting* in
  `docs/documents.md`.
- **Versioned reads: `get_document_versioned` and `get_node_versioned`**,
  returning a `Versioned<T>` — the decoded `value` and the `version` the server
  reports for it, the one `with_if_version` takes. The version fingerprints the
  stored content; it is `None` from a server older than rocia-db 1.1.0. Same
  RPC and same errors as `get_document` / `get_node`, which are unchanged.
- **Batches of documents: `batch_get_documents` and `batch_put_documents`**,
  for the `BatchGetDoc` and `BatchPutDoc` RPCs of the 1.1.0 contract.
  `batch_put_documents(tenant_id, Vec<DocumentInput>, WriteOptions)` writes
  several documents, across collections, **all or nothing**: one refusal —
  each `DocumentInput` may carry its own `with_if_version` / `with_if_absent` —
  refuses the batch, with the code and reason that document alone would have
  had and a message naming it as `docs[i]`. Its one `request_id` covers the
  ordered list of documents; the default is `batch_put_documents:<uuid>`.
  `batch_get_documents::<T>(tenant_id, &[DocumentRef])` reads them on one state
  of the storage and returns a `DocumentBatch<T>`: the `BatchDocument<T>`s found,
  each with its `version`, and the `DocumentRef`s `missing`, each in request
  order; a missing document is not an error. An empty batch, or an empty
  `if_version` (named `documents[i]`), is a `RociaDbError::Validation` before
  any call; the server's own limits (100 documents, 8 MiB by default) are its to
  enforce. A server older than rocia-db 1.1.0 answers `UNIMPLEMENTED`. See
  *Batches of documents* in `docs/documents.md`.
- **Neighbors with their payloads: `neighbor_entries_out` and
  `neighbor_entries_in`**, for the `include_nodes` / `include_edges` flags the
  1.1.0 contract adds to `NeighborsOut` and `NeighborsIn`. They take the
  `neighbors_*` arguments plus a `NeighborOptions` (`with_include_nodes`,
  `with_include_edges`) and return a `Page<NeighborEntry>`: `node_id`,
  `edge_id`, and the raw `node_json` / `edge_json` asked for, decoded with
  `NeighborEntry::node::<T>()` and `NeighborEntry::edge::<T>()`. One call per
  page, read on one state of the store and not through the `GetNode` cache,
  instead of the 1 + N calls of `neighbor_nodes_*`, which are unchanged. A
  `None` payload was not asked for, comes from a server older than rocia-db
  1.1.0 (which ignores the flags), or — for a node — belongs to an orphan
  edge. The whole page, payloads included, must fit in
  `max_decoding_message_size`, or the call fails with `OUT_OF_RANGE`.
  `neighbors_out` / `neighbors_in` and `Neighbor` are unchanged. See
  *Neighbors with their payloads* in `docs/graph.md`.
- **`download_file_range` and `DownloadRange`**, for the `offset`, `length`
  and `if_version` the 1.1.0 contract adds to `Download`.
  `download_file_range(tenant_id, bucket, file_id, DownloadRange)` opens a
  stream of part of a file — `with_offset`, `with_length` — only while it is
  at the version `with_if_version` names, a `FileMetadata::version`: that is
  what resumes an interrupted download without appending a new upload to an
  old one. An `offset` equal to the size is an empty stream; past it,
  `OUT_OF_RANGE` with reason `out_of_range`; a range past the end stops at the
  end; a stale version is `FAILED_PRECONDITION`, `version_mismatch`
  (`is_version_mismatch()`). A zero `length` or an empty `if_version` is a
  `RociaDbError::Validation` before any call. Opened like
  `download_file_stream`, with no `request_timeout`. No checksum covers a
  range. **A server older than rocia-db 1.1.0 ignores the range and serves the
  whole file**: check that `stat_file(..).version` is `Some` first, and check
  the assembled bytes against that `stat_file`'s size and checksum, since
  during a rolling upgrade a part can still reach an older instance.
  `download_file_stream` is unchanged. See *Part of a file, and resuming a
  download* in `docs/files.md`.
- **`RociaDbError::PathLengthMismatch`**, returned instead of a path when a
  search by steps comes back with a path of another length than the number of
  steps, which only a server that dropped them returns. It is a backstop, not
  a version check: an older server's path of the right length over other labels
  cannot be told apart. A `match` on `RociaDbError` already needs a wildcard
  arm, so nothing breaks.

### Changed

- **The crate speaks the rocia-db 1.1.0 contract**:
  `proto/upstream/v1/upstream.proto` is byte for byte the published
  `proto/v1.1.0/rocia.proto`. Over rocia-db 1.0.0 it adds the `ShortestPath`,
  `DeleteNode`, `BatchGetDoc` and `BatchPutDoc` RPCs, conditional writes on
  `PutDoc` and `PutNode`, a version on `GetDoc` and `GetNode` (a fingerprint
  of the stored content) and on `Stat` (the published upload, new on every
  committed upload, identical bytes included),
  the neighbor's and the edge's JSON on a neighbor read, byte ranges on
  `Download` and the `GT`/`GTE`/`LT`/`LTE` query operators, and changes no
  existing field. `proto/CONTRACT` reads `1.1.0`, and `scripts/check-proto.sh`
  also accepts a release candidate's version there. Every existing call keeps
  its signature and sends the same request, against any server. Against a
  1.1.0 server, two existing behaviours change on the server's side: more
  `ABORTED` around a busy node (next entries), and a download of a corrupt
  file — one of its stored chunks shorter than the chunk size the file was
  recorded with — fails with `INTERNAL` where 1.0 ran on to a `NOT_FOUND`. A
  missing chunk is still `NOT_FOUND`.
- **`FileMetadata`'s `PartialEq` now covers the new `version` field**, which
  a 1.1.0 server changes on every upload. Two `stat_file` results of the same
  bytes already compared unequal after a re-upload the server dated, since it
  stamps both dates with the commit time. Two cases are new: a re-upload that
  kept its dates with `FileUploadOptions::with_timestamps` (a restore run
  twice), equal in 2.0 and now unequal by `version`; and one unchanged file
  read once from a server older than rocia-db 1.1.0, whose `version` is
  `None`, and once from a 1.1.0 server — a value kept across the upgrade, or
  two reads reaching different instances during a rolling upgrade. Code that
  compared two `stat_file` results to detect a change of content should
  compare `checksum` (and `size_bytes`) instead; code that meant "has the file
  been re-uploaded" can compare `version` when both reads report one.
- **`Neighbor` is now a type this crate owns**, instead of the generated
  message re-exported. It is the 2.0.0 type exactly — the same two fields,
  derives, `serde` shape and protobuf encoding — so code that builds one with a
  struct literal or takes one apart with an exhaustive pattern still compiles.
  It keeps those two fields for the whole 2.x line: the neighbor's and the
  edge's JSON that the contract's `Neighbor` gained in 1.1.0 are read with
  `neighbor_entries_out` and `neighbor_entries_in` instead. Nothing to do for a
  caller.
- **`ABORTED` has a new cause on a rocia-db 1.1.0 `tikv` backend, now
  documented.** An `add_edge` locks both its endpoint nodes until it commits,
  and of an edge write and an overlapping `put_node`, `put_nodes`, node
  binding of `put_document` or `delete_node` on one of those nodes, whichever
  commits second fails with `ABORTED` — the node write as much as the edge
  write, likelier the busier the node. Retry either with the same call and the
  same `request_id`; replay an `add_edges` around such a node under
  `RociaDbClient::retry`, with an explicit `request_id` on every `EdgeInput`
  and a policy long enough to outlast a key an interrupted attempt still holds
  (300 s by default); see *Edges around a busy node* in
  `docs/errors-and-retries.md`. `batch_put_documents`, like `put_document`,
  gets the server's retries on a write conflict — five attempts in all, the
  first and four retries — before `ABORTED` surfaces.
- **The one-method rule now reads "one method per operation and per result
  shape".** The 1.1.0 additions that return another shape, or that a paginated
  or streaming call has no slot left to take, are sibling methods —
  `get_document_versioned`, `get_node_versioned`, `neighbor_entries_out`,
  `neighbor_entries_in`, `download_file_range` — so every existing method keeps
  its signature and its result type.
- **The `.proto` now comes from
  [`rociadb-sdks`](https://github.com/RociaDB/rociadb-sdks)**, the public home of
  the server's gRPC contract (the server repository is private), instead of this
  crate being the copy other SDKs mirror. The new `proto/CONTRACT` file names the
  contract version the copy must match, and a new `proto-contract` CI job,
  running `scripts/check-proto.sh`, fails when the copy drifts. `scripts/` is
  excluded from the published crate. Nothing changes for a caller.

### Removed

- `docs/typescript-parity.md`, and every reference to it in the README, the
  crate documentation and `docs/files.md`. This crate no longer documents other
  SDKs: which SDK supports what, at which version, and how they differ, is listed
  in `rociadb-sdks`.

### Fixed

- **A version, or its absence, describes the server instance that answered, now
  documented.** During a rolling upgrade, `get_document_versioned` or
  `get_node_versioned` can report a version from a 1.1.0 instance while the
  conditional write that follows reaches an older one, which ignores the
  condition and overwrites. So `Some` does not prove that `with_if_version` or
  `with_if_absent` will be honoured. Rely on conditions once no older instance
  is left, or write a document as a one-document `batch_put_documents`, which an
  older instance refuses with `UNIMPLEMENTED`. Likewise, one file can be read
  once with a `FileMetadata::version` and once without, and one page of
  `neighbor_entries_*` can carry payloads while the next carries none.
- **A comparison can leave documents out without an error, now documented.**
  `range_index_building` is not the only time rocia-db 1.1.0's range index is
  incomplete. A rocia-db 1.0 instance writes documents without entries in it, so
  in two cases a `query_documents` with a `Gt`, `Gte`, `Lt` or `Lte` filter on
  any field but `id` succeeds and can leave out any document whose current
  value a 1.0 instance wrote after the index's background fill had passed it
  (the fill indexes every value written before it reaches a document): during
  a rolling upgrade, once one 1.1 instance has
  filled the index, and after a downgrade to 1.0 and back. An `Eq`, `In` or
  `Contains` filter beside it does not help. This lasts until the server's
  operator reruns `POST /admin/index/rebuild` once no 1.0 instance is left. See
  *Comparisons* in `docs/documents.md`.
- **`FileMetadata::created_at` is the commit time of the published version, not
  the date of the first upload.** rocia-db stamps both dates of an upload that
  brings none with its commit time, a replacement included. `created_at`
  therefore equals `updated_at` for every file the server dated, and moves on
  every replacement. The docs, `stat_file`'s included, said it kept the first
  upload's date, and the `docs/files.md` example that called a file with `updated_at` later than
  `created_at` "replaced" never fired against a real server. Keep the first date
  yourself, or pass it back with `FileUploadOptions::with_timestamps`; to tell
  whether a file was re-uploaded, compare `version` when both reads report one.
  The test harness had the same mistake and now stamps both dates.
- **The *Changed* entry above on `FileMetadata` equality is corrected in
  place.** At the `v2.1.0` tag it said that two `FileMetadata` of the same bytes
  could now compare unequal, but a re-upload the server dated already made them
  unequal in 2.0. This release added two new cases: a re-upload that kept its
  dates with
  `FileUploadOptions::with_timestamps`, now unequal by `version`, and one
  unchanged file read from a server older than rocia-db 1.1.0 (`version` is
  `None`) and from a 1.1.0 server. Compare `checksum` and `size_bytes` to detect
  a change of content, and compare `version` only when both reads report one.
- **`FileMetadata::version` said a file stored before the server tracked
  versions reports `"legacy"`.** Only a file whose last upload predates
  rocia-db 1.0.0-rc.17, the server's upload generations, reports it; a file
  uploaded by rocia-db 1.0.0 already has a version of its own, which a 1.1.0
  server reports. Do not read `"legacy"` as "uploaded before 1.1.0".
  `docs/files.md` is corrected the same way.
- **`RociaDbBuilder::max_decoding_message_size` said a message over the ceiling
  "surfaces as a decode failure from tonic".** It is a `RociaDbError::Status`
  with code `OUT_OF_RANGE` and no `reason()`, never a `RociaDbError::Decode`,
  unlike the server's `OUT_OF_RANGE` for an offset past the end of a file
  (reason `out_of_range`). A request over the server's own size limit is
  refused the same reason-less way, by the server's tonic, and raising
  `max_decoding_message_size` does nothing for it. The call usually tells the
  two apart — a large write is the request, a large read the response — though
  a `query_documents` with a large filter can be either; the message names the
  limit it applied, and when that is not the client's ceiling, the server
  refused the request. The two can be equal (rocia-db 1.0 at its default
  limits applies exactly 4 MiB, the client's default); a retry from a client
  with a higher ceiling then tells, a refusal naming the same limit again being
  the server's. On a download the refused message is a chunk, so the error
  comes from the stream, not from the call that opens it. `batch_get_documents`
  and `docs/documents.md` now name the code too, and `RociaDbError::reason()` and
  `docs/errors-and-retries.md` no longer call `DEADLINE_EXCEEDED` the only
  status without a `reason`.
- **The size rules for `put_document`, `put_node`, `add_edge` and
  `batch_put_documents` promised `INVALID_ARGUMENT` for any payload or batch
  over the server's limits.** That holds only up to the largest request the
  server decodes at all, a limit it derives from its `limits.*` settings and
  never sets below 4 MiB. A larger request is refused by the server's tonic
  before the RPC runs, as a `RociaDbError::Status` with code `OUT_OF_RANGE` and
  no `reason()`, and raising `max_decoding_message_size` does nothing for it.
  Code that reads `INVALID_ARGUMENT` from one of these writes as "too big" has
  to read this `OUT_OF_RANGE` the same way. `docs/documents.md` and
  `batch_put_documents` now say so.
- **`download_file_range` was missing from the lists of calls it behaves like.**
  Exactly like `download_file_stream`, its opening call gets the pre-flight
  token refresh and one replay after `UNAUTHENTICATED`, and
  `request_timeout` does not apply to it. The crate documentation,
  `RociaDbBuilder::request_timeout`, `RociaDbClient::refresh_auth_token`,
  `RociaDbError::is_unauthenticated`, `docs/authentication.md`,
  `docs/transport.md` and `docs/files.md` now name it; wrap a range download in
  a `tokio::time::timeout` of your own if it needs a deadline.
- **The lists of what raises `RociaDbError::Validation` were incomplete, and one
  was wrong.** The documentation of `RociaDbError`, of its `Validation` variant
  and the table in `docs/errors-and-retries.md` now also name the refusals this
  release added, all raised before any call: an empty batch to
  `batch_get_documents` or `batch_put_documents`, an empty `if_version` (a write
  condition or a `DownloadRange`), and a `DownloadRange` with a zero `length`.
  The `Validation` documentation also said a size mismatch in `upload_file_chunked` could follow
  a file the server had already committed; since 2.0.0 the chunk that would
  complete the declared size is held back, so nothing is published and a file
  already stored under that `file_id` is unchanged. The guide's variant table no
  longer says every `Config` error comes before a connection: a missing `AUTH_*`
  value, a zero `request_timeout` or an OAuth2 HTTP client that cannot be built
  is reported after `build()` has connected. Nor do `RociaDbError::Config`,
  `RociaDbError::Connection` and `RociaDbBuilder::build`.
- **The server tries a conflicting document write five times in all, not five
  more times, now documented.** The docs and the *Changed* entry above on
  `ABORTED`, as the `v2.1.0` tag has them, promised `put_document`,
  `batch_put_documents` and `delete_document` five internal retries. rocia-db 1.1.0 runs the document's transaction at most five
  times — the first attempt and four retries, 10 to 80 ms apart — and only on a
  write conflict, not on the `request_id` bookkeeping around it. Nothing changes
  for a caller: `ABORTED` is still replayed. See `docs/errors-and-retries.md`.
- **`DocumentInput::value` said the server requires a JSON object; it does
  not.** A document body may be any JSON value, in a batch as with
  `put_document`. Only an object's top-level fields are indexed, so a document
  that is not an object is matched by no `search_documents` or `query_documents`
  filter on a field of its body. `docs/documents.md` now lists the rule with the
  other server-side rules.
- **The graph guide said `neighbor_entries_*` list a neighbor whose node was
  deleted, with no `node_json`; they do not list it at all**, because
  `delete_node` removes the node's edges in the same atomic write, unless an
  orphan edge leads to it (below).
  `NeighborEntry` and the guide also no longer put a `None` `node_json` down to
  a server "older than the cascade of `delete_node`": no rocia-db release
  deletes a node without its edges. An orphan edge comes from a store altered
  outside the API, or from a time when rocia-db 1.0 and 1.1 instances serve the
  same `tikv` keyspace — a rolling upgrade, or a rolling return to 1.0 — during
  which an `add_edge` served by a 1.0 instance, which does not lock its
  endpoint nodes, can commit an edge to the node a `delete_node` removes at the
  same moment. `delete_node`'s own documentation and the guide's *Deleting a
  node* section say so too.
- **`get_edge` called itself the only read that returns an edge's properties.**
  Against rocia-db 1.1.0 or later, `neighbor_entries_out` and
  `neighbor_entries_in` with `NeighborOptions::with_include_edges` return them
  for a whole page of neighbors in one call.
- **`list_tenants` said seven write calls register a tenant; rocia-db 1.1.0 has
  nine.** `batch_put_documents` and `delete_node` register it too, as
  `docs/tenancy.md` already said. Both now also say that a `delete_document`,
  `delete_node` or `delete_edge` that finds nothing still lists its tenant,
  empty, until the next garbage-collection pass. A `delete_file` that finds
  nothing registers nothing, and a failed registry write on the server leaves a
  tenant unlisted until its next write.
- **`docs/tenancy.md` said an admin-scoped token is refused on all 24 RPCs; the
  rocia-db 1.1.0 contract has 27**, as `docs/authentication.md` and the README
  already said. The token is refused on every one of them.
- **`Neighbor`'s `prost::Message` implementation is now documented as a foreign
  item.** Its fields, derives, `serde` shape and encoded bytes are kept for the
  2.x line. The `prost::Message` it implements is `prost` 0.14's, so calling
  `encode_to_vec` or `decode` on a `Neighbor` needs a direct dependency on that
  release line, on the terms of the crate's *Stability* section, which now lists
  it.
- The documentation of `RociaDbError::Decode` now says how a
  `batch_get_documents` decode failure names its document: the message leads
  with `documents[<index>]: `, its position among the documents found, not among
  the ones asked for.

## [2.0.0] - 2026-11-29

A breaking release. The public API is restructured around one method per
operation; authentication, transport and resilience gain the controls a
production deployment needs; the build no longer requires `protoc`; and the
documentation is rewritten and compiled as doctests. Nothing is deprecated —
the 1.0 names are gone, and the table below maps every one of them.

### Breaking

- **The public API is restructured around one method per operation.**
  Optional per-call parameters now travel in an options or input struct
  passed last, replacing the `_with_request_id` / `_with_node_binding` /
  `_as` sibling methods. Pagination keeps its positional
  `limit: Option<u32>, cursor: Option<&str>` convention, and
  `tenant_id: &str` stays the first argument of every tenant-scoped call.

  | 1.0 | 2.0 |
  | --- | --- |
  | `create_document(t, c, id, value, node_label, node_graph)` | `put_document(t, c, id, &value, DocumentWriteOptions::new().with_node_binding(NodeBinding::new(label, graph)))` |
  | `create_document_with_request_id(t, c, id, &value, node_label, node_graph, rid)` | `put_document(t, c, id, &value, DocumentWriteOptions::new().with_request_id(rid).with_node_binding(..))` |
  | `create_document_with_node_binding(t, c, id, value, binding)` | `put_document(t, c, id, &value, DocumentWriteOptions::new().with_node_binding(binding))` |
  | `create_document_with_node_binding_and_request_id(..)` | `put_document(t, c, id, &value, DocumentWriteOptions::new().with_request_id(rid).with_node_binding(binding))` |
  | `put_document(t, c, id, &value)` | `put_document(t, c, id, &value, DocumentWriteOptions::new())` |
  | `put_document_with_request_id(t, c, id, &value, rid)` | `put_document(t, c, id, &value, DocumentWriteOptions::new().with_request_id(rid))` |
  | `delete_document(t, c, id)` | `delete_document(t, c, id, WriteOptions::new())` |
  | `delete_document_with_request_id(t, c, id, rid)` | `delete_document(t, c, id, WriteOptions::new().with_request_id(rid))` |
  | `search_documents::<T>` with `value: &(impl Serialize + ?Sized)` | `search_documents::<T, V>` with `value: &V, V: Serialize + ?Sized` (a turbofish is now `::<Doc, _>`) |
  | `get_node(t, g, id) -> Value` | `get_node::<Value>(t, g, id)` |
  | `get_node_as::<T>(t, g, id)` | `get_node::<T>(t, g, id)` |
  | `get_edge(t, g, id) -> Edge<Value>` | `get_edge::<Value>(t, g, id)` |
  | `get_edge_as::<T>(t, g, id)` | `get_edge::<T>(t, g, id)` |
  | `put_node(t, g, id, &value)` | `put_node(t, g, id, &value, WriteOptions::new())` |
  | `put_node_with_request_id(t, g, id, &value, rid)` | `put_node(t, g, id, &value, WriteOptions::new().with_request_id(rid))` |
  | `add_edge(t, g, edge_id, from, to, label, &value)` | `add_edge(t, g, EdgeInput::new(edge_id, from, to, label, value))` |
  | `add_edge_with_request_id(t, g, edge_id, from, to, label, &value, rid)` | `add_edge(t, g, EdgeInput::new(..).with_request_id(rid))` |
  | `add_edge_with_input(t, g, edge)` | `add_edge(t, g, edge)` |
  | `delete_edge(t, g, id)` | `delete_edge(t, g, id, WriteOptions::new())` |
  | `delete_edge_with_request_id(t, g, id, rid)` | `delete_edge(t, g, id, WriteOptions::new().with_request_id(rid))` |
  | `neighbors_out(..) -> NeighborPage`, `.neighbors` | `neighbors_out(..) -> Page<Neighbor>`, `.items` |
  | `neighbors_in(..) -> NeighborPage`, `.neighbors` | `neighbors_in(..) -> Page<Neighbor>`, `.items` |
  | `upload_file(t, b, f, bytes: impl AsRef<[u8]>, opts)` | `upload_file(t, b, f, bytes: impl Into<Vec<u8>>, opts)` |
  | `upload_file_owned(t, b, f, bytes: Vec<u8>, opts)` | `upload_file(t, b, f, bytes, opts)` (a `Vec<u8>` still moves without a copy) |
  | `upload_file_chunked(t, b, f, size_bytes, checksum, chunks, opts)` | `upload_file_chunked(t, b, f, chunks, FileStreamUploadOptions::new(size_bytes, checksum))` |
  | `upload_file_chunked` with `chunks: Stream<Item = Vec<u8>>` | `chunks: Stream<Item = std::io::Result<bytes::Bytes>>` — pass a `tokio_util::io::ReaderStream` straight in, or wrap each piece as `Ok(Bytes::from(piece))` |
  | `stat_file(t, b, f) -> StatResponse` | `stat_file(t, b, f) -> FileMetadata` — the three data fields keep their names and types; `created_at` / `updated_at` are now `FileTimestamp`, whose `as_str()` is the string 1.0 handed over |
  | `delete_file(t, b, f)` | `delete_file(t, b, f, WriteOptions::new())` |
  | `delete_file_with_request_id(t, b, f, rid)` | `delete_file(t, b, f, WriteOptions::new().with_request_id(rid))` |
  | `FileUploadOptions { checksum: Option<Vec<u8>>, .. }` | `FileUploadOptions::new().with_checksum([u8; 32])` |
  | `FileStreamUploadOptions::default()` | `FileStreamUploadOptions::new(size_bytes, checksum)` — no `Default`, since neither of those two fields has a sensible one |
  | `NeighborPage` | `Page<Neighbor>` |
  | `rociadb_sdk::file::*`, `rociadb_sdk::graph::*` | `rociadb_sdk::*` (`file` and `graph` are private; `auth` is the only public module) |
  | `builder.host(..)` and the other setters: `&mut self -> &mut Self` | `self -> Self`: `RociaDbBuilder::new().host(..).disable_auth().build().await?`, and `let b = RociaDbBuilder::new().host(..);` now compiles |

- **`upload_file_chunked` takes a fallible chunk stream of `Bytes`.** Its
  `chunks` parameter is now
  `S: Stream<Item = std::io::Result<bytes::Bytes>> + Send + 'static` instead of
  `Stream<Item = Vec<u8>>`, and `bytes = "1"` is a new **regular dependency**
  because that item type is part of the public signature (`Bytes` is
  re-exported at the crate root, with the same stability caveat as `Streaming`
  and `Channel`, so no caller needs `bytes` as a direct dependency). Two things
  this buys, both of which the old signature made impossible:

  - a `tokio_util::io::ReaderStream` over a `tokio::fs::File`, a socket or a
    decompressor yields exactly this item, so it is passed in with **no**
    adaptation — no `map`, no `to_vec`, no collecting;
  - a read that fails partway through has somewhere to say so. It now fails the
    upload with the new `RociaDbError::Io`; previously a failing source could
    only end the stream early, and the upload was reported as a `Validation`
    size mismatch that blamed the caller's `size_bytes` for a disk that could
    not be read.

  Existing callers holding `Vec<u8>` pieces wrap each one:
  `stream::iter(pieces.into_iter().map(|p| Ok(Bytes::from(p))))`. The memory
  bound is unchanged — never more than one outgoing chunk buffered — and a
  `Bytes` item is still copied into that buffer, as any other bytes would be;
  the type is for what it makes easy at the call site, not to make the upload
  zero-copy. `bytes` is not a new crate in the dependency graph: `tonic`,
  `prost`, `h2` and `reqwest` all already pull it in.
- **`FileUploadOptions` and `FileStreamUploadOptions` are now
  `#[non_exhaustive]`.** In 1.0 both were plain structs assembled with a
  literal and `..Default::default()`; that no longer compiles from outside
  the crate. Build them with `new()` plus the chainable `with_*` setters
  instead. Their fields stay `pub` for reading, and both now derive
  `PartialEq + Eq`. Every other option, input and page type was already
  `#[non_exhaustive]` in 1.0.
- **A checksum is `[u8; 32]`, not `Vec<u8>`.** `FileUploadOptions::checksum`
  is `Option<[u8; 32]>` and `FileStreamUploadOptions::checksum` is
  `[u8; 32]`, so the length is checked by the compiler and the runtime
  "checksum must be exactly 32 bytes" `Validation` error is gone. The
  SHA-256 digest is still computed for you when `FileUploadOptions::checksum`
  is `None`. Callers holding a `Vec<u8>` convert with
  `<[u8; 32]>::try_from(v.as_slice())`.
- **`stat_file` returns the SDK's own `FileMetadata`, and `StatResponse` is no
  longer re-exported.** The three data fields are unchanged in name and type
  (`size_bytes: u64`, `content_type: String`, `checksum: Vec<u8>`), so only code
  that *named* the response type, or that read the timestamps as strings, has to
  change:

  | 1.0 | 2.0 |
  | --- | --- |
  | `let stat: StatResponse = client.stat_file(..).await?;` | `let metadata: FileMetadata = client.stat_file(..).await?;` |
  | `stat.created_at` (a `String`) | `metadata.created_at.as_str()`, or `metadata.created_at` wherever a `Display` will do |
  | parse `stat.updated_at` yourself | `metadata.updated_at.system_time()?` — see the Added section |

  The reason for the change is the timestamps. Both are `string` on the wire and
  **nothing in the `.proto` states their format**, so the SDK cannot offer a
  parsed type without betting every `stat_file` call on a guess about the server.
  An SDK-owned struct lets them be a type that keeps the raw string and parses
  only when asked, which costs a caller one accessor — not the call — when the
  server formats them some other way. The generated types re-exported at the
  crate root are down to four (`CollectionInfo`, `Neighbor`, `UploadRequest`,
  `DownloadResponse`), and the English documentation the build script used to
  attach to `StatResponse` and its fields now lives on `FileMetadata`.
- **`add_edge` now defaults its `request_id` to `add_edge:<uuid>`** instead
  of a bare UUID with no prefix — on the single-item and batch paths alike.
  It was the only write whose generated key carried no operation prefix. A
  caller that parsed those keys, or replayed one recorded from 1.0, sees a
  different shape; the server's dedup scope already includes the operation,
  so nothing about deduplication changes.
- **Logging levels changed.** The SDK no longer emits `info!` on routine
  success or `error!` on routine failure: a library hands the error back and
  lets the caller decide how to log it. Every RPC now emits exactly one
  `debug!` line with its identifying fields (tenant, collection/graph/bucket,
  ids, counts) and no payloads. The six remaining `warn!` lines are
  `disable_auth()`, a non-`https` token URL, a failed background token
  refresh, a token response with no `expires_in`, a token refresh that
  failed after an `UNAUTHENTICATED` response, and a failed pre-flight token
  refresh before a streaming RPC. A deployment that relied on the
  `info!`/`error!` lines must lower its filter for this crate's target to
  `debug`.
- **Secrets are `secrecy::SecretString`, not `String`.** The OAuth2 client
  secret and the bearer token are redacted by every formatter and zeroized
  when dropped, which changes three signatures in `auth`:

  | 1.0 | 2.0 |
  | --- | --- |
  | `TokenManager::new(http, token_url: String, client_id: String, client_secret: String)` | `TokenManager::new(http, token_url: String, client_id: String, client_secret: SecretString)` |
  | `fetch_token(http, token_url: &str, client_id: &str, client_secret: &str)` | `fetch_token(http, token_url: &str, client_id: &str, client_secret: &SecretString)` |
  | `TokenResponse { access_token: String, .. }` | `TokenResponse { access_token: SecretString, .. }` (read it with `ExposeSecret::expose_secret`) |

  `RociaDbBuilder::auth_client_credentials` keeps `impl Into<String>` and
  wraps the secret on arrival, so builder code is unchanged. `SecretString`
  and `ExposeSecret` are re-exported at the crate root.
- **`TokenResponse` deserialization is lenient, and `expires_in` /
  `token_type` are no longer required.** `expires_in` accepts a whole or
  fractional JSON number, or either written as a string (`"3600"`), and when
  absent assumes 300 seconds with a `warn!` instead of failing the whole
  token fetch; `token_type` defaults to `"Bearer"` and its case is preserved
  (RFC 6749 §7.1 makes it case-insensitive). A present `expires_in` that is
  not a usable number at all is still an error. An IdP whose response was
  previously rejected now works.
- **New `RociaDbError::Config` variant**, and the errors that were mis-filed
  under `Connection` and `Validation` moved into it. `Connection` now means a
  genuine dial or transport failure only, and `Validation` a client-side data
  rule on one call's arguments only.

  | Failure | 1.0 variant | 2.0 variant |
  | ------- | ----------- | ----------- |
  | missing host, host with a path / query / fragment, unparseable host URL | `Connection` | `Config` |
  | missing `AUTH_TOKEN_URL` / `AUTH_CLIENT_ID` / `AUTH_CLIENT_SECRET` | `Connection` | `Config` |
  | a TLS configuration the endpoint rejects | `Connection` | `Config` |
  | zero connect timeout (and the new zero request timeout) | `Validation` | `Config` |
  | failed dial, DNS failure, refused connection | `Connection` | `Connection` |
  | zero page limit, oversized file, chunk/size mismatch | `Validation` | `Validation` |

  The internal `RociaDbError::connection(message)` constructor (no source)
  is gone; `Config` has `RociaDbError::config` in its place. Code matching
  on `Connection { .. }` for a configuration mistake must match
  `Config { .. }` instead — the enum is `#[non_exhaustive]`, so a wildcard
  arm keeps compiling either way.
- `tokio` is now depended on with only the features the library itself needs
  (`io-util`, `rt`, `sync`, `time`, `macros`); 1.0 asked for
  `rt-multi-thread`, which moved to `[dev-dependencies]`. A consumer that
  relied on this crate enabling `rt-multi-thread` for them — through Cargo's
  feature unification — must now enable it on their own `tokio` dependency.
- **`UploadRequest` gains `created_at` and `updated_at`**, from the
  rocia-db 1.0.0 contract the `.proto` is now synced with. It is the
  generated message `upload_file_stream` takes, so a struct literal that
  names every field stops compiling: end it with `..UploadRequest::default()`,
  which also keeps it compiling the next time the contract grows. Leave both
  fields empty unless the upload restores a file's dates (see *Added*).
- **`reqwest` 0.12 → 0.13.** `auth::fetch_token` and `auth::TokenManager::new`
  take a `reqwest::Client`, so a caller who builds their own must build it from
  `reqwest` 0.13. `RociaDbBuilder::build` is unaffected: it builds its own.
- **The rustls crypto provider is `aws-lc-rs`, not `ring`**, for both the gRPC
  channel (tonic's `tls-aws-lc`) and the OAuth2 client (reqwest 0.13's
  `rustls`). Both use the process-wide `CryptoProvider` when the application
  has installed one, and fall back to aws-lc-rs explicitly otherwise, so
  nothing has to be installed, and an application that also enables rustls's
  `ring` feature for its own use keeps working. Building aws-lc-rs needs a C
  compiler, as `ring` did; on Linux no CMake, and on Windows no NASM. The
  OAuth2 client now verifies certificates through `rustls-platform-verifier`
  instead of loading the native roots itself: still the operating system's
  trust store, which the gRPC channel also reads.

### Added

- **Compatibility with rocia-db 1.0.0.** `proto/upstream/v1/upstream.proto`
  is a byte-for-byte copy of the server's `proto/rocia/v1/rocia.proto` at
  `v1.0.0`, which adds two things to the contract; both are now reachable.
- **`DocumentPage::ids`**: the id each document on a `list_documents`,
  `search_documents` or `query_documents` page is stored under, `ids[i]`
  naming `items[i]`. The id lives in the document's key, not its body, so
  this is the only way to learn it for a document whose JSON does not carry
  it. Empty from a server older than 1.0.0, which does not send it; any
  other length that does not match `items` is refused as
  `RociaDbError::Decode` rather than mispaired.
- **`FileUploadOptions::with_timestamps` and
  `FileStreamUploadOptions::with_timestamps`**, with the `created_at` /
  `updated_at` fields they set: record the dates a file had elsewhere — a
  restore, a copy between installations — instead of the time of the
  upload. Leave them unset for a new file. The server stores them as written
  and `stat_file` returns them unchanged; it refuses a value that is not
  RFC 3339, one without the other, or a `created_at` later than
  `updated_at`, with `INVALID_ARGUMENT` before any chunk is written. A server
  older than 1.0.0 ignores both silently. `impl From<FileTimestamp> for
  String` lets a `FileMetadata` from `stat_file` feed them directly.
- **The 1.0.0 `reason` values are documented**, on `RociaDbError::reason`
  and in `docs/errors-and-retries.md`: `tenant_purging`,
  `installation_purging` and `installation_purged` (`FAILED_PRECONDITION`),
  `storage_quota_exceeded` and `disk_full` (`RESOURCE_EXHAUSTED`), and
  `write_timeout`, `storage_unavailable` and `purge_marks_stale`
  (`UNAVAILABLE`), with which of them to replay. `RetryPolicy`'s
  `with_retry_unavailable` documentation now says that a server-side
  `UNAVAILABLE` can follow a write that landed, which is why it only suits
  writes with a caller-supplied `request_id`.
- **`RociaDbBuilder::max_decoding_message_size`**, which lifts tonic's 4 MiB
  ceiling on a single decoded message. That ceiling was previously unreachable
  from the public API — `build_with_channel` does not help, because the limit
  lives on the generated clients rather than on the `Channel` — so one document
  over 4 MiB, or a page of twenty averaging 210 KB, failed to decode with no
  recourse, and the wire contract explicitly promises nothing about download
  chunk sizes. Applies to all four services or to none. Leave it unset and
  tonic's default stands.
- **`Code` and `Status` are now re-exported at the crate root.** Both were
  already public API — `RociaDbError::Status` carries a `Status` in a public
  field and `RociaDbError::code` returns a `Code` — so branching on a gRPC code,
  the most common thing a caller does with an error, required taking `tonic` as
  a direct dependency. The same stability caveat as the other re-exports applies.
- `WriteOptions` (`request_id`) and `DocumentWriteOptions` (`request_id`,
  `node_binding`): the per-call options every write now takes. Both are
  `#[non_exhaustive]`, `Debug + Clone + Default + PartialEq + Eq`, with
  `new()` and chainable `with_*` setters. `WriteOptions`' documentation is
  the single place where the generated idempotency key of *every* write is
  stated, and every write links to it.
- `FileUploadOptions::new`, `with_content_type`, `with_checksum`,
  `with_request_id`, and `FileStreamUploadOptions::new(size_bytes, checksum)`,
  `with_content_type`, `with_request_id`.
- `RociaDbBuilder::request_timeout(Duration)`: a deadline for every unary
  RPC. Opt-in, with no default. Each attempt both carries a `grpc-timeout`
  header (so the server can abandon the work) and is wrapped in a
  `tokio::time::timeout` (which also covers decoding the response body,
  unlike tonic's own header-phase enforcement); either way the call fails
  with a `Status` error whose `code()` is `DeadlineExceeded`. A zero value is
  rejected by `build()`. The streaming upload and download paths are
  deliberately not covered.
- `RociaDbBuilder::tls_config(ClientTlsConfig)`, replacing the default
  `ClientTlsConfig::new().with_native_roots()` — for a private CA, mTLS, or
  an overridden verification domain. tonic only applies TLS to an `https://`
  host.
- `RociaDbBuilder::http2_keep_alive(interval, timeout)`, mapping to tonic's
  `http2_keep_alive_interval` / `keep_alive_timeout` /
  `keep_alive_while_idle(true)` — for a connection held open through
  something that reaps idle flows.
- `RociaDbBuilder::build_with_channel(Channel)`: build a client on a channel
  the caller already has (custom connector, Unix socket, balanced list,
  in-process test server), skipping host validation and dialing while keeping
  the whole auth setup and the request deadline.
- `RociaDbBuilder::max_file_bytes(u64)`: the largest file `upload_file` and
  `upload_file_chunked` will send. **Defaults to 5 GiB**, unchanged from 1.0
  where the same number was a hard-coded constant — so no existing upload
  starts or stops being rejected. It only **mirrors** the server's configurable
  `limits.max_file_bytes`, which the client cannot read and which always has
  the final say: setting it below the server's limit turns an oversized upload
  into an immediate local `RociaDbError::Validation` instead of a transfer that
  fails after minutes, and setting it above merely moves the failure
  server-side. A zero value is rejected by `build()` and `build_with_channel()`
  with `RociaDbError::Config`, like a zero timeout, before any socket is
  opened. The `Validation` message now names the configured ceiling instead of
  saying "5 GiB"; `upload_file_stream` still validates nothing at all.
- `RetryPolicy` (`#[non_exhaustive]`, `Debug + Clone + PartialEq + Eq +
  Default`, with `new()`, `with_max_attempts`, `with_base_delay`,
  `with_max_delay`, `with_retry_unavailable`) and
  `RociaDbClient::retry(&policy, op)`, which replays a closure while it fails
  with `ABORTED` (and `UNAVAILABLE` when enabled), waiting an exponentially
  increasing, fully jittered delay between attempts and returning the last
  error once the attempts are exhausted. The jitter is derived from a v4
  UUID's random bytes, so no `rand` dependency was added.
- `RociaDbError::is_not_found()` and `RociaDbError::is_invalid_argument()`,
  alongside the existing `is_unauthenticated` / `is_permission_denied` /
  `is_already_exists` / `is_aborted`.
- `RociaDbClient::download_file_verified(tenant_id, bucket, file_id)`: the
  verifying counterpart of `download_file`. It calls `stat_file` first,
  streams the download while hashing it with SHA-256, and checks the byte
  count against `size_bytes` and the digest against the stored `checksum`
  before returning the buffer. The buffer is pre-allocated from the reported
  size, capped at 64 MiB so a server reporting an absurd `size_bytes` cannot
  make the client reserve gigabytes up front. **What it proves**: the bytes
  received are the bytes the uploader *declared* — the server never verified
  the uploader's checksum against the payload, so this catches storage
  corruption, truncation and partial overwrites, and not an uploader whose
  declared digest never matched its own bytes. `download_file` and
  `download_file_stream` link to it where they describe that asymmetry.
- `RociaDbClient::download_file_verified_to(tenant_id, bucket, file_id, writer)`
  where `writer: &mut W, W: tokio::io::AsyncWrite + Unpin + ?Sized`: the same
  verification with **no buffer at all**. It stats first, hashes and writes each
  chunk as it arrives, bails the moment the byte count overshoots `size_bytes`
  (without writing that chunk), checks the size then the digest, flushes, and
  returns the number of bytes written — so a 5 GiB file costs one chunk of
  memory rather than 5 GiB. `?Sized` means a `&mut dyn AsyncWrite + Unpin` works
  as well as a `tokio::fs::File`, a `BufWriter`, a socket or a `Vec<u8>`.
  `download_file_verified` is now this method pointed at a `Vec<u8>` (which is
  itself an `AsyncWrite`), so the hashing and both checks exist once; its capped
  pre-allocation is unchanged.

  Two things to know. **A failed verification has already written bytes**: a
  digest is only known at the last byte, so `SizeMismatch` / `ChecksumMismatch`
  arrive with most or all of the file already in your writer, and discarding it
  is yours to do — download to a temporary name and rename on `Ok`. And a
  writer that refuses a chunk, or fails the final flush, surfaces as
  `RociaDbError::Io` with `context: "writing the downloaded file"`. What a match
  proves is exactly what `download_file_verified` proves, and no more.
- `FileMetadata`, the type `stat_file` now returns: `#[non_exhaustive]`,
  `Debug + Clone + PartialEq + Eq`, with `size_bytes`, `content_type`,
  `checksum`, `created_at` and `updated_at` all `pub` for reading. No
  constructor and no setters — it is a value the server produced, not a request
  a caller builds.
- `FileTimestamp`, the type of `FileMetadata::created_at` and
  `FileMetadata::updated_at`: `#[non_exhaustive]`,
  `Debug + Clone + PartialEq + Eq`, wrapping the raw string the server sent.
  - `as_str()` and `Display` hand that string back verbatim, whatever it is.
  - `system_time()` parses it into a `std::time::SystemTime`, and `unix_nanos()`
    into an `i128` of nanoseconds since the epoch. Both parse on every call
    (nothing is cached) and both run one parser, so they accept and reject
    exactly the same strings. `chrono::DateTime<Utc>` and `time::OffsetDateTime`
    each implement `From<SystemTime>`, so either is one hop away; this crate
    depends on neither, and the parser is hand-written with no new dependency.
  - The format is **RFC 3339** — a four-digit date, a `T` (either case) or a
    single space, a 24-hour time, optional fractional seconds of any length (the
    first nine kept, the rest truncated rather than rounded), and a `Z`, `z` or
    `±hh:mm` offset — with every field range-checked against the proleptic
    Gregorian calendar. Anything else is rejected, **a missing offset included**.
    RFC 3339 is what the SDK assumes because it is the conventional wire form
    for an instant carried as a string, not because the schema says so: a server
    writing another format still exposes it through `as_str()`, and only these
    two methods stop working.
  - A failure is `RociaDbError::Decode` with `context` `"file timestamp"`,
    quoting the offending value (bounded in length) and saying what is wrong
    with it. It is raised by the accessor rather than by `stat_file`, so an
    unreadable timestamp never fails a call or hides the rest of the response.
  - Two decisions worth knowing: a **leap second** (`:60`, which RFC 3339
    allows) is rejected, because Unix time has no separate instant to map one to
    and moving it by a second silently would be worse; and an instant **before
    1970** is supported, as `UNIX_EPOCH - Duration` from `system_time()` and as a
    negative number from `unix_nanos()`.
- `RociaDbError::Io { context: &'static str, source: std::io::Error }`, for an
  I/O handle the caller supplied, raised by two calls that its `context` tells
  apart. `"the upload chunk stream"` is `upload_file_chunked` when its `chunks`
  stream yields an `Err` — a read that failed on the caller's own file or
  socket. Nothing further is pulled from the stream, the upload is abandoned (so
  the server, which publishes a file only once it has the whole stream, stores
  nothing), and this error is reported **ahead of** whatever status the server
  returned for the stream that then ended early — the same error-slot precedence
  the size-mismatch check already had. `"writing the downloaded file"` is
  `download_file_verified_to` when the writer it is filling refuses a chunk or
  fails to flush. `Display` folds in the `io::Error`, which stays reachable as
  the `source` for a caller that needs its `kind()`.
- `RociaDbError::ChecksumMismatch { expected: Vec<u8>, actual: Vec<u8> }` and
  `RociaDbError::SizeMismatch { expected: u64, actual: u64 }`, raised only by
  the two verified downloads. Two flat variants rather than one nested
  `Integrity` value, so a caller branches with one match arm per failure and
  reads the numbers straight off it. The size is checked first (a truncated
  transfer fails both, and the byte count is the more actionable report);
  `Display` renders the two digests as lowercase hex, and both carry raw
  bytes so nothing has to be decoded to compare them.
- **Token handling for the two streaming RPCs**, which previously got none at
  all.

  - `TokenManager::ensure_fresh(margin: Duration) -> Result<()>`: refresh the
    cached token only when less than `margin` of its advertised lifetime is
    left, and return immediately otherwise. The manager now records *when* each
    token was fetched alongside the `expires_in` the IdP reported, so what is
    left of a lifetime is a value it can compute; a refresh that is due goes
    through `refresh_now`, so concurrent callers are still coalesced into one
    fetch.
  - **Every** streaming call — all three uploads and every download — runs that
    check before opening, with a five-second margin. Five seconds is enough
    because a gRPC server validates the bearer token once, when it accepts the
    call: a transfer that outlives its token keeps running, so the margin only
    has to cover the gap between reading the cached token and the server
    checking it. A pre-flight refresh that fails is a `warn!` and the call
    proceeds with the cached token, which may well still be valid.
  - `upload_file` now **retries once** on `UNAUTHENTICATED`, exactly as a unary
    RPC does: it holds its buffer in an `Arc`, so the request stream is rebuilt
    without copying the file, and the replay carries the **same** `request_id`,
    which is what makes it safe — the server deduplicates on it, so a replay
    that lands on an upload it had already committed is absorbed rather than
    written twice.
  - The call that **opens** a download does too, so `download_file_stream`,
    `download_file`, `download_file_verified` and `download_file_verified_to`
    all recover from one `UNAUTHENTICATED`. A server that rejects a server-streaming call answers
    before any message exists, so that rejection resolves the opening call
    itself and there is nothing consumed to replay around. No `grpc-timeout`
    header is sent (`request_timeout` still does not apply to a transfer).
  - `upload_file_chunked` and `upload_file_stream` get the pre-flight refresh
    only, and their documentation now says why: the request stream belongs to
    the caller, and h2 begins writing body frames as soon as the call opens, so
    "nothing has been consumed yet" is not a state the SDK can establish.
    Recover with `refresh_auth_token()` and a freshly built stream.
- `RociaDbClient::neighbor_nodes_out<T>` and
  `RociaDbClient::neighbor_nodes_in<T>`:
  `(tenant_id, graph, node_id, label, limit, cursor) -> Result<Page<NeighborNode<T>>>`.
  One `neighbors_*` page, then the node payload of each neighbor *on that
  page* fetched concurrently (at most 10 in flight, order preserved) and
  decoded into `T`. The work is bounded by `limit` rather than by the node's
  degree, and the cursor is the one `neighbors_out` / `neighbors_in` issued,
  with the same scoping rules. `get_outgoing_neighbor_nodes` /
  `get_incoming_neighbor_nodes` keep their all-pages behaviour, now
  documented as unbounded with a pointer here, and both shapes share one
  fan-out helper.
- `impl Debug for RociaDbClient`, reporting the host the client was built for
  and whether auth is enabled — never a token, a client id, or a secret.
- Crate-root re-exports so configuring the SDK needs no extra direct
  dependency: `Channel` and `ClientTlsConfig` (from `tonic`), `SecretString`
  and `ExposeSecret` (from `secrecy`). The same stability caveat as
  `Streaming` applies.
- `#![forbid(unsafe_code)]` and `#![warn(missing_docs)]` on the crate, and doc
  comments on every public item the latter reported — the fields of `Page`,
  `DocumentPage`, `NodeBinding`, `DocumentQueryFilter`, `DocumentQuerySort`,
  `NodeInput`, `EdgeInput`, `Edge`, `NeighborNode`, `FileUploadOptions`,
  `FileStreamUploadOptions`, `TokenResponse` and the `RociaDbError` variants,
  plus the variants of `DocumentQueryOperator` and
  `DocumentQuerySortDirection`.
- English documentation on the generated types re-exported at the crate root
  (`CollectionInfo`, `Neighbor`, `UploadRequest`, `DownloadResponse`) and on each
  of their fields, describing the wire semantics. It is attached by the build
  script, so it is regenerated with the code rather than drifting from it. The
  file metadata's own documentation moved to `FileMetadata` with the type.
- A `docs/` directory of guides — authentication, errors and retries,
  documents, graph, files, pagination, tenancy and authorization, transport
  and TLS, and parity with the TypeScript SDK — carrying the reference
  material the 1.0 README held in one 1 159-line file. `docs/` ships in the
  published package, and the crate documentation lists the guides by path.
- Every code example in `README.md` and in `docs/` is compiled by
  `cargo test`, through `#[cfg(doctest)] #[doc = include_str!(..)]` items in
  `src/lib.rs`. An example that stops matching the API now fails the build
  instead of misleading a reader.
- An integration test suite (`tests/documents.rs`, `tests/graph.rs`,
  `tests/files.rs`, `tests/auth.rs`, `tests/resilience.rs`,
  `tests/shared_client.rs`, on a shared `tests/support/`) that runs the real
  client path — builder, channel, bearer interceptor, generated client, the
  unary helper, JSON decoding — against an in-process tonic server
  implementing all four services and a mock OAuth2 identity provider served
  by hyper. Both bind `127.0.0.1:0`, so the suite is loopback-only,
  parallel-safe and needs nothing installed; the server reproduces the parts
  of the contract the SDK depends on (cursor pagination, `total_count`, the
  `(from, label, to)` edge uniqueness rule, idempotent deletes, the 1 MiB
  upload chunk cap, a checksum length check that never looks at the bytes,
  and the `reason` trailing metadata on every error) and offers scripted
  per-RPC failures, per-RPC delays and a recorder of every request and its
  `authorization` header.
- `.github/workflows/ci.yml`: formatting, Clippy, tests, a documentation
  build with `RUSTDOCFLAGS="-D warnings"`, an MSRV job on Rust 1.85, and a
  `cargo deny` job.
- `deny.toml`: RustSec advisories, a permissive-only licence allow-list,
  duplicate and wildcard bans as warnings, and crates.io as the only allowed
  source.
- `secrecy` 0.10 as a dependency (MSRV 1.60, dual Apache-2.0/MIT, one
  transitive crate — `zeroize`, already in the graph via rustls).
- This changelog.

### Changed

- **`protoc` is no longer required to build.** The build script compiles the
  `.proto` with [`protox`](https://docs.rs/protox), a pure-Rust protobuf
  compiler, so `cargo build` works on a bare toolchain — no system package, no
  `PROTOC` environment variable, on a developer machine, in CI, or on docs.rs.
- `google.protobuf.Empty` now maps to `()` instead of `pbjson_types::Empty`.
  This is invisible in the SDK's own API (no public signature named it), but it
  is what allows the dependency below to go away.
- The vendored well-known-type `.proto` files under `proto/google/` were
  deleted; `protox` supplies them. `proto/upstream/v1/upstream.proto` is
  unchanged and still mirrors the server repository byte for byte.
- **Module layout.** Each service's RPCs and types live with each other:
  documents in `document.rs`, graph in `graph.rs`, files in `file.rs`, tenants
  in `tenant.rs`, retries in `retry.rs`. `lib.rs` keeps only the crate
  documentation, the builder, the client (with its auth methods), `Page`,
  `WriteOptions` and the private helpers the modules share. Everything public
  is re-exported at the crate root, so the namespace is flat and `auth` is the
  only public module — the paths `rociadb_sdk::file::..` and
  `rociadb_sdk::graph::..` no longer exist.
- Every unary RPC now goes through one private helper on the client, which
  wraps the request, applies the per-call deadline, refreshes and retries once
  on `UNAUTHENTICATED`, and maps a failed `tonic::Status` — so none of that is
  repeated at twenty call sites. The refresh-and-retry half of it is shared, and
  the deadline is a parameter: the same core serves the call that opens a
  download (with no deadline) and, through the one helper that decides whether
  to replay, `upload_file`'s re-send of its own request stream. The `Upload` RPC
  is the only place left that calls a generated client directly, because its
  request is a stream rather than a cloneable message.
- **The library's `tokio` dependency enables `io-util`.** It is what
  `download_file_verified_to` drives the caller's writer with: the `AsyncWrite`
  trait in its signature needs no feature, but the `AsyncWriteExt::write_all`
  and `AsyncWriteExt::flush` it calls live behind that one. Nothing is added to
  the dependency graph or to `Cargo.lock` — tokio declares `io-util =
  ["bytes"]`, and `bytes` is already a direct dependency of this crate.
- The neighbor page size used while walking every page in
  `get_outgoing_neighbor_nodes` / `get_incoming_neighbor_nodes` is a documented
  named constant instead of a literal `50` repeated at two call sites. The
  value is unchanged.
- **`build.rs` runs a second codegen pass**, writing server-only stubs
  (`build_server(true).build_client(false)`, the same `type_attribute` and
  documentation settings) into `$OUT_DIR/test_server/` for the integration
  tests to `include!`. The library's own generated code is unchanged and
  stays client-only — its `tonic` has no server feature, and the one in
  `[dev-dependencies]` does. The `.proto` is still compiled once: the
  `FileDescriptorSet` is cloned between the two passes. A consumer pays a few
  tens of milliseconds inside a build script that measures around 150 ms in
  total, and compiles none of the second pass's output.
- `README.md` is rewritten for the 2.0 API and cut from 1 159 lines to a
  quick start plus the conventions that apply everywhere; the reference
  material moved to `docs/`.
- **The minimum supported Rust version is lowered from 1.88 to 1.85**, the
  oldest the 2024 edition allows, so the crate builds on every toolchain from
  February 2025 on. A consumer needs to do nothing: their own MSRV-aware
  resolver picks the newest release of each dependency that builds on their
  toolchain. The floor is measured, not declared: CI re-resolves the
  dependencies for 1.85 and runs the whole test suite on it. `u32::is_multiple_of`
  (stable from 1.87) gave way to `%` in the leap-year check, and the `tonic`,
  `reqwest` and `sha2` requirements stay at the lowest release that works
  (`0.14.2`, `0.13`, `0.11`), since tonic 0.14.6+ and sha2 0.11.1+ need 1.88.
  This repository's own `Cargo.lock` is not held back by the lower floor:
  `.cargo/config.toml` lets `cargo update` take the newest release of
  everything, and the development toolchain in `mise.toml` is the latest
  stable.
- `sha2` 0.10 → 0.11 and, at build time, `protox` 0.9 → 0.10. Neither appears
  in a public signature; the `sha2` example in `docs/files.md` is unchanged and
  compiles against 0.11.
- `Cargo.toml`'s `exclude` list now also drops `.github`, `deny.toml` and
  `mise.toml` from the published package. `CHANGELOG.md` and `docs/` are
  deliberately included.
- New development dependencies, all of them crates the graph already carried
  (only features and five small crates — `axum`, `axum-core`, `matchit`,
  `mime`, `httpdate` — are added to `Cargo.lock`, and nothing changes for a
  consumer building the library): `tonic` with `server` + `router`, `hyper`
  with `http1` + `server`, `hyper-util` with `tokio`, `http-body-util`,
  `tokio-util` with `io` (for the `ReaderStream` the upload tests hand to
  `upload_file_chunked`), and `net` + `test-util` + `rt-multi-thread` + `fs` on
  `tokio`.

### Removed

- Every 1.0 method the table above maps away, with no `#[deprecated]` shim:
  `create_document`, `create_document_with_request_id`,
  `create_document_with_node_binding`,
  `create_document_with_node_binding_and_request_id`,
  `put_document_with_request_id`, `delete_document_with_request_id`,
  `get_node_as`, `get_edge_as`, `put_node_with_request_id`,
  `add_edge_with_request_id`, `add_edge_with_input`,
  `delete_edge_with_request_id`, `upload_file_owned` and
  `delete_file_with_request_id`.
- The `NeighborPage` type, replaced by `Page<Neighbor>`.
- The `pbjson-types` dependency, which existed only to name
  `google.protobuf.Empty`, and the `pbjson`, `chrono` and `num-traits` crates
  it pulled into every consumer's build with it. Across the whole of 2.0,
  `cargo tree -e normal` goes from 166 crates to 163: those four out,
  `secrecy` in.
- The `mise.toml` `protoc` tool entry, and every `PROTOC=` instruction in the
  crate documentation, `AGENTS.md` and `README.md`.
- The crate-wide `#![allow(clippy::doc_lazy_continuation)]`; the
  documentation it silenced was reflowed instead.

### Fixed

- **`upload_file_chunked` now agrees with the server about what happened.**
  Three ways it did not, all of them in how the rechunker measured the declared
  `size_bytes` against the bytes it actually had:

  - *An over-declared upload could publish a truncated file.* The overshoot was
    measured against the single chunk about to go out rather than against every
    declared byte in hand, so when `size_bytes` was an exact multiple of 1 MiB
    the chunk that *completed* the total was legal on its own, went out, and gave
    the server a whole stream to commit — the excess was noticed one iteration
    later. The caller got a `Validation` error for a file published under their
    own `file_id`, truncated. The check now covers buffered and pending bytes,
    and the chunk completing the total waits until the source confirms it has
    nothing more, so nothing is published for an upload the client refuses.
  - *A source failing after its last byte failed the upload.* Every declared byte
    had already gone out, so the server committed a complete, valid file and the
    call still returned `RociaDbError::Io` — which a caller reading as "nothing
    was written" would delete or re-queue. That failure is now logged at `warn!`
    and the server's verdict returned.
  - *And that forgiveness was inconsistent.* Its condition was bytes already
    *sent*, so it held only at an exact 1 MiB multiple: at any other size the
    tail was still buffered and the identical failure came back as `Io`. It is
    now measured against bytes *read*, which is what
    `docs/errors-and-retries.md` always described.

  **One deliberate exception:** a `size_bytes` of zero is never forgiven. It
  satisfies "every declared byte is in hand" before the source is read at all, so
  forgiving there would publish an empty file — and publishing replaces whatever
  that `file_id` held, in one atomic swap. A caller whose size computation
  wrongly returned zero, and whose source then failed, would have destroyed the
  stored file and been told `Ok`. A zero-byte upload whose source simply *ends*
  is unaffected and still succeeds.

  If you were relying on the idempotency key to recover from the first of these:
  on a server that deduplicates by `request_id` as the wire contract describes, a
  corrected retry reusing the key of the call that published the truncated file
  would have been absorbed rather than replacing it. The test harness models that
  contract, so the SDK's behaviour under a deduplicating server is covered;
  whether a given deployment matches it is that deployment's claim, not something
  this crate can verify.
- **Concurrent token refreshes now coalesce when the refresh fails, not only
  when it succeeds.** The generation counter advanced only after a token was
  installed, so a failing identity provider left every caller queued on the
  refresh lock convinced its own snapshot was current — and the lock is held
  across the HTTP round trip, so N callers waited behind one another at up to 30
  seconds each. Fifty tasks recovering from one expired token meant the fiftieth
  blocked for the sum of the other forty-nine, however short its
  `request_timeout`. A coalesced caller now inherits the concurrent attempt's
  outcome, including its error; one arriving after an attempt has settled still
  makes its own, so a failure cannot wedge the client.
- **`token_url` and `client_id` no longer reach any log line, error message or
  `Debug` output.** Three paths leaked them, none through a secret-carrying
  field, so `SecretString` could not help: the non-https warning logged the URL
  outright; `reqwest`'s `Display` appends `" for url (..)"`, carrying the whole
  endpoint into the error a *caller* sees and into the SDK's own warning on a
  failed background refresh; and `RociaDbBuilder` derived `Debug`, printing both
  values in cleartext. The builder's `Debug` now reports whether each credential
  field is set, and nothing more.
- **`upload_file` no longer blocks a runtime worker while hashing.** SHA-256 over
  a multi-gigabyte buffer ran inline with no await point in it, starving every
  other task on that worker. Buffers over 1 MiB are now hashed on the blocking
  pool; a caller-supplied checksum and smaller buffers are unchanged.
- **`TokenManager::spawn_refresh` no longer panics on a zero interval.**
  `tokio::time::interval` rejects a zero period, and it did so inside the spawned
  task, where the panic reached nobody: it aborted the refresh task and left the
  client with no background refresh and no error. The period is now floored at
  one second.
- `RociaDbError::Io`'s message no longer calls every failure a read. The
  download case rendered "failed to read writing the downloaded file", which is
  both nonsense and the wrong direction — it writes to the caller's writer. It
  now reads "writing the downloaded file failed: ...".
- Documentation corrections where the text described a safer contract than the
  code delivers: `Validation` is not always raised before a network call (a
  chunk-stream size mismatch cannot be), `Config` is not always raised before a
  connection is attempted (`build` dials before reading the `AUTH_*` variables
  or validating `request_timeout`), `is_unauthenticated` does not mean streaming
  calls were never retried (`upload_file` and the call that opens a download
  are), `reason()` is `None` for the SDK's own client-side `DEADLINE_EXCEEDED`,
  the `tls_config` guide's example left the client with no trust anchors at all,
  and the crate's stability caveat omitted the `serde` and `serde_json` items in
  its public API.
- `RociaDbError::Connection` no longer implies it can arrive from a reset
  connection mid-call. It comes from the initial dial and from nowhere else:
  once a client exists its channel is established, so a connection later
  refused, reset or lost arrives as a `Status` carrying `UNAVAILABLE` — which is
  also the code `RetryPolicy` retries on, so code matching on `Connection` to
  decide whether to retry a transport failure was matching on a variant it would
  never see. Now enforced by a test.
- `download_file` documents that nothing bounds what it allocates. It never
  stats the file, there is no ceiling to configure, and `max_file_bytes` gates
  uploads only, so calling it on a file whose size you do not control hands that
  endpoint your process's memory. The three bounded alternatives, and what
  bounds each, are now named alongside it. No behaviour change.
- `list_tenants` no longer suggests it may be access-controlled. It is not:
  any authenticated data-plane token can call it, exactly as `docs/tenancy.md`
  already said. Living on its own service is what would let a policy be added
  later, not evidence that one exists — so the listing is not privileged
  information.
- Updated `h2` to 0.4.19 in `Cargo.lock` for RUSTSEC-2026-0258 (unbounded empty
  DATA frames, reachable through both `tonic` and `reqwest`).
- Updated `rustls` to 0.23.45 (and `rustls-webpki` to 0.103.15) in `Cargo.lock`
  for GHSA-2mjx-qc3c-rqvc, reachable through both `tonic` and `reqwest`. A patch
  bump within the same major version, so nothing in this crate's API or its MSRV
  changes.
- **A failed background token refresh no longer waits out the whole regular
  interval.** It used to wait for the next tick — 400 seconds for the IdP's
  600-second tokens — so a single failed refresh guaranteed a window in which
  every RPC failed with `UNAUTHENTICATED`. Consecutive failures now back off
  exponentially with jitter (roughly 1 s, 2 s, 4 s, 8 s, 16 s, then 30 s,
  each drawn from the upper half of its ceiling) until one succeeds, then the
  task returns to the normal cadence. `request_refresh()` keeps waking the
  task during a backoff, and each failure is reported once as a `warn!`
  carrying the error, the consecutive-failure count and the next delay.
- **The OAuth2 HTTP client has timeouts.** It was built with
  `reqwest::Client::new()`, which has none, so an IdP that accepted the TCP
  connection and never answered could hang `build()` — and every later
  `refresh_auth_token()`, each while holding the refresh lock — forever. It
  now carries the builder's connect timeout and a 30-second request timeout.
- **A unary RPC answered `UNAUTHENTICATED` now refreshes the token and
  retries once, automatically**, when auth is enabled. The refresh is
  coalesced with any already in flight; a refresh that itself fails is
  reported as a `warn!` and the original `UNAUTHENTICATED` is returned; the
  call is never retried more than once.
- **A streaming upload or download no longer starts on a token that is about to
  be rejected**, and two of them recover from a rejection on their own. Both
  streaming RPCs used to get nothing: no pre-flight refresh, no retry, so a
  transfer begun seconds before a token expired — or begun while the background
  refresh task was failing — failed with `UNAUTHENTICATED` and left the caller
  to notice. Every streaming call now refreshes first when little of the
  token's lifetime is left, `upload_file` replays its own buffer once under the
  same `request_id`, and the call that opens a download replays once too. See
  the Added section for which call gets what, and why
  `upload_file_chunked`/`upload_file_stream` cannot be replayed for you.
- **A failed read from an `upload_file_chunked` source is no longer reported as
  a size mismatch.** With the old `Stream<Item = Vec<u8>>` item type a source
  that hit an I/O error could only end early, and the upload failed with a
  `Validation` error naming byte counts — pointing at the caller's `size_bytes`
  rather than at the disk that could not be read. The item type is now
  `std::io::Result<Bytes>` and the error surfaces as `RociaDbError::Io` carrying
  the original `std::io::Error`.

## [1.0.0] - 2026-09-01

First stable release. See the
[repository history](https://github.com/RociaDB/rociadb-core-sdk-rust/commits/main)
for what it contained.
