# Documents

Seven methods, all inherent on `RociaDbClient`: `put_document`,
`get_document`, `delete_document`, `list_documents`, `search_documents`,
`query_documents` and `list_collections`. Every one of them takes
`tenant_id` first and `collection` second.

## Writing and reading one document

```rust,no_run
use rociadb_sdk::{DocumentWriteOptions, RociaDbBuilder, WriteOptions};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Product {
    sku: String,
    label: String,
}

# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
let product = Product { sku: "sku-123".into(), label: "Widget".into() };

client
    .put_document("tenant-1", "products", "sku-123", &product, DocumentWriteOptions::new())
    .await?;

// Decodes straight into the requested type; `serde_json::Value` works too.
let stored: Product = client.get_document("tenant-1", "products", "sku-123").await?;
println!("{} / {}", stored.sku, stored.label);

client
    .delete_document("tenant-1", "products", "sku-123", WriteOptions::new())
    .await?;
# Ok(())
# }
```

`put_document` is a **complete replacement, not a partial merge**: `value`
becomes the document's entire body. Writing an object that leaves out fields
the current version has deletes them, the same way writing a shorter file
over a longer one truncates what used to follow. The server has no merge or
patch operation to fall back on — read the existing document with
`get_document`, apply the change to the decoded value, and write the
complete result back, under a condition if someone else may write it too.

### Writing without overwriting

Two clients that read the same document, each change a field and write it
back erase each other's change, and neither is told. A **write condition**
closes that gap: read the document with its version, and write it back only
if it still has that version.

```rust,no_run
use rociadb_sdk::DocumentWriteOptions;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Account {
    balance: i64,
    /// The operations already applied, so that none is applied twice.
    #[serde(default)]
    applied: Vec<String>,
}

# #[tokio::main]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# let client = rociadb_sdk::RociaDbBuilder::new().disable_auth().build().await?;
// One id for the whole operation, kept across attempts: see below.
let deposit = "deposit-7f3a";
loop {
    let read = client
        .get_document_versioned::<Account>("tenant-1", "accounts", "acc-1")
        .await?;
    let Some(version) = read.version else {
        return Err("this server reports no version, so it cannot write conditionally".into());
    };
    let mut account = read.value;
    if account.applied.iter().any(|id| id == deposit) {
        // An earlier attempt landed, even if its answer never arrived.
        break;
    }
    account.balance += 10;
    account.applied.push(deposit.to_owned());
    let options = DocumentWriteOptions::new()
        .with_request_id(deposit)
        .with_if_version(version);
    match client
        .put_document("tenant-1", "accounts", "acc-1", &account, options)
        .await
    {
        Ok(()) => break,
        // Written by someone else since the read: read it again.
        Err(error) if error.is_version_mismatch() => continue,
        Err(error) => return Err(error.into()),
    }
}
# Ok(())
# }
```

`with_if_version(version)` writes only if the stored document still has that
version; otherwise the call fails with `FAILED_PRECONDITION`, reason
`version_mismatch` (`is_version_mismatch()`), including when the document
was deleted since. `with_if_absent()` creates and never replaces: a taken id
fails with `ALREADY_EXISTS` (`is_already_exists()`). A write carries one
condition at most, so the last of the two setters called wins. **A refused
write writes nothing**, and with a node binding the node is not written either.

The version fingerprints the stored content, so two documents with the same
content have the same version. It is opaque: compare it for equality only.
The listings report none; read the one document you mean to rewrite with
`get_document_versioned`.

Keep **one `request_id` for the whole loop**, and **record the operation in
the document** as well. The server does not keep the key of a refused write,
so the next attempt under the same key is judged afresh. A write that landed
but whose answer was lost usually did keep it, and the next attempt is then
absorbed as a replay before its now-stale version is even compared.

Usually, not always. The server lets the key go when the write committed but
recording it as done failed, and when a write fails without its outcome being
known — `UNAVAILABLE`, reason `write_timeout` or `storage_unavailable`, after
which the write may still have landed. A call cancelled by its deadline holds
its key for up to `gc.request_lease_secs` (300 s by default): attempts meanwhile
fail with `ABORTED`, and the next one after it runs afresh. In each case an
attempt judged afresh compares the stale version, is refused with
`version_mismatch`, and reads back a balance that already includes the
deposit — which is why the loop checks `applied` before adding 10 again. A
key makes a single write safe to replay; it cannot make a read-modify-write
loop exactly-once on its own, because only the document can say what was
applied to it. (A real schema would bound that list, or keep one document per
operation.)

The server compares and writes atomically: of two writers that pass the same
version, one succeeds. On a deployment of several instances, a read served
from a cache the invalidation has not reached yet can return a version
already replaced; the write is then refused, because storage judges the
condition, never the cache, and a read a moment later returns the right one.

**A server older than rocia-db 1.1.0 ignores the condition and writes
anyway.** Its reads report no version, which `get_document_versioned` returns
as `None` — the sign to look for, as in the loop above. **During a rolling
upgrade, `Some` proves less**: it says that the instance which answered the
read runs 1.1, not that the write will reach one. A write that reaches an
instance still on 1.0 overwrites whatever is stored and succeeds, so the
loop is safe only once no older instance is left. Until then, send the write
as a one-document `batch_put_documents`, which an older instance refuses
with `UNIMPLEMENTED` instead of writing it without its condition; it binds no
graph node. An empty version is refused before anything is sent, with
`RociaDbError::Validation`.

`delete_document` is **idempotent**: deleting an id that does not exist
succeeds rather than returning `NOT_FOUND`, and so do `delete_node`,
`delete_edge` and `delete_file`. No deletion in this API reports a missing target, so a caller
who got `collection` or `document_id` wrong is not told so. Read the
document first when you need to know whether it was there.

An unknown `document_id` on `get_document` is `NOT_FOUND` — see
[errors and retries](errors-and-retries.md).

## Batches of documents

```rust,no_run
use rociadb_sdk::{DocumentInput, DocumentRef, WriteOptions};
use serde_json::{Value, json};

# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = rociadb_sdk::RociaDbBuilder::new().disable_auth().build().await?;
// All or nothing: both documents are written, or neither is.
client
    .batch_put_documents(
        "tenant-1",
        vec![
            DocumentInput::new("orders", "o-1", json!({"total": 30})).with_if_absent(),
            DocumentInput::new("customers", "c-9", json!({"orders": 4})),
        ],
        WriteOptions::new().with_request_id("checkout-o-1"),
    )
    .await?;

// One read, one state of the storage: never half of a batch.
let batch = client
    .batch_get_documents::<Value>(
        "tenant-1",
        &[DocumentRef::new("orders", "o-1"), DocumentRef::new("customers", "c-9")],
    )
    .await?;
for document in &batch.documents {
    println!("{}/{}: {}", document.collection, document.id, document.value);
}
for missing in &batch.missing {
    println!("{}/{} is not there", missing.collection, missing.id);
}
# Ok(())
# }
```

`batch_put_documents` writes several documents of one tenant, across
collections, in **one transaction**. Each follows the rules of a
`put_document` — complete replacement, an optional condition — but **one
refusal refuses the whole batch**: a condition that fails, an invalid body, the
storage quota. The server's message names the document by its rank
(`docs[3]: …`) with the code and reason that document alone would have had, so
`is_version_mismatch()` and `is_already_exists()` work as for a single write.
Fix or drop that document and send the batch again. It binds no graph node,
and it is one RPC — unlike `put_nodes` and `add_edges`, which send one call per
item and are not atomic.

The batch's one `request_id` covers the **ordered list of documents**: the
same list under the same key is a replay and is absorbed, the same key over
another list writes. A refused batch does not use up its key. Left unset, the
key is `batch_put_documents:<uuid>`.

`batch_get_documents` returns every document asked for in exactly one of two
lists, `documents` and `missing`, each in the order of the request. **A
missing document is not an error.** Each found document carries its
`version`, ready for `with_if_version`. All are read on one state of the
storage, so a batch written together comes back together or not at all; the
server's document cache is bypassed for that reason.

An empty batch is a `RociaDbError::Validation`, before any call. The server's
limits are configurable and its own to enforce, all as `INVALID_ARGUMENT`: at
most `limits.max_batch_docs` documents (100 by default), no document named
twice, and for a write each body at most `limits.max_doc_bytes` and all of
them together at most `limits.max_batch_bytes` (8 MiB by default) — except a
request larger than the server decodes at all, which its tonic refuses before
the RPC runs with `OUT_OF_RANGE` and no `reason()`. A read's
response carries every document found — up to a hundred times the size of
one. A response over the client's `RociaDbBuilder::max_decoding_message_size`
(4 MiB unless the builder raised it) fails the whole call with a
`RociaDbError::Status` of code `OUT_OF_RANGE` and no `reason()`, and none of
the documents is returned: ask for fewer per call, or raise the ceiling. On
the server's TiKV backend a batch over 4 MiB can fail with `INTERNAL`.

Both need **rocia-db 1.1.0** or later: an older server answers
`UNIMPLEMENTED`, and a write then has to go one `put_document` at a time.

## Binding a graph node to a document

`DocumentWriteOptions::with_node_binding` makes the same call also upsert
the graph node `"{label}:{document_id}"` in the binding's graph, carrying
`{"collection": .., "id": ..}` as its properties, so the document can be
reached by graph traversal:

```rust,no_run
# use rociadb_sdk::{DocumentWriteOptions, NodeBinding, RociaDbBuilder};
# use serde_json::json;
# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
client
    .put_document(
        "tenant-1",
        "products",
        "sku-123",
        &json!({"sku": "sku-123", "label": "Widget"}),
        DocumentWriteOptions::new()
            .with_node_binding(NodeBinding::new("product", "catalog"))
            .with_request_id("reindex-job-42:sku-123"),
    )
    .await?;
// The node written above is "product:sku-123" in the "catalog" graph.
# Ok(())
# }
```

`NodeBinding` carries `label` and `graph` as one value because the two are
same-typed and therefore transposable: "one without the other" is not
representable, and the only place a transposition can happen is the single
`NodeBinding::new(label, graph)` call.

**The second write is not atomic with the first.** The document is written
first and the node second, so a failed node write leaves the document in
place without its binding. Both writes deliberately share one `request_id` —
the server's dedup scope includes the operation, so the `PutDoc` and
`PutNode` markers cannot collide — which makes replaying the whole call under
the **same** `request_id` safe: the document write that landed is absorbed and
the node is written. Callers that need both or neither either retry that way,
or treat a document without its expected node as needing repair.

Retrying that way takes a `request_id` of your own. The generated one is new
on every call, so with a condition the retried document write is judged
afresh against a version it has itself replaced, and refused — the node still
unwritten. Without a condition, a retry under a new key rewrites the same
document and then the node, which is harmless. Even under the same key the
server can let the key of a landed write go, as *Writing without overwriting*
explains: a conditional retry refused with `version_mismatch` after a failed
node write is ambiguous, so read the document back to tell whether yours
landed.

## Listing, searching and querying

Three reads return a `DocumentPage<T>` (`items`, `next_cursor`,
`total_count`, `ids`) and follow the shared rules in
[pagination](pagination.md).

```rust,no_run
use rociadb_sdk::{
    DocumentQueryFilter, DocumentQueryOperator, DocumentQuerySort,
    DocumentQuerySortDirection, RociaDbBuilder,
};
use serde_json::{Value, json};

# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
// Every document in a collection.
let listed = client
    .list_documents::<Value>("tenant-1", "products", Some(50), None)
    .await?;
println!("{} of {}", listed.items.len(), listed.total_count);

// Exact match on one indexed field. `T` is the decoded document type and
// `V` the type of the value searched for, so the turbofish is `::<T, _>`.
let matched = client
    .search_documents::<Value, _>("tenant-1", "products", "sku", &json!("sku-123"), None, None)
    .await?;
# let _ = matched;

// Several filters, combined with AND, plus sorting.
let filters = [
    DocumentQueryFilter::new("status", DocumentQueryOperator::Eq, vec![json!("active")]),
    DocumentQueryFilter::new(
        "tier",
        DocumentQueryOperator::In,
        vec![json!("gold"), json!("silver")],
    ),
];
let sort = [DocumentQuerySort::new("label", DocumentQuerySortDirection::Asc)];
let queried = client
    .query_documents::<Value>("tenant-1", "products", &filters, &sort, Some(50), None)
    .await?;
# let _ = queried;
# Ok(())
# }
```

`DocumentQueryOperator` is `Eq`, `In`, `Contains`, or one of the four
comparisons `Gt`, `Gte`, `Lt` and `Lte`; `DocumentQuerySortDirection` is
`Asc` or `Desc`. How many values an operator expects is the server's
contract, not the SDK's: `Eq`, `Contains` and the comparisons take one, `In`
takes the set to match. Filters combine with logical **AND**, and results are
always tie-broken by document id, so the ordering is total and stable across
pages.

### Comparisons

```rust,no_run
use rociadb_sdk::{DocumentQueryFilter, DocumentQueryOperator};
use serde_json::{Value, json};

# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = rociadb_sdk::RociaDbBuilder::new().disable_auth().build().await?;
// Everything created on 6 December, UTC: two comparisons on one field.
let filters = [
    DocumentQueryFilter::new("created_at", DocumentQueryOperator::Gte, vec![json!("2026-12-06")]),
    DocumentQueryFilter::new("created_at", DocumentQueryOperator::Lt, vec![json!("2026-12-07")]),
];
let that_day = client
    .query_documents::<Value>("tenant-1", "orders", &filters, &[], Some(50), None)
    .await?;
# let _ = that_day;
# Ok(())
# }
```

A comparison takes one bound, a JSON number or string, and **keeps only
values of the bound's type**: `Gt 3` matches `5` and `5.0` but never the
string `"9"`, a `null`, or a document without the field. A string bound
compares byte by byte, which is what orders ISO 8601 dates written in one
format. A `null`, boolean, array or object bound is `INVALID_ARGUMENT`.

Several comparisons on one field narrow to one range of the server's range
index. On `id`, a comparison only narrows what another filter selected: on
its own it is refused like a `Contains` term too short to index.

Right after an upgrade from a release without the range index, the server
fills it in the background for the documents already written. Until then, a
query whose only indexable filters are comparisons is refused with
`UNAVAILABLE`, reason `range_index_building`: retry later, or add an `Eq`,
`In` or `Contains` filter, whose candidates the comparison then narrows. A
fresh install has nothing to wait for.

**That refusal is not the only time the index is incomplete, and the other
times are silent.** A release without the range index — rocia-db 1.0 —
writes documents without index entries, and once the index has been filled
nothing refuses a comparison over them: during a rolling upgrade, as soon as
one 1.1 instance has filled it while others still run 1.0, and after a
downgrade to 1.0 and back. A comparison on any field but `id` then succeeds
and can leave out any document whose current value a 1.0 instance wrote after
the fill had passed it — an
`Eq`, `In` or `Contains` filter beside it does not help, the comparison still
being answered from the index — until the server's operator reruns its range
index rebuild (`POST /admin/index/rebuild`) once the last 1.0 instance has
stopped. It never returns a document that does not match, and a query
without a comparison is not affected.

The comparisons need **rocia-db 1.1.0** or later: an older server refuses a
query that uses one with `INVALID_ARGUMENT`.

### Which document is which: `ids`

A document's id lives in its key, not in its body, so `ids[i]` is the id
`items[i]` is stored under — the only way to learn it for a document whose
JSON does not repeat it, or whose own `id` field names something else.
Pair them with `zip`; the order is the page's, which for `query_documents`
is the sort order. A server older than rocia-db 1.0.0 does not send them,
and `ids` is then empty; from 1.0.0 on it always has the length of `items`.

```rust,no_run
# use rociadb_sdk::RociaDbBuilder;
# use serde_json::Value;
# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
let page = client
    .list_documents::<Value>("tenant-1", "products", None, None)
    .await?;
for (id, document) in page.ids.iter().zip(&page.items) {
    println!("{id}: {document}");
}
# Ok(())
# }
```

### What `total_count` costs

Not the same on the three methods, because the server computes it
differently for each:

| Method | Cost |
| ------ | ---- |
| `list_documents` (`ListDoc`) | **free** — a running per-collection counter, updated on every write |
| `search_documents` (`FindByField`) | a count over the matching field-index entries |
| `query_documents` (`QueryDoc`) | **expensive** — the server only knows the total once it has filtered the *complete* candidate set, on every single call |

Never call `query_documents` in a loop just to get a number; fetch it once
and cache it if the same query is issued repeatedly. Prefer `list_documents`
when there is nothing to filter.

## Listing collections

`list_collections` returns a `Page<CollectionInfo>`, and each entry's
`count` is that maintained counter — free to read regardless of collection
size, which makes this the natural starting point for a dashboard:

```rust,no_run
# use rociadb_sdk::RociaDbBuilder;
# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
let collections = client.list_collections("tenant-1", Some(50), None).await?;
for info in &collections.items {
    println!("{} holds {} documents", info.collection, info.count);
}
# Ok(())
# }
```

Only collections holding at least one document are listed.

## Server-side rules

These are enforced by the server and, except where noted, not re-checked
client-side, so they surface as `INVALID_ARGUMENT` or `NOT_FOUND` from the
RPC itself.

| Rule | Detail |
| ---- | ------ |
| Identifier length (all RPCs) | Every field that becomes a storage-key segment — `tenant_id`, `collection`, `id`, `field`, `graph`, `node_id`, `edge_id`, `from`, `to`, each `via` waypoint of `shortest_path` (named `via[i]`), `label`, `bucket`, `file_id`, `request_id` — is rejected beyond **256 UTF-8 bytes** with `INVALID_ARGUMENT`, naming the offending field and the limit. Length counts bytes of the value as sent, not characters, so a multi-byte identifier is capped sooner than its character count suggests. The check runs at the boundary, before any key is built, so an oversized identifier never surfaces as `INTERNAL` from storage. |
| JSON payload size | The encoded payload of `put_document`, `put_node` and `add_edge` must not exceed the server's `limits.max_doc_bytes`, **2 MiB by default**. Larger payloads are `INVALID_ARGUMENT`, up to the largest request the server decodes at all — a limit it derives from its `limits.*` settings, never below 4 MiB. Over that, the server's tonic refuses the request before the RPC runs, with `OUT_OF_RANGE` and no `reason()`; see [*Reading a status*](errors-and-retries.md#reading-a-status). |
| Document body | Any JSON value — an object, an array or a scalar; unlike a node's, it need not be an object. Only the top-level fields of an object are indexed, so a document that is not an object is matched by no `search_documents` or `query_documents` filter on a field of its body, though `get_document` and `list_documents` still return it. |
| `search_documents` value | Must serialize to a JSON **scalar** — a string, number, bool or null. An object or array is `INVALID_ARGUMENT`. |
| `query_documents` with `Contains` | Case-insensitive substring match, but a term shorter than **3 characters is not indexable**. A query in which *no* filter is indexable is refused with `INVALID_ARGUMENT` rather than served from a full scan — pair a short term with an `Eq` or `In` filter on another field. |
| Write conditions | `with_if_version` with a version that is no longer the stored one is `FAILED_PRECONDITION`, reason `version_mismatch`; `with_if_absent` on a taken id is `ALREADY_EXISTS`. Either way nothing is written. An empty version is rejected client-side with `RociaDbError::Validation`. See [Writing without overwriting](#writing-without-overwriting). |
| `query_documents` with a comparison | One bound, a number or a string; any other bound is `INVALID_ARGUMENT`, and so is a comparison on `id` with no other indexable filter. While the range index is being built after an upgrade, a query with no indexable filter but comparisons is `UNAVAILABLE`, reason `range_index_building`. See [Comparisons](#comparisons). |
| Page limits | `limit == 0` is rejected client-side with `RociaDbError::Validation`; the server's own ceiling (`limits.max_page_size`, 200 by default) is its to enforce. See [pagination](pagination.md). |

The graph-side rules — node payloads having to be JSON objects, edge
endpoints having to exist, and the `(from, label, to)` uniqueness rule —
are in [graph](graph.md).
