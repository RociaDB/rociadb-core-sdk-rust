# Graph

Nodes and edges live under a `(tenant_id, graph)` pair. A graph has no
independent existence in the server's data model: it comes into being the
moment its first node is written, and disappears when its last one is
removed.

## Nodes

```rust,no_run
use rociadb_sdk::{NodeInput, RociaDbBuilder, WriteOptions};
use serde_json::{Value, json};

# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
client
    .put_node(
        "tenant-1",
        "catalog",
        "product:sku-1",
        &json!({"sku": "sku-1"}),
        WriteOptions::new(),
    )
    .await?;

// Decodes into any DeserializeOwned type; pass `Value` when the shape is
// not known up front.
let node: Value = client.get_node("tenant-1", "catalog", "product:sku-1").await?;
println!("{node}");

// A batch, with bounded concurrency and one idempotency key per item.
let nodes = vec![
    NodeInput::new("product:sku-2", json!({"sku": "sku-2"})),
    NodeInput::new("product:sku-3", json!({"sku": "sku-3"}))
        .with_request_id("import-42:sku-3"),
];
client.put_nodes("tenant-1", "catalog", nodes).await?;
# Ok(())
# }
```

`node_id` is the **complete** node id (`"product:sku-1"`), not a
`(label, id)` pair for the SDK to reassemble: `label:id` is a usage
convention the server does not enforce and the SDK does not recompose. An
unknown `node_id` on `get_node` is `NOT_FOUND`.

Like a document write, `put_node` replaces the node's properties outright
rather than merging them. The server requires the payload to be a JSON
**object** — never a scalar or an array.

### Writing a node conditionally

`NodeInput` takes the same two conditions as a document write —
`with_if_version`, with the version `get_node_versioned` returned, and
`with_if_absent` — with the same refusals: `is_version_mismatch()` and
`is_already_exists()`, and nothing written. `put_node` takes none, so a
single conditional node goes through `put_nodes` as a batch of one:

```rust,no_run
use rociadb_sdk::NodeInput;
use serde_json::{Value, json};

# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = rociadb_sdk::RociaDbBuilder::new().disable_auth().build().await?;
let read = client
    .get_node_versioned::<Value>("tenant-1", "catalog", "product:sku-1")
    .await?;
if let Some(version) = read.version {
    client
        .put_nodes(
            "tenant-1",
            "catalog",
            [NodeInput::new("product:sku-1", json!({"sku": "sku-1", "stock": 4}))
                .with_if_version(version)],
        )
        .await?;
}
# Ok(())
# }
```

In a larger batch each item carries its own condition, and a refused one
stops the batch like any other error. [Writing without
overwriting](documents.md#writing-without-overwriting) has the full
read-modify-write loop and the rules for its idempotency key; they hold for
nodes too. A server older than rocia-db 1.1.0 reports no version and writes
regardless of the condition — and during a rolling upgrade, a version read
from a 1.1 instance does not stop a `put_nodes` from reaching one of those,
so rely on a node condition only once no older instance is left.

### Deleting a node

```rust,no_run
use rociadb_sdk::WriteOptions;

# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = rociadb_sdk::RociaDbBuilder::new().disable_auth().build().await?;
client
    .delete_node("tenant-1", "catalog", "product:sku-1", WriteOptions::new())
    .await?;
# Ok(())
# }
```

`delete_node` takes **every edge that touches the node** with it —
outgoing, incoming and self-loops — in the same atomic write. Afterwards
`get_node` is `NOT_FOUND` and `list_nodes` no longer names the node. Once
every instance runs rocia-db 1.1.0, the server, which refuses an edge to a
missing node, leaves none dangling either: no neighbor read leads to the node,
and a node written again under the same id starts with no edges. While
rocia-db 1.0 instances still serve the same `tikv` keyspace, though — a
rolling upgrade, or a rolling return to 1.0 — an `add_edge` served by one of
them, which does not lock its endpoint nodes, can commit an edge to the node
even after `delete_node` has returned. That edge stays: a neighbor read still
leads to the deleted node, with no payload (see **A `None` payload** below),
and a node written again under the same id starts with it.

The cost follows the node's **degree**, not the size of the graph: three keys
per edge, all in one transaction. For a node with a great many edges, delete
them in batches with `delete_edge` first if one large write matters to you.

Like every delete on this API it is **idempotent**: an absent node succeeds,
so a replay after a lost response is not reported as a failure, and neither is
a wrong `node_id`. Read the node first with `get_node` when you need to know
whether it existed. On a deployment of several instances, another instance can
still serve the node from its cache until the server's invalidation message
reaches it.

`delete_node` needs **rocia-db 1.1.0** or later; an older server answers
`UNIMPLEMENTED`.

## Edges

```rust,no_run
use rociadb_sdk::{Edge, EdgeInput, RociaDbBuilder, WriteOptions};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Serialize, Deserialize)]
struct Belongs {
    weight: u32,
}

# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
client
    .add_edge(
        "tenant-1",
        "catalog",
        EdgeInput::new(
            "edge-1",
            "product:sku-1",
            "group:grp-1",
            "belongs_to",
            json!({"weight": 1}),
        ),
    )
    .await?;

// The five fields of `Edge<T>` are exactly what `EdgeInput` carries, in the
// same orientation, so an edge read back feeds straight into a write.
let edge: Edge<Belongs> = client.get_edge("tenant-1", "catalog", "edge-1").await?;
println!("{} -[{}]-> {} ({})", edge.from, edge.label, edge.to, edge.value.weight);

client
    .add_edge(
        "tenant-1",
        "catalog",
        EdgeInput::new(
            edge.edge_id,
            edge.from,
            edge.to,
            edge.label,
            json!({"weight": edge.value.weight + 1}),
        ),
    )
    .await?;

client
    .delete_edge("tenant-1", "catalog", "edge-1", WriteOptions::new())
    .await?;
# Ok(())
# }
```

`EdgeInput` names `from` and `to` rather than taking them positionally for a
reason: they are same-typed, and a transposed pair persists the edge in the
reverse direction with no error whenever both endpoint nodes exist. The
`edge_id` is raw — do not prefix it with `label`.

`get_edge` reads one edge's **properties** — the JSON carried on a relation:
a weight, a status, a date. `neighbors_out` / `neighbors_in` name the
neighbor and the edge id only; to read the properties of every edge on a
page of neighbors in the same call, use `neighbor_entries_out` /
`neighbor_entries_in` with `with_include_edges(true)` (see [Neighbors with
their payloads](#neighbors-with-their-payloads)). The properties come back in the shape they were written in, not as
the bytes originally sent: the server normalizes JSON on write (object keys
sorted, whitespace stripped). `edge_id` on the returned `Edge<T>` is echoed
from the argument the read was made with; the server does not repeat it in
the response. Unlike `get_node`, this read is not served from a server-side
cache — every call reaches storage.

An unknown `edge_id` is `NOT_FOUND`. An edge id is scoped to one
`(tenant_id, graph)` pair: the same id under another graph, or for another
tenant, is a different edge and therefore absent.

`delete_edge` is **idempotent**: deleting an edge that is not there succeeds
and touches nothing, so a wrong `edge_id` is not reported either. Read the
edge first — with `get_edge`, `neighbors_out` or `neighbors_in` — when you
need to know whether it existed.

### Endpoints must exist

`add_edge` and `add_edges` fail with `NOT_FOUND` if `from` or `to` does not
already exist as a node in the graph. Create both endpoint nodes first.

### A `(from, label, to)` triplet names at most one edge

The adjacency index is keyed by the triplet and does **not** carry the edge
id. So:

- adding a *second* edge over a triplet another edge already holds fails
  with `ALREADY_EXISTS` — the one non-auth code this SDK treats as an
  expected outcome to branch on (`RociaDbError::is_already_exists`). Retry
  with a fresh `edge_id`, or a different `label` / `to`; the same arguments
  will fail identically every time.
- reusing the **same** `edge_id` over its own triplet is allowed and
  replaces that edge's properties — which is what makes replaying a
  successful `add_edge` harmless.
- a known `edge_id` may also change endpoints or label: its former adjacency
  is retracted in the same transaction.

## Batches

`put_nodes` and `add_edges` take anything
`IntoIterator<Item = NodeInput>` / `IntoIterator<Item = EdgeInput>` — a
`Vec` in the common case — and issue at most **10 calls in flight at once**.

Items are consumed in the order given, and duplicate ids are **not** merged:
both are sent. Items with different ids run fully concurrently against each
other, but items sharing an id are dispatched strictly one after another —
the next call for that id is not sent until the previous one's response
comes back. That makes last-item-wins genuinely true for a duplicate id,
rather than a race between two in-flight calls whose completion order the
network decides.

**Neither batch is atomic, and each stops at the first error.** In-flight
requests are cancelled and the error does not say which items had already
succeeded. To resume, replay the same sequence with the same `request_id`
values used the first time: the server deduplicates on
`(tenant, operation, target, request_id)`, so already-applied writes are
recognized and skipped rather than reapplied, and only the writes that never
landed actually happen. The target — the node id or the edge id — is part of
that key, so two different items in one batch are never confused with each
other even if they somehow shared a `request_id`.

An item with `request_id: None` gets a fresh SDK-generated key, which is
exactly what a replay cannot deduplicate. Set it explicitly on any batch
that might have to be replayed.

Around a busy node, one reason to replay is new in rocia-db 1.1.0: on the
`tikv` backend an `add_edge` locks both its endpoint nodes until it commits,
and of an edge write and an overlapping `put_node`, `put_nodes`, node
binding of `put_document` or `delete_node` on one of those nodes, whichever
commits second fails with `ABORTED` — the node write as much as the edge
write. See [edges around a busy
node](errors-and-retries.md#edges-around-a-busy-node) for an `add_edges`
replayed under `RociaDbClient::retry`.

## Neighbors

`neighbors_out` / `neighbors_in` return one page of raw
`Page<Neighbor>` — each `Neighbor` carrying `node_id` and `edge_id` and
nothing else:

```rust,no_run
# use rociadb_sdk::RociaDbBuilder;
# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
let page = client
    .neighbors_out("tenant-1", "catalog", "product:sku-1", "belongs_to", Some(50), None)
    .await?;
for neighbor in &page.items {
    println!("edge {} -> node {}", neighbor.edge_id, neighbor.node_id);
}
let _next = page.next_cursor;
# Ok(())
# }
```

A cursor returned here is scoped to the exact
`(tenant_id, graph, node, label, direction)` it was issued for — direction
meaning `neighbors_out` versus `neighbors_in`, which walk two distinct
indexes and never accept each other's cursor. Passing it back after changing
the node, the label or the direction is rejected with `INVALID_ARGUMENT`
rather than silently served against the new combination. Switching any one
of those mid-traversal means restarting from the first page, with
`cursor = None`.

### Neighbors with their payloads

`neighbor_entries_out` / `neighbor_entries_in` take the `neighbors_*`
arguments plus a `NeighborOptions`, last, and return `Page<NeighborEntry>`.
Each entry has `node_id` and `edge_id` and, when the options ask for them,
`node_json` — the neighbor's node, as `get_node` returns it — and
`edge_json` — the connecting edge's properties, as `get_edge` returns them.
The payloads stay raw JSON, since a node and its edge rarely share a type;
`entry.node::<T>()` and `entry.edge::<T>()` decode them, to `Ok(None)` when
there is none:

```rust,no_run
use rociadb_sdk::{NeighborOptions, RociaDbBuilder};
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
struct Membership {
    role: String,
}

# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
let options = NeighborOptions::new()
    .with_include_nodes(true)
    .with_include_edges(true);
let page = client
    .neighbor_entries_out("tenant-1", "org", "team:core", "member", Some(50), None, options)
    .await?;
for entry in &page.items {
    let user: Option<Value> = entry.node()?;
    let membership: Option<Membership> = entry.edge()?;
    println!(
        "{}: {:?} as {:?}",
        entry.node_id,
        user,
        membership.map(|membership| membership.role)
    );
}
# Ok(())
# }
```

- **One call, one state.** Whatever the options, the page and its payloads
  are one `NeighborsOut` / `NeighborsIn` call, read by the server on one
  state of the store — one transaction on TiKV, one snapshot on RocksDB. A
  payload is never newer or older than the page that lists it, and the read
  goes to the store, not through the cache that serves `get_node`.
- **A `None` payload** means one of three things the entry cannot tell
  apart: the options did not ask for it; the instance that answered predates
  rocia-db 1.1.0, which ignores the options and answers with ids alone —
  during a rolling upgrade, one page can carry payloads and the next none;
  or the record is
  missing from the store — for `node_json`, the edge is an orphan whose node
  is gone. The server still lists such a neighbor rather than failing the
  page. Once every instance runs rocia-db 1.1.0, its API leaves no orphan
  behind: `add_edge` refuses an edge to a missing node, and `delete_node`, the
  only call that removes a node, takes the node's edges with it in the same
  atomic write. An orphan comes from one of two places: a time when rocia-db
  1.0 and 1.1 instances serve the same `tikv` keyspace — a rolling upgrade,
  or a rolling return to 1.0 — during which an `add_edge` served by a 1.0
  instance, which does not lock its endpoint nodes, can commit an edge to the
  node a `delete_node` removes at the same moment; or a store altered outside
  the API.
- **Pagination is `neighbors_*`'s own**: the same `limit` rules and the same
  cursor scoping, which the options are not part of.
- **The page is one message.** Payloads included, it must fit in the
  client's `max_decoding_message_size` (tonic's 4 MiB unless the builder
  raised it); a page of large nodes that does not is a
  `RociaDbError::Status` with code `OUT_OF_RANGE`, and nothing of it is
  returned. Lower `limit`, or raise the ceiling.

### Neighbors with their node payloads

Two typed shapes, which fetch each node with a `GetNode` call of its own and
work against any server. Against rocia-db 1.1.0 or later,
`neighbor_entries_*` with `with_include_nodes(true)` reads the same page in
one call instead of one plus one per neighbor. Of the two, the paged one is
the one to reach for by default.

**`neighbor_nodes_out<T>` / `neighbor_nodes_in<T>`** take the same
`(tenant_id, graph, node_id, label, limit, cursor)` arguments and return
`Page<NeighborNode<T>>`: exactly one `neighbors_*` call for the page asked
for, then one `GetNode` per neighbor *on that page* (at most 10 in flight,
order preserved) decoded into `T`. The work is bounded by `limit` rather
than by the node's degree, and `next_cursor` drives the next page with the
same scoping rules as above.

```rust,no_run
use rociadb_sdk::RociaDbBuilder;
use serde_json::Value;

# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
let mut cursor: Option<String> = None;
loop {
    let page = client
        .neighbor_nodes_out::<Value>(
            "tenant-1",
            "catalog",
            "product:sku-1",
            "belongs_to",
            Some(50),
            cursor.as_deref(),
        )
        .await?;
    for neighbor in &page.items {
        println!("{} via {} = {}", neighbor.node_id, neighbor.edge_id, neighbor.value);
    }
    match page.next_cursor {
        Some(next) => cursor = Some(next),
        None => break,
    }
}
# Ok(())
# }
```

**`get_outgoing_neighbor_nodes<T>` / `get_incoming_neighbor_nodes<T>`** are
the all-pages variants: `(tenant_id, graph, node_id, label)` and a
`Vec<NeighborNode<T>>`. They are **unbounded by design** — they walk every
page of neighbors (50 per page, not caller-tunable) and issue one `GetNode`
per neighbor, collecting the lot in memory, so cost and memory scale with
the node's degree and nothing caps either. Use them only when "all of them"
is genuinely what you mean and the degree is known to be small.

Pagination inside them stops only when `next_cursor` comes back absent —
never merely because a page was short or empty, which the server can
legitimately produce mid-listing (a stale index entry pointing at a deleted
node, for example) with more data still to come. One extra safety net: they
also stop if a cursor repeats **any** cursor already used in the same pass,
which catches a multi-step cycle and not just an immediate repeat.

Either shape fails as a whole with `NOT_FOUND` if a neighbor's node is
deleted after the `neighbors_*` page listed it and before its own `GetNode`,
since the page is decoded as a unit. `neighbor_entries_*` has no such
window: it reads the page and the nodes on one state, and `delete_node`
removes a node's edges in the same atomic write as the node, so a neighbor
deleted with `delete_node` is not listed at all, rather than listed without
its `node_json` — unless an orphan edge leads to it, which only a store altered
outside the API or a rocia-db 1.0 `add_edge` racing the delete leaves (see
**A `None` payload** above).

## Shortest path

`shortest_path` asks the server for a path with the fewest hops between two
nodes, in one call, instead of walking `neighbors_out` one node at a time —
or, with steps, a path of a given shape, one label per hop. It returns
`Option<GraphPath>`: `None` when no path exists within the hop limit, which is
an answer and not an error.

```rust,no_run
use rociadb_sdk::{PathDirection, RociaDbBuilder, ShortestPathOptions};

# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
// The fewest hops from one node to another, edges followed the way they point.
match client
    .shortest_path("tenant-1", "social", "user:alice", "user:dave", ShortestPathOptions::new())
    .await?
{
    Some(path) => println!("{} hops: {:?}", path.edge_ids.len(), path.node_ids),
    None => println!("no path within 5 hops"),
}

// Through two waypoints in this order, over `knows` edges only, either way
// round, in at most 8 hops in all.
let options = ShortestPathOptions::new()
    .with_via(["user:bob", "user:carol"])
    .with_label("knows")
    .with_direction(PathDirection::Any)
    .with_max_hops(8);
if let Some(path) = client
    .shortest_path("tenant-1", "social", "user:alice", "user:dave", options)
    .await?
{
    for (step, edge_id) in path.edge_ids.iter().enumerate() {
        println!("{} -[{edge_id}]- {}", path.node_ids[step], path.node_ids[step + 1]);
    }
}
# Ok(())
# }
```

A `GraphPath` holds `node_ids`, from `from` to `to`, and `edge_ids`, one per
hop, so `node_ids` is one longer: `edge_ids[i]` joins `node_ids[i]` and
`node_ids[i + 1]`. `from == to` with no waypoint and no step is a path of zero
hops — one node, no edge — and still `Some`. An edge id says which edge was taken, not
which way it was walked; `get_edge` gives its endpoints when that matters.

`ShortestPathOptions` carries everything optional:

| Option | Default | What it does |
| --- | --- | --- |
| `with_via(..)` | no waypoint | Nodes the path must go through, **in that order**: `from -> via[0] -> … -> to`, each leg as short as it can be. The server does not reorder them. A later leg can go back through a node an earlier one visited, so a node can appear twice. |
| `with_label(..)` | every label | Only edges with this label, on every hop. An empty or whitespace-only label is no filter at all, the same as leaving it unset. |
| `with_max_hops(..)` | the server's: 5, or its ceiling if lower; with steps, their number | The longest path accepted, over all legs together. `0` is a `RociaDbError::Validation` before any call; above the server's ceiling (`limits.max_path_hops`, 10 by default) it is `INVALID_ARGUMENT`. |
| `with_direction(..)` | `PathDirection::Out` | `Out` follows each edge from its `from` to its `to`, `In` from its `to` to its `from`, `Any` either way, hop by hop. |
| `with_steps(..)` | no fixed shape | One `PathStep` per hop, in order: exactly that many hops, each with its own label and direction. Replaces `with_label` and `with_via`. See [Paths of a given shape](#paths-of-a-given-shape). |

What the server promises about the result:

- **Fewest hops**, not cheapest: edges carry no weight in the search.
- **Determinism.** Among equally short paths, each leg is the one whose
  sequence of node ids is smallest in lexicographic (UTF-8 byte) order; then,
  between two edges joining the same nodes, the smaller label; under `Any`, an
  edge walked the way it points before one walked backwards. The same graph
  and request always give the same path.
- **One snapshot.** The whole search reads a single state of the graph, so a
  path never mixes an edge already deleted with one added since. Nothing is
  cached.

And what it refuses:

- **`NOT_FOUND`** when `from`, `to` or a waypoint is not a node of the graph
  for that tenant. The message names the field (`from`, `to`, `via[1]`), not
  the id. A missing node is an error, while two nodes with no path between
  them are `Ok(None)`, so a typo never passes for an unreachable node.
- **`INVALID_ARGUMENT`** for a `max_hops` above the ceiling, or more waypoints
  or more steps than the ceiling.
- **`RESOURCE_EXHAUSTED`**, with reason `path_budget_exhausted`, when the search
  would read more adjacency entries than the server allows
  (`limits.max_path_visited`, 100 000 by default) — on a dense graph, typically.
  The same request on the same graph fails the same way every time: narrow it
  with a label, a lower hop limit or fewer waypoints rather than retrying it —
  with steps, a label, or a direction other than `Any`, on each step that has
  none.
- **`UNIMPLEMENTED`** from a server that does not have the RPC: any release
  before rocia-db 1.1.0-rc.1.

Like every read on the server's `tikv` backend, it can also return `ABORTED`,
which `RociaDbClient::retry` replays (see
[errors and retries](errors-and-retries.md)).

### Paths of a given shape

A label on its own applies to every hop, so it cannot express a rule such as
"the task's team, then that team's members": `task --team--> team
--member--> user`. With `team` on every hop the second hop is never found,
and with no label at all the shortest path may well be `task --project-->
project --owner--> user`, which the rule does not allow. Steps fix the shape
instead, one label and direction per hop:

```rust,no_run
use rociadb_sdk::{PathDirection, PathStep, RociaDbBuilder, ShortestPathOptions};

# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
// Is `user:7` a member of a team the task is assigned to?
let rule = ShortestPathOptions::new().with_steps(["team", "member"]);
let allowed = client
    .shortest_path("tenant-1", "acl", "task:42", "user:7", rule)
    .await?
    .is_some();

// The same rule over a `has` edge that points from the user to the team:
// the second hop walks it backwards.
let rule = ShortestPathOptions::new().with_steps([
    PathStep::from("team"),
    PathStep::from("has").with_direction(PathDirection::In),
]);
let path = client
    .shortest_path("tenant-1", "acl", "task:42", "user:7", rule)
    .await?;
println!("allowed: {allowed}, by has: {}", path.is_some());
# Ok(())
# }
```

With steps:

- The path has **exactly** one hop per step, and hop `i` follows an edge
  carrying `steps[i]`'s label, in its direction. A step built with
  `PathStep::new()` accepts any label, like a blank one; a step without a
  direction takes the search's `with_direction(..)`.
- It is a walk: a node or an edge may come back at another hop, a self-loop
  counts as one hop, and `from == to` asks for a closed walk of that many
  hops, never the path of zero hops.
- Without `with_max_hops(..)` the limit is the number of steps, not 5, so a
  rule eight hops deep needs nothing else. An explicit `max_hops` below the
  number of steps, a non-blank `with_label(..)`, or any waypoint is a
  `RociaDbError::Validation` before any call. More steps than the server's
  ceiling (10 by default) is `INVALID_ARGUMENT`.
- Ties break as without steps. A step's label narrows each of the server's
  reads as a label does, but the search tracks every node at every hop where
  it can stand and runs to exactly that many hops: on a graph with cycles it
  can read more entries than the same search with one label, and hit
  `path_budget_exhausted` where that one would not.
- The path carries no labels: a step with one already says it, and
  `get_edge` gives it for a step that accepted any.

Steps check one rule in one call. A rule of variable depth (`parent`,
repeated) or a choice between rules ("team then member, or owner") is
one call per rule shape.

**Steps need rocia-db 1.1.0-rc.2 or later.** An older server does not know
the field and drops it without an error: it answers the plain shortest path
over every label, as if there were no steps. That is a wider answer, not a
refusal, and a permission check must not take it for a match. When such a
path has another length than the number of steps, which a server that
applies them never returns, the SDK fails with
`RociaDbError::PathLengthMismatch` instead of returning it. A path of the
right length over other labels cannot be told apart that way, so treat that
error as a backstop and run code that relies on steps against a server you
know to be recent enough.

## Listing graphs and nodes

```rust,no_run
# use rociadb_sdk::RociaDbBuilder;
# #[tokio::main]
# async fn main() -> rociadb_sdk::Result<()> {
# let client = RociaDbBuilder::new().disable_auth().build().await?;
let graphs = client.list_graphs("tenant-1", None, None).await?;
let nodes = client.list_nodes("tenant-1", "catalog", Some(100), None).await?;
println!("{} graphs, {} nodes on this page", graphs.items.len(), nodes.items.len());
# Ok(())
# }
```

`list_graphs` lists graph names holding at least one node.

`list_nodes` against an unknown graph — or one belonging to another tenant —
returns `Ok` with an empty `Page` and no cursor, never an error. Because a
graph has no separate record, "this graph does not exist" and "this graph
exists but is empty" are the same observable state from here. A caller that
needs to tell them apart checks the name against `list_graphs`, or writes a
node to it.
