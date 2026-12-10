//! Graph node and edge operations: single-item reads and writes, batch
//! upserts with bounded concurrency, paginated neighbor traversal, and the
//! server-side shortest path search.
//!
//! The types this module defines are re-exported at the crate root
//! ([`crate::NodeInput`], [`crate::EdgeInput`], [`crate::Edge`],
//! [`crate::Neighbor`], [`crate::NeighborNode`], [`crate::ShortestPathOptions`],
//! [`crate::PathDirection`], [`crate::PathStep`], [`crate::GraphPath`]), and
//! the RPCs are inherent methods on [`RociaDbClient`].
use crate::error::JsonResultExt;
use crate::pb::upstream::v1::{
    AddEdgeRequest, DeleteEdgeRequest, DeleteNodeRequest, GetEdgeRequest, GetEdgeResponse,
    GetNodeRequest, GetNodeResponse, ListGraphsRequest, ListNodesRequest, Neighbor as WireNeighbor,
    NeighborsInRequest, NeighborsOutRequest, PathDirection as WirePathDirection,
    PathStep as WirePathStep, PutNodeRequest, ShortestPathRequest, ShortestPathResponse,
    put_node_request,
};
use crate::{
    CONCURRENT_REQUESTS, DEFAULT_PAGE_SIZE, Page, Result, RociaDbClient, RociaDbError, Versioned,
    WriteCondition, WriteOptions, non_empty, page_request,
};
use futures::{StreamExt, TryStreamExt, stream};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use tracing::debug;
use uuid::Uuid;

/// Page size [`RociaDbClient::get_outgoing_neighbor_nodes`] and
/// [`RociaDbClient::get_incoming_neighbor_nodes`] request while walking
/// every page of neighbors.
///
/// Not caller-tunable: those two methods load the complete neighbor list, so
/// the page size only trades the number of round trips against the size of
/// each response and never changes the result. 50 sits between the SDK's own
/// [`crate::DEFAULT_PAGE_SIZE`] (20, tuned for a single interactive page) and
/// the server's default `limits.max_page_size` (200), which a deployment may
/// lower.
const NEIGHBOR_PAGE_SIZE: u32 = 50;

/// One graph neighbor: the node reached and the edge that reaches it.
/// Returned by [`RociaDbClient::neighbors_out`] and
/// [`RociaDbClient::neighbors_in`].
///
/// # Frozen at two fields
///
/// Up to 2.0.0 this was the message generated from the server contract,
/// re-exported as is. The contract's `Neighbor` has since grown (rocia-db
/// 1.1.0 adds the neighbor's and the edge's JSON, filled on request), and a
/// type that grew with it would break every caller that builds one with a
/// struct literal or takes one apart with an exhaustive pattern. So this type
/// is the crate's own, with exactly the fields, derives and trait
/// implementations the generated one had in 2.0.0 — the same `serde` shape
/// and the same protobuf encoding included — and it keeps them for the whole
/// 2.x line, `prost::Message` on the terms below. The payloads the contract
/// added are read with [`RociaDbClient::neighbor_entries_out`] and
/// [`RociaDbClient::neighbor_entries_in`], which return a [`NeighborEntry`].
///
/// The encoding comes from an implementation of `prost::Message`, which also
/// writes this type's `Default` and `Debug`, and that trait is `prost`'s: a
/// foreign item on the terms of the crate's [stability](crate#stability)
/// section. Calling `encode_to_vec` or `decode` on a `Neighbor` takes a
/// direct dependency on the `prost` release line this crate uses, 0.14; a
/// move to another line would take the implementation with it, and the
/// encoded bytes would stay the same.
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message, serde::Serialize, serde::Deserialize)]
pub struct Neighbor {
    /// Id of the neighboring node: the edge's `to` for an outgoing read, its
    /// `from` for an incoming one.
    #[prost(string, tag = "1")]
    pub node_id: String,
    /// Id of the edge connecting the queried node to `node_id`. Pass it to
    /// [`RociaDbClient::get_edge`] to read the edge's own properties.
    #[prost(string, tag = "2")]
    pub edge_id: String,
}

/// Map a neighbor off the wire to the frozen public [`Neighbor`], dropping
/// the payloads only [`RociaDbClient::neighbor_entries_out`] asks for.
fn neighbor_from_wire(neighbor: WireNeighbor) -> Neighbor {
    Neighbor {
        node_id: neighbor.node_id,
        edge_id: neighbor.edge_id,
    }
}

/// Which payloads [`RociaDbClient::neighbor_entries_out`] and
/// [`RociaDbClient::neighbor_entries_in`] ask the server to carry with each
/// neighbor. Both are off by default, which reads ids alone — the same answer
/// [`RociaDbClient::neighbors_out`] gets.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NeighborOptions {
    /// Carry each neighbor's node JSON, the one [`RociaDbClient::get_node`]
    /// returns, in [`NeighborEntry::node_json`].
    pub include_nodes: bool,
    /// Carry each connecting edge's own properties, the ones
    /// [`RociaDbClient::get_edge`] returns as [`Edge::value`], in
    /// [`NeighborEntry::edge_json`].
    pub include_edges: bool,
}

impl NeighborOptions {
    /// Options asking for no payload: ids alone.
    pub fn new() -> Self {
        Self::default()
    }

    /// Ask for (or stop asking for) each neighbor's node JSON.
    pub fn with_include_nodes(mut self, include_nodes: bool) -> Self {
        self.include_nodes = include_nodes;
        self
    }

    /// Ask for (or stop asking for) each connecting edge's properties.
    pub fn with_include_edges(mut self, include_edges: bool) -> Self {
        self.include_edges = include_edges;
        self
    }
}

/// One graph neighbor with the payloads its read asked for. Returned by
/// [`RociaDbClient::neighbor_entries_out`] and
/// [`RociaDbClient::neighbor_entries_in`].
///
/// The payloads stay raw JSON bytes, since a node and its edge rarely share a
/// type: decode them with [`NeighborEntry::node`] and [`NeighborEntry::edge`].
///
/// # What a `None` payload means
///
/// One of three things, which this type cannot tell apart:
///
/// - the read did not ask for it ([`NeighborOptions`]);
/// - the server instance that answered predates rocia-db 1.1.0, which
///   ignores the options and answers with ids alone — during a rolling
///   upgrade, one page of a listing can carry payloads and the next none;
/// - the record is missing from the store — for `node_json`, the edge is an
///   orphan whose node is gone. The server still lists the neighbor, with no
///   payload, rather than failing the page. Once every instance runs
///   rocia-db 1.1.0, its API leaves no orphan behind:
///   [`RociaDbClient::add_edge`] refuses an edge to a missing node, and
///   [`RociaDbClient::delete_node`], the only call that removes a node, takes
///   the node's edges with it in the same atomic write, so a neighbor deleted
///   through the API is not listed at all. An orphan comes from one of two
///   places: a time when rocia-db 1.0 and 1.1 instances serve the same `tikv`
///   keyspace — a rolling upgrade, or a rolling return to 1.0 — during which
///   an `add_edge` served by a 1.0 instance, which does not lock its endpoint
///   nodes, can commit an edge to the node a `delete_node` removes at the same
///   moment; or a store altered outside the API.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NeighborEntry {
    /// Id of the neighboring node: the edge's `to` for an outgoing read, its
    /// `from` for an incoming one.
    pub node_id: String,
    /// Id of the edge connecting the queried node to `node_id`.
    pub edge_id: String,
    /// The neighbor's node JSON, as [`RociaDbClient::get_node`] returns it,
    /// when it was asked for and the node exists. See [what a `None`
    /// means](NeighborEntry#what-a-none-payload-means).
    pub node_json: Option<Vec<u8>>,
    /// The connecting edge's own properties, as [`RociaDbClient::get_edge`]
    /// returns them, when they were asked for. See [what a `None`
    /// means](NeighborEntry#what-a-none-payload-means).
    pub edge_json: Option<Vec<u8>>,
}

impl NeighborEntry {
    /// Decode the neighbor's node JSON into `T`: `Ok(None)` when there is
    /// none, [`RociaDbError::Decode`] when it does not fit `T`.
    pub fn node<T: DeserializeOwned>(&self) -> Result<Option<T>> {
        decode_payload(self.node_json.as_deref(), "neighbor node json")
    }

    /// Decode the connecting edge's properties into `T`: `Ok(None)` when
    /// there are none, [`RociaDbError::Decode`] when they do not fit `T`.
    pub fn edge<T: DeserializeOwned>(&self) -> Result<Option<T>> {
        decode_payload(self.edge_json.as_deref(), "neighbor edge json")
    }
}

/// Decode an optional JSON payload, naming `context` on a decode error.
fn decode_payload<T: DeserializeOwned>(
    json: Option<&[u8]>,
    context: &'static str,
) -> Result<Option<T>> {
    json.map(|json| serde_json::from_slice(json).decode_context(context))
        .transpose()
}

/// Map a neighbor off the wire to a [`NeighborEntry`], payloads included.
fn neighbor_entry_from_wire(neighbor: WireNeighbor) -> NeighborEntry {
    NeighborEntry {
        node_id: neighbor.node_id,
        edge_id: neighbor.edge_id,
        node_json: neighbor.node_json,
        edge_json: neighbor.edge_json,
    }
}

/// Map every item of a page, keeping its cursor.
fn map_page<A, B>(page: Page<A>, map: impl FnMut(A) -> B) -> Page<B> {
    Page {
        items: page.items.into_iter().map(map).collect(),
        next_cursor: page.next_cursor,
    }
}

/// A graph neighbor together with its decoded node payload.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct NeighborNode<T> {
    /// Id of the edge that reaches the node.
    pub edge_id: String,
    /// Id of the neighboring node.
    pub node_id: String,
    /// The node's own properties, decoded into `T`.
    pub value: T,
}

/// One graph edge, endpoints and label included, with its properties
/// decoded into `T`.
///
/// Returned by [`RociaDbClient::get_edge`]. The five fields are exactly what
/// an [`EdgeInput`] carries, in the same orientation, so an edge read back
/// can be fed straight into [`RociaDbClient::add_edge`] without unwrapping
/// anything: `value` carries the edge's own properties, never the envelope
/// the server stores them in.
///
/// `edge_id` is echoed from the argument the read was made with — the
/// server does not repeat it in the response — while `from`, `to`, `label`
/// and `value` come from the server.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct Edge<T> {
    /// Id of the edge, echoed from the argument the read was made with.
    pub edge_id: String,
    /// Id of the node the edge starts from.
    pub from: String,
    /// Id of the node the edge points to.
    pub to: String,
    /// Type of relation the edge carries.
    pub label: String,
    /// The edge's own properties, decoded into `T`. Their JSON form is
    /// normalized on write (object keys sorted, whitespace removed), so what
    /// comes back is the JSON that was stored, not the original bytes.
    pub value: T,
}

/// One node to upsert, used by [`RociaDbClient::put_nodes`].
///
/// `node_id` is the **complete** node id (for example `"product:sku-1"`),
/// not a `(label, id)` pair for the SDK to reassemble: `label:id` remains a
/// usage convention, not something the server enforces or the SDK
/// recomposes.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct NodeInput {
    /// Complete id of the node to upsert, for example `"product:sku-1"`.
    pub node_id: String,
    /// Properties to store on the node. The server requires a JSON object
    /// here, never a scalar or an array.
    pub value: Value,
    /// Idempotency key for this item's `PutNode` call. When `None`, one is
    /// generated automatically (`put_node:<uuid>`, the same default
    /// [`RociaDbClient::put_node`] applies to a single-item write — see the
    /// [idempotency key defaults](WriteOptions#idempotency-key-defaults)).
    /// Provide it explicitly — and reuse the same value on a retry — so a
    /// batch replayed after a timeout resumes safely: the server
    /// deduplicates on `(tenant, operation, target, request_id)`, so a
    /// repeated `request_id` is recognized as the same write rather than a
    /// new one.
    pub request_id: Option<String>,
    /// Condition this item's write is applied under. `None` replaces whatever
    /// is stored. This is how a single node is written conditionally too:
    /// [`RociaDbClient::put_node`] takes no condition, so pass a one-item
    /// batch to [`RociaDbClient::put_nodes`].
    pub condition: Option<WriteCondition>,
}

impl NodeInput {
    /// Upsert `value` at `node_id`, letting the SDK generate the
    /// idempotency key. Chain [`NodeInput::with_request_id`] to supply your
    /// own — which is what makes a retried batch safe to replay.
    pub fn new(node_id: impl Into<String>, value: Value) -> Self {
        Self {
            node_id: node_id.into(),
            value,
            request_id: None,
            condition: None,
        }
    }

    /// Set the idempotency key for this item; see [`NodeInput::request_id`].
    pub fn with_request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }

    /// Write this node only if the stored one still has `version`, the one
    /// [`RociaDbClient::get_node_versioned`] returned; otherwise its `PutNode`
    /// fails with
    /// [`is_version_mismatch`](crate::RociaDbError::is_version_mismatch) and
    /// writes nothing. See [`WriteCondition::IfVersion`].
    ///
    /// Replaces [`with_if_absent`](Self::with_if_absent) if both are called.
    /// **A server older than rocia-db 1.1.0 ignores the condition and writes
    /// anyway.**
    pub fn with_if_version(mut self, version: impl Into<String>) -> Self {
        self.condition = Some(WriteCondition::IfVersion(version.into()));
        self
    }

    /// Write this node only if none is stored under its id; otherwise its
    /// `PutNode` fails with
    /// [`is_already_exists`](crate::RociaDbError::is_already_exists) and
    /// writes nothing. See [`WriteCondition::IfAbsent`].
    ///
    /// Replaces [`with_if_version`](Self::with_if_version) if both are called.
    /// **A server older than rocia-db 1.1.0 ignores the condition and writes
    /// anyway**, over a node already there.
    pub fn with_if_absent(mut self) -> Self {
        self.condition = Some(WriteCondition::IfAbsent);
        self
    }
}

/// One edge to upsert, taken by [`RociaDbClient::add_edge`] and
/// [`RociaDbClient::add_edges`].
///
/// `edge_id` is raw and must not be prefixed with `label`. `from` and `to`
/// are named rather than positional for a reason: they are same-typed, and a
/// transposed pair persists the edge in the reverse direction with no error
/// whenever both endpoint nodes exist.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct EdgeInput {
    /// Id of the edge to upsert. Raw: do not prefix it with `label`.
    pub edge_id: String,
    /// Id of the node the edge starts from. It must already exist, or the
    /// write fails with `NOT_FOUND`.
    pub from: String,
    /// Id of the node the edge points to. It must already exist, or the
    /// write fails with `NOT_FOUND`.
    pub to: String,
    /// Type of relation the edge carries. A `(from, label, to)` triplet names
    /// at most one edge: a second edge over a triplet another edge already
    /// holds fails with `ALREADY_EXISTS`, while reusing the same `edge_id`
    /// over its own triplet replaces the edge's properties.
    pub label: String,
    /// Properties to store on the edge.
    pub value: Value,
    /// Idempotency key for this item's `AddEdge` call. When `None`, one is
    /// generated automatically (`add_edge:<uuid>` — see the [idempotency key
    /// defaults](WriteOptions#idempotency-key-defaults)). See
    /// [`NodeInput::request_id`] for why reusing it on a retry matters.
    pub request_id: Option<String>,
}

impl EdgeInput {
    /// Upsert an edge `label` carrying `value`, running `from` -> `to`,
    /// letting the SDK generate the idempotency key. Chain
    /// [`EdgeInput::with_request_id`] to supply your own. `edge_id` is raw:
    /// do not prefix it with `label`.
    pub fn new(
        edge_id: impl Into<String>,
        from: impl Into<String>,
        to: impl Into<String>,
        label: impl Into<String>,
        value: Value,
    ) -> Self {
        Self {
            edge_id: edge_id.into(),
            from: from.into(),
            to: to.into(),
            label: label.into(),
            value,
            request_id: None,
        }
    }

    /// Set the idempotency key for this item; see [`EdgeInput::request_id`].
    pub fn with_request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }
}

/// Which way [`RociaDbClient::shortest_path`] follows edges: for the whole
/// search, where every hop of every leg uses the same rule, or for one hop of
/// a path by steps ([`PathStep::direction`]).
///
/// The server rejects a direction it does not know with `INVALID_ARGUMENT`
/// rather than falling back to [`PathDirection::Out`].
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum PathDirection {
    /// Each hop follows an edge the way it points, from its `from` to its
    /// `to` — the index [`RociaDbClient::neighbors_out`] reads. The default.
    #[default]
    Out,
    /// Each hop follows an edge backwards, from its `to` to its `from` — the
    /// index [`RociaDbClient::neighbors_in`] reads. A path from `a` to `c`
    /// over the edges `a -> b -> c` therefore exists from `c` to `a`, not
    /// from `a` to `c`.
    In,
    /// Each hop follows an edge either way, chosen hop by hop, as if the
    /// graph were undirected.
    Any,
}

/// One hop of a path by steps: the label its edge must carry and the way it
/// follows that edge. A list of them, in [`ShortestPathOptions::steps`], fixes
/// the shape of the path hop by hop.
///
/// [`PathStep::new`] accepts any edge, followed in the search's
/// [`direction`](ShortestPathOptions::direction). A label converts into a step
/// that only accepts edges with that label, which is what lets
/// `with_steps(["team", "member"])` read as the rule it checks:
///
/// ```
/// use rociadb_sdk::{PathDirection, PathStep, ShortestPathOptions};
///
/// // task --team--> team --member--> user
/// let rule = ShortestPathOptions::new().with_steps(["team", "member"]);
/// assert_eq!(rule.steps[1], PathStep::new().with_label("member"));
///
/// // task --team--> team <--has-- user: the second hop walks `has` backwards.
/// let rule = ShortestPathOptions::new().with_steps([
///     PathStep::from("team"),
///     PathStep::from("has").with_direction(PathDirection::In),
/// ]);
/// assert_eq!(rule.steps[1].direction, Some(PathDirection::In));
/// ```
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PathStep {
    /// The label this hop's edge must carry. `None` accepts every label, and
    /// so does an empty or whitespace-only label, as for
    /// [`ShortestPathOptions::label`].
    pub label: Option<String>,
    /// Which way this hop follows its edge. `None` follows the search's own
    /// [`ShortestPathOptions::direction`].
    pub direction: Option<PathDirection>,
}

impl PathStep {
    /// A step that accepts any edge, followed in the search's direction.
    pub fn new() -> Self {
        Self::default()
    }

    /// Only accept an edge with `label` at this hop; see [`PathStep::label`],
    /// including what a blank label does.
    pub fn with_label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }

    /// Follow this hop's edge in `direction`, whatever the search's; see
    /// [`PathStep::direction`].
    pub fn with_direction(mut self, direction: PathDirection) -> Self {
        self.direction = Some(direction);
        self
    }
}

/// A step that only accepts edges labelled `label`, in the search's direction.
impl From<&str> for PathStep {
    fn from(label: &str) -> Self {
        Self::new().with_label(label)
    }
}

/// A step that only accepts edges labelled `label`, in the search's direction.
impl From<&String> for PathStep {
    fn from(label: &String) -> Self {
        Self::new().with_label(label.as_str())
    }
}

/// A step that only accepts edges labelled `label`, in the search's direction.
impl From<String> for PathStep {
    fn from(label: String) -> Self {
        Self::new().with_label(label)
    }
}

/// Optional parameters of [`RociaDbClient::shortest_path`]. Every field
/// left at its default asks for the plain shortest path from `from` to `to`:
/// no waypoint, every label, the server's default hop limit, edges followed
/// the way they point, no fixed shape.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShortestPathOptions {
    /// Waypoints the path must go through, **in this order**: the path runs
    /// `from -> via[0] -> … -> via[n-1] -> to`, each leg as short as it can
    /// be. Empty for a direct path. Each waypoint must exist as a node, or
    /// the call fails with `NOT_FOUND`. The server accepts at most its
    /// `limits.max_path_hops` waypoints (10 by default), and refuses more
    /// with `INVALID_ARGUMENT`. A waypoint equal to the stop before it adds a
    /// leg of zero hops. Waypoints and [`steps`](ShortestPathOptions::steps)
    /// do not combine.
    pub via: Vec<String>,
    /// Only follow edges with this label, on every hop. `None` follows
    /// edges of every label, and so does an empty or whitespace-only label:
    /// the server reads a blank label as no filter, and no edge can carry
    /// one, since `add_edge` refuses a blank label. With
    /// [`steps`](ShortestPathOptions::steps), each step carries its own label
    /// instead, and a non-blank one here is a [`RociaDbError::Validation`].
    pub label: Option<String>,
    /// Longest path to accept, in hops, counted over the whole path and
    /// every leg of it. `None` leaves it to the server: 5, or its
    /// `limits.max_path_hops` ceiling if that is lower — or, with
    /// [`steps`](ShortestPathOptions::steps), the number of steps. `Some(0)`
    /// is rejected locally with [`RociaDbError::Validation`], and so is a
    /// value below the number of steps, since no path of that shape would
    /// fit; a value above the server's ceiling (10 by default, and
    /// configurable, so not checked here) is rejected by the server with
    /// `INVALID_ARGUMENT`.
    pub max_hops: Option<u32>,
    /// Which way to follow edges; [`PathDirection::Out`] by default. With
    /// [`steps`](ShortestPathOptions::steps), the direction of every step
    /// that does not set its own.
    pub direction: PathDirection,
    /// The shape of the path, one [`PathStep`] per hop, in order. Empty, the
    /// default, asks for a plain shortest path.
    ///
    /// With steps, the path has **exactly** `steps.len()` hops, and hop `i`
    /// follows an edge carrying `steps[i].label`, in `steps[i].direction`.
    /// The permission rule `task --team--> team --member--> user` is
    /// `["team", "member"]`: a path over other labels, however short, does
    /// not match it, which a single [`label`](ShortestPathOptions::label)
    /// for every hop cannot express.
    ///
    /// A step's label narrows each of the server's reads exactly as a label
    /// does, but the search is not the same: it tracks every node at every
    /// hop where it can stand, not once, and must run to exactly
    /// `steps.len()` hops. On a graph with cycles it can therefore read more
    /// adjacency entries than the shortest path with one label, and run into
    /// the server's `limits.max_path_visited` where that search would not.
    ///
    /// The path is a walk: a node or an edge may come back at another hop
    /// (the same edge out and back, when the two steps' directions differ),
    /// a self-loop counts as one hop, and with `from == to` the search looks
    /// for a closed walk of `steps.len()` hops, never the path of zero hops.
    /// Ties break as without steps.
    ///
    /// Steps replace [`label`](ShortestPathOptions::label) and
    /// [`via`](ShortestPathOptions::via): a non-blank label or any waypoint
    /// alongside them is a [`RociaDbError::Validation`], raised before any
    /// call. More steps than the server's `limits.max_path_hops` (10 by
    /// default) is refused by the server with `INVALID_ARGUMENT`.
    ///
    /// **Needs rocia-db 1.1.0-rc.2 or later.** An older server does not know
    /// the field, drops it without an error, and answers the plain shortest
    /// path over every label; see [`RociaDbClient::shortest_path`] for what
    /// the SDK catches of that, and what it cannot.
    pub steps: Vec<PathStep>,
}

impl ShortestPathOptions {
    /// Options with every field at its default: no waypoint, every label,
    /// the server's default hop limit, [`PathDirection::Out`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the waypoints, in the order the path must visit them; see
    /// [`ShortestPathOptions::via`]. Replaces any set before.
    pub fn with_via<I, S>(mut self, via: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.via = via.into_iter().map(Into::into).collect();
        self
    }

    /// Only follow edges with `label`; see [`ShortestPathOptions::label`],
    /// including what a blank label does.
    pub fn with_label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }

    /// Accept a path of at most `max_hops` hops; see
    /// [`ShortestPathOptions::max_hops`].
    pub fn with_max_hops(mut self, max_hops: u32) -> Self {
        self.max_hops = Some(max_hops);
        self
    }

    /// Follow edges in `direction`; see [`PathDirection`].
    pub fn with_direction(mut self, direction: PathDirection) -> Self {
        self.direction = direction;
        self
    }

    /// Fix the shape of the path, one step per hop, in order; see
    /// [`ShortestPathOptions::steps`]. Replaces any set before. Each item is
    /// a [`PathStep`], or a label that stands for one accepting only edges
    /// with that label: `with_steps(["team", "member"])`.
    pub fn with_steps<I, S>(mut self, steps: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<PathStep>,
    {
        self.steps = steps.into_iter().map(Into::into).collect();
        self
    }
}

/// A path found by [`RociaDbClient::shortest_path`]: the nodes it visits and
/// the edges it takes, in order from `from` to `to`.
///
/// The server's contract makes `node_ids` one longer than `edge_ids`, with
/// `node_ids[0]` the `from` of the request, the last node its `to`, and
/// `edge_ids[i]` the edge between `node_ids[i]` and `node_ids[i + 1]`. A
/// path of zero hops — `from == to` with no waypoint and no step — is the one
/// node and no edge. A path by [`steps`](ShortestPathOptions::steps) has one
/// edge per step.
///
/// An edge id says which edge was taken, not which way: a hop under
/// [`PathDirection::In`] — the search's, or its step's — walked its edge
/// backwards, and one under [`PathDirection::Any`] may have walked it either
/// way.
/// [`RociaDbClient::get_edge`] returns an edge's endpoints when the
/// orientation matters, and its label for a step that accepted any.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphPath {
    /// Ids of the nodes visited, `from` first and `to` last. A node can
    /// appear more than once when a later leg goes back through it, or a later
    /// step: with waypoints or steps, the path is a walk, not necessarily a
    /// simple path.
    pub node_ids: Vec<String>,
    /// Ids of the edges taken, one per hop: `edge_ids[i]` connects
    /// `node_ids[i]` and `node_ids[i + 1]`. Empty for a path of zero hops.
    pub edge_ids: Vec<String>,
}

#[derive(Clone, Copy)]
enum NeighborDirection {
    Outgoing,
    Incoming,
}

/// Default idempotency key for a `PutNode` call, used by both
/// [`RociaDbClient::put_node`] (when [`WriteOptions::request_id`] is unset)
/// and [`RociaDbClient::put_nodes`] (when a [`NodeInput::request_id`] is),
/// so the prefix never depends on which path produced the call.
fn default_put_node_request_id() -> String {
    format!("put_node:{}", Uuid::new_v4())
}

/// Default idempotency key for an `AddEdge` call, shared by
/// [`RociaDbClient::add_edge`] and [`RociaDbClient::add_edges`] for the same
/// reason [`default_put_node_request_id`] is shared.
fn default_add_edge_request_id() -> String {
    format!("add_edge:{}", Uuid::new_v4())
}

/// Assemble an [`Edge<T>`] from a `GetEdgeResponse`'s endpoint and label
/// fields, the `edge_id` the read was made with, and the properties already
/// decoded from its `json` payload.
///
/// Split out of [`RociaDbClient::get_edge`] purely so this mapping can be
/// unit-tested on its own, without a live connection: `from`, `to`, `label`
/// and `edge_id` are four same-typed `String`-shaped values copied straight
/// into four same-typed fields, and a future edit that swapped two of those
/// assignments would still type-check and compile clean while silently
/// reversing the direction of every edge read back through this call.
fn edge_from_response<T>(edge_id: &str, response: GetEdgeResponse, value: T) -> Edge<T> {
    Edge {
        edge_id: edge_id.to_string(),
        from: response.from,
        to: response.to,
        label: response.label,
        value,
    }
}

/// Build the `PutNodeRequest` for one [`NodeInput`], encoding its `value` as
/// JSON and defaulting an absent `request_id`. Pulled out as a pure,
/// network-free function — the same reason
/// [`crate::document::build_put_doc_request`] exists for a document write —
/// so the request's field mapping is unit-testable without a live client.
/// `index` is the item's position in the batch, which a refused condition
/// names.
fn build_put_node_request(
    tenant_id: &str,
    graph: &str,
    index: usize,
    node: NodeInput,
) -> Result<PutNodeRequest> {
    let condition = node
        .condition
        .map(|condition| {
            condition.into_wire(
                &format!("nodes[{index}].if_version"),
                put_node_request::Condition::IfVersion,
                put_node_request::Condition::IfAbsent,
            )
        })
        .transpose()?;
    let json = serde_json::to_vec(&node.value).encode_context("node json")?;
    Ok(PutNodeRequest {
        tenant_id: tenant_id.to_string(),
        graph: graph.to_string(),
        node_id: node.node_id,
        json,
        request_id: node.request_id.unwrap_or_else(default_put_node_request_id),
        condition,
    })
}

/// Build the ordered `PutNodeRequest` batch for [`RociaDbClient::put_nodes`],
/// one [`build_put_node_request`] per item. Item order is preserved (`nodes`
/// is consumed in the order given) and duplicate `node_id`s are not merged:
/// each [`NodeInput`] becomes exactly one `PutNodeRequest`. Every item is
/// built before any is sent, so an item that cannot be — a value that does not
/// encode, an empty `if_version` — fails the batch with nothing written.
fn build_put_node_requests(
    tenant_id: &str,
    graph: &str,
    nodes: Vec<NodeInput>,
) -> Result<Vec<PutNodeRequest>> {
    nodes
        .into_iter()
        .enumerate()
        .map(|(index, node)| build_put_node_request(tenant_id, graph, index, node))
        .collect()
}

/// Build the `AddEdgeRequest` for one [`EdgeInput`], encoding its `value` as
/// JSON and defaulting an absent `request_id`. Same rationale as
/// [`build_put_node_request`]: `from` and `to` are two same-typed `String`
/// fields carried from `edge` into the request, and this makes that mapping
/// unit-testable without a live connection.
fn build_add_edge_request(tenant_id: &str, graph: &str, edge: EdgeInput) -> Result<AddEdgeRequest> {
    let json = serde_json::to_vec(&edge.value).encode_context("edge json")?;
    Ok(AddEdgeRequest {
        tenant_id: tenant_id.to_string(),
        graph: graph.to_string(),
        edge_id: edge.edge_id,
        from: edge.from,
        to: edge.to,
        label: edge.label,
        json,
        request_id: edge.request_id.unwrap_or_else(default_add_edge_request_id),
    })
}

/// Build the ordered `AddEdgeRequest` batch for [`RociaDbClient::add_edges`].
/// Same guarantees as [`build_put_node_requests`]: order preserved,
/// duplicate `edge_id`s not merged.
fn build_add_edge_requests(
    tenant_id: &str,
    graph: &str,
    edges: Vec<EdgeInput>,
) -> Result<Vec<AddEdgeRequest>> {
    edges
        .into_iter()
        .map(|edge| build_add_edge_request(tenant_id, graph, edge))
        .collect()
}

/// The wire value of a [`PathDirection`]. The SDK always sends an explicit
/// direction, never `PATH_DIRECTION_UNSPECIFIED`: the server reads that as
/// `OUT` for the request, and as the request's direction for a step, and
/// sending the direction itself keeps the request saying what it means.
fn wire_path_direction(direction: PathDirection) -> i32 {
    let wire = match direction {
        PathDirection::Out => WirePathDirection::Out,
        PathDirection::In => WirePathDirection::In,
        PathDirection::Any => WirePathDirection::Any,
    };
    wire as i32
}

/// Build the `ShortestPathRequest` for [`RociaDbClient::shortest_path`].
/// Pulled out as a pure, network-free function for the same reason as
/// [`build_add_edge_request`]: `from`, `to`, the waypoints and the label are
/// all same-typed strings, and a swap among them would still compile.
///
/// Rejects `max_hops == Some(0)` here, as [`crate::page_request`] rejects a
/// zero page limit: the server would refuse it with `INVALID_ARGUMENT`, and
/// the caller gets the same answer without the round trip. The upper bound
/// is the server's configurable `limits.max_path_hops`, so it is left to the
/// server. `max_hops == None` stays absent on the wire — not 5 — so that the
/// server's own rule applies: 5, or its ceiling if an operator set that
/// lower, where an explicit 5 would be refused; with steps, their number.
///
/// With steps, the three rules the server applies whatever its configuration
/// are checked here too, in its order: no non-blank `label` (blank is the
/// server's "no filter", so it passes), no waypoint, and no explicit
/// `max_hops` below the number of steps. The number of steps against the
/// configurable ceiling is the server's. A step without a direction is sent
/// with the search's, explicitly.
fn build_shortest_path_request(
    tenant_id: &str,
    graph: &str,
    from: &str,
    to: &str,
    options: ShortestPathOptions,
) -> Result<ShortestPathRequest> {
    if options.max_hops == Some(0) {
        return Err(RociaDbError::validation(
            "max_hops must be greater than zero",
        ));
    }
    if !options.steps.is_empty() {
        if options
            .label
            .as_deref()
            .is_some_and(|label| !label.trim().is_empty())
        {
            return Err(RociaDbError::validation(
                "label and steps cannot be combined: give each step its label",
            ));
        }
        if !options.via.is_empty() {
            return Err(RociaDbError::validation("via and steps cannot be combined"));
        }
        let count = options.steps.len();
        if options
            .max_hops
            .is_some_and(|hops| usize::try_from(hops).is_ok_and(|hops| hops < count))
        {
            return Err(RociaDbError::validation(format!(
                "max_hops must be >= the number of steps ({count})"
            )));
        }
    }
    let direction = options.direction;
    Ok(ShortestPathRequest {
        tenant_id: tenant_id.to_string(),
        graph: graph.to_string(),
        from: from.to_string(),
        to: to.to_string(),
        via: options.via,
        label: options.label.unwrap_or_default(),
        max_hops: options.max_hops,
        direction: wire_path_direction(direction),
        steps: options
            .steps
            .into_iter()
            .map(|step| WirePathStep {
                label: step.label.unwrap_or_default(),
                direction: wire_path_direction(step.direction.unwrap_or(direction)),
            })
            .collect(),
    })
}

/// Turn a `ShortestPathResponse` into the path it carries, or `None` when it
/// carries none. The server answers "no path within the hop limit" with two
/// empty lists, while a path always holds at least its `from` node, so an
/// empty `node_ids` is the one signal of "no path".
///
/// `steps` is the number of steps the request carried. A server that applies
/// them returns a path of exactly that many hops, or none; a path of any other
/// length comes from one that dropped the field unread, and is
/// [`RociaDbError::PathLengthMismatch`] rather than a path the caller would
/// take for one of the shape it asked for.
fn path_from_response(response: ShortestPathResponse, steps: usize) -> Result<Option<GraphPath>> {
    if response.node_ids.is_empty() {
        return Ok(None);
    }
    if steps > 0 && response.edge_ids.len() != steps {
        return Err(RociaDbError::PathLengthMismatch {
            expected: steps,
            actual: response.edge_ids.len(),
        });
    }
    Ok(Some(GraphPath {
        node_ids: response.node_ids,
        edge_ids: response.edge_ids,
    }))
}

/// Split an ordered batch into groups sharing the same `key`, preserving
/// each group's internal order (the order `items` were given in). Used by
/// [`RociaDbClient::put_nodes`] and [`RociaDbClient::add_edges`] to let
/// items with different keys (`node_id`/`edge_id`) fan out fully
/// concurrently while items sharing a key are dispatched strictly one after
/// another — see those methods' doc comments for why that matters for a
/// batch carrying a duplicate id. Which group runs before which is
/// unconstrained (a `HashMap` is used, so that order is arbitrary): only
/// the order *within* a group is a guarantee, because only that order is
/// one the caller can actually observe (items with different ids are
/// applied to unrelated server-side state, so nothing distinguishes one
/// interleaving of them from another).
fn group_preserving_order<T>(items: Vec<T>, key: impl Fn(&T) -> &str) -> Vec<Vec<T>> {
    let mut groups: HashMap<String, Vec<T>> = HashMap::new();
    for item in items {
        groups.entry(key(&item).to_string()).or_default().push(item);
    }
    groups.into_values().collect()
}

/// Decide whether neighbor pagination should keep going, given every cursor
/// already used earlier in this pagination pass (`seen_cursors`, which the
/// caller is expected to have inserted the just-used cursor into before
/// calling this) and the `next_cursor` the last page came back with.
/// Continues on any fresh cursor — including when the page that carried it
/// was empty or shorter than the requested limit, since the server can
/// legitimately hand back a short or empty page mid-listing (a stale index
/// entry pointing at a deleted node, for example) followed by more data.
/// Stops only when `next_cursor` is absent, or when it repeats *any* cursor
/// already used in this pass, not just the one used immediately before it.
///
/// That broader check is what lets this catch a multi-step cycle
/// (`A -> B -> A -> B -> ...`) and not just an immediate repeat (`A -> A`):
/// a two-cursor loop would otherwise pass the narrower "does it match the
/// previous cursor" test forever, since the previous cursor is never the
/// one it repeats. `seen_cursors` grows by at most one entry per page
/// fetched, so its size is bounded by however many *distinct* cursors a
/// listing legitimately produces — the same order of magnitude as the
/// neighbors already being accumulated in `get_neighbor_nodes`'s `Vec`, and
/// nowhere near enough to be worth trading away for a cheaper but lossier
/// fixed-size window. A cursor that never repeats never stops the
/// pagination, no matter how many pages that takes, so — unlike a hard
/// page-count cap — this can't mistake a long but genuine listing for a
/// runaway loop and truncate it early.
fn next_pagination_cursor(
    seen_cursors: &HashSet<String>,
    next_cursor: Option<String>,
) -> Option<String> {
    match next_cursor {
        Some(next_cursor) if !seen_cursors.contains(&next_cursor) => Some(next_cursor),
        _ => None,
    }
}

impl RociaDbClient {
    /// Fetch one node and decode its JSON payload into `T`.
    ///
    /// `node_id` is the complete node id, `label:id` by convention (for
    /// example `"product:sku-1"`). Pass `serde_json::Value` as `T` —
    /// `get_node::<Value>(..)` — when the shape is not known up front. An
    /// unknown `node_id` is `NOT_FOUND`.
    pub async fn get_node<T: DeserializeOwned>(
        &self,
        tenant_id: &str,
        graph: &str,
        node_id: &str,
    ) -> Result<T> {
        debug!(
            tenant_id = tenant_id,
            graph = graph,
            node_id = node_id,
            "loading graph node"
        );
        let response = self.get_node_response(tenant_id, graph, node_id).await?;
        serde_json::from_slice(&response.json).decode_context("node json")
    }

    /// Fetch one node like [`get_node`](Self::get_node), and the version the
    /// server reports for it.
    ///
    /// The version is what [`NodeInput::with_if_version`] takes, to write the
    /// node back through [`put_nodes`](Self::put_nodes) only if nobody wrote it
    /// in between. It fingerprints the stored content; compare it for equality
    /// only. It is `None` from a server older than rocia-db 1.1.0, which does
    /// not report one — and ignores write conditions. Either way it describes
    /// the instance that answered the read: during a rolling upgrade, a
    /// version read from a 1.1 instance does not stop the write that follows
    /// from reaching an older one, which writes anyway; see
    /// [`WriteCondition`]. Same call, same errors as
    /// [`get_node`](Self::get_node): an unknown `node_id` is `NOT_FOUND`.
    pub async fn get_node_versioned<T: DeserializeOwned>(
        &self,
        tenant_id: &str,
        graph: &str,
        node_id: &str,
    ) -> Result<Versioned<T>> {
        debug!(
            tenant_id = tenant_id,
            graph = graph,
            node_id = node_id,
            "loading graph node with its version"
        );
        let response = self.get_node_response(tenant_id, graph, node_id).await?;
        let value = serde_json::from_slice(&response.json).decode_context("node json")?;
        Ok(Versioned {
            value,
            version: non_empty(response.version),
        })
    }

    /// The one `GetNode` call behind [`get_node`](Self::get_node) and
    /// [`get_node_versioned`](Self::get_node_versioned).
    async fn get_node_response(
        &self,
        tenant_id: &str,
        graph: &str,
        node_id: &str,
    ) -> Result<GetNodeResponse> {
        let request = GetNodeRequest {
            tenant_id: tenant_id.to_string(),
            graph: graph.to_string(),
            node_id: node_id.to_string(),
        };
        self.unary("failed to load node", request, |request| {
            let mut upstream = self.upstream_graph.clone();
            async move { upstream.get_node(request).await }
        })
        .await
    }

    /// Fetch one edge by id and decode its properties into `T`.
    ///
    /// This reads one edge's properties — the JSON carried on a relation: a
    /// weight, a status, a date — together with its endpoints and label.
    /// [`RociaDbClient::neighbors_out`] and [`RociaDbClient::neighbors_in`]
    /// name the neighbor and the edge id only; to read the properties of
    /// every edge on a page of neighbors in the same call, use
    /// [`RociaDbClient::neighbor_entries_out`] or
    /// [`RociaDbClient::neighbor_entries_in`] with
    /// [`NeighborOptions::with_include_edges`], against rocia-db 1.1.0 or
    /// later.
    ///
    /// The server returns `NOT_FOUND` for an unknown `edge_id`, just as
    /// [`RociaDbClient::get_node`] does for a missing node. An edge id is
    /// scoped to one `(tenant_id, graph)` pair: the same id under another
    /// graph, or for another tenant, is a different edge and therefore
    /// absent.
    ///
    /// The properties come back in the shape they were written in, not as
    /// the bytes originally sent: the server normalizes JSON on write
    /// (object keys sorted, whitespace stripped).
    ///
    /// Unlike [`RociaDbClient::get_node`], this read is not served from a
    /// server-side cache — every call reaches storage.
    pub async fn get_edge<T: DeserializeOwned>(
        &self,
        tenant_id: &str,
        graph: &str,
        edge_id: &str,
    ) -> Result<Edge<T>> {
        debug!(
            tenant_id = tenant_id,
            graph = graph,
            edge_id = edge_id,
            "loading graph edge"
        );
        let request = GetEdgeRequest {
            tenant_id: tenant_id.to_string(),
            graph: graph.to_string(),
            edge_id: edge_id.to_string(),
        };
        let response = self
            .unary("failed to load edge", request, |request| {
                let mut upstream = self.upstream_graph.clone();
                async move { upstream.get_edge(request).await }
            })
            .await?;
        let value = serde_json::from_slice::<T>(&response.json).decode_context("edge json")?;
        Ok(edge_from_response(edge_id, response, value))
    }

    /// Create or replace one node, using its complete node id (for example
    /// `"product:sku-1"`).
    ///
    /// Like a document write, this replaces the node's properties outright
    /// rather than merging them. See the [idempotency key
    /// defaults](WriteOptions#idempotency-key-defaults) for the key used
    /// when [`WriteOptions::request_id`] is unset.
    ///
    /// This write takes no [`WriteCondition`]. To write one node only if it
    /// still has the version you read, or only if it does not exist yet, pass
    /// a one-item batch to [`put_nodes`](Self::put_nodes):
    /// `put_nodes(tenant_id, graph, [NodeInput::new(node_id, value).with_if_version(version)])`.
    pub async fn put_node<T: Serialize + ?Sized>(
        &self,
        tenant_id: &str,
        graph: &str,
        node_id: &str,
        value: &T,
        options: WriteOptions,
    ) -> Result<()> {
        debug!(
            tenant_id = tenant_id,
            graph = graph,
            node_id = node_id,
            "upserting graph node"
        );
        let request = PutNodeRequest {
            tenant_id: tenant_id.to_string(),
            graph: graph.to_string(),
            node_id: node_id.to_string(),
            json: serde_json::to_vec(value).encode_context("node json")?,
            request_id: options
                .request_id
                .unwrap_or_else(default_put_node_request_id),
            condition: None,
        };
        self.unary("failed to upsert node", request, |request| {
            let mut upstream = self.upstream_graph.clone();
            async move { upstream.put_node(request).await }
        })
        .await?;
        Ok(())
    }

    /// Upsert a batch of nodes in a graph with bounded concurrency (at most
    /// 10 `PutNode` calls in flight at once). `nodes` is consumed in the
    /// order the caller provides — duplicate `node_id`s are **not** merged,
    /// both are sent. Items with different `node_id`s run fully
    /// concurrently against each other (up to the 10-in-flight bound), but
    /// items sharing a `node_id` are dispatched strictly one after another,
    /// in the order given: the next `PutNode` call for that id is not sent
    /// until the previous one's response comes back. That makes
    /// last-item-wins genuinely true for a duplicate id — the caller's last
    /// write really is the last one the server applies — rather than a race
    /// between two in-flight calls whose completion order the network, not
    /// the caller, decides.
    ///
    /// **This batch is not atomic and stops at the first error**: on
    /// failure, in-flight requests are cancelled and the error does not say
    /// which items had already succeeded. To resume after a failure, replay
    /// the same `nodes` sequence with the same [`NodeInput::request_id`]
    /// values you used the first time — the server deduplicates on
    /// `(tenant, operation, target, request_id)`, so already-applied writes
    /// are recognized and skipped rather than reapplied, and only the
    /// writes that never landed actually happen.
    ///
    /// Each item may carry its own [`WriteCondition`]
    /// ([`NodeInput::with_if_version`], [`NodeInput::with_if_absent`]). A
    /// refused condition is an error like any other: that item writes nothing
    /// and the batch stops. An empty `if_version` on any item is refused with
    /// [`RociaDbError::Validation`] before the first item is sent.
    pub async fn put_nodes(
        &self,
        tenant_id: &str,
        graph: &str,
        nodes: impl IntoIterator<Item = NodeInput>,
    ) -> Result<()> {
        let requests = build_put_node_requests(tenant_id, graph, nodes.into_iter().collect())?;
        debug!(
            tenant_id = tenant_id,
            graph = graph,
            node_count = requests.len(),
            "upserting graph nodes batch"
        );
        let groups = group_preserving_order(requests, |request| request.node_id.as_str());
        stream::iter(groups.into_iter().map(Ok::<_, RociaDbError>))
            .try_for_each_concurrent(CONCURRENT_REQUESTS, |group| async move {
                for node in group {
                    self.unary("failed to upsert node", node, |request| {
                        let mut upstream = self.upstream_graph.clone();
                        async move { upstream.put_node(request).await }
                    })
                    .await?;
                }
                Ok(())
            })
            .await
    }

    /// Create one edge, or replace the one `edge.edge_id` already names.
    ///
    /// The server returns `NOT_FOUND` if `edge.from` or `edge.to` does not
    /// already exist as a node in `graph`: create both endpoint nodes before
    /// adding an edge between them.
    ///
    /// **A `(from, label, to)` triplet names at most one edge.** The
    /// adjacency index is keyed by that triplet and does not carry the edge
    /// id, so adding a *second* edge over a triplet another edge already
    /// holds fails with `ALREADY_EXISTS`. Reusing the **same** `edge_id`
    /// over its own triplet stays allowed and replaces its properties —
    /// which is what makes replaying a successful `add_edge` harmless. A
    /// known `edge_id` may also change endpoints or label: its former
    /// adjacency is retracted in the same transaction.
    ///
    /// See the [idempotency key
    /// defaults](WriteOptions#idempotency-key-defaults) for the key used
    /// when [`EdgeInput::request_id`] is unset.
    pub async fn add_edge(&self, tenant_id: &str, graph: &str, edge: EdgeInput) -> Result<()> {
        let request = build_add_edge_request(tenant_id, graph, edge)?;
        debug!(
            tenant_id = tenant_id,
            graph = graph,
            edge_id = %request.edge_id,
            from = %request.from,
            to = %request.to,
            label = %request.label,
            "upserting graph edge"
        );
        self.unary("failed to add edge", request, |request| {
            let mut upstream = self.upstream_graph.clone();
            async move { upstream.add_edge(request).await }
        })
        .await?;
        Ok(())
    }

    /// Upsert a batch of edges with bounded concurrency (at most 10
    /// `AddEdge` calls in flight at once). `edges` is consumed in the order
    /// the caller provides — duplicate `edge_id`s are **not** merged, both
    /// are sent. Items with different `edge_id`s run fully concurrently
    /// against each other (up to the 10-in-flight bound), but items sharing
    /// an `edge_id` are dispatched strictly one after another, in the order
    /// given: the next `AddEdge` call for that id is not sent until the
    /// previous one's response comes back. That makes last-item-wins
    /// genuinely true for a duplicate id — the caller's last write really is
    /// the last one the server applies — rather than a race between two
    /// in-flight calls whose completion order the network, not the caller,
    /// decides.
    ///
    /// The server returns `NOT_FOUND` for any edge whose `from` or `to`
    /// node does not already exist in `graph`: create both endpoint
    /// nodes before adding an edge between them. It returns
    /// `ALREADY_EXISTS` for any edge that would be a *second* one over a
    /// `(from, label, to)` triplet another edge already holds — see
    /// [`RociaDbClient::add_edge`].
    ///
    /// **This batch is not atomic and stops at the first error**: on
    /// failure, in-flight requests are cancelled and the error does not say
    /// which items had already succeeded. To resume after a failure, replay
    /// the same `edges` sequence with the same [`EdgeInput::request_id`]
    /// values you used the first time — the server deduplicates on
    /// `(tenant, operation, target, request_id)`, so already-applied writes
    /// are recognized and skipped rather than reapplied, and only the
    /// writes that never landed actually happen.
    pub async fn add_edges(
        &self,
        tenant_id: &str,
        graph: &str,
        edges: impl IntoIterator<Item = EdgeInput>,
    ) -> Result<()> {
        let requests = build_add_edge_requests(tenant_id, graph, edges.into_iter().collect())?;
        debug!(
            tenant_id = tenant_id,
            graph = graph,
            edge_count = requests.len(),
            "upserting graph edges batch"
        );
        let groups = group_preserving_order(requests, |request| request.edge_id.as_str());
        stream::iter(groups.into_iter().map(Ok::<_, RociaDbError>))
            .try_for_each_concurrent(CONCURRENT_REQUESTS, |group| async move {
                for edge in group {
                    self.unary("failed to add edge", edge, |request| {
                        let mut upstream = self.upstream_graph.clone();
                        async move { upstream.add_edge(request).await }
                    })
                    .await?;
                }
                Ok(())
            })
            .await
    }

    /// Delete one edge by id.
    ///
    /// **Idempotent**: deleting an `edge_id` that does not exist succeeds
    /// rather than returning `NOT_FOUND`, exactly like
    /// [`RociaDbClient::delete_document`] and
    /// [`RociaDbClient::delete_file`]. The cost of that is real — a caller
    /// that got the `edge_id` wrong is not told so. Read the edge first,
    /// with [`RociaDbClient::get_edge`], [`RociaDbClient::neighbors_out`] or
    /// [`RociaDbClient::neighbors_in`], when you need to know whether it
    /// existed.
    ///
    /// See the [idempotency key
    /// defaults](WriteOptions#idempotency-key-defaults) for the key used
    /// when [`WriteOptions::request_id`] is unset.
    pub async fn delete_edge(
        &self,
        tenant_id: &str,
        graph: &str,
        edge_id: &str,
        options: WriteOptions,
    ) -> Result<()> {
        debug!(
            tenant_id = tenant_id,
            graph = graph,
            edge_id = edge_id,
            "deleting graph edge"
        );
        let request = DeleteEdgeRequest {
            tenant_id: tenant_id.to_string(),
            graph: graph.to_string(),
            edge_id: edge_id.to_string(),
            request_id: options
                .request_id
                .unwrap_or_else(|| format!("delete_edge:{}", Uuid::new_v4())),
        };
        self.unary("failed to delete edge", request, |request| {
            let mut upstream = self.upstream_graph.clone();
            async move { upstream.delete_edge(request).await }
        })
        .await?;
        Ok(())
    }

    /// Delete one node, and with it every edge that touches it.
    ///
    /// **The edges go too**, in the same atomic write: outgoing, incoming and
    /// self-loops, each with its adjacency entries on both sides. Once this
    /// returns, [`RociaDbClient::get_node`] answers `NOT_FOUND` and
    /// [`RociaDbClient::list_nodes`] no longer names the node. Once every
    /// instance runs rocia-db 1.1.0, the server, which refuses an edge to a
    /// node that does not exist (see [`RociaDbClient::add_edge`]), leaves no
    /// edge behind either: no [`RociaDbClient::neighbors_out`] or
    /// [`RociaDbClient::neighbors_in`] leads to the node, and a node written
    /// again later under the same `node_id` starts with no edges. While
    /// rocia-db 1.0 instances still serve the same `tikv` keyspace, though, an
    /// `add_edge` served by one of them, which does not lock its endpoint
    /// nodes, can commit an edge to this node even after this call has
    /// returned. That edge stays: a neighbor read still leads to the deleted
    /// node, with no payload (see [`NeighborEntry`]), and a node written again
    /// under the same `node_id` starts with it.
    ///
    /// **The cost follows the node's degree**, not the size of the graph: the
    /// server removes three keys per edge, all in one transaction. A node
    /// with a great many edges therefore makes one large write; when that
    /// matters, remove its edges in batches with
    /// [`RociaDbClient::delete_edge`] first.
    ///
    /// **Idempotent**: deleting a `node_id` that does not exist succeeds
    /// rather than returning `NOT_FOUND`, like
    /// [`RociaDbClient::delete_edge`], so a replay of a delete that already
    /// landed is not reported as a failure. Read the node first, with
    /// [`RociaDbClient::get_node`], when you need to know whether it existed.
    /// The server drops the node from its cache before answering. On a
    /// deployment of several instances the others learn of it through the
    /// server's invalidation bus, so a [`RociaDbClient::get_node`] that
    /// another instance serves can still return the node until that message
    /// arrives.
    ///
    /// Needs rocia-db 1.1.0 or later: an older server does not have the RPC
    /// and answers `UNIMPLEMENTED`.
    ///
    /// See the [idempotency key
    /// defaults](WriteOptions#idempotency-key-defaults) for the key used
    /// when [`WriteOptions::request_id`] is unset.
    pub async fn delete_node(
        &self,
        tenant_id: &str,
        graph: &str,
        node_id: &str,
        options: WriteOptions,
    ) -> Result<()> {
        debug!(
            tenant_id = tenant_id,
            graph = graph,
            node_id = node_id,
            "deleting graph node and its edges"
        );
        let request = DeleteNodeRequest {
            tenant_id: tenant_id.to_string(),
            graph: graph.to_string(),
            node_id: node_id.to_string(),
            request_id: options
                .request_id
                .unwrap_or_else(|| format!("delete_node:{}", Uuid::new_v4())),
        };
        self.unary("failed to delete node", request, |request| {
            let mut upstream = self.upstream_graph.clone();
            async move { upstream.delete_node(request).await }
        })
        .await?;
        Ok(())
    }

    /// Return one paginated page of outgoing neighbors.
    ///
    /// The returned cursor is scoped to the exact `(tenant_id, graph, from,
    /// label, direction)` it was issued for, direction included:
    /// [`RociaDbClient::neighbors_in`] walks a distinct index and never
    /// accepts a cursor from here. Replaying it after changing `from`,
    /// `label`, or swapping in `neighbors_in` is rejected with
    /// `INVALID_ARGUMENT` rather than silently served against the new
    /// combination — restart the traversal with `cursor = None` instead.
    pub async fn neighbors_out(
        &self,
        tenant_id: &str,
        graph: &str,
        from: &str,
        label: &str,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Page<Neighbor>> {
        let page = self
            .neighbors_out_page(
                tenant_id,
                graph,
                from,
                label,
                limit,
                cursor,
                NeighborOptions::new(),
            )
            .await?;
        Ok(map_page(page, neighbor_from_wire))
    }

    /// Return one paginated page of incoming neighbors.
    ///
    /// The returned cursor is scoped to the exact `(tenant_id, graph, to,
    /// label, direction)` it was issued for, direction included:
    /// [`RociaDbClient::neighbors_out`] walks a distinct index and never
    /// accepts a cursor from here. Replaying it after changing `to`,
    /// `label`, or swapping in `neighbors_out` is rejected with
    /// `INVALID_ARGUMENT` rather than silently served against the new
    /// combination — restart the traversal with `cursor = None` instead.
    pub async fn neighbors_in(
        &self,
        tenant_id: &str,
        graph: &str,
        to: &str,
        label: &str,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Page<Neighbor>> {
        let page = self
            .neighbors_in_page(
                tenant_id,
                graph,
                to,
                label,
                limit,
                cursor,
                NeighborOptions::new(),
            )
            .await?;
        Ok(map_page(page, neighbor_from_wire))
    }

    /// Return one page of outgoing neighbors with the payloads `options` asks
    /// for: each neighbor's node JSON, each connecting edge's properties, or
    /// both.
    ///
    /// One call, whatever the options: the server reads the page and its
    /// payloads on one state of the store — one transaction on TiKV, one
    /// snapshot on RocksDB — so a payload is never newer or older than the
    /// page that lists it. That read goes to the store, not through the
    /// cache that serves [`RociaDbClient::get_node`]. With both options off
    /// the server's answer is exactly [`RociaDbClient::neighbors_out`]'s.
    ///
    /// Pagination and the cursor's scoping are [`RociaDbClient::neighbors_out`]'s
    /// own: the same `limit` rules, checked before any call, and a cursor that
    /// belongs to the `(tenant_id, graph, from, label, direction)` it was issued
    /// for — the options are not part of that scope.
    ///
    /// A `None` payload means it was not asked for, the server predates
    /// rocia-db 1.1.0 (which ignores the options), or — for a node — the edge
    /// is an orphan; see [`NeighborEntry`].
    ///
    /// # Size
    ///
    /// The whole page, payloads included, is one response and must fit in
    /// the client's [`max_decoding_message_size`] (4 MiB unless the builder
    /// set it): a page of large nodes that outgrows it fails with a
    /// [`RociaDbError::Status`] of code `OUT_OF_RANGE`, and nothing of the
    /// page is returned. Lower `limit`, or raise the ceiling.
    ///
    /// [`max_decoding_message_size`]: crate::RociaDbBuilder::max_decoding_message_size
    // The crate's conventions fix this shape: positional pagination, then the
    // options struct last.
    #[allow(clippy::too_many_arguments)]
    pub async fn neighbor_entries_out(
        &self,
        tenant_id: &str,
        graph: &str,
        from: &str,
        label: &str,
        limit: Option<u32>,
        cursor: Option<&str>,
        options: NeighborOptions,
    ) -> Result<Page<NeighborEntry>> {
        let page = self
            .neighbors_out_page(tenant_id, graph, from, label, limit, cursor, options)
            .await?;
        Ok(map_page(page, neighbor_entry_from_wire))
    }

    /// Return one page of incoming neighbors with the payloads `options` asks
    /// for.
    ///
    /// The incoming counterpart of [`RociaDbClient::neighbor_entries_out`],
    /// with [`RociaDbClient::neighbors_in`]'s pagination and cursor scoping;
    /// see it for the single read, the cache, what a `None` payload means and
    /// the size ceiling, which are identical.
    #[allow(clippy::too_many_arguments)]
    pub async fn neighbor_entries_in(
        &self,
        tenant_id: &str,
        graph: &str,
        to: &str,
        label: &str,
        limit: Option<u32>,
        cursor: Option<&str>,
        options: NeighborOptions,
    ) -> Result<Page<NeighborEntry>> {
        let page = self
            .neighbors_in_page(tenant_id, graph, to, label, limit, cursor, options)
            .await?;
        Ok(map_page(page, neighbor_entry_from_wire))
    }

    /// One `NeighborsOut` page as the wire carries it: the one call behind
    /// both [`RociaDbClient::neighbors_out`] and
    /// [`RociaDbClient::neighbor_entries_out`].
    #[allow(clippy::too_many_arguments)]
    async fn neighbors_out_page(
        &self,
        tenant_id: &str,
        graph: &str,
        from: &str,
        label: &str,
        limit: Option<u32>,
        cursor: Option<&str>,
        options: NeighborOptions,
    ) -> Result<Page<WireNeighbor>> {
        debug!(
            tenant_id = tenant_id,
            graph = graph,
            from = from,
            label = label,
            limit = limit.unwrap_or(DEFAULT_PAGE_SIZE),
            cursor = cursor.unwrap_or(""),
            include_nodes = options.include_nodes,
            include_edges = options.include_edges,
            "listing outgoing neighbors"
        );
        let request = NeighborsOutRequest {
            tenant_id: tenant_id.to_string(),
            graph: graph.to_string(),
            from: from.to_string(),
            label: label.to_string(),
            page: page_request(limit, cursor)?,
            include_nodes: options.include_nodes,
            include_edges: options.include_edges,
        };
        let response = self
            .unary("failed to get outgoing neighbors", request, |request| {
                let mut upstream = self.upstream_graph.clone();
                async move { upstream.neighbors_out(request).await }
            })
            .await?;
        Ok(Page {
            items: response.neighbors,
            next_cursor: response.page.and_then(|page| non_empty(page.next_cursor)),
        })
    }

    /// One `NeighborsIn` page as the wire carries it: the one call behind
    /// both [`RociaDbClient::neighbors_in`] and
    /// [`RociaDbClient::neighbor_entries_in`].
    #[allow(clippy::too_many_arguments)]
    async fn neighbors_in_page(
        &self,
        tenant_id: &str,
        graph: &str,
        to: &str,
        label: &str,
        limit: Option<u32>,
        cursor: Option<&str>,
        options: NeighborOptions,
    ) -> Result<Page<WireNeighbor>> {
        debug!(
            tenant_id = tenant_id,
            graph = graph,
            to = to,
            label = label,
            limit = limit.unwrap_or(DEFAULT_PAGE_SIZE),
            cursor = cursor.unwrap_or(""),
            include_nodes = options.include_nodes,
            include_edges = options.include_edges,
            "listing incoming neighbors"
        );
        let request = NeighborsInRequest {
            tenant_id: tenant_id.to_string(),
            graph: graph.to_string(),
            to: to.to_string(),
            label: label.to_string(),
            page: page_request(limit, cursor)?,
            include_nodes: options.include_nodes,
            include_edges: options.include_edges,
        };
        let response = self
            .unary("failed to get incoming neighbors", request, |request| {
                let mut upstream = self.upstream_graph.clone();
                async move { upstream.neighbors_in(request).await }
            })
            .await?;
        Ok(Page {
            items: response.neighbors,
            next_cursor: response.page.and_then(|page| non_empty(page.next_cursor)),
        })
    }

    /// Find a shortest path, in hops, from `from` to `to`, computed by the
    /// server in a single call.
    ///
    /// Returns `Ok(None)` when no path exists within the hop limit — an
    /// answer, not an error — and `Ok(Some(path))` otherwise; see
    /// [`GraphPath`] for its shape. `from == to` with no waypoint and no step
    /// is a path of zero hops: `Some`, with one node and no edge.
    ///
    /// [`ShortestPathOptions`] carries the rest: waypoints the path must go
    /// through in order, a label every hop must carry, a hop limit, and the
    /// [`PathDirection`] edges are followed in. With waypoints, each leg
    /// (`from -> via[0]`, …, `via[n-1] -> to`) is searched as a shortest path
    /// of its own and the legs are joined end to end, so the hop limit
    /// covers their total and a node may appear in two legs. The order of the
    /// waypoints is the caller's: the server does not look for a better one.
    ///
    /// Or, instead of a label and waypoints, [`steps`](ShortestPathOptions::steps)
    /// fix the shape of the path hop by hop — one label and direction per
    /// hop, exactly that many hops — which is how a permission rule such as
    /// `task --team--> team --member--> user` is checked in one call.
    ///
    /// # Steps and older servers
    ///
    /// Steps need rocia-db 1.1.0-rc.2 or later. An older server does not
    /// know the field and drops it **without an error**: it answers the plain
    /// shortest path over every label, as if no step had been given — a
    /// wider answer, not a refusal, which a permission check must not take
    /// for a match. The SDK returns [`RociaDbError::PathLengthMismatch`]
    /// instead of such a path when its length differs from the number of
    /// steps, which a server that applies them never does. A path of the
    /// right length over the wrong labels cannot be told apart that way, so
    /// that check is a backstop, not a version check: run code that relies
    /// on steps against a server you know to be recent enough.
    ///
    /// # What the server guarantees
    ///
    /// - **Fewest hops**, not cheapest: edges carry no weight in the search.
    ///   With steps, every candidate has the same number of hops.
    /// - **Determinism.** Among equally short legs, the server returns the
    ///   one whose sequence of node ids is smallest in lexicographic (UTF-8
    ///   byte) order; between two edges joining the same pair of nodes, the
    ///   smaller label; under [`PathDirection::Any`], an edge walked the way
    ///   it points before one walked backwards. The same graph and the same
    ///   request give the same path.
    /// - **One snapshot.** The whole search reads a single state of the
    ///   graph, so a path never mixes an edge already deleted with one added
    ///   since. Nothing is cached: every call reads storage.
    /// - **No pagination.** The hop limit bounds the path, so it comes back
    ///   whole.
    ///
    /// # Errors
    ///
    /// - `NOT_FOUND` when `from`, `to` or a waypoint is not a node of
    ///   `graph` for `tenant_id`. The message names the field (`from`, `to`,
    ///   `via[1]`), not the id. This is what tells a mistyped id apart from
    ///   two nodes with no path between them, which is `Ok(None)`.
    /// - `INVALID_ARGUMENT` for a `max_hops` above the server's ceiling
    ///   (`limits.max_path_hops`, 10 by default, which the message names),
    ///   more waypoints or more steps than that ceiling, or an id or a step
    ///   label the server's identifier rules refuse (the message names
    ///   `steps[i].label`).
    /// - [`RociaDbError::Validation`], before any call, for a zero
    ///   `max_hops`, and with steps, for a non-blank `label`, any waypoint, or
    ///   a `max_hops` below the number of steps: the server would refuse each
    ///   of them with `INVALID_ARGUMENT` whatever its configuration.
    /// - [`RociaDbError::PathLengthMismatch`] when a search by steps comes back
    ///   with a path of another length; see *Steps and older servers* above.
    /// - `RESOURCE_EXHAUSTED`, reason `path_budget_exhausted`, when the
    ///   search would read more adjacency entries than the server allows
    ///   (`limits.max_path_visited`, 100 000 by default). Replaying the same
    ///   request against the same graph fails the same way: narrow it with a
    ///   label, a lower hop limit or fewer waypoints instead — with steps, a
    ///   label, or a direction other than [`PathDirection::Any`], on each step
    ///   that has none.
    /// - `ABORTED` on a transient storage conflict, which can reach any read
    ///   on the server's `tikv` backend; [`RociaDbClient::retry`] replays it.
    /// - `UNIMPLEMENTED` from a server that does not have this RPC: any
    ///   release before rocia-db 1.1.0-rc.1.
    pub async fn shortest_path(
        &self,
        tenant_id: &str,
        graph: &str,
        from: &str,
        to: &str,
        options: ShortestPathOptions,
    ) -> Result<Option<GraphPath>> {
        debug!(
            tenant_id = tenant_id,
            graph = graph,
            from = from,
            to = to,
            via_count = options.via.len(),
            label = options.label.as_deref().unwrap_or(""),
            max_hops = ?options.max_hops,
            direction = ?options.direction,
            step_count = options.steps.len(),
            "searching shortest graph path"
        );
        let steps = options.steps.len();
        let request = build_shortest_path_request(tenant_id, graph, from, to, options)?;
        let response = self
            .unary("failed to find shortest path", request, |request| {
                let mut upstream = self.upstream_graph.clone();
                async move { upstream.shortest_path(request).await }
            })
            .await?;
        path_from_response(response, steps)
    }

    /// Return one paginated page of graph names holding at least one node.
    pub async fn list_graphs(
        &self,
        tenant_id: &str,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Page<String>> {
        debug!(
            tenant_id = tenant_id,
            limit = limit.unwrap_or(DEFAULT_PAGE_SIZE),
            cursor = cursor.unwrap_or(""),
            "listing graphs"
        );
        let request = ListGraphsRequest {
            tenant_id: tenant_id.to_string(),
            page: page_request(limit, cursor)?,
        };
        let response = self
            .unary("failed to list graphs", request, |request| {
                let mut upstream = self.upstream_graph.clone();
                async move { upstream.list_graphs(request).await }
            })
            .await?;
        Ok(Page {
            items: response.graphs,
            next_cursor: response.page.and_then(|page| non_empty(page.next_cursor)),
        })
    }

    /// Return one paginated page of node ids stored in one graph.
    ///
    /// An unknown `graph` name, or one that belongs to another tenant,
    /// returns `Ok` with an empty [`Page<T>`] and no cursor — never an error.
    /// A graph has no independent existence in the server's data model: it
    /// comes into being the moment its first node is written by
    /// [`RociaDbClient::put_node`], and there is no separate record of it
    /// for a lookup to have failed against. That makes "this graph does not
    /// exist" and "this graph exists but is empty" the same observable
    /// state from here. A caller that needs to tell the two apart cannot do
    /// so from this call alone: check the name against
    /// [`RociaDbClient::list_graphs`], or write a node to it, instead.
    pub async fn list_nodes(
        &self,
        tenant_id: &str,
        graph: &str,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Page<String>> {
        debug!(
            tenant_id = tenant_id,
            graph = graph,
            limit = limit.unwrap_or(DEFAULT_PAGE_SIZE),
            cursor = cursor.unwrap_or(""),
            "listing graph nodes"
        );
        let request = ListNodesRequest {
            tenant_id: tenant_id.to_string(),
            graph: graph.to_string(),
            page: page_request(limit, cursor)?,
        };
        let response = self
            .unary("failed to list nodes", request, |request| {
                let mut upstream = self.upstream_graph.clone();
                async move { upstream.list_nodes(request).await }
            })
            .await?;
        Ok(Page {
            items: response.node_ids,
            next_cursor: response.page.and_then(|page| non_empty(page.next_cursor)),
        })
    }

    /// Return one page of outgoing neighbors of `node_id` over `label`, each
    /// with its node payload decoded into `T`.
    ///
    /// The bounded counterpart of
    /// [`RociaDbClient::get_outgoing_neighbor_nodes`], and the one to reach
    /// for by default: exactly one [`RociaDbClient::neighbors_out`] call for
    /// the page the caller asked for, followed by one `GetNode` per neighbor
    /// *on that page* (at most 10 in flight at a time, order preserved). The
    /// work is therefore bounded by `limit`, not by the node's degree, and
    /// `next_cursor` drives the next page exactly as it does for
    /// [`RociaDbClient::neighbors_out`] — including its scoping rules: a
    /// cursor belongs to the `(tenant_id, graph, node_id, label, direction)`
    /// it was issued for and is rejected anywhere else.
    ///
    /// A neighbor whose node has been deleted between the two calls makes
    /// the whole page fail with `NOT_FOUND`, since the page is decoded as a
    /// unit — the same behaviour as the all-pages variants.
    ///
    /// Against rocia-db 1.1.0 or later,
    /// [`RociaDbClient::neighbor_entries_out`] with
    /// [`NeighborOptions::with_include_nodes`] reads the same page and its
    /// nodes in one call, on one state of the store.
    pub async fn neighbor_nodes_out<T: DeserializeOwned>(
        &self,
        tenant_id: &str,
        graph: &str,
        node_id: &str,
        label: &str,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Page<NeighborNode<T>>> {
        let page = self
            .neighbors_out(tenant_id, graph, node_id, label, limit, cursor)
            .await?;
        Ok(Page {
            items: self
                .fetch_neighbor_nodes(tenant_id, graph, page.items)
                .await?,
            next_cursor: page.next_cursor,
        })
    }

    /// Return one page of incoming neighbors of `node_id` over `label`, each
    /// with its node payload decoded into `T`.
    ///
    /// The incoming counterpart of [`RociaDbClient::neighbor_nodes_out`],
    /// built on [`RociaDbClient::neighbors_in`]; see it for the cost and the
    /// cursor rules, which are identical. Against rocia-db 1.1.0 or later,
    /// [`RociaDbClient::neighbor_entries_in`] reads the page and its nodes in
    /// one call.
    pub async fn neighbor_nodes_in<T: DeserializeOwned>(
        &self,
        tenant_id: &str,
        graph: &str,
        node_id: &str,
        label: &str,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Page<NeighborNode<T>>> {
        let page = self
            .neighbors_in(tenant_id, graph, node_id, label, limit, cursor)
            .await?;
        Ok(Page {
            items: self
                .fetch_neighbor_nodes(tenant_id, graph, page.items)
                .await?,
            next_cursor: page.next_cursor,
        })
    }

    /// Load **every** outgoing neighbor of `node_id` over `label` and decode
    /// each neighbor's node payload into `T`.
    ///
    /// Unbounded by design: this walks **every** page of
    /// [`RociaDbClient::neighbors_out`] (50 neighbors per page, not
    /// caller-tunable) and then issues one `GetNode` per neighbor, at most
    /// 10 in flight at a time, collecting the lot in memory. Cost and
    /// memory therefore scale with the node's degree, and nothing here caps
    /// either — there is no `limit` to pass and no cursor to stop on.
    ///
    /// Prefer [`RociaDbClient::neighbor_nodes_out`], which does the same
    /// work one page at a time, whenever the node's degree is not something
    /// you control; use this one only when "all of them" is genuinely what
    /// the caller means and the degree is known to be small.
    pub async fn get_outgoing_neighbor_nodes<T: DeserializeOwned>(
        &self,
        tenant_id: &str,
        graph: &str,
        node_id: &str,
        label: &str,
    ) -> Result<Vec<NeighborNode<T>>> {
        self.get_neighbor_nodes(
            tenant_id,
            graph,
            node_id,
            label,
            NeighborDirection::Outgoing,
        )
        .await
    }

    /// Load **every** incoming neighbor of `node_id` over `label` and decode
    /// each neighbor's node payload into `T`.
    ///
    /// The incoming counterpart of
    /// [`RociaDbClient::get_outgoing_neighbor_nodes`], with the same
    /// unbounded cost: see it for what that means for a high-degree node,
    /// and reach for [`RociaDbClient::neighbor_nodes_in`] instead when the
    /// degree is not yours to control.
    pub async fn get_incoming_neighbor_nodes<T: DeserializeOwned>(
        &self,
        tenant_id: &str,
        graph: &str,
        node_id: &str,
        label: &str,
    ) -> Result<Vec<NeighborNode<T>>> {
        self.get_neighbor_nodes(
            tenant_id,
            graph,
            node_id,
            label,
            NeighborDirection::Incoming,
        )
        .await
    }

    // Paginates via `next_pagination_cursor`: see its doc for why an empty
    // or short page never stops the loop on its own, and why `seen_cursors`
    // — rather than just the one cursor used most recently — is what lets a
    // multi-step cycle be caught.
    async fn get_neighbor_nodes<T: DeserializeOwned>(
        &self,
        tenant_id: &str,
        graph: &str,
        node_id: &str,
        label: &str,
        direction: NeighborDirection,
    ) -> Result<Vec<NeighborNode<T>>> {
        let mut cursor: Option<String> = None;
        let mut seen_cursors = HashSet::new();
        let mut neighbors = Vec::new();
        loop {
            if let Some(current) = cursor.as_deref() {
                seen_cursors.insert(current.to_string());
            }
            let page = match direction {
                NeighborDirection::Outgoing => {
                    self.neighbors_out(
                        tenant_id,
                        graph,
                        node_id,
                        label,
                        Some(NEIGHBOR_PAGE_SIZE),
                        cursor.as_deref(),
                    )
                    .await?
                }
                NeighborDirection::Incoming => {
                    self.neighbors_in(
                        tenant_id,
                        graph,
                        node_id,
                        label,
                        Some(NEIGHBOR_PAGE_SIZE),
                        cursor.as_deref(),
                    )
                    .await?
                }
            };
            neighbors.extend(page.items);
            match next_pagination_cursor(&seen_cursors, page.next_cursor) {
                Some(next_cursor) => cursor = Some(next_cursor),
                None => break,
            }
        }

        debug!(
            tenant_id = tenant_id,
            graph = graph,
            node_id = node_id,
            label = label,
            neighbor_count = neighbors.len(),
            "walked every neighbor page"
        );
        self.fetch_neighbor_nodes(tenant_id, graph, neighbors).await
    }

    /// Fetch and decode the node payload of each neighbor in `neighbors`.
    ///
    /// The fan-out both the paged reads
    /// ([`RociaDbClient::neighbor_nodes_out`],
    /// [`RociaDbClient::neighbor_nodes_in`]) and the all-pages ones
    /// ([`RociaDbClient::get_outgoing_neighbor_nodes`],
    /// [`RociaDbClient::get_incoming_neighbor_nodes`]) end in, so the
    /// concurrency bound, the ordering guarantee and the decode-error context
    /// are defined once. `buffered` — not `buffer_unordered` — because the
    /// result must keep the order the server returned the neighbors in, which
    /// for a paginated read is also the order the next page continues from.
    ///
    /// Each `GetNode` goes through [`RociaDbClient::unary`], so every one of
    /// them carries the per-RPC deadline and the refresh-and-retry on
    /// `UNAUTHENTICATED` individually. One failure aborts the whole fan-out
    /// (`try_collect` short-circuits) and the in-flight calls are dropped.
    async fn fetch_neighbor_nodes<T: DeserializeOwned>(
        &self,
        tenant_id: &str,
        graph: &str,
        neighbors: Vec<Neighbor>,
    ) -> Result<Vec<NeighborNode<T>>> {
        debug!(
            tenant_id = tenant_id,
            graph = graph,
            neighbor_count = neighbors.len(),
            "loading neighbor nodes"
        );
        let tenant_id = tenant_id.to_string();
        let graph = graph.to_string();
        stream::iter(neighbors)
            .map(|neighbor| {
                let request = GetNodeRequest {
                    tenant_id: tenant_id.clone(),
                    graph: graph.clone(),
                    node_id: neighbor.node_id.clone(),
                };
                async move {
                    let response = self
                        .unary("failed to get neighbor node", request, |request| {
                            let mut upstream = self.upstream_graph.clone();
                            async move { upstream.get_node(request).await }
                        })
                        .await?;
                    let value = serde_json::from_slice(&response.json)
                        .decode_context("neighbor node json")?;
                    Ok(NeighborNode {
                        edge_id: neighbor.edge_id,
                        node_id: neighbor.node_id,
                        value,
                    })
                }
            })
            .buffered(CONCURRENT_REQUESTS)
            .try_collect()
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::{
        EdgeInput, GraphPath, NodeInput, PathDirection, PathStep, ShortestPathOptions,
        build_add_edge_request, build_add_edge_requests, build_put_node_requests,
        build_shortest_path_request, edge_from_response, group_preserving_order,
        next_pagination_cursor, path_from_response,
    };
    use super::{WireNeighbor, neighbor_entry_from_wire};
    use crate::pb::upstream::v1::put_node_request;
    use crate::pb::upstream::v1::{
        GetEdgeResponse, PathDirection as WirePathDirection, ShortestPathResponse,
    };
    use crate::{RociaDbError, WriteCondition, non_empty, page_request};
    use serde_json::json;
    use std::collections::HashSet;

    #[test]
    fn neighbor_entry_decodes_its_payloads() {
        #[derive(Debug, PartialEq, serde::Deserialize)]
        struct Weight {
            weight: u32,
        }
        let entry = neighbor_entry_from_wire(WireNeighbor {
            node_id: "b".to_string(),
            edge_id: "e".to_string(),
            node_json: Some(br#"{"name":"bob"}"#.to_vec()),
            edge_json: Some(br#"{"weight":3}"#.to_vec()),
        });
        assert_eq!(entry.node_id, "b");
        assert_eq!(entry.edge_id, "e");
        assert_eq!(
            entry.node::<serde_json::Value>().expect("valid JSON"),
            Some(json!({"name": "bob"}))
        );
        assert_eq!(
            entry.edge::<Weight>().expect("valid JSON"),
            Some(Weight { weight: 3 })
        );
        let error = entry
            .node::<Weight>()
            .expect_err("the node payload has no weight");
        assert!(
            matches!(error, RociaDbError::Decode { .. }),
            "got: {error:?}"
        );

        let bare = neighbor_entry_from_wire(WireNeighbor {
            node_id: "b".to_string(),
            edge_id: "e".to_string(),
            node_json: None,
            edge_json: None,
        });
        assert_eq!(bare.node::<Weight>().expect("nothing to decode"), None);
        assert_eq!(bare.edge::<Weight>().expect("nothing to decode"), None);
    }

    #[test]
    fn node_if_version_and_if_absent_map_to_the_condition_oneof() {
        let requests = build_put_node_requests(
            "tenant",
            "catalog",
            vec![
                NodeInput::new("a", json!({})),
                NodeInput::new("b", json!({})).with_if_version("v1"),
                NodeInput::new("c", json!({})).with_if_absent(),
            ],
        )
        .expect("build must succeed");
        let conditions: Vec<_> = requests
            .into_iter()
            .map(|request| request.condition)
            .collect();
        assert_eq!(
            conditions,
            vec![
                None,
                Some(put_node_request::Condition::IfVersion("v1".to_string())),
                Some(put_node_request::Condition::IfAbsent(true)),
            ]
        );
    }

    #[test]
    fn the_last_node_condition_setter_wins() {
        assert_eq!(
            NodeInput::new("a", json!({}))
                .with_if_absent()
                .with_if_version("v1")
                .condition,
            Some(WriteCondition::IfVersion("v1".to_string()))
        );
        assert_eq!(
            NodeInput::new("a", json!({}))
                .with_if_version("v1")
                .with_if_absent()
                .condition,
            Some(WriteCondition::IfAbsent)
        );
        assert_eq!(NodeInput::new("a", json!({})).condition, None);
    }

    #[test]
    fn an_empty_node_if_version_is_a_validation_error_naming_its_item() {
        let error = build_put_node_requests(
            "tenant",
            "catalog",
            vec![
                NodeInput::new("a", json!({})),
                NodeInput::new("b", json!({})).with_if_version(""),
            ],
        )
        .expect_err("an empty version can only come from a server that sends none");
        assert!(
            matches!(error, RociaDbError::Validation(_)),
            "got: {error:?}"
        );
        assert!(
            error.to_string().contains("nodes[1]"),
            "the error must name the item, got: {error}"
        );
    }

    fn seen(cursors: &[&str]) -> HashSet<String> {
        cursors.iter().map(|cursor| cursor.to_string()).collect()
    }

    #[test]
    fn pagination_uses_defaults_and_hides_empty_cursor() {
        let page = page_request(None, None)
            .expect("page request should not fail")
            .expect("page should be present");
        assert_eq!(page.limit, Some(20));
        assert!(page.cursor.is_empty());
        assert_eq!(non_empty(String::new()), None);
        assert_eq!(non_empty("next".into()).as_deref(), Some("next"));
    }

    #[test]
    fn zero_limit_is_rejected() {
        let error = page_request(Some(0), None).expect_err("limit 0 should be rejected");
        assert!(matches!(error, RociaDbError::Validation(_)));
        assert!(error.to_string().contains("greater than zero"));
    }

    #[test]
    fn pagination_stops_when_next_cursor_is_absent() {
        assert_eq!(next_pagination_cursor(&seen(&[]), None), None);
        assert_eq!(next_pagination_cursor(&seen(&["cursor-1"]), None), None);
    }

    #[test]
    fn pagination_continues_on_empty_page_with_a_fresh_cursor() {
        assert_eq!(
            next_pagination_cursor(&seen(&[]), Some("cursor-1".to_string())),
            Some("cursor-1".to_string())
        );
        assert_eq!(
            next_pagination_cursor(&seen(&["cursor-1"]), Some("cursor-2".to_string())),
            Some("cursor-2".to_string())
        );
    }

    #[test]
    fn pagination_stops_on_an_immediately_repeated_cursor() {
        assert_eq!(
            next_pagination_cursor(&seen(&["cursor-1"]), Some("cursor-1".to_string())),
            None
        );
    }

    #[test]
    fn pagination_stops_on_a_cycle_longer_than_one_step() {
        // A -> B -> A: by the time "cursor-b" is the one just used,
        // "cursor-a" is already in `seen_cursors` from an earlier step, not
        // the one immediately before it. A guard that only compared against
        // the single previous cursor would miss this and loop forever; this
        // is exactly the multi-step cycle the fix is for.
        assert_eq!(
            next_pagination_cursor(
                &seen(&["cursor-a", "cursor-b"]),
                Some("cursor-a".to_string())
            ),
            None
        );
    }

    #[test]
    fn pagination_continues_past_many_distinct_cursors() {
        // A long but genuine listing must never be mistaken for a cycle:
        // as long as every cursor is new, pagination keeps going no matter
        // how many pages have already been seen.
        let already_seen = seen(&["cursor-1", "cursor-2", "cursor-3"]);
        assert_eq!(
            next_pagination_cursor(&already_seen, Some("cursor-4".to_string())),
            Some("cursor-4".to_string())
        );
    }

    #[test]
    fn edge_from_response_does_not_swap_from_and_to() {
        let response = GetEdgeResponse {
            from: "user:1".to_string(),
            to: "user:2".to_string(),
            label: "follows".to_string(),
            json: Vec::new(),
        };

        let edge = edge_from_response("edge-1", response, 42u32);

        // Asserting each field individually (rather than just that the call
        // compiles) is the point: `from` and `to` are both `String`, so a
        // future edit that swapped their assignments in
        // `edge_from_response` would still type-check and pass a test that
        // only checked shape, not value.
        assert_eq!(edge.edge_id, "edge-1");
        assert_eq!(edge.from, "user:1");
        assert_eq!(edge.to, "user:2");
        assert_eq!(edge.label, "follows");
        assert_eq!(edge.value, 42);
    }

    #[test]
    fn build_add_edge_request_does_not_swap_from_and_to() {
        let edge = EdgeInput::new(
            "edge-1",
            "user:1",
            "user:2",
            "follows",
            json!({"since": 2024}),
        );

        let request = build_add_edge_request("tenant-a", "social", edge)
            .expect("building the request should not fail");

        // Same rationale as `edge_from_response_does_not_swap_from_and_to`:
        // `from` and `to` are both `String` fields carried from `EdgeInput`
        // into `AddEdgeRequest`, so a future edit that swapped their
        // assignments in `build_add_edge_request` would still type-check
        // and pass a test that only checked shape, not value.
        assert_eq!(request.tenant_id, "tenant-a");
        assert_eq!(request.graph, "social");
        assert_eq!(request.edge_id, "edge-1");
        assert_eq!(request.from, "user:1");
        assert_eq!(request.to, "user:2");
        assert_eq!(request.label, "follows");
        assert_eq!(
            request.json,
            serde_json::to_vec(&json!({"since": 2024}))
                .expect("encoding a plain JSON object should not fail")
        );
    }

    #[test]
    fn build_shortest_path_request_maps_every_field_in_place() {
        let options = ShortestPathOptions::new()
            .with_via(["user:2", "user:3"])
            .with_label("follows")
            .with_max_hops(7)
            .with_direction(PathDirection::Any);

        let request =
            build_shortest_path_request("tenant-a", "social", "user:1", "user:9", options)
                .expect("building the request should not fail");

        // `from`, `to`, each waypoint and the label are all strings: a swap
        // among them would compile, so each one is asserted by value.
        assert_eq!(request.tenant_id, "tenant-a");
        assert_eq!(request.graph, "social");
        assert_eq!(request.from, "user:1");
        assert_eq!(request.to, "user:9");
        assert_eq!(request.via, vec!["user:2", "user:3"]);
        assert_eq!(request.label, "follows");
        assert_eq!(request.max_hops, Some(7));
        assert_eq!(request.direction, WirePathDirection::Any as i32);
    }

    #[test]
    fn build_shortest_path_request_defaults_leave_the_choices_to_the_server() {
        let request = build_shortest_path_request(
            "tenant-a",
            "social",
            "user:1",
            "user:2",
            ShortestPathOptions::new(),
        )
        .expect("building the request should not fail");

        assert!(request.via.is_empty());
        // An empty label is "every label" on the wire.
        assert_eq!(request.label, "");
        // Absent, not 5: the server then applies 5 or its own lower ceiling,
        // where an explicit 5 above that ceiling would be refused.
        assert_eq!(request.max_hops, None);
        // Explicitly OUT, never UNSPECIFIED.
        assert_eq!(request.direction, WirePathDirection::Out as i32);
        assert_ne!(request.direction, WirePathDirection::Unspecified as i32);
    }

    #[test]
    fn every_path_direction_maps_to_its_own_wire_value() {
        for (direction, wire) in [
            (PathDirection::Out, WirePathDirection::Out),
            (PathDirection::In, WirePathDirection::In),
            (PathDirection::Any, WirePathDirection::Any),
        ] {
            let request = build_shortest_path_request(
                "tenant-a",
                "social",
                "user:1",
                "user:2",
                ShortestPathOptions::new().with_direction(direction),
            )
            .expect("building the request should not fail");
            assert_eq!(request.direction, wire as i32, "{direction:?}");
        }
        assert_eq!(PathDirection::default(), PathDirection::Out);
    }

    #[test]
    fn a_zero_max_hops_is_rejected_before_any_request_is_built() {
        let error = build_shortest_path_request(
            "tenant-a",
            "social",
            "user:1",
            "user:2",
            ShortestPathOptions::new().with_max_hops(0),
        )
        .expect_err("max_hops 0 should be rejected");
        assert!(matches!(error, RociaDbError::Validation(_)));
        assert!(error.to_string().contains("max_hops"));
    }

    #[test]
    fn with_via_replaces_the_waypoints_set_before() {
        let options = ShortestPathOptions::new()
            .with_via(["a", "b"])
            .with_via(vec!["c".to_string()]);
        assert_eq!(options.via, vec!["c"]);
    }

    #[test]
    fn an_empty_response_is_no_path() {
        for steps in [0, 2] {
            assert_eq!(
                path_from_response(ShortestPathResponse::default(), steps)
                    .expect("an empty response is an answer"),
                None,
                "{steps} steps"
            );
        }
    }

    #[test]
    fn a_zero_hop_response_is_a_path_of_one_node() {
        let path = path_from_response(
            ShortestPathResponse {
                node_ids: vec!["user:1".to_string()],
                edge_ids: Vec::new(),
            },
            0,
        )
        .expect("a path without steps is never checked for length");
        assert_eq!(
            path,
            Some(GraphPath {
                node_ids: vec!["user:1".to_string()],
                edge_ids: Vec::new(),
            })
        );
    }

    #[test]
    fn a_path_response_keeps_the_server_order() {
        let path = path_from_response(
            ShortestPathResponse {
                node_ids: vec!["c".to_string(), "a".to_string(), "b".to_string()],
                edge_ids: vec!["e2".to_string(), "e1".to_string()],
            },
            0,
        )
        .expect("a path without steps is never checked for length")
        .expect("a non-empty response is a path");
        assert_eq!(path.node_ids, vec!["c", "a", "b"]);
        assert_eq!(path.edge_ids, vec!["e2", "e1"]);
    }

    /// A response of `hops` hops over the nodes `n0`, `n1`, … and the edges
    /// `e0`, `e1`, ….
    fn path_response(hops: usize) -> ShortestPathResponse {
        ShortestPathResponse {
            node_ids: (0..=hops).map(|index| format!("n{index}")).collect(),
            edge_ids: (0..hops).map(|index| format!("e{index}")).collect(),
        }
    }

    #[test]
    fn a_path_by_steps_of_their_length_is_returned() {
        let path = path_from_response(path_response(2), 2)
            .expect("one hop per step is what a server that applies steps returns")
            .expect("a non-empty response is a path");
        assert_eq!(path.edge_ids, vec!["e0", "e1"]);
    }

    #[test]
    fn a_path_by_steps_of_another_length_is_a_mismatch_not_a_path() {
        // An older server drops `steps` and answers the plain shortest path:
        // shorter, longer, or the zero-hop path of `from == to`. One step is
        // checked as much as several.
        for (steps, hops) in [(2, 0), (2, 1), (2, 3), (1, 0), (1, 2)] {
            let error = path_from_response(path_response(hops), steps)
                .expect_err("a path of another length than the steps must not pass");
            assert!(
                matches!(
                    error,
                    RociaDbError::PathLengthMismatch { expected, actual }
                        if expected == steps && actual == hops
                ),
                "{steps} steps, {hops} hops: {error:?}"
            );
            assert!(error.code().is_none());
        }
        path_from_response(path_response(1), 1)
            .expect("one hop for one step is a path of the shape asked for")
            .expect("a non-empty response is a path");
    }

    #[test]
    fn path_steps_build_from_labels_and_replace_the_steps_set_before() {
        let owned = String::from("member");
        let options = ShortestPathOptions::new()
            .with_steps(["project"])
            .with_steps(vec![PathStep::from("team"), PathStep::from(&owned)]);
        assert_eq!(
            options.steps,
            vec![
                PathStep::new().with_label("team"),
                PathStep::new().with_label("member"),
            ]
        );
        assert_eq!(
            ShortestPathOptions::new().with_steps([owned]).steps,
            vec![PathStep::from("member")]
        );
        let any = PathStep::new();
        assert_eq!((any.label, any.direction), (None, None));
    }

    #[test]
    fn build_shortest_path_request_maps_every_step_in_order() {
        let options = ShortestPathOptions::new()
            .with_direction(PathDirection::In)
            .with_steps([
                PathStep::from("team"),
                PathStep::new(),
                PathStep::from("has").with_direction(PathDirection::Any),
                PathStep::from("owner").with_direction(PathDirection::Out),
            ]);

        let request = build_shortest_path_request("tenant-a", "acl", "task:1", "user:1", options)
            .expect("building the request should not fail");

        let steps: Vec<(&str, i32)> = request
            .steps
            .iter()
            .map(|step| (step.label.as_str(), step.direction))
            .collect();
        // A step without a direction is sent with the search's, explicitly;
        // a step without a label is sent blank, the server's "any label".
        assert_eq!(
            steps,
            vec![
                ("team", WirePathDirection::In as i32),
                ("", WirePathDirection::In as i32),
                ("has", WirePathDirection::Any as i32),
                ("owner", WirePathDirection::Out as i32),
            ]
        );
        assert_eq!(request.direction, WirePathDirection::In as i32);
        assert_eq!(request.label, "");
        assert!(request.via.is_empty());
        // Absent, not the number of steps: the server applies that itself.
        assert_eq!(request.max_hops, None);
    }

    #[test]
    fn a_request_without_steps_sends_none() {
        let request = build_shortest_path_request(
            "tenant-a",
            "acl",
            "task:1",
            "user:1",
            ShortestPathOptions::new().with_label("team"),
        )
        .expect("building the request should not fail");
        assert!(request.steps.is_empty());
    }

    /// The error `build_shortest_path_request` returns for `options`, which
    /// must be a [`RociaDbError::Validation`].
    fn step_validation_error(options: ShortestPathOptions) -> String {
        let error = build_shortest_path_request("tenant-a", "acl", "task:1", "user:1", options)
            .expect_err("these options should be rejected");
        assert!(matches!(error, RociaDbError::Validation(_)), "{error:?}");
        error.to_string()
    }

    #[test]
    fn steps_do_not_combine_with_a_label_or_waypoints() {
        // One step is as much a path by steps as two.
        for steps in [
            ShortestPathOptions::new().with_steps(["team"]),
            ShortestPathOptions::new().with_steps(["team", "member"]),
        ] {
            let message = step_validation_error(steps.clone().with_label("team"));
            assert!(message.contains("label and steps"), "{message}");
            let message = step_validation_error(steps.clone().with_via(["team:1"]));
            assert!(message.contains("via and steps"), "{message}");
        }
        let steps = ShortestPathOptions::new().with_steps(["team", "member"]);
        // A blank label is no filter, on the server as here: it combines.
        for blank in ["", "  "] {
            build_shortest_path_request(
                "tenant-a",
                "acl",
                "task:1",
                "user:1",
                steps.clone().with_label(blank),
            )
            .expect("a blank label is no filter, so it combines with steps");
        }
    }

    #[test]
    fn an_explicit_max_hops_below_the_number_of_steps_is_rejected() {
        let steps = ShortestPathOptions::new().with_steps(["a", "b", "c"]);
        let message = step_validation_error(steps.clone().with_max_hops(2));
        assert!(
            message.contains("max_hops must be >= the number of steps (3)"),
            "{message}"
        );
        for hops in [3, 4, 10] {
            let request = build_shortest_path_request(
                "tenant-a",
                "acl",
                "task:1",
                "user:1",
                steps.clone().with_max_hops(hops),
            )
            .expect("max_hops at or above the number of steps is accepted");
            assert_eq!(request.max_hops, Some(hops));
        }
        // Zero stays the zero-max_hops error, checked first, as on the server.
        let message = step_validation_error(steps.with_max_hops(0));
        assert!(message.contains("greater than zero"), "{message}");
    }

    #[test]
    fn the_step_rules_apply_only_with_steps() {
        build_shortest_path_request(
            "tenant-a",
            "acl",
            "task:1",
            "user:1",
            ShortestPathOptions::new()
                .with_label("team")
                .with_via(["team:1"])
                .with_max_hops(1),
        )
        .expect("without steps, a label, waypoints and a small max_hops are all fine");
    }

    #[test]
    fn build_add_edge_request_keeps_an_explicit_request_id() {
        let edge = EdgeInput::new("edge-1", "user:1", "user:2", "follows", json!(null))
            .with_request_id("retry-1");

        let request = build_add_edge_request("tenant-a", "social", edge)
            .expect("building the request should not fail");

        assert_eq!(request.request_id, "retry-1");
    }

    // `build_put_node_requests` / `build_add_edge_requests` are the pure,
    // network-free cores of `RociaDbClient::put_nodes` /
    // `RociaDbClient::add_edges` (see their doc comments). These tests lock
    // in the three properties an ordered `Vec<NodeInput>` / `Vec<EdgeInput>`
    // batch input must have: caller order is preserved, duplicate keys are
    // not merged, and each item gets its own idempotency key.

    #[test]
    fn put_node_requests_preserve_caller_order() {
        // A `HashMap`-keyed batch input could not guarantee this —
        // iteration order over a hash map is unspecified, so it could
        // silently reorder `PutNode` calls relative to what the caller
        // wrote.
        let nodes = vec![
            NodeInput::new("product:3", json!({"n": 3})),
            NodeInput::new("product:1", json!({"n": 1})),
            NodeInput::new("product:2", json!({"n": 2})),
        ];
        let requests =
            build_put_node_requests("tenant", "catalog", nodes).expect("build must succeed");
        let ids: Vec<&str> = requests.iter().map(|r| r.node_id.as_str()).collect();
        assert_eq!(ids, vec!["product:3", "product:1", "product:2"]);
    }

    #[test]
    fn put_node_requests_do_not_merge_duplicate_node_ids() {
        let nodes = vec![
            NodeInput::new("product:1", json!({"n": 1})),
            NodeInput::new("product:1", json!({"n": 2})),
        ];
        let requests =
            build_put_node_requests("tenant", "catalog", nodes).expect("build must succeed");
        assert_eq!(
            requests.len(),
            2,
            "a HashMap keyed by node_id would have collapsed this to one request"
        );
        assert_eq!(requests[0].node_id, "product:1");
        assert_eq!(requests[1].node_id, "product:1");
        assert_ne!(
            requests[0].json, requests[1].json,
            "each duplicate keeps its own payload"
        );
    }

    #[test]
    fn put_node_requests_use_node_id_verbatim_with_no_label_recomposition() {
        let nodes = vec![NodeInput::new("product:sku-1", json!({}))];
        let requests =
            build_put_node_requests("tenant", "catalog", nodes).expect("build must succeed");
        assert_eq!(requests[0].node_id, "product:sku-1");
    }

    #[test]
    fn put_node_requests_pass_through_caller_supplied_request_id() {
        let nodes =
            vec![NodeInput::new("product:1", json!({})).with_request_id("caller-chosen-id")];
        let requests =
            build_put_node_requests("tenant", "catalog", nodes).expect("build must succeed");
        assert_eq!(requests[0].request_id, "caller-chosen-id");
    }

    #[test]
    fn put_node_requests_default_request_id_matches_the_single_item_put_node_prefix() {
        // `put_nodes` (batch) and `put_node` (single-item) both issue
        // `PutNode` calls, so an absent id must default to the exact same
        // prefix on both paths: `put_node:<uuid>`.
        let nodes = vec![
            NodeInput::new("product:1", json!({})),
            NodeInput::new("product:2", json!({})),
        ];
        let requests =
            build_put_node_requests("tenant", "catalog", nodes).expect("build must succeed");
        for request in &requests {
            let uuid_part = request
                .request_id
                .strip_prefix("put_node:")
                .expect("default request_id must use the put_node: prefix");
            uuid::Uuid::parse_str(uuid_part).expect("suffix after the prefix must be a uuid");
        }
        assert_ne!(
            requests[0].request_id, requests[1].request_id,
            "each item without an explicit request_id must get its own generated id"
        );
    }

    #[test]
    fn add_edge_requests_preserve_caller_order() {
        let edges = vec![
            EdgeInput::new("e3", "a", "b", "knows", json!({})),
            EdgeInput::new("e1", "b", "c", "knows", json!({})),
            EdgeInput::new("e2", "c", "d", "knows", json!({})),
        ];
        let requests =
            build_add_edge_requests("tenant", "catalog", edges).expect("build must succeed");
        let ids: Vec<&str> = requests.iter().map(|r| r.edge_id.as_str()).collect();
        assert_eq!(ids, vec!["e3", "e1", "e2"]);
    }

    #[test]
    fn add_edge_requests_do_not_merge_duplicate_edge_ids() {
        let edges = vec![
            EdgeInput::new("e1", "a", "b", "knows", json!({"v": 1})),
            EdgeInput::new("e1", "a", "b", "knows", json!({"v": 2})),
        ];
        let requests =
            build_add_edge_requests("tenant", "catalog", edges).expect("build must succeed");
        assert_eq!(
            requests.len(),
            2,
            "a HashMap keyed by edge_id would have collapsed this to one request"
        );
        assert_ne!(
            requests[0].json, requests[1].json,
            "each duplicate keeps its own payload"
        );
    }

    #[test]
    fn add_edge_requests_default_request_id_uses_the_add_edge_prefix() {
        // 1.0 defaulted an `AddEdge` call's `request_id` to a bare UUID with
        // no prefix, alone among the writes; 2.0 normalises it to
        // `add_edge:<uuid>`, on the batch path and the single-item one
        // alike.
        let edges = vec![
            EdgeInput::new("e1", "a", "b", "knows", json!({})),
            EdgeInput::new("e2", "b", "c", "knows", json!({})),
        ];
        let requests =
            build_add_edge_requests("tenant", "catalog", edges).expect("build must succeed");
        for request in &requests {
            let uuid_part = request
                .request_id
                .strip_prefix("add_edge:")
                .expect("default request_id must use the add_edge: prefix");
            uuid::Uuid::parse_str(uuid_part).expect("suffix after the prefix must be a uuid");
        }
        assert_ne!(
            requests[0].request_id, requests[1].request_id,
            "each item without an explicit request_id must get its own generated id"
        );

        // The single-item path must agree with the batch one.
        let single = build_add_edge_request(
            "tenant",
            "catalog",
            EdgeInput::new("e3", "c", "d", "knows", json!({})),
        )
        .expect("build must succeed");
        assert!(single.request_id.starts_with("add_edge:"));
    }

    #[test]
    fn group_preserving_order_keeps_each_groups_relative_order() {
        // `put_nodes`/`add_edges` rely on this: different keys may come back
        // in any order (backed by a `HashMap`), but the items sharing one
        // key must stay in the exact order they were given in, since that
        // order becomes the order the batch dispatch applies them in.
        let items = vec![("a", 1), ("b", 1), ("a", 2), ("a", 3), ("b", 2)];
        let groups = group_preserving_order(items, |item| item.0);

        let values_for = |key: &str| -> Vec<i32> {
            groups
                .iter()
                .find(|group| group.first().is_some_and(|item| item.0 == key))
                .map(|group| group.iter().map(|item| item.1).collect())
                .unwrap_or_default()
        };
        assert_eq!(values_for("a"), vec![1, 2, 3]);
        assert_eq!(values_for("b"), vec![1, 2]);
        assert_eq!(
            groups.iter().map(Vec::len).sum::<usize>(),
            5,
            "every item must land in exactly one group"
        );
    }
}
