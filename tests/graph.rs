//! Graph RPCs against the in-process server: node and edge round trips, the
//! `(from, label, to)` uniqueness rule, the endpoint-existence rule,
//! idempotent edge deletes, the node delete and its edge cascade, neighbor pagination in both directions, the two
//! batch helpers, both shapes of neighbor-node read — the paged
//! `neighbor_nodes_*` and the unbounded `get_*_neighbor_nodes` — and
//! `shortest_path`, by steps too, through the same scenarios the server's own
//! `features/graph/shortest_path.feature` plays.

mod support;

use rociadb_sdk::{
    EdgeInput, GraphPath, NeighborNode, NeighborOptions, NodeInput, PathDirection, PathStep,
    RetryPolicy, RociaDbClient, RociaDbError, ShortestPathOptions, WriteOptions,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Duration;
use support::{FakeServer, MockIdp};
use tonic::Code;

const TENANT: &str = "tenant-1";
const GRAPH: &str = "catalog";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct NodeBody {
    name: String,
    rank: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct EdgeBody {
    weight: u32,
}

/// One hub node with `count` outgoing `member` edges to `leaf:NN` nodes.
/// Edge ids are zero-padded so the server's key order — which is the
/// pagination order — matches the order they were created in.
async fn seed_star(client: &rociadb_sdk::RociaDbClient, count: usize) {
    client
        .put_node(
            TENANT,
            GRAPH,
            "hub:1",
            &NodeBody {
                name: "hub".to_string(),
                rank: 0,
            },
            WriteOptions::new(),
        )
        .await
        .expect("the hub node must be written");

    let nodes: Vec<NodeInput> = (0..count)
        .map(|index| {
            NodeInput::new(
                format!("leaf:{index:03}"),
                json!({"name": format!("leaf-{index:03}"), "rank": index}),
            )
        })
        .collect();
    client
        .put_nodes(TENANT, GRAPH, nodes)
        .await
        .expect("the leaf nodes must be written");

    let edges: Vec<EdgeInput> = (0..count)
        .map(|index| {
            EdgeInput::new(
                format!("edge-{index:03}"),
                "hub:1",
                format!("leaf:{index:03}"),
                "member",
                json!({"weight": index}),
            )
        })
        .collect();
    client
        .add_edges(TENANT, GRAPH, edges)
        .await
        .expect("the edges must be written");
}

#[tokio::test]
async fn put_node_then_get_node_round_trips_a_typed_payload() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let node = NodeBody {
        name: "widget".to_string(),
        rank: 7,
    };

    client
        .put_node(TENANT, GRAPH, "product:sku-1", &node, WriteOptions::new())
        .await
        .expect("the node write must succeed");

    let read: NodeBody = client
        .get_node(TENANT, GRAPH, "product:sku-1")
        .await
        .expect("the node must be readable");
    assert_eq!(read, node);

    // The same node decodes into a `Value` just as well.
    let raw: Value = client
        .get_node(TENANT, GRAPH, "product:sku-1")
        .await
        .expect("the node must decode into a Value too");
    assert_eq!(raw, json!({"name": "widget", "rank": 7}));

    let error = client
        .get_node::<Value>(TENANT, GRAPH, "product:absent")
        .await
        .expect_err("an unknown node must fail");
    assert!(error.is_not_found());
    assert_eq!(error.reason(), Some("not_found"));
}

#[tokio::test]
async fn add_edge_then_get_edge_round_trips_all_five_fields_in_the_same_direction() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    for node_id in ["user:1", "user:2"] {
        client
            .put_node(TENANT, GRAPH, node_id, &json!({}), WriteOptions::new())
            .await
            .expect("the endpoint nodes must exist first");
    }

    client
        .add_edge(
            TENANT,
            GRAPH,
            EdgeInput::new(
                "edge-1",
                "user:1",
                "user:2",
                "follows",
                json!({"weight": 3}),
            ),
        )
        .await
        .expect("the edge write must succeed");

    let edge = client
        .get_edge::<EdgeBody>(TENANT, GRAPH, "edge-1")
        .await
        .expect("the edge must be readable");
    // Each field individually: `from` and `to` are same-typed, so a
    // transposition anywhere between the input struct and the response
    // mapping would still compile.
    assert_eq!(edge.edge_id, "edge-1");
    assert_eq!(edge.from, "user:1");
    assert_eq!(edge.to, "user:2");
    assert_eq!(edge.label, "follows");
    assert_eq!(edge.value, EdgeBody { weight: 3 });

    let error = client
        .get_edge::<Value>(TENANT, GRAPH, "edge-absent")
        .await
        .expect_err("an unknown edge must fail");
    assert!(error.is_not_found());
}

#[tokio::test]
async fn a_second_edge_over_a_taken_triplet_is_already_exists() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    for node_id in ["user:1", "user:2"] {
        client
            .put_node(TENANT, GRAPH, node_id, &json!({}), WriteOptions::new())
            .await
            .expect("the endpoint nodes must exist first");
    }
    client
        .add_edge(
            TENANT,
            GRAPH,
            EdgeInput::new("edge-1", "user:1", "user:2", "follows", json!({})),
        )
        .await
        .expect("the first edge must succeed");

    let error = client
        .add_edge(
            TENANT,
            GRAPH,
            EdgeInput::new("edge-2", "user:1", "user:2", "follows", json!({})),
        )
        .await
        .expect_err("a second edge over the same triplet must be refused");
    assert!(error.is_already_exists(), "got: {error}");
    assert_eq!(error.reason(), Some("already_exists"));

    // Reusing the *same* edge id over its own triplet replaces the edge's
    // properties instead of conflicting — which is what makes replaying a
    // successful `add_edge` harmless.
    client
        .add_edge(
            TENANT,
            GRAPH,
            EdgeInput::new(
                "edge-1",
                "user:1",
                "user:2",
                "follows",
                json!({"weight": 9}),
            ),
        )
        .await
        .expect("rewriting an edge over its own triplet must succeed");
    let edge = client
        .get_edge::<EdgeBody>(TENANT, GRAPH, "edge-1")
        .await
        .expect("the rewritten edge must be readable");
    assert_eq!(edge.value, EdgeBody { weight: 9 });
}

#[tokio::test]
async fn an_edge_to_a_missing_endpoint_node_is_not_found() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .put_node(TENANT, GRAPH, "user:1", &json!({}), WriteOptions::new())
        .await
        .expect("one endpoint exists");

    let error = client
        .add_edge(
            TENANT,
            GRAPH,
            EdgeInput::new("edge-1", "user:1", "user:missing", "follows", json!({})),
        )
        .await
        .expect_err("an edge to a node that does not exist must fail");
    assert!(error.is_not_found(), "got: {error}");
    assert_eq!(error.reason(), Some("not_found"));
}

#[tokio::test]
async fn delete_edge_is_idempotent() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    for node_id in ["user:1", "user:2"] {
        client
            .put_node(TENANT, GRAPH, node_id, &json!({}), WriteOptions::new())
            .await
            .expect("the endpoint nodes must exist first");
    }
    client
        .add_edge(
            TENANT,
            GRAPH,
            EdgeInput::new("edge-1", "user:1", "user:2", "follows", json!({})),
        )
        .await
        .expect("the edge write must succeed");

    for attempt in 0..3 {
        client
            .delete_edge(TENANT, GRAPH, "edge-1", WriteOptions::new())
            .await
            .unwrap_or_else(|error| panic!("delete {attempt} must succeed, got: {error}"));
    }
    client
        .delete_edge(TENANT, GRAPH, "edge-never", WriteOptions::new())
        .await
        .expect("deleting an edge that never existed must succeed");

    assert!(
        client
            .get_edge::<Value>(TENANT, GRAPH, "edge-1")
            .await
            .expect_err("the deleted edge must be gone")
            .is_not_found()
    );
}

#[tokio::test]
async fn delete_node_removes_the_node_and_every_edge_touching_it() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    for node_id in ["a", "b", "c"] {
        client
            .put_node(TENANT, GRAPH, node_id, &json!({}), WriteOptions::new())
            .await
            .expect("the nodes must exist first");
    }
    client
        .add_edges(
            TENANT,
            GRAPH,
            [
                EdgeInput::new("e-ab", "a", "b", "knows", json!({})),
                EdgeInput::new("e-ca", "c", "a", "knows", json!({})),
                EdgeInput::new("e-aa", "a", "a", "knows", json!({})),
                EdgeInput::new("e-bc", "b", "c", "knows", json!({})),
            ],
        )
        .await
        .expect("the edge writes must succeed");

    client
        .delete_node(TENANT, GRAPH, "a", WriteOptions::new())
        .await
        .expect("deleting a node with edges must succeed");

    let error = client
        .get_node::<Value>(TENANT, GRAPH, "a")
        .await
        .expect_err("the deleted node must be gone");
    assert!(error.is_not_found(), "got: {error}");
    for edge_id in ["e-ab", "e-ca", "e-aa"] {
        let error = client
            .get_edge::<Value>(TENANT, GRAPH, edge_id)
            .await
            .expect_err("an edge touching the deleted node must be gone");
        assert!(error.is_not_found(), "{edge_id}: got: {error}");
    }
    client
        .get_edge::<Value>(TENANT, GRAPH, "e-bc")
        .await
        .expect("an edge that does not touch the deleted node must stay");

    let into_a = client
        .neighbors_out(TENANT, GRAPH, "c", "knows", None, None)
        .await
        .expect("the neighbor read must succeed");
    assert!(
        into_a.items.is_empty(),
        "no neighbor read may lead to the deleted node: {:?}",
        into_a.items
    );
    let from_a = client
        .neighbors_in(TENANT, GRAPH, "b", "knows", None, None)
        .await
        .expect("the neighbor read must succeed");
    assert!(from_a.items.is_empty(), "got: {:?}", from_a.items);

    let nodes = client
        .list_nodes(TENANT, GRAPH, None, None)
        .await
        .expect("the node listing must succeed");
    assert_eq!(nodes.items, vec!["b".to_string(), "c".to_string()]);
}

#[tokio::test]
async fn delete_node_of_an_absent_node_succeeds() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .delete_node(TENANT, GRAPH, "never", WriteOptions::new())
        .await
        .expect("deleting a node that never existed must succeed");
}

#[tokio::test]
async fn delete_node_sends_the_given_request_id_or_a_delete_node_prefixed_one() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .delete_node(
            TENANT,
            GRAPH,
            "a",
            WriteOptions::new().with_request_id("delete-a-once"),
        )
        .await
        .expect("the delete must succeed");
    client
        .delete_node(TENANT, GRAPH, "b", WriteOptions::new())
        .await
        .expect("the delete must succeed");

    let calls = server.calls_for("DeleteNode");
    assert_eq!(calls.len(), 2, "got: {calls:?}");
    assert_eq!(calls[0].str_field("node_id"), "a");
    assert_eq!(calls[0].request_id.as_deref(), Some("delete-a-once"));
    assert_eq!(calls[1].str_field("node_id"), "b");
    let generated = calls[1].request_id.as_deref().unwrap_or_default();
    let uuid = generated
        .strip_prefix("delete_node:")
        .unwrap_or_else(|| panic!("the default key must be delete_node:<uuid>, got {generated:?}"));
    assert!(
        uuid::Uuid::parse_str(uuid).is_ok(),
        "the default key must end in a UUID, got {generated:?}"
    );
}

#[tokio::test]
async fn delete_node_against_rocia_db_1_0_is_unimplemented() {
    let server = FakeServer::start().await;
    server.act_as_rocia_db_1_0();
    let client = server.client().await;
    let error = client
        .delete_node(TENANT, GRAPH, "a", WriteOptions::new())
        .await
        .expect_err("a 1.0 server has no DeleteNode");
    assert_eq!(error.code(), Some(Code::Unimplemented), "got: {error}");
}

#[tokio::test]
async fn shortest_path_against_rocia_db_1_0_is_unimplemented() {
    let server = FakeServer::start().await;
    server.act_as_rocia_db_1_0();
    let client = server.client().await;
    // A path exists, so only the missing RPC can explain the refusal.
    client
        .put_nodes(
            TENANT,
            GRAPH,
            vec![
                NodeInput::new("a", json!({})),
                NodeInput::new("b", json!({})),
            ],
        )
        .await
        .expect("a 1.0 server writes nodes");
    client
        .add_edge(
            TENANT,
            GRAPH,
            EdgeInput::new("e", "a", "b", "knows", json!({})),
        )
        .await
        .expect("and edges");
    let error = client
        .shortest_path(TENANT, GRAPH, "a", "b", ShortestPathOptions::new())
        .await
        .expect_err("a 1.0 server has no ShortestPath: it came with 1.1.0-rc.1");
    assert_eq!(error.code(), Some(Code::Unimplemented), "got: {error}");
}

#[tokio::test]
async fn neighbors_out_and_in_page_in_both_directions() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_star(&client, 5).await;

    let first = client
        .neighbors_out(TENANT, GRAPH, "hub:1", "member", Some(2), None)
        .await
        .expect("the first page must succeed");
    assert_eq!(first.items.len(), 2);
    assert_eq!(first.items[0].node_id, "leaf:000");
    assert_eq!(first.items[0].edge_id, "edge-000");

    let second = client
        .neighbors_out(
            TENANT,
            GRAPH,
            "hub:1",
            "member",
            Some(2),
            first.next_cursor.as_deref(),
        )
        .await
        .expect("the second page must succeed");
    let third = client
        .neighbors_out(
            TENANT,
            GRAPH,
            "hub:1",
            "member",
            Some(2),
            second.next_cursor.as_deref(),
        )
        .await
        .expect("the third page must succeed");
    assert_eq!(third.items.len(), 1);
    assert!(third.next_cursor.is_none());

    let walked: Vec<String> = first
        .items
        .iter()
        .chain(&second.items)
        .chain(&third.items)
        .map(|neighbor| neighbor.node_id.clone())
        .collect();
    assert_eq!(
        walked,
        vec!["leaf:000", "leaf:001", "leaf:002", "leaf:003", "leaf:004"]
    );

    // The incoming direction walks a different index: each leaf has exactly
    // one incoming `member` edge, from the hub.
    let incoming = client
        .neighbors_in(TENANT, GRAPH, "leaf:003", "member", None, None)
        .await
        .expect("the incoming read must succeed");
    assert_eq!(incoming.items.len(), 1);
    assert_eq!(incoming.items[0].node_id, "hub:1");
    assert_eq!(incoming.items[0].edge_id, "edge-003");
    assert!(incoming.next_cursor.is_none());

    // A label nothing matches is an empty page, not an error.
    let empty = client
        .neighbors_out(TENANT, GRAPH, "hub:1", "no-such-label", None, None)
        .await
        .expect("an unmatched label must still succeed");
    assert!(empty.items.is_empty());
    assert!(empty.next_cursor.is_none());
}

#[tokio::test]
async fn put_nodes_sends_every_item_in_order_and_keeps_duplicate_ids_apart() {
    let server = FakeServer::start().await;
    let client = server.client().await;

    client
        .put_nodes(
            TENANT,
            GRAPH,
            vec![
                NodeInput::new("product:1", json!({"v": 1})).with_request_id("batch-1:a"),
                NodeInput::new("product:2", json!({"v": 2})).with_request_id("batch-1:b"),
                // A duplicate id: both are sent, in order, and the last one
                // is the one that survives.
                NodeInput::new("product:1", json!({"v": 3})).with_request_id("batch-1:c"),
            ],
        )
        .await
        .expect("the batch must succeed");

    assert_eq!(
        server.call_count("PutNode"),
        3,
        "no item may be merged away"
    );
    let for_product_1: Vec<Value> = server
        .calls_for("PutNode")
        .into_iter()
        .filter(|call| call.str_field("node_id") == "product:1")
        .map(|call| call.json_field("json"))
        .collect();
    assert_eq!(
        for_product_1,
        vec![json!({"v": 1}), json!({"v": 3})],
        "items sharing a node id must be dispatched in the caller's order"
    );

    let request_ids: Vec<String> = server
        .calls_for("PutNode")
        .into_iter()
        .filter_map(|call| call.request_id)
        .collect();
    for key in ["batch-1:a", "batch-1:b", "batch-1:c"] {
        assert!(
            request_ids.iter().any(|id| id == key),
            "every caller-supplied idempotency key must reach the wire, {key} did not: \
             {request_ids:?}"
        );
    }

    let stored: Value = client
        .get_node(TENANT, GRAPH, "product:1")
        .await
        .expect("the node must be readable");
    assert_eq!(
        stored,
        json!({"v": 3}),
        "last write wins for a duplicate id"
    );
}

#[tokio::test]
async fn add_edges_sends_every_item_and_keeps_duplicate_ids_in_order() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .put_nodes(
            TENANT,
            GRAPH,
            vec![
                NodeInput::new("a", json!({})),
                NodeInput::new("b", json!({})),
                NodeInput::new("c", json!({})),
            ],
        )
        .await
        .expect("the endpoint nodes must exist first");

    client
        .add_edges(
            TENANT,
            GRAPH,
            vec![
                EdgeInput::new("e1", "a", "b", "knows", json!({"v": 1}))
                    .with_request_id("batch-2:a"),
                EdgeInput::new("e2", "b", "c", "knows", json!({"v": 2}))
                    .with_request_id("batch-2:b"),
                // Same edge id, same triplet: a rewrite, not a conflict.
                EdgeInput::new("e1", "a", "b", "knows", json!({"v": 3}))
                    .with_request_id("batch-2:c"),
            ],
        )
        .await
        .expect("the batch must succeed");

    assert_eq!(server.call_count("AddEdge"), 3);
    let for_e1: Vec<Value> = server
        .calls_for("AddEdge")
        .into_iter()
        .filter(|call| call.str_field("edge_id") == "e1")
        .map(|call| call.json_field("json"))
        .collect();
    assert_eq!(for_e1, vec![json!({"v": 1}), json!({"v": 3})]);

    let edge = client
        .get_edge::<Value>(TENANT, GRAPH, "e1")
        .await
        .expect("the edge must be readable");
    assert_eq!(edge.value, json!({"v": 3}));
}

/// The idempotency marker is written after the store write, never before, so a
/// write the server rejected *from inside its own handler* burns no key.
///
/// The documents suite covers the same rule through a scripted failure, but that
/// path rejects in the harness's shared entry point, before the marker is even
/// computed — so it asserts the outcome without exercising the ordering. An
/// `AddEdge` to a missing endpoint is the case that does: the handler validates,
/// rejects, and returns while the marker code sits below it. If the marker were
/// recorded first, the retry here would be absorbed and the edge would never
/// exist.
#[tokio::test]
async fn an_edge_rejected_inside_the_handler_burns_no_request_id() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .put_nodes(TENANT, GRAPH, vec![NodeInput::new("a", json!({}))])
        .await
        .expect("one endpoint exists");
    let edge =
        || EdgeInput::new("e1", "a", "b", "knows", json!({"v": 1})).with_request_id("edge-once");

    let error = client
        .add_edge(TENANT, GRAPH, edge())
        .await
        .expect_err("an edge to a missing node must be rejected");
    assert!(error.is_not_found(), "got: {error}");

    // Create the missing endpoint and retry under the same key.
    client
        .put_nodes(TENANT, GRAPH, vec![NodeInput::new("b", json!({}))])
        .await
        .expect("the second endpoint must be created");
    client
        .add_edge(TENANT, GRAPH, edge())
        .await
        .expect("the retry must be applied, not absorbed as a duplicate");

    let stored = client
        .get_edge::<Value>(TENANT, GRAPH, "e1")
        .await
        .expect("the edge must exist after the retry");
    assert_eq!(stored.value, json!({"v": 1}));
}

/// Renamed from `add_edges_stops_at_the_first_failure`, which is not what a
/// one-edge batch can show: with a single item there is no "first" to stop at,
/// so the assertion held for a batch that had simply run to completion. This
/// name says what it actually proves; the test below covers the stopping.
#[tokio::test]
async fn add_edges_surfaces_a_missing_endpoint_as_not_found() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .put_nodes(TENANT, GRAPH, vec![NodeInput::new("a", json!({}))])
        .await
        .expect("one endpoint exists");

    let error = client
        .add_edges(
            TENANT,
            GRAPH,
            vec![EdgeInput::new("e1", "a", "missing", "knows", json!({}))],
        )
        .await
        .expect_err("an edge to a missing node must fail the batch");
    assert!(error.is_not_found(), "got: {error}");
}

/// The batch must abandon the rest of its work once one edge fails, rather
/// than pressing on and reporting the failure at the end.
///
/// `add_edges` drives its groups through `try_for_each_concurrent`, so exactly
/// which edges landed before the error surfaced is up to the scheduler — but
/// the concurrency is bounded, so a batch far larger than that bound cannot
/// have been run to completion. Sixty-four edges with the first `AddEdge`
/// rejected is therefore a deterministic assertion, and one a single-edge
/// batch could not make at all. Each edge gets its own label so that every one
/// of them is a distinct `(from, label, to)` triple and none is refused by the
/// uniqueness rule instead.
#[tokio::test]
async fn add_edges_abandons_the_rest_of_the_batch_after_a_failure() {
    const EDGES: usize = 64;
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .put_nodes(TENANT, GRAPH, vec![NodeInput::new("a", json!({}))])
        .await
        .expect("the endpoint exists");

    let edges: Vec<EdgeInput> = (0..EDGES)
        .map(|index| {
            EdgeInput::new(
                format!("e{index}"),
                "a",
                "a",
                format!("knows{index}"),
                json!({}),
            )
        })
        .collect();
    server.fail_next("AddEdge", 1, Code::Internal);

    let error = client
        .add_edges(TENANT, GRAPH, edges)
        .await
        .expect_err("a rejected edge must fail the whole batch");
    assert_eq!(error.code(), Some(Code::Internal), "got: {error}");

    let calls = server.call_count("AddEdge");
    assert!(
        calls < EDGES,
        "the batch must stop launching work once an edge fails, but all {EDGES} were attempted"
    );
}

#[tokio::test]
async fn neighbor_nodes_out_returns_one_page_with_its_payloads_decoded() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_star(&client, 5).await;
    server.clear_calls();

    let page = client
        .neighbor_nodes_out::<NodeBody>(TENANT, GRAPH, "hub:1", "member", Some(2), None)
        .await
        .expect("the paged neighbor-node read must succeed");
    assert_eq!(page.items.len(), 2);
    assert_eq!(page.items[0].node_id, "leaf:000");
    assert_eq!(page.items[0].edge_id, "edge-000");
    assert_eq!(page.items[0].value.name, "leaf-000");
    assert_eq!(page.items[1].value.rank, 1);

    // Bounded by `limit`, not by the node's degree: one neighbors page plus
    // one GetNode per neighbor *on that page*.
    assert_eq!(server.call_count("NeighborsOut"), 1);
    assert_eq!(server.call_count("GetNode"), 2);

    let second = client
        .neighbor_nodes_out::<NodeBody>(
            TENANT,
            GRAPH,
            "hub:1",
            "member",
            Some(2),
            page.next_cursor.as_deref(),
        )
        .await
        .expect("the second page must succeed");
    let third = client
        .neighbor_nodes_out::<NodeBody>(
            TENANT,
            GRAPH,
            "hub:1",
            "member",
            Some(2),
            second.next_cursor.as_deref(),
        )
        .await
        .expect("the third page must succeed");
    assert!(third.next_cursor.is_none());

    let names: Vec<String> = page
        .items
        .iter()
        .chain(&second.items)
        .chain(&third.items)
        .map(|neighbor| neighbor.value.name.clone())
        .collect();
    assert_eq!(
        names,
        vec!["leaf-000", "leaf-001", "leaf-002", "leaf-003", "leaf-004"],
        "the fan-out must preserve the order the neighbors came back in"
    );
}

#[tokio::test]
async fn neighbor_nodes_in_returns_one_page_from_the_incoming_index() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_star(&client, 3).await;

    let page = client
        .neighbor_nodes_in::<NodeBody>(TENANT, GRAPH, "leaf:001", "member", Some(10), None)
        .await
        .expect("the incoming paged read must succeed");
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].node_id, "hub:1");
    assert_eq!(page.items[0].edge_id, "edge-001");
    assert_eq!(page.items[0].value.name, "hub");
    assert!(page.next_cursor.is_none());
}

#[tokio::test]
async fn neighbor_nodes_out_fails_the_whole_page_when_one_node_read_fails() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_star(&client, 3).await;
    // One of the three `GetNode` calls answers NOT_FOUND — what a neighbor
    // whose node a `delete_node` removed between the two calls would look
    // like; the race is scripted rather than provoked. The page is
    // decoded as a unit, so the read fails instead of silently returning a
    // short page with the survivors.
    server.fail_next("GetNode", 1, tonic::Code::NotFound);

    let error = client
        .neighbor_nodes_out::<NodeBody>(TENANT, GRAPH, "hub:1", "member", Some(3), None)
        .await
        .expect_err("a neighbor node that cannot be read must fail the page");
    assert!(error.is_not_found(), "got: {error}");
    assert!(
        error.to_string().contains("failed to get neighbor node"),
        "the fan-out must name its own operation, got: {error}"
    );
}

#[tokio::test]
async fn get_outgoing_neighbor_nodes_walks_every_page() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    // More than the 50-neighbor page size the all-pages read uses, so this
    // genuinely spans several pages.
    seed_star(&client, 55).await;
    server.clear_calls();

    let neighbors: Vec<NeighborNode<NodeBody>> = client
        .get_outgoing_neighbor_nodes(TENANT, GRAPH, "hub:1", "member")
        .await
        .expect("the all-pages read must succeed");

    assert_eq!(neighbors.len(), 55);
    assert_eq!(neighbors[0].node_id, "leaf:000");
    assert_eq!(neighbors[54].node_id, "leaf:054");
    assert_eq!(neighbors[54].value.rank, 54);
    assert_eq!(
        server.call_count("NeighborsOut"),
        2,
        "55 neighbors at 50 per page is exactly two neighbor pages"
    );
    assert_eq!(server.call_count("GetNode"), 55);

    let incoming: Vec<NeighborNode<NodeBody>> = client
        .get_incoming_neighbor_nodes(TENANT, GRAPH, "leaf:010", "member")
        .await
        .expect("the incoming all-pages read must succeed");
    assert_eq!(incoming.len(), 1);
    assert_eq!(incoming[0].value.name, "hub");
}

#[tokio::test]
async fn list_graphs_and_list_nodes_page_over_what_was_written() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_star(&client, 3).await;
    client
        .put_node(TENANT, "other", "n:1", &json!({}), WriteOptions::new())
        .await
        .expect("a node in a second graph must be written");

    let graphs = client
        .list_graphs(TENANT, None, None)
        .await
        .expect("listing graphs must succeed");
    assert_eq!(
        graphs.items,
        vec!["catalog".to_string(), "other".to_string()]
    );

    let nodes = client
        .list_nodes(TENANT, GRAPH, Some(2), None)
        .await
        .expect("listing nodes must succeed");
    assert_eq!(nodes.items.len(), 2);
    assert!(nodes.next_cursor.is_some());

    // An unknown graph is an empty page, never NOT_FOUND.
    let unknown = client
        .list_nodes(TENANT, "no-such-graph", None, None)
        .await
        .expect("an unknown graph must still succeed");
    assert!(unknown.items.is_empty());
    assert!(unknown.next_cursor.is_none());
}

#[tokio::test]
async fn list_tenants_reports_the_tenants_writes_registered() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .put_node(TENANT, GRAPH, "n:1", &json!({}), WriteOptions::new())
        .await
        .expect("the write must register the tenant");
    client
        .put_node("tenant-2", GRAPH, "n:1", &json!({}), WriteOptions::new())
        .await
        .expect("the write must register the second tenant");

    let tenants = client
        .list_tenants(None, None)
        .await
        .expect("listing tenants must succeed");
    assert_eq!(
        tenants.items,
        vec!["tenant-1".to_string(), "tenant-2".to_string()]
    );
}

#[tokio::test]
async fn list_tenants_lists_the_tenant_of_an_empty_delete_except_a_file_delete() {
    // As on rocia-db 1.1.0: `delete_document`, `delete_node` and
    // `delete_edge` register their tenant even when they find nothing, and
    // `delete_file` of a file that is not there registers nothing.
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .delete_document("tenant-doc", "c", "absent", WriteOptions::new())
        .await
        .expect("deleting an absent document must succeed");
    client
        .delete_node("tenant-node", GRAPH, "absent", WriteOptions::new())
        .await
        .expect("deleting an absent node must succeed");
    client
        .delete_edge("tenant-edge", GRAPH, "absent", WriteOptions::new())
        .await
        .expect("deleting an absent edge must succeed");
    client
        .delete_file("tenant-file", "b", "absent", WriteOptions::new())
        .await
        .expect("deleting an absent file must succeed");

    let tenants = client
        .list_tenants(None, None)
        .await
        .expect("listing tenants must succeed");
    assert_eq!(
        tenants.items,
        vec![
            "tenant-doc".to_string(),
            "tenant-edge".to_string(),
            "tenant-node".to_string(),
        ]
    );
}

// ---------------------------------------------------------------------------
// shortest_path
// ---------------------------------------------------------------------------

/// Write `nodes`, then `edges` as `(edge_id, from, to, label)`, into
/// [`GRAPH`] for [`TENANT`].
async fn seed_graph(client: &RociaDbClient, nodes: &[&str], edges: &[(&str, &str, &str, &str)]) {
    client
        .put_nodes(
            TENANT,
            GRAPH,
            nodes.iter().map(|node| NodeInput::new(*node, json!({}))),
        )
        .await
        .expect("the nodes must be written");
    client
        .add_edges(
            TENANT,
            GRAPH,
            edges.iter().map(|(edge_id, from, to, label)| {
                EdgeInput::new(*edge_id, *from, *to, *label, json!({}))
            }),
        )
        .await
        .expect("the edges must be written");
}

/// The path `shortest_path` found, failing the test if it found none.
async fn path(
    client: &RociaDbClient,
    from: &str,
    to: &str,
    options: ShortestPathOptions,
) -> GraphPath {
    client
        .shortest_path(TENANT, GRAPH, from, to, options)
        .await
        .expect("the search must succeed")
        .expect("a path must be found")
}

#[tokio::test]
async fn shortest_path_returns_the_path_with_the_fewest_hops() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(
        &client,
        &["a", "b", "c", "d", "e"],
        &[
            ("e1", "a", "c", "knows"),
            ("e2", "c", "e", "knows"),
            ("e3", "e", "d", "knows"),
            ("e4", "a", "b", "knows"),
            ("e5", "b", "d", "knows"),
        ],
    )
    .await;
    server.clear_calls();

    let found = path(&client, "a", "d", ShortestPathOptions::new()).await;
    assert_eq!(found.node_ids, vec!["a", "b", "d"]);
    assert_eq!(found.edge_ids, vec!["e4", "e5"]);

    // Defaults leave every choice to the server, except the direction,
    // which is always explicit.
    let call = server.only_call("ShortestPath");
    assert_eq!(call.str_field("tenant_id"), TENANT);
    assert_eq!(call.str_field("graph"), GRAPH);
    assert_eq!(call.str_field("from"), "a");
    assert_eq!(call.str_field("to"), "d");
    assert_eq!(call.field("via"), &json!([]));
    assert_eq!(call.str_field("label"), "");
    assert_eq!(
        call.field("max_hops"),
        &Value::Null,
        "an unset max_hops must stay absent on the wire, not become 5"
    );
    assert_eq!(call.field("direction"), &json!(1), "PATH_DIRECTION_OUT");
}

#[tokio::test]
async fn shortest_path_breaks_ties_on_the_smallest_sequence_of_nodes() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    // Three paths of two hops. By edge id, a-m-z (e1, e2) would come first;
    // by sequence of nodes, a-c-z does (c < m < q).
    seed_graph(
        &client,
        &["a", "m", "c", "q", "z"],
        &[
            ("e1", "a", "m", "knows"),
            ("e2", "m", "z", "knows"),
            ("e3", "a", "c", "knows"),
            ("e4", "c", "z", "knows"),
            ("e5", "a", "q", "knows"),
            ("e6", "q", "z", "knows"),
        ],
    )
    .await;

    let found = path(&client, "a", "z", ShortestPathOptions::new()).await;
    assert_eq!(found.node_ids, vec!["a", "c", "z"]);
    assert_eq!(found.edge_ids, vec!["e3", "e4"]);
}

#[tokio::test]
async fn shortest_path_between_parallel_edges_takes_the_smaller_label_then_the_forward_one() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    // Two edges a -> b, the smaller label on the larger edge id so that the
    // label rule and the id order give different answers, and one b -> a
    // carrying that same smaller label.
    seed_graph(
        &client,
        &["a", "b"],
        &[
            ("e1", "a", "b", "likes"),
            ("e2", "a", "b", "knows"),
            ("e3", "b", "a", "knows"),
        ],
    )
    .await;

    // Same nodes: the smaller label wins, so e2 rather than e1.
    let out = path(&client, "a", "b", ShortestPathOptions::new()).await;
    assert_eq!(out.edge_ids, vec!["e2"]);

    // Same nodes and label under ANY: the edge walked the way it points
    // (e2, a -> b) before the one walked backwards (e3, b -> a), and both
    // before e1, whose label is larger.
    let any = path(
        &client,
        "a",
        "b",
        ShortestPathOptions::new().with_direction(PathDirection::Any),
    )
    .await;
    assert_eq!(any.edge_ids, vec!["e2"]);

    // From b to a, e3 is the one walked the way it points, ahead of e2
    // walked backwards under the same label.
    let back = path(
        &client,
        "b",
        "a",
        ShortestPathOptions::new().with_direction(PathDirection::Any),
    )
    .await;
    assert_eq!(back.edge_ids, vec!["e3"]);
}

#[tokio::test]
async fn shortest_path_with_a_label_only_follows_edges_of_that_label() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(
        &client,
        &["a", "b", "c"],
        &[
            ("e1", "a", "c", "knows"),
            ("e2", "a", "b", "owns"),
            ("e3", "b", "c", "owns"),
        ],
    )
    .await;
    server.clear_calls();

    let found = path(
        &client,
        "a",
        "c",
        ShortestPathOptions::new().with_label("owns"),
    )
    .await;
    assert_eq!(found.node_ids, vec!["a", "b", "c"]);
    assert_eq!(found.edge_ids, vec!["e2", "e3"]);
    assert_eq!(server.only_call("ShortestPath").str_field("label"), "owns");
}

#[tokio::test]
async fn shortest_path_goes_through_its_waypoints_in_order() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(
        &client,
        &["a", "b", "c", "d"],
        &[
            ("e1", "a", "b", "knows"),
            ("e2", "b", "c", "knows"),
            ("e3", "c", "d", "knows"),
            ("e4", "a", "d", "knows"),
        ],
    )
    .await;
    server.clear_calls();

    // Without waypoints a-d is direct; with them, each leg is the shortest
    // of its own: a-b, b-c, then c-d.
    let found = path(
        &client,
        "a",
        "d",
        ShortestPathOptions::new().with_via(["b", "c"]),
    )
    .await;
    assert_eq!(found.node_ids, vec!["a", "b", "c", "d"]);
    assert_eq!(found.edge_ids, vec!["e1", "e2", "e3"]);
    assert_eq!(
        server.only_call("ShortestPath").field("via"),
        &json!(["b", "c"]),
        "the waypoints must reach the server in the caller's order"
    );
}

#[tokio::test]
async fn shortest_path_repeats_a_node_a_later_leg_goes_back_through() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(
        &client,
        &["a", "b", "c"],
        &[("e1", "a", "b", "knows"), ("e2", "b", "c", "knows")],
    )
    .await;

    // The path is a walk: a-b-c to reach the waypoint, then back to b.
    let found = path(
        &client,
        "a",
        "b",
        ShortestPathOptions::new()
            .with_via(["c"])
            .with_direction(PathDirection::Any),
    )
    .await;
    assert_eq!(found.node_ids, vec!["a", "b", "c", "b"]);
    assert_eq!(found.edge_ids, vec!["e1", "e2", "e2"]);
}

#[tokio::test]
async fn shortest_path_in_follows_edges_backwards() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(
        &client,
        &["a", "b", "c"],
        &[("e1", "a", "b", "knows"), ("e2", "b", "c", "knows")],
    )
    .await;
    server.clear_calls();

    // a -> b -> c, walked from c to a: the first hop, c to b, takes b -> c.
    let found = path(
        &client,
        "c",
        "a",
        ShortestPathOptions::new().with_direction(PathDirection::In),
    )
    .await;
    assert_eq!(found.node_ids, vec!["c", "b", "a"]);
    assert_eq!(found.edge_ids, vec!["e2", "e1"]);
    assert_eq!(
        server.only_call("ShortestPath").field("direction"),
        &json!(2),
        "PATH_DIRECTION_IN"
    );

    // The same request the way the edges point finds nothing.
    let out = client
        .shortest_path(TENANT, GRAPH, "c", "a", ShortestPathOptions::new())
        .await
        .expect("the search must succeed");
    assert_eq!(out, None);
}

#[tokio::test]
async fn shortest_path_any_finds_what_out_cannot() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(
        &client,
        &["a", "b", "c"],
        &[("e1", "a", "b", "knows"), ("e2", "c", "b", "knows")],
    )
    .await;
    server.clear_calls();

    let out = client
        .shortest_path(TENANT, GRAPH, "a", "c", ShortestPathOptions::new())
        .await
        .expect("the search must succeed");
    assert_eq!(out, None, "OUT, the default, cannot walk c -> b backwards");

    let found = path(
        &client,
        "a",
        "c",
        ShortestPathOptions::new().with_direction(PathDirection::Any),
    )
    .await;
    assert_eq!(found.node_ids, vec!["a", "b", "c"]);
    assert_eq!(found.edge_ids, vec!["e1", "e2"]);
    let calls = server.calls_for("ShortestPath");
    assert_eq!(calls[1].field("direction"), &json!(3), "PATH_DIRECTION_ANY");
}

#[tokio::test]
async fn shortest_path_from_a_node_to_itself_is_zero_hops() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(&client, &["a"], &[]).await;

    let found = path(&client, "a", "a", ShortestPathOptions::new()).await;
    assert_eq!(found.node_ids, vec!["a"]);
    assert!(found.edge_ids.is_empty());
}

#[tokio::test]
async fn shortest_path_between_unconnected_nodes_is_none_not_an_error() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(&client, &["a", "b"], &[]).await;

    let found = client
        .shortest_path(TENANT, GRAPH, "a", "b", ShortestPathOptions::new())
        .await
        .expect("no path is an answer, not an error");
    assert_eq!(found, None);
}

#[tokio::test]
async fn shortest_path_longer_than_max_hops_is_none() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(
        &client,
        &["a", "b", "c", "d"],
        &[
            ("e1", "a", "b", "knows"),
            ("e2", "b", "c", "knows"),
            ("e3", "c", "d", "knows"),
        ],
    )
    .await;
    server.clear_calls();

    let too_short = client
        .shortest_path(
            TENANT,
            GRAPH,
            "a",
            "d",
            ShortestPathOptions::new().with_max_hops(2),
        )
        .await
        .expect("the search must succeed");
    assert_eq!(too_short, None);

    // The limit is inclusive.
    let found = path(
        &client,
        "a",
        "d",
        ShortestPathOptions::new().with_max_hops(3),
    )
    .await;
    assert_eq!(found.node_ids, vec!["a", "b", "c", "d"]);
    let calls = server.calls_for("ShortestPath");
    assert_eq!(calls[0].field("max_hops"), &json!(2));
    assert_eq!(calls[1].field("max_hops"), &json!(3));
}

#[tokio::test]
async fn shortest_path_hop_limit_covers_every_leg_together() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(
        &client,
        &["a", "b", "c"],
        &[("e1", "a", "b", "knows"), ("e2", "b", "c", "knows")],
    )
    .await;

    // Two legs of one hop each: 2 hops in all, so a limit of 1 finds
    // nothing even though each leg fits in it alone.
    let found = client
        .shortest_path(
            TENANT,
            GRAPH,
            "a",
            "c",
            ShortestPathOptions::new().with_via(["b"]).with_max_hops(1),
        )
        .await
        .expect("the search must succeed");
    assert_eq!(found, None);
}

#[tokio::test]
async fn shortest_path_to_a_missing_node_is_not_found_naming_the_field() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(&client, &["a", "b"], &[("e1", "a", "b", "knows")]).await;

    let error = client
        .shortest_path(TENANT, GRAPH, "ghost", "b", ShortestPathOptions::new())
        .await
        .expect_err("a missing start node must fail");
    assert!(error.is_not_found());
    assert_eq!(error.reason(), Some("not_found"));

    let error = client
        .shortest_path(
            TENANT,
            GRAPH,
            "a",
            "b",
            ShortestPathOptions::new().with_via(["ghost"]),
        )
        .await
        .expect_err("a missing waypoint must fail");
    assert!(error.is_not_found());
    assert!(
        error.to_string().contains("via[0]"),
        "the message names the field, got: {error}"
    );
}

#[tokio::test]
async fn shortest_path_does_not_cross_the_tenant_boundary() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(&client, &["a", "b"], &[("e1", "a", "b", "knows")]).await;

    // tenant-2 sees not even the nodes: the answer is a missing node.
    let error = client
        .shortest_path("tenant-2", GRAPH, "a", "b", ShortestPathOptions::new())
        .await
        .expect_err("another tenant's nodes must not be found");
    assert!(error.is_not_found());

    let found = path(&client, "a", "b", ShortestPathOptions::new()).await;
    assert_eq!(found.node_ids, vec!["a", "b"]);
}

#[tokio::test]
async fn shortest_path_max_hops_above_the_server_ceiling_is_invalid_argument() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(&client, &["a", "b"], &[]).await;

    // The ceiling is the server's (`limits.max_path_hops`, 10 by default)
    // and configurable, so the SDK sends the value and lets it decide.
    let error = client
        .shortest_path(
            TENANT,
            GRAPH,
            "a",
            "b",
            ShortestPathOptions::new().with_max_hops(11),
        )
        .await
        .expect_err("a max_hops above the ceiling must fail");
    assert!(error.is_invalid_argument());
    assert_eq!(server.call_count("ShortestPath"), 1);
}

#[tokio::test]
async fn shortest_path_zero_max_hops_is_rejected_before_any_call() {
    let server = FakeServer::start().await;
    let client = server.client().await;

    let error = client
        .shortest_path(
            TENANT,
            GRAPH,
            "a",
            "b",
            ShortestPathOptions::new().with_max_hops(0),
        )
        .await
        .expect_err("max_hops 0 must be rejected");
    assert!(matches!(error, RociaDbError::Validation(_)));
    assert_eq!(
        server.call_count("ShortestPath"),
        0,
        "nothing may reach the server"
    );
}

#[tokio::test]
async fn shortest_path_refreshes_the_token_and_replays_once_on_unauthenticated() {
    let idp = MockIdp::start().await;
    let server = FakeServer::start().await;
    let client = server.authenticated_client(&idp).await;
    seed_graph(&client, &["a", "b"], &[("e1", "a", "b", "knows")]).await;
    server.clear_calls();
    server.fail_next("ShortestPath", 1, Code::Unauthenticated);

    let found = path(&client, "a", "b", ShortestPathOptions::new()).await;
    assert_eq!(found.edge_ids, vec!["e1"]);

    assert_eq!(idp.requests(), 2, "exactly one refresh");
    let calls = server.calls_for("ShortestPath");
    assert_eq!(calls.len(), 2, "the call is issued twice, no more");
    assert_eq!(calls[0].authorization.as_deref(), Some("Bearer token-1"));
    assert_eq!(calls[1].authorization.as_deref(), Some("Bearer token-2"));
}

#[tokio::test]
async fn shortest_path_aborted_is_replayed_by_retry() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(&client, &["a", "b"], &[("e1", "a", "b", "knows")]).await;
    server.clear_calls();
    server.fail_next("ShortestPath", 1, Code::Aborted);

    let policy = RetryPolicy::new()
        .with_base_delay(Duration::from_millis(1))
        .with_max_delay(Duration::from_millis(5));
    let found = client
        .retry(&policy, || {
            client.shortest_path(TENANT, GRAPH, "a", "b", ShortestPathOptions::new())
        })
        .await
        .expect("the replay must succeed")
        .expect("a path must be found");
    assert_eq!(found.node_ids, vec!["a", "b"]);
    assert_eq!(server.call_count("ShortestPath"), 2);
}

// ---------------------------------------------------------------------------
// shortest_path by steps
// ---------------------------------------------------------------------------

/// A permission graph: `task` reaches `user` through its team
/// (`team`, then `member`) and through its project (`project`, then
/// `owner`), and `task -> proj1` sorts before `task -> team1`, so a search
/// over every label takes the project.
async fn seed_permission_graph(client: &RociaDbClient) {
    seed_graph(
        client,
        &["task", "team1", "proj1", "user"],
        &[
            ("e1", "task", "team1", "team"),
            ("e2", "team1", "user", "member"),
            ("e3", "task", "proj1", "project"),
            ("e4", "proj1", "user", "owner"),
        ],
    )
    .await;
}

/// What `shortest_path` answers from `from` to `to` by `steps`.
async fn path_by_steps<S: Into<PathStep>>(
    client: &RociaDbClient,
    from: &str,
    to: &str,
    steps: impl IntoIterator<Item = S>,
) -> rociadb_sdk::Result<Option<GraphPath>> {
    client
        .shortest_path(
            TENANT,
            GRAPH,
            from,
            to,
            ShortestPathOptions::new().with_steps(steps),
        )
        .await
}

#[tokio::test]
async fn shortest_path_by_steps_follows_one_label_per_hop() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_permission_graph(&client).await;
    server.clear_calls();

    // What a single label cannot do: every label finds the project, and
    // `team` on every hop finds nothing.
    let found = path(&client, "task", "user", ShortestPathOptions::new()).await;
    assert_eq!(found.node_ids, vec!["task", "proj1", "user"]);
    let none = client
        .shortest_path(
            TENANT,
            GRAPH,
            "task",
            "user",
            ShortestPathOptions::new().with_label("team"),
        )
        .await
        .expect("the search must succeed");
    assert_eq!(none, None);

    let found = path_by_steps(&client, "task", "user", ["team", "member"])
        .await
        .expect("the search must succeed")
        .expect("the team path matches the steps");
    assert_eq!(found.node_ids, vec!["task", "team1", "user"]);
    assert_eq!(found.edge_ids, vec!["e1", "e2"]);

    let none = path_by_steps(&client, "task", "user", ["team", "owner"])
        .await
        .expect("no path of that shape is an answer, not an error");
    assert_eq!(none, None);

    // The steps went out in order, each with its label and an explicit
    // direction: the search's, OUT.
    let calls = server.calls_for("ShortestPath");
    assert_eq!(
        calls[2].field("steps"),
        &json!([
            {"label": "team", "direction": 1},
            {"label": "member", "direction": 1},
        ])
    );
    assert_eq!(calls[2].str_field("label"), "");
    assert_eq!(calls[2].field("max_hops"), &Value::Null);
    assert_eq!(calls[0].field("steps"), &json!([]));
}

#[tokio::test]
async fn shortest_path_each_step_follows_edges_in_its_own_direction() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    // `has` points from the user to the team: the second hop walks it
    // backwards.
    seed_graph(
        &client,
        &["task", "team1", "user"],
        &[
            ("e1", "task", "team1", "team"),
            ("e2", "user", "team1", "has"),
        ],
    )
    .await;

    let none = path_by_steps(&client, "task", "user", ["team", "has"])
        .await
        .expect("the search must succeed");
    assert_eq!(none, None, "`has` does not point from the team to the user");

    let found = path_by_steps(
        &client,
        "task",
        "user",
        [
            PathStep::from("team"),
            PathStep::from("has").with_direction(PathDirection::In),
        ],
    )
    .await
    .expect("the search must succeed")
    .expect("the second hop walks `has` backwards");
    assert_eq!(found.node_ids, vec!["task", "team1", "user"]);
    assert_eq!(found.edge_ids, vec!["e1", "e2"]);

    // A step without a label accepts any edge, and one without a direction
    // takes the search's: here IN, so `team` must be walked backwards too,
    // from `team1` to `task`.
    let found = path(
        &client,
        "team1",
        "task",
        ShortestPathOptions::new()
            .with_direction(PathDirection::In)
            .with_steps([PathStep::new()]),
    )
    .await;
    assert_eq!(found.edge_ids, vec!["e1"]);
    let found = path(
        &client,
        "task",
        "user",
        ShortestPathOptions::new().with_steps([
            PathStep::new(),
            PathStep::new().with_direction(PathDirection::Any),
        ]),
    )
    .await;
    assert_eq!(found.edge_ids, vec!["e1", "e2"]);
}

#[tokio::test]
async fn shortest_path_by_steps_breaks_ties_as_without_steps() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    // Two teams lead to the user; by edge id, team `b` would come first.
    // Between `x` and `y`, four edges: `ally`, `has` and `zeal` from x to y,
    // and `has` from y to x.
    seed_graph(
        &client,
        &["task", "a", "b", "user", "x", "y"],
        &[
            ("e1", "task", "b", "team"),
            ("e2", "b", "user", "member"),
            ("e3", "task", "a", "team"),
            ("e4", "a", "user", "member"),
            ("e5", "y", "x", "has"),
            ("e6", "x", "y", "ally"),
            ("e7", "x", "y", "zeal"),
            ("e8", "x", "y", "has"),
        ],
    )
    .await;

    // The smallest sequence of node ids wins.
    let found = path_by_steps(&client, "task", "user", ["team", "member"])
        .await
        .expect("the search must succeed")
        .expect("both teams match");
    assert_eq!(found.node_ids, vec!["task", "a", "user"]);
    assert_eq!(found.edge_ids, vec!["e3", "e4"]);

    // Between edges joining the same nodes, a step that accepts any label
    // takes the smallest label; under ANY, at an equal label, the edge walked
    // the way it points before the one walked backwards.
    let any = PathStep::new().with_direction(PathDirection::Any);
    let hop = |step: PathStep| {
        let client = client.clone();
        async move {
            path_by_steps(&client, "x", "y", [step])
                .await
                .expect("the search must succeed")
                .expect("edges join x and y")
                .edge_ids
        }
    };
    assert_eq!(hop(any.clone()).await, vec!["e6"], "`ally` sorts first");
    assert_eq!(
        hop(any.clone().with_label("has")).await,
        vec!["e8"],
        "x -> y forwards before y -> x backwards"
    );
    assert_eq!(
        hop(PathStep::from("has").with_direction(PathDirection::In)).await,
        vec!["e5"]
    );
}

#[tokio::test]
async fn shortest_path_steps_fix_the_length_beyond_the_default_hop_limit() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    // Six hops n0 -> n6, plus the shortcut n0 -> n6.
    seed_graph(
        &client,
        &["n0", "n1", "n2", "n3", "n4", "n5", "n6"],
        &[
            ("e1", "n0", "n1", "next"),
            ("e2", "n1", "n2", "next"),
            ("e3", "n2", "n3", "next"),
            ("e4", "n3", "n4", "next"),
            ("e5", "n4", "n5", "next"),
            ("e6", "n5", "n6", "next"),
            ("e7", "n0", "n6", "next"),
        ],
    )
    .await;

    // Six steps without `max_hops`: the limit is the number of steps, not 5,
    // and the shortcut does not have the shape.
    let found = path_by_steps(&client, "n0", "n6", ["next"; 6])
        .await
        .expect("the search must succeed")
        .expect("six steps find the six hops");
    assert_eq!(found.edge_ids, vec!["e1", "e2", "e3", "e4", "e5", "e6"]);
    let found = path_by_steps(&client, "n0", "n6", ["next"])
        .await
        .expect("the search must succeed")
        .expect("one step finds the shortcut");
    assert_eq!(found.edge_ids, vec!["e7"]);
    let none = path_by_steps(&client, "n0", "n6", ["next"; 2])
        .await
        .expect("the search must succeed");
    assert_eq!(none, None, "no walk of exactly two hops");
}

#[tokio::test]
async fn shortest_path_by_steps_from_a_node_to_itself_is_a_closed_walk() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(
        &client,
        &["a", "b"],
        &[("e1", "a", "b", "knows"), ("e2", "b", "a", "knows")],
    )
    .await;

    // Without steps, a -> a is the path of zero hops; with two, the walk
    // a -> b -> a, never the zero-hop path.
    let found = path_by_steps(&client, "a", "a", ["knows", "knows"])
        .await
        .expect("the search must succeed")
        .expect("a -> b -> a matches");
    assert_eq!(found.node_ids, vec!["a", "b", "a"]);
    assert_eq!(found.edge_ids, vec!["e1", "e2"]);
    // The same edge out and back, when the second step walks it backwards.
    let found = path_by_steps(
        &client,
        "a",
        "a",
        [
            PathStep::from("knows"),
            PathStep::from("knows").with_direction(PathDirection::In),
        ],
    )
    .await
    .expect("the search must succeed")
    .expect("a -> b, then e1 backwards");
    assert_eq!(found.edge_ids, vec!["e1", "e1"]);
}

#[tokio::test]
async fn shortest_path_steps_with_a_label_or_waypoints_are_rejected_before_any_call() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let steps = ShortestPathOptions::new().with_steps(["team", "member"]);

    for options in [
        steps.clone().with_label("team"),
        steps.clone().with_via(["team1"]),
        steps.clone().with_max_hops(1),
    ] {
        let error = client
            .shortest_path(TENANT, GRAPH, "task", "user", options.clone())
            .await
            .expect_err("the server would refuse these whatever its configuration");
        assert!(
            matches!(error, RociaDbError::Validation(_)),
            "{options:?}: {error:?}"
        );
    }
    assert_eq!(
        server.call_count("ShortestPath"),
        0,
        "nothing may reach the server"
    );
}

#[tokio::test]
async fn shortest_path_more_steps_than_the_server_ceiling_is_invalid_argument() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_graph(&client, &["a", "b"], &[]).await;

    // The ceiling is the server's and configurable, so the SDK sends them.
    let error = path_by_steps(&client, "a", "b", ["next"; 11])
        .await
        .expect_err("eleven steps are over the default ceiling of ten");
    assert!(error.is_invalid_argument());
    assert!(
        error
            .to_string()
            .contains("steps must hold at most 10 steps")
    );
    assert_eq!(server.call_count("ShortestPath"), 1);
}

#[tokio::test]
async fn shortest_path_by_steps_on_a_server_that_ignores_them_is_caught_when_the_length_differs() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_permission_graph(&client).await;
    // A direct edge, so the plain shortest path is one hop.
    client
        .add_edge(
            TENANT,
            GRAPH,
            EdgeInput::new("e5", "task", "user", "assignee", json!({})),
        )
        .await
        .expect("the edge must be written");
    server.ignore_path_steps();

    // The server answers the one-hop `assignee` path: the length gives it
    // away, and the caller gets an error, not that path.
    let error = path_by_steps(&client, "task", "user", ["team", "member"])
        .await
        .expect_err("a one-hop path for two steps must not pass");
    assert!(
        matches!(
            error,
            RociaDbError::PathLengthMismatch {
                expected: 2,
                actual: 1
            }
        ),
        "{error:?}"
    );
    assert!(error.code().is_none());
    // The steps did reach the server; it dropped them.
    assert_eq!(
        server
            .only_call("ShortestPath")
            .field("steps")
            .as_array()
            .map(Vec::len),
        Some(2)
    );
}

#[tokio::test]
async fn shortest_path_by_steps_on_a_server_that_ignores_them_passes_at_the_same_length() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_permission_graph(&client).await;
    server.ignore_path_steps();

    // The limit of the backstop, pinned so the docs stay honest: the plain
    // shortest path is two hops over `project` and `owner`, the length of the
    // steps, so nothing tells it from an answer. Only the server's version
    // does.
    let found = path_by_steps(&client, "task", "user", ["team", "member"])
        .await
        .expect("a path of the right length cannot be told apart")
        .expect("the server answered a path");
    assert_eq!(found.edge_ids, vec!["e3", "e4"]);
}

#[tokio::test]
async fn put_nodes_carries_each_item_condition() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .put_node(TENANT, GRAPH, "a", &json!({"v": 1}), WriteOptions::new())
        .await
        .expect("the node write must succeed");
    let version = client
        .get_node_versioned::<Value>(TENANT, GRAPH, "a")
        .await
        .expect("the versioned read must succeed")
        .version
        .expect("a 1.1 server reports the version");

    client
        .put_nodes(
            TENANT,
            GRAPH,
            [
                NodeInput::new("a", json!({"v": 2})).with_if_version(version.clone()),
                NodeInput::new("b", json!({"v": 1})).with_if_absent(),
            ],
        )
        .await
        .expect("both conditions hold");

    let error = client
        .put_nodes(
            TENANT,
            GRAPH,
            [NodeInput::new("a", json!({"v": 3})).with_if_version(version)],
        )
        .await
        .expect_err("the version is stale now");
    assert!(error.is_version_mismatch(), "got: {error}");
    let error = client
        .put_nodes(
            TENANT,
            GRAPH,
            [NodeInput::new("b", json!({"v": 2})).with_if_absent()],
        )
        .await
        .expect_err("b exists now");
    assert!(error.is_already_exists(), "got: {error}");

    let a: Value = client
        .get_node(TENANT, GRAPH, "a")
        .await
        .expect("the read must succeed");
    let b: Value = client
        .get_node(TENANT, GRAPH, "b")
        .await
        .expect("the read must succeed");
    assert_eq!((a, b), (json!({"v": 2}), json!({"v": 1})));
}

#[tokio::test]
async fn an_empty_if_version_in_put_nodes_sends_nothing() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let error = client
        .put_nodes(
            TENANT,
            GRAPH,
            [
                NodeInput::new("a", json!({})),
                NodeInput::new("b", json!({})).with_if_version(""),
            ],
        )
        .await
        .expect_err("an empty version is what a server older than 1.1 returns");
    assert!(
        matches!(error, RociaDbError::Validation(_)),
        "got: {error:?}"
    );
    assert!(
        server.calls_for("PutNode").is_empty(),
        "no item may be sent, the valid one included"
    );
}

#[tokio::test]
async fn get_node_versioned_returns_the_version() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .put_node(TENANT, GRAPH, "a", &json!({"v": 1}), WriteOptions::new())
        .await
        .expect("the node write must succeed");
    let first = client
        .get_node_versioned::<NodeBody>(TENANT, GRAPH, "a")
        .await
        .expect_err("the payload does not decode into NodeBody");
    assert!(
        matches!(first, RociaDbError::Decode { .. }),
        "got: {first:?}"
    );

    let first = client
        .get_node_versioned::<Value>(TENANT, GRAPH, "a")
        .await
        .expect("the versioned read must succeed");
    assert_eq!(first.value, json!({"v": 1}));
    assert!(first.version.is_some(), "a 1.1 server reports the version");

    client
        .put_node(TENANT, GRAPH, "a", &json!({"v": 2}), WriteOptions::new())
        .await
        .expect("the node write must succeed");
    let second = client
        .get_node_versioned::<Value>(TENANT, GRAPH, "a")
        .await
        .expect("the versioned read must succeed");
    assert_ne!(first.version, second.version, "new content, new version");

    let error = client
        .get_node_versioned::<Value>(TENANT, GRAPH, "missing")
        .await
        .expect_err("an absent node is NOT_FOUND, as with get_node");
    assert!(error.is_not_found(), "got: {error}");
}

/// Nodes `hub`, `a`, `b` and `c`; edges `hub -member-> a / b / c`, each with
/// a `weight`, and the node payloads `{"name": ..}`.
async fn seed_weighted_star(client: &RociaDbClient) {
    client
        .put_node(
            TENANT,
            GRAPH,
            "hub",
            &json!({"name": "hub"}),
            WriteOptions::new(),
        )
        .await
        .expect("the hub write must succeed");
    for (index, leaf) in ["a", "b", "c"].into_iter().enumerate() {
        client
            .put_node(
                TENANT,
                GRAPH,
                leaf,
                &json!({"name": leaf}),
                WriteOptions::new(),
            )
            .await
            .expect("the leaf write must succeed");
        client
            .add_edge(
                TENANT,
                GRAPH,
                EdgeInput::new(
                    format!("e-{leaf}"),
                    "hub",
                    leaf,
                    "member",
                    json!({"weight": index}),
                ),
            )
            .await
            .expect("the edge write must succeed");
    }
}

#[tokio::test]
async fn neighbor_entries_carry_only_the_requested_payloads() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_weighted_star(&client).await;

    for (nodes, edges) in [(false, false), (true, false), (false, true), (true, true)] {
        let options = NeighborOptions::new()
            .with_include_nodes(nodes)
            .with_include_edges(edges);
        let page = client
            .neighbor_entries_out(TENANT, GRAPH, "hub", "member", None, None, options)
            .await
            .expect("the neighbor read must succeed");
        let ids: Vec<(&str, &str)> = page
            .items
            .iter()
            .map(|entry| (entry.node_id.as_str(), entry.edge_id.as_str()))
            .collect();
        assert_eq!(ids, vec![("a", "e-a"), ("b", "e-b"), ("c", "e-c")]);
        for (index, entry) in page.items.iter().enumerate() {
            let node = entry.node::<Value>().expect("valid JSON");
            let edge = entry.edge::<Value>().expect("valid JSON");
            assert_eq!(
                node,
                nodes.then(|| json!({"name": entry.node_id})),
                "nodes={nodes} edges={edges}"
            );
            assert_eq!(
                edge,
                edges.then(|| json!({"weight": index})),
                "nodes={nodes} edges={edges}"
            );
        }
        let call = server.calls_for("NeighborsOut").pop().expect("recorded");
        assert_eq!(call.field("include_nodes"), &json!(nodes));
        assert_eq!(call.field("include_edges"), &json!(edges));
    }

    let incoming = client
        .neighbor_entries_in(
            TENANT,
            GRAPH,
            "b",
            "member",
            None,
            None,
            NeighborOptions::new().with_include_nodes(true),
        )
        .await
        .expect("the neighbor read must succeed");
    assert_eq!(incoming.items.len(), 1);
    assert_eq!(incoming.items[0].node_id, "hub");
    assert_eq!(
        incoming.items[0].node::<Value>().expect("valid JSON"),
        Some(json!({"name": "hub"}))
    );
    assert_eq!(incoming.items[0].edge::<Value>().expect("valid JSON"), None);
}

#[tokio::test]
async fn neighbors_out_and_in_ask_for_no_payload() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_weighted_star(&client).await;

    client
        .neighbors_out(TENANT, GRAPH, "hub", "member", None, None)
        .await
        .expect("the outgoing read must succeed");
    client
        .neighbors_in(TENANT, GRAPH, "b", "member", None, None)
        .await
        .expect("the incoming read must succeed");

    // `Neighbor` has nowhere to put a payload, so one asked for would be read
    // by the server and dropped by the client unseen: only the request shows it.
    for rpc in ["NeighborsOut", "NeighborsIn"] {
        let call = server.only_call(rpc);
        assert_eq!(call.field("include_nodes"), &json!(false), "{rpc}");
        assert_eq!(call.field("include_edges"), &json!(false), "{rpc}");
    }
}

#[tokio::test]
async fn neighbor_entries_in_carries_the_edge_properties_get_edge_returns() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_weighted_star(&client).await;

    let page = client
        .neighbor_entries_in(
            TENANT,
            GRAPH,
            "b",
            "member",
            None,
            None,
            NeighborOptions::new().with_include_edges(true),
        )
        .await
        .expect("the neighbor read must succeed");
    assert_eq!(page.items.len(), 1);
    let entry = &page.items[0];
    assert_eq!(
        (entry.node_id.as_str(), entry.edge_id.as_str()),
        ("hub", "e-b")
    );
    let edge = client
        .get_edge::<Value>(TENANT, GRAPH, "e-b")
        .await
        .expect("the edge exists");
    assert_eq!(
        entry.edge::<Value>().expect("valid JSON"),
        Some(edge.value),
        "the properties get_edge returns, read with the page"
    );
    assert_eq!(entry.node::<Value>().expect("valid JSON"), None);
    let call = server.calls_for("NeighborsIn").pop().expect("recorded");
    assert_eq!(call.field("include_nodes"), &json!(false));
    assert_eq!(call.field("include_edges"), &json!(true));
}

#[tokio::test]
async fn neighbor_entries_paginate_like_neighbors_out() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_weighted_star(&client).await;
    let options = NeighborOptions::new().with_include_nodes(true);

    let first = client
        .neighbor_entries_out(
            TENANT,
            GRAPH,
            "hub",
            "member",
            Some(2),
            None,
            options.clone(),
        )
        .await
        .expect("the first page must succeed");
    assert_eq!(first.items.len(), 2);
    let cursor = first.next_cursor.as_deref().expect("a second page follows");
    let second = client
        .neighbor_entries_out(
            TENANT,
            GRAPH,
            "hub",
            "member",
            Some(2),
            Some(cursor),
            options.clone(),
        )
        .await
        .expect("the second page must succeed");
    assert_eq!(second.items.len(), 1);
    assert_eq!(second.next_cursor, None);

    let plain = client
        .neighbors_out(TENANT, GRAPH, "hub", "member", Some(2), None)
        .await
        .expect("the plain read must succeed");
    assert_eq!(
        plain.next_cursor, first.next_cursor,
        "the same page, the same cursor"
    );

    let error = client
        .neighbor_entries_out(TENANT, GRAPH, "hub", "member", Some(0), None, options)
        .await
        .expect_err("a zero limit is refused before any call, as for neighbors_out");
    assert!(
        matches!(error, RociaDbError::Validation(_)),
        "got: {error:?}"
    );
}

#[tokio::test]
async fn neighbor_entries_leave_out_the_node_of_an_orphan_edge() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_weighted_star(&client).await;
    server.remove_node_leaving_its_edges(TENANT, GRAPH, "b");

    let page = client
        .neighbor_entries_out(
            TENANT,
            GRAPH,
            "hub",
            "member",
            None,
            None,
            NeighborOptions::new()
                .with_include_nodes(true)
                .with_include_edges(true),
        )
        .await
        .expect("an orphan edge does not fail the page");
    let orphan = &page.items[1];
    assert_eq!(orphan.node_id, "b");
    assert_eq!(orphan.node::<Value>().expect("nothing to decode"), None);
    assert_eq!(
        orphan.edge::<Value>().expect("valid JSON"),
        Some(json!({"weight": 1})),
        "the edge itself is still there"
    );
}

#[tokio::test]
async fn neighbor_entries_payloads_are_none_against_rocia_db_1_0() {
    let server = FakeServer::start().await;
    server.act_as_rocia_db_1_0();
    let client = server.client().await;
    seed_weighted_star(&client).await;

    let page = client
        .neighbor_entries_out(
            TENANT,
            GRAPH,
            "hub",
            "member",
            None,
            None,
            NeighborOptions::new()
                .with_include_nodes(true)
                .with_include_edges(true),
        )
        .await
        .expect("a 1.0 server answers the read, ignoring the options");
    assert_eq!(page.items.len(), 3);
    for entry in &page.items {
        assert_eq!(entry.node_json, None);
        assert_eq!(entry.edge_json, None);
    }
}

#[tokio::test]
async fn a_page_larger_than_the_decoding_limit_is_a_status_error() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .put_node(TENANT, GRAPH, "hub", &json!({}), WriteOptions::new())
        .await
        .expect("the hub write must succeed");
    client
        .put_node(
            TENANT,
            GRAPH,
            "big",
            &json!({"blob": "x".repeat(2048)}),
            WriteOptions::new(),
        )
        .await
        .expect("the node write must succeed");
    client
        .add_edge(
            TENANT,
            GRAPH,
            EdgeInput::new("e", "hub", "big", "member", json!({})),
        )
        .await
        .expect("the edge write must succeed");

    let small = server
        .builder()
        .max_decoding_message_size(1024)
        .build_with_channel(server.channel())
        .await
        .expect("building the client must succeed");
    small
        .neighbor_entries_out(
            TENANT,
            GRAPH,
            "hub",
            "member",
            None,
            None,
            NeighborOptions::new(),
        )
        .await
        .expect("ids alone fit in 1 KiB");
    let error = small
        .neighbor_entries_out(
            TENANT,
            GRAPH,
            "hub",
            "member",
            None,
            None,
            NeighborOptions::new().with_include_nodes(true),
        )
        .await
        .expect_err("with its node payload the page outgrows the client's ceiling");
    assert_eq!(
        error.code(),
        Some(Code::OutOfRange),
        "tonic reports an over-long message as OUT_OF_RANGE, got: {error}"
    );
}
