//! Document RPCs against the in-process server: round trips, the graph node
//! binding, idempotent deletes, the three paginated reads and the range
//! comparisons of `query_documents`, conditional writes and versioned reads,
//! the two batch RPCs, and the two things
//! only the wire can prove — that a caller's `request_id` reaches the server
//! and that a missing document comes back as `NOT_FOUND` with the server's
//! `reason`.

mod support;

use rociadb_sdk::{
    DocumentInput, DocumentQueryFilter, DocumentQueryOperator, DocumentQuerySort,
    DocumentQuerySortDirection, DocumentRef, DocumentWriteOptions, NodeBinding, RociaDbError,
    WriteOptions,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use support::FakeServer;
use tonic::Code;

const TENANT: &str = "tenant-1";

/// A document whose encoded response clears tonic's 4 MiB receive default with
/// room to spare, for the two tests of `max_decoding_message_size`.
const OVERSIZED_DOCUMENT_BYTES: usize = 5 * 1024 * 1024;

/// Left unset, tonic caps a decoded message at 4 MiB — a ceiling this SDK does
/// not choose and, until `max_decoding_message_size` existed, could not lift.
/// One document over that size was simply unreadable, with no recourse.
///
/// The harness raises the *server's* limit, so the only ceiling in play here is
/// the client's own.
#[tokio::test]
async fn a_document_over_four_mebibytes_is_unreadable_at_the_default_decode_limit() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let document = json!({ "blob": "x".repeat(OVERSIZED_DOCUMENT_BYTES) });
    client
        .put_document(
            TENANT,
            "blobs",
            "big",
            &document,
            DocumentWriteOptions::new(),
        )
        .await
        .expect("writing it is fine: the send side has no such ceiling");

    let error = client
        .get_document::<Value>(TENANT, "blobs", "big")
        .await
        .expect_err("the response exceeds the default 4 MiB decode ceiling");

    assert_eq!(
        error.code(),
        Some(Code::OutOfRange),
        "tonic reports an over-long message as OUT_OF_RANGE, got: {error}"
    );

    assert_eq!(
        error.reason(),
        None,
        "the refusal is tonic's, not the server's, so it carries no reason"
    );
}

/// The other half, and the one that proves the setter reaches the generated
/// clients rather than merely being stored on the builder: the same read, on a
/// client whose ceiling was raised, returns the document whole.
///
/// Built with `build_with_channel`, which is also the claim in the setter's own
/// documentation — the limit lives on the generated clients, not on the
/// `Channel`, so supplying a channel neither sets it nor overrides it.
#[tokio::test]
async fn raising_the_decode_limit_makes_the_same_document_readable() {
    let server = FakeServer::start().await;
    let client = server
        .builder()
        .max_decoding_message_size(16 * 1024 * 1024)
        .build_with_channel(server.channel())
        .await
        .expect("building a client with a raised decode ceiling must succeed");
    let document = json!({ "blob": "x".repeat(OVERSIZED_DOCUMENT_BYTES) });
    client
        .put_document(
            TENANT,
            "blobs",
            "big",
            &document,
            DocumentWriteOptions::new(),
        )
        .await
        .expect("the write must succeed");

    let read: Value = client
        .get_document(TENANT, "blobs", "big")
        .await
        .expect("a raised ceiling must let the oversized document through");
    assert_eq!(read, document, "the document must round-trip byte for byte");
}

/// The `request_id` contract, which a large part of this SDK's safety story
/// rests on — `upload_file`'s replay, `RetryPolicy`'s guidance that a retried
/// write must carry the same key — and which the harness models as the wire
/// contract states it: a sequential replay of the same key, operation *and*
/// target is absorbed and answered `Ok` without touching the store.
///
/// Absorbed rather than merely idempotent: the replay here carries *different*
/// content, so a server that simply re-applied the write would leave the second
/// payload behind. The first one surviving is what proves the write did not run.
#[tokio::test]
async fn a_replayed_request_id_on_the_same_target_is_absorbed() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let options = || DocumentWriteOptions::new().with_request_id("write-once");

    client
        .put_document(TENANT, "products", "sku-1", &json!({"v": 1}), options())
        .await
        .expect("the first write must land");
    client
        .put_document(TENANT, "products", "sku-1", &json!({"v": 2}), options())
        .await
        .expect("a replay is absorbed and answered Ok, not rejected");

    assert_eq!(
        client
            .get_document::<Value>(TENANT, "products", "sku-1")
            .await
            .expect("the document must exist"),
        json!({"v": 1}),
        "the absorbed replay must not have overwritten the first write"
    );
    assert_eq!(
        server.call_count("PutDoc"),
        2,
        "both calls reach the server — absorption happens there, not in the client"
    );
}

/// The other half of the contract, and the half a fake is most likely to get
/// wrong: the key's scope *includes the target*, so one key reused across two
/// documents performs both writes. A harness keyed on the id alone would absorb
/// the second — and a test resting on that would pass while the SDK shipped a
/// bug.
#[tokio::test]
async fn one_request_id_reused_across_two_targets_performs_both_writes() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let options = || DocumentWriteOptions::new().with_request_id("shared-key");

    for id in ["sku-1", "sku-2"] {
        client
            .put_document(TENANT, "products", id, &json!({"id": id}), options())
            .await
            .expect("a different target is a different write");
    }

    for id in ["sku-1", "sku-2"] {
        assert_eq!(
            client
                .get_document::<Value>(TENANT, "products", id)
                .await
                .expect("both documents must exist"),
            json!({"id": id})
        );
    }
}

/// The operation is part of the key too, so the same key on a different
/// operation against the same target still runs. Without that, the delete below
/// would be absorbed and the document would survive it.
#[tokio::test]
async fn one_request_id_reused_across_two_operations_performs_both() {
    let server = FakeServer::start().await;
    let client = server.client().await;

    client
        .put_document(
            TENANT,
            "products",
            "sku-1",
            &json!({"v": 1}),
            DocumentWriteOptions::new().with_request_id("same-key"),
        )
        .await
        .expect("the write must land");
    client
        .delete_document(
            TENANT,
            "products",
            "sku-1",
            WriteOptions::new().with_request_id("same-key"),
        )
        .await
        .expect("a delete is a different operation, so it is not absorbed");

    assert!(
        client
            .get_document::<Value>(TENANT, "products", "sku-1")
            .await
            .is_err(),
        "the delete must have been applied"
    );
}

/// A marker is recorded after the write, never before, so a call the server
/// rejected leaves none — which is what makes a corrected retry under the same
/// key work at all. `RetryPolicy`'s documentation tells callers to reuse the key
/// precisely so a replay is recognised; it would be a trap if a failed attempt
/// had already burnt it.
#[tokio::test]
async fn a_rejected_write_burns_no_request_id() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    server.fail_next("PutDoc", 1, Code::Unavailable);

    let options = || DocumentWriteOptions::new().with_request_id("retry-me");
    client
        .put_document(TENANT, "products", "sku-1", &json!({"v": 1}), options())
        .await
        .expect_err("the scripted failure must reach the caller");
    client
        .put_document(TENANT, "products", "sku-1", &json!({"v": 1}), options())
        .await
        .expect("the retry must be applied, not absorbed as a duplicate");

    assert_eq!(
        client
            .get_document::<Value>(TENANT, "products", "sku-1")
            .await
            .expect("the retry must have stored the document"),
        json!({"v": 1})
    );
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Product {
    sku: String,
    price: u32,
    active: bool,
}

/// Write `count` products into `products`, ids `sku-000` … in order.
async fn seed_products(client: &rociadb_sdk::RociaDbClient, count: usize) {
    for index in 0..count {
        let product = Product {
            sku: format!("sku-{index:03}"),
            price: (index as u32 + 1) * 10,
            active: index % 2 == 0,
        };
        client
            .put_document(
                TENANT,
                "products",
                &product.sku.clone(),
                &product,
                DocumentWriteOptions::new(),
            )
            .await
            .expect("seeding a document must succeed");
    }
}

#[tokio::test]
async fn put_then_get_round_trips_a_typed_struct() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let product = Product {
        sku: "sku-1".to_string(),
        price: 4200,
        active: true,
    };

    client
        .put_document(
            TENANT,
            "products",
            "sku-1",
            &product,
            DocumentWriteOptions::new(),
        )
        .await
        .expect("a document write must succeed");

    let read: Product = client
        .get_document(TENANT, "products", "sku-1")
        .await
        .expect("the document just written must be readable");
    assert_eq!(read, product);
}

#[tokio::test]
async fn put_then_get_round_trips_a_serde_json_value() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let document = json!({"sku": "sku-2", "tags": ["new", "sale"], "nested": {"a": 1}});

    client
        .put_document(
            TENANT,
            "products",
            "sku-2",
            &document,
            DocumentWriteOptions::new(),
        )
        .await
        .expect("a document write must succeed");

    let read: Value = client
        .get_document(TENANT, "products", "sku-2")
        .await
        .expect("the document just written must be readable");
    assert_eq!(read, document);
}

#[tokio::test]
async fn a_node_binding_writes_the_label_prefixed_node_and_reuses_the_request_id() {
    let server = FakeServer::start().await;
    let client = server.client().await;

    client
        .put_document(
            TENANT,
            "products",
            "sku-3",
            &json!({"sku": "sku-3"}),
            DocumentWriteOptions::new()
                .with_request_id("import-7:sku-3")
                .with_node_binding(NodeBinding::new("product", "catalog")),
        )
        .await
        .expect("a document write with a node binding must succeed");

    // What the server received is the only place this is observable: the node
    // id is "{label}:{document_id}", the payload names the collection and the
    // document id, the node goes to the binding's graph (not the collection),
    // and the one idempotency key covers both writes.
    let document = server.only_call("PutDoc");
    let node = server.only_call("PutNode");
    assert_eq!(node.str_field("node_id"), "product:sku-3");
    assert_eq!(node.str_field("graph"), "catalog");
    assert_eq!(
        node.json_field("json"),
        json!({"collection": "products", "id": "sku-3"})
    );
    assert_eq!(document.request_id.as_deref(), Some("import-7:sku-3"));
    assert_eq!(
        node.request_id, document.request_id,
        "the node write must reuse the document write's idempotency key"
    );

    // And the node really is in the graph afterwards.
    let stored: Value = client
        .get_node(TENANT, "catalog", "product:sku-3")
        .await
        .expect("the bound node must exist");
    assert_eq!(stored, json!({"collection": "products", "id": "sku-3"}));
}

#[tokio::test]
async fn put_document_without_a_binding_writes_no_node_at_all() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .put_document(
            TENANT,
            "products",
            "sku-4",
            &json!({"sku": "sku-4"}),
            DocumentWriteOptions::new(),
        )
        .await
        .expect("a plain document write must succeed");
    assert_eq!(server.call_count("PutNode"), 0);
}

#[tokio::test]
async fn delete_document_is_idempotent() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .put_document(
            TENANT,
            "products",
            "sku-5",
            &json!({"sku": "sku-5"}),
            DocumentWriteOptions::new(),
        )
        .await
        .expect("the write must succeed");

    for attempt in 0..3 {
        client
            .delete_document(TENANT, "products", "sku-5", WriteOptions::new())
            .await
            .unwrap_or_else(|error| panic!("delete {attempt} must succeed, got: {error}"));
    }
    // Deleting something that was never there is equally fine.
    client
        .delete_document(TENANT, "products", "never-existed", WriteOptions::new())
        .await
        .expect("deleting an absent document must succeed");

    let error = client
        .get_document::<Value>(TENANT, "products", "sku-5")
        .await
        .expect_err("the deleted document must be gone");
    assert!(error.is_not_found());
}

#[tokio::test]
async fn get_document_on_a_missing_id_is_not_found_and_carries_the_servers_reason() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let error = client
        .get_document::<Value>(TENANT, "products", "absent")
        .await
        .expect_err("an unknown document id must fail");
    assert!(error.is_not_found(), "got: {error}");
    assert_eq!(error.code(), Some(tonic::Code::NotFound));
    assert_eq!(
        error.reason(),
        Some("not_found"),
        "the server's `reason` trailing metadata must survive into RociaDbError"
    );
    assert!(
        error.to_string().contains("failed to load document"),
        "the operation must still be named, got: {error}"
    );
}

#[tokio::test]
async fn a_caller_supplied_request_id_reaches_the_wire_on_every_write() {
    let server = FakeServer::start().await;
    let client = server.client().await;

    client
        .put_document(
            TENANT,
            "products",
            "sku-6",
            &json!({}),
            DocumentWriteOptions::new().with_request_id("write-key"),
        )
        .await
        .expect("the write must succeed");
    client
        .delete_document(
            TENANT,
            "products",
            "sku-6",
            WriteOptions::new().with_request_id("delete-key"),
        )
        .await
        .expect("the delete must succeed");

    assert_eq!(
        server.only_call("PutDoc").request_id.as_deref(),
        Some("write-key")
    );
    assert_eq!(
        server.only_call("DeleteDoc").request_id.as_deref(),
        Some("delete-key")
    );
}

#[tokio::test]
async fn a_generated_request_id_uses_the_documented_prefix_on_the_wire() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .put_document(
            TENANT,
            "products",
            "sku-7",
            &json!({}),
            DocumentWriteOptions::new(),
        )
        .await
        .expect("the write must succeed");

    let request_id = server
        .only_call("PutDoc")
        .request_id
        .expect("a write always carries an idempotency key");
    let uuid = request_id
        .strip_prefix("put_document:products:")
        .expect("the generated key must carry the documented prefix");
    uuid::Uuid::parse_str(uuid).expect("the suffix must be a uuid");
}

#[tokio::test]
async fn list_documents_pages_with_a_cursor_and_reports_the_total_count() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_products(&client, 5).await;

    let first = client
        .list_documents::<Product>(TENANT, "products", Some(2), None)
        .await
        .expect("listing must succeed");
    assert_eq!(first.items.len(), 2);
    assert_eq!(first.total_count, 5, "the total ignores pagination");
    let cursor = first
        .next_cursor
        .clone()
        .expect("a page with more behind it must carry a cursor");

    let second = client
        .list_documents::<Product>(TENANT, "products", Some(2), Some(&cursor))
        .await
        .expect("the second page must succeed");
    assert_eq!(second.items.len(), 2);
    assert_eq!(second.total_count, 5);

    let third = client
        .list_documents::<Product>(
            TENANT,
            "products",
            Some(2),
            Some(
                second
                    .next_cursor
                    .as_deref()
                    .expect("a third page must be announced"),
            ),
        )
        .await
        .expect("the third page must succeed");
    assert_eq!(third.items.len(), 1);
    assert!(
        third.next_cursor.is_none(),
        "the last page must map the server's empty cursor to None"
    );

    // Every document, once, in id order.
    let skus: Vec<String> = first
        .items
        .iter()
        .chain(&second.items)
        .chain(&third.items)
        .map(|product| product.sku.clone())
        .collect();
    assert_eq!(
        skus,
        vec!["sku-000", "sku-001", "sku-002", "sku-003", "sku-004"]
    );
}

#[tokio::test]
async fn search_documents_finds_a_top_level_field_and_pages() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_products(&client, 6).await;

    // Three of the six seeded products are active.
    let first = client
        .search_documents::<Product, _>(TENANT, "products", "active", &true, Some(2), None)
        .await
        .expect("the search must succeed");
    assert_eq!(first.total_count, 3);
    assert_eq!(first.items.len(), 2);
    assert!(first.items.iter().all(|product| product.active));

    let second = client
        .search_documents::<Product, _>(
            TENANT,
            "products",
            "active",
            &true,
            Some(2),
            first.next_cursor.as_deref(),
        )
        .await
        .expect("the second page must succeed");
    assert_eq!(second.items.len(), 1);
    assert!(second.next_cursor.is_none());

    // A value nothing matches is an empty page, not an error.
    let none = client
        .search_documents::<Product, _>(TENANT, "products", "sku", &"missing", None, None)
        .await
        .expect("a search matching nothing must succeed");
    assert!(none.items.is_empty());
    assert_eq!(none.total_count, 0);
}

#[tokio::test]
async fn query_documents_filters_sorts_and_pages() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_products(&client, 6).await;

    let filters = [DocumentQueryFilter::new(
        "active",
        DocumentQueryOperator::Eq,
        vec![json!(true)],
    )];
    let sort = [DocumentQuerySort::new(
        "price",
        DocumentQuerySortDirection::Desc,
    )];

    let first = client
        .query_documents::<Product>(TENANT, "products", &filters, &sort, Some(2), None)
        .await
        .expect("the query must succeed");
    assert_eq!(first.total_count, 3, "the total counts every match");
    assert_eq!(first.items.len(), 2);
    assert!(
        first.items[0].price > first.items[1].price,
        "the descending sort must reach the server, got {:?}",
        first.items
    );

    let second = client
        .query_documents::<Product>(
            TENANT,
            "products",
            &filters,
            &sort,
            Some(2),
            first.next_cursor.as_deref(),
        )
        .await
        .expect("the second page must succeed");
    assert_eq!(second.items.len(), 1);
    assert!(second.next_cursor.is_none());

    // An `In` filter over the same collection, to prove the operator mapping
    // survives the wire rather than only the `Eq` case.
    let in_filter = [DocumentQueryFilter::new(
        "sku",
        DocumentQueryOperator::In,
        vec![json!("sku-001"), json!("sku-003")],
    )];
    let matched = client
        .query_documents::<Product>(TENANT, "products", &in_filter, &[], None, None)
        .await
        .expect("the IN query must succeed");
    let skus: Vec<&str> = matched
        .items
        .iter()
        .map(|product| product.sku.as_str())
        .collect();
    assert_eq!(skus, vec!["sku-001", "sku-003"]);
}

#[tokio::test]
async fn query_documents_supports_a_contains_filter() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    for (id, name) in [("a", "Blue Widget"), ("b", "Red Sprocket")] {
        client
            .put_document(
                TENANT,
                "parts",
                id,
                &json!({"name": name}),
                DocumentWriteOptions::new(),
            )
            .await
            .expect("seeding must succeed");
    }

    let filters = [DocumentQueryFilter::new(
        "name",
        DocumentQueryOperator::Contains,
        vec![json!("widget")],
    )];
    let page = client
        .query_documents::<Value>(TENANT, "parts", &filters, &[], None, None)
        .await
        .expect("the query must succeed");
    assert_eq!(page.items, vec![json!({"name": "Blue Widget"})]);
}

/// Seed `collection` with one document per `(id, body)` pair.
async fn seed_documents(
    client: &rociadb_sdk::RociaDbClient,
    collection: &str,
    documents: &[(&str, Value)],
) {
    for (id, body) in documents {
        client
            .put_document(TENANT, collection, id, body, DocumentWriteOptions::new())
            .await
            .expect("seeding must succeed");
    }
}

#[tokio::test]
async fn comparisons_match_only_values_of_their_type() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_documents(
        &client,
        "mixed",
        &[
            ("number", json!({"n": 5})),
            ("string", json!({"n": "9"})),
            ("missing", json!({"other": 1})),
            ("null", json!({"n": null})),
        ],
    )
    .await;

    let filters = [DocumentQueryFilter::new(
        "n",
        DocumentQueryOperator::Gt,
        vec![json!(3)],
    )];
    let page = client
        .query_documents::<Value>(TENANT, "mixed", &filters, &[], None, None)
        .await
        .expect("the comparison must succeed");
    assert_eq!(
        page.items,
        vec![json!({"n": 5})],
        "a numeric bound must match numbers only — never the string \"9\", a null, \
         or a document without the field"
    );
    assert_eq!(page.total_count, 1);
    assert_eq!(
        server.calls_for("QueryDoc")[0].field("filters")[0]["operator"],
        json!(4),
        "Gt must reach the wire as QUERY_OPERATOR_GT"
    );
}

#[tokio::test]
async fn two_comparisons_on_one_field_select_an_interval() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_documents(
        &client,
        "events",
        &[
            ("before", json!({"at": "2026-12-05T23:59:59Z"})),
            ("first", json!({"at": "2026-12-06T00:00:00Z"})),
            ("noon", json!({"at": "2026-12-06T12:00:00Z"})),
            ("next-day", json!({"at": "2026-12-07T00:00:00Z"})),
        ],
    )
    .await;

    let filters = [
        DocumentQueryFilter::new("at", DocumentQueryOperator::Gte, vec![json!("2026-12-06")]),
        DocumentQueryFilter::new("at", DocumentQueryOperator::Lt, vec![json!("2026-12-07")]),
    ];
    let sort = [DocumentQuerySort::new(
        "at",
        DocumentQuerySortDirection::Asc,
    )];
    let page = client
        .query_documents::<Value>(TENANT, "events", &filters, &sort, None, None)
        .await
        .expect("the interval query must succeed");
    assert_eq!(
        page.items,
        vec![
            json!({"at": "2026-12-06T00:00:00Z"}),
            json!({"at": "2026-12-06T12:00:00Z"}),
        ],
        "a string bound compares byte by byte, so ISO dates select one day"
    );
}

#[tokio::test]
async fn comparisons_against_rocia_db_1_0_are_invalid_argument() {
    let server = FakeServer::start().await;
    server.act_as_rocia_db_1_0();
    let client = server.client().await;
    seed_documents(&client, "mixed", &[("number", json!({"n": 5}))]).await;

    for operator in [
        DocumentQueryOperator::Gt,
        DocumentQueryOperator::Gte,
        DocumentQueryOperator::Lt,
        DocumentQueryOperator::Lte,
    ] {
        let filters = [DocumentQueryFilter::new("n", operator, vec![json!(3)])];
        let error = client
            .query_documents::<Value>(TENANT, "mixed", &filters, &[], None, None)
            .await
            .expect_err("a 1.0 server does not know the comparison operators");
        assert_eq!(
            error.code(),
            Some(Code::InvalidArgument),
            "{operator:?}: got: {error}"
        );
    }
}

#[tokio::test]
async fn list_collections_reports_each_collections_document_count() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_products(&client, 3).await;
    client
        .put_document(
            TENANT,
            "orders",
            "order-1",
            &json!({}),
            DocumentWriteOptions::new(),
        )
        .await
        .expect("the write must succeed");

    let page = client
        .list_collections(TENANT, None, None)
        .await
        .expect("listing collections must succeed");
    let counts: Vec<(String, u64)> = page
        .items
        .iter()
        .map(|info| (info.collection.clone(), info.count))
        .collect();
    assert_eq!(
        counts,
        vec![("orders".to_string(), 1), ("products".to_string(), 3)]
    );
    assert!(page.next_cursor.is_none());
}

#[tokio::test]
async fn a_zero_page_limit_is_rejected_before_the_request_is_sent() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let error = client
        .list_documents::<Value>(TENANT, "products", Some(0), None)
        .await
        .expect_err("a zero limit must be rejected");
    assert!(matches!(error, rociadb_sdk::RociaDbError::Validation(_)));
    assert_eq!(
        server.call_count("ListDoc"),
        0,
        "the client-side check must run before anything reaches the server"
    );
}

/// The id lives in a document's key, not in its body, so a listing that
/// returned bodies alone left a caller no way to name a document whose JSON
/// does not repeat it. All three document listings report it alongside, in
/// page order — including the order a sort imposes.
#[tokio::test]
async fn the_three_document_listings_report_each_documents_id_even_when_its_body_omits_it() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    for (id, text) in [
        ("note-a", "alpha"),
        ("note-b", "bravo"),
        ("note-c", "charlie"),
    ] {
        client
            .put_document(
                TENANT,
                "notes",
                id,
                &json!({ "text": text, "kind": "memo" }),
                DocumentWriteOptions::new(),
            )
            .await
            .expect("the write must succeed");
    }

    let listed = client
        .list_documents::<Value>(TENANT, "notes", Some(2), None)
        .await
        .expect("listing must succeed");
    assert_eq!(listed.ids, vec!["note-a", "note-b"]);
    assert_eq!(
        listed.items[1]["text"], "bravo",
        "ids[i] must name items[i]"
    );

    let searched = client
        .search_documents::<Value, _>(TENANT, "notes", "kind", &"memo", None, None)
        .await
        .expect("the search must succeed");
    assert_eq!(searched.ids, vec!["note-a", "note-b", "note-c"]);

    let queried = client
        .query_documents::<Value>(
            TENANT,
            "notes",
            &[DocumentQueryFilter::new(
                "kind",
                DocumentQueryOperator::Eq,
                vec![json!("memo")],
            )],
            &[DocumentQuerySort::new(
                "text",
                DocumentQuerySortDirection::Desc,
            )],
            None,
            None,
        )
        .await
        .expect("the query must succeed");
    assert_eq!(
        queried.ids,
        vec!["note-c", "note-b", "note-a"],
        "the ids follow the sort, not the key order"
    );
    for (id, document) in queried.ids.iter().zip(&queried.items) {
        let fetched = client
            .get_document::<Value>(TENANT, "notes", id)
            .await
            .expect("every reported id must name a stored document");
        assert_eq!(&fetched, document);
    }
}

#[tokio::test]
async fn a_read_modify_write_with_the_read_version_succeeds_once_and_then_mismatches() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_documents(&client, "counters", &[("c1", json!({"n": 1}))]).await;

    let read = client
        .get_document_versioned::<Value>(TENANT, "counters", "c1")
        .await
        .expect("the versioned read must succeed");
    assert_eq!(read.value, json!({"n": 1}));
    let version = read.version.expect("a 1.1 server reports the version");

    client
        .put_document(
            TENANT,
            "counters",
            "c1",
            &json!({"n": 2}),
            DocumentWriteOptions::new().with_if_version(version.clone()),
        )
        .await
        .expect("the version read is still the stored one");
    let error = client
        .put_document(
            TENANT,
            "counters",
            "c1",
            &json!({"n": 3}),
            DocumentWriteOptions::new().with_if_version(version),
        )
        .await
        .expect_err("the version read is stale now");
    assert!(error.is_version_mismatch(), "got: {error}");
    assert_eq!(error.code(), Some(Code::FailedPrecondition));
    assert_eq!(error.reason(), Some("version_mismatch"));

    let stored: Value = client
        .get_document(TENANT, "counters", "c1")
        .await
        .expect("the read must succeed");
    assert_eq!(stored, json!({"n": 2}), "a refused write writes nothing");
}

#[tokio::test]
async fn if_absent_creates_then_refuses_with_already_exists() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .put_document(
            TENANT,
            "users",
            "u1",
            &json!({"name": "first"}),
            DocumentWriteOptions::new().with_if_absent(),
        )
        .await
        .expect("nothing is stored under the id yet");
    let error = client
        .put_document(
            TENANT,
            "users",
            "u1",
            &json!({"name": "second"}),
            DocumentWriteOptions::new().with_if_absent(),
        )
        .await
        .expect_err("the id is taken now");
    assert!(error.is_already_exists(), "got: {error}");
    assert!(!error.is_version_mismatch(), "got: {error}");

    let stored: Value = client
        .get_document(TENANT, "users", "u1")
        .await
        .expect("the read must succeed");
    assert_eq!(stored, json!({"name": "first"}));
}

#[tokio::test]
async fn a_replayed_conditional_write_that_landed_is_absorbed() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_documents(&client, "counters", &[("c1", json!({"n": 1}))]).await;
    let version = client
        .get_document_versioned::<Value>(TENANT, "counters", "c1")
        .await
        .expect("the versioned read must succeed")
        .version
        .expect("a 1.1 server reports the version");

    let body = json!({"n": 2});
    let write = || {
        client.put_document(
            TENANT,
            "counters",
            "c1",
            &body,
            DocumentWriteOptions::new()
                .with_request_id("increment-once")
                .with_if_version(version.clone()),
        )
    };
    write().await.expect("the first attempt lands");
    write()
        .await
        .expect("a replay with the same request_id is absorbed before the condition is judged");

    let error = client
        .put_document(
            TENANT,
            "counters",
            "c1",
            &json!({"n": 2}),
            DocumentWriteOptions::new()
                .with_request_id("another-key")
                .with_if_version(version),
        )
        .await
        .expect_err("under another key the same stale version is judged, and refused");
    assert!(error.is_version_mismatch(), "got: {error}");
}

#[tokio::test]
async fn a_refused_conditional_document_write_does_not_send_its_node_binding() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_documents(&client, "products", &[("sku-1", json!({"v": 1}))]).await;

    let error = client
        .put_document(
            TENANT,
            "products",
            "sku-1",
            &json!({"v": 2}),
            DocumentWriteOptions::new()
                .with_if_absent()
                .with_node_binding(NodeBinding::new("product", "catalog")),
        )
        .await
        .expect_err("the document already exists");
    assert!(error.is_already_exists(), "got: {error}");
    assert!(
        server.calls_for("PutNode").is_empty(),
        "the node binding must not be written for a document that was not"
    );
}

#[tokio::test]
async fn an_empty_if_version_is_refused_before_any_call() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let error = client
        .put_document(
            TENANT,
            "products",
            "sku-1",
            &json!({}),
            DocumentWriteOptions::new().with_if_version(""),
        )
        .await
        .expect_err("an empty version is what a server older than 1.1 returns");
    assert!(
        matches!(error, RociaDbError::Validation(_)),
        "got: {error:?}"
    );
    assert!(server.calls_for("PutDoc").is_empty());
}

#[tokio::test]
async fn versions_are_equal_for_equal_content() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_documents(
        &client,
        "things",
        &[
            ("a", json!({"x": 1})),
            ("b", json!({"x": 1})),
            ("c", json!({"x": 2})),
        ],
    )
    .await;
    let mut versions = Vec::new();
    for id in ["a", "b", "c"] {
        versions.push(
            client
                .get_document_versioned::<Value>(TENANT, "things", id)
                .await
                .expect("the versioned read must succeed")
                .version
                .expect("a 1.1 server reports the version"),
        );
    }
    assert_eq!(
        versions[0], versions[1],
        "the version fingerprints the content"
    );
    assert_ne!(versions[0], versions[2]);
}

#[tokio::test]
async fn versions_are_none_and_conditions_ignored_against_rocia_db_1_0() {
    let server = FakeServer::start().await;
    server.act_as_rocia_db_1_0();
    let client = server.client().await;
    seed_documents(&client, "counters", &[("c1", json!({"n": 1}))]).await;

    let read = client
        .get_document_versioned::<Value>(TENANT, "counters", "c1")
        .await
        .expect("the read itself works on 1.0");
    assert_eq!(read.value, json!({"n": 1}));
    assert_eq!(read.version, None, "a 1.0 server sends no version");

    client
        .put_document(
            TENANT,
            "counters",
            "c1",
            &json!({"n": 2}),
            DocumentWriteOptions::new().with_if_version("not-the-stored-version"),
        )
        .await
        .expect("a 1.0 server does not know the condition and writes anyway");
    client
        .put_document(
            TENANT,
            "counters",
            "c1",
            &json!({"n": 3}),
            DocumentWriteOptions::new().with_if_absent(),
        )
        .await
        .expect("a 1.0 server writes over a taken id even with if_absent");
    let stored: Value = client
        .get_document(TENANT, "counters", "c1")
        .await
        .expect("the read must succeed");
    assert_eq!(stored, json!({"n": 3}));

    client
        .put_node(TENANT, "catalog", "n1", &json!({}), WriteOptions::new())
        .await
        .expect("the node write must succeed");
    let node = client
        .get_node_versioned::<Value>(TENANT, "catalog", "n1")
        .await
        .expect("the read itself works on 1.0");
    assert_eq!(node.version, None);
}

#[tokio::test]
async fn batch_get_returns_found_and_missing_in_request_order() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_documents(
        &client,
        "users",
        &[
            ("u1", json!({"name": "ada"})),
            ("u2", json!({"name": "bob"})),
        ],
    )
    .await;
    seed_documents(&client, "orders", &[("o1", json!({"total": 3}))]).await;

    let batch = client
        .batch_get_documents::<Value>(
            TENANT,
            &[
                DocumentRef::new("users", "u2"),
                DocumentRef::new("orders", "missing"),
                DocumentRef::new("orders", "o1"),
                DocumentRef::new("users", "u1"),
                DocumentRef::new("users", "gone"),
            ],
        )
        .await
        .expect("a batch with absent documents still succeeds");
    let found: Vec<(&str, &str, &Value)> = batch
        .documents
        .iter()
        .map(|document| {
            (
                document.collection.as_str(),
                document.id.as_str(),
                &document.value,
            )
        })
        .collect();
    assert_eq!(
        found,
        vec![
            ("users", "u2", &json!({"name": "bob"})),
            ("orders", "o1", &json!({"total": 3})),
            ("users", "u1", &json!({"name": "ada"})),
        ],
        "found documents come back in the order they were asked for"
    );
    assert_eq!(
        batch.missing,
        vec![
            DocumentRef::new("orders", "missing"),
            DocumentRef::new("users", "gone"),
        ]
    );
    assert!(
        batch
            .documents
            .iter()
            .all(|document| document.version.is_some()),
        "a 1.1 server reports each document's version"
    );
}

#[tokio::test]
async fn batch_put_is_all_or_nothing() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_documents(&client, "users", &[("taken", json!({"name": "first"}))]).await;

    let error = client
        .batch_put_documents(
            TENANT,
            vec![
                DocumentInput::new("users", "new", json!({"name": "new"})),
                DocumentInput::new("users", "taken", json!({"name": "second"})).with_if_absent(),
            ],
            WriteOptions::new(),
        )
        .await
        .expect_err("the second document's condition fails");
    assert!(error.is_already_exists(), "got: {error}");
    assert!(
        error.to_string().contains("docs[1]"),
        "the server names the refused document by its rank, got: {error}"
    );

    let new = client
        .get_document::<Value>(TENANT, "users", "new")
        .await
        .expect_err("the first document of a refused batch is not written either");
    assert!(new.is_not_found(), "got: {new}");
    let taken: Value = client
        .get_document(TENANT, "users", "taken")
        .await
        .expect("the read must succeed");
    assert_eq!(taken, json!({"name": "first"}));

    client
        .batch_put_documents(
            TENANT,
            vec![
                DocumentInput::new("users", "new", json!({"name": "new"})),
                DocumentInput::new("orders", "o1", json!({"total": 1})),
            ],
            WriteOptions::new(),
        )
        .await
        .expect("a batch whose every document passes is written");
    let batch = client
        .batch_get_documents::<Value>(
            TENANT,
            &[
                DocumentRef::new("users", "new"),
                DocumentRef::new("orders", "o1"),
            ],
        )
        .await
        .expect("the read must succeed");
    assert_eq!(batch.documents.len(), 2);
    assert!(batch.missing.is_empty());
}

#[tokio::test]
async fn batch_put_replay_with_the_same_request_id_and_list_is_absorbed() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let batch = || {
        vec![
            DocumentInput::new("users", "u1", json!({"name": "ada"})).with_if_absent(),
            DocumentInput::new("users", "u2", json!({"name": "bob"})).with_if_absent(),
        ]
    };
    let options = WriteOptions::new().with_request_id("import-1");
    client
        .batch_put_documents(TENANT, batch(), options.clone())
        .await
        .expect("the first attempt lands");
    client
        .batch_put_documents(TENANT, batch(), options.clone())
        .await
        .expect("the same list under the same key is absorbed, conditions and all");

    let error = client
        .batch_put_documents(
            TENANT,
            vec![DocumentInput::new("users", "u1", json!({"name": "eve"})).with_if_absent()],
            options,
        )
        .await
        .expect_err("the same key over another list of documents is a new write, judged anew");
    assert!(error.is_already_exists(), "got: {error}");

    let calls = server.calls_for("BatchPutDoc");
    assert_eq!(calls.len(), 3);
    assert!(
        calls
            .iter()
            .all(|call| call.request_id.as_deref() == Some("import-1"))
    );
}

/// The batch's key is scoped to its ordered list of documents. Two lists that
/// differ only in where a `/` falls — `("a/b", "c")` and `("a", "b/c")` — are
/// two lists: the server length-prefixes each segment of its target, so the
/// same key over the second one is a new write, not a replay of the first.
#[tokio::test]
async fn a_batch_key_over_another_list_that_joins_alike_is_a_new_write() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let options = WriteOptions::new().with_request_id("import-2");
    client
        .batch_put_documents(
            TENANT,
            vec![DocumentInput::new("a/b", "c", json!({"n": 1}))],
            options.clone(),
        )
        .await
        .expect("the first batch must be written");
    client
        .batch_put_documents(
            TENANT,
            vec![DocumentInput::new("a", "b/c", json!({"n": 2}))],
            options,
        )
        .await
        .expect("another list under the same key must be written too");

    let second: Value = client
        .get_document(TENANT, "a", "b/c")
        .await
        .expect("the second batch's document must exist");
    assert_eq!(second, json!({"n": 2}));
}

#[tokio::test]
async fn batch_get_versions_feed_if_version() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_documents(
        &client,
        "accounts",
        &[("a", json!({"balance": 1})), ("b", json!({"balance": 2}))],
    )
    .await;

    let read = client
        .batch_get_documents::<Value>(
            TENANT,
            &[
                DocumentRef::new("accounts", "a"),
                DocumentRef::new("accounts", "b"),
            ],
        )
        .await
        .expect("the read must succeed");
    let writes: Vec<DocumentInput> = read
        .documents
        .iter()
        .map(|document| {
            DocumentInput::new(
                document.collection.clone(),
                document.id.clone(),
                json!({"balance": 0}),
            )
            .with_if_version(document.version.clone().expect("a 1.1 server reports it"))
        })
        .collect();
    client
        .batch_put_documents(TENANT, writes.clone(), WriteOptions::new())
        .await
        .expect("the versions read are still current");
    let error = client
        .batch_put_documents(TENANT, writes, WriteOptions::new())
        .await
        .expect_err("they are stale now");
    assert!(error.is_version_mismatch(), "got: {error}");
    assert!(error.to_string().contains("docs[0]"), "got: {error}");
}

#[tokio::test]
async fn an_empty_batch_is_refused_before_any_call() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let error = client
        .batch_get_documents::<Value>(TENANT, &[])
        .await
        .expect_err("an empty batch reads nothing");
    assert!(
        matches!(error, RociaDbError::Validation(_)),
        "got: {error:?}"
    );
    let error = client
        .batch_put_documents(TENANT, Vec::new(), WriteOptions::new())
        .await
        .expect_err("an empty batch writes nothing");
    assert!(
        matches!(error, RociaDbError::Validation(_)),
        "got: {error:?}"
    );
    assert!(server.calls_for("BatchGetDoc").is_empty());
    assert!(server.calls_for("BatchPutDoc").is_empty());
}

#[tokio::test]
async fn batch_rpcs_against_rocia_db_1_0_are_unimplemented() {
    let server = FakeServer::start().await;
    server.act_as_rocia_db_1_0();
    let client = server.client().await;
    let error = client
        .batch_get_documents::<Value>(TENANT, &[DocumentRef::new("users", "u1")])
        .await
        .expect_err("a 1.0 server has no BatchGetDoc");
    assert_eq!(error.code(), Some(Code::Unimplemented), "got: {error}");
    let error = client
        .batch_put_documents(
            TENANT,
            vec![DocumentInput::new("users", "u1", json!({}))],
            WriteOptions::new(),
        )
        .await
        .expect_err("a 1.0 server has no BatchPutDoc");
    assert_eq!(error.code(), Some(Code::Unimplemented), "got: {error}");
}

#[derive(Debug, Serialize, Deserialize)]
struct Account {
    balance: i64,
    #[serde(default)]
    applied: Vec<String>,
}

/// The read-modify-write loop *Writing without overwriting* in
/// `docs/documents.md` documents, run for real.
async fn deposit(
    client: &rociadb_sdk::RociaDbClient,
    deposit: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    loop {
        let read = client
            .get_document_versioned::<Account>(TENANT, "accounts", "acc-1")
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
            .put_document(TENANT, "accounts", "acc-1", &account, options)
            .await
        {
            Ok(()) => break,
            Err(error) if error.is_version_mismatch() => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

#[tokio::test]
async fn the_documented_deposit_is_applied_once_when_the_server_lets_its_key_go() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .put_document(
            TENANT,
            "accounts",
            "acc-1",
            &json!({ "balance": 100 }),
            DocumentWriteOptions::new(),
        )
        .await
        .expect("seeding the account must succeed");

    // The write lands, but its answer is an `UNAVAILABLE` and the server
    // keeps no record of its key, as after an abandoned storage write.
    server.land_next_then_fail("PutDoc", Code::Unavailable);
    let first = deposit(&client, "deposit-7f3a").await;
    assert!(first.is_err(), "the first attempt reports the failure");

    // The caller retries the operation, as the error table advises.
    deposit(&client, "deposit-7f3a")
        .await
        .expect("the retry must succeed");

    let account: Account = client
        .get_document(TENANT, "accounts", "acc-1")
        .await
        .expect("the account must read back");
    assert_eq!(account.balance, 110, "the deposit was applied twice");
}

/// `put_document`'s rustdoc: after a conditional write whose node binding
/// failed, a retry of the whole call writes the node only under the same,
/// caller-supplied `request_id`.
#[tokio::test]
async fn a_conditional_bound_write_is_completed_by_a_retry_under_its_own_key() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .put_document(
            TENANT,
            "products",
            "p-1",
            &json!({ "name": "old" }),
            DocumentWriteOptions::new(),
        )
        .await
        .expect("seeding must succeed");
    let version = client
        .get_document_versioned::<Value>(TENANT, "products", "p-1")
        .await
        .expect("read must succeed")
        .version
        .expect("a 1.1 server reports a version");
    let options = || {
        DocumentWriteOptions::new()
            .with_if_version(version.clone())
            .with_node_binding(NodeBinding::new("product", "catalog"))
    };
    let body = json!({ "name": "new" });

    // The document lands; the node write behind it fails.
    server.fail_next("PutNode", 1, Code::Unavailable);
    client
        .put_document(
            TENANT,
            "products",
            "p-1",
            &body,
            options().with_request_id("rename-p-1"),
        )
        .await
        .expect_err("the node write failed");

    // Replayed under a key the SDK generates afresh: judged on the version
    // the first call replaced, and refused before the node.
    let error = client
        .put_document(TENANT, "products", "p-1", &body, options())
        .await
        .expect_err("a generated key makes the replay a new conditional write");
    assert!(error.is_version_mismatch(), "got: {error:?}");
    let missing = client
        .get_node::<Value>(TENANT, "catalog", "product:p-1")
        .await
        .expect_err("the refused replay wrote no node");
    assert!(missing.is_not_found(), "got: {missing:?}");

    // Replayed under the first call's own key: the document write is
    // absorbed, and the node is written.
    client
        .put_document(
            TENANT,
            "products",
            "p-1",
            &body,
            options().with_request_id("rename-p-1"),
        )
        .await
        .expect("a replay under the same key completes the call");
    client
        .get_node::<Value>(TENANT, "catalog", "product:p-1")
        .await
        .expect("the retry wrote the node");
}
