//! Document operations: single-document reads and writes, paginated
//! listings, field search, multi-filter queries, and collection listing.
//!
//! The types this module defines are re-exported at the crate root
//! ([`crate::DocumentWriteOptions`], [`crate::DocumentPage`],
//! [`crate::NodeBinding`], [`crate::DocumentQueryFilter`],
//! [`crate::DocumentQuerySort`], [`crate::DocumentQueryOperator`],
//! [`crate::DocumentQuerySortDirection`]), and the RPCs are inherent methods
//! on [`RociaDbClient`].
use crate::error::JsonResultExt;
use crate::pb::upstream::v1::{
    BatchGetDocRequest, BatchGetDocResponse, BatchPutDocItem, BatchPutDocRequest, DeleteDocRequest,
    DocRef, FindByFieldRequest, GetDocRequest, GetDocResponse, ListCollectionsRequest,
    ListDocRequest, PageResponse, PutDocRequest, PutNodeRequest, QueryDocRequest, QueryFilter,
    QueryOperator, QuerySort, SortDirection, batch_put_doc_item, put_doc_request,
};
use crate::{
    CollectionInfo, DEFAULT_PAGE_SIZE, Page, Result, RociaDbClient, RociaDbError, Versioned,
    WriteCondition, WriteOptions, non_empty, page_request,
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tracing::debug;
use uuid::Uuid;

/// One page of document results, together with the total number of
/// documents matching the request (before pagination). `items` and
/// `next_cursor` follow the same contract as [`Page<T>`].
///
/// The cost of `total_count` is **not** the same across the three methods
/// that produce it, because the server computes it differently for each:
/// - [`RociaDbClient::list_documents`] (`ListDoc`): free — the server keeps
///   a running per-collection counter updated on every write, so reading it
///   costs nothing beyond the listing itself.
/// - [`RociaDbClient::search_documents`] (`FindByField`): a count over the
///   matching field-index entries.
/// - [`RociaDbClient::query_documents`] (`QueryDoc`): expensive — the server
///   only knows the total once it has filtered the *complete* candidate set
///   for the query, so the cost scales with the number of candidates on
///   every single call. Do not call this in a loop expecting a cheap
///   number; fetch it once and cache it if the same query is issued
///   repeatedly.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocumentPage<T> {
    /// The decoded documents on this page, in the order the server returned
    /// them.
    pub items: Vec<T>,
    /// Cursor to pass back to fetch the page after this one, or `None` when
    /// this is the last page.
    pub next_cursor: Option<String>,
    /// Total number of documents matching the request, before pagination.
    /// It describes the same instant as `items` — both are taken from a
    /// single state of the store — but nothing is promised from one call to
    /// the next. See the type-level documentation for what it costs.
    pub total_count: u64,
    /// The id each document is stored under: `ids[i]` names `items[i]`.
    ///
    /// The id lives in the document's key, not in its body, so this is the
    /// only way to learn it for a document whose JSON does not repeat it —
    /// or whose `id` field names something else: `ids` always reports the
    /// key. Pair them with `zip`:
    ///
    /// ```rust,no_run
    /// # use rociadb_sdk::RociaDbBuilder;
    /// # #[tokio::main]
    /// # async fn main() -> rociadb_sdk::Result<()> {
    /// # let client = RociaDbBuilder::new().disable_auth().build().await?;
    /// let page = client
    ///     .list_documents::<serde_json::Value>("tenant-1", "products", None, None)
    ///     .await?;
    /// for (id, document) in page.ids.iter().zip(&page.items) {
    ///     println!("{id}: {document}");
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// **Empty when the server predates rocia-db 1.0.0**, which does not send
    /// them; from 1.0.0 on it always has the length of `items`. Any other
    /// length is refused as [`RociaDbError::Decode`](crate::RociaDbError::Decode),
    /// rather than handed over as a list that would pair documents with the
    /// wrong ids.
    pub ids: Vec<String>,
}

/// A document's graph node binding: the `label` the node id is built from
/// and the `graph` it is written to.
///
/// Set it on [`DocumentWriteOptions::with_node_binding`] to have
/// [`RociaDbClient::put_document`] also upsert the graph node
/// `"{label}:{document_id}"`, carrying `{"collection": .., "id": ..}` as its
/// properties, so the document can be reached by graph traversal.
///
/// The two fields are same-typed and therefore transposable, which is why
/// they travel as one value: `label` without `graph` (or the reverse) is not
/// representable, and the only place a transposition can happen is the
/// single two-argument [`NodeBinding::new`] call — not spread across the
/// arguments of the document write itself.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeBinding {
    /// Label prefixed to the document id to form the graph node id, as
    /// `"{label}:{document_id}"`.
    pub label: String,
    /// Name of the graph the node is written to.
    pub graph: String,
}

impl NodeBinding {
    /// Bind to `label` within `graph`.
    pub fn new(label: impl Into<String>, graph: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            graph: graph.into(),
        }
    }
}

/// Per-call options for [`RociaDbClient::put_document`]: an idempotency key,
/// optionally a [`WriteCondition`], and optionally a graph node to bind the
/// document to.
///
/// See the [idempotency key
/// defaults](WriteOptions#idempotency-key-defaults) for the key generated
/// when `request_id` is left unset, and for why the node binding's own write
/// deliberately reuses it.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DocumentWriteOptions {
    /// Idempotency key for the document write. `None` lets the SDK generate
    /// `put_document:{collection}:<uuid>`.
    pub request_id: Option<String>,
    /// Graph node to upsert alongside the document. `None` writes the
    /// document only.
    pub node_binding: Option<NodeBinding>,
    /// Condition the document write is applied under. `None` replaces
    /// whatever is stored. With a [`node_binding`](Self::node_binding), the
    /// condition applies to the document only: the node write stays
    /// unconditional, and it is not sent at all when the document write is
    /// refused. Retrying a conditional write with a binding needs a
    /// [`request_id`](Self::request_id) of your own: see
    /// [`RociaDbClient::put_document`].
    pub condition: Option<WriteCondition>,
}

impl DocumentWriteOptions {
    /// Options with every field at its default: no caller-supplied
    /// idempotency key and no graph node binding.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the idempotency key for this write; see the [idempotency key
    /// defaults](WriteOptions#idempotency-key-defaults).
    pub fn with_request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }

    /// Also upsert a graph node for this document; see [`NodeBinding`] and
    /// [`RociaDbClient::put_document`] (which documents that the two writes
    /// are not atomic).
    pub fn with_node_binding(mut self, node_binding: NodeBinding) -> Self {
        self.node_binding = Some(node_binding);
        self
    }

    /// Write only if the stored document still has `version`, the one
    /// [`RociaDbClient::get_document_versioned`] returned; otherwise the call
    /// fails with [`is_version_mismatch`](crate::RociaDbError::is_version_mismatch)
    /// and writes nothing. See [`WriteCondition::IfVersion`].
    ///
    /// Replaces [`with_if_absent`](Self::with_if_absent) if both are called:
    /// a write carries one condition at most. **A server older than rocia-db
    /// 1.1.0 ignores the condition and writes anyway.**
    pub fn with_if_version(mut self, version: impl Into<String>) -> Self {
        self.condition = Some(WriteCondition::IfVersion(version.into()));
        self
    }

    /// Write only if no document is stored under the id; otherwise the call
    /// fails with [`is_already_exists`](crate::RociaDbError::is_already_exists)
    /// and writes nothing. See [`WriteCondition::IfAbsent`].
    ///
    /// Replaces [`with_if_version`](Self::with_if_version) if both are called.
    /// **A server older than rocia-db 1.1.0 ignores the condition and writes
    /// anyway**, over a document already there.
    pub fn with_if_absent(mut self) -> Self {
        self.condition = Some(WriteCondition::IfAbsent);
        self
    }
}

/// Supported document query operators exposed by the SDK.
///
/// # Comparisons
///
/// [`Gt`](Self::Gt), [`Gte`](Self::Gte), [`Lt`](Self::Lt) and
/// [`Lte`](Self::Lte) take a single bound, a JSON number or string, and
/// **keep only values of the bound's type**: `Gt 3` matches the numbers above
/// 3 — `5` as well as `5.0` — and never the string `"9"`, a `null`, or a
/// document without the field. A string bound compares byte by byte, which
/// orders ISO 8601 dates written in one format: `Gte "2026-12-06"` with
/// `Lt "2026-12-07"` selects what was stamped on 6 December, UTC. A `null`,
/// boolean, array or object bound is refused with `INVALID_ARGUMENT`; the SDK
/// sends the bound as given and leaves that check to the server.
///
/// Several comparisons on one field narrow to a single range of the server's
/// range index, so a pair of them costs one index read. A comparison on `id`
/// only narrows what another filter selected: on its own it is refused with
/// `INVALID_ARGUMENT`, like a [`Contains`](Self::Contains) term too short to
/// index.
///
/// **After an upgrade from a release without the range index**, the server
/// fills that index for the documents written before it, in the background.
/// Until it has finished, a query whose only indexable filters are
/// comparisons is refused with `UNAVAILABLE`, reason `range_index_building`
/// ([`RociaDbError::reason`](crate::RociaDbError::reason)): retry later, or add
/// an [`Eq`](Self::Eq), [`In`](Self::In) or [`Contains`](Self::Contains)
/// filter, whose candidates the comparison then narrows. A fresh install
/// waits for nothing.
///
/// **That refusal is not the only time the index is incomplete, and the
/// other times are silent.** A release without the range index — rocia-db
/// 1.0 — writes documents without index entries, and once the index has been
/// filled nothing refuses a comparison over them: during a rolling upgrade,
/// as soon as one 1.1 instance has filled it while others still run 1.0, and
/// after a downgrade to 1.0 and back. A comparison on any field but `id`
/// then succeeds and can leave out any document whose current value a 1.0
/// instance wrote after the fill had passed it — with or without another
/// filter beside it — until the
/// server's operator reruns its range index rebuild
/// (`POST /admin/index/rebuild`) once the last 1.0 instance has stopped. It
/// never returns a document that does not match.
///
/// The comparisons need **rocia-db 1.1.0** or later: an older server does not
/// know them and refuses the query with `INVALID_ARGUMENT`.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DocumentQueryOperator {
    /// The field equals the single value given.
    Eq,
    /// The field equals any one of the values given.
    In,
    /// The field contains the single value given as a case-insensitive
    /// substring. A term shorter than three characters is not indexable, and
    /// the server refuses a query in which no filter is indexable with
    /// `INVALID_ARGUMENT` rather than serving it from a full scan — pair a
    /// short term with an [`Eq`](Self::Eq) or [`In`](Self::In) filter on
    /// another field.
    Contains,
    /// The field is greater than the single bound given, a number or a
    /// string; see [Comparisons](Self#comparisons).
    Gt,
    /// The field is greater than or equal to the single bound given; see
    /// [Comparisons](Self#comparisons).
    Gte,
    /// The field is less than the single bound given; see
    /// [Comparisons](Self#comparisons).
    Lt,
    /// The field is less than or equal to the single bound given; see
    /// [Comparisons](Self#comparisons).
    Lte,
}

impl DocumentQueryOperator {
    fn as_proto(self) -> i32 {
        match self {
            Self::Eq => QueryOperator::Eq as i32,
            Self::In => QueryOperator::In as i32,
            Self::Contains => QueryOperator::Contains as i32,
            Self::Gt => QueryOperator::Gt as i32,
            Self::Gte => QueryOperator::Gte as i32,
            Self::Lt => QueryOperator::Lt as i32,
            Self::Lte => QueryOperator::Lte as i32,
        }
    }
}

/// Supported document sort directions exposed by the SDK.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DocumentQuerySortDirection {
    /// Ascending order.
    Asc,
    /// Descending order.
    Desc,
}

impl DocumentQuerySortDirection {
    fn as_proto(self) -> i32 {
        match self {
            Self::Asc => SortDirection::Asc as i32,
            Self::Desc => SortDirection::Desc as i32,
        }
    }
}

/// Filter definition for `QueryDoc`. Every filter of a query is combined
/// with logical AND.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct DocumentQueryFilter {
    /// Name of the document field to compare.
    pub field: String,
    /// How `field` is compared against `values`.
    pub operator: DocumentQueryOperator,
    /// Values to compare against, each serialized to JSON before being sent.
    /// How many the server expects depends on `operator`:
    /// [`Eq`](DocumentQueryOperator::Eq) and
    /// [`Contains`](DocumentQueryOperator::Contains) take one,
    /// [`In`](DocumentQueryOperator::In) takes the set to match, and the four
    /// [comparisons](DocumentQueryOperator#comparisons) take one bound, a
    /// number or a string.
    pub values: Vec<Value>,
}

impl DocumentQueryFilter {
    /// Build a filter on `field`, comparing it against `values` with
    /// `operator`. How many values an operator expects is the server's
    /// contract, not the SDK's: `Eq` takes one, `In` takes the set to match, a
    /// comparison takes one bound.
    pub fn new(
        field: impl Into<String>,
        operator: DocumentQueryOperator,
        values: Vec<Value>,
    ) -> Self {
        Self {
            field: field.into(),
            operator,
            values,
        }
    }
}

/// Sort definition for `QueryDoc`. A query's sort list is applied in the
/// order given, and results are always tie-broken by document id, so the
/// ordering is total and stable across pages.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct DocumentQuerySort {
    /// Name of the document field to sort on.
    pub field: String,
    /// Direction to sort `field` in.
    pub direction: DocumentQuerySortDirection,
}

impl DocumentQuerySort {
    /// Sort on `field` in `direction`.
    pub fn new(field: impl Into<String>, direction: DocumentQuerySortDirection) -> Self {
        Self {
            field: field.into(),
            direction,
        }
    }
}

/// Names one document of a tenant: its collection and its id. Taken by
/// [`RociaDbClient::batch_get_documents`], and returned in
/// [`DocumentBatch::missing`] for each document that read did not find.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DocumentRef {
    /// Collection the document lives in.
    pub collection: String,
    /// Id of the document within `collection`.
    pub id: String,
}

impl DocumentRef {
    /// Name the document `id` of `collection`.
    pub fn new(collection: impl Into<String>, id: impl Into<String>) -> Self {
        Self {
            collection: collection.into(),
            id: id.into(),
        }
    }
}

/// One document to write with [`RociaDbClient::batch_put_documents`]: where it
/// goes, its complete body, and optionally the condition it is written under.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct DocumentInput {
    /// Collection to write the document in. A batch may span several.
    pub collection: String,
    /// Id of the document within `collection`.
    pub id: String,
    /// The document's complete body, which replaces whatever is stored, as
    /// with [`RociaDbClient::put_document`]. Any JSON value is accepted — an
    /// object, an array or a scalar — but the server indexes the top-level
    /// fields of an object only, so a document that is not an object is
    /// matched by no [`RociaDbClient::search_documents`] or
    /// [`RociaDbClient::query_documents`] filter on a field of its body.
    pub value: Value,
    /// Condition this document is written under, judged document by
    /// document; one refusal refuses the whole batch. `None` replaces
    /// whatever is stored.
    pub condition: Option<WriteCondition>,
}

impl DocumentInput {
    /// Write `value` as the document `id` of `collection`, unconditionally.
    pub fn new(collection: impl Into<String>, id: impl Into<String>, value: Value) -> Self {
        Self {
            collection: collection.into(),
            id: id.into(),
            value,
            condition: None,
        }
    }

    /// Write this document only if the stored one still has `version` — the
    /// one [`RociaDbClient::get_document_versioned`] or
    /// [`RociaDbClient::batch_get_documents`] returned. Otherwise the whole
    /// batch is refused with
    /// [`is_version_mismatch`](crate::RociaDbError::is_version_mismatch). See
    /// [`WriteCondition::IfVersion`]; replaces
    /// [`with_if_absent`](Self::with_if_absent) if both are called.
    pub fn with_if_version(mut self, version: impl Into<String>) -> Self {
        self.condition = Some(WriteCondition::IfVersion(version.into()));
        self
    }

    /// Write this document only if none is stored under its id. Otherwise the
    /// whole batch is refused with
    /// [`is_already_exists`](crate::RociaDbError::is_already_exists). See
    /// [`WriteCondition::IfAbsent`]; replaces
    /// [`with_if_version`](Self::with_if_version) if both are called.
    pub fn with_if_absent(mut self) -> Self {
        self.condition = Some(WriteCondition::IfAbsent);
        self
    }
}

/// One document [`RociaDbClient::batch_get_documents`] found.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct BatchDocument<T> {
    /// Collection the document lives in, as asked for.
    pub collection: String,
    /// Id of the document within `collection`, as asked for.
    pub id: String,
    /// The document, decoded into `T`.
    pub value: T,
    /// The document's version, as [`RociaDbClient::get_document_versioned`]
    /// would report it: what [`DocumentInput::with_if_version`] and
    /// [`DocumentWriteOptions::with_if_version`] take.
    pub version: Option<String>,
}

/// What [`RociaDbClient::batch_get_documents`] returns: every document asked
/// for is in exactly one of the two lists, each in the order of the request.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct DocumentBatch<T> {
    /// The documents found, in the order they were asked for.
    pub documents: Vec<BatchDocument<T>>,
    /// The documents not found, in the order they were asked for. An absent
    /// document is not an error.
    pub missing: Vec<DocumentRef>,
}

/// Build the `BatchGetDoc` request, refusing an empty batch before any call:
/// the server would refuse it too, after a round trip.
fn build_batch_get_doc_request(
    tenant_id: &str,
    documents: &[DocumentRef],
) -> Result<BatchGetDocRequest> {
    if documents.is_empty() {
        return Err(RociaDbError::validation(
            "a batch read needs at least one document",
        ));
    }
    Ok(BatchGetDocRequest {
        tenant_id: tenant_id.to_string(),
        docs: documents
            .iter()
            .map(|document| DocRef {
                collection: document.collection.clone(),
                id: document.id.clone(),
            })
            .collect(),
    })
}

/// Build the `BatchPutDoc` request: every item in the caller's order, each
/// value encoded and each condition converted, before anything is sent. An
/// empty batch, or an empty `if_version` (named `documents[i]`), is a
/// validation error. `request_id` defaults to `batch_put_documents:<uuid>`.
fn build_batch_put_doc_request(
    tenant_id: &str,
    documents: Vec<DocumentInput>,
    request_id: Option<String>,
) -> Result<BatchPutDocRequest> {
    if documents.is_empty() {
        return Err(RociaDbError::validation(
            "a batch write needs at least one document",
        ));
    }
    let docs = documents
        .into_iter()
        .enumerate()
        .map(|(index, document)| {
            let condition = document
                .condition
                .map(|condition| {
                    condition.into_wire(
                        &format!("documents[{index}].if_version"),
                        batch_put_doc_item::Condition::IfVersion,
                        batch_put_doc_item::Condition::IfAbsent,
                    )
                })
                .transpose()?;
            let json = serde_json::to_vec(&document.value).encode_context("document json")?;
            Ok(BatchPutDocItem {
                collection: document.collection,
                id: document.id,
                json,
                condition,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(BatchPutDocRequest {
        tenant_id: tenant_id.to_string(),
        docs,
        request_id: request_id.unwrap_or_else(|| format!("batch_put_documents:{}", Uuid::new_v4())),
    })
}

/// Decode a `BatchGetDoc` response into `T`, failing on the first document
/// that does not decode and naming its position among the documents found.
fn decode_document_batch<T: DeserializeOwned>(
    response: BatchGetDocResponse,
) -> std::result::Result<DocumentBatch<T>, serde_json::Error> {
    let documents = response
        .documents
        .into_iter()
        .enumerate()
        .map(|(index, document)| {
            let value = serde_json::from_slice::<T>(&document.json).map_err(|error| {
                <serde_json::Error as serde::de::Error>::custom(format!(
                    "documents[{index}]: {error}"
                ))
            })?;
            Ok(BatchDocument {
                collection: document.collection,
                id: document.id,
                value,
                version: non_empty(document.version),
            })
        })
        .collect::<std::result::Result<Vec<_>, serde_json::Error>>()?;
    Ok(DocumentBatch {
        documents,
        missing: response
            .missing
            .into_iter()
            .map(|missing| DocumentRef::new(missing.collection, missing.id))
            .collect(),
    })
}

/// Default idempotency key for the `PutDoc` write issued by
/// [`RociaDbClient::put_document`] when
/// [`DocumentWriteOptions::request_id`] is unset. Pulled out as a pure,
/// network-free function — the same reason [`build_put_doc_request`] is — so
/// the exact default prefix (`put_document:{collection}:<uuid>`) is
/// unit-testable without a live client or a network call.
fn default_document_request_id(collection: &str) -> String {
    format!("put_document:{collection}:{}", Uuid::new_v4())
}

/// Default idempotency key for the `DeleteDoc` call issued by
/// [`RociaDbClient::delete_document`] when [`WriteOptions::request_id`] is
/// unset. Same rationale as [`default_document_request_id`].
fn default_delete_document_request_id(collection: &str) -> String {
    format!("delete_document:{collection}:{}", Uuid::new_v4())
}

/// Build the `PutDocRequest` for one document write, encoding `value` as
/// JSON. Pulled out as a pure, network-free function — the same reason
/// [`crate::graph::build_put_node_request`] exists for a node write — so the
/// request's field mapping and the JSON-encode failure path are both
/// unit-testable without a live client: `collection` and `document_id` are
/// both `&str` going into two same-typed `String` fields, so a future edit
/// that swapped their assignments would still type-check and compile clean
/// while silently sending every write to the wrong collection.
fn build_put_doc_request<T: Serialize + ?Sized>(
    tenant_id: &str,
    collection: &str,
    document_id: &str,
    value: &T,
    request_id: String,
    condition: Option<WriteCondition>,
) -> Result<PutDocRequest> {
    let condition = condition
        .map(|condition| {
            condition.into_wire(
                "if_version",
                put_doc_request::Condition::IfVersion,
                put_doc_request::Condition::IfAbsent,
            )
        })
        .transpose()?;
    let json = serde_json::to_vec(value).encode_context("document json")?;
    Ok(PutDocRequest {
        tenant_id: tenant_id.to_string(),
        collection: collection.to_string(),
        id: document_id.to_string(),
        json,
        request_id,
        condition,
    })
}

/// Build the `DeleteDocRequest` for one document delete. Same rationale as
/// [`build_put_doc_request`]: pulling the field mapping out into its own
/// pure function makes it unit-testable on its own, which is what catches a
/// future edit that mixed up `collection` and `document_id` — both
/// same-typed `String` fields here too — before it ever reaches a live
/// server.
fn build_delete_doc_request(
    tenant_id: &str,
    collection: &str,
    document_id: &str,
    request_id: String,
) -> DeleteDocRequest {
    DeleteDocRequest {
        tenant_id: tenant_id.to_string(),
        collection: collection.to_string(),
        id: document_id.to_string(),
        request_id,
    }
}

/// Build the `PutNodeRequest` for the graph node a
/// [`NodeBinding`] asks [`RociaDbClient::put_document`] to write alongside
/// the document: node id `"{label}:{document_id}"` in `binding.graph`,
/// carrying `{"collection": .., "id": ..}` as its properties.
///
/// Pure and network-free for the same reason [`build_put_doc_request`] is:
/// the node id is assembled from two `&str`s and the payload names the same
/// two values again, so this is where a transposition or a renamed JSON key
/// can be caught by a test instead of by a traversal that silently finds
/// nothing.
fn build_node_binding_request(
    tenant_id: &str,
    collection: &str,
    document_id: &str,
    binding: &NodeBinding,
    request_id: String,
) -> Result<PutNodeRequest> {
    let json = serde_json::to_vec(&json!({
        "collection": collection,
        "id": document_id,
    }))
    .encode_context("node json")?;
    Ok(PutNodeRequest {
        tenant_id: tenant_id.to_string(),
        graph: binding.graph.clone(),
        node_id: format!("{}:{}", binding.label, document_id),
        json,
        request_id,
        condition: None,
    })
}

/// Decode one page of raw per-item JSON payloads into `T`, map the page's
/// cursor with [`non_empty`], and check that `ids` pairs with the items (see
/// [`DocumentPage::ids`]). Shared by
/// [`RociaDbClient::list_documents`], [`RociaDbClient::search_documents`]
/// and [`RociaDbClient::query_documents`] — the three RPCs whose response
/// shape is "a list of JSON blobs, their ids, a total and an optional
/// `PageResponse`" — so
/// the extraction rule is defined, and unit-tested, in exactly one place
/// against a synthetic response instead of being copy-pasted three times
/// and only ever exercised through a live gRPC call.
///
/// Decoding still stops at the first bad item: `collect` short-circuits, so
/// a caller never receives a partial page alongside an error. What changes
/// is the diagnostic — the returned `serde_json::Error`'s message is
/// rewritten to lead with `"item <index>: "`, naming the zero-based
/// position of the offending item within the page, because a page can hold
/// dozens of items and "one of them failed to parse" leaves the caller
/// nothing to act on.
fn decode_document_page<T>(
    json: Vec<Vec<u8>>,
    ids: Vec<String>,
    page: Option<PageResponse>,
    total_count: u64,
) -> std::result::Result<DocumentPage<T>, serde_json::Error>
where
    T: DeserializeOwned,
{
    if !ids.is_empty() && ids.len() != json.len() {
        return Err(<serde_json::Error as serde::de::Error>::custom(format!(
            "the server returned {} ids for {} documents",
            ids.len(),
            json.len()
        )));
    }
    let items = json
        .into_iter()
        .enumerate()
        .map(|(index, data)| {
            serde_json::from_slice::<T>(&data).map_err(|error| {
                <serde_json::Error as serde::de::Error>::custom(format!("item {index}: {error}"))
            })
        })
        .collect::<std::result::Result<Vec<T>, serde_json::Error>>()?;
    Ok(DocumentPage {
        items,
        next_cursor: page.and_then(|page| non_empty(page.next_cursor)),
        total_count,
        ids,
    })
}

impl RociaDbClient {
    /// Create or replace one document, and optionally bind a graph node to
    /// it.
    ///
    /// This is a **complete replacement, not a partial merge**: `value`
    /// becomes the document's entire body. Writing an object that leaves
    /// out fields the current version has does not preserve them — it
    /// deletes them, the same way writing a shorter file over a longer one
    /// truncates what used to follow. The server has no merge or patch
    /// operation to fall back on: if you only meant to update part of a
    /// document, read the existing one first with
    /// [`RociaDbClient::get_document`], apply your change to the decoded
    /// value, and write the complete result back here — with
    /// [`DocumentWriteOptions::with_if_version`], so that a change someone
    /// else made in between is refused rather than erased (see *Writing without
    /// overwriting* in `docs/documents.md`).
    ///
    /// With [`DocumentWriteOptions::with_node_binding`], this also upserts
    /// the graph node `"{label}:{document_id}"` in the binding's graph,
    /// carrying `{"collection": .., "id": ..}` as its properties. That
    /// second write **is not atomic** with the first: the document is
    /// written first and the node second, so if the node write fails the
    /// document is left in place without its binding. Callers that need
    /// both or neither must handle that themselves — by retrying the whole
    /// call, or by treating a document without its expected node as needing
    /// repair. The two writes share one idempotency key, so a retry under
    /// the **same** key absorbs the document write that landed and writes
    /// the node. That takes a `request_id` you set yourself: a generated key
    /// is new on every call, so with a
    /// [`condition`](DocumentWriteOptions::condition) the retried document
    /// write is judged afresh against a version it has itself replaced, and
    /// refused — the node still unwritten. Without a condition, a retry under
    /// a new key rewrites the same document and then the node, which is
    /// harmless. Even under the same key, the server can let the key of a
    /// write that landed go (see [`WriteCondition`]): a conditional retry
    /// refused with `version_mismatch` after a failed node write is
    /// ambiguous, so read the document back to tell whether yours landed.
    ///
    /// See the [idempotency key
    /// defaults](WriteOptions#idempotency-key-defaults) for the key used
    /// when [`DocumentWriteOptions::request_id`] is unset.
    pub async fn put_document<T: Serialize + ?Sized>(
        &self,
        tenant_id: &str,
        collection: &str,
        document_id: &str,
        value: &T,
        options: DocumentWriteOptions,
    ) -> Result<()> {
        let request_id = options
            .request_id
            .unwrap_or_else(|| default_document_request_id(collection));
        // The node request is built before the document is written so that
        // a failure to encode either payload happens before anything is
        // sent, and so the node write can take its clone of `request_id`
        // before the document request consumes it. Reusing the one key
        // across both writes is deliberate: the server's dedup scope
        // includes the operation, so the `PutDoc` and `PutNode` markers
        // cannot collide, and replaying the whole call under the same
        // caller-supplied key stays idempotent.
        let node_request = options
            .node_binding
            .as_ref()
            .map(|binding| {
                build_node_binding_request(
                    tenant_id,
                    collection,
                    document_id,
                    binding,
                    request_id.clone(),
                )
            })
            .transpose()?;
        let request = build_put_doc_request(
            tenant_id,
            collection,
            document_id,
            value,
            request_id,
            options.condition,
        )?;

        debug!(
            tenant_id = tenant_id,
            collection = collection,
            document_id = document_id,
            has_node_binding = node_request.is_some(),
            conditional = request.condition.is_some(),
            "upserting document"
        );
        self.unary("failed to upsert document", request, |request| {
            let mut upstream = self.upstream_document.clone();
            async move { upstream.put_doc(request).await }
        })
        .await?;

        if let Some(node_request) = node_request {
            debug!(
                tenant_id = tenant_id,
                collection = collection,
                document_id = document_id,
                graph = %node_request.graph,
                node_id = %node_request.node_id,
                "upserting graph node binding for document"
            );
            self.unary(
                "failed to upsert graph node binding",
                node_request,
                |request| {
                    let mut upstream = self.upstream_graph.clone();
                    async move { upstream.put_node(request).await }
                },
            )
            .await?;
        }
        Ok(())
    }

    /// Fetch a single document by id and decode its JSON payload into `T`
    /// (`GetDoc`).
    ///
    /// Unlike [`search_documents`](Self::search_documents),
    /// [`list_documents`](Self::list_documents) and
    /// [`query_documents`](Self::query_documents), this returns the value
    /// directly rather than a [`DocumentPage`]: there is nothing to paginate
    /// when fetching by id. An unknown `document_id` is `NOT_FOUND`.
    pub async fn get_document<T>(
        &self,
        tenant_id: &str,
        collection: &str,
        document_id: &str,
    ) -> Result<T>
    where
        T: DeserializeOwned,
    {
        debug!(
            tenant_id = tenant_id,
            collection = collection,
            document_id = document_id,
            "loading document"
        );
        let response = self.get_doc(tenant_id, collection, document_id).await?;
        serde_json::from_slice::<T>(&response.json).decode_context("document")
    }

    /// Fetch a single document like [`get_document`](Self::get_document), and
    /// the version the server reports for it.
    ///
    /// The version is what [`DocumentWriteOptions::with_if_version`] takes:
    /// read, change the value, and write it back only if nobody wrote the
    /// document in between. It fingerprints the stored content, so two
    /// documents with the same content have the same version; compare it for
    /// equality only. It is `None` from a server older than rocia-db 1.1.0,
    /// which does not report one — and ignores write conditions. Either way
    /// it describes the instance that answered the read: during a rolling
    /// upgrade, a version read from a 1.1 instance does not stop the write
    /// that follows from reaching an older one, which writes anyway; see
    /// [`WriteCondition`]. Same call, same errors as
    /// [`get_document`](Self::get_document): an unknown `document_id` is
    /// `NOT_FOUND`.
    ///
    /// The listings report no version: read the document to rewrite through
    /// this method.
    pub async fn get_document_versioned<T>(
        &self,
        tenant_id: &str,
        collection: &str,
        document_id: &str,
    ) -> Result<Versioned<T>>
    where
        T: DeserializeOwned,
    {
        debug!(
            tenant_id = tenant_id,
            collection = collection,
            document_id = document_id,
            "loading document with its version"
        );
        let response = self.get_doc(tenant_id, collection, document_id).await?;
        let value = serde_json::from_slice::<T>(&response.json).decode_context("document")?;
        Ok(Versioned {
            value,
            version: non_empty(response.version),
        })
    }

    /// The one `GetDoc` call behind [`get_document`](Self::get_document) and
    /// [`get_document_versioned`](Self::get_document_versioned).
    async fn get_doc(
        &self,
        tenant_id: &str,
        collection: &str,
        document_id: &str,
    ) -> Result<GetDocResponse> {
        let request = GetDocRequest {
            tenant_id: tenant_id.to_string(),
            collection: collection.to_string(),
            id: document_id.to_string(),
        };
        self.unary("failed to load document", request, |request| {
            let mut upstream = self.upstream_document.clone();
            async move { upstream.get_doc(request).await }
        })
        .await
    }

    /// Read several documents of one tenant in one call, from one or several
    /// collections (`BatchGetDoc`).
    ///
    /// Every document asked for comes back in exactly one of
    /// [`DocumentBatch::documents`] and [`DocumentBatch::missing`], each in the
    /// order of `documents`. **An absent document is not an error**: the call
    /// succeeds however many are missing. Each found document carries the
    /// version [`get_document_versioned`](Self::get_document_versioned) would
    /// report, ready for a [`DocumentInput::with_if_version`].
    ///
    /// All of them are read **on one state of the storage**: no write is seen
    /// half done, and the documents a [`batch_put_documents`](Self::batch_put_documents)
    /// wrote together come back together or not at all. For that reason the
    /// server's document cache is neither read nor filled: every batch goes to
    /// storage.
    ///
    /// An empty `documents` is a [`RociaDbError::Validation`], raised before
    /// any call. The server refuses with `INVALID_ARGUMENT` a batch over its
    /// `limits.max_batch_docs` (100 by default), an invalid collection or id —
    /// the message names `docs[i].collection` or `docs[i].id` — and a document
    /// named twice, whose second occurrence the message names as `docs[i]`. A
    /// document that does not decode into `T` fails the whole call with
    /// [`RociaDbError::Decode`], naming its position among the documents found.
    ///
    /// **The response holds every document found**, so it can reach a hundred
    /// times the size of one document. A response over the client's
    /// [`max_decoding_message_size`](crate::RociaDbBuilder::max_decoding_message_size)
    /// (4 MiB unless the builder set it) fails the whole call with a
    /// [`RociaDbError::Status`] of code `OUT_OF_RANGE` and no
    /// [`reason`](RociaDbError::reason), and none of the documents is
    /// returned: ask for fewer per call, or raise the ceiling. On the server's
    /// TiKV backend, a batch whose documents add up to more than 4 MiB can
    /// fail with `INTERNAL`.
    ///
    /// Needs rocia-db 1.1.0 or later: an older server does not have the RPC and
    /// answers `UNIMPLEMENTED`.
    pub async fn batch_get_documents<T: DeserializeOwned>(
        &self,
        tenant_id: &str,
        documents: &[DocumentRef],
    ) -> Result<DocumentBatch<T>> {
        let request = build_batch_get_doc_request(tenant_id, documents)?;
        debug!(
            tenant_id = tenant_id,
            document_count = documents.len(),
            "loading documents batch"
        );
        let response = self
            .unary("failed to load documents batch", request, |request| {
                let mut upstream = self.upstream_document.clone();
                async move { upstream.batch_get_doc(request).await }
            })
            .await?;
        decode_document_batch(response).decode_context("batch documents")
    }

    /// Write several documents of one tenant **all or nothing**, in one call
    /// (`BatchPutDoc`).
    ///
    /// Each document follows the rules of a
    /// [`put_document`](Self::put_document) — a complete replacement, indexes
    /// recomputed, an optional [`WriteCondition`] — but the batch is written in
    /// one transaction: either every document is written, or none is. **One
    /// refusal refuses the whole batch** — a condition that fails, an invalid
    /// JSON body, the storage quota — and the server's message names the
    /// document by its rank, as in `docs[3]: if_version does not match the
    /// stored version: …`, with the code and reason that document's
    /// `put_document` alone would have had (`FAILED_PRECONDITION` /
    /// `version_mismatch`, `ALREADY_EXISTS`, `INVALID_ARGUMENT`…). Fix that
    /// document, or drop it, and send the batch again. A reader never sees the
    /// batch half written through [`batch_get_documents`](Self::batch_get_documents);
    /// two separate [`get_document`](Self::get_document) calls are two reads,
    /// and can fall on either side of it.
    ///
    /// Unlike [`put_nodes`](crate::RociaDbClient::put_nodes) and
    /// [`add_edges`](crate::RociaDbClient::add_edges), which send one call per
    /// item, this is one RPC, so it is atomic, and it binds no graph node.
    ///
    /// **The one `request_id` covers the batch**, and its target is the ordered
    /// list of documents: the same list sent again under the same key is
    /// absorbed as a replay, while the same key over another list writes. A
    /// refused batch does not use up its key. See the [idempotency key
    /// defaults](WriteOptions#idempotency-key-defaults) for the key used when
    /// [`WriteOptions::request_id`] is unset.
    ///
    /// An empty `documents`, or an empty `if_version` on any of them, is a
    /// [`RociaDbError::Validation`] raised before any call; the latter names
    /// the document as `documents[i]`. The server's limits are its own, all
    /// refused with `INVALID_ARGUMENT` before anything is written: at most
    /// `limits.max_batch_docs` documents (100 by default), each body at most
    /// `limits.max_doc_bytes`, all of them together at most
    /// `limits.max_batch_bytes` (8 MiB by default), and no document named
    /// twice — except a request larger than the server decodes at all, which
    /// its tonic refuses before the handler with an `OUT_OF_RANGE` that has no
    /// [`reason`](RociaDbError::reason) (see
    /// [`max_decoding_message_size`](crate::RociaDbBuilder::max_decoding_message_size)).
    /// The storage quota is judged on the batch as a whole. On the TiKV
    /// backend, a batch over 4 MiB can fail with `INTERNAL`.
    ///
    /// Needs rocia-db 1.1.0 or later: an older server does not have the RPC and
    /// answers `UNIMPLEMENTED`; write the documents one
    /// [`put_document`](Self::put_document) at a time there.
    pub async fn batch_put_documents(
        &self,
        tenant_id: &str,
        documents: Vec<DocumentInput>,
        options: WriteOptions,
    ) -> Result<()> {
        let request = build_batch_put_doc_request(tenant_id, documents, options.request_id)?;
        debug!(
            tenant_id = tenant_id,
            document_count = request.docs.len(),
            "writing documents batch"
        );
        self.unary("failed to write documents batch", request, |request| {
            let mut upstream = self.upstream_document.clone();
            async move { upstream.batch_put_doc(request).await }
        })
        .await?;
        Ok(())
    }

    /// Delete one document.
    ///
    /// **Idempotent**: deleting a `document_id` that does not exist
    /// succeeds rather than returning `NOT_FOUND`, and deleting the same
    /// document a second time succeeds too — exactly like
    /// [`RociaDbClient::delete_edge`] and [`RociaDbClient::delete_file`].
    /// The cost of that is real: a caller that got `collection` or
    /// `document_id` wrong is not told so. Read the document first, with
    /// [`RociaDbClient::get_document`], when you need to know whether it
    /// was there.
    ///
    /// See the [idempotency key
    /// defaults](WriteOptions#idempotency-key-defaults) for the key used
    /// when [`WriteOptions::request_id`] is unset.
    pub async fn delete_document(
        &self,
        tenant_id: &str,
        collection: &str,
        document_id: &str,
        options: WriteOptions,
    ) -> Result<()> {
        debug!(
            tenant_id = tenant_id,
            collection = collection,
            document_id = document_id,
            "deleting document"
        );
        let request_id = options
            .request_id
            .unwrap_or_else(|| default_delete_document_request_id(collection));
        let request = build_delete_doc_request(tenant_id, collection, document_id, request_id);
        self.unary("failed to delete document", request, |request| {
            let mut upstream = self.upstream_document.clone();
            async move { upstream.delete_doc(request).await }
        })
        .await?;
        Ok(())
    }

    /// Return one paginated page of every document in `collection`
    /// (`ListDoc`).
    ///
    /// `total_count` on the returned [`DocumentPage`] is **free**: the
    /// server keeps a running per-collection counter updated on every
    /// write, so reading it costs nothing beyond the listing itself — see
    /// [`DocumentPage`] for how this compares to
    /// [`RociaDbClient::search_documents`] and
    /// [`RociaDbClient::query_documents`].
    pub async fn list_documents<T>(
        &self,
        tenant_id: &str,
        collection: &str,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<DocumentPage<T>>
    where
        T: DeserializeOwned,
    {
        debug!(
            tenant_id = tenant_id,
            collection = collection,
            limit = limit.unwrap_or(DEFAULT_PAGE_SIZE),
            cursor = cursor.unwrap_or(""),
            "listing documents"
        );
        let request = ListDocRequest {
            tenant_id: tenant_id.to_string(),
            collection: collection.to_string(),
            page: page_request(limit, cursor)?,
        };
        let response = self
            .unary("failed to list documents", request, |request| {
                let mut upstream = self.upstream_document.clone();
                async move { upstream.list_doc(request).await }
            })
            .await?;
        decode_document_page::<T>(
            response.json,
            response.ids,
            response.page,
            response.total_count,
        )
        .decode_context("listed documents")
    }

    /// Find documents whose `search_field` equals `value` (`FindByField`).
    ///
    /// `T` is the type each document is decoded into and `V` the type of the
    /// value searched for — any `Serialize` value, `&str` included, which is
    /// serialized to JSON and compared against the field index.
    ///
    /// `total_count` on the returned [`DocumentPage`] is a count over the
    /// matching field-index entries — see [`DocumentPage`] for how this
    /// compares to [`RociaDbClient::list_documents`] and
    /// [`RociaDbClient::query_documents`].
    pub async fn search_documents<T, V>(
        &self,
        tenant_id: &str,
        collection: &str,
        search_field: &str,
        value: &V,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<DocumentPage<T>>
    where
        T: DeserializeOwned,
        V: Serialize + ?Sized,
    {
        debug!(
            tenant_id = tenant_id,
            collection = collection,
            search_field = search_field,
            limit = limit.unwrap_or(DEFAULT_PAGE_SIZE),
            cursor = cursor.unwrap_or(""),
            "searching documents by field"
        );
        let request = FindByFieldRequest {
            tenant_id: tenant_id.to_string(),
            collection: collection.to_string(),
            field: search_field.to_string(),
            value_json: serde_json::to_vec(value).encode_context("search value")?,
            page: page_request(limit, cursor)?,
        };
        let response = self
            .unary("failed to search documents", request, |request| {
                let mut upstream = self.upstream_document.clone();
                async move { upstream.find_by_field(request).await }
            })
            .await?;
        decode_document_page::<T>(
            response.json,
            response.ids,
            response.page,
            response.total_count,
        )
        .decode_context("search results")
    }

    /// Execute a paginated multi-filter document query.
    ///
    /// The underlying server applies filters with logical AND and uses the
    /// provided sort list in order. The returned `next_cursor` is an opaque
    /// server cursor that should be fed back unchanged.
    ///
    /// `total_count` on the returned [`DocumentPage`] is **expensive**: the
    /// server only knows it after filtering the complete candidate set for
    /// the query, so the cost scales with the number of candidates on every
    /// call — never call this in a loop just to get a count; see
    /// [`DocumentPage`] for the full comparison with
    /// [`RociaDbClient::list_documents`] and
    /// [`RociaDbClient::search_documents`].
    pub async fn query_documents<T>(
        &self,
        tenant_id: &str,
        collection: &str,
        filters: &[DocumentQueryFilter],
        sort: &[DocumentQuerySort],
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<DocumentPage<T>>
    where
        T: DeserializeOwned,
    {
        debug!(
            tenant_id = tenant_id,
            collection = collection,
            filter_count = filters.len(),
            sort_count = sort.len(),
            limit = limit.unwrap_or(DEFAULT_PAGE_SIZE),
            cursor = cursor.unwrap_or(""),
            "querying documents"
        );
        let request = QueryDocRequest {
            tenant_id: tenant_id.to_string(),
            collection: collection.to_string(),
            filters: build_query_filters(filters)?,
            sort: sort
                .iter()
                .map(|sort| QuerySort {
                    field: sort.field.clone(),
                    direction: sort.direction.as_proto(),
                })
                .collect(),
            page: page_request(limit, cursor)?,
        };
        let response = self
            .unary("failed to query documents", request, |request| {
                let mut upstream = self.upstream_document.clone();
                async move { upstream.query_doc(request).await }
            })
            .await?;
        decode_document_page::<T>(
            response.json,
            response.ids,
            response.page,
            response.total_count,
        )
        .decode_context("queried documents")
    }

    /// List the document collections holding at least one document. Each
    /// [`CollectionInfo`] carries its document count.
    pub async fn list_collections(
        &self,
        tenant_id: &str,
        limit: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Page<CollectionInfo>> {
        debug!(
            tenant_id = tenant_id,
            limit = limit.unwrap_or(DEFAULT_PAGE_SIZE),
            cursor = cursor.unwrap_or(""),
            "listing collections"
        );
        let request = ListCollectionsRequest {
            tenant_id: tenant_id.to_string(),
            page: page_request(limit, cursor)?,
        };
        let response = self
            .unary("failed to list collections", request, |request| {
                let mut upstream = self.upstream_document.clone();
                async move { upstream.list_collections(request).await }
            })
            .await?;
        Ok(Page {
            items: response.collections,
            next_cursor: response.page.and_then(|page| non_empty(page.next_cursor)),
        })
    }
}

/// Encode every [`DocumentQueryFilter`]'s values as JSON and map the SDK's
/// operator enum onto its protobuf constant. Pulled out of
/// [`RociaDbClient::query_documents`] so the encode failure path is a plain
/// `?` there rather than a nested `collect` over two fallible levels.
fn build_query_filters(filters: &[DocumentQueryFilter]) -> Result<Vec<QueryFilter>> {
    filters
        .iter()
        .map(|filter| {
            Ok(QueryFilter {
                field: filter.field.clone(),
                operator: filter.operator.as_proto(),
                values_json: filter
                    .values
                    .iter()
                    .map(serde_json::to_vec)
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .encode_context("query filter value")?,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{DocumentInput, build_batch_get_doc_request, build_batch_put_doc_request};
    use super::{
        DocumentPage, DocumentQueryFilter, DocumentQueryOperator, DocumentQuerySort,
        DocumentQuerySortDirection, DocumentWriteOptions, NodeBinding, build_delete_doc_request,
        build_node_binding_request, build_put_doc_request, build_query_filters,
        decode_document_page, default_delete_document_request_id, default_document_request_id,
    };
    use crate::pb::upstream::v1::{
        PageResponse, QueryOperator, SortDirection, batch_put_doc_item, put_doc_request,
    };
    use crate::{RociaDbError, WriteCondition};
    use serde_json::json;

    fn put_doc_with(
        condition: Option<WriteCondition>,
    ) -> crate::Result<crate::pb::upstream::v1::PutDocRequest> {
        build_put_doc_request(
            "tenant-1",
            "products",
            "sku-1",
            &json!({"name": "widget"}),
            "req-1".to_string(),
            condition,
        )
    }

    #[test]
    fn if_version_and_if_absent_map_to_the_condition_oneof() {
        assert_eq!(put_doc_with(None).expect("valid").condition, None);
        assert_eq!(
            put_doc_with(Some(WriteCondition::IfVersion("v1".to_string())))
                .expect("valid")
                .condition,
            Some(put_doc_request::Condition::IfVersion("v1".to_string()))
        );
        assert_eq!(
            put_doc_with(Some(WriteCondition::IfAbsent))
                .expect("valid")
                .condition,
            Some(put_doc_request::Condition::IfAbsent(true))
        );
    }

    #[test]
    fn an_empty_batch_is_a_validation_error() {
        let error = build_batch_get_doc_request("tenant-1", &[])
            .expect_err("an empty read batch is refused before any call");
        assert!(
            matches!(error, RociaDbError::Validation(_)),
            "got: {error:?}"
        );
        let error = build_batch_put_doc_request("tenant-1", Vec::new(), None)
            .expect_err("an empty write batch is refused before any call");
        assert!(
            matches!(error, RociaDbError::Validation(_)),
            "got: {error:?}"
        );
    }

    #[test]
    fn an_empty_if_version_in_a_batch_names_its_index() {
        let error = build_batch_put_doc_request(
            "tenant-1",
            vec![
                DocumentInput::new("a", "1", json!({})).with_if_version("v1"),
                DocumentInput::new("a", "2", json!({})).with_if_version(""),
            ],
            None,
        )
        .expect_err("an empty version is refused before any call");
        assert!(
            matches!(error, RociaDbError::Validation(_)),
            "got: {error:?}"
        );
        assert!(
            error.to_string().contains("documents[1]"),
            "the error must name the item, got: {error}"
        );
    }

    #[test]
    fn batch_put_default_request_id_has_the_batch_put_documents_prefix() {
        let request = build_batch_put_doc_request(
            "tenant-1",
            vec![DocumentInput::new("a", "1", json!({}))],
            None,
        )
        .expect("valid");
        let uuid = request
            .request_id
            .strip_prefix("batch_put_documents:")
            .unwrap_or_else(|| panic!("got {:?}", request.request_id));
        assert!(
            uuid::Uuid::parse_str(uuid).is_ok(),
            "got {:?}",
            request.request_id
        );
        let given = build_batch_put_doc_request(
            "tenant-1",
            vec![DocumentInput::new("a", "1", json!({}))],
            Some("import-42".to_string()),
        )
        .expect("valid");
        assert_eq!(given.request_id, "import-42");
    }

    #[test]
    fn batch_put_maps_every_item_in_order() {
        let request = build_batch_put_doc_request(
            "tenant-1",
            vec![
                DocumentInput::new("users", "u1", json!({"n": 1})).with_if_absent(),
                DocumentInput::new("orders", "o1", json!({"n": 2})).with_if_version("v1"),
                DocumentInput::new("users", "u2", json!({"n": 3})),
            ],
            None,
        )
        .expect("valid");
        assert_eq!(request.tenant_id, "tenant-1");
        let items: Vec<(&str, &str, Option<batch_put_doc_item::Condition>)> = request
            .docs
            .iter()
            .map(|item| {
                (
                    item.collection.as_str(),
                    item.id.as_str(),
                    item.condition.clone(),
                )
            })
            .collect();
        assert_eq!(
            items,
            vec![
                (
                    "users",
                    "u1",
                    Some(batch_put_doc_item::Condition::IfAbsent(true))
                ),
                (
                    "orders",
                    "o1",
                    Some(batch_put_doc_item::Condition::IfVersion("v1".to_string()))
                ),
                ("users", "u2", None),
            ]
        );
        assert_eq!(
            request.docs[1].json,
            serde_json::to_vec(&json!({"n": 2})).expect("encode")
        );
    }

    #[test]
    fn batch_put_sends_a_body_that_is_not_an_object_as_is() {
        // The server takes any JSON value as a document body and indexes an
        // object's fields only; the client must not narrow what it accepts.
        let bodies = [json!([1, 2]), json!("text"), json!(42)];
        let request = build_batch_put_doc_request(
            "tenant-1",
            bodies
                .iter()
                .enumerate()
                .map(|(index, body)| DocumentInput::new("a", index.to_string(), body.clone()))
                .collect(),
            None,
        )
        .expect("a body that is not an object is not refused client-side");
        assert_eq!(request.docs.len(), bodies.len());
        for (item, body) in request.docs.iter().zip(&bodies) {
            assert_eq!(item.json, serde_json::to_vec(body).expect("encode"));
        }
    }

    #[test]
    fn the_last_condition_setter_wins() {
        assert_eq!(
            DocumentWriteOptions::new()
                .with_if_absent()
                .with_if_version("v1")
                .condition,
            Some(WriteCondition::IfVersion("v1".to_string()))
        );
        assert_eq!(
            DocumentWriteOptions::new()
                .with_if_version("v1")
                .with_if_absent()
                .condition,
            Some(WriteCondition::IfAbsent)
        );
        assert_eq!(DocumentWriteOptions::new().condition, None);
    }

    #[test]
    fn an_empty_if_version_is_a_validation_error() {
        let error = put_doc_with(Some(WriteCondition::IfVersion(String::new())))
            .expect_err("an empty version can only come from a server that sends none");
        assert!(
            matches!(error, RociaDbError::Validation(_)),
            "got: {error:?}"
        );
        assert!(error.to_string().contains("if_version"), "got: {error}");
    }

    #[test]
    fn document_write_options_default_to_no_request_id_and_no_binding() {
        let options = DocumentWriteOptions::new();
        assert_eq!(options, DocumentWriteOptions::default());
        assert!(options.request_id.is_none());
        assert!(options.node_binding.is_none());
    }

    #[test]
    fn document_write_options_setters_are_chainable_and_readable() {
        let options = DocumentWriteOptions::new()
            .with_request_id("retry-1")
            .with_node_binding(NodeBinding::new("product", "catalog"));
        assert_eq!(options.request_id.as_deref(), Some("retry-1"));
        let binding = options
            .node_binding
            .as_ref()
            .expect("the binding must be stored");
        // Asserting each side individually is the point: `label` and `graph`
        // are both `String`, so a future edit that swapped them in
        // `NodeBinding::new` would still type-check.
        assert_eq!(binding.label, "product");
        assert_eq!(binding.graph, "catalog");
    }

    #[test]
    fn default_document_request_id_uses_the_put_document_prefix_with_a_fresh_uuid_each_time() {
        let first = default_document_request_id("catalog");
        let second = default_document_request_id("catalog");
        let uuid_part = first
            .strip_prefix("put_document:catalog:")
            .expect("default request_id must use the put_document:{collection}: prefix");
        uuid::Uuid::parse_str(uuid_part).expect("suffix after the prefix must be a uuid");
        assert_ne!(
            first, second,
            "each call without an explicit request_id must get its own generated id"
        );
    }

    #[test]
    fn default_delete_document_request_id_uses_the_prefix_with_a_fresh_uuid_each_time() {
        let first = default_delete_document_request_id("products");
        let second = default_delete_document_request_id("products");
        let uuid_part = first
            .strip_prefix("delete_document:products:")
            .expect("default request_id must use the delete_document:{collection}: prefix");
        uuid::Uuid::parse_str(uuid_part).expect("suffix after the prefix must be a uuid");
        assert_ne!(first, second, "each call must mint a fresh idempotency key");
    }

    #[test]
    fn build_put_doc_request_maps_fields_without_mixing_up_collection_and_id() {
        let request = build_put_doc_request(
            "tenant-1",
            "products",
            "sku-1",
            &json!({"name": "widget"}),
            "req-1".to_string(),
            None,
        )
        .expect("a valid value must encode");

        // Asserting each field individually — not just that the call
        // compiles — is the point: `collection` and `document_id` are both
        // `&str` feeding two same-typed `String` fields, so a future edit
        // that swapped their assignments in `build_put_doc_request` would
        // still type-check and pass a test that only checked shape.
        assert_eq!(request.tenant_id, "tenant-1");
        assert_eq!(request.collection, "products");
        assert_eq!(request.id, "sku-1");
        assert_eq!(request.request_id, "req-1");
        assert_eq!(
            request.json,
            serde_json::to_vec(&json!({"name": "widget"})).expect("encode")
        );
    }

    #[test]
    fn build_put_doc_request_surfaces_an_encode_error_for_an_unserializable_value() {
        // serde_json has no built-in value that fails to serialize (NaN and
        // Infinity both map to `null` rather than erroring), so a minimal
        // `Serialize` impl that always errors is the deterministic way to
        // exercise this path without a network call — mirroring the same
        // pattern used in `error.rs`'s own encode-failure test.
        struct AlwaysFailsToSerialize;
        impl serde::Serialize for AlwaysFailsToSerialize {
            fn serialize<S: serde::Serializer>(
                &self,
                _serializer: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("simulated encode failure"))
            }
        }

        let error = build_put_doc_request(
            "tenant-1",
            "products",
            "sku-1",
            &AlwaysFailsToSerialize,
            "req-1".to_string(),
            None,
        )
        .expect_err("an always-failing Serialize impl must fail to encode");
        assert!(
            matches!(error, RociaDbError::Encode { context, .. } if context == "document json"),
            "got: {error:?}"
        );
    }

    #[test]
    fn build_delete_doc_request_maps_fields_without_mixing_up_collection_and_id() {
        let request =
            build_delete_doc_request("tenant-1", "products", "sku-1", "req-2".to_string());
        assert_eq!(request.tenant_id, "tenant-1");
        assert_eq!(request.collection, "products");
        assert_eq!(request.id, "sku-1");
        assert_eq!(request.request_id, "req-2");
    }

    #[test]
    fn node_binding_request_prefixes_the_document_id_with_the_label() {
        let request = build_node_binding_request(
            "tenant-1",
            "products",
            "sku-1",
            &NodeBinding::new("product", "catalog"),
            "req-3".to_string(),
        )
        .expect("the binding payload must encode");

        assert_eq!(request.tenant_id, "tenant-1");
        assert_eq!(
            request.graph, "catalog",
            "the node must be written to the binding's graph, not to the collection"
        );
        assert_eq!(
            request.node_id, "product:sku-1",
            "the node id is \"{{label}}:{{document_id}}\""
        );
        assert_eq!(
            request.json,
            serde_json::to_vec(&json!({"collection": "products", "id": "sku-1"})).expect("encode"),
            "the node carries the collection and document id, and nothing else"
        );
        assert_eq!(
            request.request_id, "req-3",
            "the node write reuses the document write's idempotency key"
        );
    }

    #[test]
    fn document_query_operator_as_proto_maps_every_variant_to_the_generated_constant() {
        // A swapped match arm here would silently send the wrong filter
        // semantics to the server with no client-side error, so each
        // variant is checked against the exact generated constant rather
        // than just checking that `as_proto` returns *something*.
        assert_eq!(
            DocumentQueryOperator::Eq.as_proto(),
            QueryOperator::Eq as i32
        );
        assert_eq!(
            DocumentQueryOperator::In.as_proto(),
            QueryOperator::In as i32
        );
        assert_eq!(
            DocumentQueryOperator::Contains.as_proto(),
            QueryOperator::Contains as i32
        );
    }

    #[test]
    fn comparison_operators_map_to_the_proto_values() {
        // The wire values the 1.1.0 contract fixes, written out rather than
        // read back from the generated enum: a renumbered proto would
        // otherwise pass unnoticed.
        assert_eq!(DocumentQueryOperator::Gt.as_proto(), 4);
        assert_eq!(DocumentQueryOperator::Gte.as_proto(), 5);
        assert_eq!(DocumentQueryOperator::Lt.as_proto(), 6);
        assert_eq!(DocumentQueryOperator::Lte.as_proto(), 7);
    }

    #[test]
    fn document_query_sort_direction_as_proto_maps_every_variant_to_the_generated_constant() {
        assert_eq!(
            DocumentQuerySortDirection::Asc.as_proto(),
            SortDirection::Asc as i32
        );
        assert_eq!(
            DocumentQuerySortDirection::Desc.as_proto(),
            SortDirection::Desc as i32
        );
    }

    #[test]
    fn document_query_filter_and_sort_support_equality_comparison() {
        let filter_a = DocumentQueryFilter::new(
            "sku",
            DocumentQueryOperator::Eq,
            vec![serde_json::json!("sku-1")],
        );
        let filter_b = DocumentQueryFilter::new(
            "sku",
            DocumentQueryOperator::Eq,
            vec![serde_json::json!("sku-1")],
        );
        let filter_c = DocumentQueryFilter::new(
            "sku",
            DocumentQueryOperator::Eq,
            vec![serde_json::json!("sku-2")],
        );
        assert_eq!(filter_a, filter_b);
        assert_ne!(filter_a, filter_c);

        let sort_a = DocumentQuerySort::new("sku", DocumentQuerySortDirection::Asc);
        let sort_b = DocumentQuerySort::new("sku", DocumentQuerySortDirection::Asc);
        let sort_c = DocumentQuerySort::new("sku", DocumentQuerySortDirection::Desc);
        assert_eq!(sort_a, sort_b);
        assert_ne!(sort_a, sort_c);
    }

    #[test]
    fn build_query_filters_encodes_every_value_and_keeps_filter_order() {
        let filters = [
            DocumentQueryFilter::new("sku", DocumentQueryOperator::Eq, vec![json!("sku-1")]),
            DocumentQueryFilter::new(
                "tag",
                DocumentQueryOperator::In,
                vec![json!("new"), json!("sale")],
            ),
        ];
        let encoded = build_query_filters(&filters).expect("plain JSON values must encode");
        assert_eq!(encoded.len(), 2);
        assert_eq!(encoded[0].field, "sku");
        assert_eq!(encoded[0].operator, QueryOperator::Eq as i32);
        assert_eq!(
            encoded[0].values_json,
            vec![serde_json::to_vec(&json!("sku-1")).expect("encode")]
        );
        assert_eq!(encoded[1].field, "tag");
        assert_eq!(encoded[1].operator, QueryOperator::In as i32);
        assert_eq!(encoded[1].values_json.len(), 2);
    }

    // `decode_document_page` is the shared, network-free core of
    // `list_documents`, `search_documents` and `query_documents`'s response
    // handling (see its doc comment). Feeding it a synthetic response shape
    // directly exercises the real extraction logic those three RPCs run,
    // rather than only re-checking Rust's own field-access semantics on a
    // hand-built `DocumentPage`.

    #[test]
    fn decode_document_page_decodes_items_and_extracts_the_cursor() {
        let json = vec![
            serde_json::to_vec(&serde_json::json!({"n": 1})).expect("encode must succeed"),
            serde_json::to_vec(&serde_json::json!({"n": 2})).expect("encode must succeed"),
        ];
        let page = Some(PageResponse {
            next_cursor: "cursor-2".to_string(),
        });
        let page = decode_document_page::<serde_json::Value>(
            json,
            vec!["doc-1".to_string(), "doc-2".to_string()],
            page,
            42,
        )
        .expect("well-formed items must decode");
        assert_eq!(
            page.items,
            vec![serde_json::json!({"n": 1}), serde_json::json!({"n": 2})]
        );
        assert_eq!(
            page.ids,
            vec!["doc-1", "doc-2"],
            "ids[i] must name items[i]"
        );
        assert_eq!(page.next_cursor.as_deref(), Some("cursor-2"));
        assert_eq!(page.total_count, 42);
    }

    #[test]
    fn decode_document_page_maps_the_servers_empty_cursor_convention_to_none() {
        let page = Some(PageResponse {
            next_cursor: String::new(),
        });
        let page = decode_document_page::<serde_json::Value>(vec![], vec![], page, 0)
            .expect("an empty page must still decode");
        assert!(page.items.is_empty());
        assert!(
            page.next_cursor.is_none(),
            "an empty next_cursor means \"no further page\" and must map to None — \
             the same rule list_documents/search_documents/query_documents depend on \
             to know when to stop paginating"
        );
    }

    #[test]
    fn decode_document_page_with_no_page_message_has_no_cursor() {
        let page = decode_document_page::<serde_json::Value>(vec![], vec![], None, 0)
            .expect("a missing page message must still decode");
        assert!(page.items.is_empty());
        assert!(page.next_cursor.is_none());
    }

    #[test]
    fn decode_document_page_accepts_a_server_that_sends_no_ids() {
        // A server older than rocia-db 1.0.0 does not know the field, so the
        // page arrives with documents and no ids: that is a page, not an error.
        let json = vec![serde_json::to_vec(&serde_json::json!({"n": 1})).expect("encode")];
        let page = decode_document_page::<serde_json::Value>(json, vec![], None, 1)
            .expect("a page without ids must still decode");
        assert_eq!(page.items.len(), 1);
        assert!(page.ids.is_empty());
    }

    #[test]
    fn decode_document_page_refuses_ids_that_do_not_pair_with_the_items() {
        let json = vec![
            serde_json::to_vec(&serde_json::json!({"n": 1})).expect("encode"),
            serde_json::to_vec(&serde_json::json!({"n": 2})).expect("encode"),
        ];
        let error =
            decode_document_page::<serde_json::Value>(json, vec!["doc-1".to_string()], None, 2)
                .expect_err("one id for two documents must not be handed over as a pairing");
        assert!(
            error.to_string().contains("1 ids for 2 documents"),
            "the error must give both counts, got: {error}"
        );
    }

    #[test]
    fn decode_document_page_names_the_failing_items_position() {
        // `collect` still short-circuits on the first bad item — this only
        // checks that the resulting error names *which* item broke, instead
        // of just saying that something in the page failed to parse.
        let json = vec![
            serde_json::to_vec(&serde_json::json!({"n": 1})).expect("encode must succeed"),
            b"{ not valid json".to_vec(),
            serde_json::to_vec(&serde_json::json!({"n": 3})).expect("encode must succeed"),
        ];
        let error = decode_document_page::<serde_json::Value>(json, vec![], None, 3)
            .expect_err("a malformed item must fail to decode");
        assert!(
            error.to_string().contains("item 1"),
            "the error must name the zero-based index of the item that failed, got: {error}"
        );
    }

    #[test]
    fn decode_document_batch_names_the_failing_documents_position() {
        // The position counts the documents *found*, as `batch_get_documents`
        // documents it: with the first document asked for missing, the second
        // one found is still `documents[1]`. `decode_context` is what the method
        // applies, so this is the error a caller gets.
        use super::decode_document_batch;
        use crate::error::JsonResultExt;
        use crate::pb::upstream::v1::{BatchDocument, BatchGetDocResponse, DocRef};

        #[derive(Debug, serde::Deserialize)]
        struct User {
            #[allow(dead_code)]
            name: String,
        }
        let found = |id: &str, value: serde_json::Value| BatchDocument {
            collection: "users".to_string(),
            id: id.to_string(),
            json: serde_json::to_vec(&value).expect("encode must succeed"),
            version: "v1".to_string(),
        };
        let response = BatchGetDocResponse {
            documents: vec![
                found("u1", json!({"name": "ada"})),
                found("u2", json!({"name": 42})),
                found("u3", json!({"name": "grace"})),
            ],
            missing: vec![DocRef {
                collection: "users".to_string(),
                id: "u0".to_string(),
            }],
        };
        let error = decode_document_batch::<User>(response)
            .decode_context("batch documents")
            .expect_err("a document that is not a User must fail the whole batch");
        match &error {
            RociaDbError::Decode { context, source } => {
                assert_eq!(*context, "batch documents");
                assert!(
                    source.to_string().starts_with("documents[1]: "),
                    "the error must name the position among the documents found, got: {source}"
                );
            }
            other => panic!("expected RociaDbError::Decode, got: {other:?}"),
        }
    }

    #[test]
    fn document_page_exposes_items_next_cursor_and_total_count() {
        let page = DocumentPage {
            items: vec!["a", "b"],
            next_cursor: Some("cursor-2".to_string()),
            total_count: 42,
            ids: vec!["id-a".to_string(), "id-b".to_string()],
        };
        assert_eq!(page.items, vec!["a", "b"]);
        assert_eq!(page.next_cursor.as_deref(), Some("cursor-2"));
        assert_eq!(page.total_count, 42);
        assert_eq!(page.ids, vec!["id-a", "id-b"]);
    }

    #[test]
    fn document_page_has_no_next_cursor_on_the_last_page() {
        let page: DocumentPage<i32> = DocumentPage {
            items: vec![1, 2, 3],
            next_cursor: None,
            total_count: 3,
            ids: vec!["1".to_string(), "2".to_string(), "3".to_string()],
        };
        assert!(page.next_cursor.is_none());
        assert_eq!(page.items, vec![1, 2, 3]);
        assert_eq!(page.total_count, 3);
    }

    #[test]
    fn document_page_derives_clone_and_equality() {
        let page = DocumentPage {
            items: vec![1],
            next_cursor: None,
            total_count: 1,
            ids: vec!["only".to_string()],
        };
        assert_eq!(page.clone(), page);
        let different = DocumentPage {
            items: vec![1],
            next_cursor: None,
            total_count: 2,
            ids: vec!["only".to_string()],
        };
        assert_ne!(page, different);
    }
}
