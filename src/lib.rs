//! Rocia DB SDK client for gRPC upstream services.
//!
//! The client speaks to a RociaDB server over gRPC and covers four service
//! areas: documents, graph nodes and edges, file transfer, and tenants.
//! Every call goes through a single [`RociaDbClient`], built by
//! [`RociaDbBuilder`], which owns the connection and the auth token refresh.
//!
//! # Quick example
//!
//! ```rust,no_run
//! use rociadb_sdk::{DocumentWriteOptions, NodeBinding, RociaDbBuilder};
//! use serde_json::json;
//!
//! # #[tokio::main]
//! # async fn main() -> rociadb_sdk::Result<()> {
//! let client = RociaDbBuilder::new()
//!     .host("http://127.0.0.1:50051")
//!     .auth_client_credentials(
//!         "https://example.com/token",
//!         "client-id",
//!         "client-secret",
//!     )
//!     .build()
//!     .await?;
//!
//! client
//!     .put_document(
//!         "tenant-1",
//!         "products",
//!         "sku-123",
//!         &json!({"sku": "sku-123"}),
//!         DocumentWriteOptions::new()
//!             .with_node_binding(NodeBinding::new("product", "catalog")),
//!     )
//!     .await?;
//!
//! let product: serde_json::Value = client
//!     .get_document("tenant-1", "products", "sku-123")
//!     .await?;
//! # let _ = product;
//! # Ok(())
//! # }
//! ```
//!
//! # One method per operation
//!
//! There is exactly one method per server operation **and per result
//! shape**. Everything optional travels in an options or input struct passed
//! as the last argument — never in a `_with_request_id` /
//! `_with_node_binding` / `_as` sibling method. A sibling exists only where
//! the result has another shape —
//! [`get_document`](RociaDbClient::get_document) and
//! [`get_document_versioned`](RociaDbClient::get_document_versioned),
//! [`neighbors_out`](RociaDbClient::neighbors_out) and
//! [`neighbor_entries_out`](RociaDbClient::neighbor_entries_out) — or where
//! a paginated or streaming call has no slot left for the options, as with
//! [`download_file_range`](RociaDbClient::download_file_range):
//!
//! - [`WriteOptions`] for a write whose only tunable is its idempotency
//!   key, [`DocumentWriteOptions`] for a document write (which can also
//!   bind a graph node and carry a [`WriteCondition`]), and
//!   [`FileUploadOptions`] /
//!   [`FileStreamUploadOptions`] for the two ergonomic upload paths. Each
//!   is built with `new()` plus chainable `with_*` setters, and
//!   [`WriteOptions`] documents — in one place — the idempotency key every
//!   write generates when you do not supply one.
//! - [`NodeInput`], [`EdgeInput`] and [`DocumentInput`] carry one node, edge
//!   or batch document to write, by name rather than as a run of same-typed
//!   positional arguments.
//! - [`NeighborOptions`] says which payloads a neighbor page carries, and
//!   [`DownloadRange`] which bytes of a file a download serves, at which
//!   version.
//! - [`ShortestPathOptions`] carries the optional parts of a
//!   [`shortest_path`](RociaDbClient::shortest_path) search: waypoints, a
//!   label, a hop limit and a [`PathDirection`] — or a sequence of
//!   [`PathStep`]s, one label and direction per hop.
//! - Reads that decode a payload are generic over the target type:
//!   `get_document::<Product>(..)`, `get_node::<Value>(..)`,
//!   `get_edge::<Weight>(..)`.
//! - Pagination stays positional (`limit: Option<u32>`,
//!   `cursor: Option<&str>`) and returns [`Page<T>`], or [`DocumentPage<T>`]
//!   for the three document reads that also report a total count.
//!
//! # Authentication
//!
//! [`RociaDbBuilder`] enables OAuth2 client-credentials auth by default,
//! reading `AUTH_TOKEN_URL`, `AUTH_CLIENT_ID` and `AUTH_CLIENT_SECRET` from
//! the environment unless
//! [`auth_client_credentials`](RociaDbBuilder::auth_client_credentials)
//! supplies them. [`build`](RociaDbBuilder::build) fetches the first token
//! and the client keeps it fresh from then on; the credentials and the token
//! are held as [`SecretString`], so they are redacted by every formatter and
//! zeroized when the client is dropped.
//!
//! Four things happen automatically, and none of them needs calling code:
//!
//! - **Scheduled refresh.** A background task refreshes the token after
//!   about two thirds of its lifetime (400 seconds for the 600-second tokens
//!   the IdP issues), and stops when the last clone of the client is
//!   dropped. The cadence follows the lifetime the IdP reports, so it tracks
//!   an IdP that changes it.
//! - **Fast recovery from a failed refresh.** A refresh that fails is
//!   retried after roughly 1 s, then 2 s, 4 s, 8 s, 16 s and 30 s (jittered,
//!   capped at 30 s) until one succeeds, rather than waiting out the whole
//!   regular interval — which would leave a long window in which every RPC
//!   fails with `UNAUTHENTICATED`. See
//!   [`TokenManager::spawn_refresh`](auth::TokenManager::spawn_refresh).
//! - **Refresh-and-retry on `UNAUTHENTICATED`.** A unary RPC that comes back
//!   `UNAUTHENTICATED` triggers one coalesced token refresh and is then
//!   re-issued exactly once. A caller only sees that status when the second
//!   attempt fails too, or when the refresh itself did. The same applies to
//!   the calls that open a stream but have not yet handed anything over:
//!   [`upload_file`](RociaDbClient::upload_file), whose buffer it owns and can
//!   re-send under the same idempotency key, and the opening call of
//!   [`download_file_stream`](RociaDbClient::download_file_stream) (so also
//!   [`download_file`](RociaDbClient::download_file),
//!   [`download_file_verified`](RociaDbClient::download_file_verified) and
//!   [`download_file_verified_to`](RociaDbClient::download_file_verified_to))
//!   and of [`download_file_range`](RociaDbClient::download_file_range).
//! - **A pre-flight refresh before every streaming RPC.** An upload or
//!   download whose cached token has less than a few seconds of life left
//!   refreshes it before opening the call, so a stream never starts on a token
//!   the server is about to reject. This is all
//!   [`upload_file_chunked`](RociaDbClient::upload_file_chunked) and
//!   [`upload_file_stream`](RociaDbClient::upload_file_stream) get: a request
//!   stream the caller has handed over cannot be replayed. A pre-flight
//!   refresh that fails is a `warn!`, not an error — the cached token may
//!   still work, and the call proceeds with it.
//!
//! [`RociaDbClient::refresh_auth_token`] and
//! [`RociaDbClient::invalidate_auth_token`] remain for driving a refresh out
//! of band, and [`disable_auth`](RociaDbBuilder::disable_auth) turns the
//! whole mechanism off for a controlled local deployment.
//!
//! # Timeouts, transport and retries
//!
//! - [`connect_timeout`](RociaDbBuilder::connect_timeout) bounds the dial (10
//!   seconds by default), and
//!   [`request_timeout`](RociaDbBuilder::request_timeout) puts a deadline on
//!   every unary RPC (opt-in, no default).
//! - [`max_file_bytes`](RociaDbBuilder::max_file_bytes) caps the size of a file
//!   the two ergonomic uploads will send (5 GiB by default), mirroring the
//!   server's configurable `limits.max_file_bytes` so an oversized upload fails
//!   locally and immediately — the server still has the final say.
//! - [`tls_config`](RociaDbBuilder::tls_config) replaces the default
//!   native-roots TLS setup, for a private CA or mTLS, and
//!   [`http2_keep_alive`](RociaDbBuilder::http2_keep_alive) turns on HTTP/2
//!   keep-alive pings for a connection held open across an idle NAT or load
//!   balancer.
//! - [`build_with_channel`](RociaDbBuilder::build_with_channel) takes a
//!   [`Channel`] you built yourself — a custom connector, a Unix socket, a
//!   load-balanced list — and still does all of the auth work above.
//! - [`RetryPolicy`] and [`RociaDbClient::retry`] replay a call while it
//!   fails with `ABORTED`, the one status the server expects callers to
//!   retry (see [`RociaDbError::is_aborted`]) — and with `UNAVAILABLE` too
//!   when [`with_retry_unavailable`](RetryPolicy::with_retry_unavailable)
//!   asks for it.
//!
//! # Building
//!
//! No system dependency is required beyond a C compiler — which `aws-lc-rs`,
//! the crypto provider behind both rustls stacks, builds its sources with —
//! so `cargo build` on a bare Rust toolchain is enough wherever `cc` works. No
//! CMake on Linux, and no NASM on Windows: rustls turns on aws-lc's prebuilt
//! NASM objects. The build script compiles the `.proto` bundled with this crate
//! using [`protox`](https://docs.rs/protox), a pure-Rust protobuf compiler,
//! so there is no `protoc` binary to install and no `PROTOC` environment
//! variable to set — on a developer machine, in CI, or on docs.rs. The
//! Google well-known types the API imports come from `protox` itself.
//!
//! # Guides
//!
//! The deep dives live in the repository, next to the code, and every
//! example in them is compiled as a doctest. rustdoc cannot render them as
//! pages of this documentation, so they are listed here by path — read them
//! on
//! [GitHub](https://github.com/RociaDB/rociadb-core-sdk-rust/tree/main/docs)
//! or in a checkout:
//!
//! - `docs/authentication.md` — token lifetime, the background refresh and
//!   its backoff, refresh-and-retry on `UNAUTHENTICATED`, the `auth` module.
//! - `docs/errors-and-retries.md` — every [`RociaDbError`] variant, the
//!   predicates, `ABORTED`, and [`RetryPolicy`].
//! - `docs/documents.md` — writes, reads, listings, queries, and what
//!   `total_count` costs.
//! - `docs/graph.md` — nodes, edges, the `(from, label, to)` uniqueness
//!   rule, batches, neighbor traversal, and shortest paths.
//! - `docs/files.md` — the upload wire contract, the three upload tiers,
//!   verified downloads, and the metadata [`stat_file`](RociaDbClient::stat_file)
//!   reports — including what its two [`FileTimestamp`]s do and do not promise.
//! - `docs/pagination.md` — limits, cursors, and the one correct stop
//!   condition.
//! - `docs/tenancy.md` — what `tenant_id` is and is not, the token scopes,
//!   and the tenant registry.
//! - `docs/transport.md` — where TLS terminates, the timeouts, and bringing
//!   your own [`Channel`].
//!
//! # Example project
//!
//! [`example-rust-project`](https://github.com/RociaDB/example-rust-project)
//! wires this SDK into a runnable program, end to end.
//!
//! # Where things live
//!
//! Document, graph, file and tenant calls are all inherent methods on
//! [`RociaDbClient`], and every public type is re-exported at the crate
//! root, so exactly one module is left to name:
//!
//! - [`auth`] — token acquisition and refresh, and the interceptors that
//!   attach credentials to outgoing calls. Useful when you drive
//!   authentication yourself rather than through the builder.
//!
//! # Stability
//!
//! The public API follows semantic versioning from 2.0.0 onward, with one
//! documented exception: the internal `pb` module holds code generated from
//! the `.proto` files by prost and tonic, and is not covered by that
//! promise. A routine prost or tonic upgrade can reshape those generated
//! types without
//! this SDK's own API changing. Three of them — [`CollectionInfo`],
//! [`UploadRequest`] and [`DownloadResponse`] — appear in public signatures and
//! are re-exported at the crate root for that reason; depend on the
//! re-exports: the `pb` module itself is private. Everything else the API
//! hands back is a type this crate owns, including the [`FileMetadata`] that
//! [`stat_file`](RociaDbClient::stat_file) returns — which is what lets its
//! timestamps be [`FileTimestamp`]s rather than the bare strings the wire
//! carries — and [`Neighbor`], which was generated too up to 2.0.0 and is now
//! held at the two fields it had then (its documentation says why).
//!
//! The same caveat covers the types re-exported straight from another crate so
//! that configuring this one needs no extra direct dependency: [`Code`],
//! [`Status`], [`Streaming`], [`Channel`] and [`ClientTlsConfig`] from `tonic`,
//! [`SecretString`] (with [`ExposeSecret`]) from `secrecy`, and [`Bytes`] from
//! `bytes`. A major upgrade of any of those crates can reshape them without this
//! SDK's own API changing.
//!
//! Foreign items also appear in the public API *without* being re-exported, on
//! exactly the same terms, and the list is longer than the re-exports:
//!
//! - `futures::Stream`, the source of the two streaming uploads, and
//!   `tokio::io::AsyncWrite`, the destination of
//!   [`download_file_verified_to`](RociaDbClient::download_file_verified_to).
//!   Neither has to be named to call the method it appears on.
//! - `serde::Serialize` and `serde::Deserialize`, which every generic read and
//!   write is bound by, and `serde_json::Value`, which
//!   [`DocumentQueryFilter`] carries. A `serde` 2.0 would be a breaking change
//!   for this crate's signatures even if not a line here changed.
//! - `std::io::Error`, the item type of an
//!   [`upload_file_chunked`](RociaDbClient::upload_file_chunked) chunk stream
//!   and the `source` of [`RociaDbError::Io`]. Part of `std`, so the caveat is
//!   theoretical for this one.
//! - `prost::Message`, which [`Neighbor`] implements to keep the protobuf
//!   encoding it had in 2.0.0. The encoded bytes are covered by this crate's
//!   promise; the trait belongs to the `prost` release line this crate
//!   depends on (0.14), and using it on a `Neighbor` takes a direct
//!   dependency on that same line.
#![forbid(unsafe_code)]
#![warn(missing_docs)]

/// Compiles every Rust example in `README.md` as a doctest, so a code block
/// that stops matching the API fails `cargo test` instead of misleading a
/// reader.
///
/// The file is attached as documentation on a private, `cfg(doctest)`-only
/// item: rustdoc collects the code blocks when running doctests and the item
/// does not exist in any other build, so nothing about the public API
/// changes. Consequence to keep in mind when editing the file: rustdoc treats
/// an **untagged** fence as Rust, so every non-Rust block must carry its
/// language (` ```toml `, ` ```bash `, ` ```text `), and every Rust block that
/// would talk to a server is ` ```rust,no_run `.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

/// The guides under `docs/`, compiled as doctests on the same terms as
/// [`ReadmeDoctests`]. One item per file so a failure names the guide it came
/// from.
#[cfg(doctest)]
mod guide_doctests {
    #[doc = include_str!("../docs/authentication.md")]
    struct Authentication;
    #[doc = include_str!("../docs/errors-and-retries.md")]
    struct ErrorsAndRetries;
    #[doc = include_str!("../docs/documents.md")]
    struct Documents;
    #[doc = include_str!("../docs/graph.md")]
    struct Graph;
    #[doc = include_str!("../docs/files.md")]
    struct Files;
    #[doc = include_str!("../docs/pagination.md")]
    struct Pagination;
    #[doc = include_str!("../docs/tenancy.md")]
    struct Tenancy;
    #[doc = include_str!("../docs/transport.md")]
    struct Transport;
}

pub mod auth;
mod document;
mod error;
mod file;
mod graph;
pub(crate) mod pb;
mod retry;
mod tenant;

/// Re-exported so callers do not need `bytes` as a direct dependency just to
/// name the item type of the chunk stream
/// [`RociaDbClient::upload_file_chunked`] takes
/// (`Stream<Item = std::io::Result<Bytes>>`). A `tokio_util::io::ReaderStream`
/// already yields exactly that, so a caller wrapping a file or socket never has
/// to build a [`Bytes`] value by hand. The crate documentation's stability
/// caveat applies: a major `bytes` upgrade can reshape this type without the
/// SDK's own API changing.
pub use bytes::Bytes;
pub use document::{
    BatchDocument, DocumentBatch, DocumentInput, DocumentPage, DocumentQueryFilter,
    DocumentQueryOperator, DocumentQuerySort, DocumentQuerySortDirection, DocumentRef,
    DocumentWriteOptions, NodeBinding,
};
pub use error::{Result, RociaDbError};
pub use file::{
    DownloadRange, FileMetadata, FileStreamUploadOptions, FileTimestamp, FileUploadOptions,
};
pub use graph::{
    Edge, EdgeInput, GraphPath, Neighbor, NeighborEntry, NeighborNode, NeighborOptions, NodeInput,
    PathDirection, PathStep, ShortestPathOptions,
};
/// Generated protobuf types that appear directly in a public method signature,
/// re-exported here so callers can name them without depending on the crate's
/// private `pb` module. The stability caveat in the crate documentation applies
/// to them: a prost or tonic upgrade can reshape these types without the SDK's
/// own API changing.
pub use pb::upstream::v1::{CollectionInfo, DownloadResponse, UploadRequest};
pub use retry::RetryPolicy;
/// Re-exported so callers can hold the OAuth2 client secret, and read the
/// tokens this crate hands back, in a type that redacts itself in `Debug`
/// output and zeroizes its buffer on drop — without taking `secrecy` as a
/// direct dependency. [`ExposeSecret::expose_secret`] is the only way to read
/// the bytes back. The crate documentation's stability caveat applies: a
/// major `secrecy` upgrade can reshape these without the SDK's own API
/// changing.
pub use secrecy::{ExposeSecret, SecretString};
pub use tonic::codec::Streaming;
/// Re-exported so callers do not need `tonic` as a direct dependency just to
/// configure the builder: [`ClientTlsConfig`] for
/// [`RociaDbBuilder::tls_config`] and [`Channel`] for
/// [`RociaDbBuilder::build_with_channel`]. The same stability caveat applies:
/// a major tonic upgrade can reshape these types without the SDK's own API
/// changing.
pub use tonic::transport::{Channel, ClientTlsConfig};
/// Re-exported so callers do not need `tonic` as a direct dependency just to
/// name the return type of [`RociaDbClient::download_file_stream`]. The same
/// stability caveat applies: a major tonic upgrade can reshape this type
/// without the SDK's own API changing.
/// Re-exported because they are part of this crate's public API whether or
/// not a caller names them: [`RociaDbError::Status`] carries a [`Status`] in a
/// public field, and [`RociaDbError::code`] returns a [`Code`]. Branching on a
/// gRPC code is the most common thing a caller does with an error, and without
/// these it could not be done without taking `tonic` as a direct dependency —
/// the very thing the other re-exports here exist to avoid. The same
/// stability caveat applies: a major tonic upgrade can reshape these types
/// without the SDK's own API changing.
pub use tonic::{Code, Status};

use crate::auth::{BearerInterceptor, TokenManager, TokenRefreshGuard};
use crate::error::{AuthResultExt, ConfigResultExt, ConnectionResultExt, StatusResultExt};
// The 5 GiB default for `RociaDbBuilder::max_file_bytes`, defined next to the
// uploads that consult it.
use crate::file::DEFAULT_MAX_FILE_BYTES;
use crate::pb::upstream::v1::PageRequest;
use crate::pb::upstream::v1::document_service_client::DocumentServiceClient;
use crate::pb::upstream::v1::file_service_client::FileServiceClient;
use crate::pb::upstream::v1::graph_service_client::GraphServiceClient;
use crate::pb::upstream::v1::tenant_service_client::TenantServiceClient;
use std::env;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tonic::codegen::InterceptedService;
use tonic::transport::Endpoint;
use tracing::{debug, warn};

/// Max concurrent in-flight requests for batch operations.
const CONCURRENT_REQUESTS: usize = 10;
/// Page size used when the caller does not provide one.
const DEFAULT_PAGE_SIZE: u32 = 20;
const AUTH_TOKEN_URL_ENV: &str = "AUTH_TOKEN_URL";
const AUTH_CLIENT_ID_ENV: &str = "AUTH_CLIENT_ID";
const AUTH_CLIENT_SECRET_ENV: &str = "AUTH_CLIENT_SECRET";
/// Connect timeout applied in [`RociaDbBuilder::build`] when
/// [`RociaDbBuilder::connect_timeout`] was never called, so a host that
/// never answers cannot hang `build()` forever.
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Overall deadline applied to every request the OAuth2 HTTP client makes —
/// the token fetch in [`RociaDbBuilder::build`] and every later refresh.
///
/// `reqwest::Client::new()` has no timeout of any kind, so an IdP that
/// accepts the TCP connection and then never answers would hang `build()`,
/// and every [`RociaDbClient::refresh_auth_token`] call after it, forever —
/// the latter while holding the refresh lock, which would block every other
/// task waiting to refresh too. Generous compared with a token endpoint's
/// real latency (tens of milliseconds), because exceeding it fails the
/// client's authentication outright: it exists to break a hang, not to
/// enforce a service level.
const OAUTH_HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// How much of the cached token's lifetime must be left for a streaming RPC to
/// start without refreshing it first. Below this,
/// [`RociaDbClient::refresh_token_before_stream`] refreshes (coalesced with any
/// refresh already in flight) before the call opens.
///
/// A few seconds is genuinely enough, and deliberately much shorter than the
/// token's whole lifetime: **a gRPC server validates the bearer token once,
/// when it accepts the call**, so a transfer that runs for an hour on a
/// 600-second token is not a problem — only a transfer that *starts* with a
/// token already past its expiry is. The margin therefore has to cover just the
/// gap between reading the cached token and the server checking it: the refresh
/// round trip that this triggers, the connection setup, and any scheduling
/// delay in between. Five seconds covers all of it with room to spare, while
/// staying short enough that the check is a no-op on essentially every call —
/// the background refresh task already replaces the token after two thirds of
/// its lifetime, so this only ever fires when that task has been failing.
const STREAMING_TOKEN_REFRESH_MARGIN: Duration = Duration::from_secs(5);

#[derive(Clone)]
enum BuilderAuthConfig {
    Enabled {
        token_url: Option<String>,
        client_id: Option<String>,
        /// A [`SecretString`]. This enum's own `Debug` is hand-written and
        /// prints presence only, but the type is what keeps the secret
        /// redacted anywhere *else* a formatter reaches it, and what zeroizes
        /// the buffer when the builder (and the `TokenManagerInner` it is
        /// cloned into at `build()`) is dropped — closing the window in which
        /// a core dump, an attached debugger, or swapped-out memory could
        /// recover it.
        client_secret: Option<SecretString>,
    },
    Disabled,
}

/// Hand-written rather than derived, for the same reason
/// [`RociaDbClient`]'s is: `token_url` and `client_id` are on AGENTS.md's
/// never-log list alongside the secret, and a derived `Debug` would print
/// both in cleartext for anyone who logs a builder. Only whether each value
/// is set is reported — enough to debug a half-configured builder, and
/// nothing a log scraper can use.
impl std::fmt::Debug for BuilderAuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fn presence(set: bool) -> &'static str {
            if set { "<set>" } else { "<unset>" }
        }
        match self {
            Self::Enabled {
                token_url,
                client_id,
                client_secret,
            } => f
                .debug_struct("Enabled")
                .field("token_url", &presence(token_url.is_some()))
                .field("client_id", &presence(client_id.is_some()))
                .field("client_secret", &presence(client_secret.is_some()))
                .finish(),
            Self::Disabled => f.write_str("Disabled"),
        }
    }
}

/// Builder for [`RociaDbClient`].
///
/// Every setter takes `self` and returns `Self`, so a whole configuration
/// can be written as one chain from a temporary
/// (`RociaDbBuilder::new().host("..").disable_auth()`), or kept in a
/// variable and extended a step at a time. [`RociaDbBuilder::build`] takes
/// `&self`, so one builder can produce several clients.
#[derive(Debug)]
pub struct RociaDbBuilder {
    host: Option<String>,
    auth: BuilderAuthConfig,
    connect_timeout: Option<Duration>,
    request_timeout: Option<Duration>,
    /// `None` means "the default native-roots configuration"; see
    /// [`RociaDbBuilder::tls_config`].
    tls_config: Option<ClientTlsConfig>,
    /// `(interval, timeout)` from [`RociaDbBuilder::http2_keep_alive`], or
    /// `None` for tonic's default of no keep-alive pings at all.
    http2_keep_alive: Option<(Duration, Duration)>,
    /// `None` means [`DEFAULT_MAX_FILE_BYTES`] (5 GiB); see
    /// [`RociaDbBuilder::max_file_bytes`].
    max_file_bytes: Option<u64>,
    /// `None` leaves tonic's own 4 MiB ceiling in place; see
    /// [`RociaDbBuilder::max_decoding_message_size`].
    max_decoding_message_size: Option<usize>,
}

/// gRPC client for document, graph, file, and tenant services.
///
/// `Clone` is cheap: clones share the same underlying channel, token
/// manager, and background token-refresh task (the refresh task keeps
/// running until every clone has been dropped). Every method takes `&self`
/// (not `&mut self`): each call clones the cheap, `Arc`-backed inner
/// service client before issuing its RPC, the same way the batch helpers
/// ([`RociaDbClient::put_nodes`], [`RociaDbClient::add_edges`]) always
/// have. A shared `RociaDbClient` behind an `Arc` therefore needs no
/// `Mutex` to be usable concurrently.
///
/// [`Debug`](std::fmt::Debug) reports the host the client was built for and
/// whether auth is enabled — never a token, a client id, or a secret.
#[derive(Clone)]
pub struct RociaDbClient {
    upstream_document: DocumentServiceClient<InterceptedService<Channel, BearerInterceptor>>,
    upstream_graph: GraphServiceClient<InterceptedService<Channel, BearerInterceptor>>,
    upstream_file: FileServiceClient<InterceptedService<Channel, BearerInterceptor>>,
    upstream_tenant: TenantServiceClient<InterceptedService<Channel, BearerInterceptor>>,
    /// Host this client was built for, kept only so `Debug` can name it.
    /// An `Arc<str>` rather than a `String` so cloning the client stays
    /// allocation-free, as its documentation promises.
    host: Arc<str>,
    /// Deadline applied to every unary RPC, from
    /// [`RociaDbBuilder::request_timeout`]. `None` (the default) means no
    /// client-side deadline at all.
    request_timeout: Option<Duration>,
    /// Largest file [`RociaDbClient::upload_file`] and
    /// [`RociaDbClient::upload_file_chunked`] will send, from
    /// [`RociaDbBuilder::max_file_bytes`] or its 5 GiB default. Always
    /// resolved, never `None`: the gate is unconditional.
    max_file_bytes: u64,
    /// `None` when auth is disabled. Used to service
    /// [`RociaDbClient::refresh_auth_token`].
    token_manager: Option<TokenManager>,
    /// Keeps the background token-refresh task alive for as long as this
    /// client (or any of its clones) exists. Never read directly, hence the
    /// leading underscore; it exists purely for its `Drop`.
    _token_refresh_guard: Option<Arc<TokenRefreshGuard>>,
}

// Manual `Debug` impl instead of `#[derive(Debug)]`: a derived impl would
// print the four generated service clients (channel internals, and a
// `BearerInterceptor` holding the cached bearer token) and the
// `TokenManager` behind them. Host plus "is auth on" is the whole of what a
// caller can act on, and neither is a credential.
impl std::fmt::Debug for RociaDbClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RociaDbClient")
            .field("host", &self.host)
            .field("auth_enabled", &self.token_manager.is_some())
            .finish_non_exhaustive()
    }
}

/// One page of listed items with the cursor for the next page.
///
/// Returned by every paginated read except the three document reads that
/// also report a total count, which return [`DocumentPage<T>`] instead.
/// `next_cursor` is `None` once the server has no further page. The cursor
/// is opaque and must be passed back unchanged.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page<T> {
    /// The items on this page, in the order the server returned them.
    pub items: Vec<T>,
    /// Cursor to pass back to fetch the page after this one, or `None` when
    /// this is the last page.
    pub next_cursor: Option<String>,
}

/// Per-call options for a write whose only tunable is its idempotency key:
/// [`RociaDbClient::delete_document`], [`RociaDbClient::put_node`],
/// [`RociaDbClient::delete_node`], [`RociaDbClient::delete_edge`],
/// [`RociaDbClient::delete_file`] and
/// [`RociaDbClient::batch_put_documents`].
///
/// A document write takes [`DocumentWriteOptions`] (a graph node binding on
/// top of the key) and the two ergonomic uploads take
/// [`FileUploadOptions`] / [`FileStreamUploadOptions`], but every one of
/// them defaults its `request_id` the same way — stated once, below.
///
/// # Idempotency key defaults
///
/// The server deduplicates a write on `(tenant, operation, target,
/// request_id)`, so a replay carrying the same `request_id` is recognized
/// as the same write instead of being applied twice. Supply the key
/// yourself — and reuse the same value on every retry — whenever a replay
/// after a timeout must not write twice; markers expire after the server's
/// `gc.request_ttl_secs` (24 hours by default).
///
/// Left unset, the SDK mints a fresh `"<operation>:<uuid>"` key on every
/// call. That makes each call distinct, so it protects against a *network*
/// replay of one call, not against the caller issuing the same logical
/// write twice:
///
/// | Call | Generated `request_id` |
/// | ---- | ---------------------- |
/// | [`put_document`](RociaDbClient::put_document) | `put_document:{collection}:<uuid>` |
/// | [`delete_document`](RociaDbClient::delete_document) | `delete_document:{collection}:<uuid>` |
/// | [`batch_put_documents`](RociaDbClient::batch_put_documents) | `batch_put_documents:<uuid>` |
/// | [`put_node`](RociaDbClient::put_node), [`put_nodes`](RociaDbClient::put_nodes) | `put_node:<uuid>` |
/// | [`delete_node`](RociaDbClient::delete_node) | `delete_node:<uuid>` |
/// | [`add_edge`](RociaDbClient::add_edge), [`add_edges`](RociaDbClient::add_edges) | `add_edge:<uuid>` |
/// | [`delete_edge`](RociaDbClient::delete_edge) | `delete_edge:<uuid>` |
/// | [`upload_file`](RociaDbClient::upload_file), [`upload_file_chunked`](RociaDbClient::upload_file_chunked) | `upload_file:<uuid>` |
/// | [`delete_file`](RociaDbClient::delete_file) | `delete_file:<uuid>` |
///
/// Two cases need a note beyond the table.
/// [`put_document`](RociaDbClient::put_document) with a [`NodeBinding`]
/// issues two writes and deliberately reuses the one `request_id` for both:
/// the dedup scope includes the operation, so the `PutDoc` and `PutNode`
/// markers cannot collide, and replaying the whole call under the same
/// caller-supplied `request_id` stays idempotent. A generated key is new on
/// every call, so replaying it does not; see
/// [`put_document`](RociaDbClient::put_document) for what that means for a
/// conditional write.
/// [`upload_file_stream`](RociaDbClient::upload_file_stream) generates
/// nothing at all — it forwards whatever the caller put on the first
/// message of the stream.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteOptions {
    /// Idempotency key for the write. `None` lets the SDK generate one; see
    /// the [idempotency key defaults](Self#idempotency-key-defaults).
    pub request_id: Option<String>,
}

impl WriteOptions {
    /// Options with every field at its default: no caller-supplied
    /// idempotency key.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the idempotency key for this write; see the [idempotency key
    /// defaults](Self#idempotency-key-defaults) for what happens without
    /// one.
    pub fn with_request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }
}

/// The condition a document or node write is applied under, so that it does
/// not overwrite a change it has not seen.
///
/// Without one, a write replaces whatever is stored: two clients that read the
/// same document, each change one field and write it back erase each other's
/// change, and neither is told. Set one with
/// [`DocumentWriteOptions::with_if_version`] /
/// [`DocumentWriteOptions::with_if_absent`], or the same two setters on
/// [`NodeInput`]. **A refused write writes nothing**, and the server does not
/// keep its idempotency key, so the same call made again with a version read
/// afresh is judged anew.
///
/// The server compares and writes atomically: of two writers that pass the
/// same version, one succeeds and the other gets the mismatch. A replay of a
/// write that already landed is normally recognised by its `request_id`
/// *before* the condition is judged, so it succeeds even though the version
/// it carries is stale by then — which is why a retry must keep the same
/// `request_id`.
///
/// Normally, not always. The server lets the key go when a write committed
/// but recording it as done failed, and after an `UNAVAILABLE` (reason
/// `write_timeout` or `storage_unavailable`) whose write may still have
/// landed; a call cancelled by its deadline holds the key for up to
/// `gc.request_lease_secs` (300 s by default), answering `ABORTED` meanwhile,
/// and the next attempt after that runs afresh. A replay judged afresh
/// compares its stale version and is refused with `version_mismatch`
/// although the write landed. So the key makes a single write safe to
/// replay, but a read-modify-write loop also needs the item itself to record
/// what was applied to it — see *Writing without overwriting* in
/// `docs/documents.md`.
///
/// **A server older than rocia-db 1.1.0 ignores the condition and writes
/// anyway**, as if none had been set. A version read back as `None` (see
/// [`Versioned::version`]) is the sign that the instance which answered the
/// read is one. **During a rolling upgrade, a version read from a 1.1
/// instance says nothing about the instance the write reaches**: an older one
/// writes over whatever is stored, and the call succeeds. Rely on a condition
/// only once no instance older than 1.1.0 is left. Until then, a document can
/// be written as a one-document
/// [`batch_put_documents`](RociaDbClient::batch_put_documents), which an older
/// instance refuses with `UNIMPLEMENTED` rather than write without its
/// condition; that call binds no graph node, and nodes have no equivalent.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum WriteCondition {
    /// Write only if the stored item still has this version — the one
    /// [`get_document_versioned`](RociaDbClient::get_document_versioned) or
    /// [`get_node_versioned`](RociaDbClient::get_node_versioned) returned.
    /// Otherwise the write fails with `FAILED_PRECONDITION`, reason
    /// `version_mismatch` ([`RociaDbError::is_version_mismatch`]), including
    /// when the item has been deleted since. An empty version is refused with
    /// [`RociaDbError::Validation`] before anything is sent: it is what a
    /// server that does not report versions returns, and it would match
    /// nothing.
    IfVersion(String),
    /// Write only if nothing is stored under the id: create, never replace.
    /// Otherwise the write fails with `ALREADY_EXISTS`
    /// ([`RociaDbError::is_already_exists`]).
    IfAbsent,
}

impl WriteCondition {
    /// Convert into one of the `oneof condition` enums prost generates — one
    /// per request message, hence the two constructors — refusing an empty
    /// [`IfVersion`](Self::IfVersion) with a validation error that names
    /// `field`.
    pub(crate) fn into_wire<C>(
        self,
        field: &str,
        if_version: impl FnOnce(String) -> C,
        if_absent: impl FnOnce(bool) -> C,
    ) -> Result<C> {
        match self {
            Self::IfVersion(version) if version.is_empty() => {
                Err(RociaDbError::validation(format!(
                    "{field} must not be empty: pass the version a read returned, or set no \
                     condition (an empty version means the server does not report versions)"
                )))
            }
            Self::IfVersion(version) => Ok(if_version(version)),
            Self::IfAbsent => Ok(if_absent(true)),
        }
    }
}

/// A value read together with the version the server reported for it, as
/// returned by [`RociaDbClient::get_document_versioned`] and
/// [`RociaDbClient::get_node_versioned`].
///
/// The version is what [`WriteCondition::IfVersion`] takes, to write back
/// only if nothing has changed since this read.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Versioned<T> {
    /// The decoded value.
    pub value: T,
    /// The version of the stored item: a fingerprint of its content, so two
    /// items with the same content have the same version. Opaque — compare it
    /// for equality only. `None` from a server older than rocia-db 1.1.0,
    /// which does not report one (and ignores write conditions). Either way it
    /// describes the instance that answered the read, not the one a later
    /// write reaches: see [`WriteCondition`] on a rolling upgrade.
    pub version: Option<String>,
}

/// Build a `PageRequest` applying the SDK default page size.
///
/// The server rejects `limit == 0` with `INVALID_ARGUMENT`; this is
/// rejected here too so the caller gets an immediate, clear error instead
/// of a round trip to the server. The server's own page-size ceiling
/// (`limits.max_page_size`, 200 by default) is intentionally not
/// duplicated here — it is configurable server-side, so any positive limit
/// is forwarded unchanged and the server has the final say.
///
/// `PageRequest::limit` is an `optional` protobuf field, so leaving it
/// unset is distinguishable on the wire from an explicit `0` and makes the
/// server apply its own default (50). The SDK does not use that: it always
/// sends an explicit limit, [`DEFAULT_PAGE_SIZE`] when the caller gave
/// none, so the page size a caller gets never depends on the server's
/// configuration.
pub(crate) fn page_request(
    limit: Option<u32>,
    cursor: Option<&str>,
) -> Result<Option<PageRequest>> {
    if limit == Some(0) {
        return Err(RociaDbError::validation(
            "page limit must be greater than zero",
        ));
    }
    Ok(Some(PageRequest {
        limit: Some(limit.unwrap_or(DEFAULT_PAGE_SIZE)),
        cursor: cursor.unwrap_or_default().to_string(),
    }))
}

/// Map a protobuf empty string to `None`: a cursor that marks the last page,
/// or a `version` that a server older than rocia-db 1.1.0 does not send.
pub(crate) fn non_empty(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

/// Reject a `host` URL that carries anything beyond a hostname and port,
/// before any connection attempt: a mistyped host with a leftover path (for
/// example `http://127.0.0.1:50051/v1` pasted from somewhere else), a query
/// string (`http://127.0.0.1:50051?debug=1`), or a fragment
/// (`http://127.0.0.1:50051#note`) would otherwise be silently accepted by
/// tonic, which only reads the authority when dialing and drops everything
/// else on the floor with no error — including a query string a caller
/// might expect to reach the server.
///
/// `http::Uri::path()` already returns `"/"` for a URI with no explicit
/// path component (verified against `http` 1.x), so the path check rejects
/// strictly more than "path is exactly absent". The fragment check runs
/// against the raw string before any parsing happens: `http::Uri` itself
/// scans off and silently discards a fragment while building the `Uri`
/// value (see its `PathAndQuery` parser), so by the time a `Uri` exists
/// there is no `fragment()` accessor left to consult here — the fragment
/// has already vanished.
fn validate_host_path(host: &str) -> Result<()> {
    if host.contains('#') {
        return Err(RociaDbError::config(format!(
            "RociaDB host must contain only a hostname and port, got a fragment in {host:?}"
        )));
    }
    let uri: http::Uri = host.parse().config_context("invalid upstream host")?;
    let path = uri.path();
    if !path.is_empty() && path != "/" {
        return Err(RociaDbError::config(format!(
            "RociaDB host must contain only a hostname and port, got path {path:?}"
        )));
    }
    if let Some(query) = uri.query() {
        return Err(RociaDbError::config(format!(
            "RociaDB host must contain only a hostname and port, got query {query:?}"
        )));
    }
    Ok(())
}

/// Resolve the connect timeout [`RociaDbBuilder::build`] applies: `explicit`
/// when [`RociaDbBuilder::connect_timeout`] was called, or
/// [`DEFAULT_CONNECT_TIMEOUT`] otherwise — rejecting a zero timeout either
/// way. Extracted as a pure, network-free function (mirrors
/// [`validate_host_path`]) so both the default value and the zero-timeout
/// rejection are unit-testable without ever dialing an upstream.
fn resolve_connect_timeout(explicit: Option<Duration>) -> Result<Duration> {
    let connect_timeout = explicit.unwrap_or(DEFAULT_CONNECT_TIMEOUT);
    if connect_timeout.is_zero() {
        return Err(RociaDbError::config(
            "connect timeout must be greater than zero",
        ));
    }
    Ok(connect_timeout)
}

/// Resolve the per-RPC deadline [`RociaDbBuilder::build`] applies: whatever
/// [`RociaDbBuilder::request_timeout`] was given, or `None` for "no
/// client-side deadline". There is deliberately no default — unlike the
/// connect timeout, a request deadline depends on what the caller's own
/// calls do (a `query_documents` over a large collection is not a
/// `get_document`), so guessing one would break slow-but-healthy calls.
///
/// A zero timeout is rejected, exactly as for the connect timeout: it would
/// mean "every RPC fails instantly", which is never what a caller who
/// reached for this method wanted.
fn resolve_request_timeout(explicit: Option<Duration>) -> Result<Option<Duration>> {
    if explicit.is_some_and(|timeout| timeout.is_zero()) {
        return Err(RociaDbError::config(
            "request timeout must be greater than zero",
        ));
    }
    Ok(explicit)
}

/// Resolve the client-side file size ceiling [`RociaDbBuilder::build`] applies:
/// whatever [`RociaDbBuilder::max_file_bytes`] was given, or
/// [`DEFAULT_MAX_FILE_BYTES`] (5 GiB) otherwise.
///
/// Zero is rejected, exactly as for the two timeouts: the gate rejects
/// `size_bytes > max_file_bytes`, so a zero ceiling would refuse every file
/// with a single byte in it and admit only the empty one — never what a caller
/// who reached for this setter wanted. There is deliberately no *upper* bound:
/// the value mirrors a server setting this client cannot read, so one above the
/// server's own limit is a choice with a known consequence (the failure simply
/// happens server-side) rather than a mistake the SDK should refuse.
fn resolve_max_file_bytes(explicit: Option<u64>) -> Result<u64> {
    let max_file_bytes = explicit.unwrap_or(DEFAULT_MAX_FILE_BYTES);
    if max_file_bytes == 0 {
        return Err(RociaDbError::config(
            "max file bytes must be greater than zero",
        ));
    }
    Ok(max_file_bytes)
}

/// Build the [`RociaDbError::Status`] a per-RPC deadline produces, carrying a
/// real [`tonic::Status`] so [`RociaDbError::code`] reports
/// [`tonic::Code::DeadlineExceeded`] like any other status.
fn deadline_exceeded(operation: &'static str, timeout: Duration) -> RociaDbError {
    RociaDbError::Status {
        operation,
        status: tonic::Status::deadline_exceeded(format!(
            "the client-side request timeout of {}ms expired",
            u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX)
        )),
    }
}

/// Whether `status` is `tonic`'s own report that the `grpc-timeout` header
/// expired, rather than anything the server said.
///
/// tonic's client channel enforces that header locally, through a timeout
/// layer of its own (`GrpcTimeout`, in `tonic::transport::service`) — but it
/// maps the expiry to `CANCELLED`, not `DEADLINE_EXCEEDED`, and it covers the
/// call only up to the response headers. A caller who set
/// [`RociaDbBuilder::request_timeout`] should see one code for one cause
/// whichever layer notices first, so this recognizes tonic's outcome and
/// [`RociaDbClient::attempt`] reports it as the same [`deadline_exceeded`] as
/// its own `tokio::time::timeout`.
///
/// The test is a walk of the status's source chain looking for
/// [`tonic::TimeoutExpired`] rather than a match on the status message:
/// `tonic::Status::try_from_error` keeps the error it was built from as the
/// status's `source`, so the marker type is there to be found (nested inside
/// a `tonic::transport::Error`) and nothing depends on the wording tonic
/// chose. A status the server sent carries no source at all, so a genuine
/// server-sent `CANCELLED` can never match.
fn is_local_deadline_expired(status: &tonic::Status) -> bool {
    let mut source = std::error::Error::source(status);
    while let Some(error) = source {
        if error.is::<tonic::TimeoutExpired>() {
            return true;
        }
        source = error.source();
    }
    false
}

impl Default for RociaDbBuilder {
    fn default() -> Self {
        Self {
            host: Some("http://127.0.0.1:50051".to_string()),
            auth: BuilderAuthConfig::Enabled {
                token_url: None,
                client_id: None,
                client_secret: None,
            },
            connect_timeout: None,
            request_timeout: None,
            tls_config: None,
            http2_keep_alive: None,
            max_file_bytes: None,
            max_decoding_message_size: None,
        }
    }
}

impl RociaDbBuilder {
    /// Create a builder with default settings: host
    /// `http://127.0.0.1:50051`, auth enabled and read from the
    /// `AUTH_TOKEN_URL`, `AUTH_CLIENT_ID` and `AUTH_CLIENT_SECRET`
    /// environment variables unless
    /// [`auth_client_credentials`](Self::auth_client_credentials) supplies
    /// them.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the upstream host (for example `http://127.0.0.1:50051`).
    ///
    /// Only a scheme, host and port are accepted; a path, query string or
    /// fragment is rejected by [`build`](Self::build) rather than silently
    /// dropped when dialing.
    pub fn host(mut self, host: impl Into<String>) -> Self {
        self.host = Some(host.into());
        self
    }

    /// Configure OAuth2 client credentials for upstream auth, overriding
    /// the `AUTH_TOKEN_URL`, `AUTH_CLIENT_ID` and `AUTH_CLIENT_SECRET`
    /// environment variables [`build`](Self::build) would otherwise read.
    ///
    /// `client_secret` is wrapped in a [`SecretString`] the moment it
    /// arrives, so from here on it is redacted in `Debug` output and
    /// zeroized when the builder and the clients built from it are dropped.
    /// The parameter stays `impl Into<String>` so the ordinary cases
    /// (`&str`, `String`, `std::env::var(..)?`) keep working; pass an owned
    /// `String` where you can, since it moves straight into the secret
    /// instead of being copied out of a buffer nothing will scrub. A caller
    /// already holding a `SecretString` hands over
    /// `secret.expose_secret().to_string()` — one deliberate, visible
    /// exposure, which is the point of the type.
    pub fn auth_client_credentials(
        mut self,
        token_url: impl Into<String>,
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
    ) -> Self {
        self.auth = BuilderAuthConfig::Enabled {
            token_url: Some(token_url.into()),
            client_id: Some(client_id.into()),
            client_secret: Some(SecretString::from(client_secret.into())),
        };
        self
    }

    /// Disable auth headers on outgoing requests.
    ///
    /// Intended for a controlled local or test deployment only:
    /// [`build`](Self::build) emits a `warn!` when it takes effect.
    pub fn disable_auth(mut self) -> Self {
        self.auth = BuilderAuthConfig::Disabled;
        self
    }

    /// Set the deadline used while connecting to the upstream host.
    ///
    /// The value is stored as-is here (no validation), the same way
    /// [`host`](Self::host) and
    /// [`auth_client_credentials`](Self::auth_client_credentials) never
    /// validate before [`build`](Self::build) — validation (rejecting a
    /// zero timeout) happens there instead. When this is never called,
    /// `build()` applies a 10-second default unconditionally: without any
    /// timeout at all, `.connect().await` could hang forever against a host
    /// with slow DNS/TCP, which is a robustness gap rather than a mere
    /// convenience.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// Set a deadline for every unary RPC the client issues.
    ///
    /// Opt-in with no default: a request deadline depends on what the
    /// caller's own calls do, so the SDK never invents one. The value is
    /// stored as-is (a zero duration is rejected by
    /// [`build`](Self::build), like the connect timeout, rather than here).
    ///
    /// # How it is enforced
    ///
    /// Two ways at once, per attempt:
    ///
    /// - the `grpc-timeout` header is set on the request, so the **server**
    ///   learns the deadline and can abandon the work instead of finishing a
    ///   call nobody is waiting for. tonic's client channel also enforces
    ///   that header locally, but only up to the response headers;
    /// - the whole call future is wrapped in a `tokio::time::timeout`, which
    ///   additionally covers decoding the response message and its trailers.
    ///
    /// Either way the call fails with [`RociaDbError::Status`] whose
    /// [`code`](RociaDbError::code) is
    /// [`DeadlineExceeded`](tonic::Code::DeadlineExceeded).
    ///
    /// # What it does not cover
    ///
    /// The deadline is **per attempt**, not per call: when auth is enabled
    /// and the first attempt comes back `UNAUTHENTICATED`, the refreshed
    /// retry gets a fresh deadline of its own, so a single call can take up
    /// to twice this long (see [`RociaDbClient::refresh_auth_token`]). The
    /// same is true of each attempt made by
    /// [`RociaDbClient::retry`].
    ///
    /// The file transfers are deliberately **not** covered — neither the calls
    /// that open the two streaming RPCs directly ([`upload_file_stream`],
    /// [`download_file_stream`], [`download_file_range`]) nor the
    /// [`upload_file`], [`upload_file_chunked`], [`download_file`],
    /// [`download_file_verified`] and [`download_file_verified_to`] helpers
    /// built on them (the `stat_file` call the last two make first is a unary
    /// RPC and is covered).
    /// How long a stream the caller is feeding or draining may take is a
    /// property of that stream's own data rate, not of the SDK, and a
    /// deadline meant for a single unary round trip would abort a perfectly
    /// healthy multi-gigabyte transfer. Bound those with a
    /// `tokio::time::timeout` of your own around the call.
    ///
    /// [`upload_file`]: RociaDbClient::upload_file
    /// [`upload_file_chunked`]: RociaDbClient::upload_file_chunked
    /// [`upload_file_stream`]: RociaDbClient::upload_file_stream
    /// [`download_file`]: RociaDbClient::download_file
    /// [`download_file_range`]: RociaDbClient::download_file_range
    /// [`download_file_stream`]: RociaDbClient::download_file_stream
    /// [`download_file_verified`]: RociaDbClient::download_file_verified
    /// [`download_file_verified_to`]: RociaDbClient::download_file_verified_to
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = Some(timeout);
        self
    }

    /// Replace the TLS configuration used when dialing the upstream host.
    ///
    /// Without this, [`build`](Self::build) uses
    /// `ClientTlsConfig::new().with_native_roots()` — the operating system's
    /// trust store, which is also what the OAuth2 HTTP client trusts. Supply
    /// your own to add a private CA
    /// ([`ca_certificate`](ClientTlsConfig::ca_certificate)), to present a
    /// client certificate for mTLS
    /// ([`identity`](ClientTlsConfig::identity)), or to override the name
    /// the server's certificate is verified against
    /// ([`domain_name`](ClientTlsConfig::domain_name)).
    ///
    /// **tonic only applies TLS to an `https://` host.** A configuration
    /// passed here is stored on the endpoint either way, but it has no
    /// effect on a `http://` host: the connector decides whether to wrap the
    /// socket from the URI scheme alone, so a `http://` host silently stays
    /// plaintext. If TLS matters, the host must say `https://`.
    ///
    /// Has no effect on [`build_with_channel`](Self::build_with_channel),
    /// which does no dialing — configure TLS on the channel you build there.
    pub fn tls_config(mut self, tls_config: ClientTlsConfig) -> Self {
        self.tls_config = Some(tls_config);
        self
    }

    /// Send HTTP/2 keep-alive pings on the connection, every `interval`,
    /// closing it when a ping goes `timeout` unanswered.
    ///
    /// Off by default, which is tonic's own default. Turn it on for a client
    /// that holds a connection open through something that silently drops
    /// idle flows — a NAT, a stateful firewall, a cloud load balancer: with
    /// no keep-alive the SDK only discovers the dead connection when the
    /// next RPC fails on it. `keep_alive_while_idle(true)` is implied, so the
    /// pings continue while no RPC is in flight, which is exactly when the
    /// flow would otherwise be reaped.
    ///
    /// Pick an `interval` comfortably shorter than the idle timeout you are
    /// working around (30 s against a 60 s NAT, say) and a `timeout` of a few
    /// seconds. An `interval` far shorter than that wastes a round trip per
    /// tick per connection, and some servers reject pings they consider too
    /// frequent with an HTTP/2 `ENHANCE_YOUR_CALM`.
    ///
    /// Applies to [`build`](Self::build) only, like every other endpoint
    /// setting: [`build_with_channel`](Self::build_with_channel) uses the
    /// channel as given.
    pub fn http2_keep_alive(mut self, interval: Duration, timeout: Duration) -> Self {
        self.http2_keep_alive = Some((interval, timeout));
        self
    }

    /// Set the largest single protobuf message the client will decode, in
    /// bytes, for every one of the four services.
    ///
    /// **Left unset, tonic's own default of 4 MiB applies** — a ceiling this
    /// SDK does not choose and, before this setter existed, could not lift.
    /// It is a limit on one decoded *message*, not on a call or a file: a
    /// download is streamed as many `DownloadResponse` messages and only each
    /// one has to fit, which is why multi-gigabyte
    /// [`max_file_bytes`](Self::max_file_bytes) transfers work against the
    /// 4 MiB default.
    ///
    /// Raise it when a single message can legitimately exceed 4 MiB:
    ///
    /// - one document larger than 4 MiB, from
    ///   [`get_document`](RociaDbClient::get_document);
    /// - a *page* of documents that adds up past it. A listing returns twenty
    ///   items unless you pass a `limit`, so documents averaging 210 KB are
    ///   already over the ceiling in a default-sized page;
    /// - a [`batch_get_documents`](RociaDbClient::batch_get_documents) whose
    ///   documents add up past it — up to a hundred of them at the server's
    ///   default limit;
    /// - a page of [`neighbor_entries_out`](RociaDbClient::neighbor_entries_out)
    ///   or [`neighbor_entries_in`](RociaDbClient::neighbor_entries_in) whose
    ///   node or edge payloads add up past it;
    /// - a server whose download chunks are larger than 4 MiB. The wire
    ///   contract makes no promise about that slicing (see
    ///   [`DownloadResponse`]), so a deployment is free to choose it.
    ///
    /// A message over the ceiling fails the call with a
    /// [`RociaDbError::Status`] of code
    /// [`OutOfRange`](tonic::Code::OutOfRange) and no
    /// [`reason`](RociaDbError::reason): tonic refuses the message as it
    /// arrives, so this is neither a [`RociaDbError::Decode`] nor a
    /// [`RociaDbError::Validation`] — the client cannot know a message was too
    /// big before then. The missing `reason` sets it apart from the server's
    /// `OUT_OF_RANGE` for an offset past the end of a file, which carries
    /// `out_of_range` — but not from a *request* over the server's own size
    /// limit (one rocia-db derives from its `limits.*` settings and never sets
    /// below 4 MiB): the server's tonic refuses that one the same way, no
    /// `reason`, with the same kind of "decoded message length too large"
    /// message. Raising this ceiling does nothing for it; only a smaller
    /// request does. The call usually tells the two apart — an oversized write
    /// is the request, a large read the response — though a
    /// [`query_documents`](RociaDbClient::query_documents) with a large filter
    /// can be either. The message names the limit it applied: when that is
    /// not this ceiling, the server refused the request. The two can be equal
    /// — rocia-db 1.0 at its default limits applies exactly 4 MiB, this
    /// ceiling's default — and then a retry from a client built with a higher
    /// ceiling tells: if it fails again naming the same limit, the server
    /// refused the request. A unary
    /// call returns nothing of its response. A download's messages are its
    /// chunks, so the call that opens the stream succeeds and the first chunk
    /// over the ceiling fails
    /// [`Streaming::message`](tonic::codec::Streaming::message) with that raw
    /// [`Status`]; [`download_file`](RociaDbClient::download_file) and the
    /// verified downloads return it as a [`RociaDbError::Status`].
    ///
    /// # This is a memory bound, so raising it costs something
    ///
    /// The ceiling is what stops a server — or anything able to answer as one
    /// — from making this client allocate for a message it never expected.
    /// Raise it to what your own data actually needs rather than to
    /// `usize::MAX`, and remember that the figure applies per concurrent call.
    ///
    /// Unlike the endpoint settings, this applies to
    /// [`build_with_channel`](Self::build_with_channel) as well: the limit
    /// lives on the generated clients, not on the [`Channel`], so supplying
    /// your own channel does not set it and cannot override it.
    pub fn max_decoding_message_size(mut self, max_decoding_message_size: usize) -> Self {
        self.max_decoding_message_size = Some(max_decoding_message_size);
        self
    }

    /// Set the largest file [`RociaDbClient::upload_file`] and
    /// [`RociaDbClient::upload_file_chunked`] will send, in bytes.
    ///
    /// Defaults to **5 GiB**, which is the default of the server setting this
    /// mirrors (`limits.max_file_bytes`). A file over the limit fails with
    /// [`RociaDbError::Validation`] before a byte goes on the wire, naming both
    /// counts, instead of running an upload the server will refuse.
    ///
    /// # It only mirrors the server's limit
    ///
    /// **The server always has the final say**, and this client cannot read its
    /// configuration. So:
    ///
    /// - set this **below** the server's limit — for example to the smallest
    ///   size your own deployment should ever produce — and you get an
    ///   immediate, local, free rejection instead of a transfer that fails
    ///   after minutes of uploading;
    /// - set it **above** the server's limit and nothing is unlocked: the
    ///   failure simply moves server-side, arriving as an `INVALID_ARGUMENT`
    ///   [`RociaDbError::Status`] once enough of the stream has been sent for
    ///   the server to say so;
    /// - leave it alone and you get the server's *default*, which is right up
    ///   until someone changes it on the server.
    ///
    /// Two things it does not touch: [`RociaDbClient::upload_file_stream`],
    /// which validates nothing at all by design, and the downloads, whose size
    /// is the server's to report rather than the caller's to declare.
    ///
    /// The value is stored as-is here (no validation), exactly as
    /// [`connect_timeout`](Self::connect_timeout) and
    /// [`request_timeout`](Self::request_timeout) are: a zero ceiling is
    /// rejected by [`build`](Self::build) with [`RociaDbError::Config`], and
    /// there is no upper bound to check against.
    pub fn max_file_bytes(mut self, max_file_bytes: u64) -> Self {
        self.max_file_bytes = Some(max_file_bytes);
        self
    }

    /// Build a client connected to the upstream.
    ///
    /// Takes `&self`, so the same builder can be reused to produce several
    /// clients.
    ///
    /// When auth is enabled, this fetches the first token and starts a
    /// background task that refreshes it before it expires (the IdP's
    /// tokens are short-lived — 600 seconds today) for as long as the
    /// returned `RociaDbClient` or any of its clones is kept alive; a
    /// refresh that fails is retried on a short backoff until one succeeds.
    /// Every unary RPC also refreshes and retries once on its own when the
    /// server answers `UNAUTHENTICATED`, and every streaming RPC refreshes
    /// before it opens when its token is nearly expired, so
    /// [`RociaDbClient::refresh_auth_token`] is only needed to drive a
    /// refresh out of band.
    ///
    /// # Errors
    ///
    /// [`RociaDbError::Config`] for anything wrong with the configuration —
    /// a missing or malformed host, a missing `AUTH_*` value, a zero
    /// timeout, a zero [`max_file_bytes`](Self::max_file_bytes), a TLS
    /// configuration the endpoint rejects, an OAuth2 HTTP client that cannot
    /// be built — all detected before any socket is opened, except a missing
    /// `AUTH_*` value, a zero [`request_timeout`](Self::request_timeout) and
    /// the OAuth2 HTTP client, which are checked once the connection is made.
    /// [`RociaDbError::Connection`] when the dial itself fails, and
    /// [`RociaDbError::Auth`] when the IdP does.
    pub async fn build(&self) -> Result<RociaDbClient> {
        let host = self
            .host
            .as_ref()
            .ok_or_else(|| RociaDbError::config("missing upstream host"))?;
        debug!(
            host = %host,
            auth_enabled = !matches!(self.auth, BuilderAuthConfig::Disabled),
            "building rocia db client"
        );
        validate_host_path(host)?;
        let connect_timeout = resolve_connect_timeout(self.connect_timeout)?;
        // Resolved here rather than inside `build_on_channel` so that a zero
        // ceiling is caught before a socket is opened (a zero
        // `request_timeout`, a missing `AUTH_*` value and an OAuth2 HTTP
        // client that cannot be built are only caught after it).
        let max_file_bytes = resolve_max_file_bytes(self.max_file_bytes)?;
        let tls_config = self
            .tls_config
            .clone()
            .unwrap_or_else(|| ClientTlsConfig::new().with_native_roots());
        let mut endpoint = Endpoint::from_shared(host.clone())
            .config_context("invalid upstream host")?
            .tls_config(tls_config)
            .config_context("failed to configure TLS")?
            .connect_timeout(connect_timeout);
        if let Some((interval, timeout)) = self.http2_keep_alive {
            endpoint = endpoint
                .http2_keep_alive_interval(interval)
                .keep_alive_timeout(timeout)
                // Without this, tonic only pings while an RPC is in flight —
                // which is never the case for the idle connection this
                // setting exists to keep alive.
                .keep_alive_while_idle(true);
        }
        let channel = endpoint
            .connect()
            .await
            .connection_context("failed to connect to upstream")?;
        self.build_on_channel(channel, host.clone(), connect_timeout, max_file_bytes)
            .await
    }

    /// Build a client on a [`Channel`] the caller already has, skipping both
    /// host validation and dialing.
    ///
    /// Everything auth-related still happens exactly as in
    /// [`build`](Self::build): the first token is fetched, the background
    /// refresh starts, and the bearer interceptor is installed on all four
    /// service clients. What is skipped is only what belongs to the channel:
    /// the host URL checks, the TLS configuration and the HTTP/2 keep-alive
    /// settings, because the channel handed in has already decided all of
    /// it.
    ///
    /// Use this for a transport `Endpoint` cannot express on its own: a
    /// custom connector (`Endpoint::connect_with_connector`), a Unix domain
    /// socket, a load-balanced `Channel::balance_list`, or an in-process
    /// server in a test. A lazy channel
    /// (`Endpoint::connect_lazy`) works too, and moves the first connection
    /// attempt to the first RPC.
    ///
    /// Both timeouts are still read and still validated.
    /// [`request_timeout`](Self::request_timeout) applies to every unary RPC
    /// however the channel was built, and
    /// [`connect_timeout`](Self::connect_timeout) is what the OAuth2 HTTP
    /// client uses to reach the IdP — the one connection this method does
    /// open itself. So is
    /// [`max_file_bytes`](Self::max_file_bytes), which is a client-side check
    /// and has nothing to do with the transport.
    ///
    /// [`Debug`](std::fmt::Debug) on the returned client reports the host
    /// *configured on the builder*, which here is only a label — the channel
    /// decides where the requests actually go.
    pub async fn build_with_channel(&self, channel: Channel) -> Result<RociaDbClient> {
        let host = self
            .host
            .clone()
            .unwrap_or_else(|| "<caller-supplied channel>".to_string());
        debug!(
            host = %host,
            auth_enabled = !matches!(self.auth, BuilderAuthConfig::Disabled),
            "building rocia db client on a caller-supplied channel"
        );
        let connect_timeout = resolve_connect_timeout(self.connect_timeout)?;
        let max_file_bytes = resolve_max_file_bytes(self.max_file_bytes)?;
        self.build_on_channel(channel, host, connect_timeout, max_file_bytes)
            .await
    }

    /// The half of building a client that has nothing to do with the
    /// channel: resolve the request timeout, set up authentication, and wrap
    /// the channel in the four generated service clients.
    ///
    /// Shared by [`build`](Self::build) and
    /// [`build_with_channel`](Self::build_with_channel) so the token-manager
    /// setup — which is where the subtle parts are (environment fallbacks, a
    /// timeout-carrying HTTP client, the background refresh guard the client
    /// must keep alive) — exists exactly once.
    ///
    /// `connect_timeout` and `max_file_bytes` are passed in rather than
    /// re-resolved: both callers have already validated them — `build` because
    /// it dials with the first, and because a `Config` failure of either must
    /// be reported before it opens a socket.
    async fn build_on_channel(
        &self,
        channel: Channel,
        host: String,
        connect_timeout: Duration,
        max_file_bytes: u64,
    ) -> Result<RociaDbClient> {
        let request_timeout = resolve_request_timeout(self.request_timeout)?;
        let (interceptor, token_manager, token_refresh_guard) = match &self.auth {
            BuilderAuthConfig::Disabled => {
                warn!(host = %host, "building rocia db client with auth disabled");
                (BearerInterceptor::disabled(), None, None)
            }
            BuilderAuthConfig::Enabled {
                token_url,
                client_id,
                client_secret,
            } => {
                let token_url = token_url
                    .clone()
                    .or_else(|| env::var(AUTH_TOKEN_URL_ENV).ok())
                    .ok_or_else(|| {
                        RociaDbError::config("missing auth token url (set AUTH_TOKEN_URL)")
                    })?;
                let client_id = client_id
                    .clone()
                    .or_else(|| env::var(AUTH_CLIENT_ID_ENV).ok())
                    .ok_or_else(|| {
                        RociaDbError::config("missing auth client id (set AUTH_CLIENT_ID)")
                    })?;
                let client_secret = client_secret
                    .clone()
                    .or_else(|| {
                        env::var(AUTH_CLIENT_SECRET_ENV)
                            .ok()
                            .map(SecretString::from)
                    })
                    .ok_or_else(|| {
                        RociaDbError::config("missing auth client secret (set AUTH_CLIENT_SECRET)")
                    })?;

                // Both timeouts matter: without them a token endpoint that
                // accepts the connection and never answers would hang this
                // `build()` — and every later refresh, each holding the
                // refresh lock — indefinitely.
                let http = reqwest::Client::builder()
                    .connect_timeout(connect_timeout)
                    .timeout(OAUTH_HTTP_REQUEST_TIMEOUT)
                    .build()
                    .config_context("failed to build the OAuth2 HTTP client")?;

                // `token_url`/`client_id` are deliberately not logged here:
                // they expose the auth infrastructure (IdP endpoint, OAuth2
                // client identity) in any log pipeline configured at debug
                // level.
                debug!(host = %host, "initializing upstream token manager");
                let token_manager = TokenManager::new(http, token_url, client_id, client_secret)
                    .await
                    .auth_context("failed to initialize token manager")?;
                let interceptor = token_manager.interceptor();
                // Without a background refresh, the IdP token would simply
                // expire after its `expires_in` (600s here). Start it now
                // and keep the guard alive inside the client for as long as
                // it (or any clone of it) exists.
                let refresh_interval = token_manager.refresh_interval();
                debug!(
                    host = %host,
                    refresh_interval_secs = refresh_interval.as_secs(),
                    "starting background token refresh"
                );
                let guard = token_manager.spawn_refresh(refresh_interval);
                (interceptor, Some(token_manager), Some(Arc::new(guard)))
            }
        };
        let mut upstream_document =
            DocumentServiceClient::with_interceptor(channel.clone(), interceptor.clone());
        let mut upstream_graph =
            GraphServiceClient::with_interceptor(channel.clone(), interceptor.clone());
        let mut upstream_file =
            FileServiceClient::with_interceptor(channel.clone(), interceptor.clone());
        let mut upstream_tenant = TenantServiceClient::with_interceptor(channel, interceptor);
        // Applied to all four clients or to none: the ceiling is a property of
        // the connection the caller configured, not of one service, and a limit
        // that held for documents but not for graph reads would be a trap.
        if let Some(limit) = self.max_decoding_message_size {
            upstream_document = upstream_document.max_decoding_message_size(limit);
            upstream_graph = upstream_graph.max_decoding_message_size(limit);
            upstream_file = upstream_file.max_decoding_message_size(limit);
            upstream_tenant = upstream_tenant.max_decoding_message_size(limit);
        }
        Ok(RociaDbClient {
            upstream_document,
            upstream_graph,
            upstream_file,
            upstream_tenant,
            host: Arc::from(host.as_str()),
            request_timeout,
            max_file_bytes,
            token_manager,
            _token_refresh_guard: token_refresh_guard,
        })
    }
}

impl RociaDbClient {
    /// Force an immediate refresh of the upstream auth token.
    ///
    /// **Every unary RPC already does this for you**, once, whenever the
    /// server answers `UNAUTHENTICATED`: the token is refreshed (coalesced
    /// with any concurrent refresh) and the call is re-issued a single time,
    /// so a caller normally sees that status only when the retry failed too.
    /// [`RociaDbClient::upload_file`] and the opening call of
    /// [`RociaDbClient::download_file_stream`] and
    /// [`RociaDbClient::download_file_range`] do the same, and every
    /// streaming call refreshes up front when its token is nearly expired.
    /// A background task also refreshes the token before it expires, and
    /// retries on a short backoff when a refresh fails.
    ///
    /// What is left for this method is the out-of-band cases: a token you
    /// know has been revoked, a credential rotation you want to pick up
    /// immediately, an [`upload_file_chunked`](RociaDbClient::upload_file_chunked)
    /// or [`upload_file_stream`](RociaDbClient::upload_file_stream) that failed
    /// with `UNAUTHENTICATED` (a request stream the caller has handed over
    /// cannot be replayed for them, so those two are the only calls left
    /// without an automatic retry), or code that wants to pay the refresh cost
    /// up front rather than on the next call.
    ///
    /// `UNAUTHENTICATED` is the renewal signal, as opposed to
    /// `PERMISSION_DENIED`, which means the token is valid but lacks the
    /// required scope — refreshing it will not help. A no-op returning
    /// `Ok(())` when the client was built with
    /// [`RociaDbBuilder::disable_auth`].
    pub async fn refresh_auth_token(&self) -> Result<()> {
        match &self.token_manager {
            Some(manager) => manager.refresh_now().await,
            None => Ok(()),
        }
    }

    /// Signal that the cached upstream auth token should no longer be
    /// trusted, without waiting for a fresh one.
    ///
    /// This is the lazy counterpart to
    /// [`RociaDbClient::refresh_auth_token`]: it is **synchronous** and
    /// returns immediately — it only wakes the background refresh task
    /// (started by [`RociaDbBuilder::build`]) so it refreshes at the next
    /// opportunity, instead of making the caller pay for the network round
    /// trip. Prefer this over [`RociaDbClient::refresh_auth_token`] when
    /// you just want to mark the token stale (for example, from a
    /// fire-and-forget error handler) rather than block until a new one is
    /// in hand before retrying. A no-op when the client was built with
    /// [`RociaDbBuilder::disable_auth`].
    pub fn invalidate_auth_token(&self) {
        if let Some(manager) = &self.token_manager {
            manager.request_refresh();
        }
    }

    /// Issue one unary RPC: wrap `message` in a [`tonic::Request`], apply
    /// the per-RPC deadline, hand it to `call`, refresh-and-retry once on
    /// `UNAUTHENTICATED`, and map a non-OK [`tonic::Status`] into
    /// [`RociaDbError::Status`] tagged with `operation`.
    ///
    /// Every unary call in the crate goes through here — including the ones
    /// the batch helpers ([`RociaDbClient::put_nodes`],
    /// [`RociaDbClient::add_edges`]) and the neighbor-node fan-out issue
    /// one per item.
    ///
    /// That single choke point is the point: both behaviours below are
    /// properties of "any unary RPC", and belong here rather than repeated
    /// at twenty call sites. The deadline is the half that is genuinely
    /// unary-only; the refresh-and-retry half is shared with the opening call
    /// of the `Download` stream through
    /// [`RociaDbClient::attempt_with_replay`], and with
    /// [`RociaDbClient::upload_file`]'s replay of its own request stream
    /// through [`RociaDbClient::refresh_for_replay`].
    ///
    /// # Deadline
    ///
    /// When [`RociaDbBuilder::request_timeout`] was set, each attempt both
    /// carries a `grpc-timeout` header (so the server can abandon the work)
    /// and is wrapped in a `tokio::time::timeout` (which also covers
    /// decoding the response body, unlike tonic's own header-phase
    /// enforcement). Both paths surface the same
    /// `DEADLINE_EXCEEDED`-carrying error.
    ///
    /// # Refresh-and-retry on `UNAUTHENTICATED`
    ///
    /// With auth enabled, a first attempt answered `UNAUTHENTICATED` — the
    /// status the server uses to mean "renew your token" — triggers
    /// [`TokenManager::refresh_now`](auth::TokenManager::refresh_now), which
    /// coalesces with any refresh already in flight, and the call is
    /// re-issued exactly once. Never more than once: a second
    /// `UNAUTHENTICATED` against a token minted moments earlier is a
    /// credential or scope problem that looping cannot fix. If the refresh
    /// itself fails, the *original* `UNAUTHENTICATED` is returned (it
    /// describes what the caller actually asked for) and the refresh failure
    /// is reported as a `warn!`.
    pub(crate) async fn unary<Req, Resp, F, Fut>(
        &self,
        operation: &'static str,
        message: Req,
        call: F,
    ) -> Result<Resp>
    where
        Req: Clone,
        F: Fn(tonic::Request<Req>) -> Fut,
        Fut: Future<Output = std::result::Result<tonic::Response<Resp>, tonic::Status>>,
    {
        self.attempt_with_replay(operation, message, self.request_timeout, call)
            .await
    }

    /// Open one server-streaming RPC — in this crate, `Download` — with the
    /// same refresh-and-retry as [`RociaDbClient::unary`] and **no** per-RPC
    /// deadline.
    ///
    /// Only the *opening* call is covered, which is exactly the call this
    /// returns: tonic resolves a server-streaming request once the response
    /// headers arrive, and a server that rejects the call outright answers
    /// with a trailers-only response (the `grpc-status` in the headers), which
    /// tonic turns into an `Err` from this very future — before a single
    /// message exists. An `UNAUTHENTICATED` rejection is therefore replayable
    /// on identical terms to a unary call: nothing has been handed to the
    /// caller and nothing has been consumed. A status that arrives *later*,
    /// in the stream's trailers, reaches the caller through
    /// [`Streaming::message`](tonic::codec::Streaming::message) and is none of
    /// this function's business.
    ///
    /// # Why no deadline
    ///
    /// [`RociaDbBuilder::request_timeout`] is deliberately not applied, and
    /// that is a decision about the `grpc-timeout` header rather than about
    /// the local `tokio::time::timeout`. The header would announce a deadline
    /// for the whole RPC, and how long a download takes is a property of the
    /// file's size and the link, not of a round trip.
    ///
    /// Two concrete consequences, the first verified against tonic 0.14:
    /// tonic's own server enforces the header through the same
    /// `GrpcTimeout` layer as its client, and that layer only races the future
    /// that produces the response *headers* — so against a tonic server the
    /// header would not truncate a slow body, but it *would* kill a download
    /// whose first response header takes longer than the deadline (a cold
    /// file, a slow storage seek), reporting `CANCELLED` on a transfer that
    /// was merely slow to start. And the gRPC specification makes
    /// `grpc-timeout` a deadline for the entire call, so a server that
    /// implements it that way — most do — would cut the stream mid-body once
    /// it expired, turning a healthy multi-gigabyte transfer into a truncated
    /// one. Callers who want a bound on a transfer wrap the whole thing in a
    /// `tokio::time::timeout` of their own, which is what the public docs say.
    pub(crate) async fn server_streaming<Req, Resp, F, Fut>(
        &self,
        operation: &'static str,
        message: Req,
        call: F,
    ) -> Result<Resp>
    where
        Req: Clone,
        F: Fn(tonic::Request<Req>) -> Fut,
        Fut: Future<Output = std::result::Result<tonic::Response<Resp>, tonic::Status>>,
    {
        self.attempt_with_replay(operation, message, None, call)
            .await
    }

    /// The replay core shared by [`RociaDbClient::unary`] and
    /// [`RociaDbClient::server_streaming`]: one attempt under `timeout`, and
    /// on `UNAUTHENTICATED` one token refresh followed by exactly one more
    /// attempt. `timeout` is a parameter rather than a read of
    /// [`RociaDbClient::request_timeout`] precisely so the two callers can
    /// differ on the deadline while sharing every rule about the replay.
    ///
    /// This is why `Req: Clone`: the first attempt consumes `message`, so a
    /// replay needs a copy made beforehand. The clone happens only when auth
    /// is enabled — with `disable_auth()` no refresh exists, nothing can be
    /// replayed, and every RPC in the crate would otherwise pay for a copy
    /// that is never read.
    ///
    /// `call` takes the whole `tonic::Request` (not just the message) so this
    /// function and [`RociaDbClient::attempt`] stay the only places that touch
    /// per-call metadata and extensions. It is `Fn`, not `FnOnce`, for the
    /// same replay reason.
    async fn attempt_with_replay<Req, Resp, F, Fut>(
        &self,
        operation: &'static str,
        message: Req,
        timeout: Option<Duration>,
        call: F,
    ) -> Result<Resp>
    where
        Req: Clone,
        F: Fn(tonic::Request<Req>) -> Fut,
        Fut: Future<Output = std::result::Result<tonic::Response<Resp>, tonic::Status>>,
    {
        let replay = self.token_manager.as_ref().map(|_| Clone::clone(&message));
        let error = match self.attempt(operation, message, timeout, &call).await {
            Ok(response) => return Ok(response),
            Err(error) => error,
        };
        // A token manager is present exactly when auth is enabled, which is
        // exactly when `replay` was cloned above — so this never falls through
        // in practice, and returning the original error is the right answer if
        // it ever did.
        let Some(replay) = replay else {
            return Err(error);
        };
        if !self.refresh_for_replay(operation, &error).await {
            return Err(error);
        }
        self.attempt(operation, replay, timeout, &call).await
    }

    /// Whether `error` is an `UNAUTHENTICATED` the caller should replay once,
    /// refreshing the token here if so.
    ///
    /// The one place the crate's "refresh once, then replay once" rule lives.
    /// [`RociaDbClient::attempt_with_replay`] uses it for every unary RPC and
    /// for the `Download` stream's opening call, and
    /// [`RociaDbClient::upload_file`] uses it directly, because its request is
    /// a *stream* and so has to be rebuilt rather than cloned — but must
    /// follow exactly the same rules.
    ///
    /// `false` for anything other than `UNAUTHENTICATED`, `false` when auth is
    /// disabled (there is no token to refresh and nothing a replay could
    /// change), and `false` when the refresh itself failed — which is also the
    /// one case that emits a `warn!`, since the original `UNAUTHENTICATED`
    /// that the caller then returns says nothing about why no new token could
    /// be had. Never loops: one call, one refresh, and the decision is the
    /// caller's to act on once.
    pub(crate) async fn refresh_for_replay(
        &self,
        operation: &'static str,
        error: &RociaDbError,
    ) -> bool {
        if !error.is_unauthenticated() {
            return false;
        }
        let Some(manager) = &self.token_manager else {
            return false;
        };
        debug!(
            operation,
            "upstream rejected the call as unauthenticated; refreshing the token and retrying once"
        );
        if let Err(refresh_error) = manager.refresh_now().await {
            warn!(
                operation,
                error = %refresh_error,
                "refreshing the auth token after an UNAUTHENTICATED response failed; returning \
                 the original error"
            );
            return false;
        }
        true
    }

    /// Refresh the auth token before a streaming RPC when little of its
    /// lifetime is left, and carry on regardless of whether that worked.
    ///
    /// The pre-flight half of what the streaming RPCs get in place of the
    /// refresh-and-retry a unary RPC enjoys. A no-op when auth is disabled,
    /// and — thanks to
    /// [`TokenManager::ensure_fresh`](auth::TokenManager::ensure_fresh) — a
    /// clock read and nothing more whenever more than
    /// [`STREAMING_TOKEN_REFRESH_MARGIN`] of the cached token's lifetime
    /// remains, which is the normal case.
    ///
    /// A failed refresh is a `warn!` and not an error: the cached token is
    /// still there and may well still be valid (the background refresh task
    /// may simply have hit a blip, or the margin may be nowhere near the real
    /// expiry), so failing the caller's upload or download over it would turn
    /// a working call into a broken one. If the token really is finished, the
    /// server says `UNAUTHENTICATED` and that reaches the caller.
    pub(crate) async fn refresh_token_before_stream(&self, operation: &'static str) {
        let Some(manager) = &self.token_manager else {
            return;
        };
        if let Err(error) = manager.ensure_fresh(STREAMING_TOKEN_REFRESH_MARGIN).await {
            warn!(
                operation,
                error = %error,
                "refreshing the auth token before a streaming RPC failed; continuing with the \
                 cached token"
            );
        }
    }

    /// One attempt at an RPC, with `timeout` applied as the per-attempt
    /// deadline (`None` for no client-side deadline at all).
    ///
    /// Split out of [`RociaDbClient::attempt_with_replay`] because the
    /// refresh-and-retry path needs to run it twice, and each attempt must get
    /// its own deadline: a retry that inherited the first attempt's remaining
    /// budget would routinely be born already expired.
    async fn attempt<Req, Resp, F, Fut>(
        &self,
        operation: &'static str,
        message: Req,
        timeout: Option<Duration>,
        call: &F,
    ) -> Result<Resp>
    where
        F: Fn(tonic::Request<Req>) -> Fut,
        Fut: Future<Output = std::result::Result<tonic::Response<Resp>, tonic::Status>>,
    {
        let mut request = tonic::Request::new(message);
        let Some(timeout) = timeout else {
            return Ok(call(request).await.status_context(operation)?.into_inner());
        };
        // Tells the server the deadline (it can then stop work nobody is
        // waiting for) and arms tonic's own client-side `grpc-timeout`
        // layer, which covers the call up to the response headers.
        request.set_timeout(timeout);
        // The outer timeout additionally covers decoding the response
        // message and reading its trailers, which happen after tonic's layer
        // has already resolved.
        match tokio::time::timeout(timeout, call(request)).await {
            Err(_elapsed) => Err(deadline_exceeded(operation, timeout)),
            Ok(Err(status)) if is_local_deadline_expired(&status) => {
                Err(deadline_exceeded(operation, timeout))
            }
            Ok(outcome) => Ok(outcome.status_context(operation)?.into_inner()),
        }
    }
}

/// Helpers shared by the unit tests of several modules.
#[cfg(test)]
pub(crate) mod test_support {
    use super::{
        BearerInterceptor, DocumentServiceClient, FileServiceClient, GraphServiceClient,
        RociaDbClient, TenantServiceClient,
    };
    use std::sync::Arc;
    use tonic::transport::Endpoint;

    /// A `RociaDbClient` wired to a channel that never actually dials
    /// (`Endpoint::connect_lazy` performs no I/O — it only builds a
    /// connector that would try to connect on the *first real RPC*). Used
    /// to test the client-side gating that must reject a request before
    /// ever reaching the network — if such a test regressed and the
    /// gating ran too late, it would hang or fail against the unreachable
    /// `127.0.0.1:1` host instead of returning promptly.
    pub(crate) fn lazy_test_client() -> RociaDbClient {
        lazy_test_client_with(None, super::DEFAULT_MAX_FILE_BYTES)
    }

    /// [`lazy_test_client`] with an explicit per-RPC deadline, for the tests
    /// that exercise the deadline path in `RociaDbClient::attempt`.
    pub(crate) fn lazy_test_client_with_request_timeout(
        request_timeout: Option<std::time::Duration>,
    ) -> RociaDbClient {
        lazy_test_client_with(request_timeout, super::DEFAULT_MAX_FILE_BYTES)
    }

    /// [`lazy_test_client`] with an explicit client-side file size ceiling, for
    /// the tests that prove the upload gate reads the client's own limit
    /// without ever reaching the network.
    pub(crate) fn lazy_test_client_with_max_file_bytes(max_file_bytes: u64) -> RociaDbClient {
        lazy_test_client_with(None, max_file_bytes)
    }

    /// The one place the never-dialed client is assembled, so a new field on
    /// [`RociaDbClient`] has exactly one test-side construction to update.
    fn lazy_test_client_with(
        request_timeout: Option<std::time::Duration>,
        max_file_bytes: u64,
    ) -> RociaDbClient {
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let interceptor = BearerInterceptor::disabled();
        RociaDbClient {
            upstream_document: DocumentServiceClient::with_interceptor(
                channel.clone(),
                interceptor.clone(),
            ),
            upstream_graph: GraphServiceClient::with_interceptor(
                channel.clone(),
                interceptor.clone(),
            ),
            upstream_file: FileServiceClient::with_interceptor(
                channel.clone(),
                interceptor.clone(),
            ),
            upstream_tenant: TenantServiceClient::with_interceptor(channel, interceptor),
            host: Arc::from("http://127.0.0.1:1"),
            request_timeout,
            max_file_bytes,
            token_manager: None,
            _token_refresh_guard: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        DEFAULT_CONNECT_TIMEOUT, DEFAULT_MAX_FILE_BYTES, Endpoint, OAUTH_HTTP_REQUEST_TIMEOUT,
        RociaDbBuilder, RociaDbClient, WriteOptions, deadline_exceeded, is_local_deadline_expired,
        page_request, resolve_connect_timeout, resolve_max_file_bytes, resolve_request_timeout,
        validate_host_path,
    };
    use crate::RociaDbError;
    use crate::test_support::{lazy_test_client, lazy_test_client_with_request_timeout};
    use std::time::Duration;

    #[test]
    fn client_is_send_sync_so_an_arc_needs_no_mutex() {
        // `RociaDbClient` methods take `&self`, not `&mut self` (each call
        // clones the cheap, Arc-backed inner service client before issuing
        // its RPC). This is only sound to share across tasks if the type is
        // both `Send` and `Sync`: a plain compile-time trait assertion, not
        // a runtime check, but it locks in the intent so a future field
        // that breaks it fails the build instead of shipping silently.
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<RociaDbClient>();
        assert_send_sync::<std::sync::Arc<RociaDbClient>>();
    }

    // `page_request`'s None-defaults case and its zero-limit rejection are
    // exercised elsewhere (`graph::tests`), but neither covers the common
    // case of a caller-supplied limit and cursor actually reaching the
    // `PageRequest` unchanged — the one behavior every paginated RPC in this
    // crate depends on.
    #[test]
    fn page_request_passes_through_an_explicit_limit_and_cursor_unchanged() {
        let page = page_request(Some(75), Some("cursor-x"))
            .expect("a positive limit with a cursor must be accepted")
            .expect("a page request must always be produced");
        assert_eq!(page.limit, Some(75));
        assert_eq!(page.cursor, "cursor-x");
    }

    #[test]
    fn write_options_default_to_no_request_id() {
        assert_eq!(WriteOptions::new(), WriteOptions::default());
        assert!(WriteOptions::new().request_id.is_none());
    }

    #[test]
    fn write_options_with_request_id_is_chainable_and_readable() {
        let options = WriteOptions::new().with_request_id("retry-1");
        assert_eq!(options.request_id.as_deref(), Some("retry-1"));
    }

    #[test]
    fn host_path_validation_accepts_a_host_with_no_path_component() {
        validate_host_path("http://127.0.0.1:50051").expect("an absent path must be accepted");
    }

    #[test]
    fn host_path_validation_accepts_a_bare_root_path() {
        validate_host_path("http://127.0.0.1:50051/").expect("a bare \"/\" must be accepted");
    }

    #[test]
    fn host_path_validation_rejects_a_host_carrying_a_leftover_path() {
        let error = validate_host_path("http://127.0.0.1:50051/v1")
            .expect_err("a host with a non-root path must be rejected");
        assert!(matches!(error, RociaDbError::Config { .. }));
        assert!(
            error.to_string().contains("/v1"),
            "the error should name the offending path, got: {error}"
        );
    }

    #[test]
    fn host_path_validation_rejects_a_host_carrying_a_leftover_query_string() {
        // A query string parses with `path() == "/"`, so without a
        // dedicated check it would sail through the path-only validation
        // and tonic would silently drop it when dialing.
        let error = validate_host_path("http://127.0.0.1:50051?debug=1")
            .expect_err("a host with a query string must be rejected");
        assert!(matches!(error, RociaDbError::Config { .. }));
        assert!(
            error.to_string().contains("debug=1"),
            "the error should name the offending query, got: {error}"
        );
    }

    #[test]
    fn host_path_validation_rejects_a_host_carrying_a_leftover_fragment() {
        let error = validate_host_path("http://127.0.0.1:50051#note")
            .expect_err("a host with a fragment must be rejected");
        assert!(matches!(error, RociaDbError::Config { .. }));
        assert!(
            error.to_string().contains('#'),
            "the error should mention the fragment, got: {error}"
        );
    }

    #[test]
    fn default_connect_timeout_is_ten_seconds() {
        assert_eq!(DEFAULT_CONNECT_TIMEOUT, Duration::from_secs(10));
    }

    #[test]
    fn the_oauth_http_client_timeout_is_documented_and_finite() {
        // The point of the constant is that it exists at all: a
        // `reqwest::Client` with no timeout turns an unresponsive IdP into a
        // permanent hang inside `build()` and every later refresh.
        assert_eq!(OAUTH_HTTP_REQUEST_TIMEOUT, Duration::from_secs(30));
    }

    #[test]
    fn resolve_connect_timeout_falls_back_to_the_default_when_unset() {
        let timeout =
            resolve_connect_timeout(None).expect("the default timeout must always be accepted");
        assert_eq!(timeout, DEFAULT_CONNECT_TIMEOUT);
    }

    #[test]
    fn resolve_connect_timeout_accepts_a_caller_supplied_positive_value() {
        let timeout = resolve_connect_timeout(Some(Duration::from_secs(3)))
            .expect("a positive explicit timeout must be accepted");
        assert_eq!(timeout, Duration::from_secs(3));
    }

    #[test]
    fn resolve_connect_timeout_rejects_zero() {
        let error = resolve_connect_timeout(Some(Duration::ZERO))
            .expect_err("a zero connect timeout must be rejected");
        assert!(matches!(error, RociaDbError::Config { .. }));
        assert!(error.to_string().contains("greater than zero"));
    }

    #[test]
    fn resolve_request_timeout_has_no_default_and_rejects_zero() {
        // Unlike the connect timeout, an absent request timeout stays absent:
        // the SDK must not invent a deadline for calls whose duration it
        // cannot predict.
        assert_eq!(
            resolve_request_timeout(None).expect("an absent request timeout must be accepted"),
            None
        );
        assert_eq!(
            resolve_request_timeout(Some(Duration::from_secs(4)))
                .expect("a positive explicit timeout must be accepted"),
            Some(Duration::from_secs(4))
        );
        let error = resolve_request_timeout(Some(Duration::ZERO))
            .expect_err("a zero request timeout must be rejected");
        assert!(matches!(error, RociaDbError::Config { .. }));
        assert!(error.to_string().contains("greater than zero"));
    }

    #[test]
    fn resolve_max_file_bytes_defaults_to_the_servers_five_gibibyte_default() {
        assert_eq!(
            resolve_max_file_bytes(None).expect("the default limit must always be accepted"),
            DEFAULT_MAX_FILE_BYTES
        );
        assert_eq!(DEFAULT_MAX_FILE_BYTES, 5 * 1024 * 1024 * 1024);
    }

    #[test]
    fn resolve_max_file_bytes_passes_an_explicit_value_through_in_both_directions() {
        // Deliberately no upper bound: the value mirrors a server setting this
        // client cannot read, so one above the server's own limit is a choice
        // whose consequence is a server-side failure, not a mistake to refuse.
        assert_eq!(
            resolve_max_file_bytes(Some(1)).expect("one byte is a usable, if strict, limit"),
            1
        );
        assert_eq!(
            resolve_max_file_bytes(Some(64 * 1024 * 1024))
                .expect("a limit below the default must be accepted"),
            64 * 1024 * 1024
        );
        assert_eq!(
            resolve_max_file_bytes(Some(DEFAULT_MAX_FILE_BYTES * 4))
                .expect("a limit above the default must be accepted too"),
            DEFAULT_MAX_FILE_BYTES * 4
        );
    }

    #[test]
    fn resolve_max_file_bytes_rejects_zero() {
        let error =
            resolve_max_file_bytes(Some(0)).expect_err("a zero file size ceiling must be rejected");
        assert!(matches!(error, RociaDbError::Config { .. }));
        assert!(error.to_string().contains("greater than zero"));
    }

    #[test]
    fn builder_max_file_bytes_setter_stores_the_value_unvalidated() {
        // Same contract as `connect_timeout` / `request_timeout`: the setter
        // only records, `build()` validates. Unset means the documented 5 GiB
        // default rather than "no limit".
        assert_eq!(RociaDbBuilder::new().max_file_bytes, None);
        assert_eq!(
            RociaDbBuilder::new().max_file_bytes(0).max_file_bytes,
            Some(0)
        );
        assert_eq!(
            RociaDbBuilder::new().max_file_bytes(4096).max_file_bytes,
            Some(4096)
        );
    }

    #[tokio::test]
    async fn build_with_channel_carries_the_max_file_bytes_onto_the_client() {
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let client = RociaDbBuilder::new()
            .disable_auth()
            .max_file_bytes(32 * 1024)
            .build_with_channel(channel)
            .await
            .expect("a lazy channel with auth disabled must build");
        assert_eq!(client.max_file_bytes, 32 * 1024);

        // And a builder that never mentions it produces the default, not zero.
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let default_client = RociaDbBuilder::new()
            .disable_auth()
            .build_with_channel(channel)
            .await
            .expect("a lazy channel with auth disabled must build");
        assert_eq!(default_client.max_file_bytes, DEFAULT_MAX_FILE_BYTES);
    }

    #[tokio::test]
    async fn build_rejects_a_zero_max_file_bytes_before_any_network_call() {
        // Rejected on the same terms as a zero timeout, and just as early:
        // `Config`, promptly, against a host that is never dialed.
        let error = RociaDbBuilder::new()
            .host("http://127.0.0.1:1")
            .disable_auth()
            .max_file_bytes(0)
            .build()
            .await
            .expect_err("a zero file size ceiling must fail build()");
        assert!(matches!(error, RociaDbError::Config { .. }));

        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let error = RociaDbBuilder::new()
            .disable_auth()
            .max_file_bytes(0)
            .build_with_channel(channel)
            .await
            .expect_err("a zero file size ceiling must fail build_with_channel() too");
        assert!(matches!(error, RociaDbError::Config { .. }));
    }

    #[test]
    fn a_deadline_surfaces_as_a_status_error_reporting_deadline_exceeded() {
        let error = deadline_exceeded("failed to get document", Duration::from_millis(1500));
        assert_eq!(error.code(), Some(tonic::Code::DeadlineExceeded));
        let message = error.to_string();
        assert!(
            message.contains("failed to get document"),
            "the operation must still be named, got: {message}"
        );
        assert!(
            message.contains("1500ms"),
            "the expired deadline should be readable, got: {message}"
        );
    }

    #[test]
    fn tonics_own_grpc_timeout_expiry_is_recognised_and_nothing_else_is() {
        // This is the status tonic's client-side `grpc-timeout` layer
        // produces: `CANCELLED`, not `DEADLINE_EXCEEDED`, which is exactly
        // why `attempt` normalizes it. The assertion on the code documents
        // tonic's mapping, so a version that changes it shows up here.
        let from_tonic = tonic::Status::from_error(Box::new(tonic::TimeoutExpired(())));
        assert_eq!(from_tonic.code(), tonic::Code::Cancelled);
        assert!(
            is_local_deadline_expired(&from_tonic),
            "a status built from TimeoutExpired must be recognised through its source chain"
        );

        // A status the server sent carries no source at all, so a genuine
        // server-sent CANCELLED — even one worded like tonic's — must pass
        // through untouched.
        assert!(!is_local_deadline_expired(&tonic::Status::cancelled(
            "client cancelled the call"
        )));
        assert!(!is_local_deadline_expired(&tonic::Status::cancelled(
            "Timeout expired"
        )));
        assert!(!is_local_deadline_expired(&tonic::Status::aborted(
            "write conflict, retry"
        )));
    }

    #[tokio::test]
    async fn a_request_timeout_fires_against_a_host_that_accepts_and_never_answers() {
        // A plain TCP listener that accepts the connection and then says
        // nothing: the HTTP/2 handshake never completes, so tonic's own
        // `grpc-timeout` layer — which only arms once the connection is
        // ready, inside `Connection::call` — never gets a chance to fire.
        // Only the SDK's own `tokio::time::timeout` can end this call, which
        // is precisely why it wraps the whole future rather than trusting
        // the header alone.
        let listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("binding an ephemeral port");
        let address = listener.local_addr().expect("the bound address");
        let accepting = std::thread::spawn(move || {
            // Hold the accepted socket open (dropping it would send a FIN
            // and let the client fail early for the wrong reason) for longer
            // than the deadline under test, then let the thread end.
            let held = listener.incoming().next().and_then(std::result::Result::ok);
            std::thread::sleep(Duration::from_secs(2));
            drop(held);
        });

        let channel = Endpoint::from_shared(format!("http://{address}"))
            .expect("a loopback address must parse as an endpoint")
            .connect_lazy();
        let client = RociaDbBuilder::new()
            .disable_auth()
            .request_timeout(Duration::from_millis(150))
            .build_with_channel(channel)
            .await
            .expect("a lazy channel with auth disabled must build");

        let started = std::time::Instant::now();
        let error = client
            .list_tenants(Some(1), None)
            .await
            .expect_err("a silent server must not let the call hang");
        let elapsed = started.elapsed();
        assert_eq!(
            error.code(),
            Some(tonic::Code::DeadlineExceeded),
            "an expired request timeout must surface as DEADLINE_EXCEEDED, got: {error}"
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "the deadline must fire promptly, took {elapsed:?}"
        );
        accepting
            .join()
            .expect("the listener thread must not panic");
    }

    #[tokio::test]
    async fn a_request_timeout_bounds_a_unary_call_against_an_unreachable_host() {
        // The channel is lazy and 127.0.0.1:1 refuses (or drops) the
        // connection, so this exercises `attempt`'s deadline path end to
        // end: whichever of the two mechanisms notices first, the error must
        // report a gRPC code and come back promptly rather than hanging.
        let client = lazy_test_client_with_request_timeout(Some(Duration::from_millis(50)));
        let error = client
            .list_tenants(Some(1), None)
            .await
            .expect_err("an unreachable host must fail");
        assert!(
            error.code().is_some(),
            "a failed unary call must carry a gRPC status, got: {error}"
        );
    }

    #[test]
    fn builder_setters_are_chainable_from_a_temporary_and_from_a_binding() {
        // The whole point of the owned (`self -> Self`) setter style: a
        // chain started on a temporary stays usable, and a half-configured
        // builder can be stored in a variable and extended later. Under the
        // previous `&mut self -> &mut Self` shape the second form did not
        // compile at all (it borrowed a dropped temporary), so this is a
        // compile-time assertion first and a value check second.
        let chained = RociaDbBuilder::new()
            .host("http://127.0.0.1:50051")
            .connect_timeout(Duration::from_secs(7))
            .request_timeout(Duration::from_secs(9))
            .tls_config(crate::ClientTlsConfig::new().with_native_roots())
            .http2_keep_alive(Duration::from_secs(30), Duration::from_secs(5))
            .max_file_bytes(256 * 1024 * 1024)
            .disable_auth();
        assert_eq!(chained.connect_timeout, Some(Duration::from_secs(7)));
        assert_eq!(chained.request_timeout, Some(Duration::from_secs(9)));
        assert!(chained.tls_config.is_some());
        assert_eq!(
            chained.http2_keep_alive,
            Some((Duration::from_secs(30), Duration::from_secs(5)))
        );
        assert_eq!(chained.max_file_bytes, Some(256 * 1024 * 1024));

        let partial = RociaDbBuilder::new().host("http://example.invalid:50051");
        let finished = partial.disable_auth();
        assert_eq!(
            finished.host.as_deref(),
            Some("http://example.invalid:50051")
        );
    }

    #[test]
    fn builder_defaults_leave_every_new_transport_setting_unset() {
        // Each of these must stay opt-in: a default request deadline would
        // break slow-but-healthy calls, a default keep-alive would add
        // traffic nobody asked for, and `None` for the TLS config is what
        // selects the documented native-roots default.
        let builder = RociaDbBuilder::new();
        assert_eq!(builder.request_timeout, None);
        assert_eq!(builder.http2_keep_alive, None);
        assert!(builder.tls_config.is_none());
    }

    #[test]
    fn builder_connect_timeout_setter_stores_the_value_unvalidated() {
        // Mirrors `RociaDbBuilder::host` / `auth_client_credentials`: the
        // setter never validates, only `build()` does (via
        // `resolve_connect_timeout`, tested above) — so even a nonsensical
        // zero duration must be stored as-is here.
        let builder = RociaDbBuilder::new().connect_timeout(Duration::ZERO);
        assert_eq!(builder.connect_timeout, Some(Duration::ZERO));

        let builder = RociaDbBuilder::new().connect_timeout(Duration::from_secs(42));
        assert_eq!(builder.connect_timeout, Some(Duration::from_secs(42)));
    }

    #[tokio::test]
    async fn build_rejects_a_zero_connect_timeout_before_any_network_call() {
        // `validate_host_path` and the connect-timeout check both run
        // before `Endpoint::connect()`, so this must return promptly with
        // `Config` instead of hanging or failing against the (deliberately
        // unreachable) host.
        let error = RociaDbBuilder::new()
            .host("http://127.0.0.1:1")
            .connect_timeout(Duration::ZERO)
            .build()
            .await
            .expect_err("a zero connect timeout must fail build()");
        assert!(matches!(error, RociaDbError::Config { .. }));
    }

    #[tokio::test]
    async fn build_rejects_a_host_with_a_leftover_path_before_any_network_call() {
        let error = RociaDbBuilder::new()
            .host("http://127.0.0.1:1/v1")
            .build()
            .await
            .expect_err("a host carrying a path must fail build()");
        assert!(matches!(error, RociaDbError::Config { .. }));
    }

    #[tokio::test]
    async fn build_with_channel_skips_host_validation_and_dialing() {
        // A host that `build()` rejects outright, on a lazy channel that
        // never connects: `build_with_channel` must still produce a client,
        // because neither the host string nor the dial is its business.
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let client = RociaDbBuilder::new()
            .host("http://127.0.0.1:1/a/path?and=query")
            .disable_auth()
            .build_with_channel(channel)
            .await
            .expect("a caller-supplied channel must bypass host validation and dialing");
        // The host is carried through purely as a `Debug` label.
        let debug_output = format!("{client:?}");
        assert!(debug_output.contains("http://127.0.0.1:1/a/path?and=query"));
        assert!(debug_output.contains("auth_enabled: false"));
    }

    #[tokio::test]
    async fn build_with_channel_still_validates_the_timeouts_it_uses() {
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let error = RociaDbBuilder::new()
            .disable_auth()
            .request_timeout(Duration::ZERO)
            .build_with_channel(channel)
            .await
            .expect_err("a zero request timeout must fail build_with_channel()");
        assert!(matches!(error, RociaDbError::Config { .. }));

        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let error = RociaDbBuilder::new()
            .disable_auth()
            .connect_timeout(Duration::ZERO)
            .build_with_channel(channel)
            .await
            .expect_err("a zero connect timeout must fail build_with_channel() too");
        assert!(matches!(error, RociaDbError::Config { .. }));
    }

    #[tokio::test]
    async fn build_with_channel_carries_the_request_timeout_onto_the_client() {
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let client = RociaDbBuilder::new()
            .disable_auth()
            .request_timeout(Duration::from_millis(250))
            .build_with_channel(channel)
            .await
            .expect("a lazy channel with auth disabled must build");
        assert_eq!(client.request_timeout, Some(Duration::from_millis(250)));
    }

    // AGENTS.md's logging policy puts `token_url` and `client_id` on the
    // never-log list alongside the secret, so `BuilderAuthConfig`'s `Debug` is
    // hand-written and reports presence only. An earlier version of this test
    // asserted the opposite — that the URL and the id stayed visible "for
    // diagnostics" — which is why the leak survived: the test encoded it as
    // intended behaviour. Assert the policy instead.
    #[test]
    fn builder_debug_output_redacts_every_credential_field() {
        let builder = RociaDbBuilder::new().auth_client_credentials(
            "https://idp.example.com/token",
            "client-123",
            "super-secret-value",
        );
        let debug_output = format!("{builder:?}");
        for secret in [
            "super-secret-value",
            "https://idp.example.com/token",
            "idp.example.com",
            "client-123",
        ] {
            assert!(
                !debug_output.contains(secret),
                "{secret:?} must never appear in Debug output, got: {debug_output}"
            );
        }
        // Presence still has to be reportable, or a half-configured builder
        // becomes undebuggable — that is the whole reason this is not just an
        // opaque `..`.
        assert!(
            debug_output.contains("token_url") && debug_output.contains("<set>"),
            "the field names and their set/unset state must survive, got: {debug_output}"
        );
    }

    #[test]
    fn builder_debug_output_reports_unset_credential_fields_as_unset() {
        let debug_output = format!("{:?}", RociaDbBuilder::new());
        assert!(
            debug_output.contains("<unset>"),
            "a builder with no credentials must say so, got: {debug_output}"
        );
    }

    /// `RociaDbError::Connection` is documented as coming from the initial dial
    /// and from nowhere else — so a transport failure on an *established*
    /// client must arrive as a `Status`, with the `UNAVAILABLE` that
    /// `RetryPolicy` retries on. Asserting it here keeps that doc claim from
    /// drifting: a caller matching on `Connection` to decide whether to retry
    /// is matching on a variant it will never see.
    #[tokio::test]
    async fn a_transport_failure_after_build_is_a_status_not_a_connection_error() {
        // A lazily-connected client pointed at a port nothing listens on: the
        // channel exists, so the failure happens at call time rather than at
        // build time.
        let client = crate::test_support::lazy_test_client();
        let error = client
            .list_tenants(None, None)
            .await
            .expect_err("nothing is listening on port 1");

        assert!(
            !matches!(error, RociaDbError::Connection { .. }),
            "a failure on an established client must not be Connection, got: {error:?}"
        );
        assert_eq!(
            error.code(),
            Some(crate::Code::Unavailable),
            "it must be the UNAVAILABLE that RetryPolicy retries on, got: {error:?}"
        );
    }

    #[test]
    fn max_decoding_message_size_is_unset_by_default_and_chains() {
        assert!(
            RociaDbBuilder::new().max_decoding_message_size.is_none(),
            "unset must mean \"leave tonic's own 4 MiB default alone\""
        );
        assert_eq!(
            RociaDbBuilder::new()
                .max_decoding_message_size(16 * 1024 * 1024)
                .max_decoding_message_size,
            Some(16 * 1024 * 1024)
        );
    }

    #[test]
    fn builder_debug_output_names_disabled_auth() {
        let debug_output = format!("{:?}", RociaDbBuilder::new().disable_auth());
        assert!(
            debug_output.contains("Disabled"),
            "a disabled-auth builder must say so, got: {debug_output}"
        );
    }

    #[tokio::test]
    async fn client_debug_names_the_host_and_whether_auth_is_enabled() {
        // `lazy_test_client()` needs a tokio runtime just to build its
        // (never-dialed) channel, hence `#[tokio::test]`.
        let client = lazy_test_client();
        let debug_output = format!("{client:?}");
        assert!(
            debug_output.contains("http://127.0.0.1:1"),
            "Debug must name the host the client was built for, got: {debug_output}"
        );
        assert!(
            debug_output.contains("auth_enabled: false"),
            "Debug must report whether auth is enabled, got: {debug_output}"
        );
        // Nothing credential-shaped may leak: the interceptor holds a live
        // bearer token and the token manager its client secret, so neither
        // the service clients nor the token manager may be printed.
        assert!(
            !debug_output.contains("BearerInterceptor"),
            "Debug must not print the interceptor holding the bearer token, got: {debug_output}"
        );
        assert!(
            !debug_output.contains("TokenManager"),
            "Debug must not print the token manager, got: {debug_output}"
        );
    }

    #[tokio::test]
    async fn invalidate_auth_token_is_a_harmless_no_op_when_auth_is_disabled() {
        // `lazy_test_client()` itself needs a tokio runtime just to build
        // its (never-dialed) channel — but `invalidate_auth_token` is
        // called here with no `.await`, which is the point: it is
        // synchronous by design and must never need to wait on a network
        // round trip, unlike `refresh_auth_token`.
        let client = lazy_test_client();
        client.invalidate_auth_token();
    }
}
