//! Public error type returned by every fallible `RociaDbClient` method.
//!
//! Every public method returns [`Result<T>`], an alias for
//! `std::result::Result<T, RociaDbError>`. Callers that need to branch on
//! the failure kind can `match` on [`RociaDbError`] directly instead of
//! reaching for `downcast_ref` on a boxed `dyn Error`.

/// Result alias used throughout the public API.
pub type Result<T> = std::result::Result<T, RociaDbError>;

/// Error returned by the SDK.
///
/// The [`RociaDbError::Status`] variant is the one produced by every failed
/// gRPC call: it carries the raw [`tonic::Status`], so nothing is lost
/// compared to calling the generated client directly. Beyond the standard
/// gRPC `code`, the upstream server always attaches a `reason` trailing
/// metadata value — see [`RociaDbError::reason`], which also documents the
/// one code whose `reason` does not simply name it. In particular the
/// server treats `UNAUTHENTICATED` as a signal to refresh the auth token
/// and retry, which every unary call already does once on its own before
/// this error is ever built (see [`RociaDbError::is_unauthenticated`] and
/// [`crate::RociaDbClient::refresh_auth_token`]), whereas
/// `PERMISSION_DENIED` is final — the token is valid but lacks the required
/// scope, and retrying after a refresh will not help (see
/// [`RociaDbError::is_permission_denied`]). Two more codes carry meaning
/// beyond `code()`/`reason()` alone: `ALREADY_EXISTS`, the one non-auth
/// code this SDK's own docs treat as an expected outcome to branch on (see
/// [`RociaDbError::is_already_exists`]), and `ABORTED`, the one code every
/// caller is expected to retry automatically — on any call, reads included
/// (see [`RociaDbError::is_aborted`], and
/// [`crate::RociaDbClient::retry`] for a helper that does it for you).
/// Not every status comes from the server, and one that does not carries no
/// `reason`: [`DEADLINE_EXCEEDED`](tonic::Code::DeadlineExceeded) is what a
/// [`request_timeout`](crate::RociaDbBuilder::request_timeout) expiring looks
/// like, [`OUT_OF_RANGE`](tonic::Code::OutOfRange) what a response over
/// [`max_decoding_message_size`](crate::RociaDbBuilder::max_decoding_message_size)
/// looks like, and a call the transport could not complete is reported by
/// tonic under a code of its own.
///
/// Three of the variants carry no gRPC status, and the boundary between them
/// is the one worth knowing:
/// [`RociaDbError::Config`] is a *configuration* mistake, raised by
/// [`crate::RociaDbBuilder`] (a missing host, a host URL carrying a path, a
/// missing `AUTH_*` value, a zero timeout, a zero
/// [`max_file_bytes`](crate::RociaDbBuilder::max_file_bytes), a TLS config the
/// endpoint rejects). Most are caught before anything is dialed, but not all:
/// [`build`](crate::RociaDbBuilder::build) connects *before* it validates
/// [`request_timeout`](crate::RociaDbBuilder::request_timeout) and sets up
/// authentication (the `AUTH_*` values, the OAuth2 HTTP client), so those
/// surface after a connection has been opened and dropped — a `Config` error
/// is not a promise that no socket was touched;
/// [`RociaDbError::Connection`] is a genuine dial or transport failure
/// (DNS, a refused connection, a TLS handshake);
/// [`RociaDbError::Validation`] is a client-side *data* rule checked on a
/// per-call argument (a zero page limit, a zero
/// [`max_hops`](crate::ShortestPathOptions::max_hops), path
/// [`steps`](crate::ShortestPathOptions::steps) alongside a non-blank label,
/// waypoints or a smaller `max_hops`, an empty batch to
/// [`batch_get_documents`](crate::RociaDbClient::batch_get_documents) or
/// [`batch_put_documents`](crate::RociaDbClient::batch_put_documents), an
/// empty [`WriteCondition::IfVersion`](crate::WriteCondition::IfVersion), a
/// [`DownloadRange`](crate::DownloadRange) with a zero `length` or an empty
/// `if_version`, a file over
/// [`max_file_bytes`](crate::RociaDbBuilder::max_file_bytes), a chunk stream
/// whose length disagrees with the declared size — the one `Validation` case
/// raised *after* bytes have gone out, since the mismatch can only be seen by
/// consuming the stream). A `Config` error is
/// fixed by changing how the client is built, a `Connection` error by
/// fixing the network or the server, a `Validation` error by changing the
/// arguments of one call.
///
/// [`RociaDbError::Io`] carries no status either, and for a third reason: the
/// failure is in an I/O handle the *caller* handed over. Two calls raise it,
/// and its `context` says which:
/// [`upload_file_chunked`](crate::RociaDbClient::upload_file_chunked), when the
/// chunk stream it is draining yields an `Err` — a read that failed on the
/// caller's file or socket, which ends the upload and is reported ahead of
/// whatever the server made of the truncated stream — and
/// [`download_file_verified_to`](crate::RociaDbClient::download_file_verified_to),
/// when the writer it is filling refuses a chunk or fails to flush.
///
/// Three more variants carry no status for a different reason: the call
/// succeeded and the *data* it returned is wrong.
/// [`RociaDbError::ChecksumMismatch`] and [`RociaDbError::SizeMismatch`] are
/// raised only by the two verified downloads,
/// [`download_file_verified`](crate::RociaDbClient::download_file_verified) and
/// [`download_file_verified_to`](crate::RociaDbClient::download_file_verified_to),
/// the only calls in this SDK that check what they downloaded against what
/// [`stat_file`](crate::RociaDbClient::stat_file) says.
/// [`RociaDbError::PathLengthMismatch`] is the same kind of error for a graph
/// path: a [`shortest_path`](crate::RociaDbClient::shortest_path) by steps
/// that came back with a path of another length.
///
/// New variants may be added in a minor release: match on this enum with a
/// wildcard arm to stay forward-compatible.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum RociaDbError {
    /// A gRPC call to the upstream server returned a non-OK status.
    #[error("{operation}: {status}")]
    Status {
        /// Short description of the failed operation (for example
        /// `"failed to upsert document"`).
        operation: &'static str,
        /// The status the server returned, complete with its code, message
        /// and trailing metadata.
        #[source]
        status: tonic::Status,
    },

    /// The client is misconfigured, detected by [`crate::RociaDbBuilder`]: a
    /// missing host, a host URL carrying a path, query string or fragment, a
    /// missing `AUTH_TOKEN_URL` / `AUTH_CLIENT_ID` / `AUTH_CLIENT_SECRET`, a
    /// zero [`connect_timeout`](crate::RociaDbBuilder::connect_timeout),
    /// [`request_timeout`](crate::RociaDbBuilder::request_timeout) or
    /// [`max_file_bytes`](crate::RociaDbBuilder::max_file_bytes), a
    /// [`ClientTlsConfig`](crate::ClientTlsConfig) the endpoint rejects, or an
    /// OAuth2 HTTP client that cannot be built (on Linux, a system trust store
    /// holding no CA certificate).
    ///
    /// Most of these are caught before anything is dialed, but not all:
    /// [`build`](crate::RociaDbBuilder::build) connects *before* it checks
    /// `request_timeout` and sets up authentication, so a missing `AUTH_*`
    /// value, a zero `request_timeout` and an OAuth2 HTTP client that cannot be
    /// built are reported after a connection was opened and dropped. No RPC and
    /// no token request has been sent when this is returned, and retrying the
    /// same `build()` will fail identically: the fix is always to change the
    /// configuration. Contrast [`RociaDbError::Connection`], which means the
    /// configuration was usable and the *dial* failed.
    ///
    /// As with [`RociaDbError::Connection`], [`Display`](std::fmt::Display)
    /// folds in the underlying cause when one is present (a `http::Uri`
    /// parse error, a tonic transport error from a rejected TLS config), and
    /// leaves it out for the checks that need no cause of their own.
    #[error("{message}{}", source_suffix(.source))]
    Config {
        /// Description of what is misconfigured, naming the offending value
        /// where there is one.
        message: String,
        /// The underlying cause, when the check rejected a value by asking
        /// another crate to parse or accept it rather than by inspecting it
        /// directly.
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// Failed to reach the upstream endpoint: DNS resolution, a refused
    /// connection, a connect timeout, or a TLS handshake failure.
    ///
    /// This is a genuine transport failure against a configuration that was
    /// itself accepted — a configuration mistake is
    /// [`RociaDbError::Config`] instead, and is reported before any dial —
    /// except a missing `AUTH_*` value, a zero `request_timeout` and an OAuth2
    /// HTTP client that cannot be built, which
    /// [`build`](crate::RociaDbBuilder::build) reports only once it has
    /// connected.
    ///
    /// **Only the initial dial produces this variant.** It comes from
    /// [`RociaDbBuilder::build`](crate::RociaDbBuilder::build) and from setting
    /// up the token manager, and from nowhere else. Once a client exists, its
    /// channel is established, so a connection that is *later* refused, reset
    /// or lost — a server restart, a dropped link, a proxy closing an idle
    /// connection — reaches you as a [`RociaDbError::Status`] carrying
    /// [`UNAVAILABLE`](tonic::Code::Unavailable), not as this. That is also the
    /// code [`RetryPolicy`](crate::RetryPolicy) retries on, so anything
    /// matching on `Connection` to decide whether to retry a transport failure
    /// is matching on the wrong variant: it will only ever see the one from
    /// `build`.
    ///
    /// [`Display`](std::fmt::Display) folds in the underlying cause
    /// whenever one is present, so a bare `.to_string()` (or a `%err`
    /// tracing field built from it, as the background token-refresh task
    /// does) already distinguishes a DNS failure from a TLS mismatch from a
    /// refused connection, instead of rendering the same message for all
    /// three. Call [`std::error::Error::source`] directly when you need to
    /// match on the cause's concrete type rather than read it.
    #[error("{message}{}", source_suffix(.source))]
    Connection {
        /// Description of what could not be reached.
        message: String,
        /// The underlying cause, when the failure came from I/O or TLS
        /// rather than from a pure configuration check.
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// Failed to obtain or refresh the upstream auth token.
    ///
    /// As with [`RociaDbError::Connection`], [`Display`](std::fmt::Display)
    /// folds in the underlying cause when one is present, rather than
    /// collapsing every I/O error, poisoned-lock failure, or nested
    /// [`RociaDbError`] into the same fixed string.
    #[error("{message}{}", source_suffix(.source))]
    Auth {
        /// Description of which step of token acquisition or refresh failed.
        message: String,
        /// The underlying cause, when there is one.
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// Failed to encode a value as JSON before sending it upstream.
    #[error("failed to encode {context}: {source}")]
    Encode {
        /// Name of the value that could not be encoded (for example
        /// `"node json"`).
        context: &'static str,
        /// The serialization error `serde_json` reported.
        #[source]
        source: serde_json::Error,
    },

    /// Failed to decode a value received from upstream.
    ///
    /// Almost always a JSON payload — a document, a node, an edge — that
    /// `serde_json` refused, or that would not deserialize into the type the
    /// caller asked for. The exception is `context` `"file timestamp"`, from
    /// [`FileTimestamp::system_time`](crate::FileTimestamp::system_time) and
    /// [`FileTimestamp::unix_nanos`](crate::FileTimestamp::unix_nanos): a
    /// `created_at` or `updated_at` the server did not write in the format
    /// those parse. Nothing is lost when that happens — the string is still
    /// there, through [`FileTimestamp::as_str`](crate::FileTimestamp::as_str) —
    /// and it says nothing about the rest of the
    /// [`stat_file`](crate::RociaDbClient::stat_file) response, which is why it
    /// is raised by the accessor rather than by the call.
    #[error("failed to decode {context}: {source}")]
    Decode {
        /// Name of the value that could not be decoded (for example
        /// `"document json"`, or `"file timestamp"`).
        context: &'static str,
        /// The deserialization error `serde_json` reported. For a page of
        /// documents its message leads with `"item <index>: "`, naming the
        /// zero-based position of the offending item within the page; for
        /// [`batch_get_documents`](crate::RociaDbClient::batch_get_documents)
        /// it leads with `"documents[<index>]: "`, the zero-based position
        /// among the documents found, not among those asked for. For a
        /// file timestamp it is a message built by this crate — quoting the
        /// value and saying what is wrong with it — carried in the same type
        /// for want of a second one, with no JSON involved.
        #[source]
        source: serde_json::Error,
    },

    /// An I/O handle the caller handed over, and that the SDK was reading from
    /// or writing to on their behalf, failed with an I/O error.
    ///
    /// Raised by exactly two calls, told apart by `context`:
    ///
    /// - `"the upload chunk stream"`, from
    ///   [`upload_file_chunked`](crate::RociaDbClient::upload_file_chunked),
    ///   whose `chunks` stream yields `std::io::Result<Bytes>`: an `Err` item —
    ///   a read error from the file, socket or pipe behind a
    ///   `tokio_util::io::ReaderStream`, say — ends the upload and surfaces
    ///   here. The failure is the caller's own source, not the server and not
    ///   the transport, which is why it carries neither a [`tonic::Status`] nor
    ///   a byte count: the upload was abandoned partway through, so nothing was
    ///   stored (the server only publishes a file once it has received and
    ///   validated the whole stream) and this error takes precedence over
    ///   whatever status the server made of the truncated stream.
    /// - `"writing the downloaded file"`, from
    ///   [`download_file_verified_to`](crate::RociaDbClient::download_file_verified_to),
    ///   when the writer it is streaming into refuses a chunk or fails on the
    ///   final flush. The download is abandoned there, and whatever the writer
    ///   already accepted is the caller's to discard.
    ///
    /// [`Display`](std::fmt::Display) folds in the underlying
    /// [`std::io::Error`], which is also available as the
    /// [`source`](std::error::Error::source) for a caller that needs its
    /// [`kind`](std::io::Error::kind).
    #[error("{context} failed: {source}")]
    Io {
        /// Name of what failed, as a phrase this variant's `Display` reads on
        /// from — `"the upload chunk stream"` gives "the upload chunk stream
        /// failed: ..." and `"writing the downloaded file"` gives "writing the
        /// downloaded file failed: ...".
        ///
        /// The message used to be "failed to read {context}", which read as
        /// nonsense for the download half ("failed to read writing the
        /// downloaded file") and named the wrong direction: that case is a
        /// write to the caller's own writer, not a read.
        context: &'static str,
        /// The I/O error the source reported.
        #[source]
        source: std::io::Error,
    },

    /// A client-side rule about the *data* of one call was violated: a zero
    /// page limit, a zero
    /// [`max_hops`](crate::ShortestPathOptions::max_hops), path
    /// [`steps`](crate::ShortestPathOptions::steps) alongside a non-blank
    /// label, a waypoint or a smaller `max_hops`, an empty batch to
    /// [`batch_get_documents`](crate::RociaDbClient::batch_get_documents) or
    /// [`batch_put_documents`](crate::RociaDbClient::batch_put_documents), an
    /// empty [`WriteCondition::IfVersion`](crate::WriteCondition::IfVersion)
    /// (from [`put_document`](crate::RociaDbClient::put_document),
    /// [`batch_put_documents`](crate::RociaDbClient::batch_put_documents) or
    /// [`put_nodes`](crate::RociaDbClient::put_nodes)), a zero
    /// [`length`](crate::DownloadRange::length) or an empty
    /// [`if_version`](crate::DownloadRange::if_version) for
    /// [`download_file_range`](crate::RociaDbClient::download_file_range), a
    /// file over the client's
    /// [`max_file_bytes`](crate::RociaDbBuilder::max_file_bytes), or a chunk
    /// stream whose total byte count does not match the declared `size_bytes`.
    ///
    /// **All but the last are raised before any network call; the
    /// chunk-stream mismatch is not.** A stream's total is only knowable by
    /// consuming it, so that variant can arrive after part of the file has
    /// already been sent — but never all of it:
    /// [`upload_file_chunked`](crate::RociaDbClient::upload_file_chunked)
    /// holds back the chunk that would complete the declared `size_bytes`
    /// until the source has ended, so the server never receives a complete
    /// upload. rocia-db publishes a file only once it has received every byte
    /// declared for it, so it publishes nothing, and a file already under
    /// that `file_id` is left as it was.
    ///
    /// This is about the arguments of a single call, not about how the
    /// client was built — a builder or environment mistake is
    /// [`RociaDbError::Config`]. The file size limit is where the two touch:
    /// the *ceiling* comes from the builder (a zero one is a `Config` error),
    /// and a file that exceeds it is this.
    #[error("{0}")]
    Validation(String),

    /// A downloaded file's SHA-256 digest does not match the checksum
    /// [`stat_file`](crate::RociaDbClient::stat_file) reported for it.
    ///
    /// Produced by the two verified downloads,
    /// [`download_file_verified`](crate::RociaDbClient::download_file_verified)
    /// and
    /// [`download_file_verified_to`](crate::RociaDbClient::download_file_verified_to),
    /// and by nothing else — no other call in this SDK verifies a download.
    /// It means the bytes served differ from what the uploader declared when
    /// the file was written: storage corruption, a partial overwrite, or an
    /// upload whose declared checksum never matched its own bytes in the
    /// first place (the server records the uploader's checksum without
    /// checking it — see
    /// [`FileMetadata::checksum`](crate::FileMetadata::checksum)).
    /// Retrying changes nothing on its own.
    ///
    /// Both digests are carried raw rather than hex-encoded, so a caller can
    /// compare or store them without decoding; [`Display`](std::fmt::Display)
    /// renders them as lowercase hex.
    #[error(
        "downloaded file failed SHA-256 verification: the server reported {} but the bytes \
         received hash to {}",
        hex(.expected),
        hex(.actual)
    )]
    ChecksumMismatch {
        /// Digest [`stat_file`](crate::RociaDbClient::stat_file) reported for
        /// the file, exactly as stored (normally 32 bytes, but the server
        /// never promises a length on read).
        expected: Vec<u8>,
        /// SHA-256 digest actually computed over the bytes received, always
        /// 32 bytes.
        actual: Vec<u8>,
    },

    /// A downloaded file's byte count does not match the `size_bytes`
    /// [`stat_file`](crate::RociaDbClient::stat_file) reported for it.
    ///
    /// Produced by the two verified downloads,
    /// [`download_file_verified`](crate::RociaDbClient::download_file_verified)
    /// and
    /// [`download_file_verified_to`](crate::RociaDbClient::download_file_verified_to),
    /// and by nothing else. A short count usually means a truncated download
    /// stream; a long one means the stored file grew past what the metadata
    /// records — and is reported as soon as the stream overshoots, rather than
    /// after draining all of it. It is checked before the digest, because "the
    /// file is the wrong length" is the more actionable of the two reports a
    /// truncated transfer would produce.
    #[error("downloaded file is {actual} bytes but the server reported {expected}")]
    SizeMismatch {
        /// Size [`stat_file`](crate::RociaDbClient::stat_file) reported.
        expected: u64,
        /// Number of bytes actually received.
        actual: u64,
    },

    /// A [`shortest_path`](crate::RociaDbClient::shortest_path) by
    /// [`steps`](crate::ShortestPathOptions::steps) came back with a path of
    /// another length than the number of steps.
    ///
    /// Produced by that call and by nothing else. A server that applies the
    /// steps returns a path of exactly one hop per step, or none. A path of
    /// another length comes from a server that does not know the field —
    /// rocia-db before 1.1.0-rc.2 drops it unread, without an error, and
    /// answers the plain shortest path over every label — so the SDK returns
    /// this instead of a path the caller would take for one of the shape it
    /// asked for. Retrying changes nothing; a server that applies steps does.
    ///
    /// It is a backstop, not a version check: such a server's path is caught
    /// only when its length differs. One of the right length over other
    /// labels looks exactly like an answer.
    #[error(
        "shortest_path asked for a path of {expected} steps but the server returned one of \
         {actual} hops: the server does not apply steps (rocia-db 1.1.0-rc.2 or later does)"
    )]
    PathLengthMismatch {
        /// Number of steps the request carried: the hops a path must have.
        expected: usize,
        /// Number of hops of the path the server returned.
        actual: usize,
    },
}

/// Render a digest as lowercase hex for the [`Display`](std::fmt::Display)
/// output of [`RociaDbError::ChecksumMismatch`], which carries its two
/// digests as raw bytes so a caller never has to decode them.
fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut rendered, byte| {
        // Writing into a `String` is infallible, so the `Result` cannot be
        // anything but `Ok` — and `write!` is what avoids one allocation per
        // byte.
        let _ = write!(rendered, "{byte:02x}");
        rendered
    })
}

/// Renders `": {source}"` when a cause is present, or an empty string when
/// it is not, so [`RociaDbError::Config`], [`RociaDbError::Connection`] and
/// [`RociaDbError::Auth`] can interpolate an optional `#[source]` into their
/// `Display` output without printing a stray `: ` for the internal call
/// sites that build such a variant with no cause attached.
fn source_suffix(source: &Option<Box<dyn std::error::Error + Send + Sync>>) -> String {
    match source {
        Some(source) => format!(": {source}"),
        None => String::new(),
    }
}

impl RociaDbError {
    /// The gRPC status code, present only for [`RociaDbError::Status`].
    pub fn code(&self) -> Option<tonic::Code> {
        match self {
            Self::Status { status, .. } => Some(status.code()),
            _ => None,
        }
    }

    /// The server's `reason` trailing metadata, present only for
    /// [`RociaDbError::Status`].
    ///
    /// For most errors it is the snake_case name of the gRPC code returned
    /// alongside it — `invalid_argument`, `not_found`, `already_exists`,
    /// `permission_denied`, `unauthenticated`, `out_of_range`, `internal` —
    /// and there
    /// branching on `reason()` partitions errors no differently than
    /// branching on [`Self::code`] (or the `is_*` predicates) already does.
    /// [`tonic::Code::Aborted`] carries `"conflict"` rather than `"aborted"`;
    /// the naming carries no extra meaning — see [`Self::is_aborted`].
    ///
    /// Three codes are different: the code says what kind of refusal it is,
    /// and only the `reason` says why, which decides what to do next.
    ///
    /// | Code | `reason` | Replay? |
    /// | ---- | -------- | ------- |
    /// | `FAILED_PRECONDITION` | `version_mismatch` | not as is: read again, then decide — see [`Self::is_version_mismatch`] |
    /// | `FAILED_PRECONDITION` | `tenant_purging` | no: the tenant is being erased |
    /// | `FAILED_PRECONDITION` | `installation_purging`, `installation_purged` | no: the installation is being decommissioned, on every node |
    /// | `RESOURCE_EXHAUSTED` | `storage_quota_exceeded` | not as is: free space first |
    /// | `RESOURCE_EXHAUSTED` | `disk_full` | not as is: an operator has to add space |
    /// | `RESOURCE_EXHAUSTED` | `path_budget_exhausted` | not as is: narrow the [`shortest_path`](crate::RociaDbClient::shortest_path) search |
    /// | `UNAVAILABLE` | `range_index_building` | yes, later — or add an `Eq`, `In` or `Contains` filter to the [`query_documents`](crate::RociaDbClient::query_documents) |
    /// | `UNAVAILABLE` | `write_timeout`, `storage_unavailable` | yes, spaced, with the same `request_id`: the write may have landed |
    /// | `UNAVAILABLE` | `purge_marks_stale` | yes, spaced, here or on another node |
    ///
    /// `docs/errors-and-retries.md` says more about each. `None` when the status carried no `reason` —
    /// which is always the case for a status the client produced rather than
    /// the server: a `DEADLINE_EXCEEDED` from the SDK's own request timeout,
    /// an `OUT_OF_RANGE` for a response over
    /// [`max_decoding_message_size`](crate::RociaDbBuilder::max_decoding_message_size),
    /// or what tonic reports for a call the transport could not complete.
    pub fn reason(&self) -> Option<&str> {
        match self {
            Self::Status { status, .. } => status
                .metadata()
                .get("reason")
                .and_then(|v| v.to_str().ok()),
            _ => None,
        }
    }

    /// The raw gRPC status, present only for [`RociaDbError::Status`].
    pub fn status(&self) -> Option<&tonic::Status> {
        match self {
            Self::Status { status, .. } => Some(status),
            _ => None,
        }
    }

    /// True when the server rejected the call as unauthenticated.
    ///
    /// The server treats this as a renewal signal, and every unary call in
    /// this SDK already acts on it: the token is refreshed and the call
    /// re-issued once before the error reaches you (see
    /// [`crate::RociaDbClient::refresh_auth_token`]). Seeing it therefore
    /// means the refreshed credential was rejected too — the client id or
    /// secret is wrong, revoked, or not entitled to this deployment — so the
    /// fix is in the configuration, not in another retry.
    ///
    /// The streaming RPCs are covered too, but only where a replay is
    /// possible: [`upload_file`](crate::RociaDbClient::upload_file) owns its
    /// buffer and re-sends it under the same idempotency key, and the call
    /// that *opens* a download stream is replayed like any unary one. What is
    /// not retried is a stream that has already begun handing bytes over —
    /// [`upload_file_stream`](crate::RociaDbClient::upload_file_stream),
    /// [`upload_file_chunked`](crate::RociaDbClient::upload_file_chunked) and
    /// a [`download_file_stream`](crate::RociaDbClient::download_file_stream)
    /// or [`download_file_range`](crate::RociaDbClient::download_file_range)
    /// that fails mid-transfer — since the SDK cannot rebuild a caller's
    /// stream. Those get the pre-flight refresh instead.
    pub fn is_unauthenticated(&self) -> bool {
        self.code() == Some(tonic::Code::Unauthenticated)
    }

    /// True when the server rejected the call for lacking permission.
    /// Unlike [`Self::is_unauthenticated`], this is final: the token is
    /// valid but lacks the required scope, and refreshing it will not help.
    pub fn is_permission_denied(&self) -> bool {
        self.code() == Some(tonic::Code::PermissionDenied)
    }

    /// True when the server rejected the call because it would violate a
    /// uniqueness constraint. Two kinds of call produce it. A write under
    /// [`WriteCondition::IfAbsent`](crate::WriteCondition::IfAbsent) gets it
    /// when the id is already taken, and wrote nothing. And
    /// [`crate::RociaDbClient::add_edge`] (and
    /// [`crate::RociaDbClient::add_edges`]) gets it because a `(from, label, to)` triplet
    /// names at most one edge, since the adjacency index is keyed by the
    /// triplet rather than by `edge_id`, so adding a second edge over a
    /// triplet another edge already holds fails this way. This is expected
    /// to happen in normal use, not only under misuse: retry with a fresh
    /// `edge_id`, or a different `label`/`to`, rather than the same
    /// arguments, which will fail identically every time. Reusing the
    /// *same* `edge_id` on its own triplet is not a conflict — it replaces
    /// that edge's properties instead, which is what makes replaying an
    /// already-successful `add_edge` harmless.
    pub fn is_already_exists(&self) -> bool {
        self.code() == Some(tonic::Code::AlreadyExists)
    }

    /// True when a conditional write was refused because the stored item no
    /// longer has the version the write named: `FAILED_PRECONDITION` with the
    /// reason `version_mismatch`. A
    /// [`download_file_range`](crate::RociaDbClient::download_file_range)
    /// pinned with [`DownloadRange::with_if_version`](crate::DownloadRange::with_if_version)
    /// fails the same way when the file was replaced since its version was
    /// read: what was received of it belongs to no current file, so start
    /// the download over.
    ///
    /// Someone else wrote the item since it was read — or deleted it. The
    /// refused write wrote nothing, and replaying it as is fails the same way:
    /// read the item again with
    /// [`get_document_versioned`](crate::RociaDbClient::get_document_versioned)
    /// or [`get_node_versioned`](crate::RociaDbClient::get_node_versioned),
    /// decide what the write should be now, and send it with the new version.
    /// The server does not keep the refused call's `request_id`, so that new
    /// attempt may reuse it. See
    /// [`WriteCondition::IfVersion`](crate::WriteCondition::IfVersion).
    ///
    /// Only the reason sets this apart from the other `FAILED_PRECONDITION`s,
    /// a tenant or an installation being purged, which no new read can fix.
    pub fn is_version_mismatch(&self) -> bool {
        self.code() == Some(tonic::Code::FailedPrecondition)
            && self.reason() == Some("version_mismatch")
    }

    /// True when the server reports a transient storage conflict that the
    /// caller is expected to retry. Unlike [`Self::is_unauthenticated`] and
    /// [`Self::is_permission_denied`], which callers may reasonably leave
    /// unhandled, `ABORTED` is the one code every caller of this API must
    /// handle: it is safe, and expected, to resend the exact same call
    /// (with the same `request_id`, if one was supplied) rather than
    /// surface the error.
    ///
    /// It can arrive on any call, reads included, not only on writes: a
    /// `tikv` write conflict, a lock held by a concurrent transaction, or a
    /// region error can surface it on [`crate::RociaDbClient::get_document`],
    /// [`crate::RociaDbClient::list_documents`],
    /// [`crate::RociaDbClient::query_documents`], or
    /// [`crate::RociaDbClient::search_documents`] just as it can on a
    /// write. On [`crate::RociaDbClient::put_document`],
    /// [`crate::RociaDbClient::batch_put_documents`] and
    /// [`crate::RociaDbClient::delete_document`] a write conflict on the
    /// document's own transaction surfaces only after the server has run that
    /// transaction five times — the first attempt and four retries; every
    /// other write
    /// — [`crate::RociaDbClient::put_node`],
    /// [`crate::RociaDbClient::delete_node`],
    /// [`crate::RociaDbClient::add_edge`],
    /// [`crate::RociaDbClient::delete_edge`],
    /// [`crate::RociaDbClient::upload_file`],
    /// [`crate::RociaDbClient::delete_file`] — has no such cushion and can
    /// return it on the very first conflict.
    ///
    /// Since rocia-db 1.1.0, an [`add_edge`](crate::RociaDbClient::add_edge)
    /// on `tikv` holds a lock on both its endpoint nodes until it commits, so
    /// that a concurrent [`delete_node`](crate::RociaDbClient::delete_node)
    /// cannot leave an edge to a node that is gone. The conflict cuts both
    /// ways: of an edge write and an overlapping write to one of its
    /// endpoints — [`put_node`](crate::RociaDbClient::put_node),
    /// [`put_nodes`](crate::RociaDbClient::put_nodes), the node binding of
    /// [`put_document`](crate::RociaDbClient::put_document),
    /// [`delete_node`](crate::RociaDbClient::delete_node) — whichever
    /// commits second fails with `ABORTED`, so a node write can now meet it
    /// where it did not on 1.0. The busier the node, the likelier — see
    /// `docs/errors-and-retries.md` for retrying an
    /// [`add_edges`](crate::RociaDbClient::add_edges) around one, including
    /// for long enough to outlast the request lease below.
    ///
    /// The same code also covers a concurrent duplicate of a call carrying
    /// a `request_id` that is still in flight: the server cannot yet say
    /// whether the original succeeded and refuses to guess. Retry, and
    /// that retry finds the original either finished — returning `Ok`
    /// without re-executing — or, if the caller's connection dropped or
    /// the server died mid-call, still reserved for up to the server's
    /// request lease (300 seconds by default); retries during that window
    /// keep returning `ABORTED`, and the first one after the lease expires
    /// replays the call and succeeds.
    ///
    /// Either way, **`ABORTED` never proves nothing was written.** On
    /// `put_document`/`delete_document`, the document, its index entries,
    /// and the idempotency marker share one transaction, but the marker's
    /// own commit — which can itself collide — happens after that
    /// transaction lands, so an `ABORTED` surfaced by that step arrives on
    /// a document already committed. None of this changes what to do:
    /// retry the same call, with backoff rather than a tight loop, since
    /// server-side contention absorbs conflicts in latency rather than
    /// making them disappear. [`crate::RociaDbClient::retry`] and
    /// [`crate::RetryPolicy`] implement exactly that loop; because a replay
    /// may land on a write that already happened, it must reuse the failed
    /// attempt's `request_id` rather than mint a fresh one.
    pub fn is_aborted(&self) -> bool {
        self.code() == Some(tonic::Code::Aborted)
    }

    /// True when the server reports that the addressed item does not exist.
    ///
    /// Every read of a single item can return it —
    /// [`get_document`](crate::RociaDbClient::get_document),
    /// [`get_node`](crate::RociaDbClient::get_node),
    /// [`get_edge`](crate::RociaDbClient::get_edge),
    /// [`stat_file`](crate::RociaDbClient::stat_file),
    /// [`download_file`](crate::RociaDbClient::download_file) — and so can
    /// [`add_edge`](crate::RociaDbClient::add_edge) (and
    /// [`add_edges`](crate::RociaDbClient::add_edges)) when the edge's `from`
    /// or `to` node does not already exist, and
    /// [`shortest_path`](crate::RociaDbClient::shortest_path) when `from`,
    /// `to` or a waypoint is not a node of the graph. It is an expected outcome to
    /// branch on rather than an error to propagate blindly: "absent" is
    /// usually a value in the caller's domain (`Option::None`), not a
    /// failure. Unlike [`Self::is_aborted`], retrying the same call changes
    /// nothing.
    ///
    /// Two kinds of call never report it. A paginated listing returns an
    /// empty page for an empty (or unknown) collection, graph or bucket
    /// rather than this status; and the deletes are idempotent, so
    /// [`delete_document`](crate::RociaDbClient::delete_document),
    /// [`delete_node`](crate::RociaDbClient::delete_node),
    /// [`delete_edge`](crate::RociaDbClient::delete_edge) and
    /// [`delete_file`](crate::RociaDbClient::delete_file) succeed on
    /// something already gone instead of reporting it missing.
    pub fn is_not_found(&self) -> bool {
        self.code() == Some(tonic::Code::NotFound)
    }

    /// True when the server rejected the call's arguments.
    ///
    /// This is a bug in the caller, not a transient condition: a missing
    /// required field, an identifier over the server's length limit, a page
    /// limit above `limits.max_page_size`, an unparseable cursor, a query
    /// filter the server cannot evaluate. Retrying the same call is
    /// pointless — the arguments have to change.
    ///
    /// The SDK rejects some of these client-side before the round trip
    /// (returning [`RociaDbError::Validation`] instead, see
    /// [`crate::RociaDbClient::put_document`] and the page-limit check every
    /// paginated read performs); this predicate covers the rules only the
    /// server knows, including any it gains or tightens later.
    pub fn is_invalid_argument(&self) -> bool {
        self.code() == Some(tonic::Code::InvalidArgument)
    }
}

impl RociaDbError {
    pub(crate) fn validation(message: impl Into<String>) -> Self {
        Self::Validation(message.into())
    }

    pub(crate) fn config(message: impl Into<String>) -> Self {
        Self::Config {
            message: message.into(),
            source: None,
        }
    }
}

/// Extension trait mapping a failed gRPC call into [`RociaDbError::Status`],
/// mirroring anyhow's `.context(...)` ergonomics for the one error source
/// that must stay fully typed.
pub(crate) trait StatusResultExt<T> {
    fn status_context(self, operation: &'static str) -> Result<T>;
}

impl<T> StatusResultExt<T> for std::result::Result<T, tonic::Status> {
    fn status_context(self, operation: &'static str) -> Result<T> {
        self.map_err(|status| RociaDbError::Status { operation, status })
    }
}

/// Extension trait wrapping a configuration failure raised by another crate
/// (an `http::Uri` that will not parse, a TLS config `tonic`'s `Endpoint`
/// refuses) into [`RociaDbError::Config`]. Also accepts another
/// [`RociaDbError`] as the source (see [`ConnectionResultExt`] for why).
pub(crate) trait ConfigResultExt<T> {
    fn config_context(self, message: &str) -> Result<T>;
}

impl<T, E> ConfigResultExt<T> for std::result::Result<T, E>
where
    E: std::error::Error + Send + Sync + 'static,
{
    fn config_context(self, message: &str) -> Result<T> {
        self.map_err(|source| RociaDbError::Config {
            message: message.to_string(),
            source: Some(Box::new(source)),
        })
    }
}

/// Extension trait wrapping a dial or transport failure into
/// [`RociaDbError::Connection`]. Also accepts another [`RociaDbError`] as
/// the source, so a higher-level step (for example "failed to initialize
/// token manager") can nest a lower-level one without losing it.
pub(crate) trait ConnectionResultExt<T> {
    fn connection_context(self, message: &str) -> Result<T>;
}

impl<T, E> ConnectionResultExt<T> for std::result::Result<T, E>
where
    E: std::error::Error + Send + Sync + 'static,
{
    fn connection_context(self, message: &str) -> Result<T> {
        self.map_err(|source| RociaDbError::Connection {
            message: message.to_string(),
            source: Some(Box::new(source)),
        })
    }
}

/// Extension trait wrapping any auth-token failure into
/// [`RociaDbError::Auth`]. Also accepts another [`RociaDbError`] as the
/// source (see [`ConnectionResultExt`] for why).
pub(crate) trait AuthResultExt<T> {
    fn auth_context(self, message: &str) -> Result<T>;
}

impl<T, E> AuthResultExt<T> for std::result::Result<T, E>
where
    E: std::error::Error + Send + Sync + 'static,
{
    fn auth_context(self, message: &str) -> Result<T> {
        self.map_err(|source| RociaDbError::Auth {
            message: message.to_string(),
            source: Some(Box::new(source)),
        })
    }
}

/// Extension trait mapping `serde_json` (de)serialization failures into
/// [`RociaDbError::Encode`] / [`RociaDbError::Decode`].
pub(crate) trait JsonResultExt<T> {
    fn encode_context(self, context: &'static str) -> Result<T>;
    fn decode_context(self, context: &'static str) -> Result<T>;
}

impl<T> JsonResultExt<T> for std::result::Result<T, serde_json::Error> {
    fn encode_context(self, context: &'static str) -> Result<T> {
        self.map_err(|source| RociaDbError::Encode { context, source })
    }

    fn decode_context(self, context: &'static str) -> Result<T> {
        self.map_err(|source| RociaDbError::Decode { context, source })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    use tonic::metadata::MetadataValue;
    use tonic::{Code, Status};

    fn status_with_reason(code: Code, message: &str, reason: &str) -> Status {
        let mut status = Status::new(code, message);
        status.metadata_mut().insert(
            "reason",
            reason.parse::<MetadataValue<_>>().expect("ascii reason"),
        );
        status
    }

    #[test]
    fn is_version_mismatch_needs_both_the_code_and_the_reason() {
        let error = |code, reason| RociaDbError::Status {
            operation: "failed to upsert document",
            status: status_with_reason(code, "refused", reason),
        };
        assert!(error(Code::FailedPrecondition, "version_mismatch").is_version_mismatch());
        assert!(
            !error(Code::FailedPrecondition, "tenant_purging").is_version_mismatch(),
            "a purge is FAILED_PRECONDITION too, and no new read fixes it"
        );

        for purge in ["installation_purging", "installation_purged"] {
            assert!(
                !error(Code::FailedPrecondition, purge).is_version_mismatch(),
                "{purge} is FAILED_PRECONDITION too, and no new read fixes it"
            );
        }
        let no_reason = RociaDbError::Status {
            operation: "failed to upsert document",
            status: Status::failed_precondition("refused"),
        };
        assert!(
            !no_reason.is_version_mismatch(),
            "the code alone does not make a version mismatch"
        );
        assert!(!error(Code::AlreadyExists, "already_exists").is_version_mismatch());
        assert!(!RociaDbError::validation("x").is_version_mismatch());
    }

    #[test]
    fn status_error_exposes_code_and_server_reason() {
        // The server always attaches a `reason` trailing metadata value
        // alongside the gRPC code; both must survive the trip into
        // `RociaDbError::Status` unchanged.
        let status = status_with_reason(Code::NotFound, "document not found", "not_found");
        let error = RociaDbError::Status {
            operation: "failed to get document",
            status,
        };

        assert_eq!(error.code(), Some(Code::NotFound));
        assert_eq!(error.reason(), Some("not_found"));
        assert_eq!(
            error.status().map(tonic::Status::code),
            Some(Code::NotFound)
        );

        // The message must stay informative: both the high-level operation
        // and the server-provided detail should be readable in the Display
        // output, not just the bare variant name.
        let message = error.to_string();
        assert!(
            message.contains("failed to get document"),
            "message should name the failed operation, got: {message}"
        );
        assert!(
            message.contains("document not found"),
            "message should carry the server's detail, got: {message}"
        );
    }

    #[test]
    fn status_error_without_reason_metadata_reports_none() {
        let status = Status::new(Code::Internal, "boom");
        let error = RociaDbError::Status {
            operation: "failed to do something",
            status,
        };
        assert_eq!(error.code(), Some(Code::Internal));
        assert_eq!(
            error.reason(),
            None,
            "no reason metadata was attached, so reason() must not invent one"
        );
    }

    #[test]
    fn is_unauthenticated_true_only_for_unauthenticated_status() {
        let unauthenticated = RociaDbError::Status {
            operation: "failed to list documents",
            status: Status::unauthenticated("token expired"),
        };
        assert!(unauthenticated.is_unauthenticated());
        assert!(
            !unauthenticated.is_permission_denied(),
            "unauthenticated must not also read as permission_denied"
        );
    }

    #[test]
    fn is_permission_denied_true_only_for_permission_denied_status() {
        let forbidden = RociaDbError::Status {
            operation: "failed to delete document",
            status: Status::permission_denied("missing scope"),
        };
        assert!(forbidden.is_permission_denied());
        assert!(
            !forbidden.is_unauthenticated(),
            "permission_denied must not also read as unauthenticated"
        );
    }

    #[test]
    fn is_already_exists_true_only_for_already_exists_status() {
        let conflict = RociaDbError::Status {
            operation: "failed to add edge",
            status: Status::already_exists("triplet already taken by another edge"),
        };
        assert!(conflict.is_already_exists());
        assert!(
            !conflict.is_aborted(),
            "already_exists must not also read as aborted"
        );
    }

    #[test]
    fn is_aborted_true_only_for_aborted_status() {
        let aborted = RociaDbError::Status {
            operation: "failed to get document",
            status: Status::aborted("write conflict, retry"),
        };
        assert!(aborted.is_aborted());
        assert!(
            !aborted.is_already_exists(),
            "aborted must not also read as already_exists"
        );
    }

    #[test]
    fn is_not_found_true_only_for_not_found_status() {
        let missing = RociaDbError::Status {
            operation: "failed to get document",
            status: Status::not_found("document does not exist"),
        };
        assert!(missing.is_not_found());
        assert!(
            !missing.is_invalid_argument(),
            "not_found must not also read as invalid_argument"
        );
    }

    #[test]
    fn is_invalid_argument_true_only_for_invalid_argument_status() {
        let rejected = RociaDbError::Status {
            operation: "failed to list documents",
            status: Status::invalid_argument("page limit above limits.max_page_size"),
        };
        assert!(rejected.is_invalid_argument());
        assert!(
            !rejected.is_not_found(),
            "invalid_argument must not also read as not_found"
        );
    }

    #[test]
    fn is_unauthenticated_and_is_permission_denied_are_false_for_other_status_codes() {
        let not_found = RociaDbError::Status {
            operation: "failed to get node",
            status: Status::not_found("node absent"),
        };
        assert!(!not_found.is_unauthenticated());
        assert!(!not_found.is_permission_denied());
        assert!(!not_found.is_already_exists());
        assert!(!not_found.is_aborted());
        assert!(!not_found.is_invalid_argument());
    }

    #[test]
    fn non_status_variants_carry_no_grpc_code_reason_or_status() {
        // `code`/`reason`/`status`/the six `is_*` predicates only make
        // sense for a failed gRPC call; every other variant must report
        // "absent" rather than panicking or fabricating a value.
        let validation = RociaDbError::validation("page limit must be greater than zero");
        assert_eq!(validation.code(), None);
        assert_eq!(validation.reason(), None);
        assert!(validation.status().is_none());
        assert!(!validation.is_unauthenticated());
        assert!(!validation.is_permission_denied());
        assert!(!validation.is_already_exists());
        assert!(!validation.is_aborted());
        assert!(!validation.is_not_found());
        assert!(!validation.is_invalid_argument());

        let config = RociaDbError::config("missing upstream host");
        assert_eq!(config.code(), None);
        assert_eq!(config.reason(), None);
        assert!(config.status().is_none());
        assert!(!config.is_not_found());
        assert!(!config.is_invalid_argument());
    }

    #[test]
    fn validation_constructor_produces_the_validation_variant_with_an_informative_message() {
        let error = RociaDbError::validation("checksum must be exactly 32 bytes (sha256)");
        assert!(matches!(error, RociaDbError::Validation(_)));
        assert_eq!(
            error.to_string(),
            "checksum must be exactly 32 bytes (sha256)"
        );
    }

    #[test]
    fn config_constructor_produces_its_own_variant_with_no_stray_source_suffix() {
        let config = RociaDbError::config("invalid host URL");
        assert!(matches!(config, RociaDbError::Config { .. }));
        // No cause was attached, so `Display` must not print a dangling
        // `": "` from the optional `#[source]` interpolation.
        assert_eq!(config.to_string(), "invalid host URL");
        assert_eq!(config.code(), None);
        assert!(
            std::error::Error::source(&config).is_none(),
            "a pure configuration check attaches no cause"
        );
    }

    #[test]
    fn config_result_ext_wraps_the_source_and_folds_it_into_display() {
        // The real call site: a host string `http::Uri` refuses to parse.
        let parsed: std::result::Result<http::Uri, _> = "http://[::1".parse::<http::Uri>();
        let error = parsed
            .config_context("invalid upstream host")
            .expect_err("an unparseable URI must map to Config");
        assert!(matches!(error, RociaDbError::Config { .. }));
        let message = error.to_string();
        assert!(
            message.contains("invalid upstream host"),
            "message should name the failed check, got: {message}"
        );
        assert!(
            std::error::Error::source(&error).is_some(),
            "the underlying parse error must be preserved as the source"
        );
        assert!(
            message.len() > "invalid upstream host".len(),
            "Display must fold in the cause, got: {message}"
        );
    }

    #[test]
    fn checksum_mismatch_renders_both_digests_as_lowercase_hex() {
        let error = RociaDbError::ChecksumMismatch {
            expected: vec![0x00, 0x0f, 0xa0, 0xff],
            actual: vec![0xde, 0xad, 0xbe, 0xef],
        };
        let message = error.to_string();
        assert!(
            message.contains("000fa0ff"),
            "the stored digest must be readable as hex, got: {message}"
        );
        assert!(
            message.contains("deadbeef"),
            "the computed digest must be readable as hex, got: {message}"
        );
        // An integrity failure is not a gRPC status: the call itself
        // succeeded and it is the bytes that are wrong.
        assert_eq!(error.code(), None);
        assert_eq!(error.reason(), None);
        assert!(!error.is_not_found());
    }

    #[test]
    fn hex_pads_every_byte_to_two_digits_and_renders_an_empty_digest_as_nothing() {
        // A one-digit rendering of a byte below 0x10 would silently corrupt
        // the whole digest by shifting every later character.
        assert_eq!(hex(&[0x00, 0x01, 0x0a, 0x10, 0xff]), "00010a10ff");
        assert_eq!(hex(&[]), "");
        assert_eq!(hex(&[0xab; 32]).len(), 64, "32 bytes render as 64 chars");
    }

    #[test]
    fn size_mismatch_names_both_counts() {
        let error = RociaDbError::SizeMismatch {
            expected: 4096,
            actual: 4095,
        };
        let message = error.to_string();
        assert!(
            message.contains("4096") && message.contains("4095"),
            "both byte counts must be readable, got: {message}"
        );
        assert_eq!(error.code(), None);
        assert!(error.status().is_none());
    }

    #[test]
    fn path_length_mismatch_names_both_counts_and_the_server_that_applies_steps() {
        let error = RociaDbError::PathLengthMismatch {
            expected: 3,
            actual: 7,
        };
        let message = error.to_string();
        assert!(
            message.contains("3 steps") && message.contains("7 hops"),
            "both counts must be readable, each with its unit, got: {message}"
        );
        assert!(
            message.contains("1.1.0-rc.2"),
            "the message must name the server release that applies steps, got: {message}"
        );
        assert_eq!(error.code(), None);
        assert!(error.status().is_none());
        assert!(error.reason().is_none());
    }

    #[test]
    fn io_names_what_was_being_read_folds_in_the_cause_and_keeps_its_kind() {
        let error = RociaDbError::Io {
            context: "the upload chunk stream",
            source: std::io::Error::new(std::io::ErrorKind::PermissionDenied, "permission denied"),
        };
        let message = error.to_string();
        assert!(
            message.contains("the upload chunk stream"),
            "the message must name what was being read, got: {message}"
        );
        assert!(
            message.contains("permission denied"),
            "Display must fold in the underlying io::Error, got: {message}"
        );
        // The caller's source failed, not the server: no gRPC status, and the
        // `io::Error` is reachable as the source so `kind()` can be matched on.
        assert_eq!(error.code(), None);
        assert_eq!(error.reason(), None);
        assert!(error.status().is_none());
        let source = std::error::Error::source(&error).expect("the io::Error must be the source");
        assert_eq!(
            source
                .downcast_ref::<std::io::Error>()
                .map(std::io::Error::kind),
            Some(std::io::ErrorKind::PermissionDenied)
        );
    }

    #[test]
    fn status_context_maps_a_failed_rpc_into_the_status_variant() {
        let outcome: std::result::Result<(), Status> =
            Err(Status::not_found("document does not exist"));
        let error = outcome
            .status_context("failed to get document")
            .expect_err("a gRPC error must map to Err");
        assert!(
            matches!(error, RociaDbError::Status { operation, .. } if operation == "failed to get document")
        );
        assert_eq!(error.code(), Some(Code::NotFound));
    }

    #[test]
    fn status_context_passes_success_through_unchanged() {
        let outcome: std::result::Result<u8, Status> = Ok(42);
        let value = outcome
            .status_context("irrelevant")
            .expect("Ok must stay Ok");
        assert_eq!(value, 42);
    }

    #[test]
    fn json_result_ext_maps_encode_and_decode_failures_into_their_own_variants() {
        let bad_json: std::result::Result<Value, serde_json::Error> =
            serde_json::from_str("{ not valid json");

        let decode_error = bad_json
            .decode_context("document json")
            .expect_err("invalid JSON must fail to decode");
        assert!(
            matches!(decode_error, RociaDbError::Decode { context, .. } if context == "document json")
        );
        assert!(
            decode_error.to_string().contains("document json"),
            "message should name what failed to decode, got: {decode_error}"
        );

        // serde_json has no built-in value that fails to serialize (it maps
        // NaN/Infinity to `null` rather than erroring), so a minimal
        // `Serialize` impl that always errors is the deterministic way to
        // exercise the Encode path too, without any network call.
        struct AlwaysFailsToSerialize;
        impl serde::Serialize for AlwaysFailsToSerialize {
            fn serialize<S: serde::Serializer>(
                &self,
                _serializer: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("simulated encode failure"))
            }
        }
        let unserializable: std::result::Result<String, serde_json::Error> =
            serde_json::to_string(&AlwaysFailsToSerialize);
        let encode_error = unserializable
            .encode_context("document json")
            .expect_err("a Serialize impl that always errors must fail to encode");
        assert!(
            matches!(encode_error, RociaDbError::Encode { context, .. } if context == "document json")
        );
        assert!(
            encode_error.to_string().contains("document json"),
            "message should name what failed to encode, got: {encode_error}"
        );
    }

    #[test]
    fn connection_result_ext_wraps_the_source_and_can_nest_a_rociadb_error() {
        let io_error: std::result::Result<(), std::io::Error> = Err(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "connection refused",
        ));
        let wrapped = io_error
            .connection_context("failed to connect to upstream")
            .expect_err("io error must map to Connection");
        assert!(matches!(wrapped, RociaDbError::Connection { .. }));
        // Display must carry the underlying cause, not just the fixed
        // label: a bare `.to_string()` (or a `%err` tracing field) is the
        // only way most call sites ever see this error, and "connection
        // refused" is what tells it apart from a DNS failure or a TLS
        // mismatch that would otherwise render identically.
        let message = wrapped.to_string();
        assert!(
            message.contains("failed to connect to upstream"),
            "message should name the failed step, got: {message}"
        );
        assert!(
            message.contains("connection refused"),
            "message should carry the underlying cause, got: {message}"
        );
        assert!(
            std::error::Error::source(&wrapped).is_some(),
            "the underlying io::Error must be preserved as the source"
        );

        // A higher-level step can nest an already-typed RociaDbError
        // without losing it, mirroring anyhow's context chaining.
        let inner: std::result::Result<(), RociaDbError> =
            Err(RociaDbError::validation("host must not be empty"));
        let nested = inner
            .connection_context("failed to initialize client")
            .expect_err("nested RociaDbError must map to Connection");
        assert!(matches!(nested, RociaDbError::Connection { .. }));
        let message = nested.to_string();
        assert!(
            message.contains("failed to initialize client"),
            "message should name the failed step, got: {message}"
        );
        assert!(
            message.contains("host must not be empty"),
            "message should carry the nested cause, got: {message}"
        );
        let source = std::error::Error::source(&nested).expect("source must be preserved");
        assert_eq!(source.to_string(), "host must not be empty");
    }

    #[test]
    fn auth_result_ext_wraps_the_source_into_the_auth_variant() {
        let poisoned: std::result::Result<(), std::io::Error> =
            Err(std::io::Error::other("lock poisoned"));
        let error = poisoned
            .auth_context("failed to read cached token")
            .expect_err("a poisoned lock must map to Auth");
        assert!(matches!(error, RociaDbError::Auth { .. }));
        let message = error.to_string();
        assert!(
            message.contains("failed to read cached token"),
            "message should name the failed step, got: {message}"
        );
        assert!(
            message.contains("lock poisoned"),
            "message should carry the underlying cause, got: {message}"
        );
        assert!(
            std::error::Error::source(&error).is_some(),
            "the underlying error must be preserved as the source"
        );
    }
}
