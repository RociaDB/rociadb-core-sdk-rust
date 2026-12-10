//! File RPCs against the in-process server: the chunked upload contract, the
//! raw `upload_file_stream` escape hatch and the two server-side rules it can
//! break, a byte-exact download of a file larger than one chunk, the two
//! verifying downloads and every failure mode they have, the metadata `stat_file`
//! reports, its two timestamps and its version, the client-side file size ceiling, idempotent
//! deletes, and the two listings.

mod support;

use rociadb_sdk::{
    Bytes, DownloadRange, DownloadResponse, FileStreamUploadOptions, FileUploadOptions,
    RociaDbError, UploadRequest, WriteOptions,
};
use sha2::{Digest, Sha256};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use support::{FakeServer, nth_write_time, payload, sha256};
use tokio::io::AsyncWrite;
use tonic::Code;

const TENANT: &str = "tenant-1";
const BUCKET: &str = "assets";
/// The chunk size the SDK uploads with, and the one thing the server caps.
const ONE_MIB: usize = 1024 * 1024;

/// One item of an `upload_file_chunked` source stream, for the tests that build
/// their chunks in memory rather than reading them off a file.
fn chunk(bytes: Vec<u8>) -> std::io::Result<Bytes> {
    Ok(Bytes::from(bytes))
}

/// A download destination that accepts `allowed` bytes and then fails every
/// further write: a full disk, a closed pipe, a quota exhausted halfway
/// through. Records what it did accept, so a test can tell where it stopped.
///
/// Never answers `Ok(0)` — that means "no progress, but not an error", which
/// `write_all` reports as a `WriteZero` of its own rather than as the failure
/// this stands in for.
struct FailingWriter {
    written: usize,
    allowed: usize,
}

impl FailingWriter {
    fn new(allowed: usize) -> Self {
        Self {
            written: 0,
            allowed,
        }
    }
}

impl AsyncWrite for FailingWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let room = self.allowed.saturating_sub(self.written);
        if room == 0 {
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "the download destination went away",
            )));
        }
        let accepted = room.min(buf.len());
        self.written += accepted;
        Poll::Ready(Ok(accepted))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// A unique path under the system temporary directory, for the tests that
/// download to a real file. Includes the process id and `name`, so parallel
/// tests never collide.
fn temp_path(name: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("rociadb-sdk-{name}-{}.bin", std::process::id()))
}

#[tokio::test]
async fn a_multi_chunk_upload_stats_and_downloads_byte_for_byte() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    // Larger than one chunk and not a multiple of it, so the last message is
    // short — the shape most likely to be mis-sliced.
    let bytes = payload(ONE_MIB * 2 + 4321);

    client
        .upload_file(
            TENANT,
            BUCKET,
            "manual.bin",
            bytes.clone(),
            FileUploadOptions::new().with_content_type("application/pdf"),
        )
        .await
        .expect("the upload must succeed");

    // The wire: exactly three messages, 1 MiB each but the last, metadata on
    // the first one only.
    let upload = server.only_call("Upload");
    let chunk_sizes: Vec<usize> =
        serde_json::from_value(upload.field("chunk_sizes").clone()).expect("recorded chunk sizes");
    assert_eq!(chunk_sizes, vec![ONE_MIB, ONE_MIB, 4321]);
    assert_eq!(upload.str_field("content_type"), "application/pdf");

    let stat = client
        .stat_file(TENANT, BUCKET, "manual.bin")
        .await
        .expect("stat must succeed");
    assert_eq!(stat.size_bytes, bytes.len() as u64);
    assert_eq!(stat.content_type, "application/pdf");
    assert_eq!(
        stat.checksum,
        sha256(&bytes).to_vec(),
        "an upload with no explicit checksum must send the SHA-256 of the bytes"
    );

    let downloaded = client
        .download_file(TENANT, BUCKET, "manual.bin")
        .await
        .expect("the download must succeed");
    assert_eq!(
        downloaded, bytes,
        "the download must reassemble byte for byte, whatever chunk size the server chose"
    );
}

#[tokio::test]
async fn an_empty_file_still_uploads_stats_and_downloads() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .upload_file(
            TENANT,
            BUCKET,
            "empty.bin",
            Vec::new(),
            FileUploadOptions::new(),
        )
        .await
        .expect("a zero-byte upload must succeed");

    let stat = client
        .stat_file(TENANT, BUCKET, "empty.bin")
        .await
        .expect("stat must succeed");
    assert_eq!(stat.size_bytes, 0);
    assert_eq!(stat.checksum, sha256(&[]).to_vec());
    assert!(
        client
            .download_file(TENANT, BUCKET, "empty.bin")
            .await
            .expect("the download must succeed")
            .is_empty()
    );
}

#[tokio::test]
async fn an_explicit_checksum_is_sent_verbatim_and_content_type_defaults() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let declared = [7u8; 32];
    client
        .upload_file(
            TENANT,
            BUCKET,
            "declared.bin",
            b"some bytes".as_slice(),
            FileUploadOptions::new().with_checksum(declared),
        )
        .await
        .expect("the upload must succeed");

    let stat = client
        .stat_file(TENANT, BUCKET, "declared.bin")
        .await
        .expect("stat must succeed");
    assert_eq!(
        stat.checksum,
        declared.to_vec(),
        "a caller-supplied digest must never be recomputed"
    );
    assert_eq!(stat.content_type, "application/octet-stream");
}

#[tokio::test]
async fn upload_file_chunked_rechunks_odd_sized_source_pieces() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    // Deliberately uneven pieces that line up with nothing: 300 KiB + 1,
    // 7 bytes, 900 KiB, and a remainder.
    let sizes = [300 * 1024 + 1, 7, 900 * 1024, 123_456];
    let total: usize = sizes.iter().sum();
    let bytes = payload(total);
    let mut offset = 0;
    let mut pieces = Vec::new();
    for size in sizes {
        pieces.push(chunk(bytes[offset..offset + size].to_vec()));
        offset += size;
    }

    client
        .upload_file_chunked(
            TENANT,
            BUCKET,
            "streamed.bin",
            futures::stream::iter(pieces),
            FileStreamUploadOptions::new(total as u64, sha256(&bytes))
                .with_content_type("text/csv")
                .with_request_id("upload-key-1"),
        )
        .await
        .expect("the chunked upload must succeed");

    let upload = server.only_call("Upload");
    assert_eq!(upload.request_id.as_deref(), Some("upload-key-1"));
    let chunk_sizes: Vec<usize> =
        serde_json::from_value(upload.field("chunk_sizes").clone()).expect("recorded chunk sizes");
    let (last, leading) = chunk_sizes.split_last().expect("at least one message");
    assert!(
        leading.iter().all(|size| *size == ONE_MIB),
        "every message but the last must be exactly 1 MiB, got {chunk_sizes:?}"
    );
    assert!(*last <= ONE_MIB && *last > 0);
    assert_eq!(chunk_sizes.iter().sum::<usize>(), total);

    let downloaded = client
        .download_file(TENANT, BUCKET, "streamed.bin")
        .await
        .expect("the download must succeed");
    assert_eq!(downloaded, bytes);
}

#[tokio::test]
async fn upload_file_stream_passes_a_caller_built_stream_through_unchanged() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = payload(3000);

    // The raw escape hatch: the caller owns the whole wire contract, so this
    // builds the two messages by hand — metadata on the first, a bare chunk on
    // the second — and the SDK forwards them without re-chunking or hashing.
    client
        .upload_file_stream(futures::stream::iter(vec![
            UploadRequest {
                tenant_id: TENANT.to_string(),
                bucket: BUCKET.to_string(),
                file_id: "hand-built.bin".to_string(),
                size_bytes: bytes.len() as u64,
                content_type: "application/x-custom".to_string(),
                checksum: sha256(&bytes).to_vec(),
                chunk: bytes[..1000].to_vec(),
                request_id: "hand-built-key".to_string(),
                ..UploadRequest::default()
            },
            UploadRequest {
                chunk: bytes[1000..].to_vec(),
                ..UploadRequest::default()
            },
        ]))
        .await
        .expect("a correctly built stream must be accepted");

    let upload = server.only_call("Upload");
    assert_eq!(upload.request_id.as_deref(), Some("hand-built-key"));
    let chunk_sizes: Vec<usize> =
        serde_json::from_value(upload.field("chunk_sizes").clone()).expect("recorded chunk sizes");
    assert_eq!(
        chunk_sizes,
        vec![1000, 2000],
        "nothing may re-chunk what the caller sliced itself"
    );
    assert_eq!(
        client
            .download_file(TENANT, BUCKET, "hand-built.bin")
            .await
            .expect("the download must succeed"),
        bytes
    );
}

#[tokio::test]
async fn a_chunk_over_the_one_mebibyte_cap_is_rejected_by_the_server() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    // Only the raw escape hatch can produce this: `upload_file` and
    // `upload_file_chunked` both slice at exactly 1 MiB.
    let oversized = payload(ONE_MIB + 1);

    let error = client
        .upload_file_stream(futures::stream::iter(vec![UploadRequest {
            tenant_id: TENANT.to_string(),
            bucket: BUCKET.to_string(),
            file_id: "oversized.bin".to_string(),
            size_bytes: oversized.len() as u64,
            content_type: String::new(),
            checksum: sha256(&oversized).to_vec(),
            chunk: oversized,
            request_id: String::new(),
            ..UploadRequest::default()
        }]))
        .await
        .expect_err("a chunk over the cap must be refused");
    assert!(error.is_invalid_argument(), "got: {error}");
    assert_eq!(error.reason(), Some("invalid_argument"));
}

#[tokio::test]
async fn a_checksum_of_the_wrong_length_is_rejected_by_the_server() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    // `FileUploadOptions::checksum` is `[u8; 32]`, so the SDK cannot send a
    // wrong length at all — the escape hatch can, and the server is the one
    // that says no. (It checks the length and nothing else, which is why
    // `download_file_verified` exists.)
    let error = client
        .upload_file_stream(futures::stream::iter(vec![UploadRequest {
            tenant_id: TENANT.to_string(),
            bucket: BUCKET.to_string(),
            file_id: "short-checksum.bin".to_string(),
            size_bytes: 3,
            content_type: String::new(),
            checksum: vec![1, 2, 3],
            chunk: b"abc".to_vec(),
            request_id: String::new(),
            ..UploadRequest::default()
        }]))
        .await
        .expect_err("a checksum that is not 32 bytes must be refused");
    assert!(error.is_invalid_argument(), "got: {error}");
}

#[tokio::test]
async fn a_chunk_stream_shorter_than_its_declared_size_is_a_validation_error() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = payload(2048);

    let error = client
        .upload_file_chunked(
            TENANT,
            BUCKET,
            "short.bin",
            futures::stream::iter(vec![chunk(bytes.clone())]),
            // Declares one byte more than the stream will ever produce.
            FileStreamUploadOptions::new(bytes.len() as u64 + 1, sha256(&bytes)),
        )
        .await
        .expect_err("a short stream must be rejected");
    assert!(
        matches!(error, RociaDbError::Validation(_)),
        "the client's own size check must win over whatever the server made of it, got: {error}"
    );
    assert!(error.to_string().contains("size_bytes"));

    // And the same for a stream that produces more than it declared.
    let error = client
        .upload_file_chunked(
            TENANT,
            BUCKET,
            "long.bin",
            futures::stream::iter(vec![chunk(bytes.clone())]),
            FileStreamUploadOptions::new(16, sha256(&bytes)),
        )
        .await
        .expect_err("an overlong stream must be rejected");
    assert!(matches!(error, RociaDbError::Validation(_)), "got: {error}");
}

#[tokio::test]
async fn upload_file_chunked_takes_a_reader_stream_over_a_real_file_unadapted() {
    // The reason the item type is `std::io::Result<Bytes>`: a
    // `tokio_util::io::ReaderStream` over a `tokio::fs::File` is passed in with
    // no adapter, no `map`, no collecting. Nothing here converts anything.
    let server = FakeServer::start().await;
    let client = server.client().await;
    // Over one outgoing chunk and not a multiple of it, so the re-chunker has
    // to reassemble the reader's own 4 KiB-ish slices into 1 MiB messages and
    // end with a short one.
    let bytes = payload(ONE_MIB + 7919);
    let path = temp_path("reader-stream");
    std::fs::write(&path, &bytes).expect("writing the temporary source file must succeed");

    let file = tokio::fs::File::open(&path)
        .await
        .expect("opening the temporary source file must succeed");
    let result = client
        .upload_file_chunked(
            TENANT,
            BUCKET,
            "from-a-file.bin",
            tokio_util::io::ReaderStream::new(file),
            FileStreamUploadOptions::new(bytes.len() as u64, sha256(&bytes)),
        )
        .await;
    // Remove the temporary file before asserting, so a failure does not leave
    // it behind.
    let _ = std::fs::remove_file(&path);
    result.expect("a ReaderStream over a real file must upload as-is");

    let chunk_sizes: Vec<usize> =
        serde_json::from_value(server.only_call("Upload").field("chunk_sizes").clone())
            .expect("recorded chunk sizes");
    assert_eq!(
        chunk_sizes,
        vec![ONE_MIB, 7919],
        "the reader's own slicing must be re-chunked to the wire contract, got {chunk_sizes:?}"
    );
    assert_eq!(
        client
            .download_file(TENANT, BUCKET, "from-a-file.bin")
            .await
            .expect("the download must succeed"),
        bytes,
        "the file must come back byte for byte"
    );
}

#[tokio::test]
async fn a_failing_chunk_source_surfaces_as_an_io_error_not_a_size_mismatch() {
    // The other half of the fallible item type: a read that dies partway
    // through must reach the caller as its own `io::Error`, and must win over
    // whatever the server made of the stream that then ended early — here an
    // `INVALID_ARGUMENT` for a 4096-byte upload that delivered 64 bytes.
    let server = FakeServer::start().await;
    let client = server.client().await;

    let error = client
        .upload_file_chunked(
            TENANT,
            BUCKET,
            "unreadable.bin",
            futures::stream::iter(vec![
                chunk(payload(64)),
                Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "the source disk gave up",
                )),
                chunk(payload(4032)),
            ]),
            FileStreamUploadOptions::new(4096, sha256(&payload(4096))),
        )
        .await
        .expect_err("a failing source must fail the upload");

    match &error {
        RociaDbError::Io { context, source } => {
            assert_eq!(*context, "the upload chunk stream");
            assert_eq!(source.kind(), std::io::ErrorKind::UnexpectedEof);
        }
        other => panic!("expected an Io error, got: {other}"),
    }
    assert!(
        error.to_string().contains("the source disk gave up"),
        "the source's own message must be readable, got: {error}"
    );
    assert!(
        error.code().is_none(),
        "the server's status for the truncated stream must not be what surfaces, got: {error}"
    );
    assert!(
        server
            .stored_file(TENANT, BUCKET, "unreadable.bin")
            .is_none(),
        "an upload abandoned mid-stream must store nothing"
    );
}

/// A download that opens and then dies part-way through. The documentation for
/// `download_file_verified_to` warns that a failed verification has already
/// written bytes, and this is the failure that gets there first — nothing could
/// reach it before the harness could fail a stream mid-transfer, which is why
/// the audit found this path documented but untested.
#[tokio::test]
async fn download_file_verified_to_surfaces_a_mid_stream_failure_over_partial_bytes() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = payload(4 * ONE_MIB);
    client
        .upload_file(
            TENANT,
            BUCKET,
            "torn.bin",
            bytes.clone(),
            FileUploadOptions::new(),
        )
        .await
        .expect("the file must upload");

    server.fail_download_after_chunks(3, Code::Unavailable);
    let mut sink: Vec<u8> = Vec::new();
    let error = client
        .download_file_verified_to(TENANT, BUCKET, "torn.bin", &mut sink)
        .await
        .expect_err("a stream that dies mid-transfer must fail the call");

    // The server's status, not a checksum or size mismatch: verification never
    // got the chance to run, and saying "the digest disagreed" would send the
    // caller after the wrong problem.
    assert_eq!(error.code(), Some(Code::Unavailable), "got: {error}");
    assert!(
        !sink.is_empty() && sink.len() < bytes.len(),
        "the chunks delivered before the failure must already be written, and not all of \
         them: got {} of {} bytes",
        sink.len(),
        bytes.len()
    );
    assert_eq!(
        sink.as_slice(),
        &bytes[..sink.len()],
        "what did get written must be a prefix of the real file"
    );
}

/// A server that answers before reading the request stream, which the harness
/// could not express either: every other scripted upload failure arrives only
/// once the whole stream has been drained, so the client's send side never saw
/// an early refusal.
#[tokio::test]
async fn upload_file_chunked_surfaces_a_server_that_refuses_before_reading() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = payload(2 * ONE_MIB);
    server.fail_upload_before_reading(Code::ResourceExhausted);

    let error = client
        .upload_file_chunked(
            TENANT,
            BUCKET,
            "refused.bin",
            futures::stream::iter(vec![
                chunk(bytes[..ONE_MIB].to_vec()),
                chunk(bytes[ONE_MIB..].to_vec()),
            ]),
            FileStreamUploadOptions::new((2 * ONE_MIB) as u64, sha256(&bytes)),
        )
        .await
        .expect_err("a server that refuses up front must fail the call");

    assert_eq!(
        error.code(),
        Some(Code::ResourceExhausted),
        "the server's own refusal must be what surfaces, not a client-side size rule: {error}"
    );
    assert!(
        server.stored_file(TENANT, BUCKET, "refused.bin").is_none(),
        "a refused upload must store nothing"
    );
}

/// The `request_id` contract on the upload path, which is the one that carries
/// real weight: `upload_file` replays its own request under the *same* key after
/// an `UNAUTHENTICATED`, and `RetryPolicy`'s documentation tells callers to reuse
/// the key on a retried write for exactly this reason. An upload is also the
/// write where re-applying would cost the most — publishing replaces whatever
/// that `file_id` held.
///
/// Absorbed rather than overwritten: the replay carries different bytes, so the
/// first upload's content surviving is what proves the second never ran.
#[tokio::test]
async fn a_replayed_upload_request_id_is_absorbed_rather_than_republished() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let first = payload(2048);
    let second = payload(4096);

    for bytes in [&first, &second] {
        client
            .upload_file(
                TENANT,
                BUCKET,
                "written-once.bin",
                bytes.clone(),
                FileUploadOptions::new().with_request_id("upload-once"),
            )
            .await
            .expect("a replay is absorbed and answered Ok, not rejected");
    }

    assert_eq!(
        server
            .stored_file(TENANT, BUCKET, "written-once.bin")
            .expect("the file must exist")
            .bytes,
        first,
        "the absorbed replay must not have replaced the published file"
    );
    assert_eq!(
        server.call_count("Upload"),
        2,
        "both uploads reach the server — absorption happens there"
    );
}

/// An over-declared upload must publish nothing, and the size class where that
/// used to fail is the one an exact chunk multiple produces: the chunk that
/// completed `size_bytes` was legal on its own, went out, and gave the server a
/// whole stream to commit — so the caller got a `Validation` error for a
/// truncated file stored under their own `file_id`. Worse than a wrong error,
/// because a retry reusing the same `request_id` would be absorbed as a
/// duplicate and never replace it.
#[tokio::test]
async fn an_over_declared_upload_at_a_chunk_multiple_stores_nothing() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    // Declares one chunk, hands over two.
    let bytes = payload(2 * ONE_MIB);

    let error = client
        .upload_file_chunked(
            TENANT,
            BUCKET,
            "over-declared.bin",
            futures::stream::iter(vec![chunk(bytes.clone())]),
            FileStreamUploadOptions::new(ONE_MIB as u64, sha256(&bytes[..ONE_MIB])),
        )
        .await
        .expect_err("more data than declared must fail the upload");

    match &error {
        RociaDbError::Validation(message) => assert!(
            message.contains("more data than size_bytes"),
            "got: {message}"
        ),
        other => panic!("expected a Validation error, got: {other}"),
    }
    assert!(
        server
            .stored_file(TENANT, BUCKET, "over-declared.bin")
            .is_none(),
        "an upload the client refused must never leave a file behind"
    );
}

/// The forgiveness of a source that fails after its last byte has to hold at
/// every size, not only at an exact chunk multiple — a file smaller than one
/// chunk has its whole content buffered and nothing emitted yet, and measuring
/// against bytes already sent made the same failure fatal there.
#[tokio::test]
async fn a_sub_chunk_source_failing_after_its_last_byte_still_succeeds() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = payload(1500);

    client
        .upload_file_chunked(
            TENANT,
            BUCKET,
            "small-then-reset.bin",
            futures::stream::iter(vec![
                chunk(bytes.clone()),
                Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "the socket reset after its last data frame",
                )),
            ]),
            FileStreamUploadOptions::new(bytes.len() as u64, sha256(&bytes)),
        )
        .await
        .expect("every declared byte was read, so the server's Ok is the answer");

    assert_eq!(
        server
            .stored_file(TENANT, BUCKET, "small-then-reset.bin")
            .expect("the file must be stored")
            .bytes,
        bytes
    );
}

/// The mirror image of the test above, and the case that used to be reported
/// wrongly: a source that fails *after* its last declared byte. Every declared
/// byte is already inside a request tonic has taken, so the server sees a
/// complete stream and commits it — and a caller who read the failure as
/// "nothing was written" would delete or re-queue a file that is there and
/// correct.
#[tokio::test]
async fn a_source_failing_after_its_last_declared_byte_reports_the_servers_verdict() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = payload(2 * ONE_MIB);

    client
        .upload_file_chunked(
            TENANT,
            BUCKET,
            "reset-after-last-byte.bin",
            futures::stream::iter(vec![
                chunk(bytes[..ONE_MIB].to_vec()),
                chunk(bytes[ONE_MIB..].to_vec()),
                Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "the socket reset after its last data frame",
                )),
            ]),
            FileStreamUploadOptions::new((2 * ONE_MIB) as u64, sha256(&bytes)),
        )
        .await
        .expect("every declared byte was sent, so the server's Ok is the honest answer");

    let stored = server
        .stored_file(TENANT, BUCKET, "reset-after-last-byte.bin")
        .expect("the file must be stored");
    assert_eq!(stored.bytes, bytes, "the file must be stored whole");
}

#[tokio::test]
async fn download_file_verified_returns_the_bytes_when_everything_agrees() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = payload(ONE_MIB + 17);
    client
        .upload_file(
            TENANT,
            BUCKET,
            "verified.bin",
            bytes.clone(),
            FileUploadOptions::new(),
        )
        .await
        .expect("the upload must succeed");

    let downloaded = client
        .download_file_verified(TENANT, BUCKET, "verified.bin")
        .await
        .expect("a file whose stored checksum matches its bytes must verify");
    assert_eq!(downloaded, bytes);
    // One stat plus one download: the verification costs exactly the extra
    // unary call, nothing more.
    assert_eq!(server.call_count("Stat"), 1);
    assert_eq!(server.call_count("Download"), 1);
}

#[tokio::test]
async fn download_file_verified_rejects_bytes_that_do_not_match_the_stored_checksum() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = payload(4096);
    client
        .upload_file(
            TENANT,
            BUCKET,
            "tampered.bin",
            bytes.clone(),
            FileUploadOptions::new(),
        )
        .await
        .expect("the upload must succeed");
    // Same length, different bytes: only the digest can catch this.
    server.corrupt_stored_bytes(TENANT, BUCKET, "tampered.bin");

    let error = client
        .download_file_verified(TENANT, BUCKET, "tampered.bin")
        .await
        .expect_err("corrupted bytes must not be returned as if they were fine");
    match error {
        RociaDbError::ChecksumMismatch { expected, actual } => {
            assert_eq!(expected, sha256(&bytes).to_vec());
            assert_ne!(actual, expected);
            assert_eq!(actual.len(), 32);
        }
        other => panic!("expected a checksum mismatch, got: {other}"),
    }

    // `download_file` still hands the bad bytes back without complaint —
    // which is exactly the asymmetry the verifying variant exists to close.
    let unverified = client
        .download_file(TENANT, BUCKET, "tampered.bin")
        .await
        .expect("the unverified download must still succeed");
    assert_ne!(unverified, bytes);
}

#[tokio::test]
async fn download_file_verified_rejects_a_stored_checksum_that_never_matched() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = payload(1024);
    client
        .upload_file(
            TENANT,
            BUCKET,
            "mislabelled.bin",
            bytes.clone(),
            FileUploadOptions::new(),
        )
        .await
        .expect("the upload must succeed");
    // The other half of the same problem: the bytes are intact and the
    // *checksum* is wrong. The server never verified it, so only the client
    // can notice.
    server.corrupt_stored_checksum(TENANT, BUCKET, "mislabelled.bin");

    let error = client
        .download_file_verified(TENANT, BUCKET, "mislabelled.bin")
        .await
        .expect_err("a checksum the bytes do not satisfy must fail verification");
    assert!(
        matches!(error, RociaDbError::ChecksumMismatch { .. }),
        "got: {error}"
    );
    let message = error.to_string();
    assert!(
        message.contains(&hex(&sha256(&bytes))),
        "the digest actually computed must be readable in the message, got: {message}"
    );
}

#[tokio::test]
async fn download_file_verified_rejects_a_download_shorter_than_its_metadata() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = payload(4096);
    client
        .upload_file(
            TENANT,
            BUCKET,
            "truncated.bin",
            bytes.clone(),
            FileUploadOptions::new(),
        )
        .await
        .expect("the upload must succeed");
    server.drop_stored_byte(TENANT, BUCKET, "truncated.bin");

    let error = client
        .download_file_verified(TENANT, BUCKET, "truncated.bin")
        .await
        .expect_err("a truncated file must not be returned");
    match error {
        RociaDbError::SizeMismatch { expected, actual } => {
            assert_eq!(expected, bytes.len() as u64);
            assert_eq!(actual, bytes.len() as u64 - 1);
        }
        other => panic!("expected a size mismatch — it is checked first — got: {other}"),
    }
}

#[tokio::test]
async fn download_file_verified_propagates_a_missing_file_as_not_found() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let error = client
        .download_file_verified(TENANT, BUCKET, "absent.bin")
        .await
        .expect_err("an unknown file must fail");
    assert!(error.is_not_found(), "got: {error}");
    // It fails on the stat, before any download is attempted.
    assert_eq!(server.call_count("Stat"), 1);
    assert_eq!(server.call_count("Download"), 0);
}

#[tokio::test]
async fn download_file_verified_to_streams_a_multi_chunk_file_into_a_writer() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    // Several server-side download chunks, and a size that is a multiple of
    // none of them, so the writer has to receive the pieces in order and the
    // last one short.
    let bytes = payload(ONE_MIB + 12_345);
    client
        .upload_file(
            TENANT,
            BUCKET,
            "streamed-out.bin",
            bytes.clone(),
            FileUploadOptions::new(),
        )
        .await
        .expect("the upload must succeed");

    let mut written: Vec<u8> = Vec::new();
    let count = client
        .download_file_verified_to(TENANT, BUCKET, "streamed-out.bin", &mut written)
        .await
        .expect("a file whose stored checksum matches its bytes must verify");

    assert_eq!(count, bytes.len() as u64, "the byte count must be reported");
    assert_eq!(
        written, bytes,
        "the writer must receive the file byte for byte, whatever chunk size the server chose"
    );
    // The same two calls the buffered variant costs: one stat, one download.
    assert_eq!(server.call_count("Stat"), 1);
    assert_eq!(server.call_count("Download"), 1);
}

#[tokio::test]
async fn download_file_verified_to_writes_a_verified_file_to_disk() {
    // The case the method exists for: a `tokio::fs::File` as the destination,
    // so nothing is ever buffered. Read back through the filesystem rather
    // than through the handle, which is also what makes the final `flush()`
    // load-bearing — tokio's `File` holds writes in a buffer of its own.
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = payload(ONE_MIB + 999);
    client
        .upload_file(
            TENANT,
            BUCKET,
            "on-disk.bin",
            bytes.clone(),
            FileUploadOptions::new(),
        )
        .await
        .expect("the upload must succeed");

    let path = temp_path("verified-download");
    let mut file = tokio::fs::File::create(&path)
        .await
        .expect("creating the temporary destination must succeed");
    let result = client
        .download_file_verified_to(TENANT, BUCKET, "on-disk.bin", &mut file)
        .await;
    drop(file);
    let readback = tokio::fs::read(&path).await;
    // Remove the file before asserting, so a failure leaves nothing behind.
    let _ = tokio::fs::remove_file(&path).await;

    assert_eq!(
        result.expect("the verified download must succeed"),
        bytes.len() as u64
    );
    assert_eq!(
        readback.expect("the destination file must be readable"),
        bytes,
        "the file on disk must match the uploaded bytes exactly"
    );
}

#[tokio::test]
async fn download_file_verified_to_rejects_bytes_that_do_not_match_the_stored_checksum() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = payload(4096);
    client
        .upload_file(
            TENANT,
            BUCKET,
            "tampered-out.bin",
            bytes.clone(),
            FileUploadOptions::new(),
        )
        .await
        .expect("the upload must succeed");
    // Same length, different bytes: only the digest can catch this.
    server.corrupt_stored_bytes(TENANT, BUCKET, "tampered-out.bin");

    let mut written: Vec<u8> = Vec::new();
    let error = client
        .download_file_verified_to(TENANT, BUCKET, "tampered-out.bin", &mut written)
        .await
        .expect_err("corrupted bytes must not be reported as verified");
    match error {
        RociaDbError::ChecksumMismatch { expected, actual } => {
            assert_eq!(expected, sha256(&bytes).to_vec());
            assert_eq!(actual.len(), 32);
            assert_ne!(actual, expected);
        }
        other => panic!("expected a checksum mismatch, got: {other}"),
    }
    assert_eq!(
        written.len(),
        bytes.len(),
        "the writer has already received the whole file — discarding it is the caller's job"
    );
}

#[tokio::test]
async fn download_file_verified_to_rejects_a_download_shorter_than_its_metadata() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = payload(4096);
    client
        .upload_file(
            TENANT,
            BUCKET,
            "truncated-out.bin",
            bytes.clone(),
            FileUploadOptions::new(),
        )
        .await
        .expect("the upload must succeed");
    server.drop_stored_byte(TENANT, BUCKET, "truncated-out.bin");

    let mut written: Vec<u8> = Vec::new();
    let error = client
        .download_file_verified_to(TENANT, BUCKET, "truncated-out.bin", &mut written)
        .await
        .expect_err("a truncated file must not be reported as verified");
    match error {
        RociaDbError::SizeMismatch { expected, actual } => {
            assert_eq!(expected, bytes.len() as u64);
            assert_eq!(actual, bytes.len() as u64 - 1);
        }
        other => panic!("expected a size mismatch — it is checked first — got: {other}"),
    }
    assert_eq!(
        written.len(),
        bytes.len() - 1,
        "everything that arrived was written before the shortfall could be noticed"
    );
}

#[tokio::test]
async fn download_file_verified_to_surfaces_a_failing_writer_as_an_io_error() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    // Comfortably more than one server-side download chunk, so the writer
    // fails partway through a real multi-chunk transfer.
    let bytes = payload(512 * 1024);
    client
        .upload_file(
            TENANT,
            BUCKET,
            "unwritable.bin",
            bytes.clone(),
            FileUploadOptions::new(),
        )
        .await
        .expect("the upload must succeed");

    let mut writer = FailingWriter::new(70_000);
    let error = client
        .download_file_verified_to(TENANT, BUCKET, "unwritable.bin", &mut writer)
        .await
        .expect_err("a writer that refuses bytes must fail the download");
    match &error {
        RociaDbError::Io { context, source } => {
            assert_eq!(*context, "writing the downloaded file");
            assert_eq!(source.kind(), std::io::ErrorKind::BrokenPipe);
        }
        other => panic!("expected an Io error, got: {other}"),
    }
    assert!(
        error.code().is_none(),
        "a failing writer is the caller's own I/O, not a gRPC status, got: {error}"
    );
    assert!(
        error
            .to_string()
            .contains("the download destination went away"),
        "the writer's own message must be readable, got: {error}"
    );
    assert_eq!(
        writer.written, 70_000,
        "everything the writer accepted must have been written before it refused"
    );
}

#[tokio::test]
async fn download_file_verified_to_propagates_a_missing_file_as_not_found() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let mut written: Vec<u8> = Vec::new();
    let error = client
        .download_file_verified_to(TENANT, BUCKET, "absent-out.bin", &mut written)
        .await
        .expect_err("an unknown file must fail");
    assert!(error.is_not_found(), "got: {error}");
    // It fails on the stat, before any download is attempted — and so before
    // the writer is touched.
    assert_eq!(server.call_count("Stat"), 1);
    assert_eq!(server.call_count("Download"), 0);
    assert!(written.is_empty());
}

#[tokio::test]
async fn a_lowered_max_file_bytes_rejects_an_upload_and_a_raised_one_lets_it_through() {
    let server = FakeServer::start().await;
    let bytes = payload(4096);

    // A ceiling under the file: rejected client-side, and the recorder proves
    // the server was never even contacted.
    let strict = server
        .builder()
        .max_file_bytes(1024)
        .build_with_channel(server.channel())
        .await
        .expect("building a client with a lowered file size ceiling must succeed");
    let error = strict
        .upload_file(
            TENANT,
            BUCKET,
            "gated.bin",
            bytes.clone(),
            FileUploadOptions::new(),
        )
        .await
        .expect_err("a file over the client's own ceiling must be rejected");
    assert!(matches!(error, RociaDbError::Validation(_)), "got: {error}");
    assert!(error.to_string().contains("1024"));

    // The chunked path reads the same ceiling, and declares its size up front,
    // so it too never opens a call.
    let error = strict
        .upload_file_chunked(
            TENANT,
            BUCKET,
            "gated-stream.bin",
            futures::stream::iter(vec![chunk(bytes.clone())]),
            FileStreamUploadOptions::new(bytes.len() as u64, sha256(&bytes)),
        )
        .await
        .expect_err("a declared size over the client's own ceiling must be rejected");
    assert!(matches!(error, RociaDbError::Validation(_)), "got: {error}");
    assert!(
        server.calls().is_empty(),
        "a client-side rejection must reach the server not at all, got: {:?}",
        server.calls()
    );

    // The very same upload, on a client whose ceiling is exactly the file's
    // size: through it goes, and the server stores it.
    let generous = server
        .builder()
        .max_file_bytes(bytes.len() as u64)
        .build_with_channel(server.channel())
        .await
        .expect("building a client with a raised file size ceiling must succeed");
    generous
        .upload_file(
            TENANT,
            BUCKET,
            "gated.bin",
            bytes.clone(),
            FileUploadOptions::new(),
        )
        .await
        .expect("a file of exactly the ceiling must be sent: the gate is >, not >=");
    assert_eq!(
        server.call_count("Upload"),
        1,
        "exactly one upload may have reached the server"
    );
    assert_eq!(
        generous
            .download_file(TENANT, BUCKET, "gated.bin")
            .await
            .expect("the download must succeed"),
        bytes
    );
}

#[tokio::test]
async fn stat_file_reports_timestamps_that_parse_into_the_instant_the_server_stamped() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .upload_file(
            TENANT,
            BUCKET,
            "stamped.bin",
            b"bytes".as_slice(),
            FileUploadOptions::new(),
        )
        .await
        .expect("the upload must succeed");

    let metadata = client
        .stat_file(TENANT, BUCKET, "stamped.bin")
        .await
        .expect("stat must succeed");
    let stored = server
        .stored_file(TENANT, BUCKET, "stamped.bin")
        .expect("the server must hold the file it just accepted");

    // The server's own text reaches the caller untouched, through both
    // accessors: whatever else happens, nothing rewrites the string.
    assert_eq!(metadata.created_at.as_str(), stored.created_at);
    assert_eq!(metadata.updated_at.as_str(), stored.updated_at);
    assert_eq!(metadata.created_at.to_string(), stored.created_at);

    // And it parses back to the instant the server formatted — the first write
    // of a fresh server — which is the whole round trip: instant, to text, to
    // the wire, to an instant again.
    let created = metadata
        .created_at
        .system_time()
        .expect("an RFC 3339 timestamp must parse");
    assert_eq!(created, nth_write_time(1));
    assert_eq!(
        metadata
            .updated_at
            .system_time()
            .expect("an RFC 3339 timestamp must parse"),
        created,
        "a file that has never been replaced was written exactly once"
    );
    assert_eq!(
        metadata.created_at, metadata.updated_at,
        "and the two strings are identical, not merely equivalent"
    );
    let nanos_since_epoch = created
        .duration_since(std::time::UNIX_EPOCH)
        .expect("the harness stamps instants after 1970")
        .as_nanos();
    assert_eq!(
        metadata
            .created_at
            .unix_nanos()
            .expect("an RFC 3339 timestamp must parse"),
        i128::try_from(nanos_since_epoch).expect("an instant fits in an i128"),
        "the numeric accessor must agree with the SystemTime one"
    );
}

/// rocia-db stamps an upload that brings no dates with its commit time, in
/// both fields, a replacement included: `created_at` is not the first
/// upload's date.
#[tokio::test]
async fn a_replacement_upload_stamps_both_dates_with_its_own_commit_time() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let upload = |bytes: Vec<u8>| {
        let client = client.clone();
        async move {
            client
                .upload_file(
                    TENANT,
                    BUCKET,
                    "replaced.bin",
                    bytes,
                    FileUploadOptions::new(),
                )
                .await
                .expect("the upload must succeed");
        }
    };

    upload(payload(128)).await;
    let first = client
        .stat_file(TENANT, BUCKET, "replaced.bin")
        .await
        .expect("stat must succeed");
    assert_eq!(first.created_at, first.updated_at);

    // Re-uploading an existing `file_id` replaces it — no delete first, no
    // error for the duplicate.
    upload(payload(256)).await;
    let second = client
        .stat_file(TENANT, BUCKET, "replaced.bin")
        .await
        .expect("stat must succeed");

    assert_eq!(
        second.created_at, second.updated_at,
        "a replacement the server dates stamps both fields with one commit time"
    );
    assert_ne!(
        second.created_at, first.created_at,
        "created_at is the replacement's commit time, not the first upload's"
    );
    assert_eq!(second.size_bytes, 256, "the metadata is the new file's");

    let replaced = first
        .updated_at
        .system_time()
        .expect("an RFC 3339 timestamp must parse");
    let replacement = second
        .updated_at
        .system_time()
        .expect("an RFC 3339 timestamp must parse");
    assert!(
        replacement
            .duration_since(replaced)
            .expect("the replacement is the later instant")
            >= Duration::from_secs(1),
        "the harness advances its clock a second per write"
    );
    assert!(
        second.created_at.unix_nanos().expect("parses")
            > first.created_at.unix_nanos().expect("parses"),
        "the numeric accessor must order the two the same way"
    );
}

#[tokio::test]
async fn a_timestamp_the_server_did_not_write_as_rfc3339_still_reaches_the_caller_raw() {
    // Nothing in `proto/` says which format the server writes these in, so the
    // SDK parses lazily and keeps the string. This is that promise under test:
    // a server formatting a local date and time with no offset costs the caller
    // `system_time()` and nothing else.
    let server = FakeServer::start().await;
    server.emit_non_rfc3339_timestamps();
    let client = server.client().await;
    client
        .upload_file(
            TENANT,
            BUCKET,
            "other-format.bin",
            b"bytes".as_slice(),
            FileUploadOptions::new(),
        )
        .await
        .expect("the upload must succeed");

    let metadata = client
        .stat_file(TENANT, BUCKET, "other-format.bin")
        .await
        .expect("an unreadable timestamp must not fail the call itself");
    let stored = server
        .stored_file(TENANT, BUCKET, "other-format.bin")
        .expect("the server must hold the file it just accepted");
    assert!(
        stored.created_at.contains(' ') && !stored.created_at.ends_with('Z'),
        "the knob must have dropped the offset, got: {}",
        stored.created_at
    );

    // The raw string is still exactly what the server sent.
    assert_eq!(metadata.created_at.as_str(), stored.created_at);
    assert_eq!(metadata.updated_at.to_string(), stored.updated_at);

    // Only the parse fails, and it says what it refused and why.
    let error = metadata
        .created_at
        .system_time()
        .expect_err("a timestamp with no offset must not resolve to an instant");
    match &error {
        RociaDbError::Decode { context, .. } => assert_eq!(*context, "file timestamp"),
        other => panic!("expected a Decode error, got: {other}"),
    }
    let message = error.to_string();
    assert!(
        message.contains(&stored.created_at),
        "the error must quote the value it refused, got: {message}"
    );
    assert!(
        message.contains("offset"),
        "the error must name what is missing, got: {message}"
    );
    assert!(
        error.code().is_none(),
        "a timestamp this SDK cannot read is not a gRPC status, got: {error}"
    );
    assert!(
        metadata.updated_at.unix_nanos().is_err(),
        "both accessors run the same parser"
    );

    // And the rest of the response is untouched: the call succeeded.
    assert_eq!(metadata.size_bytes, 5);
    assert_eq!(metadata.content_type, "application/octet-stream");
    assert_eq!(metadata.checksum, sha256(b"bytes").to_vec());
}

#[tokio::test]
async fn delete_file_is_idempotent() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .upload_file(
            TENANT,
            BUCKET,
            "doomed.bin",
            b"bytes".as_slice(),
            FileUploadOptions::new(),
        )
        .await
        .expect("the upload must succeed");

    for attempt in 0..3 {
        client
            .delete_file(TENANT, BUCKET, "doomed.bin", WriteOptions::new())
            .await
            .unwrap_or_else(|error| panic!("delete {attempt} must succeed, got: {error}"));
    }
    client
        .delete_file(TENANT, BUCKET, "never.bin", WriteOptions::new())
        .await
        .expect("deleting a file that never existed must succeed");

    assert!(
        client
            .stat_file(TENANT, BUCKET, "doomed.bin")
            .await
            .expect_err("the deleted file must be gone")
            .is_not_found()
    );
}

#[tokio::test]
async fn list_buckets_and_list_files_page_over_what_was_uploaded() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    for (bucket, file_id) in [
        (BUCKET, "a.bin"),
        (BUCKET, "b.bin"),
        (BUCKET, "c.bin"),
        ("archive", "old.bin"),
    ] {
        client
            .upload_file(
                TENANT,
                bucket,
                file_id,
                b"x".as_slice(),
                FileUploadOptions::new(),
            )
            .await
            .expect("the upload must succeed");
    }

    let buckets = client
        .list_buckets(TENANT, None, None)
        .await
        .expect("listing buckets must succeed");
    assert_eq!(
        buckets.items,
        vec!["archive".to_string(), "assets".to_string()]
    );
    assert!(buckets.next_cursor.is_none());

    let first = client
        .list_files(TENANT, BUCKET, Some(2), None)
        .await
        .expect("listing files must succeed");
    assert_eq!(first.items, vec!["a.bin".to_string(), "b.bin".to_string()]);
    let second = client
        .list_files(TENANT, BUCKET, Some(2), first.next_cursor.as_deref())
        .await
        .expect("the second page must succeed");
    assert_eq!(second.items, vec!["c.bin".to_string()]);
    assert!(second.next_cursor.is_none());

    // An unknown bucket is an empty page, not an error.
    let unknown = client
        .list_files(TENANT, "no-such-bucket", None, None)
        .await
        .expect("an unknown bucket must still succeed");
    assert!(unknown.items.is_empty());
}

/// Lowercase hex, for comparing against the message
/// [`RociaDbError::ChecksumMismatch`] renders.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A restore gives a file back the dates it had elsewhere: both travel on the
/// first message, and `stat_file` returns them as written — on a replacement
/// too, where the server would otherwise stamp its commit time on both.
#[tokio::test]
async fn upload_timestamps_reach_the_wire_and_come_back_from_stat_as_written() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    client
        .upload_file(
            TENANT,
            BUCKET,
            "restored.bin",
            payload(64),
            FileUploadOptions::new(),
        )
        .await
        .expect("the first upload must succeed");

    let created_at = "2024-01-01T00:00:00Z";
    let updated_at = "2024-03-01T12:30:45.5+02:00";
    client
        .upload_file(
            TENANT,
            BUCKET,
            "restored.bin",
            payload(2 * ONE_MIB + 1),
            FileUploadOptions::new().with_timestamps(created_at, updated_at),
        )
        .await
        .expect("a dated upload must succeed");

    let calls = server.calls_for("Upload");
    let dated = calls.last().expect("the dated upload was recorded");
    assert_eq!(dated.field("created_at"), created_at);
    assert_eq!(dated.field("updated_at"), updated_at);
    let undated = calls.first().expect("the first upload was recorded");
    assert_eq!(
        undated.field("created_at"),
        "",
        "an upload that sets no dates must leave them empty, for the server to stamp"
    );

    let metadata = client
        .stat_file(TENANT, BUCKET, "restored.bin")
        .await
        .expect("stat must succeed");
    assert_eq!(metadata.created_at.as_str(), created_at);
    assert_eq!(metadata.updated_at.as_str(), updated_at);

    // The same metadata feeds the next copy without reformatting anything.
    let bytes = client
        .download_file(TENANT, BUCKET, "restored.bin")
        .await
        .expect("the download must succeed");
    let size = bytes.len() as u64;
    let checksum = sha256(&bytes);
    client
        .upload_file_chunked(
            TENANT,
            BUCKET,
            "copy.bin",
            futures::stream::iter(vec![chunk(bytes)]),
            FileStreamUploadOptions::new(size, checksum)
                .with_timestamps(metadata.created_at, metadata.updated_at),
        )
        .await
        .expect("a dated chunked upload must succeed");
    let copy = client
        .stat_file(TENANT, BUCKET, "copy.bin")
        .await
        .expect("stat must succeed");
    assert_eq!(copy.created_at.as_str(), created_at);
    assert_eq!(copy.updated_at.as_str(), updated_at);
}

/// The options' fields are public, so a caller can set one date without the
/// other; the server refuses that, and the SDK passes the refusal through
/// rather than stamping or guessing the missing half.
#[tokio::test]
async fn an_upload_with_one_date_and_not_the_other_is_refused_by_the_server() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let mut options = FileUploadOptions::new();
    options.created_at = Some("2024-01-01T00:00:00Z".to_string());

    let error = client
        .upload_file(TENANT, BUCKET, "half-dated.bin", payload(16), options)
        .await
        .expect_err("one date without the other must be refused");
    assert_eq!(error.code(), Some(Code::InvalidArgument));
    assert!(
        client
            .stat_file(TENANT, BUCKET, "half-dated.bin")
            .await
            .expect_err("a refused upload publishes nothing")
            .is_not_found()
    );
}

#[tokio::test]
async fn stat_file_version_changes_on_every_upload_even_with_identical_bytes() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = payload(1000);
    let mut versions = Vec::new();
    for _ in 0..2 {
        client
            .upload_file(
                TENANT,
                BUCKET,
                "same.bin",
                bytes.clone(),
                FileUploadOptions::new(),
            )
            .await
            .expect("the upload must succeed");
        let stat = client
            .stat_file(TENANT, BUCKET, "same.bin")
            .await
            .expect("stat must succeed");
        versions.push(
            stat.version
                .expect("a 1.1 server reports the published version"),
        );
    }
    assert_ne!(
        versions[0], versions[1],
        "every committed upload is a new version, even of identical bytes"
    );
    let again = client
        .stat_file(TENANT, BUCKET, "same.bin")
        .await
        .expect("stat must succeed");
    assert_eq!(
        again.version.as_deref(),
        Some(versions[1].as_str()),
        "reading twice without an upload in between returns the same version"
    );
}

#[tokio::test]
async fn stat_file_version_is_none_against_rocia_db_1_0() {
    let server = FakeServer::start().await;
    server.act_as_rocia_db_1_0();
    let client = server.client().await;
    client
        .upload_file(
            TENANT,
            BUCKET,
            "old.bin",
            payload(10),
            FileUploadOptions::new(),
        )
        .await
        .expect("the upload must succeed");
    let stat = client
        .stat_file(TENANT, BUCKET, "old.bin")
        .await
        .expect("stat must succeed");
    assert_eq!(stat.version, None, "a 1.0 server sends no version");
}

/// `FileMetadata`'s equality covers `version`, which is what 2.1.0 changed:
/// the same bytes uploaded twice under the same supplied dates (a restore run
/// twice) compare unequal although every other field matches, and so does one
/// unchanged file read from a 1.1 instance and then from one still on 1.0, as
/// during a rolling upgrade. `checksum` and `size_bytes` are what say that the
/// content is the same.
#[tokio::test]
async fn file_metadata_equality_covers_the_version() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = payload(1000);
    let mut stats = Vec::new();
    for _ in 0..2 {
        client
            .upload_file(
                TENANT,
                BUCKET,
                "restored-twice.bin",
                bytes.clone(),
                FileUploadOptions::new()
                    .with_timestamps("2024-01-01T00:00:00Z", "2024-03-01T00:00:00Z"),
            )
            .await
            .expect("the upload must succeed");
        stats.push(
            client
                .stat_file(TENANT, BUCKET, "restored-twice.bin")
                .await
                .expect("stat must succeed"),
        );
    }
    let (first, second) = (&stats[0], &stats[1]);
    assert_eq!(first.size_bytes, second.size_bytes);
    assert_eq!(first.content_type, second.content_type);
    assert_eq!(first.checksum, second.checksum);
    assert_eq!(first.created_at, second.created_at);
    assert_eq!(first.updated_at, second.updated_at);
    assert_ne!(first.version, second.version, "two uploads, two versions");
    assert_ne!(
        first, second,
        "equality covers the version: the same bytes and dates uploaded twice differ"
    );

    // The same file, unchanged, read from an instance still on 1.0.
    server.act_as_rocia_db_1_0();
    let from_older = client
        .stat_file(TENANT, BUCKET, "restored-twice.bin")
        .await
        .expect("stat must succeed");
    assert_eq!(from_older.version, None, "a 1.0 instance sends no version");
    assert_eq!(from_older.checksum, second.checksum);
    assert_eq!(from_older.updated_at, second.updated_at);
    assert_ne!(
        &from_older, second,
        "one file read from two server versions compares unequal"
    );
}

/// Every byte of a download stream, or the status that ended it.
async fn read_stream(
    mut stream: tonic::codec::Streaming<DownloadResponse>,
) -> Result<Vec<u8>, tonic::Status> {
    let mut bytes = Vec::new();
    while let Some(message) = stream.message().await? {
        bytes.extend_from_slice(&message.chunk);
    }
    Ok(bytes)
}

/// Upload `len` bytes of [`payload`] as `file_id` and return them.
async fn seed_file(client: &rociadb_sdk::RociaDbClient, file_id: &str, len: usize) -> Vec<u8> {
    let bytes = payload(len);
    client
        .upload_file(
            TENANT,
            BUCKET,
            file_id,
            bytes.clone(),
            FileUploadOptions::new(),
        )
        .await
        .expect("seeding must succeed");
    bytes
}

#[tokio::test]
async fn download_file_range_serves_the_requested_bytes() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    // More than one of the server's download chunks.
    let bytes = seed_file(&client, "ranged.bin", 200_000).await;

    let stream = client
        .download_file_range(
            TENANT,
            BUCKET,
            "ranged.bin",
            DownloadRange::new().with_offset(3).with_length(4),
        )
        .await
        .expect("the range must open");
    assert_eq!(read_stream(stream).await.expect("complete"), bytes[3..7]);

    let call = server.calls_for("Download").pop().expect("recorded");
    assert_eq!(call.field("offset"), &serde_json::json!(3));
    assert_eq!(call.field("length"), &serde_json::json!(4));

    // A range across a chunk boundary of the server's slicing, and one that
    // starts inside a later chunk and runs to the end.
    for (offset, length) in [(65_000_u64, Some(2_000_u64)), (150_001, None)] {
        let mut range = DownloadRange::new().with_offset(offset);
        if let Some(length) = length {
            range = range.with_length(length);
        }
        let stream = client
            .download_file_range(TENANT, BUCKET, "ranged.bin", range)
            .await
            .expect("the range must open");
        let start = offset as usize;
        let end = length.map_or(bytes.len(), |length| start + length as usize);
        assert_eq!(
            read_stream(stream).await.expect("complete"),
            bytes[start..end],
            "offset {offset}, length {length:?}"
        );
    }
}

#[tokio::test]
async fn a_range_reaching_past_the_end_stops_at_the_end() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = seed_file(&client, "short.bin", 100).await;

    let stream = client
        .download_file_range(
            TENANT,
            BUCKET,
            "short.bin",
            DownloadRange::new().with_offset(90).with_length(1_000_000),
        )
        .await
        .expect("a range past the end is not an error");
    assert_eq!(read_stream(stream).await.expect("complete"), bytes[90..]);

    let stream = client
        .download_file_range(
            TENANT,
            BUCKET,
            "short.bin",
            DownloadRange::new().with_offset(1).with_length(u64::MAX),
        )
        .await
        .expect("offset + length must not overflow");
    assert_eq!(read_stream(stream).await.expect("complete"), bytes[1..]);
}

#[tokio::test]
async fn offset_at_the_size_is_an_empty_stream_and_past_it_out_of_range() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_file(&client, "done.bin", 100).await;

    let stream = client
        .download_file_range(
            TENANT,
            BUCKET,
            "done.bin",
            DownloadRange::new().with_offset(100),
        )
        .await
        .expect("resuming a complete download succeeds");
    assert!(read_stream(stream).await.expect("complete").is_empty());

    let error = client
        .download_file_range(
            TENANT,
            BUCKET,
            "done.bin",
            DownloadRange::new().with_offset(101),
        )
        .await
        .expect_err("an offset past the end is refused when the call opens");
    assert_eq!(error.code(), Some(Code::OutOfRange), "got: {error}");
    assert_eq!(error.reason(), Some("out_of_range"));
}

/// `max_decoding_message_size` reaches the file client too, and on a download
/// the message it refuses is a chunk: the stream opens, then fails with the
/// `OUT_OF_RANGE` tonic raises, which carries no `reason` — unlike the server's
/// own `OUT_OF_RANGE` for an offset past the end, which carries `out_of_range`.
/// A range whose chunks fit is unaffected: the ceiling is per message, not per
/// file.
#[tokio::test]
async fn a_chunk_over_the_decoding_limit_is_out_of_range_with_no_reason() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    // One 4 KiB chunk: the harness slices a download every 64 KiB + 7 bytes.
    let bytes = seed_file(&client, "chunky.bin", 4096).await;
    let small = server
        .builder()
        .max_decoding_message_size(1024)
        .build_with_channel(server.channel())
        .await
        .expect("building the client must succeed");

    let stream = small
        .download_file_range(TENANT, BUCKET, "chunky.bin", DownloadRange::new())
        .await
        .expect("the ceiling applies to messages, so the stream still opens");
    let status = read_stream(stream)
        .await
        .expect_err("a 4 KiB chunk outgrows a 1 KiB ceiling");
    assert_eq!(status.code(), Code::OutOfRange, "got: {status}");
    assert!(
        status.metadata().get("reason").is_none(),
        "tonic's refusal carries no reason, got: {status:?}"
    );

    let error = small
        .download_file(TENANT, BUCKET, "chunky.bin")
        .await
        .expect_err("the whole-file helper meets the same chunk");
    assert_eq!(error.code(), Some(Code::OutOfRange), "got: {error}");
    assert_eq!(error.reason(), None, "got: {error}");

    let tail = small
        .download_file_range(
            TENANT,
            BUCKET,
            "chunky.bin",
            DownloadRange::new().with_offset(3584),
        )
        .await
        .expect("the stream opens");
    assert_eq!(
        read_stream(tail).await.expect("512 bytes fit in 1 KiB"),
        bytes[3584..]
    );

    let error = small
        .download_file_range(
            TENANT,
            BUCKET,
            "chunky.bin",
            DownloadRange::new().with_offset(4097),
        )
        .await
        .expect_err("an offset past the end is the server's refusal");
    assert_eq!(error.code(), Some(Code::OutOfRange), "got: {error}");
    assert_eq!(error.reason(), Some("out_of_range"));
}

#[tokio::test]
async fn a_stale_if_version_is_a_version_mismatch() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_file(&client, "moving.bin", 100).await;
    let first = client
        .stat_file(TENANT, BUCKET, "moving.bin")
        .await
        .expect("stat must succeed")
        .version
        .expect("a 1.1 server reports the version");

    let stream = client
        .download_file_range(
            TENANT,
            BUCKET,
            "moving.bin",
            DownloadRange::new()
                .with_offset(50)
                .with_if_version(first.clone()),
        )
        .await
        .expect("the current version is served");
    assert_eq!(read_stream(stream).await.expect("complete").len(), 50);

    // A new upload is a new version, even of the same length.
    seed_file(&client, "moving.bin", 100).await;
    let error = client
        .download_file_range(
            TENANT,
            BUCKET,
            "moving.bin",
            DownloadRange::new().with_offset(50).with_if_version(first),
        )
        .await
        .expect_err("the file was replaced since the version was read");
    assert!(error.is_version_mismatch(), "got: {error}");

    let absent = client
        .download_file_range(
            TENANT,
            BUCKET,
            "absent.bin",
            DownloadRange::new().with_if_version("00000000000000000001"),
        )
        .await
        .expect_err("an absent file stays NOT_FOUND");
    assert!(absent.is_not_found(), "got: {absent}");
}

#[tokio::test]
async fn a_range_against_rocia_db_1_0_serves_the_whole_file() {
    let server = FakeServer::start().await;
    server.act_as_rocia_db_1_0();
    let client = server.client().await;
    let bytes = seed_file(&client, "old.bin", 100).await;

    let stream = client
        .download_file_range(
            TENANT,
            BUCKET,
            "old.bin",
            DownloadRange::new()
                .with_offset(10)
                .with_length(5)
                .with_if_version("00000000000000000001"),
        )
        .await
        .expect("a 1.0 server ignores the range and the version");
    assert_eq!(
        read_stream(stream).await.expect("complete"),
        bytes,
        "which is why a caller checks stat_file(..).version first"
    );
}

#[tokio::test]
async fn an_invalid_range_is_refused_before_any_call() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    for range in [
        DownloadRange::new().with_length(0),
        DownloadRange::new().with_if_version(""),
    ] {
        let error = client
            .download_file_range(TENANT, BUCKET, "any.bin", range.clone())
            .await
            .expect_err("refused client-side");
        assert!(
            matches!(error, RociaDbError::Validation(_)),
            "{range:?}: {error:?}"
        );
    }
    assert_eq!(server.call_count("Download"), 0);
}

/// The resume algorithm `docs/files.md` documents, run for real: the version
/// is pinned from `stat`, taken before the first byte, and each interrupted
/// part resumes from the bytes already received.
async fn resume_download(
    client: &rociadb_sdk::RociaDbClient,
    file_id: &str,
    stat: rociadb_sdk::FileMetadata,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let Some(version) = stat.version else {
        return Ok(client.download_file(TENANT, BUCKET, file_id).await?);
    };
    let mut received: Vec<u8> = Vec::new();
    for _attempt in 0..3 {
        let range = DownloadRange::new()
            .with_offset(received.len() as u64)
            .with_if_version(version.clone());
        let mut stream = client
            .download_file_range(TENANT, BUCKET, file_id, range)
            .await?;
        let mut complete = false;
        loop {
            match stream.message().await {
                Ok(Some(message)) => received.extend_from_slice(&message.chunk),
                Ok(None) => {
                    complete = true;
                    break;
                }
                Err(_interrupted) => break,
            }
        }
        if received.len() as u64 > stat.size_bytes {
            received.clear();
            continue;
        }
        if complete && received.len() as u64 == stat.size_bytes {
            if Sha256::digest(&received).as_slice() != stat.checksum.as_slice() {
                return Err("the bytes received do not match the file's checksum".into());
            }
            return Ok(received);
        }
    }
    Err("the download kept failing".into())
}

#[tokio::test]
async fn the_documented_resume_reassembles_an_interrupted_download() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = seed_file(&client, "resumed.bin", 200_000).await;
    let stat = client
        .stat_file(TENANT, BUCKET, "resumed.bin")
        .await
        .expect("stat must succeed");
    server.fail_download_after_chunks(1, Code::Unavailable);

    let received = resume_download(&client, "resumed.bin", stat)
        .await
        .expect("the second part completes the file");
    assert_eq!(received, bytes);
}

#[tokio::test]
async fn the_documented_resume_survives_an_older_instance_ignoring_the_range() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    let bytes = seed_file(&client, "rolling.bin", 200_000).await;
    // The stat reaches a 1.1 instance and reports a version; every download
    // after it reaches an instance still on 1.0, as during a rolling upgrade,
    // which ignores the range and sends the whole file from byte 0.
    let stat = client
        .stat_file(TENANT, BUCKET, "rolling.bin")
        .await
        .expect("stat must succeed");
    server.act_as_rocia_db_1_0();
    server.fail_download_after_chunks(1, Code::Unavailable);

    let received = resume_download(&client, "rolling.bin", stat)
        .await
        .expect("the resume ends with the file or an error, never a wrong file");
    assert_eq!(received.len(), bytes.len(), "no byte appended twice");
    assert_eq!(received, bytes);
}

#[tokio::test]
async fn the_documented_resume_gives_up_with_an_error_not_a_truncated_file() {
    let server = FakeServer::start().await;
    let client = server.client().await;
    seed_file(&client, "flaky.bin", 200_000).await;
    let stat = client
        .stat_file(TENANT, BUCKET, "flaky.bin")
        .await
        .expect("stat must succeed");

    // Every attempt the algorithm makes breaks after one chunk.
    server.fail_downloads_after_chunks(3, 1, Code::Unavailable);

    match resume_download(&client, "flaky.bin", stat).await {
        Ok(received) => panic!(
            "a download that never completed returned Ok with {} of 200000 bytes",
            received.len()
        ),
        Err(error) => assert!(error.to_string().contains("kept failing"), "got: {error}"),
    }
}
