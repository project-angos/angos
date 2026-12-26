//! The filesystem endpoints under `<name>/_angos/layers/<digest>/`: the entry
//! listing of a layer, indexed on first request, one file out of it, and what
//! a file holds once decoded. All read under the blob's ownership check, since
//! a listing tells what the bytes hold.

use std::io::{Cursor, Error as IoError, ErrorKind, Read, Write};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use futures_util::{StreamExt, TryStreamExt, stream};
use tokio::io::{AsyncRead, AsyncReadExt, empty};
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::task::spawn_blocking;
use tokio::time::timeout;
use tokio_util::io::{StreamReader, SyncIoBridge};
use tracing::instrument;

use angos_extension_service::{
    EntryKind, LayerEntries, LayerEntriesRequest, LayerEntry, LayerFile, LayerFileDetails,
    LayerFileDetailsRequest, LayerFileRequest, LayerListing,
};
use angos_oci::{Digest, Namespace};

use crate::jobs::Queue;
use crate::layer::{self, IndexLayerPayload, Indexed, Listing, elf, pem};
use crate::registry::holding::Hold;
use crate::registry::{Error, Registry};

/// The boxed reader a layer file streams through. The gzip decode path is
/// `!Unpin`, so this is a pinned box rather than the storage `BoxedReader`.
pub type LayerFileReader = Pin<Box<dyn AsyncRead + Send>>;

/// Gzipped-layer reads decoding at once: well below tokio's 512 blocking
/// threads, so storage calls and indexing keep theirs.
pub const CONCURRENT_DECODES: usize = 64;
/// How long a decode waits on a client that reads nothing before it gives up.
pub const DECODE_STALL: Duration = Duration::from_secs(30);
/// Output decoded past the nearest checkpoint to reach a read, at most: zlib
/// and Go end a deflate block within a few MiB, and checkpoints sit between
/// blocks.
pub const MAX_DECODE_SKIP: u64 = 64 * 1024 * 1024;

impl Registry {
    /// The listing, or 202 while the index job it enqueues runs; 304 when
    /// `If-None-Match` names its entity tag, 422 for a layer that job could not
    /// walk, and 404 for a layer the namespace does not own, like the blob
    /// itself, or one without a listing in a pull-through repository that has
    /// no index policy.
    #[instrument(skip(self))]
    pub async fn handle_list_layer_entries(
        &self,
        request: LayerEntriesRequest,
    ) -> Result<LayerEntries<LayerFileReader>, Error> {
        let LayerEntriesRequest {
            namespace,
            digest,
            gzip,
            if_none_match,
        } = request;
        let upstream = self
            .resolver
            .resolve(&namespace)
            .filter(|repository| repository.is_pull_through());
        // Any reader can name any layer the upstream has, so without an index
        // policy a request starts neither a fetch nor a job.
        let indexes = upstream.is_none_or(|repository| repository.index.is_some());
        let Some(hold) = self.local_hold(&namespace, &digest).await? else {
            // A pull-through namespace reads only what it fetched; the upstream
            // decides the rest, as it does for a blob GET.
            let upstream = upstream.filter(|_| indexes).ok_or(Error::BlobUnknown)?;
            upstream.head_blob(&[], &namespace, &digest).await?;
            self.dispatch_cache_fill(&namespace, &digest).await;
            return Ok(LayerEntries::Indexing);
        };
        let Some(listing) = self.metadata_store.read_listing(&digest).await? else {
            if !indexes {
                return Err(Error::BlobUnknown);
            }
            match self.blob_store.size_at(&digest, hold.placement()).await {
                Ok(_) => {}
                // Owned but the bytes are gone: fetch them again, and a later
                // poll indexes them.
                Err(Error::BlobUnknown) if upstream.is_some() => {
                    self.dispatch_cache_fill(&namespace, &digest).await;
                    return Ok(LayerEntries::Indexing);
                }
                // Gone bytes are a 404, not an index job that would find none.
                Err(error) => return Err(error),
            }
            let payload = IndexLayerPayload {
                namespace,
                digest,
                force: false,
            };
            self.config
                .job_queue
                .enqueue(layer::build_envelope(&payload)?)
                .await?;
            return Ok(LayerEntries::Indexing);
        };
        let listing = match listing {
            Indexed::Listing(listing) => listing,
            Indexed::Unindexable { reason, .. } => return Err(Error::Unindexable(reason)),
        };
        let known = |tag: &str| if_none_match.iter().any(|seen| seen == tag || seen == "*");
        // A digest's listing changes only with the version that indexed it.
        let mut tag = format!("\"{digest}-{}\"", listing.version);
        let mut stored = None;
        if !listing.is_outdated() {
            if known(&tag) {
                return Ok(LayerEntries::NotModified {
                    etag: format!("W/{tag}"),
                });
            }
            stored = self.metadata_store.read_listing_body(&digest).await?;
            if stored.is_none() {
                // The answer made from the chunks says that it is being refreshed,
                // so it must not share the tag of the body the job stores next.
                tag = format!("\"{digest}-chunks\"");
            }
        }
        let etag = format!("W/{tag}");
        // Megabytes to serialize, compress or inflate: off the async threads.
        let body = match stored {
            // An older version's listing serves as it is while a job walks the
            // layer again, unless another did first, and so does one whose body
            // is gone.
            None => {
                if indexes {
                    self.dispatch_index(&namespace, &digest).await;
                }
                if known(&tag) {
                    return Ok(LayerEntries::NotModified { etag });
                }
                let listing = self.merged_chunks(&digest, &listing, indexes).await?;
                spawn_blocking(move || encode(&listing, gzip))
                    .await
                    .map_err(|e| Error::Internal(e.to_string()))??
            }
            Some((reader, size)) if gzip => {
                return Ok(LayerEntries::Ready {
                    body: Box::pin(reader),
                    size,
                    gzip,
                    etag,
                });
            }
            // Inflates the JSON whole in memory, for a client refusing gzip,
            // which no browser is.
            Some((reader, _)) => spawn_blocking(move || {
                let mut json = Vec::new();
                GzDecoder::new(SyncIoBridge::new(reader))
                    .read_to_end(&mut json)
                    .map(|_| json)
            })
            .await
            .map_err(|e| Error::Internal(e.to_string()))??,
        };
        Ok(LayerEntries::Ready {
            size: body.len() as u64,
            body: Box::pin(Cursor::new(body)),
            gzip,
            etag,
        })
    }

    /// What to serve for want of a body. Every chunk: the web UI merges whole
    /// layers.
    async fn merged_chunks(
        &self,
        digest: &Digest,
        listing: &Listing,
        refreshing: bool,
    ) -> Result<LayerListing, Error> {
        let entries: Vec<LayerEntry> = stream::iter(0..listing.chunks.len())
            .map(|chunk| self.metadata_store.read_entries(digest, chunk))
            .buffered(self.config.listing_read_concurrency.get())
            .try_concat()
            .await?;
        Ok(LayerListing {
            refreshing,
            compressed: listing.compressed,
            uncompressed_size: listing.uncompressed_size,
            entries,
        })
    }

    /// One file's bytes out of the layer, decoded from the nearest checkpoint.
    #[instrument(skip(self))]
    pub async fn handle_get_layer_file(
        &self,
        request: LayerFileRequest,
    ) -> Result<LayerFile<LayerFileReader>, Error> {
        let LayerFileRequest {
            namespace,
            digest,
            path,
            download,
            range,
        } = request;
        let (hold, listing, entry) = self.file_entry(&namespace, &digest, &path).await?;
        let range = match range {
            Some(range) => range.resolve(entry.size)?,
            None => None,
        };
        // A range narrows the bytes read to its own, from the nearest checkpoint.
        let (offset, size) = match range {
            Some(range) => (entry.offset + range.start(), range.length()),
            None => (entry.offset, entry.size),
        };

        let content_type = entry.content.as_ref().map_or_else(
            || {
                mime_guess::from_path(&path)
                    .first_or_octet_stream()
                    .to_string()
            },
            |content| content.mime_type.clone(),
        );
        // The UI's `script-src 'self'` admits this origin, so no file may load as a script.
        let content_type =
            if content_type.ends_with("javascript") || content_type.ends_with("ecmascript") {
                "text/plain".to_string()
            } else {
                content_type
            };

        let reader = self
            .stream_reader(&digest, hold, &listing, offset, size)
            .await?;
        Ok(LayerFile {
            path,
            content_type,
            size,
            download,
            range,
            reader,
        })
    }

    /// What one file of the layer holds that its bytes spell only once
    /// decoded: an ELF binary's header and libraries, or a PEM file's
    /// certificates, reading of the file no more than that takes.
    #[instrument(skip(self))]
    pub async fn handle_get_layer_file_details(
        &self,
        request: LayerFileDetailsRequest,
    ) -> Result<LayerFileDetails, Error> {
        let LayerFileDetailsRequest {
            namespace,
            digest,
            path,
        } = request;
        let (hold, listing, entry) = self.file_entry(&namespace, &digest, &path).await?;
        let read = |offset: u64, length: u64| {
            // As many bytes as the file holds past `offset`, at most `length`.
            let size = length.min(entry.size.saturating_sub(offset));
            let (digest, listing) = (&digest, &listing);
            async move {
                let mut bytes = Vec::new();
                self.stream_reader(digest, hold, listing, entry.offset + offset, size)
                    .await?
                    .read_to_end(&mut bytes)
                    .await?;
                Ok::<_, Error>(bytes)
            }
        };
        let head = read(0, elf::HEAD_LEN).await?;
        if let Some(details) = elf::describe(&head, &read).await? {
            return Ok(LayerFileDetails {
                elf: Some(details),
                certificates: None,
            });
        }
        if pem::holds_certificates(&head) {
            let text = if entry.size > elf::HEAD_LEN {
                read(0, pem::PEM_LIMIT).await?
            } else {
                head
            };
            return Ok(LayerFileDetails {
                elf: None,
                certificates: Some(pem::blocks(&text)),
            });
        }
        Ok(LayerFileDetails::default())
    }

    /// How the namespace holds the layer, its listing, and the entry whose
    /// bytes `path` names: a file, or the file a hard link points at.
    async fn file_entry(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        path: &str,
    ) -> Result<(Hold, Listing, LayerEntry), Error> {
        let hold = self.local_hold(namespace, digest).await?;
        let hold = hold.ok_or(Error::BlobUnknown)?;
        let Some(Indexed::Listing(listing)) = self.metadata_store.read_listing(digest).await?
        else {
            return Err(Error::NotFound);
        };
        let entry = match self.layer_entry(digest, &listing, path, |_| true).await? {
            Some(entry) if entry.kind == EntryKind::File => Some(entry),
            Some(LayerEntry {
                kind: EntryKind::Hardlink,
                link: Some(target),
                ..
            }) => {
                let target = target.trim_start_matches("./").trim_matches('/');
                self.layer_entry(digest, &listing, target, |entry| {
                    entry.kind == EntryKind::File
                })
                .await?
            }
            _ => None,
        };
        Ok((hold, listing, entry.ok_or(Error::NotFound)?))
    }

    /// The last entry at `path` that `wanted` takes, read out of the one chunk
    /// of entries holding that path.
    async fn layer_entry(
        &self,
        digest: &Digest,
        listing: &Listing,
        path: &str,
        wanted: impl Fn(&LayerEntry) -> bool,
    ) -> Result<Option<LayerEntry>, Error> {
        let Some(chunk) = listing.entry_chunk(path) else {
            return Ok(None);
        };
        Ok(self
            .metadata_store
            .read_entries(digest, chunk)
            .await?
            .into_iter()
            .rev()
            .find(|entry| entry.path == path && wanted(entry)))
    }

    /// `size` bytes of the layer's uncompressed stream from `offset`, decoded
    /// from the nearest checkpoint when the layer is gzipped.
    async fn stream_reader(
        &self,
        digest: &Digest,
        hold: Hold,
        listing: &Listing,
        offset: u64,
        size: u64,
    ) -> Result<LayerFileReader, Error> {
        if size == 0 {
            return Ok(Box::pin(empty()));
        }
        let read = |start| {
            self.blob_store
                .reader_at(digest, hold.placement(), hold.size(), Some(start))
        };
        if !listing.compressed {
            let (reader, _) = read(offset).await?;
            return Ok(Box::pin(reader.take(size)));
        }
        // Only the chunk of checkpoints holding the one nearest `offset` is read.
        let checkpoint = match listing.checkpoint_chunk(offset) {
            Some(chunk) => self
                .metadata_store
                .read_checkpoints(digest, chunk)
                .await?
                .before(offset),
            None => None,
        };
        let (start, skip) = checkpoint.as_ref().map_or((0, offset), |checkpoint| {
            (checkpoint.in_offset, offset - checkpoint.out_offset)
        });
        if skip > MAX_DECODE_SKIP {
            return Err(Error::Unindexable(format!(
                "{skip} bytes to decode past the nearest checkpoint, more than {MAX_DECODE_SKIP}"
            )));
        }
        let permit = Arc::clone(&self.decodes)
            .acquire_owned()
            .await
            .map_err(|e| Error::Internal(e.to_string()))?;
        let (reader, _) = read(start).await?;
        // The inflater is blocking; its output crosses to the response
        // through a bounded channel, so a slow client holds the decode back
        // rather than filling memory, and a gone or stalled client ends it.
        let (tx, rx) = mpsc::channel::<Result<Bytes, IoError>>(4);
        let runtime = Handle::current();
        spawn_blocking(move || {
            // Held here so a dropped request keeps its permit until the decode ends.
            let _permit = permit;
            let send = |chunk| match runtime.block_on(timeout(DECODE_STALL, tx.send(chunk))) {
                Ok(sent) => sent.map_err(|_| IoError::other("the client went away")),
                Err(_) => Err(IoError::new(
                    ErrorKind::TimedOut,
                    "the client stopped reading",
                )),
            };
            let result = layer::extract_gzip(
                SyncIoBridge::new(reader),
                checkpoint.as_ref(),
                offset,
                size,
                |chunk| send(Ok(Bytes::copy_from_slice(chunk))),
            );
            if let Err(e) = result {
                let _ = send(Err(e));
            }
        });
        let chunks = stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|chunk| (chunk, rx))
        });
        Ok(Box::pin(StreamReader::new(chunks)))
    }

    /// Fire-and-forget enqueue of a layer's index job, after a push into an
    /// image an index policy applies to or to walk an outdated listing again;
    /// a failure is logged and counted, never the client's problem.
    pub async fn dispatch_index(&self, namespace: &Namespace, digest: &Digest) {
        let payload = IndexLayerPayload {
            namespace: namespace.clone(),
            digest: digest.clone(),
            force: false,
        };
        self.enqueue_best_effort(
            Queue::Index,
            layer::build_envelope(&payload),
            &format!("index job for {namespace}@{digest}"),
        )
        .await;
    }
}

/// The listing as the entries endpoint serves it: JSON, gzipped when `gzip`.
pub fn encode(listing: &LayerListing, gzip: bool) -> Result<Vec<u8>, Error> {
    let json = serde_json::to_vec(listing)?;
    if !gzip {
        return Ok(json);
    }
    // Megabytes of mostly digests: the fastest level saves nearly all a
    // slower one would, at a third of its cost.
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(&json)?;
    Ok(encoder.finish()?)
}
