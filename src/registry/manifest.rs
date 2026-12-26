use std::iter::once;
use std::pin::pin;
use std::slice;
use std::sync::{Arc, Weak};
use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::future::join_all;
use futures_util::stream::{self, StreamExt, TryStreamExt};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::timeout;
use tracing::{debug, error, instrument, warn};

use angos_oci::request::{
    DeleteManifestRequest, GetManifestRequest, HeadManifestRequest, PutManifestRequest,
};
use angos_oci::{Content, Descriptor, Digest, Manifest, MediaType, Namespace, Reference, Tag};
use angos_oci_service::{Accepted, ManifestDescriptor, ManifestGet, ManifestWritten};

use crate::cache_fill::CACHE_ACTOR;
use crate::event_webhook::event::{Event, EventActor, EventSubject};
use crate::jobs::Queue;
use crate::layer;
use crate::policy::ImagePolicy;
use crate::registry::blob_store::BlobStore;
use crate::registry::metadata_store::record::RevisionRecord;
use crate::registry::metadata_store::{LinkKind, MetadataStore};
use crate::registry::{Error, Registry, Repository, record_pull_through, repository_name};
use crate::replication::{
    ReplicationDownstream, ReplicationJob, ReplicationTarget, build_envelope,
};
use crate::scan::{self, SCAN_ACTOR, SCAN_ANNOTATION_PREFIX, ScanImagePayload};

pub const DEFAULT_MAX_MANIFEST_SIZE_BYTES: usize = 5 * 1024 * 1024;

/// Referenced digests a push checks at once, for ownership and for bytes.
const REFERENCE_CHECK_CONCURRENCY: usize = 16;

/// How long a pull of a cached mutable tag waits for the upstream to say
/// whether the tag moved, before serving the copy unchecked.
const UPSTREAM_CHECK_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a pull waits for another pull's fetch of the same manifest before
/// fetching it too, so a hung upstream delays the pulls behind it only once.
const SHARED_FETCH_WAIT: Duration = Duration::from_secs(10);

/// How a manifest push treats newly-referenced digests the target namespace
/// does not already own, enforced by
/// [`Registry::enforce_reference_policy`] before the write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReferencePolicy {
    /// Reject the push with `MANIFEST_BLOB_UNKNOWN`.
    Strict,
    /// Store the manifest but skip the ownership-granting links for unowned
    /// references, so they stay dangling rather than handing the namespace
    /// read access to content it never pushed.
    Permissive,
    /// Permissive, except that references with no stored bytes are linked too;
    /// only pull-through cache-fill, which fetches that content from the
    /// upstream the namespace mirrors, may use it.
    Trusted,
}

/// What one push writes besides its reference keys: the manifest's bytes, the
/// revision record's media type, the subject it back-links to carrying that
/// manifest's descriptor, the tags to point at it, and the referenced digests
/// whose bytes must still exist once pinned.
struct PushedKeys<'a> {
    body: &'a [u8],
    stored: &'a [Digest],
    subject: Option<&'a Digest>,
    descriptor: Option<&'a Descriptor>,
    tags: &'a [Tag],
    /// The immutable ones among `tags`, claimed before their entry is written.
    claimed: &'a [Tag],
    media_type: Option<MediaType>,
    authored_at: Option<DateTime<Utc>>,
}

/// The validated inputs to [`Registry::store_manifest`]; the manifest bytes are
/// passed separately.
pub struct StoreManifest<'a> {
    pub namespace: &'a Namespace,
    pub reference: &'a Reference,
    pub content_type: Option<&'a MediaType>,
    pub created_tags: &'a [Tag],
    pub reference_policy: ReferencePolicy,
    pub created_at: Option<DateTime<Utc>>,
    pub repository: Option<&'a Repository>,
    pub actor: Option<&'a EventActor>,
}

/// What a replication job addresses, each variant carrying only the
/// coordinates its job kind uses.
pub enum DispatchTarget<'a> {
    /// The digest is authoritative; the tag is the push's path tag, absent for
    /// a by-digest push.
    Push {
        tag: Option<&'a Tag>,
        digest: &'a Digest,
    },
    /// The receiver keys off the tag, and the manifest itself stays.
    TagDelete { tag: &'a Tag },
    /// Carries the referrer's subject so a retry can still prune the
    /// downstream fallback index.
    DigestDelete {
        digest: &'a Digest,
        subject: Option<&'a Digest>,
    },
}

/// Buffers the manifest body, rejecting a stream longer than `limit` bytes.
/// Reads one byte past the limit so an at-limit body is kept and an over-limit
/// one refused.
async fn read_limited_manifest_body<S>(body_stream: S, limit: usize) -> Result<Vec<u8>, Error>
where
    S: AsyncRead + Unpin + Send,
{
    let mut request_body = Vec::new();
    let mut limited_body = body_stream.take(limit as u64 + 1);
    limited_body
        .read_to_end(&mut request_body)
        .await
        .map_err(|_| {
            Error::ManifestInvalid("Unable to retrieve manifest from client query".to_string())
        })?;

    if request_body.len() > limit {
        return Err(Error::ManifestBodyTooLarge { limit });
    }
    Ok(request_body)
}

/// The bytes of `namespace`'s manifest `digest`: those in its record, or at the
/// digest path for a manifest that 1.14 stored.
pub async fn read_manifest_body(
    metadata_store: &MetadataStore,
    blob_store: &BlobStore,
    namespace: &Namespace,
    digest: &Digest,
) -> Result<Vec<u8>, Error> {
    let record = metadata_store.revision_record(namespace, digest).await?;
    let inline = record.and_then(|record| record.body);
    blob_store.manifest_body(digest, inline).await
}

/// `namespace`'s manifest `digest`, parsed. `Ok(None)` in the cases that
/// [`parse_stored`] names.
pub async fn read_manifest(
    metadata_store: &MetadataStore,
    blob_store: &BlobStore,
    namespace: &Namespace,
    digest: &Digest,
) -> Result<Option<Manifest>, Error> {
    parse_stored(read_manifest_body(metadata_store, blob_store, namespace, digest).await)
}

/// The manifest that reading a stored body gave. `Ok(None)` when the body is
/// absent, too large to be a manifest, or does not parse; a backend fault
/// propagates instead, so a caller cascading a delete cannot mistake an outage
/// for a manifest with no children.
pub fn parse_stored(body: Result<Vec<u8>, Error>) -> Result<Option<Manifest>, Error> {
    match body {
        Ok(body) => Ok(Manifest::from_slice(&body).ok()),
        Err(Error::BlobUnknown | Error::ManifestBodyTooLarge { .. }) => Ok(None),
        Err(e) => Err(e),
    }
}

/// The refusal of a push that would move immutable `tag`.
fn immutable_overwrite(tag: &Tag) -> Error {
    Error::Conflict(format!(
        "Tag '{tag}' is immutable and cannot be overwritten"
    ))
}

/// The digest a pushed manifest lands under. A digest reference fixes the
/// algorithm to verify against, and is refused when the bytes hash elsewhere;
/// a tag push has no client-chosen algorithm, so the manifest lands under its
/// canonical sha256.
fn pushed_digest(reference: &Reference, body: &[u8]) -> Result<Digest, Error> {
    let Reference::Digest(provided) = reference else {
        return Ok(Digest::sha256_of_bytes(body));
    };
    let computed = Digest::from_bytes(provided.algorithm(), body);
    if provided != &computed {
        warn!("Provided digest does not match computed digest: {provided} != {computed}");
        return Err(Error::ManifestInvalid(
            "Provided digest does not match computed digest".to_string(),
        ));
    }
    Ok(computed)
}

/// Every reference key a push writes: each record's own key on the manifest's
/// digest, and one per-referrer key per digest it references. Each is written
/// and never merged, so concurrent pushes sharing a blob cannot clobber each
/// other's references.
fn push_pins(
    digest: &Digest,
    tags: &[Tag],
    subject: Option<&Digest>,
    referenced: &[Digest],
) -> Vec<(Digest, LinkKind)> {
    let mut pins = vec![(digest.clone(), LinkKind::Digest(digest.clone()))];
    for tag in tags {
        pins.push((digest.clone(), LinkKind::Tag(tag.clone())));
    }
    if let Some(subject) = subject {
        let link = LinkKind::Referrer {
            subject: subject.clone(),
            referrer: digest.clone(),
        };
        pins.push((digest.clone(), link));
    }
    for target in referenced {
        pins.push((target.clone(), LinkKind::ReferencedBy(digest.clone())));
    }
    pins
}

/// The digests `manifest` references, in manifest order: an image's config
/// and layers, or an index's child manifests. A subject is not referenced;
/// it is named by a referrer record of its own.
pub fn referenced_digests(manifest: &Manifest) -> Vec<Digest> {
    match &manifest.content {
        Content::Image { config, layers } => config
            .iter()
            .map(|config| config.digest.clone())
            .chain(layers.iter().map(|layer| layer.digest.clone()))
            .collect(),
        Content::Index { manifests } => {
            manifests.iter().map(|child| child.digest.clone()).collect()
        }
    }
}

/// Whether a pull-through repository serves its local copy of a manifest, and
/// why not when it does not. Both misses cost an upstream fetch, so
/// `angos_pull_through_total` counts them apart.
enum ServeLocal<T> {
    Hit(T),
    /// Nothing local to serve.
    Miss,
    /// A mutable tag the upstream has since re-pointed. The copy is kept for
    /// a refetch that finds the upstream unavailable.
    Refresh(T),
    /// A mutable tag no upstream could be asked about, served as stored.
    Stale(T),
}

/// Only a genuine miss is a 404; collapsing a backend fault into one makes a
/// storage outage look like deleted images.
pub fn hosted_manifest_error(namespace: &Namespace, reference: &Reference, error: Error) -> Error {
    match error {
        Error::NotFound | Error::ManifestUnknown => {
            debug!("No local manifest for {namespace}:{reference}");
            Error::ManifestUnknown
        }
        other => {
            error!("Failed to read local manifest {namespace}:{reference}: {other}");
            other
        }
    }
}

/// The serve-local gate shared by the cached manifest HEAD and GET: `local`
/// is served unless it is absent or `needs_upstream` finds it stale. An
/// upstream too unavailable to say serves it as it stands.
async fn serveable_cached<T>(
    local: Result<T, Error>,
    needs_upstream: impl AsyncFnOnce(&T) -> Result<bool, Error>,
) -> Result<ServeLocal<T>, Error> {
    let Ok(value) = local else {
        return Ok(ServeLocal::Miss);
    };
    match needs_upstream(&value).await {
        Ok(false) => Ok(ServeLocal::Hit(value)),
        Ok(true) => Ok(ServeLocal::Refresh(value)),
        Err(error @ Error::UpstreamUnavailable(_)) => {
            warn!("Serving the cached manifest unchecked: {error}");
            Ok(ServeLocal::Stale(value))
        }
        Err(error) => Err(error),
    }
}

/// Answers a cached pull from `serveable`, calling `fetch` with the copy it
/// replaces, if any, when the copy is missing or re-pointed, and records the
/// one outcome the pull ends on. A refetch the upstream is unavailable for
/// serves the copy it would have replaced: an outdated image beats none.
async fn serve_cached<T>(
    upstream: &Repository,
    serveable: ServeLocal<T>,
    fetch: impl AsyncFnOnce(Option<&T>) -> Result<T, Error>,
) -> Result<T, Error> {
    let (outcome, served) = match serveable {
        ServeLocal::Hit(value) => ("hit", Ok(value)),
        ServeLocal::Stale(value) => ("stale", Ok(value)),
        ServeLocal::Miss => ("miss", fetch(None).await),
        ServeLocal::Refresh(value) => match fetch(Some(&value)).await {
            Err(error @ Error::UpstreamUnavailable(_)) => {
                warn!("Serving the cached manifest the upstream re-pointed: {error}");
                ("stale", Ok(value))
            }
            fetched => ("refresh", fetched),
        },
    };
    record_pull_through(&upstream.name, "manifest", outcome);
    served
}

/// Whether a cached mutable tag must be refetched because the upstream has
/// re-pointed it; a digest or an immutable tag never moves.
async fn needs_upstream_pull(
    upstream: &Repository,
    namespace: &Namespace,
    reference: &Reference,
    is_tag_immutable: bool,
    local_digest: &Digest,
) -> Result<bool, Error> {
    if !matches!(reference, Reference::Tag(_)) || is_tag_immutable {
        return Ok(false);
    }

    // An upstream that omits `Docker-Content-Digest` reads as re-pointed, so
    // the body is refetched rather than served unverified.
    let head = timeout(
        UPSTREAM_CHECK_TIMEOUT,
        upstream.head_manifest(namespace, reference),
    )
    .await
    .map_err(|_| {
        Error::UpstreamUnavailable(format!(
            "no upstream answered within {UPSTREAM_CHECK_TIMEOUT:?}"
        ))
    })??;
    Ok(head.digest.as_ref() != Some(local_digest))
}

impl Registry {
    /// `HEAD /v2/<name>/manifests/<reference>`: the manifest's descriptor.
    #[instrument(skip(actor))]
    pub async fn handle_head_manifest(
        &self,
        actor: Option<EventActor>,
        request: HeadManifestRequest,
    ) -> Result<ManifestDescriptor, Error> {
        let anonymous = EventActor::default();
        let client = actor.as_ref().unwrap_or(&anonymous);
        let repository = self.resolver.resolve(&request.namespace);
        if let Some(upstream) = repository.filter(|repository| repository.is_pull_through()) {
            let is_tag_immutable = self.is_reference_immutable(repository, &request.reference);
            return self
                .head_cached_manifest(upstream, &request, is_tag_immutable, client)
                .await;
        }
        let HeadManifestRequest {
            namespace,
            reference,
            ..
        } = &request;
        let meta = self
            .head_local_manifest(namespace, reference)
            .await
            .map_err(|error| hosted_manifest_error(namespace, reference, error))?;
        self.record_manifest_pull(namespace, &LinkKind::from(reference), client)
            .await?;
        Ok(meta)
    }

    /// HEAD on a pull-through namespace: the cached manifest while it is
    /// current or no upstream is available, else the upstream's, fetched and
    /// stored.
    async fn head_cached_manifest(
        &self,
        upstream: &Repository,
        request: &HeadManifestRequest,
        is_tag_immutable: bool,
        client: &EventActor,
    ) -> Result<ManifestDescriptor, Error> {
        let local = self
            .head_local_manifest(&request.namespace, &request.reference)
            .await;
        let serveable = serveable_cached(local, async |meta| {
            needs_upstream_pull(
                upstream,
                &request.namespace,
                &request.reference,
                is_tag_immutable,
                &meta.digest,
            )
            .await
        })
        .await?;

        // The freshness check above decided: fetch, with no second upstream
        // check.
        let served = serve_cached(upstream, serveable, async |replaced| {
            let body = self
                .fetch_upstream_manifest(
                    upstream,
                    &request.namespace,
                    &request.reference,
                    replaced.map(|meta| &meta.digest),
                )
                .await?;

            let ManifestGet::Content {
                digest,
                media_type,
                bytes,
            } = body
            else {
                // A fetch from the upstream is always content.
                return Err(Error::ManifestUnknown);
            };

            Ok(ManifestDescriptor {
                digest,
                media_type,
                length: bytes.len() as u64,
            })
        })
        .await?;
        self.record_manifest_pull(
            &request.namespace,
            &LinkKind::from(&request.reference),
            client,
        )
        .await?;
        Ok(served)
    }

    /// Record one pull of `link` once the request has committed to serving it,
    /// so a probe that ends up not serving does not count as a pull. A pull
    /// that cannot be recorded fails: the pull history gates retention, so
    /// serving what angos then treats as never pulled would reclaim live
    /// content.
    async fn record_manifest_pull(
        &self,
        namespace: &Namespace,
        link: &LinkKind,
        client: &EventActor,
    ) -> Result<(), Error> {
        if !self.config.update_pull_time {
            return Ok(());
        }
        self.metadata_store
            .put_access_entry(
                namespace,
                link,
                client.audit_name(),
                client.client_ip.as_deref(),
                Some(client.audit_method()),
            )
            .await
    }

    /// The digest `reference` stands for in `namespace`, whose manifest may be
    /// gone.
    async fn resolve_reference(
        &self,
        namespace: &Namespace,
        reference: &Reference,
    ) -> Result<Digest, Error> {
        match reference {
            Reference::Digest(digest) => Ok(digest.clone()),
            Reference::Tag(tag) => Ok(self
                .metadata_store
                .resolve_tag(namespace, tag)
                .await?
                .target),
        }
    }

    /// The record of a manifest `namespace` stores. Without one the manifest is
    /// gone, even if a tag still points at it or its bytes wait for the
    /// collector.
    async fn stored_manifest(
        &self,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Result<RevisionRecord, Error> {
        self.metadata_store
            .revision_record(namespace, digest)
            .await?
            .ok_or(Error::ManifestUnknown)
    }

    async fn head_local_manifest(
        &self,
        namespace: &Namespace,
        reference: &Reference,
    ) -> Result<ManifestDescriptor, Error> {
        let digest = self.resolve_reference(namespace, reference).await?;
        let record = self.stored_manifest(namespace, &digest).await?;
        let length = match &record.body {
            Some(body) => body.len() as u64,
            // A missing body is a genuine 404; a backend fault is not, and must
            // not reach the client as a deleted manifest.
            None => self
                .blob_store
                .size(&digest)
                .await
                .map_err(|error| match error {
                    Error::NotFound | Error::BlobUnknown => Error::ManifestUnknown,
                    other => other,
                })?,
        };
        Ok(ManifestDescriptor {
            digest,
            media_type: record.media_type,
            length,
        })
    }

    /// GET on a pull-through namespace: the cached manifest while it is
    /// current, else the upstream's, stored on the way out. A mutable tag is
    /// checked against the upstream first, and served as cached when no
    /// upstream is available to check or refetch it. `may_redirect` is
    /// [`Self::read_local_manifest`]'s.
    #[instrument(skip(upstream))]
    pub async fn get_cached_manifest(
        &self,
        upstream: &Repository,
        request: &GetManifestRequest,
        is_tag_immutable: bool,
        may_redirect: bool,
        client: &EventActor,
    ) -> Result<ManifestGet, Error> {
        let GetManifestRequest {
            namespace,
            reference,
            ..
        } = request;
        let local = self
            .read_local_manifest(namespace, reference, may_redirect)
            .await;
        let serveable = serveable_cached(local, async |body| {
            needs_upstream_pull(
                upstream,
                namespace,
                reference,
                is_tag_immutable,
                body.digest(),
            )
            .await
        })
        .await?;
        let served = serve_cached(upstream, serveable, async |replaced| {
            self.fetch_upstream_manifest(
                upstream,
                namespace,
                reference,
                replaced.map(ManifestGet::digest),
            )
            .await
        })
        .await?;
        self.record_manifest_pull(namespace, &LinkKind::from(reference), client)
            .await?;
        Ok(served)
    }

    /// The upstream's manifest for `reference`, stored in the cache on the way
    /// out. Pulls of one manifest fetch it in turn, each reading the local copy
    /// again first, so they share one upstream GET; a copy whose digest is
    /// `replaced` is the one a refresh supersedes, and is not served.
    async fn fetch_upstream_manifest(
        &self,
        upstream: &Repository,
        namespace: &Namespace,
        reference: &Reference,
        replaced: Option<&Digest>,
    ) -> Result<ManifestGet, Error> {
        let fetch_lock = {
            let mut fetches = self.manifest_fetches.lock().await;
            let key = (namespace.clone(), reference.clone());
            if let Some(lock) = fetches.get(&key).and_then(Weak::upgrade) {
                lock
            } else {
                fetches.retain(|_, lock| lock.strong_count() > 0);
                let lock = Arc::new(AsyncMutex::new(()));
                fetches.insert(key, Arc::downgrade(&lock));
                lock
            }
        };
        let _turn = timeout(SHARED_FETCH_WAIT, fetch_lock.lock()).await;
        let local = self
            .read_local_manifest(namespace, reference, /* may_redirect= */ false)
            .await;
        if let Ok(local) = local
            && Some(local.digest()) != replaced
        {
            return Ok(local);
        }

        let fetched = upstream.get_manifest(namespace, reference).await?;

        // `Docker-Content-Digest` may be omitted, so hash the body under the
        // algorithm the reference asked for; a tag names none and takes sha256.
        let content = fetched.body;
        let media_type = fetched.media_type;
        let digest = match fetched.digest {
            Some(digest) => digest,
            None => match reference {
                Reference::Digest(requested) => Digest::from_bytes(requested.algorithm(), &content),
                Reference::Tag(_) => Digest::sha256_of_bytes(&content),
            },
        };

        // Best effort: the client operation is the pull, so a delivery failure
        // must not fail it.
        let actor = EventActor::internal(CACHE_ACTOR);
        let event = Event::new(
            EventSubject::ManifestPush {
                digest: digest.clone(),
                reference: reference.clone(),
            },
            namespace,
            &upstream.name,
            Some(&actor),
        );
        if let Err(error) = self.dispatch_events(&[event]).await {
            warn!("Cache-fill event delivery failed: {error}");
        }

        self.store_manifest(
            StoreManifest {
                namespace,
                reference,
                content_type: media_type.as_ref(),
                created_tags: &[],
                reference_policy: ReferencePolicy::Trusted,
                created_at: None,
                repository: Some(upstream),
                actor: Some(&actor),
            },
            &content,
        )
        .await?;

        Ok(ManifestGet::Content {
            digest,
            media_type,
            bytes: content,
        })
    }

    /// GET on a hosted namespace.
    pub async fn get_local_manifest(
        &self,
        namespace: &Namespace,
        reference: &Reference,
        may_redirect: bool,
        client: &EventActor,
    ) -> Result<ManifestGet, Error> {
        let manifest = self
            .read_local_manifest(namespace, reference, may_redirect)
            .await?;
        self.record_manifest_pull(namespace, &LinkKind::from(reference), client)
            .await?;
        Ok(manifest)
    }

    /// The stored manifest `reference` names, read from its record without
    /// recording a pull. Only the body of one that 1.14 stored is read from the
    /// blob store, or by the client itself where `may_redirect` lets it and the
    /// record has the media type to serve it by: sending it there for a body
    /// already read would cost it a round trip.
    async fn read_local_manifest(
        &self,
        namespace: &Namespace,
        reference: &Reference,
        may_redirect: bool,
    ) -> Result<ManifestGet, Error> {
        let digest = self.resolve_reference(namespace, reference).await?;
        let RevisionRecord {
            media_type, body, ..
        } = self.stored_manifest(namespace, &digest).await?;
        if body.is_none()
            && may_redirect
            && let Some(media_type) = &media_type
            && let Ok(Some(location)) = self
                .blob_store
                .presigned_url(&digest, Some(media_type.as_ref()))
                .await
        {
            return Ok(ManifestGet::Redirect {
                digest,
                media_type: Some(media_type.clone()),
                location,
            });
        }
        let bytes = self.blob_store.manifest_body(&digest, body).await?;
        Ok(ManifestGet::Content {
            digest,
            media_type,
            bytes,
        })
    }

    pub async fn store_manifest(
        &self,
        write: StoreManifest<'_>,
        body: &[u8],
    ) -> Result<ManifestWritten, Error> {
        let StoreManifest {
            namespace,
            reference,
            content_type,
            created_tags,
            reference_policy,
            created_at,
            repository,
            actor,
        } = write;
        let mut manifest =
            Manifest::from_pushed(body, content_type).map_err(|e| Error::manifest_invalid(&e))?;
        let computed_digest = pushed_digest(reference, body)?;

        let effective_media_type = content_type
            .cloned()
            .or_else(|| manifest.media_type.clone());

        let body_len = body.len() as u64;
        let subject = manifest.subject.as_ref().map(|s| s.digest.clone());

        // A by-tag push writes the path tag, a by-digest push its `?tag=`
        // entries.
        let written_tags: Vec<Tag> = reference
            .as_tag()
            .into_iter()
            .chain(created_tags)
            .cloned()
            .collect();
        // A pull-through fill caches what the upstream says, which no claim
        // may refuse.
        let claimed_tags: Vec<Tag> = written_tags
            .iter()
            .filter(|tag| {
                reference_policy != ReferencePolicy::Trusted
                    && self.is_tag_immutable(repository, tag)
            })
            .cloned()
            .collect();

        // The digests this manifest references, deduped because a manifest may
        // name one digest as both its config and a layer, and filtered by the
        // policy: a permissive push keeps the manifest but withholds the pin.
        let mut referenced: Vec<Digest> = referenced_digests(&manifest);
        referenced.sort_unstable();
        referenced.dedup();
        let referenced = self
            .enforce_reference_policy(namespace, referenced, reference_policy)
            .await?;

        // Anyone may push a manifest carrying the report annotations, so only
        // the scan job's own push records them where reports are looked up.
        let descriptor = subject.as_ref().map(|_| {
            let mut descriptor = manifest.take_descriptor(computed_digest.clone(), body_len);
            if actor.and_then(|actor| actor.internal.as_deref()) != Some(SCAN_ACTOR) {
                descriptor
                    .annotations
                    .retain(|key, _| !key.starts_with(SCAN_ANNOTATION_PREFIX));
            }
            descriptor
        });
        let pins = push_pins(
            &computed_digest,
            &written_tags,
            subject.as_ref(),
            &referenced,
        );
        let (digest_moved, tag_moved) = self
            .write_pushed_keys(
                namespace,
                &computed_digest,
                &pins,
                PushedKeys {
                    body,
                    // A pull-through fill refetches whatever bytes go missing.
                    stored: if reference_policy == ReferencePolicy::Trusted {
                        &[]
                    } else {
                        &referenced
                    },
                    subject: subject.as_ref(),
                    descriptor: descriptor.as_ref(),
                    tags: &written_tags,
                    claimed: &claimed_tags,
                    media_type: effective_media_type,
                    authored_at: created_at,
                },
            )
            .await?;

        // Only a write that moved what the client named replicates, so a
        // converged replay dispatches nothing. A by-digest push with `?tag=`
        // also counts its created tag links, so newly added tags replicate
        // even when the digest is already present.
        let changed = tag_moved || (matches!(reference, Reference::Digest(_)) && digest_moved);

        // A write dispatches its own follow-up work, so a cache fill and a
        // client push behave alike; a replay changes nothing and so
        // dispatches nothing.
        if changed {
            let applies = |policy: Option<&ImagePolicy>| {
                policy.is_some_and(|policy| policy.applies_at_push(namespace, &written_tags))
            };
            if manifest.is_plain_image() && applies(repository.and_then(|r| r.scan.as_ref())) {
                self.dispatch_scan(namespace, &computed_digest).await;
            }
            if applies(repository.and_then(|r| r.index.as_ref())) {
                for layer in layer::filesystem_layers(&manifest) {
                    self.dispatch_index(namespace, &layer).await;
                }
            }
        }

        Ok(ManifestWritten {
            namespace: namespace.clone(),
            reference: reference.clone(),
            digest: computed_digest,
            subject,
            created_tags: created_tags.to_vec(),
            changed,
        })
    }

    /// Writes every key a manifest push holds, in the order that makes each
    /// intermediate state a legal one, and reports whether the revision record
    /// and any tag actually moved.
    ///
    /// Reference keys land first and are cleared against collector runs. The
    /// manifest's bytes land next, since a run that the push waited out deletes
    /// those written before it; the bytes it refers to are re-checked, since a
    /// reclaim that missed their keys deleted them before the clearance passed;
    /// so no record ever points at reclaimed bytes. The revision record is what
    /// makes the digest resolvable; the referrer back-link and the tag entries
    /// land last, so a resolvable tag always implies a complete manifest. A
    /// crash between any two leaves an over-approximated reference or a tagless
    /// revision, both legal.
    async fn write_pushed_keys(
        &self,
        namespace: &Namespace,
        digest: &Digest,
        pins: &[(Digest, LinkKind)],
        keys: PushedKeys<'_>,
    ) -> Result<(bool, bool), Error> {
        let store = &self.metadata_store;
        store.pin_references(namespace, pins).await?;
        self.blob_store
            .put_blob(digest, Bytes::copy_from_slice(keys.body))
            .await?;
        stream::iter(keys.stored.iter().map(Ok))
            .try_for_each_concurrent(REFERENCE_CHECK_CONCURRENCY, async |digest| {
                match self.blob_store.size(digest).await {
                    Ok(_) => Ok(()),
                    Err(Error::BlobUnknown | Error::NotFound) => Err(Error::ManifestBlobUnknown),
                    Err(error) => Err(error),
                }
            })
            .await?;

        // JSON has to be UTF-8, but no parser insists on it: a manifest that is
        // not stays in the blob store alone.
        let inline = str::from_utf8(keys.body).ok().map(str::to_owned);
        let digest_moved = store
            .put_revision(namespace, digest, keys.media_type, keys.authored_at, inline)
            .await?;

        if let Some(subject) = keys.subject {
            store
                .put_referrer(namespace, subject, digest, keys.descriptor)
                .await?;
        }

        let mut tag_moved = false;
        for tag in keys.tags {
            // The early check reads; this claim decides between first pushes
            // racing on any replica.
            if keys.claimed.contains(tag) && !store.claim_tag(namespace, tag, digest).await? {
                return Err(immutable_overwrite(tag));
            }
            tag_moved |= store
                .put_tag_entry(namespace, tag, digest, keys.authored_at)
                .await?;
        }
        Ok((digest_moved, tag_moved))
    }

    /// Serves a client's manifest delete; only this entry point answers `202`,
    /// since the retention sweeper also calls [`Registry::remove_manifest`].
    pub async fn handle_delete_manifest(
        &self,
        actor: Option<EventActor>,
        request: DeleteManifestRequest,
    ) -> Result<Accepted, Error> {
        self.remove_manifest(
            actor,
            request.source_ts,
            &request.namespace,
            &request.reference,
        )
        .await?;

        Ok(Accepted)
    }

    /// Deletes a manifest or tag. The delete's initiator is read off the
    /// `actor`: an internal actor (retention enforcement) mirrors the delete
    /// only to downstreams marked `prune = true`, a client delete to every
    /// matching downstream.
    #[instrument(skip(actor))]
    pub async fn remove_manifest(
        &self,
        actor: Option<EventActor>,
        source_ts: Option<DateTime<Utc>>,
        namespace: &Namespace,
        reference: &Reference,
    ) -> Result<(), Error> {
        let client_initiated = actor.as_ref().is_none_or(|actor| actor.internal.is_none());
        let resolved_repository = self.resolver.resolve(namespace);
        let repository = repository_name(resolved_repository);
        // Intent-first emission: the events fire before the delete, so a
        // performed delete can never go unnotified; a delete that fails past
        // this point leaves a false-positive notification instead.
        let events = Event::delete_manifest(namespace, &repository, reference, actor.as_ref());
        self.dispatch_events(&events).await?;

        // Read while the manifest is still here: once gone, neither the
        // referrer record nor the delete job can name its subject. A faulted
        // read aborts the delete before anything is written.
        let subject = match reference {
            Reference::Digest(digest) => {
                let inline = match self.metadata_store.revision_record(namespace, digest).await {
                    Ok(record) => record.and_then(|record| record.body),
                    // It goes all the same, and what the digest path has of it
                    // may still tell what it named.
                    Err(Error::Corrupt(e)) => {
                        warn!("Deleting the manifest {digest} of '{namespace}' unread: {e}");
                        None
                    }
                    Err(e) => return Err(e),
                };
                parse_stored(self.blob_store.manifest_body(digest, inline).await)?
                    .and_then(|manifest| manifest.subject)
                    .map(|subject| subject.digest)
            }
            Reference::Tag(_) => None,
        };

        // A digest delete cascades to the pointing tags, and a replicated
        // delete is gated on last-writer-wins before anything is written.
        let existed_before = self
            .delete_manifest_links(
                resolved_repository,
                namespace,
                reference,
                subject.as_ref(),
                source_ts,
                client_initiated,
            )
            .await?;

        let target = match reference {
            Reference::Tag(tag) => DispatchTarget::TagDelete { tag },
            Reference::Digest(digest) => DispatchTarget::DigestDelete {
                digest,
                subject: subject.as_ref(),
            },
        };
        // Webhook events fire unconditionally; only the replication
        // dispatch is gated on a real removal. A replicated delete forwards
        // its author timestamp verbatim so the bounce can never outrank a
        // recreate authored after the original delete.
        if existed_before && let Some(repository) = resolved_repository {
            let downstreams = repository
                .replication
                .iter()
                .filter(|downstream| client_initiated || downstream.prune);
            self.dispatch_replication_to(downstreams, namespace, target, source_ts)
                .await;
        }

        Ok(())
    }

    /// Deletes the reference's links, reporting whether it counted as present
    /// beforehand (the replication-dispatch gate). A concurrently pushed tag
    /// appends its own newer entry and wins resolution by timestamp regardless
    /// of interleaving; `source_ts` stamps a replicated delete with the
    /// author's clock so the LWW gate resolves it like any entry.
    async fn delete_manifest_links(
        &self,
        resolved_repository: Option<&Repository>,
        namespace: &Namespace,
        reference: &Reference,
        subject: Option<&Digest>,
        source_ts: Option<DateTime<Utc>>,
        client_initiated: bool,
    ) -> Result<bool, Error> {
        // Every tag the delete drops: the reference itself, or the tags a
        // digest delete cascades to. Maintenance drops only a tag it could
        // have judged: one younger than the grace was pushed after it.
        let grace = i64::try_from(self.metadata_store.settings.gc_grace_secs).unwrap_or(i64::MAX);
        let dropped_tags: Vec<Tag> = match reference {
            Reference::Tag(tag) => vec![tag.clone()],
            Reference::Digest(digest) => self
                .metadata_store
                .find_tags_pointing_at(namespace, digest)
                .await?
                .into_iter()
                .filter(|(_, metadata)| {
                    client_initiated
                        || metadata.created_at.is_none_or(|at| {
                            Utc::now().signed_duration_since(at).num_seconds() >= grace
                        })
                })
                .map(|(tag, _)| tag)
                .collect(),
        };
        // The replication-dispatch gate, read only when a downstream would
        // enqueue so the replication-off path pays no extra read. A missing link
        // still counts as present while a cascaded tag points at it, and a
        // transient read error counts as present so a real delete is never
        // suppressed; a racing write flipping this pre-read is safe because
        // over-dispatch is idempotent.
        let replicated = resolved_repository.is_some_and(|repository| {
            repository
                .replication
                .iter()
                .any(|downstream| downstream.enqueues_for(namespace.as_ref()))
        });
        let existed_before = replicated
            && match self
                .metadata_store
                .read_link(namespace, &LinkKind::from(reference))
                .await
            {
                Err(Error::NotFound) => {
                    matches!(reference, Reference::Digest(_)) && !dropped_tags.is_empty()
                }
                _ => true,
            };
        self.check_lww_not_superseded(namespace, &dropped_tags, source_ts, None)
            .await?;

        // The bytes are the collector's to reclaim once every reference is
        // stale; both delete endpoints answer `202 Accepted` regardless.
        match reference {
            Reference::Tag(tag) => {
                self.metadata_store
                    .put_tag_tombstone(namespace, tag, source_ts)
                    .await?;
            }
            Reference::Digest(digest) => {
                // Every tombstone first, then the referrer back-link, and the
                // revision record last: a tag must never resolve to a manifest
                // that is already gone. The referenced blobs need no delete:
                // each per-referrer key goes stale on its own once this revision
                // is gone, and is the collector's to remove, since a writer-side
                // delete could unpin a blob a concurrent push is committing.
                let store = &self.metadata_store;
                for tag in &dropped_tags {
                    store.put_tag_tombstone(namespace, tag, source_ts).await?;
                }
                if let Some(subject) = subject {
                    store.delete_referrer(namespace, subject, digest).await?;
                }
                store.delete_revision(namespace, digest).await?;
            }
        }
        Ok(existed_before)
    }

    /// `GET /v2/<name>/manifests/<reference>`: the manifest or a presigned
    /// redirect to it, then a `manifest.pull` event for the served digest. The
    /// redirect needs the caller's consent (a client opts out with
    /// `X-Angos-No-Redirect`) and an authoritative target.
    #[instrument(skip(self, request))]
    pub async fn handle_get_manifest(
        &self,
        actor: Option<EventActor>,
        request: GetManifestRequest,
        allow_redirect: bool,
    ) -> Result<ManifestGet, Error> {
        let anonymous = EventActor::default();
        let client = actor.as_ref().unwrap_or(&anonymous);
        let repository = self.resolver.resolve(&request.namespace);
        let repository_name = repository_name(repository);

        let GetManifestRequest {
            namespace,
            reference,
            ..
        } = &request;
        // Only what a digest names is sure to be what the client gets there.
        let may_redirect = allow_redirect
            && self.config.redirect.manifest
            && matches!(reference, Reference::Digest(_));
        let response = match repository.filter(|r| r.is_pull_through()) {
            Some(upstream) => {
                let is_tag_immutable = self.is_reference_immutable(repository, reference);
                self.get_cached_manifest(upstream, &request, is_tag_immutable, may_redirect, client)
                    .await?
            }
            None => self
                .get_local_manifest(namespace, reference, may_redirect, client)
                .await
                .map_err(|error| hosted_manifest_error(namespace, reference, error))?,
        };

        let event = Event::new(
            EventSubject::ManifestPull {
                digest: response.digest().clone(),
                reference: reference.clone(),
                tag: reference.as_tag().cloned(),
            },
            namespace,
            &repository_name,
            actor.as_ref(),
        );
        self.dispatch_events(&[event]).await?;

        Ok(response)
    }

    /// Refuse a push that would move an immutable `tag` to different content.
    ///
    /// Immutability is about overwrites: a tag that does not exist yet has
    /// nothing to protect, and a re-push of the digest it already holds
    /// changes nothing. Like the last-writer-wins gate below, the read fails
    /// closed, so a backend hiccup can neither refuse a push that does not
    /// conflict nor admit one that does.
    async fn refuse_immutable_overwrite(
        &self,
        repository: Option<&Repository>,
        namespace: &Namespace,
        tag: &Tag,
        incoming_digest: &Digest,
    ) -> Result<(), Error> {
        if !self.is_tag_immutable(repository, tag) {
            return Ok(());
        }

        match self
            .metadata_store
            .read_link(namespace, &LinkKind::Tag(tag.clone()))
            .await
        {
            Ok(held) if held.target != *incoming_digest => Err(immutable_overwrite(tag)),
            Ok(_) | Err(Error::NotFound) => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// Last-writer-wins gate for a replication-originated write: refuses when
    /// a local entry of one of `tags` already supersedes `source_ts`.
    /// `incoming` is the pushed digest, `None` for a delete, which has no
    /// digest to break a same-millisecond tie. Skipped without a `source_ts`;
    /// the reads fail closed on errors other than `NotFound`, so a read angos
    /// cannot complete never lets an older write win.
    ///
    /// The gate reports rather than orders: it is check-then-write, and a
    /// racing local write wins resolution by entry-key name regardless, so a
    /// write that slips past it lands as a losing entry rather than moving the
    /// tag.
    async fn check_lww_not_superseded(
        &self,
        namespace: &Namespace,
        tags: &[Tag],
        source_ts: Option<DateTime<Utc>>,
        incoming: Option<&Digest>,
    ) -> Result<(), Error> {
        let Some(source_ts) = source_ts else {
            return Ok(());
        };
        // A stored tag timestamp carries the entry ordinal's millisecond
        // precision, so the incoming side must be compared at that precision
        // or an exact-equality tie would read as strictly newer.
        let source_ts =
            DateTime::from_timestamp_millis(source_ts.timestamp_millis()).unwrap_or(source_ts);
        let flow = if incoming.is_some() {
            "source"
        } else {
            "delete"
        };

        for tag in tags {
            let metadata = match self
                .metadata_store
                .read_link(namespace, &LinkKind::Tag(tag.clone()))
                .await
            {
                Ok(metadata) => metadata,
                Err(Error::NotFound) => continue,
                Err(err) => return Err(err),
            };
            if let Some(created_at) = metadata.supersedes(source_ts, incoming) {
                return Err(Error::ReplicationSuperseded(format!(
                    "local tag '{tag}' (created {created_at}) is newer \
                     than the replicated {flow} ({source_ts})"
                )));
            }
        }

        Ok(())
    }

    /// The referenced digests the push may pin under `policy` (see
    /// [`ReferencePolicy`]); their bytes are re-checked once pinned, in
    /// [`Self::write_pushed_keys`].
    async fn enforce_reference_policy(
        &self,
        namespace: &Namespace,
        referenced: Vec<Digest>,
        policy: ReferencePolicy,
    ) -> Result<Vec<Digest>, Error> {
        // Checked concurrently but answered in order, so a Strict refusal
        // names the first digest the namespace does not own.
        let mut checked = pin!(
            stream::iter(referenced)
                .map(async |digest| {
                    let unstored = policy == ReferencePolicy::Trusted
                        && match self.blob_store.size(&digest).await {
                            Ok(_) => false,
                            Err(Error::BlobUnknown) => true,
                            Err(error) => return Err(error),
                        };
                    let owned =
                        unstored || self.metadata_store.can_read(namespace, &digest).await?;
                    Ok((digest, owned))
                })
                .buffered(REFERENCE_CHECK_CONCURRENCY)
        );
        let mut allowed = Vec::new();
        while let Some((digest, owned)) = checked.try_next().await? {
            if owned {
                allowed.push(digest);
            } else if policy == ReferencePolicy::Strict {
                warn!(
                    "Strict manifest push references {digest} with no blob-index entry; rejecting"
                );
                return Err(Error::ManifestBlobUnknown);
            }
        }
        Ok(allowed)
    }

    /// Reads the body stream and stores the manifest. `tags` carries the
    /// pre-validated `?tag=` query values, which apply only to a by-digest
    /// push.
    #[instrument(
        skip(self, body_stream, request),
        fields(namespace = %request.namespace, reference = %request.reference)
    )]
    pub async fn handle_put_manifest<S>(
        &self,
        actor: Option<EventActor>,
        request: PutManifestRequest,
        body_stream: S,
    ) -> Result<ManifestWritten, Error>
    where
        S: AsyncRead + Unpin + Send,
    {
        let PutManifestRequest {
            namespace,
            reference,
            content_type,
            tags,
            source_ts,
        } = request;
        let resolved_repository = self.resolver.resolve(&namespace);

        let created_tags: Vec<Tag> = match &reference {
            Reference::Digest(_) => tags,
            Reference::Tag(_) => Vec::new(),
        };

        let request_body =
            read_limited_manifest_body(body_stream, self.config.max_manifest_size_bytes).await?;

        // Hashed up front: the intent events fired before the store carry the
        // content digest, the LWW tie-break compares it on equal timestamps,
        // and the immutability check below needs it to tell an overwrite from
        // a re-push of what the tag already holds.
        let digest = Digest::sha256_of_bytes(&request_body);

        // A by-tag push writes the path tag; a by-digest push writes only the
        // `?tag=` params. Checked before the events, so a refused push emits
        // nothing.
        let written_tags: &[Tag] = match &reference {
            Reference::Tag(tag) => slice::from_ref(tag),
            Reference::Digest(_) => &created_tags,
        };
        for tag in written_tags {
            self.refuse_immutable_overwrite(resolved_repository, &namespace, tag, &digest)
                .await?;
        }

        let repository = repository_name(resolved_repository);

        // Intent-first emission: a performed write can never go unnotified.
        let events = Event::put_manifest(
            &namespace,
            &repository,
            &digest,
            &reference,
            &created_tags,
            actor.as_ref(),
        );
        self.dispatch_events(&events).await?;

        self.check_lww_not_superseded(&namespace, written_tags, source_ts, Some(&digest))
            .await?;

        let reference_policy = if self.config.validate_manifest_references {
            ReferencePolicy::Strict
        } else {
            ReferencePolicy::Permissive
        };
        let written = self
            .store_manifest(
                StoreManifest {
                    namespace: &namespace,
                    reference: &reference,
                    content_type: content_type.as_ref(),
                    created_tags: &created_tags,
                    reference_policy,
                    created_at: source_ts,
                    repository: resolved_repository,
                    actor: actor.as_ref(),
                },
                &request_body,
            )
            .await?;

        // No-op suppression: re-dispatching a converged replay would keep a
        // mesh cycle alive, so only a write that changed local state (per
        // the links it moved) is replicated. Webhook events fire unconditionally.
        // The path tag plus each `?tag=` created tag, so a by-digest push with
        // tag params converges identically on every replica.
        if written.changed {
            let tags = once(reference.as_tag()).chain(created_tags.iter().map(Some));
            for tag in tags {
                self.dispatch_replication(
                    resolved_repository,
                    &namespace,
                    DispatchTarget::Push {
                        tag,
                        digest: &written.digest,
                    },
                    None,
                )
                .await;
            }
        }

        Ok(written)
    }

    /// Fire-and-forget enqueue of the scan job for an image that just landed;
    /// a failure is logged and counted but never fails the client's write.
    async fn dispatch_scan(&self, namespace: &Namespace, digest: &Digest) {
        let payload = ScanImagePayload {
            namespace: namespace.clone(),
            digest: digest.clone(),
            force: false,
            reported_before: None,
        };
        self.enqueue_best_effort(
            Queue::Scan,
            scan::build_envelope(&payload),
            &format!("scan job for {namespace}@{digest}"),
        )
        .await;
    }

    /// Fire-and-forget enqueue of replication push/delete jobs, one per matching
    /// downstream; failures are logged and counted but never fail the client's write.
    /// Callers must only invoke this when the write changed local state, which is
    /// what makes mesh cycles terminate.
    pub async fn dispatch_replication(
        &self,
        repository: Option<&Repository>,
        namespace: &Namespace,
        target: DispatchTarget<'_>,
        source_ts: Option<DateTime<Utc>>,
    ) {
        let Some(repository) = repository else {
            return;
        };
        self.dispatch_replication_to(repository.replication.iter(), namespace, target, source_ts)
            .await;
    }

    /// [`Registry::dispatch_replication`] over a caller-selected downstream set,
    /// for dispatches that must not fan out to every downstream (a retention
    /// delete targets only `prune = true` mirrors, so additive downstreams never
    /// lose content to upstream retention).
    async fn dispatch_replication_to<'a>(
        &self,
        downstreams: impl Iterator<Item = &'a ReplicationDownstream>,
        namespace: &Namespace,
        target: DispatchTarget<'_>,
        source_ts: Option<DateTime<Utc>>,
    ) {
        // Receiver-side last-writer-wins timestamp: authoritative for a DELETE;
        // a PUSH re-derives it at execute time, so a coalesced push never goes
        // stale. An inbound replicated delete passes its author timestamp so it
        // propagates verbatim: re-stamping `now()` would let the bounced delete
        // outrank (and destroy) a recreate that landed in between.
        let source_ts = source_ts.unwrap_or_else(Utc::now);
        let (is_push, tag, digest, subject) = match target {
            DispatchTarget::Push { tag, digest } => (true, tag, Some(digest), None),
            DispatchTarget::TagDelete { tag } => (false, Some(tag), None, None),
            DispatchTarget::DigestDelete { digest, subject } => {
                (false, None, Some(digest), subject)
            }
        };

        // The per-downstream enqueues run concurrently: each one is an index
        // GET plus a conditional write, and this awaits inside the client's
        // PUT/DELETE response path, so serial fan-out adds tail latency.
        let dispatches = downstreams
            .filter(|downstream| downstream.enqueues_for(namespace.as_ref()))
            .map(|downstream| {
                let job_target = ReplicationTarget {
                    downstream: downstream.name.clone(),
                    namespace: namespace.clone(),
                    tag: tag.cloned(),
                    digest: digest.cloned(),
                    source_ts: Some(source_ts),
                };
                let payload = if is_push {
                    ReplicationJob::Push { target: job_target }
                } else {
                    ReplicationJob::Delete {
                        target: job_target,
                        subject: subject.cloned(),
                    }
                };
                async move {
                    self.enqueue_best_effort(
                        Queue::Replication,
                        build_envelope(&payload),
                        &format!("replication job for {}", downstream.name),
                    )
                    .await;
                }
            });
        join_all(dispatches).await;
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration as StdDuration;

    use chrono::{Duration, SubsecRound};
    use futures_util::future::join_all;
    use http::StatusCode;
    use http::header::{ACCEPT, CONTENT_LENGTH, CONTENT_TYPE, LOCATION};
    use serde_json::{Value, json};
    use tokio::task::yield_now;
    use tokio::time::{Instant, pause};
    use wiremock::matchers::{any, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use angos_cache::Config as CacheConfig;
    use angos_extension_service::RevisionSelection;
    use angos_oci::header::{DOCKER_CONTENT_DIGEST, OCI_TAG};
    use angos_oci::request::{DeleteBlobRequest, PutManifestRequest};
    use angos_oci::response::REPLICATION_SUPERSEDED_CODE;
    use angos_oci::{Algorithm, MediaRange, MediaType, Namespace, Tag, manifest_accept_types};
    use angos_storage::test_util::{HookedStore, StoreHook, StoreOp};
    use angos_storage::{Error as StorageError, ObjectStore};

    use crate::command::server::Error as ServerError;
    use crate::metrics_provider;
    use crate::registry::keys::{DigestExt, GC_ROOT, NamespaceExt};
    use crate::registry::metadata_store::LinkKind;
    use crate::registry::repository::Config as RepositoryConfig;
    use crate::registry::test_utils::{
        FSRegistryTestCase, FixedPresigner, RegistryTestCase, create_test_registry,
        create_test_registry_recording_pulls, create_test_registry_with, drop_inline_body,
        drop_links, for_each_backend, get_blob, get_manifest, metadata_store_over,
        put_manifest_direct, referrers_request, response_body, response_digest, response_header,
        upload_blob,
    };
    use crate::registry::{Error, Registry};
    use crate::test_fixtures::client::test_client_config;

    use super::*;

    /// The content arm of a manifest read. These tests never enable redirects, so
    /// a read always resolves to bytes.
    struct ManifestParts {
        digest: Digest,
        media_type: Option<MediaType>,
        bytes: Vec<u8>,
    }

    fn expect_content(read: ManifestGet) -> ManifestParts {
        match read {
            ManifestGet::Content {
                digest,
                media_type,
                bytes,
            } => ManifestParts {
                digest,
                media_type,
                bytes,
            },
            ManifestGet::Redirect { .. } => panic!("expected manifest content, got a redirect"),
        }
    }

    const IMAGE_MANIFEST_MEDIA_TYPE: &str = "application/vnd.docker.distribution.manifest.v2+json";
    const CONFIG_MEDIA_TYPE: &str = "application/vnd.docker.container.image.v1+json";
    const LAYER_MEDIA_TYPE: &str = "application/vnd.docker.image.rootfs.diff.tar.gzip";
    const MISSING_SUBJECT_DIGEST: &str =
        "sha256:9876543210fedcba9876543210fedcba9876543210fedcba9876543210fedcba";

    fn create_raw_test_manifest() -> (Vec<u8>, MediaType) {
        manifest_with_references(
            &"sha256:1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef"
                .parse()
                .unwrap(),
            1234,
            &"sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890"
                .parse()
                .unwrap(),
            5678,
        )
    }

    fn manifest_with_references(
        config_digest: &Digest,
        config_size: usize,
        layer_digest: &Digest,
        layer_size: usize,
    ) -> (Vec<u8>, MediaType) {
        let manifest = json!({
            "schemaVersion": 2,
            "mediaType": IMAGE_MANIFEST_MEDIA_TYPE,
            "config": {
                "mediaType": CONFIG_MEDIA_TYPE,
                "digest": config_digest,
                "size": config_size
            },
            "layers": [
                {
                    "mediaType": LAYER_MEDIA_TYPE,
                    "digest": layer_digest,
                    "size": layer_size
                }
            ]
        });

        let content = serde_json::to_vec(&manifest).unwrap();
        (
            content,
            MediaType::try_new(IMAGE_MANIFEST_MEDIA_TYPE).unwrap(),
        )
    }

    /// `manifest` as a referrer of the absent `MISSING_SUBJECT_DIGEST`.
    fn with_subject((content, media_type): (Vec<u8>, MediaType)) -> (Vec<u8>, MediaType) {
        let mut manifest: Value = serde_json::from_slice(&content).unwrap();
        manifest["subject"] = json!({
            "mediaType": IMAGE_MANIFEST_MEDIA_TYPE,
            "digest": MISSING_SUBJECT_DIGEST,
            "size": 1234
        });
        (serde_json::to_vec(&manifest).unwrap(), media_type)
    }

    fn index_manifest_with_child(child_digest: &Digest) -> (Vec<u8>, MediaType) {
        let media_type = MediaType::try_new("application/vnd.oci.image.index.v1+json").unwrap();
        let manifest = json!({
            "schemaVersion": 2,
            "mediaType": media_type,
            "manifests": [
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": child_digest,
                    "size": 512,
                    "platform": { "architecture": "amd64", "os": "linux" }
                }
            ]
        });

        let content = serde_json::to_vec(&manifest).unwrap();
        (content, media_type)
    }

    async fn create_test_manifest(
        registry: &Registry,
        namespace: &Namespace,
    ) -> (Vec<u8>, MediaType) {
        let config_content = br#"{"architecture":"amd64","os":"linux"}"#;
        let layer_content = b"test layer content";
        let config_digest = upload_blob(registry, namespace, config_content).await;
        let layer_digest = upload_blob(registry, namespace, layer_content).await;

        manifest_with_references(
            &config_digest,
            config_content.len(),
            &layer_digest,
            layer_content.len(),
        )
    }

    /// A manifest distinct from [`create_test_manifest`]'s, its blobs uploaded too.
    async fn create_second_manifest(
        registry: &Registry,
        namespace: &Namespace,
    ) -> (Vec<u8>, MediaType) {
        let config_content = br#"{"architecture":"arm64","os":"linux"}"#;
        let layer_content = b"a different layer content";
        let config_digest = upload_blob(registry, namespace, config_content).await;
        let layer_digest = upload_blob(registry, namespace, layer_content).await;
        manifest_with_references(
            &config_digest,
            config_content.len(),
            &layer_digest,
            layer_content.len(),
        )
    }

    async fn pull(
        registry: &Registry,
        namespace: &Namespace,
        reference: &Reference,
    ) -> ManifestGet {
        let request = GetManifestRequest {
            namespace: namespace.clone(),
            reference: reference.clone(),
            accepted_types: Vec::new(),
        };
        registry
            .handle_get_manifest(None, request, /* allow_redirect= */ true)
            .await
            .unwrap()
    }

    /// The size a `HEAD` tells, after a `GET` that gives `manifest` itself.
    async fn check_pull(
        registry: &Registry,
        namespace: &Namespace,
        reference: &Reference,
        manifest: &[u8],
    ) {
        let ManifestGet::Content { bytes, .. } = pull(registry, namespace, reference).await else {
            panic!("{reference} is a redirect");
        };
        assert_eq!(bytes, manifest, "{reference}");
        let request = HeadManifestRequest {
            namespace: namespace.clone(),
            reference: reference.clone(),
            accepted_types: Vec::new(),
        };
        let told = registry.handle_head_manifest(None, request).await.unwrap();
        assert_eq!(told.length, manifest.len() as u64, "{reference}");
    }

    /// The copy at the digest path is for 1.14 alone.
    #[tokio::test]
    async fn a_manifest_is_read_from_its_record() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo/inline").unwrap();
            let push = async |tag: &str, (body, media_type): &(Vec<u8>, MediaType)| {
                let tag = Reference::Tag(Tag::try_new(tag).unwrap());
                let pushed = put_manifest_direct(registry, namespace, &tag, Some(media_type), body);
                pushed.await.unwrap().digest
            };
            let image = create_test_manifest(registry, namespace).await;
            let digest = &push("latest", &image).await;
            // The fallback tag by which older clients list what refers to `subject`.
            let subject = &Digest::sha256_of_bytes(b"an image");
            let fallback = subject.referrers_fallback_tag();
            let index = index_manifest_with_child(digest);
            let parent = push(fallback.as_ref(), &index).await;
            let signed = with_subject(image.clone());
            let signature = push("signature", &signed).await;
            for (digest, (body, _)) in [(digest, &image), (&parent, &index), (&signature, &signed)]
            {
                assert_eq!(registry.blob_store.read(digest).await.unwrap(), *body);
                registry.blob_store.delete_blob(digest).await.unwrap();
            }

            for reference in [
                Reference::Tag(Tag::try_new("latest").unwrap()),
                Reference::Digest(digest.clone()),
            ] {
                check_pull(registry, namespace, &reference, &image.0).await;
            }
            let referrers = async |subject: &Digest| -> Vec<Digest> {
                let request = referrers_request(namespace, subject);
                let listed = registry.list_referrers(None, &request).await.unwrap();
                listed.items.into_iter().map(|one| one.digest).collect()
            };
            assert_eq!(referrers(subject).await, slice::from_ref(digest));
            // No referrer record tells of it, so its body has to.
            let size = registry
                .resolve_referrer_descriptor(namespace, &parent, digest.clone(), None)
                .await
                .map(|described| described.size);
            assert_eq!(size, Some(image.0.len() as u64));
            let selection = RevisionSelection::Digest(digest.clone());
            let listed = registry
                .handle_list_revisions(namespace, selection)
                .await
                .unwrap();
            let [entry] = listed.manifests.as_slice() else {
                panic!("{listed:?}");
            };
            let parents = entry.parents.iter().map(|parent| &parent.digest);
            assert_eq!(parents.collect::<Vec<_>>(), [&parent.to_string()]);

            let missing = &MISSING_SUBJECT_DIGEST.parse().unwrap();
            assert_eq!(referrers(missing).await, slice::from_ref(&signature));
            registry
                .remove_manifest(None, None, namespace, &Reference::Digest(signature))
                .await
                .unwrap();
            assert_eq!(referrers(missing).await, []);
        })
        .await;
    }

    /// A redirect only spares the server a body it has yet to read.
    #[tokio::test]
    async fn only_a_manifest_stored_before_1_15_is_redirected_to() {
        let case = FSRegistryTestCase::new();
        let metadata_store = case.metadata_store();
        let blob_store = Arc::new(BlobStore::new(
            case.blob_store().object_store().clone(),
            Some((Arc::new(FixedPresigner), StdDuration::from_secs(60))),
        ));
        let registry = &*create_test_registry(blob_store, metadata_store.clone());
        let namespace = &Namespace::try_new("test-repo/redirect").unwrap();
        let (manifest, media_type) = create_test_manifest(registry, namespace).await;
        let tag = Reference::Tag(Tag::try_new("latest").unwrap());
        let pushed = put_manifest_direct(registry, namespace, &tag, Some(&media_type), &manifest);
        let digest = pushed.await.unwrap().digest;
        let by_digest = Reference::Digest(digest.clone());
        check_pull(registry, namespace, &by_digest, &manifest).await;

        drop_inline_body(&metadata_store, namespace, &digest).await;
        let served = pull(registry, namespace, &by_digest).await;
        assert!(
            matches!(&served, ManifestGet::Redirect { location, .. } if location.contains(&digest.blob_path())),
            "{served:?}"
        );
        check_pull(registry, namespace, &tag, &manifest).await;
    }

    /// JSON has to be UTF-8, but no parser insists on it where it does not look, and
    /// 1.14 stored such a manifest. No record can hold it.
    #[tokio::test]
    async fn a_manifest_that_is_not_utf_8_is_served_as_it_was_pushed() {
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        let namespace = &Namespace::try_new("test-repo/not-utf-8").unwrap();
        let (manifest, media_type) = with_subject(create_test_manifest(registry, namespace).await);
        let mut body: Value = serde_json::from_slice(&manifest).unwrap();
        body["subject"]["comment"] = json!("?");
        let mut manifest = body.to_string().into_bytes();
        let ignored = manifest.iter().position(|byte| *byte == b'?').unwrap();
        manifest[ignored] = 0xff;

        let tag = Reference::Tag(Tag::try_new("latest").unwrap());
        put_manifest_direct(registry, namespace, &tag, Some(&media_type), &manifest)
            .await
            .unwrap();
        check_pull(registry, namespace, &tag, &manifest).await;
    }

    /// The record can no longer name the subject, but the copy for 1.14 can.
    #[tokio::test]
    async fn a_manifest_goes_even_when_its_record_does_not_parse() {
        let case = FSRegistryTestCase::new();
        let (registry, store) = (case.registry(), case.metadata_store());
        let namespace = &Namespace::try_new("test-repo/corrupt").unwrap();
        let (manifest, media_type) = with_subject(create_test_manifest(registry, namespace).await);
        let tag = Reference::Tag(Tag::try_new("latest").unwrap());
        let pushed = put_manifest_direct(registry, namespace, &tag, Some(&media_type), &manifest);
        let digest = pushed.await.unwrap().digest;
        let objects = store.object_store();
        let record = namespace.revision_record_path(&digest);
        objects
            .put(&record, Bytes::from_static(b"{"))
            .await
            .unwrap();

        registry
            .remove_manifest(None, None, namespace, &Reference::Digest(digest.clone()))
            .await
            .unwrap();

        let subject = MISSING_SUBJECT_DIGEST.parse().unwrap();
        let back_link = namespace.referrer_record_path(&subject, &digest);
        for key in [record, back_link] {
            assert!(!objects.exists(&key).await.unwrap(), "{key}");
        }
    }

    /// `[repository]` entries configure namespaces rather than admitting them, so a
    /// namespace none of them match is pushable and pullable like any other.
    #[tokio::test]
    async fn an_unconfigured_namespace_round_trips() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("never/configured").unwrap();
            assert!(registry.repository_for_namespace(namespace).is_none());

            let (content, media_type) = create_test_manifest(registry, namespace).await;
            let tag = Reference::Tag(Tag::try_new("latest").unwrap());
            put_manifest_direct(registry, namespace, &tag, Some(&media_type), &content)
                .await
                .unwrap();

            let stored = registry
                .handle_get_manifest(
                    None,
                    GetManifestRequest {
                        namespace: namespace.clone(),
                        reference: tag,
                        accepted_types: vec![MediaRange::from(media_type)],
                    },
                    false,
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();

            assert_eq!(response_body(stored).await, content);
        })
        .await;
    }

    /// A by-digest push with `?tag=` must create each listed tag, name both in
    /// `OCI-Tag`, and resolve each tag to the pushed digest. The digest is sha512
    /// to lock the regression where the suite fell back to a sha256 by-tag push.
    #[tokio::test]
    async fn accept_put_manifest_by_sha512_digest_with_tag_params_creates_tags() {
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        let namespace = Namespace::try_new("test-repo").unwrap();
        let (content, media_type) = create_test_manifest(registry, &namespace).await;
        let digest = Digest::from_bytes(Algorithm::Sha512, &content);
        assert_eq!(digest.algorithm(), Algorithm::Sha512);

        let response = registry
            .handle_put_manifest(
                None,
                PutManifestRequest {
                    namespace: namespace.clone(),
                    reference: Reference::Digest(digest.clone()),
                    content_type: Some(media_type.clone()),
                    tags: vec![
                        Tag::try_new("1.2.3").unwrap(),
                        Tag::try_new("latest").unwrap(),
                    ],
                    source_ts: None,
                },
                Cursor::new(content.clone()),
            )
            .await
            .expect("by-digest push with tag params must succeed")
            .into_response()
            .unwrap();

        assert_eq!(
            *response_header(&response, &OCI_TAG),
            "1.2.3, latest",
            "OCI-Tag must list the created tags in creation order"
        );
        assert_eq!(response_digest(&response), digest);

        for tag in ["1.2.3", "latest"] {
            let head = registry
                .handle_head_manifest(
                    None,
                    HeadManifestRequest {
                        namespace: namespace.clone(),
                        reference: Reference::Tag(Tag::try_new(tag).unwrap()),
                        accepted_types: vec![MediaRange::from(media_type.clone())],
                    },
                )
                .await
                .expect("each created tag must resolve")
                .into_response()
                .unwrap();
            assert_eq!(
                response_digest(&head),
                digest,
                "tag '{tag}' must point at the sha512 digest"
            );
        }
    }

    /// A by-tag push must ignore any tag query parameters: only the path tag is
    /// created and no `OCI-Tag` header is emitted.
    #[tokio::test]
    async fn accept_put_manifest_by_tag_ignores_tag_params() {
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        let namespace = Namespace::try_new("test-repo").unwrap();
        let (content, media_type) = create_test_manifest(registry, &namespace).await;

        let response = registry
            .handle_put_manifest(
                None,
                PutManifestRequest {
                    namespace: namespace.clone(),
                    reference: Reference::Tag(Tag::try_new("v1").unwrap()),
                    content_type: Some(media_type.clone()),
                    tags: vec![Tag::try_new("ignored").unwrap()],
                    source_ts: None,
                },
                Cursor::new(content.clone()),
            )
            .await
            .expect("by-tag push must succeed")
            .into_response()
            .unwrap();

        assert!(
            !response.headers().contains_key(&OCI_TAG),
            "a by-tag push must not create any extra tags"
        );

        let ignored = registry
            .handle_head_manifest(
                None,
                HeadManifestRequest {
                    namespace: namespace.clone(),
                    reference: Reference::Tag(Tag::try_new("ignored").unwrap()),
                    accepted_types: vec![MediaRange::from(media_type.clone())],
                },
            )
            .await;
        assert!(
            ignored.is_err(),
            "a tag param on a by-tag push must not be created"
        );
    }

    #[tokio::test]
    async fn put_manifest_rejects_missing_config_reference() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo/missing-config").unwrap();
            let missing_config = fixed_digest();
            let layer_content = b"existing layer";
            let layer_digest = upload_blob(registry, namespace, layer_content).await;
            let (content, media_type) =
                manifest_with_references(&missing_config, 256, &layer_digest, layer_content.len());

            let Err(err) = put_manifest_direct(
                registry,
                namespace,
                &Reference::Tag(Tag::try_new("latest").unwrap()),
                Some(&media_type),
                &content,
            )
            .await
            else {
                panic!("missing config must reject manifest push");
            };

            assert!(matches!(err, Error::ManifestBlobUnknown));
            let manifest_digest = Digest::sha256_of_bytes(&content);
            assert!(registry.blob_store.read(&manifest_digest).await.is_err());
            assert!(
                registry
                    .metadata_store
                    .read_link(namespace, &LinkKind::Tag(Tag::try_new("latest").unwrap()))
                    .await
                    .is_err()
            );
        })
        .await;
    }

    #[tokio::test]
    async fn put_manifest_rejects_references_owned_by_another_namespace() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let owner_namespace = &Namespace::try_new("test-repo/source").unwrap();
            let target_namespace = &Namespace::try_new("test-repo/target").unwrap();
            let config_content = br#"{"architecture":"amd64","os":"linux"}"#;
            let layer_content = b"shared layer bytes";
            let config_digest = upload_blob(registry, owner_namespace, config_content).await;
            let layer_digest = upload_blob(registry, owner_namespace, layer_content).await;
            let (content, media_type) = manifest_with_references(
                &config_digest,
                config_content.len(),
                &layer_digest,
                layer_content.len(),
            );

            let Err(err) = put_manifest_direct(
                registry,
                target_namespace,
                &Reference::Tag(Tag::try_new("latest").unwrap()),
                Some(&media_type),
                &content,
            )
            .await
            else {
                panic!("cross-namespace references must reject manifest push");
            };

            assert!(matches!(err, Error::ManifestBlobUnknown));
        })
        .await;
    }

    /// The image spec pins `schemaVersion` to 2, and a manifest angos accepts
    /// without one links no layers, leaving its blobs to be reclaimed as orphans.
    #[tokio::test]
    async fn put_manifest_rejects_a_foreign_schema_version() {
        let case = FSRegistryTestCase::new();
        let namespace = Namespace::try_new("test-repo").unwrap();
        let body = serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "mediaType": IMAGE_MANIFEST_MEDIA_TYPE,
        }))
        .unwrap();

        let error = put_manifest_direct(
            case.registry(),
            &namespace,
            &Reference::Tag(Tag::try_new("legacy").unwrap()),
            Some(&MediaType::try_new(IMAGE_MANIFEST_MEDIA_TYPE).unwrap()),
            &body,
        )
        .await
        .expect_err("a schemaVersion other than 2 must not be stored");

        let Error::ManifestInvalid(message) = error else {
            panic!("expected ManifestInvalid, got {error:?}");
        };
        assert!(message.contains("schemaVersion"), "message: {message}");
    }

    #[tokio::test]
    async fn put_manifest_allows_missing_subject_reference() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo/missing-subject").unwrap();
            let (content, media_type) =
                with_subject(create_test_manifest(registry, namespace).await);

            let response = put_manifest_direct(
                registry,
                namespace,
                &Reference::Tag(Tag::try_new("latest").unwrap()),
                Some(&media_type),
                &content,
            )
            .await
            .expect("missing subject should not reject manifest push");

            let subject: Digest = MISSING_SUBJECT_DIGEST.parse().unwrap();
            let digest = response.digest.clone();
            let link = LinkKind::Referrer {
                subject,
                referrer: digest.clone(),
            };
            let metadata = registry
                .metadata_store
                .read_link(namespace, &link)
                .await
                .unwrap();
            assert_eq!(metadata.target, digest);
        })
        .await;
    }

    /// `handle_put_manifest` honors `validate_manifest_references`: permissive
    /// stores an index whose child manifest is absent, strict rejects the identical
    /// push with `MANIFEST_BLOB_UNKNOWN`.
    #[tokio::test]
    async fn accept_put_manifest_honors_reference_validation_flag() {
        let missing_child = fixed_digest();
        let namespace = Namespace::try_new("test-repo/ref-validation").unwrap();
        let (content, media_type) = index_manifest_with_child(&missing_child);

        let permissive_case = FSRegistryTestCase::new();
        let permissive = create_test_registry_with(
            permissive_case.blob_store(),
            permissive_case.metadata_store(),
            false,
        );
        push_tag(
            &permissive,
            &namespace,
            "latest",
            &media_type,
            &content,
            None,
        )
        .await
        .expect("permissive registry must accept a missing child manifest reference");

        let strict_case = FSRegistryTestCase::new();
        let strict =
            create_test_registry_with(strict_case.blob_store(), strict_case.metadata_store(), true);
        let Err(err) = push_tag(&strict, &namespace, "latest", &media_type, &content, None).await
        else {
            panic!("strict registry must reject a missing child manifest reference");
        };
        assert!(matches!(err, Error::ManifestBlobUnknown));
    }

    /// A permissive registry accepts a manifest referencing content the pushing
    /// namespace does not own, but must not grant it read access: the references
    /// stay dangling so a later pull resolves as unknown.
    #[tokio::test]
    async fn permissive_push_does_not_grant_read_of_unowned_referenced_blob() {
        let case = FSRegistryTestCase::new();
        let permissive = create_test_registry_with(case.blob_store(), case.metadata_store(), false);

        let owner = Namespace::try_new("test-repo/owner").unwrap();
        let config_content = br#"{"architecture":"amd64","os":"linux"}"#;
        let layer_content = b"private layer bytes";
        let config_digest = upload_blob(&permissive, &owner, config_content).await;
        let layer_digest = upload_blob(&permissive, &owner, layer_content).await;

        let attacker = Namespace::try_new("test-repo/attacker").unwrap();
        let (content, media_type) = manifest_with_references(
            &config_digest,
            config_content.len(),
            &layer_digest,
            layer_content.len(),
        );
        push_tag(
            &permissive,
            &attacker,
            "latest",
            &media_type,
            &content,
            None,
        )
        .await
        .expect("permissive registry accepts a push referencing unowned blobs");

        let ownership = permissive.metadata_store.as_ref();
        assert!(ownership.can_read(&owner, &layer_digest).await.unwrap());
        assert!(ownership.can_read(&owner, &config_digest).await.unwrap());
        assert!(
            !ownership.can_read(&attacker, &layer_digest).await.unwrap(),
            "attacker must not gain read access to a layer it never uploaded"
        );
        assert!(
            !ownership.can_read(&attacker, &config_digest).await.unwrap(),
            "attacker must not gain read access to a config it never uploaded"
        );

        let repository = permissive.repository_for_namespace(&attacker).unwrap();
        let outcome = get_blob(&permissive, repository, &[], &attacker, &layer_digest, None)
            .await
            .map(|_| ());
        assert!(
            matches!(outcome, Err(Error::BlobUnknown)),
            "attacker pull of the unowned blob must be unknown, got {outcome:?}"
        );
    }

    /// The child-manifest analogue of the blob isolation guard: a permissive
    /// registry accepts an index whose child manifest the pushing namespace does
    /// not own (the docker buildx/bake scenario), but must not grant it read access
    /// to the child, which stays dangling.
    #[tokio::test]
    async fn permissive_push_does_not_grant_read_of_unowned_child_manifest() {
        let case = FSRegistryTestCase::new();
        let permissive = create_test_registry_with(case.blob_store(), case.metadata_store(), false);

        let owner = Namespace::try_new("test-repo/owner").unwrap();
        let child_content = br#"{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"sha256:1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef","size":1},"layers":[]}"#;
        let child_digest = upload_blob(&permissive, &owner, child_content).await;

        let attacker = Namespace::try_new("test-repo/attacker").unwrap();
        let (content, media_type) = index_manifest_with_child(&child_digest);
        push_tag(
            &permissive,
            &attacker,
            "latest",
            &media_type,
            &content,
            None,
        )
        .await
        .expect("permissive registry accepts an index referencing an unowned child manifest");

        let ownership = permissive.metadata_store.as_ref();
        assert!(ownership.can_read(&owner, &child_digest).await.unwrap());
        assert!(
            !ownership.can_read(&attacker, &child_digest).await.unwrap(),
            "attacker must not gain read access to a child manifest it never uploaded"
        );

        let repository = permissive.repository_for_namespace(&attacker).unwrap();
        let outcome = get_manifest(
            &permissive,
            Some(repository),
            &[],
            &attacker,
            Reference::Digest(child_digest.clone()),
            false,
            &EventActor::default(),
        )
        .await
        .map(|_| ());
        assert!(
            matches!(outcome, Err(Error::ManifestUnknown)),
            "attacker pull of the unowned child manifest must be unknown, got {outcome:?}"
        );
    }

    async fn pull_through_repository(server: &MockServer, name: &str) -> Repository {
        let cache = CacheConfig::Memory.to_backend().unwrap();
        let config = RepositoryConfig {
            upstream: vec![test_client_config(server.uri())],
            ..Default::default()
        };
        Repository::try_new(name, &config, &cache, DEFAULT_MAX_MANIFEST_SIZE_BYTES)
            .await
            .unwrap()
    }

    async fn mount_manifest_without_digest_header(
        server: &MockServer,
        repository: &str,
        reference: &str,
        body: &[u8],
    ) {
        Mock::given(method("GET"))
            .and(path(format!("/v2/{repository}/manifests/{reference}")))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_bytes(body)
                    .insert_header(CONTENT_TYPE, IMAGE_MANIFEST_MEDIA_TYPE),
            )
            .mount(server)
            .await;
    }

    /// Answers HEADs of `latest` with a digest other than the one cached.
    async fn mount_moved_latest(server: &MockServer, repository: &str) {
        Mock::given(method("HEAD"))
            .and(path(format!("/v2/{repository}/manifests/latest")))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header(
                        DOCKER_CONTENT_DIGEST,
                        Digest::sha256_of_bytes(b"moved upstream")
                            .to_string()
                            .as_str(),
                    )
                    .insert_header(CONTENT_LENGTH, "0")
                    .insert_header(CONTENT_TYPE, IMAGE_MANIFEST_MEDIA_TYPE),
            )
            .mount(server)
            .await;
    }

    /// A pull-through fill from an upstream that omits `Docker-Content-Digest`
    /// must succeed, hashing the body it received rather than failing the pull.
    #[tokio::test]
    async fn pull_through_computes_the_digest_when_the_upstream_omits_the_header() {
        let case = FSRegistryTestCase::new();
        let namespace = Namespace::try_new("test-repo").unwrap();
        let (content, _) = create_raw_test_manifest();

        let upstream = MockServer::start().await;
        mount_manifest_without_digest_header(&upstream, "test-repo", "latest", &content).await;
        let repository = pull_through_repository(&upstream, "test-repo").await;

        let manifest = get_manifest(
            case.registry(),
            Some(&repository),
            &[MediaRange::from(MediaType::docker_manifest())],
            &namespace,
            Reference::Tag(Tag::try_new("latest").unwrap()),
            false,
            &EventActor::default(),
        )
        .await
        .expect("an upstream omitting Docker-Content-Digest must not fail the pull");
        let manifest = expect_content(manifest);

        assert_eq!(manifest.bytes, content);
        assert_eq!(
            manifest.digest,
            Digest::sha256_of_bytes(&content),
            "a tag names no algorithm, so the body hashes under the spec's mandatory one"
        );
    }

    fn pull_through_count(repository: &str, outcome: &str) -> u64 {
        metrics_provider::metrics_provider()
            .pull_through_total
            .with_label_values(&[repository, "manifest", outcome])
            .get()
    }

    /// Every pull of a cached repository records exactly one outcome: the first
    /// misses, the second serves the stored copy, and a mutable tag the upstream
    /// re-pointed refreshes. The repository name is this test's alone, so no other
    /// test can move the counters it reads.
    #[tokio::test]
    async fn pull_through_counts_a_miss_then_a_hit_then_a_refresh() {
        const REPOSITORY: &str = "pull-through-metrics";
        let case = FSRegistryTestCase::new();
        let namespace = Namespace::try_new(REPOSITORY).unwrap();
        let (content, _) = create_raw_test_manifest();
        let accepted = [MediaRange::from(MediaType::docker_manifest())];

        let upstream = MockServer::start().await;
        mount_manifest_without_digest_header(&upstream, REPOSITORY, "latest", &content).await;

        let repository = pull_through_repository(&upstream, REPOSITORY).await;

        let pull = async |immutable_tag: bool| {
            get_manifest(
                case.registry(),
                Some(&repository),
                &accepted,
                &namespace,
                Reference::Tag(Tag::try_new("latest").unwrap()),
                immutable_tag,
                &EventActor::default(),
            )
            .await
            .expect("the pull must be served")
        };

        pull(true).await;
        assert_eq!(
            pull_through_count(REPOSITORY, "miss"),
            1,
            "the first pull has nothing stored to serve"
        );

        pull(true).await;
        assert_eq!(
            pull_through_count(REPOSITORY, "hit"),
            1,
            "an immutable tag is served from the stored copy"
        );

        // The upstream re-points the tag, so the stored copy no longer answers it.
        mount_moved_latest(&upstream, REPOSITORY).await;

        pull(false).await;
        assert_eq!(
            pull_through_count(REPOSITORY, "refresh"),
            1,
            "a mutable tag the upstream moved is refetched"
        );
        assert_eq!(
            pull_through_count(REPOSITORY, "miss"),
            1,
            "a refresh is not counted as a miss"
        );
    }

    /// A HEAD on a mutable tag the upstream re-pointed asks the upstream once
    /// whether it moved, then fetches it once.
    #[tokio::test]
    async fn a_head_on_a_moved_tag_checks_the_upstream_once() {
        const REPOSITORY: &str = "pull-through-head";
        let case = FSRegistryTestCase::new();
        let namespace = Namespace::try_new(REPOSITORY).unwrap();
        let (content, _) = create_raw_test_manifest();
        let accepted = [MediaRange::from(MediaType::docker_manifest())];

        let upstream = MockServer::start().await;
        mount_manifest_without_digest_header(&upstream, REPOSITORY, "latest", &content).await;
        mount_moved_latest(&upstream, REPOSITORY).await;

        let repository = pull_through_repository(&upstream, REPOSITORY).await;
        let registry = case.registry();
        let tag = Reference::Tag(Tag::try_new("latest").unwrap());
        // Cached as an immutable tag, which the upstream is never asked about.
        get_manifest(
            registry,
            Some(&repository),
            &accepted,
            &namespace,
            tag.clone(),
            true,
            &EventActor::default(),
        )
        .await
        .unwrap();
        let seeded = upstream.received_requests().await.unwrap().len();

        registry
            .head_cached_manifest(
                &repository,
                &HeadManifestRequest {
                    namespace,
                    reference: tag,
                    accepted_types: accepted.to_vec(),
                },
                false,
                &EventActor::default(),
            )
            .await
            .unwrap();

        let requests = upstream.received_requests().await.unwrap();
        let methods: Vec<&str> = requests[seeded..]
            .iter()
            .map(|request| request.method.as_str())
            .collect();
        assert_eq!(methods, ["HEAD", "GET"]);
    }

    fn latest() -> Reference {
        Reference::Tag(Tag::try_new("latest").unwrap())
    }

    /// A pull-through repository `name` holding `content` as `latest`, cached
    /// by an immutable-tag pull that never asks the upstream about the tag. The
    /// upstream is then reset, for each test to mount the outage it needs.
    async fn cache_latest(
        registry: &Registry,
        name: &str,
        content: &[u8],
    ) -> (MockServer, Repository) {
        let upstream = MockServer::start().await;
        mount_manifest_without_digest_header(&upstream, name, "latest", content).await;
        let repository = pull_through_repository(&upstream, name).await;
        get_manifest(
            registry,
            Some(&repository),
            &[MediaRange::from(MediaType::docker_manifest())],
            &Namespace::try_new(name).unwrap(),
            latest(),
            true,
            &EventActor::default(),
        )
        .await
        .expect("the upstream must fill the cache");
        upstream.reset().await;
        (upstream, repository)
    }

    /// A cached mutable tag outlives its upstream: with no upstream to confirm
    /// it, HEAD and GET serve the stored copy, each counted `stale`.
    #[tokio::test]
    async fn a_cached_tag_is_served_while_the_upstream_is_down() {
        const REPOSITORY: &str = "pull-through-outage";
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        let namespace = Namespace::try_new(REPOSITORY).unwrap();
        let accepted = [MediaRange::from(MediaType::docker_manifest())];
        let (content, _) = create_raw_test_manifest();
        let (upstream, repository) = cache_latest(registry, REPOSITORY, &content).await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(503))
            .mount(&upstream)
            .await;

        let manifest = get_manifest(
            registry,
            Some(&repository),
            &accepted,
            &namespace,
            latest(),
            false,
            &EventActor::default(),
        )
        .await
        .expect("a cached tag must be served while the upstream is down");
        assert_eq!(expect_content(manifest).bytes, content);

        let head = registry
            .head_cached_manifest(
                &repository,
                &HeadManifestRequest {
                    namespace,
                    reference: latest(),
                    accepted_types: accepted.to_vec(),
                },
                false,
                &EventActor::default(),
            )
            .await
            .expect("a cached tag must be described while the upstream is down");
        assert_eq!(head.digest, Digest::sha256_of_bytes(&content));
        assert_eq!(pull_through_count(REPOSITORY, "stale"), 2);
    }

    /// A tag the upstream re-pointed but cannot then serve, as a throttled GET
    /// behind an unthrottled HEAD, is answered with the copy it would have
    /// replaced, and counted `stale` rather than `refresh`.
    #[tokio::test]
    async fn a_moved_tag_the_upstream_cannot_serve_is_answered_from_the_cache() {
        const REPOSITORY: &str = "pull-through-throttled";
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        let (content, _) = create_raw_test_manifest();
        let (upstream, repository) = cache_latest(registry, REPOSITORY, &content).await;
        mount_moved_latest(&upstream, REPOSITORY).await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(429))
            .mount(&upstream)
            .await;

        let manifest = get_manifest(
            registry,
            Some(&repository),
            &[MediaRange::from(MediaType::docker_manifest())],
            &Namespace::try_new(REPOSITORY).unwrap(),
            latest(),
            false,
            &EventActor::default(),
        )
        .await
        .expect("a refetch the upstream cannot serve must fall back to the cache");
        assert_eq!(expect_content(manifest).bytes, content);
        assert_eq!(pull_through_count(REPOSITORY, "stale"), 1);
        assert_eq!(pull_through_count(REPOSITORY, "refresh"), 0);
    }

    /// An upstream that answers the tag is gone is believed, cached copy or
    /// not; only one that cannot answer leaves the copy served.
    #[tokio::test]
    async fn a_tag_the_upstream_says_is_gone_is_not_served() {
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        let (content, _) = create_raw_test_manifest();
        let (upstream, repository) = cache_latest(registry, "pull-through-deleted", &content).await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(404))
            .mount(&upstream)
            .await;

        let result = get_manifest(
            registry,
            Some(&repository),
            &[MediaRange::from(MediaType::docker_manifest())],
            &Namespace::try_new("pull-through-deleted").unwrap(),
            latest(),
            false,
            &EventActor::default(),
        )
        .await;
        assert!(
            matches!(result, Err(Error::ManifestUnknown)),
            "a tag the upstream deleted must read as unknown, got: {:?}",
            result.map(|_| ())
        );
    }

    /// With nothing cached there is nothing to fall back to: an upstream
    /// outage answers as one, not as a manifest that does not exist.
    #[tokio::test]
    async fn an_uncached_tag_reports_the_upstream_outage() {
        let case = FSRegistryTestCase::new();
        let upstream = MockServer::start().await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(502))
            .mount(&upstream)
            .await;
        let repository = pull_through_repository(&upstream, "test-repo").await;

        let result = get_manifest(
            case.registry(),
            Some(&repository),
            &[MediaRange::from(MediaType::docker_manifest())],
            &Namespace::try_new("test-repo").unwrap(),
            latest(),
            false,
            &EventActor::default(),
        )
        .await;
        assert!(
            matches!(result, Err(Error::UpstreamUnavailable(_))),
            "an outage with nothing cached must not read as a 404, got: {:?}",
            result.map(|_| ())
        );
    }

    /// The recomputed digest follows the algorithm the reference asked for, so a
    /// by-digest pull of a sha512 manifest is not answered with a sha256 digest.
    #[tokio::test]
    async fn pull_through_recomputes_under_the_requested_digest_algorithm() {
        let case = FSRegistryTestCase::new();
        let namespace = Namespace::try_new("test-repo").unwrap();
        let (content, _) = create_raw_test_manifest();
        let requested = Digest::from_bytes(Algorithm::Sha512, &content);

        let upstream = MockServer::start().await;
        mount_manifest_without_digest_header(
            &upstream,
            "test-repo",
            &requested.to_string(),
            &content,
        )
        .await;
        let repository = pull_through_repository(&upstream, "test-repo").await;

        let manifest = get_manifest(
            case.registry(),
            Some(&repository),
            &[MediaRange::from(MediaType::docker_manifest())],
            &namespace,
            Reference::Digest(requested.clone()),
            false,
            &EventActor::default(),
        )
        .await
        .expect("a by-digest pull must survive a missing Docker-Content-Digest");
        let manifest = expect_content(manifest);

        assert_eq!(
            manifest.digest, requested,
            "the recomputed digest must use the requested algorithm, not a sha256 default"
        );
    }

    /// The upstream is asked for every manifest type whatever the client
    /// accepts, on the fill and on the freshness check alike, since the copy it
    /// answers with is served to every later client.
    #[tokio::test]
    async fn the_upstream_is_asked_for_every_manifest_type() {
        const REPOSITORY: &str = "pull-through-accept";
        let case = FSRegistryTestCase::new();
        let (content, _) = create_raw_test_manifest();
        let upstream = MockServer::start().await;
        mount_manifest_without_digest_header(&upstream, REPOSITORY, "latest", &content).await;
        mount_moved_latest(&upstream, REPOSITORY).await;
        let repository = pull_through_repository(&upstream, REPOSITORY).await;

        for _ in 0..2 {
            get_manifest(
                case.registry(),
                Some(&repository),
                &[MediaRange::from(MediaType::docker_manifest())],
                &Namespace::try_new(REPOSITORY).unwrap(),
                latest(),
                false,
                &EventActor::default(),
            )
            .await
            .unwrap();
        }

        let expected: Vec<String> = manifest_accept_types()
            .iter()
            .map(ToString::to_string)
            .collect();
        let requests = upstream.received_requests().await.unwrap();
        let methods: Vec<&str> = requests.iter().map(|r| r.method.as_str()).collect();
        assert_eq!(methods, ["GET", "HEAD", "GET"]);
        for request in &requests {
            let accepted: Vec<String> = request
                .headers
                .get_all(ACCEPT)
                .iter()
                .map(|value| value.to_str().unwrap().to_string())
                .collect();
            assert_eq!(accepted, expected, "{} {}", request.method, request.url);
        }
    }

    /// A freshness check the upstream never answers gives up after
    /// `UPSTREAM_CHECK_TIMEOUT` and serves the cached tag, instead of holding
    /// the pull for the upstream's read timeout.
    #[tokio::test]
    async fn a_hung_freshness_check_serves_the_cached_tag() {
        const REPOSITORY: &str = "pull-through-hung";
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        let (content, _) = create_raw_test_manifest();
        let (upstream, repository) = cache_latest(registry, REPOSITORY, &content).await;
        Mock::given(method("HEAD"))
            .respond_with(ResponseTemplate::new(200).set_delay(StdDuration::from_secs(60)))
            .mount(&upstream)
            .await;

        pause();
        let started = Instant::now();
        let manifest = get_manifest(
            registry,
            Some(&repository),
            &[],
            &Namespace::try_new(REPOSITORY).unwrap(),
            latest(),
            false,
            &EventActor::default(),
        )
        .await
        .expect("a cached tag must be served past a hung freshness check");

        assert_eq!(expect_content(manifest).bytes, content);
        let waited = started.elapsed();
        assert!(waited < UPSTREAM_CHECK_TIMEOUT * 2, "waited {waited:?}");
        assert_eq!(pull_through_count(REPOSITORY, "stale"), 1);
    }

    /// A pull-through miss records its pull, GET and HEAD alike, so retention
    /// does not read an image pulled once as never pulled.
    #[tokio::test]
    async fn a_pull_through_miss_records_one_pull() {
        const REPOSITORY: &str = "pull-through-stamps";
        let namespace = Namespace::try_new(REPOSITORY).unwrap();
        let (content, _) = create_raw_test_manifest();

        for head in [false, true] {
            let test_case = FSRegistryTestCase::new();
            let stamps = Arc::new(AtomicUsize::new(0));
            let hooked: Arc<dyn ObjectStore> = Arc::new(HookedStore::new(
                test_case.metadata_store().object_store().clone(),
                CountAtimeStamps {
                    dir: namespace.tag_atime_entry_dir(&Tag::try_new("latest").unwrap()),
                    stamps: stamps.clone(),
                },
            ));
            let registry = create_test_registry_recording_pulls(
                test_case.blob_store(),
                metadata_store_over(hooked),
            );
            let upstream = MockServer::start().await;
            mount_manifest_without_digest_header(&upstream, REPOSITORY, "latest", &content).await;
            let repository = pull_through_repository(&upstream, REPOSITORY).await;

            if head {
                let request = HeadManifestRequest {
                    namespace: namespace.clone(),
                    reference: latest(),
                    accepted_types: Vec::new(),
                };
                registry
                    .head_cached_manifest(&repository, &request, false, &EventActor::default())
                    .await
                    .unwrap();
            } else {
                get_manifest(
                    &registry,
                    Some(&repository),
                    &[],
                    &namespace,
                    latest(),
                    false,
                    &EventActor::default(),
                )
                .await
                .unwrap();
            }

            assert_eq!(stamps.load(Ordering::SeqCst), 1, "head: {head}");
        }
    }

    /// Concurrent misses of one manifest share one upstream GET.
    #[tokio::test]
    async fn concurrent_misses_share_one_upstream_fetch() {
        const REPOSITORY: &str = "pull-through-shared";
        let case = FSRegistryTestCase::new();
        let namespace = Namespace::try_new(REPOSITORY).unwrap();
        let (content, _) = create_raw_test_manifest();
        let upstream = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/v2/{REPOSITORY}/manifests/latest")))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_bytes(content.clone())
                    .insert_header(CONTENT_TYPE, IMAGE_MANIFEST_MEDIA_TYPE)
                    .set_delay(StdDuration::from_millis(300)),
            )
            .mount(&upstream)
            .await;
        let repository = pull_through_repository(&upstream, REPOSITORY).await;
        let client = EventActor::default();

        let pulls = (0..8).map(|_| {
            get_manifest(
                case.registry(),
                Some(&repository),
                &[],
                &namespace,
                latest(),
                false,
                &client,
            )
        });
        for pulled in join_all(pulls).await {
            assert_eq!(expect_content(pulled.unwrap()).bytes, content);
        }

        assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
    }

    /// A delete has to know the subject of the manifest, which for one stored before
    /// 1.15 only the body at its digest tells. A fault that read as "none" would drop
    /// the revision and leave its subject's record of it behind.
    #[tokio::test]
    async fn a_blob_fault_aborts_a_digest_delete_instead_of_half_committing() {
        let case = FSRegistryTestCase::new();
        let namespace = &Namespace::try_new("test-repo/delete-fault").unwrap();
        let tag = Tag::try_new("latest").unwrap();

        let (content, media_type) = create_test_manifest(case.registry(), namespace).await;
        let response = put_manifest_direct(
            case.registry(),
            namespace,
            &Reference::Tag(tag.clone()),
            Some(&media_type),
            &content,
        )
        .await
        .unwrap();
        drop_inline_body(&case.metadata_store(), namespace, &response.digest).await;

        let hooked: Arc<dyn ObjectStore> = Arc::new(HookedStore::new(
            case.blob_store().object_store().clone(),
            FailReadsOf {
                key: response.digest.blob_path(),
            },
        ));
        let registry = create_test_registry(
            Arc::new(BlobStore::new(hooked, None)),
            case.metadata_store(),
        );

        registry
            .remove_manifest(
                None,
                None,
                namespace,
                &Reference::Digest(response.digest.clone()),
            )
            .await
            .expect_err("a blob-store fault must abort the delete, not commit a partial cascade");

        let repository = case.registry().repository_for_namespace(namespace).unwrap();
        get_manifest(
            case.registry(),
            Some(repository),
            &[MediaRange::from(media_type)],
            namespace,
            Reference::Tag(tag),
            false,
            &EventActor::default(),
        )
        .await
        .expect("the aborted delete must leave the tag resolvable");
    }

    /// A reclaim whose liveness listing missed the push's pins deletes the bytes
    /// before the push's marker check passes, however long its wave took; the
    /// push must refuse rather than commit a revision naming them.
    #[tokio::test]
    async fn a_push_refuses_references_reclaimed_during_its_pins() {
        let case = FSRegistryTestCase::new();
        let namespace = Namespace::try_new("test-repo/raced").unwrap();
        let tag = Tag::try_new("latest").unwrap();
        let config = br#"{"raced":true}"#;
        let layer = b"raced layer bytes";
        let config_digest = upload_blob(case.registry(), &namespace, config).await;
        let layer_digest = upload_blob(case.registry(), &namespace, layer).await;
        let (content, media_type) =
            manifest_with_references(&config_digest, config.len(), &layer_digest, layer.len());

        let hooked: Arc<dyn ObjectStore> = Arc::new(HookedStore::new(
            case.metadata_store().object_store().clone(),
            ReclaimOnMarkerCheck {
                blobs: case.blob_store().object_store().clone(),
                key: layer_digest.blob_path(),
            },
        ));
        let registry =
            create_test_registry_with(case.blob_store(), metadata_store_over(hooked), false);
        let error = push_tag(
            &registry,
            &namespace,
            tag.as_ref(),
            &media_type,
            &content,
            None,
        )
        .await
        .err();

        assert!(
            matches!(error, Some(Error::ManifestBlobUnknown)),
            "a push whose referenced bytes were reclaimed must be refused, got {error:?}"
        );
        assert!(
            registry
                .metadata_store
                .read_link(&namespace, &LinkKind::Tag(tag))
                .await
                .is_err(),
            "the refused push must not commit its tag"
        );
    }

    /// Deletes one blob as a writer lists the reclamation markers, standing in
    /// for a collector that finished between the writer's pins and its check.
    struct ReclaimOnMarkerCheck {
        blobs: Arc<dyn ObjectStore>,
        key: String,
    }

    #[async_trait::async_trait]
    impl StoreHook for ReclaimOnMarkerCheck {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
            if let StoreOp::List { prefix } = op
                && prefix == GC_ROOT
            {
                self.blobs.delete(&self.key).await?;
            }
            Ok(())
        }
    }

    /// Fails every read of one object, standing in for a backend outage rather than
    /// genuinely absent content.
    struct FailReadsOf {
        key: String,
    }

    #[async_trait::async_trait]
    impl StoreHook for FailReadsOf {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
            match op {
                StoreOp::Get { key } | StoreOp::GetStream { key } if key == self.key => {
                    Err(StorageError::Backend("store is down".to_string()))
                }
                StoreOp::List { prefix } if prefix == self.key => {
                    Err(StorageError::Backend("store is down".to_string()))
                }
                _ => Ok(()),
            }
        }
    }

    /// A storage outage must not reach the client as a deleted image: collapsing
    /// it into `ManifestUnknown` tells clients and CI the tag is gone.
    #[tokio::test]
    async fn a_backend_fault_is_not_reported_as_a_missing_manifest() {
        let case = FSRegistryTestCase::new();
        let namespace = Namespace::try_new("test-repo").unwrap();
        let tag = Tag::try_new("latest").unwrap();

        let inner: Arc<dyn ObjectStore> = case.metadata_store().object_store().clone();
        let hooked: Arc<dyn ObjectStore> = Arc::new(HookedStore::new(
            inner,
            FailReadsOf {
                key: namespace.tag_entry_dir(&tag),
            },
        ));
        let registry = create_test_registry(case.blob_store(), metadata_store_over(hooked));
        let repository = registry.repository_for_namespace(&namespace).unwrap();

        let error = get_manifest(
            &registry,
            Some(repository),
            &[],
            &namespace,
            Reference::Tag(tag),
            false,
            &EventActor::default(),
        )
        .await
        .expect_err("a failing metadata store must not read as a successful lookup");

        assert!(
            !matches!(error, Error::ManifestUnknown),
            "a backend fault must not be reported as a missing manifest, got: {error:?}"
        );
    }

    #[tokio::test]
    async fn test_get_manifest() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let tag = "latest";
            let (content, media_type) = create_test_manifest(registry, namespace).await;

            let response = put_manifest_direct(
                registry,
                namespace,
                &Reference::Tag(Tag::try_new(tag).unwrap()),
                Some(&media_type),
                &content,
            )
            .await
            .unwrap();

            let manifest = get_manifest(
                registry,
                registry.repository_for_namespace(namespace),
                &[MediaRange::from(media_type.clone())],
                namespace,
                Reference::Tag(Tag::try_new(tag).unwrap()),
                false,
                &EventActor::default(),
            )
            .await
            .unwrap();
            let manifest = expect_content(manifest);

            assert_eq!(manifest.bytes, content);
            assert_eq!(manifest.media_type.unwrap(), media_type);
            assert_eq!(manifest.digest, response.digest.clone());

            let manifest = get_manifest(
                registry,
                registry.repository_for_namespace(namespace),
                &[MediaRange::from(media_type.clone())],
                namespace,
                Reference::Digest(response.digest.clone()),
                false,
                &EventActor::default(),
            )
            .await
            .unwrap();
            let manifest = expect_content(manifest);

            assert_eq!(manifest.bytes, content);
            assert_eq!(manifest.media_type.unwrap(), media_type);
            assert_eq!(manifest.digest, response.digest.clone());
        })
        .await;
    }

    #[tokio::test]
    async fn test_head_manifest() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let tag = "latest";
            let (content, media_type) = create_test_manifest(registry, namespace).await;

            let response = put_manifest_direct(
                registry,
                namespace,
                &Reference::Tag(Tag::try_new(tag).unwrap()),
                Some(&media_type),
                &content,
            )
            .await
            .unwrap();
            let pushed_digest = response.digest.clone();

            let manifest = registry
                .handle_head_manifest(
                    None,
                    HeadManifestRequest {
                        namespace: namespace.clone(),
                        reference: Reference::Tag(Tag::try_new(tag).unwrap()),
                        accepted_types: vec![MediaRange::from(media_type.clone())],
                    },
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();

            assert_eq!(
                *response_header(&manifest, &CONTENT_TYPE),
                media_type.as_ref()
            );
            assert_eq!(response_digest(&manifest), pushed_digest);
            assert_eq!(
                *response_header(&manifest, &CONTENT_LENGTH),
                content.len().to_string()
            );

            let manifest = registry
                .handle_head_manifest(
                    None,
                    HeadManifestRequest {
                        namespace: namespace.clone(),
                        reference: Reference::Digest(pushed_digest.clone()),
                        accepted_types: vec![MediaRange::from(media_type.clone())],
                    },
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();

            assert_eq!(
                *response_header(&manifest, &CONTENT_TYPE),
                media_type.as_ref()
            );
            assert_eq!(response_digest(&manifest), pushed_digest);
            assert_eq!(
                *response_header(&manifest, &CONTENT_LENGTH),
                content.len().to_string()
            );
        })
        .await;
    }

    /// Counts the access entries written under one tag's atime directory, so a
    /// stamp is observed even when two land on the same key.
    struct CountAtimeStamps {
        dir: String,
        stamps: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl StoreHook for CountAtimeStamps {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
            if let StoreOp::Put { key, .. } = op
                && key.starts_with(&self.dir)
            {
                self.stamps.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        }
    }

    /// One served request appends exactly one access entry. The redirect probe and
    /// the HEAD metadata read both resolve the same link before the body path does,
    /// so a stamp taken at every link read counted a single pull twice.
    #[tokio::test]
    async fn a_served_request_records_exactly_one_pull() {
        let test_case = FSRegistryTestCase::new();
        let namespace = &Namespace::try_new("pull-count-ns").unwrap();
        let tag_name = Tag::try_new("latest").unwrap();

        let stamps = Arc::new(AtomicUsize::new(0));
        let inner: Arc<dyn ObjectStore> = test_case.metadata_store().object_store().clone();
        let hooked: Arc<dyn ObjectStore> = Arc::new(HookedStore::new(
            inner,
            CountAtimeStamps {
                dir: namespace.tag_atime_entry_dir(&tag_name),
                stamps: stamps.clone(),
            },
        ));
        let registry = create_test_registry_recording_pulls(
            test_case.blob_store(),
            metadata_store_over(hooked),
        );
        let (content, media_type) = create_test_manifest(&registry, namespace).await;
        put_manifest_direct(
            &registry,
            namespace,
            &Reference::Tag(tag_name.clone()),
            Some(&media_type),
            &content,
        )
        .await
        .unwrap();

        // Counting stamps rather than entry keys: two stamps by one client inside
        // the same millisecond share a key by design, so a key count cannot tell
        // one pull from two.
        assert_eq!(stamps.load(Ordering::SeqCst), 0, "a push is not a pull");

        registry
            .handle_get_manifest(
                None,
                GetManifestRequest {
                    namespace: namespace.clone(),
                    reference: Reference::Tag(tag_name.clone()),
                    accepted_types: vec![MediaRange::from(media_type.clone())],
                },
                true,
            )
            .await
            .unwrap()
            .into_response()
            .unwrap();
        assert_eq!(stamps.load(Ordering::SeqCst), 1, "one GET records one pull");

        registry
            .handle_head_manifest(
                None,
                HeadManifestRequest {
                    namespace: namespace.clone(),
                    reference: Reference::Tag(tag_name.clone()),
                    accepted_types: vec![MediaRange::from(media_type)],
                },
            )
            .await
            .unwrap()
            .into_response()
            .unwrap();
        assert_eq!(
            stamps.load(Ordering::SeqCst),
            2,
            "one HEAD records one more pull"
        );
    }

    #[tokio::test]
    async fn test_delete_manifest() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let tag = "latest";
            let (content, media_type) = create_test_manifest(registry, namespace).await;

            let response = put_manifest_direct(
                registry,
                namespace,
                &Reference::Tag(Tag::try_new(tag).unwrap()),
                Some(&media_type),
                &content,
            )
            .await
            .unwrap();

            registry
                .remove_manifest(
                    None,
                    None,
                    namespace,
                    &Reference::Tag(Tag::try_new(tag).unwrap()),
                )
                .await
                .unwrap();

            assert!(
                get_manifest(
                    registry,
                    registry.repository_for_namespace(namespace),
                    &[MediaRange::from(media_type.clone())],
                    namespace,
                    Reference::Tag(Tag::try_new(tag).unwrap()),
                    false,
                    &EventActor::default(),
                )
                .await
                .is_err()
            );

            registry
                .remove_manifest(
                    None,
                    None,
                    namespace,
                    &Reference::Digest(response.digest.clone()),
                )
                .await
                .unwrap();

            assert!(
                get_manifest(
                    registry,
                    registry.repository_for_namespace(namespace),
                    &[MediaRange::from(media_type.clone())],
                    namespace,
                    Reference::Digest(response.digest.clone()),
                    false,
                    &EventActor::default(),
                )
                .await
                .is_err()
            );
        })
        .await;
    }

    /// A digest delete reads the body to find its subject, and the client
    /// chooses the digest, so a layer too large to be a manifest reads as none.
    #[tokio::test]
    async fn a_digest_delete_naming_a_layer_larger_than_a_manifest_is_accepted() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let layer = vec![b'x'; DEFAULT_MAX_MANIFEST_SIZE_BYTES + 1];
            let digest = upload_blob(registry, namespace, &layer).await;

            registry
                .remove_manifest(None, None, namespace, &Reference::Digest(digest))
                .await
                .expect("a blob too large to be a manifest is no manifest to delete");
        })
        .await;
    }

    /// A tag racing a digest delete may survive as an entry pointing at the
    /// deleted revision; the revision-existence probe makes it read as 404 on
    /// every path, and the next push heals it.
    #[tokio::test]
    async fn a_tag_racing_a_digest_delete_reads_as_gone() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();

            let (manifest_content, media_type) = create_test_manifest(registry, namespace).await;
            let digest = put_manifest_direct(
                registry,
                namespace,
                &Reference::Tag(Tag::try_new("latest").unwrap()),
                Some(&media_type),
                &manifest_content,
            )
            .await
            .unwrap()
            .digest;

            let reference = Reference::Digest(digest.clone());
            registry
                .remove_manifest(None, None, namespace, &reference)
                .await
                .unwrap();

            // A racing push lands its tag entry after the delete's tag scan: the
            // entry survives, pointing at the deleted revision.
            let fresh = Tag::try_new("fresh").unwrap();
            registry
                .metadata_store
                .put_tag_entry(namespace, &fresh.clone(), &digest.clone(), None)
                .await
                .unwrap();

            let revision = registry
                .metadata_store
                .read_link(namespace, &LinkKind::Digest(digest.clone()))
                .await;
            assert!(
                matches!(revision, Err(Error::NotFound)),
                "the digest delete must remove the revision record, got: {revision:?}"
            );
            let resolved = get_manifest(
                registry,
                registry.repository_for_namespace(namespace),
                &[MediaRange::from(media_type.clone())],
                namespace,
                Reference::Tag(fresh),
                false,
                &EventActor::default(),
            )
            .await;
            assert!(
                resolved.is_err(),
                "a surviving racing tag must read as gone, not serve the deleted manifest"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn delete_manifest_then_delete_uploaded_blobs() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo/zot-cleanup").unwrap();
            let layer_content = b"zot benchmark layer content";
            let config_content = br#"{"architecture":"amd64","os":"linux"}"#;
            let layer_digest = upload_blob(registry, namespace, layer_content).await;
            let config_digest = upload_blob(registry, namespace, config_content).await;
            let (manifest_content, media_type) = manifest_with_references(
                &config_digest,
                config_content.len(),
                &layer_digest,
                layer_content.len(),
            );

            let response = put_manifest_direct(
                registry,
                namespace,
                &Reference::Tag(Tag::try_new("latest").unwrap()),
                Some(&media_type),
                &manifest_content,
            )
            .await
            .unwrap();
            let manifest_digest = response.digest.clone();

            let manifest_blob_result = registry
                .handle_delete_blob(DeleteBlobRequest {
                    namespace: namespace.clone(),
                    digest: manifest_digest.clone(),
                })
                .await;
            assert!(matches!(manifest_blob_result, Err(Error::BlobReferenced)));

            let layer_result = registry
                .handle_delete_blob(DeleteBlobRequest {
                    namespace: namespace.clone(),
                    digest: layer_digest.clone(),
                })
                .await;
            assert!(matches!(layer_result, Err(Error::BlobReferenced)));

            registry
                .remove_manifest(
                    None,
                    None,
                    namespace,
                    &Reference::Digest(manifest_digest.clone()),
                )
                .await
                .unwrap();

            // The manifest body stays for the collector; only the revision is gone.
            assert!(registry.blob_store.read(&manifest_digest).await.is_ok());
            assert!(
                registry
                    .metadata_store
                    .read_link(namespace, &LinkKind::Digest(manifest_digest.clone()))
                    .await
                    .is_err()
            );
            assert_eq!(
                registry.blob_store.read(&layer_digest).await.unwrap(),
                layer_content
            );
            assert_eq!(
                registry.blob_store.read(&config_digest).await.unwrap(),
                config_content
            );

            registry
                .handle_delete_blob(DeleteBlobRequest {
                    namespace: namespace.clone(),
                    digest: layer_digest.clone(),
                })
                .await
                .unwrap();
            registry
                .handle_delete_blob(DeleteBlobRequest {
                    namespace: namespace.clone(),
                    digest: config_digest.clone(),
                })
                .await
                .unwrap();

            // Ownership revoked; the stale entries and the bytes wait for the collector.
            let ownership = &registry.metadata_store;
            for digest in [&layer_digest, &config_digest] {
                let refs = ownership.read_blob_index_namespace(namespace, digest).await;
                assert!(
                    !refs.is_ok_and(|refs| refs.contains(&LinkKind::Blob(digest.clone()))),
                    "the ownership key must be revoked for {digest}"
                );
            }
        })
        .await;
    }

    #[tokio::test]
    async fn concurrent_same_digest_pushes_keep_upload_ownership() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let layer_content = b"shared zot benchmark layer content";
        let config_content = br#"{"architecture":"amd64","os":"linux"}"#;

        let namespaces = (0..32)
            .map(|index| Namespace::try_new(&format!("test-repo/zot-{index}")).unwrap())
            .collect::<Vec<_>>();

        let pushes = namespaces.iter().map(|namespace| async {
            let layer_digest = upload_blob(registry, namespace, layer_content).await;
            let config_digest = upload_blob(registry, namespace, config_content).await;
            let (manifest_content, media_type) = manifest_with_references(
                &config_digest,
                config_content.len(),
                &layer_digest,
                layer_content.len(),
            );
            let response = put_manifest_direct(
                registry,
                namespace,
                &Reference::Tag(Tag::try_new("latest").unwrap()),
                Some(&media_type),
                &manifest_content,
            )
            .await
            .unwrap();
            (layer_digest, response.digest)
        });

        let digests = join_all(pushes).await;
        let (layer_digest, manifest_digest) = &digests[0];
        let blob_index = registry
            .metadata_store
            .read_blob_index(layer_digest)
            .await
            .unwrap();

        for namespace in namespaces {
            let links = blob_index.get(&namespace).unwrap();
            assert!(links.contains(&LinkKind::Blob(layer_digest.clone())));
            assert!(links.contains(&LinkKind::ReferencedBy(manifest_digest.clone())));
        }

        test_case.cleanup().await;
    }

    #[test]
    fn referenced_digests_cover_the_config_and_layers_of_a_manifest() {
        let config =
            Digest::sha256("1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef")
                .unwrap();
        let layer =
            Digest::sha256("abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890")
                .unwrap();

        let (content, _) = create_raw_test_manifest();
        let manifest = Manifest::from_slice(&content).unwrap();
        assert_eq!(
            referenced_digests(&manifest),
            vec![config.clone(), layer.clone()],
            "the config comes first, then the layers in manifest order"
        );

        let (content, _) = with_subject(create_raw_test_manifest());
        let manifest = Manifest::from_slice(&content).unwrap();
        assert_eq!(
            referenced_digests(&manifest),
            vec![config, layer],
            "the subject is a back-link, not a referenced digest"
        );
    }

    #[tokio::test]
    async fn a_malformed_manifest_is_refused_as_invalid_json() {
        let malformed = b"not json";

        // Parse failure is detected before any blob/metadata store access, so a
        // single backend exercises the full path.
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("test-repo").unwrap();
        let put_err = put_manifest_direct(
            registry,
            namespace,
            &Reference::Tag(Tag::try_new("latest").unwrap()),
            None,
            malformed,
        )
        .await
        .expect_err("expected Err from put_manifest");
        match put_err {
            Error::ManifestInvalid(s) => {
                assert!(
                    s.starts_with("invalid manifest JSON:"),
                    "put_manifest error should start with 'invalid manifest JSON:'; got: {s}"
                );
            }
            other => panic!("expected ManifestInvalid from put_manifest, got {other:?}"),
        }
    }

    /// A body whose `mediaType` contradicts the `Content-Type` it was pushed under
    /// is refused before any store access, as a manifest the client got wrong.
    #[tokio::test]
    async fn put_manifest_media_type_mismatch_returns_manifest_invalid() {
        let (content, _) = create_raw_test_manifest();
        let wrong_type = MediaType::try_new("application/vnd.oci.image.manifest.v1+json").unwrap();
        let test_case = FSRegistryTestCase::new();

        let err = put_manifest_direct(
            test_case.registry(),
            &Namespace::try_new("test-repo").unwrap(),
            &Reference::Tag(Tag::try_new("latest").unwrap()),
            Some(&wrong_type),
            &content,
        )
        .await
        .expect_err("expected error on media type mismatch");
        assert!(
            matches!(err, Error::ManifestInvalid(_)),
            "expected ManifestInvalid for media type mismatch, got: {err:?}"
        );
    }

    #[tokio::test]
    async fn accept_put_manifest_rejects_body_above_limit() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("test-repo").unwrap();
        let body = vec![b' '; DEFAULT_MAX_MANIFEST_SIZE_BYTES + 1];

        let err = registry
            .handle_put_manifest(
                None,
                PutManifestRequest {
                    namespace: namespace.clone(),
                    reference: Reference::Tag(Tag::try_new("latest").unwrap()),
                    content_type: Some(
                        MediaType::try_new("application/vnd.oci.image.manifest.v1+json").unwrap(),
                    ),
                    tags: Vec::new(),
                    source_ts: None,
                },
                Cursor::new(body),
            )
            .await
            .expect_err("expected oversized manifest upload to fail");

        assert!(matches!(
            err,
            Error::ManifestBodyTooLarge {
                limit: DEFAULT_MAX_MANIFEST_SIZE_BYTES
            }
        ));
    }

    #[test]
    fn an_index_references_each_of_its_children() {
        let body = serde_json::to_vec(&json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.index.v1+json",
        "manifests": [
            {
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "digest": "sha256:aaaa0000bbbb1111cccc2222dddd3333eeee4444ffff555500001111aaaabbbb",
                "size": 100,
                "platform": { "architecture": "amd64", "os": "linux" }
            },
            {
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "digest": "sha256:bbbb1111cccc2222dddd3333eeee4444ffff555500001111aaaabbbbccccdddd",
                "size": 200,
                "platform": { "architecture": "arm64", "os": "linux" }
            }
        ]
    }))
    .unwrap();

        let manifest = Manifest::from_slice(&body).expect("index manifest must parse");
        let children: Vec<String> = referenced_digests(&manifest)
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            children,
            [
                "sha256:aaaa0000bbbb1111cccc2222dddd3333eeee4444ffff555500001111aaaabbbb",
                "sha256:bbbb1111cccc2222dddd3333eeee4444ffff555500001111aaaabbbbccccdddd"
            ],
            "an index references each child in manifest order"
        );
    }

    #[tokio::test]
    async fn test_handle_get_manifest() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let tag = "latest";
            let (content, media_type) = create_test_manifest(registry, namespace).await;

            let put_response = put_manifest_direct(
                registry,
                namespace,
                &Reference::Tag(Tag::try_new(tag).unwrap()),
                Some(&media_type),
                &content,
            )
            .await
            .unwrap();

            let response = registry
                .handle_get_manifest(
                    None,
                    GetManifestRequest {
                        namespace: namespace.clone(),
                        reference: Reference::Tag(Tag::try_new(tag).unwrap()),
                        accepted_types: Vec::new(),
                    },
                    true,
                )
                .await
                .unwrap()
                .into_response()
                .unwrap();

            // Inline or redirect, the response names the same manifest and type.
            assert_eq!(response_digest(&response), put_response.digest);
            assert_eq!(
                *response_header(&response, &CONTENT_TYPE),
                media_type.as_ref()
            );
            if response.status() == StatusCode::OK {
                assert_eq!(response_body(response).await, content);
            }
        })
        .await;
    }

    #[tokio::test]
    async fn test_handle_put_manifest() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let tag = "latest";
            let (content, media_type) = create_test_manifest(registry, namespace).await;

            let manifest_stream = Cursor::new(content.clone());
            let response = registry
                .handle_put_manifest(
                    None,
                    PutManifestRequest {
                        namespace: namespace.clone(),
                        reference: Reference::Tag(Tag::try_new(tag).unwrap()),
                        content_type: Some(media_type.clone()),
                        tags: Vec::new(),
                        source_ts: None,
                    },
                    manifest_stream,
                )
                .await
                .expect("put manifest failed")
                .into_response()
                .unwrap();

            assert_eq!(
                *response_header(&response, &LOCATION),
                format!("/v2/{namespace}/manifests/{tag}")
            );

            let repository = registry
                .repository_for_namespace(namespace)
                .expect("get repository failed");
            let stored_manifest = get_manifest(
                registry,
                Some(repository),
                &[MediaRange::from(media_type.clone())],
                namespace,
                Reference::Tag(Tag::try_new(tag).unwrap()),
                false,
                &EventActor::default(),
            )
            .await
            .expect("get manifest failed");
            let stored_manifest = expect_content(stored_manifest);

            assert_eq!(stored_manifest.bytes, content);
            assert_eq!(stored_manifest.media_type.unwrap(), media_type);
            assert_eq!(stored_manifest.digest, response_digest(&response));
        })
        .await;
    }

    #[tokio::test]
    async fn test_delete_manifest_with_many_tags() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo/delete-many-tags").unwrap();
            let (content_a, media_type_a) = create_test_manifest(registry, namespace).await;
            let (content_b, media_type_b) =
                with_subject(create_test_manifest(registry, namespace).await);

            let response_a = put_manifest_direct(
                registry,
                namespace,
                &Reference::Tag(Tag::try_new("tag-0").unwrap()),
                Some(&media_type_a),
                &content_a,
            )
            .await
            .unwrap();

            for i in 1..20 {
                put_manifest_direct(
                    registry,
                    namespace,
                    &Reference::Tag(Tag::try_new(&format!("tag-{i}")).unwrap()),
                    Some(&media_type_a),
                    &content_a,
                )
                .await
                .unwrap();
            }

            for i in 0..20 {
                put_manifest_direct(
                    registry,
                    namespace,
                    &Reference::Tag(Tag::try_new(&format!("other-{i}")).unwrap()),
                    Some(&media_type_b),
                    &content_b,
                )
                .await
                .unwrap();
            }

            registry
                .remove_manifest(
                    None,
                    None,
                    namespace,
                    &Reference::Digest(response_a.digest.clone()),
                )
                .await
                .unwrap();

            let repository = registry.repository_for_namespace(namespace).unwrap();

            for i in 0..20 {
                assert!(
                    get_manifest(
                        registry,
                        Some(repository),
                        &[MediaRange::from(media_type_a.clone())],
                        namespace,
                        Reference::Tag(Tag::try_new(&format!("tag-{i}")).unwrap()),
                        false,
                        &EventActor::default(),
                    )
                    .await
                    .is_err(),
                    "tag-{i} should have been deleted"
                );
            }

            for i in 0..20 {
                assert!(
                    get_manifest(
                        registry,
                        Some(repository),
                        &[MediaRange::from(media_type_b.clone())],
                        namespace,
                        Reference::Tag(Tag::try_new(&format!("other-{i}")).unwrap()),
                        false,
                        &EventActor::default(),
                    )
                    .await
                    .is_ok(),
                    "other-{i} should still exist"
                );
            }

            let tags = registry
                .metadata_store
                .list_tags(namespace, 100, None)
                .await
                .unwrap()
                .items;
            assert_eq!(tags.len(), 20);
        })
        .await;
    }

    #[tokio::test]
    async fn test_put_manifest_stores_media_type() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo/media-type-store").unwrap();
            let tag = "latest";
            let (content, media_type) = create_test_manifest(registry, namespace).await;

            let response = put_manifest_direct(
                registry,
                namespace,
                &Reference::Tag(Tag::try_new(tag).unwrap()),
                Some(&media_type),
                &content,
            )
            .await
            .unwrap();

            let digest_link = LinkKind::Digest(response.digest.clone());
            let link_meta = registry
                .metadata_store
                .read_link(namespace, &digest_link)
                .await
                .unwrap();
            assert_eq!(link_meta.media_type, Some(media_type.clone()));

            // Tag resolution carries no media type: it reads entry key names
            // alone, and the revision record above serves it.
            let tag_link = LinkKind::Tag(Tag::try_new(tag).unwrap());
            let tag_meta = registry
                .metadata_store
                .read_link(namespace, &tag_link)
                .await
                .unwrap();
            assert_eq!(tag_meta.target, response.digest);
            assert_eq!(tag_meta.media_type, None);
        })
        .await;
    }

    #[tokio::test]
    async fn test_put_manifest_without_content_type_stores_manifest_media_type() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo/no-content-type").unwrap();
            let (content, _media_type) = create_test_manifest(registry, namespace).await;

            let response = put_manifest_direct(
                registry,
                namespace,
                &Reference::Tag(Tag::try_new("latest").unwrap()),
                None,
                &content,
            )
            .await
            .unwrap();

            let digest_link = registry
                .metadata_store
                .read_link(namespace, &LinkKind::Digest(response.digest.clone()))
                .await
                .unwrap();

            assert_eq!(
                digest_link.media_type,
                Some(
                    MediaType::try_new("application/vnd.docker.distribution.manifest.v2+json")
                        .unwrap()
                ),
                "Digest link should have media_type from manifest body"
            );
        })
        .await;
    }

    fn fixed_digest() -> Digest {
        "sha256:0000000000000000000000000000000000000000000000000000000000000000"
            .parse()
            .unwrap()
    }

    /// Regression for the cross-store isolation bug: with the blob and metadata
    /// stores on separate backends, a manifest must be stored as a blob in the blob
    /// store, where reads look, and not in the metadata store.
    #[tokio::test]
    async fn manifest_blob_lives_in_blob_store_with_split_backends() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = Namespace::try_new("split-repo").unwrap();

        let (manifest_bytes, media_type) = create_test_manifest(registry, &namespace).await;
        let digest = Digest::sha256_of_bytes(&manifest_bytes);

        put_manifest_direct(
            registry,
            &namespace,
            &Reference::Tag(Tag::try_new("v1").unwrap()),
            Some(&media_type),
            &manifest_bytes,
        )
        .await
        .expect("split-backend manifest push must succeed");

        assert_eq!(
            registry.blob_store.read(&digest).await.unwrap(),
            manifest_bytes,
            "manifest body must be readable from the blob store",
        );
        assert!(
            test_case
                .metadata_store()
                .object_store()
                .get(&digest.blob_path())
                .await
                .is_err(),
            "manifest body must not land in the metadata store",
        );

        registry
            .remove_manifest(None, None, &namespace, &Reference::Digest(digest.clone()))
            .await
            .expect("delete by digest must succeed");
        assert!(
            registry
                .metadata_store
                .read_link(&namespace, &LinkKind::Digest(digest.clone()))
                .await
                .is_err(),
            "the revision must be gone after the delete",
        );
        assert!(
            registry.blob_store.read(&digest).await.is_ok(),
            "the manifest body is the collector's to reclaim",
        );
    }

    // Receiver-side last-writer-wins (LWW)

    /// A client push of `body` as `tag`, with no `?tag=` params.
    async fn push_tag(
        registry: &Registry,
        namespace: &Namespace,
        tag: &str,
        media_type: &MediaType,
        body: &[u8],
        source_ts: Option<DateTime<Utc>>,
    ) -> Result<ManifestWritten, Error> {
        registry
            .handle_put_manifest(
                None,
                PutManifestRequest {
                    namespace: namespace.clone(),
                    reference: Reference::Tag(Tag::try_new(tag).unwrap()),
                    content_type: Some(media_type.clone()),
                    tags: Vec::new(),
                    source_ts,
                },
                Cursor::new(body.to_vec()),
            )
            .await
    }

    async fn seed_tag(
        registry: &Registry,
        namespace: &Namespace,
        tag: &str,
    ) -> (Vec<u8>, MediaType) {
        let (content, media_type) = create_test_manifest(registry, namespace).await;
        push_tag(registry, namespace, tag, &media_type, &content, None)
            .await
            .expect("seed tag push");
        (content, media_type)
    }

    async fn local_created_at(
        registry: &Registry,
        namespace: &Namespace,
        tag: &str,
    ) -> DateTime<Utc> {
        registry
            .metadata_store
            .read_link(namespace, &LinkKind::Tag(Tag::try_new(tag).unwrap()))
            .await
            .expect("read seeded tag link")
            .created_at
            .expect("seeded tag has created_at")
    }

    #[tokio::test]
    async fn accept_put_manifest_stamps_created_at_from_source_ts() {
        // LWW and retention track author time across hops, not the receiver's clock.
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("lww-repo").unwrap();
        let tag = "latest";

        let (content, media_type) = create_test_manifest(registry, namespace).await;
        // Tag state persists its timestamp at millisecond precision (the entry
        // ordinal), so the exact round-trip assertion feeds a ms-precision input.
        let source_ts = (Utc::now() - Duration::hours(3)).trunc_subsecs(3);

        push_tag(
            registry,
            namespace,
            tag,
            &media_type,
            &content,
            Some(source_ts),
        )
        .await
        .expect("replicated push must store");

        assert_eq!(
            local_created_at(registry, namespace, tag).await,
            source_ts,
            "a replicated write must stamp created_at = source_ts (author time)"
        );
    }

    #[tokio::test]
    async fn accept_put_manifest_without_source_ts_stamps_local_clock() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("lww-repo").unwrap();
        let tag = "latest";

        let before = Utc::now();
        let (content, media_type) = create_test_manifest(registry, namespace).await;
        push_tag(registry, namespace, tag, &media_type, &content, None)
            .await
            .expect("client push must store");

        assert!(
            local_created_at(registry, namespace, tag).await >= before,
            "a client write (no source_ts) must stamp the local clock"
        );
    }

    #[tokio::test]
    async fn accept_put_manifest_accepts_lww_newer_source_ts() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("lww-repo").unwrap();
        let tag = "latest";

        let (content, media_type) = seed_tag(registry, namespace, tag).await;
        let created_at = local_created_at(registry, namespace, tag).await;
        let newer = created_at + Duration::seconds(60);

        push_tag(registry, namespace, tag, &media_type, &content, Some(newer))
            .await
            .expect("newer source_ts must win over the older local tag");
    }

    /// Two distinct manifests in `namespace`, returned larger digest first.
    async fn two_manifests_by_digest_order(
        registry: &Registry,
        namespace: &Namespace,
    ) -> ((Vec<u8>, MediaType), (Vec<u8>, MediaType)) {
        let first = create_test_manifest(registry, namespace).await;
        let second = create_second_manifest(registry, namespace).await;

        let first_digest = Digest::sha256_of_bytes(&first.0);
        let second_digest = Digest::sha256_of_bytes(&second.0);
        if first_digest > second_digest {
            (first, second)
        } else {
            (second, first)
        }
    }

    #[tokio::test]
    async fn accept_put_manifest_lww_equal_ts_tie_breaks_on_digest() {
        // Without the digest tie-break an equal-timestamp A<->B pair would swap
        // digests forever; the larger digest must win on every node.
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("lww-repo").unwrap();
        let tag = "latest";

        let ((larger, larger_mt), (smaller, smaller_mt)) =
            two_manifests_by_digest_order(registry, namespace).await;
        let ts = Utc::now() - Duration::hours(1);

        push_tag(registry, namespace, tag, &larger_mt, &larger, Some(ts))
            .await
            .expect("seed the larger-digest manifest");

        let result = push_tag(registry, namespace, tag, &smaller_mt, &smaller, Some(ts))
            .await
            .err();
        assert!(
            matches!(result, Some(Error::ReplicationSuperseded(_))),
            "an equal-timestamp write with a smaller digest must be superseded, got: {result:?}"
        );
    }

    #[tokio::test]
    async fn accept_put_manifest_lww_equal_ts_accepts_larger_digest() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("lww-repo").unwrap();
        let tag = "latest";

        let ((larger, larger_mt), (smaller, smaller_mt)) =
            two_manifests_by_digest_order(registry, namespace).await;
        let larger_digest = Digest::sha256_of_bytes(&larger);
        let ts = Utc::now() - Duration::hours(1);

        push_tag(registry, namespace, tag, &smaller_mt, &smaller, Some(ts))
            .await
            .expect("seed the smaller-digest manifest");

        push_tag(registry, namespace, tag, &larger_mt, &larger, Some(ts))
            .await
            .expect("an equal-timestamp write with a larger digest must win");

        let target = registry
            .metadata_store
            .read_link(namespace, &LinkKind::Tag(Tag::try_new(tag).unwrap()))
            .await
            .expect("tag link after the tie-break")
            .target;
        assert_eq!(
            target, larger_digest,
            "the pair must converge on the larger digest"
        );
    }

    /// The push path's two steps over the digests a manifest references: the
    /// ownership gate, then the per-referrer pin for whatever it allowed.
    async fn policy_push(
        registry: &Registry,
        namespace: &Namespace,
        manifest_digest: &Digest,
        referenced: &[Digest],
        policy: ReferencePolicy,
    ) -> Result<(), Error> {
        let allowed = registry
            .enforce_reference_policy(namespace, referenced.to_vec(), policy)
            .await?;
        let pins: Vec<(Digest, LinkKind)> = allowed
            .into_iter()
            .map(|target| (target, LinkKind::ReferencedBy(manifest_digest.clone())))
            .collect();
        registry
            .metadata_store
            .pin_references(namespace, &pins)
            .await?;
        registry
            .metadata_store
            .put_revision(namespace, manifest_digest, None, None, None)
            .await?;
        Ok(())
    }

    /// A delete or prune can reclaim a referenced blob while a push is in flight.
    /// The gate owns the ownership check, so a strict push whose reference lost
    /// its reference key must be rejected rather than store a manifest whose layer
    /// bytes are gone.
    #[tokio::test]
    async fn store_manifest_strict_rejects_a_reference_whose_grant_was_reclaimed() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let store = test_case.metadata_store();
        let namespace = Namespace::try_new("guard-repo").unwrap();

        let manifest_digest = Digest::sha256_of_bytes(b"guard-manifest");
        let layer_digest = Digest::sha256_of_bytes(b"guard-layer");

        let result = policy_push(
            registry,
            &namespace,
            &manifest_digest,
            slice::from_ref(&layer_digest),
            ReferencePolicy::Strict,
        )
        .await
        .err();
        assert!(
            matches!(result, Some(Error::ManifestBlobUnknown)),
            "a strict reference without a live grant must fail the push, got: {result:?}"
        );
        assert!(
            store
                .read_link(&namespace, &LinkKind::Digest(manifest_digest))
                .await
                .is_err(),
            "the rejected push must not commit any link"
        );
    }

    #[tokio::test]
    async fn store_manifest_strict_accepts_a_reference_with_a_live_grant() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let store = test_case.metadata_store();
        let namespace = Namespace::try_new("guard-repo").unwrap();

        let manifest_digest = Digest::sha256_of_bytes(b"granted-manifest");
        let layer_digest = Digest::sha256_of_bytes(b"granted-layer");
        store
            .grant(&namespace, &layer_digest)
            .await
            .expect("seed the layer's ownership grant");

        policy_push(
            registry,
            &namespace,
            &manifest_digest,
            slice::from_ref(&layer_digest),
            ReferencePolicy::Strict,
        )
        .await
        .expect("a strict push with a live grant must commit");
        let links = store
            .read_blob_index_namespace(&namespace, &layer_digest)
            .await
            .expect("the layer's reference entries must be readable");
        assert!(
            links.contains(&LinkKind::ReferencedBy(manifest_digest)),
            "the per-referrer entry must be written"
        );
    }

    /// A manifest delete leaves its reference keys behind, and the advisory link
    /// file until the collector prunes it. Once that file is pruned the stale keys
    /// alone must not pass the Strict ownership gate, or a push could mint a backed
    /// reference to a layer it never uploaded.
    #[tokio::test]
    async fn store_manifest_strict_rejects_stale_references_of_a_deleted_manifest() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let store = test_case.metadata_store();
        let namespace = Namespace::try_new("stale-guard-repo").unwrap();

        let layer_digest = Digest::sha256_of_bytes(b"stale-guard-layer");
        let referenced = [layer_digest.clone()];

        let first = Digest::sha256_of_bytes(b"stale-guard-first");
        policy_push(
            registry,
            &namespace,
            &first,
            &referenced,
            ReferencePolicy::Trusted,
        )
        .await
        .expect("seed the first manifest");

        // While the first manifest lives its entry backs the reference, so the
        // same push passes the Strict gate.
        let second = Digest::sha256_of_bytes(b"stale-guard-second");
        policy_push(
            registry,
            &namespace,
            &second,
            &referenced,
            ReferencePolicy::Strict,
        )
        .await
        .expect("a Strict push backed by a live reference must commit");

        // Both manifests go; their per-referrer keys on the layer stay behind
        // for the collector's slower age-out.
        for manifest in [&first, &second] {
            drop_links(&store, &namespace, &[LinkKind::Digest((*manifest).clone())])
                .await
                .expect("delete the manifest");
        }

        let stale = store
            .read_blob_index_namespace(&namespace, &layer_digest)
            .await
            .expect("the stale reference keys must still exist");
        assert!(
            stale.contains(&LinkKind::ReferencedBy(first.clone())),
            "the deleted manifest's reference key is the collector's to prune, got: {stale:?}"
        );

        let third = Digest::sha256_of_bytes(b"stale-guard-third");
        let result = policy_push(
            registry,
            &namespace,
            &third,
            &referenced,
            ReferencePolicy::Strict,
        )
        .await
        .err();
        assert!(
            matches!(result, Some(Error::ManifestBlobUnknown)),
            "stale reference keys must not pass the Strict ownership gate, got: {result:?}"
        );
        assert!(
            store
                .read_link(&namespace, &LinkKind::Digest(third))
                .await
                .is_err(),
            "the rejected push must not commit any link"
        );
    }

    /// A Trusted (pull-through) push references content whose grants may not exist
    /// yet, so it must keep creating first grants on an absent shard.
    #[tokio::test]
    async fn store_manifest_trusted_creates_first_grant_without_prior_entry() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let store = test_case.metadata_store();
        let namespace = Namespace::try_new("guard-repo").unwrap();

        let manifest_digest = Digest::sha256_of_bytes(b"trusted-manifest");
        let layer_digest = Digest::sha256_of_bytes(b"trusted-layer");

        policy_push(
            registry,
            &namespace,
            &manifest_digest,
            slice::from_ref(&layer_digest),
            ReferencePolicy::Trusted,
        )
        .await
        .expect("a trusted push must commit without a prior grant");
        let links = store
            .read_blob_index_namespace(&namespace, &layer_digest)
            .await
            .expect("the layer's reference entries must be readable");
        assert!(
            links.contains(&LinkKind::ReferencedBy(manifest_digest)),
            "the per-referrer entry must be written"
        );
    }

    /// An upstream manifest naming a private namespace's blob must not hand the
    /// pull-through namespace read access to the stored bytes.
    #[tokio::test]
    async fn store_manifest_trusted_withholds_the_link_to_bytes_it_cannot_read() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let store = test_case.metadata_store();
        let private = Namespace::try_new("secret/app").unwrap();
        let cache = Namespace::try_new("cache/app").unwrap();

        let layer_digest = upload_blob(registry, &private, b"private-layer").await;
        policy_push(
            registry,
            &cache,
            &Digest::sha256_of_bytes(b"upstream-manifest"),
            slice::from_ref(&layer_digest),
            ReferencePolicy::Trusted,
        )
        .await
        .expect("a trusted push must commit");
        assert!(
            !store.can_read(&cache, &layer_digest).await.unwrap(),
            "the cache fill must not grant read access to another namespace's bytes"
        );
    }

    #[tokio::test]
    async fn accept_put_manifest_accepts_lww_when_local_absent() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("lww-repo").unwrap();
        let tag = "fresh";

        let (content, media_type) = create_test_manifest(registry, namespace).await;
        let very_old = Utc::now() - Duration::days(3650);

        push_tag(
            registry,
            namespace,
            tag,
            &media_type,
            &content,
            Some(very_old),
        )
        .await
        .expect("absent local tag must accept any source_ts");
    }

    #[tokio::test]
    async fn accept_put_manifest_digest_reference_skips_lww() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("lww-repo").unwrap();

        let (content, media_type) = create_test_manifest(registry, namespace).await;
        let digest = Digest::sha256_of_bytes(&content);
        let very_old = Utc::now() - Duration::days(3650);

        registry
            .handle_put_manifest(
                None,
                PutManifestRequest {
                    namespace: namespace.clone(),
                    reference: Reference::Digest(digest),
                    content_type: Some(media_type),
                    tags: Vec::new(),
                    source_ts: Some(very_old),
                },
                Cursor::new(content),
            )
            .await
            .expect("digest reference must skip LWW");
    }

    #[tokio::test]
    async fn delete_manifest_rejects_lww_older_source_ts() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("lww-repo").unwrap();
        let tag = "latest";

        seed_tag(registry, namespace, tag).await;
        let created_at = local_created_at(registry, namespace, tag).await;
        let older = created_at - Duration::seconds(60);

        let result = registry
            .remove_manifest(
                None,
                Some(older),
                namespace,
                &Reference::Tag(Tag::try_new(tag).unwrap()),
            )
            .await
            .err();

        assert!(
            matches!(result, Some(Error::ReplicationSuperseded(_))),
            "older source_ts delete must be superseded, got: {result:?}"
        );

        registry
            .metadata_store
            .read_link(namespace, &LinkKind::Tag(Tag::try_new(tag).unwrap()))
            .await
            .expect("tag must survive a superseded delete");
    }

    #[tokio::test]
    async fn delete_manifest_accepts_lww_newer_source_ts() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("lww-repo").unwrap();
        let tag = "latest";

        seed_tag(registry, namespace, tag).await;
        let created_at = local_created_at(registry, namespace, tag).await;
        let newer = created_at + Duration::seconds(60);

        registry
            .remove_manifest(
                None,
                Some(newer),
                namespace,
                &Reference::Tag(Tag::try_new(tag).unwrap()),
            )
            .await
            .expect("newer source_ts delete must win");

        let result = registry
            .metadata_store
            .read_link(namespace, &LinkKind::Tag(Tag::try_new(tag).unwrap()))
            .await;
        assert!(
            matches!(result, Err(Error::NotFound)),
            "tag must be gone after an accepted delete, got: {result:?}"
        );
    }

    /// CI re-pushing an unchanged image must refresh the tag's timestamp, or
    /// time-based retention deletes the tag it just pushed. A replicated
    /// re-push carries its author's time, as any replicated write does.
    #[tokio::test]
    async fn same_digest_re_push_refreshes_created_at() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("lww-repo").unwrap();
        let tag = "latest";

        let (content, media_type) = seed_tag(registry, namespace, tag).await;
        let seeded = local_created_at(registry, namespace, tag).await;

        push_tag(registry, namespace, tag, &media_type, &content, None)
            .await
            .expect("local re-push of the same digest");
        let refreshed = local_created_at(registry, namespace, tag).await;
        assert!(
            refreshed > seeded,
            "a local re-push must refresh the tag's created_at"
        );

        let authored = refreshed + Duration::seconds(1);
        push_tag(
            registry,
            namespace,
            tag,
            &media_type,
            &content,
            Some(authored),
        )
        .await
        .expect("newer replicated re-push of the same digest");
        assert_eq!(local_created_at(registry, namespace, tag).await, authored);
    }

    /// Records the most blob HEADs ever in flight at once.
    struct PeakHeads {
        in_flight: AtomicUsize,
        peak: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl StoreHook for PeakHeads {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
            if matches!(op, StoreOp::Head { .. }) {
                let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                self.peak.fetch_max(now, Ordering::SeqCst);
                yield_now().await;
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
            }
            Ok(())
        }
    }

    /// A push re-checks the bytes of what it references in a bounded wave, not
    /// one HEAD per reference at once.
    #[tokio::test]
    async fn a_push_rechecks_its_references_in_a_bounded_wave() {
        let case = FSRegistryTestCase::new();
        let namespace = Namespace::try_new("test-repo/wide").unwrap();
        let mut blobs = Vec::new();
        for i in 0..4 * REFERENCE_CHECK_CONCURRENCY {
            let content = format!("blob {i}");
            let digest = upload_blob(case.registry(), &namespace, content.as_bytes()).await;
            blobs.push(json!({
                "mediaType": LAYER_MEDIA_TYPE,
                "digest": digest,
                "size": content.len()
            }));
        }
        let manifest = serde_json::to_vec(&json!({
            "schemaVersion": 2,
            "mediaType": IMAGE_MANIFEST_MEDIA_TYPE,
            "config": blobs[0],
            "layers": blobs[1..],
        }))
        .unwrap();

        let peak = Arc::new(AtomicUsize::new(0));
        let hooked: Arc<dyn ObjectStore> = Arc::new(HookedStore::new(
            case.blob_store().object_store().clone(),
            PeakHeads {
                in_flight: AtomicUsize::new(0),
                peak: peak.clone(),
            },
        ));
        let registry = create_test_registry(
            Arc::new(BlobStore::new(hooked, None)),
            case.metadata_store(),
        );
        push_tag(
            &registry,
            &namespace,
            "latest",
            &MediaType::try_new(IMAGE_MANIFEST_MEDIA_TYPE).unwrap(),
            &manifest,
            None,
        )
        .await
        .unwrap();

        assert_eq!(peak.load(Ordering::SeqCst), REFERENCE_CHECK_CONCURRENCY);
    }

    #[tokio::test]
    async fn replicated_delete_not_superseded_by_a_timestamp_less_tag_entry() {
        // A tag entry carrying the never-wins ordinal (no author timestamp) must
        // never win LWW; a synthesised now() would re-stamp fresher on every read
        // and block every replicated write to the tag forever.
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("legacy-repo").unwrap();
        let link = LinkKind::Tag(Tag::try_new("latest").unwrap());

        let legacy_digest = Digest::sha256_of_bytes(b"legacy-manifest");
        registry
            .metadata_store
            .object_store()
            .put(
                &format!(
                    "{}/{:016x}.set.{}.{}",
                    namespace.tag_entry_dir(&Tag::try_new("latest").unwrap()),
                    u64::MAX,
                    legacy_digest.algorithm(),
                    legacy_digest.hash()
                ),
                Bytes::from_static(b"{}"),
            )
            .await
            .unwrap();

        let seeded = registry
            .metadata_store
            .read_link(namespace, &link)
            .await
            .expect("the seeded entry must resolve before the delete");
        assert_eq!(seeded.target, legacy_digest);
        assert!(
            seeded.created_at.is_none(),
            "the never-wins ordinal must decode to no author timestamp"
        );

        let ancient = DateTime::from_timestamp(0, 0).unwrap();
        registry
            .remove_manifest(
                None,
                Some(ancient),
                namespace,
                &Reference::Tag(Tag::try_new("latest").unwrap()),
            )
            .await
            .expect("a legacy tag (no created_at) must never supersede a replicated write");

        let result = registry.metadata_store.read_link(namespace, &link).await;
        assert!(
            matches!(result, Err(Error::NotFound)),
            "the timestamp-less tag must be gone after the non-superseded delete, got: {result:?}"
        );
    }

    #[tokio::test]
    async fn delete_manifest_digest_rejects_lww_when_pointing_tag_newer() {
        // The cascade must not drop a tag re-pointed after the delete was
        // authored, nor the revision it still references.
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("lww-repo").unwrap();
        let tag = "latest";

        let (content, _) = seed_tag(registry, namespace, tag).await;
        let digest = Digest::sha256_of_bytes(&content);
        let older = local_created_at(registry, namespace, tag).await - Duration::seconds(60);

        let result = registry
            .remove_manifest(
                None,
                Some(older),
                namespace,
                &Reference::Digest(digest.clone()),
            )
            .await
            .err();

        assert!(
            matches!(result, Some(Error::ReplicationSuperseded(_))),
            "digest delete older than a pointing tag must be superseded, got: {result:?}"
        );

        registry
            .metadata_store
            .read_link(namespace, &LinkKind::Tag(Tag::try_new(tag).unwrap()))
            .await
            .expect("pointing tag must survive a superseded digest delete");
        registry
            .metadata_store
            .read_link(namespace, &LinkKind::Digest(digest))
            .await
            .expect("revision must survive a superseded digest delete");
    }

    #[tokio::test]
    async fn delete_manifest_digest_accepts_lww_when_newer_than_pointing_tags() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = &Namespace::try_new("lww-repo").unwrap();
        let tag = "latest";

        let (content, _) = seed_tag(registry, namespace, tag).await;
        let digest = Digest::sha256_of_bytes(&content);
        let newer = local_created_at(registry, namespace, tag).await + Duration::seconds(60);

        registry
            .remove_manifest(None, Some(newer), namespace, &Reference::Digest(digest))
            .await
            .expect("digest delete newer than every pointing tag must win");

        let tag_result = registry
            .metadata_store
            .read_link(namespace, &LinkKind::Tag(Tag::try_new(tag).unwrap()))
            .await;
        assert!(
            matches!(tag_result, Err(Error::NotFound)),
            "pointing tag must be removed by an accepted digest delete, got: {tag_result:?}"
        );
    }

    #[tokio::test]
    async fn replication_superseded_maps_to_distinct_oci_code() {
        let superseded: ServerError = Error::ReplicationSuperseded("newer".to_string()).into();
        let conflict: ServerError = Error::Conflict("immutable".to_string()).into();

        // Both are 409, but the OCI codes differ so the sender can disambiguate.
        assert_eq!(superseded.status_code(), StatusCode::CONFLICT);
        assert_eq!(conflict.status_code(), StatusCode::CONFLICT);

        let superseded_json = serde_json::to_value(superseded.error_body(None)).unwrap();
        let conflict_json = serde_json::to_value(conflict.error_body(None)).unwrap();
        assert_eq!(
            superseded_json["errors"][0]["code"],
            REPLICATION_SUPERSEDED_CODE
        );
        assert_eq!(conflict_json["errors"][0]["code"], "DENIED");
        assert_ne!(
            superseded_json["errors"][0]["code"],
            conflict_json["errors"][0]["code"]
        );
    }

    mod noop_suppression_tests {
        //! No-op suppression (loop prevention): an inbound manifest write that does
        //! not change local state must not be re-dispatched. The harness shares one
        //! object store and spawns no drain, so enqueued jobs persist for counting.

        use std::io::Cursor;
        use std::sync::Arc;

        use chrono::{Duration, Utc};
        use tempfile::TempDir;

        use angos_oci::request::PutManifestRequest;
        use angos_oci::{Digest, Namespace, Reference, Tag};

        use crate::jobs::Queue;
        use crate::jobs::store::{ClaimMode, JobStore};
        use crate::registry::manifest::tests::{
            create_second_manifest, create_test_manifest, push_tag,
        };
        use crate::registry::metadata_store::LinkKind;
        use crate::registry::test_utils::{
            FsTestStack, downstream_client, drop_links, fs_test_stack, repository_with_downstream,
            single_repo_resolver, sole_pending_payload,
        };
        use crate::registry::{Registry, RegistryConfig};
        use crate::replication::REPLICATION_DELETE_MANIFEST_KIND;

        const REPO: &str = "nginx";
        const NAMESPACE: &str = "nginx";

        /// A `Registry` sharing one FS object store with a caller-held `JobStore`,
        /// carrying one event+reconcile downstream so `dispatch_replication` enqueues.
        fn build_registry() -> (Arc<Registry>, Arc<JobStore>, TempDir) {
            let FsTestStack {
                dir,
                metadata_store,
                blob_store,
            } = fs_test_stack();
            let resolver = single_repo_resolver(
                REPO,
                repository_with_downstream(REPO, downstream_client("https://unused.test")),
            );

            let job_store: Arc<JobStore> =
                Arc::new(JobStore::new(&metadata_store, "test", ClaimMode::Atomic));

            let config = RegistryConfig::new(job_store.clone());
            let registry = Registry::new(blob_store, metadata_store, resolver, config);
            (registry, job_store, dir)
        }

        async fn pending(job_store: &JobStore) -> u64 {
            job_store
                .count_pending(Queue::Replication, 0)
                .await
                .unwrap()
        }

        /// Drains one pending replication job, clearing its `lock_key` dedup index.
        /// Pending pushes for the same tag coalesce on that index, so draining
        /// isolates the dispatch gate under test from the queue's coalescing.
        async fn drain_one(job_store: &JobStore) {
            let claimed = job_store
                .claim_one(Queue::Replication)
                .await
                .unwrap()
                .claimed
                .expect("expected one claimable job");
            job_store.complete(claimed).await.unwrap();
        }

        #[tokio::test]
        async fn tagged_push_dispatches_only_when_tag_moves() {
            let (registry, job_store, _dir) = build_registry();
            let namespace = Namespace::try_new(NAMESPACE).unwrap();
            let tag = "latest";

            let (content_a, media_type) = create_test_manifest(&registry, &namespace).await;

            push_tag(&registry, &namespace, tag, &media_type, &content_a, None)
                .await
                .expect("first tag push");
            assert_eq!(
                pending(&job_store).await,
                1,
                "a first tag push (tag absent) must enqueue one job"
            );

            // Drain so dedup coalescing cannot mask the gate.
            drain_one(&job_store).await;
            assert_eq!(pending(&job_store).await, 0, "queue drained");

            // A local re-push refreshes the tag's timestamp, which must replicate.
            push_tag(&registry, &namespace, tag, &media_type, &content_a, None)
                .await
                .expect("re-push same tag->digest");
            assert_eq!(pending(&job_store).await, 1);
            drain_one(&job_store).await;

            // With the queue empty the gate itself, not the dedup index, must
            // suppress a replay of the tag at its own time. This per-node drop is
            // what terminates mesh cycles without origin tracking.
            let created_at = registry
                .metadata_store
                .read_link(&namespace, &LinkKind::Tag(Tag::try_new(tag).unwrap()))
                .await
                .unwrap()
                .created_at;
            push_tag(
                &registry,
                &namespace,
                tag,
                &media_type,
                &content_a,
                created_at,
            )
            .await
            .expect("replay same tag->digest");
            assert_eq!(
                pending(&job_store).await,
                0,
                "replaying the same tag->digest must enqueue nothing (no-op replay)"
            );

            let (content_b, media_type_b) = create_second_manifest(&registry, &namespace).await;
            push_tag(&registry, &namespace, tag, &media_type_b, &content_b, None)
                .await
                .expect("move tag to a new digest");
            assert_eq!(
                pending(&job_store).await,
                1,
                "moving the tag to a new digest must enqueue a job"
            );
        }

        /// An A<->B digest bounce must not loop: re-pushing an already-present
        /// revision is not re-dispatched.
        #[tokio::test]
        async fn digest_push_dispatches_only_when_revision_is_new() {
            let (registry, job_store, _dir) = build_registry();
            let namespace = Namespace::try_new(NAMESPACE).unwrap();

            let (content, media_type) = create_test_manifest(&registry, &namespace).await;
            let digest = Digest::sha256_of_bytes(&content);

            registry
                .handle_put_manifest(
                    None,
                    PutManifestRequest {
                        namespace: namespace.clone(),
                        reference: Reference::Digest(digest.clone()),
                        content_type: Some(media_type.clone()),
                        tags: Vec::new(),
                        source_ts: None,
                    },
                    Cursor::new(content.clone()),
                )
                .await
                .expect("first digest push");
            assert_eq!(
                pending(&job_store).await,
                1,
                "a first-time digest push must enqueue one job"
            );

            // Drain so dedup coalescing cannot mask the gate.
            drain_one(&job_store).await;
            assert_eq!(pending(&job_store).await, 0, "queue drained");

            // With the queue empty a broken gate would freshly enqueue, so pending
            // staying 0 proves the gate, not the dedup index, suppressed the replay.
            registry
                .handle_put_manifest(
                    None,
                    PutManifestRequest {
                        namespace: namespace.clone(),
                        reference: Reference::Digest(digest),
                        content_type: Some(media_type),
                        tags: Vec::new(),
                        source_ts: None,
                    },
                    Cursor::new(content),
                )
                .await
                .expect("re-push same revision");
            assert_eq!(
                pending(&job_store).await,
                0,
                "re-pushing an already-present revision must enqueue nothing \
             (the gate, not the dedup index, suppresses it)"
            );
        }

        /// A by-digest push that adds a new `?tag=` to an already-present digest must
        /// still dispatch so the new tag link replicates, even though the digest itself
        /// did not change; replaying the same tag is a converged no-op.
        #[tokio::test]
        async fn digest_push_with_new_tag_dispatches_when_tag_is_added() {
            let (registry, job_store, _dir) = build_registry();
            let namespace = Namespace::try_new(NAMESPACE).unwrap();
            let tag = "extra";

            let (content, media_type) = create_test_manifest(&registry, &namespace).await;
            let digest = Digest::sha256_of_bytes(&content);

            registry
                .handle_put_manifest(
                    None,
                    PutManifestRequest {
                        namespace: namespace.clone(),
                        reference: Reference::Digest(digest.clone()),
                        content_type: Some(media_type.clone()),
                        tags: Vec::new(),
                        source_ts: None,
                    },
                    Cursor::new(content.clone()),
                )
                .await
                .expect("first digest push");
            assert_eq!(
                pending(&job_store).await,
                1,
                "a first-time digest push must enqueue one job"
            );

            // Drain so dedup coalescing cannot mask the gate.
            drain_one(&job_store).await;
            assert_eq!(pending(&job_store).await, 0, "queue drained");

            // The digest is already present, so only the new tag link changed; the
            // gate must still dispatch so that tag replicates. The OR-gate re-dispatches
            // the unchanged digest push once alongside the changed tag, so two jobs land.
            registry
                .handle_put_manifest(
                    None,
                    PutManifestRequest {
                        namespace: namespace.clone(),
                        reference: Reference::Digest(digest.clone()),
                        content_type: Some(media_type.clone()),
                        tags: vec![Tag::try_new(tag).unwrap()],
                        source_ts: None,
                    },
                    Cursor::new(content.clone()),
                )
                .await
                .expect("re-push present digest with a new tag");
            assert_eq!(
                pending(&job_store).await,
                2,
                "adding a new tag to a present digest must enqueue the tag push \
             plus the re-dispatched digest push"
            );

            // Drain both so dedup coalescing cannot mask the gate on the converged push.
            drain_one(&job_store).await;
            drain_one(&job_store).await;
            assert_eq!(pending(&job_store).await, 0, "queue drained");

            // Replaying both at the tag's own time changes nothing.
            let created_at = registry
                .metadata_store
                .read_link(&namespace, &LinkKind::Tag(Tag::try_new(tag).unwrap()))
                .await
                .unwrap()
                .created_at;
            registry
                .handle_put_manifest(
                    None,
                    PutManifestRequest {
                        namespace: namespace.clone(),
                        reference: Reference::Digest(digest),
                        content_type: Some(media_type),
                        tags: vec![Tag::try_new(tag).unwrap()],
                        source_ts: created_at,
                    },
                    Cursor::new(content),
                )
                .await
                .expect("replay present digest with the same present tag");
            assert_eq!(
                pending(&job_store).await,
                0,
                "replaying an already-present tag must enqueue nothing"
            );
        }

        #[tokio::test]
        async fn tag_delete_dispatches_only_when_something_was_removed() {
            let (registry, job_store, _dir) = build_registry();
            let namespace = Namespace::try_new(NAMESPACE).unwrap();
            let tag = "latest";

            let (content, media_type) = create_test_manifest(&registry, &namespace).await;
            push_tag(&registry, &namespace, tag, &media_type, &content, None)
                .await
                .expect("seed tag push");
            let baseline = pending(&job_store).await;

            registry
                .remove_manifest(
                    None,
                    None,
                    &namespace,
                    &Reference::Tag(Tag::try_new(tag).unwrap()),
                )
                .await
                .expect("delete existing tag");
            assert_eq!(
                pending(&job_store).await,
                baseline + 1,
                "deleting an existing tag must enqueue one delete job"
            );

            let after_delete = pending(&job_store).await;
            let _ = registry
                .remove_manifest(
                    None,
                    None,
                    &namespace,
                    &Reference::Tag(Tag::try_new("does-not-exist").unwrap()),
                )
                .await;
            assert_eq!(
                pending(&job_store).await,
                after_delete,
                "deleting an absent tag must enqueue nothing (no-op delete)"
            );
        }

        /// The second delete must get its own job rather than coalescing into the
        /// still-pending first. A delete cannot re-derive its timestamp at execute
        /// time (the link is gone), so a coalesced older job would ship a stale
        /// `source_ts` and lose receiver-side LWW against the in-between re-push.
        #[tokio::test]
        async fn second_delete_after_repush_enqueues_its_own_job() {
            let (registry, job_store, _dir) = build_registry();
            let namespace = Namespace::try_new(NAMESPACE).unwrap();
            let tag = "latest";

            let (content, media_type) = create_test_manifest(&registry, &namespace).await;
            push_tag(&registry, &namespace, tag, &media_type, &content, None)
                .await
                .expect("seed tag push");
            drain_one(&job_store).await;
            assert_eq!(pending(&job_store).await, 0, "queue drained");

            // First delete, deliberately left pending.
            registry
                .remove_manifest(
                    None,
                    None,
                    &namespace,
                    &Reference::Tag(Tag::try_new(tag).unwrap()),
                )
                .await
                .expect("first delete");
            assert_eq!(
                pending(&job_store).await,
                1,
                "the first delete must enqueue one job"
            );

            push_tag(&registry, &namespace, tag, &media_type, &content, None)
                .await
                .expect("re-push tag");
            assert_eq!(
                pending(&job_store).await,
                2,
                "re-creating the tag must enqueue one push job"
            );

            registry
                .remove_manifest(
                    None,
                    None,
                    &namespace,
                    &Reference::Tag(Tag::try_new(tag).unwrap()),
                )
                .await
                .expect("second delete");
            assert_eq!(
                pending(&job_store).await,
                3,
                "the second delete must enqueue its own job (per-event lock key), \
             not coalesce into the pending older delete"
            );
        }

        /// An inbound replicated delete must re-dispatch with its author
        /// timestamp verbatim. A re-stamped `now()` would let the bounced delete
        /// win LWW over a recreate authored between the original delete and the
        /// bounce, destroying the acknowledged recreate on every node.
        #[tokio::test]
        async fn replicated_delete_redispatches_author_source_ts_verbatim() {
            let (registry, job_store, _dir) = build_registry();
            let namespace = Namespace::try_new(NAMESPACE).unwrap();
            let tag = "latest";

            // Seed via a replicated push so the tag's created_at predates the delete.
            let (content, media_type) = create_test_manifest(&registry, &namespace).await;
            let push_ts = Utc::now() - Duration::hours(2);
            push_tag(
                &registry,
                &namespace,
                tag,
                &media_type,
                &content,
                Some(push_ts),
            )
            .await
            .expect("seed replicated tag push");
            drain_one(&job_store).await;

            let delete_ts = Utc::now() - Duration::hours(1);
            registry
                .remove_manifest(
                    None,
                    Some(delete_ts),
                    &namespace,
                    &Reference::Tag(Tag::try_new(tag).unwrap()),
                )
                .await
                .expect("replicated delete newer than the tag must proceed");

            let payload = sole_pending_payload(&job_store).await;
            assert_eq!(payload.kind(), REPLICATION_DELETE_MANIFEST_KIND);
            assert_eq!(
                payload.target().source_ts,
                Some(delete_ts),
                "the delete job must carry the author timestamp verbatim, \
             not a re-stamped now()"
            );
        }

        /// The suppression gate must key on the cascade tags, not the revision
        /// link alone.
        #[tokio::test]
        async fn digest_delete_dispatches_when_only_cascade_tags_remain() {
            let (registry, job_store, _dir) = build_registry();
            let namespace = Namespace::try_new(NAMESPACE).unwrap();

            let (content, media_type) = create_test_manifest(&registry, &namespace).await;
            let digest = Digest::sha256_of_bytes(&content);
            push_tag(&registry, &namespace, "latest", &media_type, &content, None)
                .await
                .expect("seed tag push");
            drain_one(&job_store).await;

            // Drop only the revision link, leaving the tag pointing at it.
            drop_links(
                &registry.metadata_store,
                &namespace,
                &[LinkKind::Digest(digest.clone())],
            )
            .await
            .expect("drop the revision link");

            let baseline = pending(&job_store).await;
            registry
                .remove_manifest(None, None, &namespace, &Reference::Digest(digest))
                .await
                .expect("digest delete");
            assert_eq!(
                pending(&job_store).await,
                baseline + 1,
                "a digest delete that drops only cascade tag links must enqueue a replication delete"
            );
        }

        /// The digest bounce-back that terminates a delete cycle: a converged node
        /// (revision gone, no pointing tags) stops re-dispatching the delete.
        #[tokio::test]
        async fn digest_delete_suppressed_once_converged() {
            let (registry, job_store, _dir) = build_registry();
            let namespace = Namespace::try_new(NAMESPACE).unwrap();

            let (content, media_type) = create_test_manifest(&registry, &namespace).await;
            let digest = Digest::sha256_of_bytes(&content);
            push_tag(&registry, &namespace, "latest", &media_type, &content, None)
                .await
                .expect("seed tag push");
            drain_one(&job_store).await;

            let baseline = pending(&job_store).await;
            registry
                .remove_manifest(None, None, &namespace, &Reference::Digest(digest.clone()))
                .await
                .expect("delete existing revision");
            assert_eq!(
                pending(&job_store).await,
                baseline + 1,
                "deleting an existing revision must enqueue one delete job"
            );
            drain_one(&job_store).await;

            // With the queue empty a broken gate would freshly enqueue; staying at
            // `after` proves the gate suppressed it.
            let after = pending(&job_store).await;
            let _ = registry
                .remove_manifest(None, None, &namespace, &Reference::Digest(digest))
                .await;
            assert_eq!(
                pending(&job_store).await,
                after,
                "a converged digest delete (revision gone, no pointing tags) must enqueue nothing"
            );
        }
    }

    mod dispatch_replication_tests {
        use std::sync::Arc;

        use regex::Regex;
        use tempfile::TempDir;

        use angos_oci::{Digest, Namespace, Reference, Tag};

        use crate::jobs::Queue;
        use crate::jobs::store::{ClaimMode, JobStore};
        use crate::metrics_provider::initialize_metrics;
        use crate::registry::manifest::tests::{
            DispatchTarget, MISSING_SUBJECT_DIGEST, create_test_manifest, with_subject,
        };
        use crate::registry::test_utils::{
            FsTestStack, downstream_client, fs_test_stack, put_manifest_direct,
            repository_with_replication, single_repo_resolver, sole_pending_payload,
            test_downstream,
        };
        use crate::registry::{Registry, RegistryConfig, Repository};
        use crate::replication::{
            REPLICATION_PUSH_MANIFEST_KIND, ReplicationDownstream, ReplicationJob, ReplicationMode,
        };

        const REPO: &str = "nginx";
        const NAMESPACE: &str = "nginx";
        const DOWNSTREAM: &str = "eu-region";
        const SAMPLE_DIGEST: &str =
            "sha256:1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef";

        fn downstream_with(
            name: &str,
            mode: ReplicationMode,
            namespace_filter: Vec<Regex>,
        ) -> ReplicationDownstream {
            ReplicationDownstream {
                mode,
                namespace_filter,
                ..test_downstream(name.to_string(), downstream_client("https://unused.test"))
            }
        }

        fn repository_with(mode: ReplicationMode, namespace_filter: Vec<Regex>) -> Repository {
            repository_with_replication(
                REPO,
                vec![downstream_with(DOWNSTREAM, mode, namespace_filter)],
            )
        }

        /// A `Registry` whose job store is caller-held so the test can count
        /// pending jobs.
        fn build_registry_with(repository: Repository) -> (Arc<Registry>, Arc<JobStore>, TempDir) {
            let FsTestStack {
                dir,
                metadata_store,
                blob_store,
            } = fs_test_stack();
            let resolver = single_repo_resolver(REPO, repository);

            // No drain spawned: the bare JobStore only persists envelopes; these tests assert enqueue only.
            let job_store: Arc<JobStore> =
                Arc::new(JobStore::new(&metadata_store, "test", ClaimMode::Atomic));

            let config = RegistryConfig::new(job_store.clone());
            let registry = Registry::new(blob_store, metadata_store, resolver, config);

            (registry, job_store, dir)
        }

        /// [`build_registry_with`] with one `event+reconcile` downstream.
        fn build_registry() -> (Arc<Registry>, Arc<JobStore>, TempDir) {
            build_registry_with(repository_with(ReplicationMode::EventReconcile, Vec::new()))
        }

        /// Dispatches a push of `SAMPLE_DIGEST` as `v1` in `NAMESPACE`.
        async fn dispatch_sample_push(registry: &Registry) {
            let namespace = Namespace::try_new(NAMESPACE).unwrap();
            let digest: Digest = SAMPLE_DIGEST.parse().unwrap();
            let tag = Tag::try_new("v1").unwrap();
            registry
                .dispatch_replication(
                    registry.resolver.resolve(&namespace),
                    &namespace,
                    DispatchTarget::Push {
                        tag: Some(&tag),
                        digest: &digest,
                    },
                    None,
                )
                .await;
        }

        /// The payload carries the correct downstream/namespace/tag/digest/kind and
        /// a populated `source_ts`.
        #[tokio::test]
        async fn dispatch_replication_payload_is_well_formed() {
            initialize_metrics();
            let (registry, job_store, _dir) = build_registry();

            dispatch_sample_push(&registry).await;

            let payload = sole_pending_payload(&job_store).await;
            let target = payload.target();
            assert_eq!(target.downstream, DOWNSTREAM);
            assert_eq!(target.namespace, NAMESPACE);
            assert_eq!(target.tag.as_deref(), Some("v1"));
            assert_eq!(
                target.digest.as_ref().map(ToString::to_string).as_deref(),
                Some(SAMPLE_DIGEST)
            );
            assert_eq!(payload.kind(), REPLICATION_PUSH_MANIFEST_KIND);
            assert!(
                target.source_ts.is_some(),
                "source_ts must be present for receiver-side LWW"
            );
        }

        /// The fan-out enqueues concurrently (one index GET plus a conditional write
        /// per downstream); every matching downstream must still get exactly one
        /// job carrying its own name.
        #[tokio::test]
        async fn dispatch_replication_enqueues_one_job_per_downstream() {
            initialize_metrics();
            let (registry, job_store, _dir) = build_registry_with(repository_with_replication(
                REPO,
                vec![
                    downstream_with(DOWNSTREAM, ReplicationMode::EventReconcile, Vec::new()),
                    downstream_with("us-region", ReplicationMode::EventReconcile, Vec::new()),
                ],
            ));

            dispatch_sample_push(&registry).await;

            let keys = job_store
                .list_pending(Queue::Replication, 16)
                .await
                .unwrap();
            assert_eq!(keys.len(), 2, "each matching downstream must get one job");
            let mut downstreams = Vec::new();
            for key in &keys {
                let envelope = job_store
                    .read_pending(Queue::Replication, key)
                    .await
                    .unwrap();
                let payload: ReplicationJob =
                    serde_json::from_value(envelope.payload).expect("decode ReplicationJob");
                downstreams.push(payload.target().downstream.clone());
            }
            downstreams.sort();
            assert_eq!(
                downstreams,
                vec![DOWNSTREAM.to_string(), "us-region".to_string()],
                "one job per downstream, each addressed to its own downstream"
            );
        }

        /// Once the manifest is gone neither the job nor its retries can name the
        /// subject still listing the referrer, so the job has to carry it.
        #[tokio::test]
        async fn a_digest_delete_carries_the_referrer_subject() {
            initialize_metrics();
            let (registry, job_store, _dir) = build_registry();

            let namespace = Namespace::try_new(NAMESPACE).unwrap();
            let (body, media_type) =
                with_subject(create_test_manifest(&registry, &namespace).await);
            let referrer = put_manifest_direct(
                &registry,
                &namespace,
                &Reference::Tag(Tag::try_new("v1").unwrap()),
                Some(&media_type),
                &body,
            )
            .await
            .expect("the referrer manifest must push")
            .digest;

            registry
                .remove_manifest(None, None, &namespace, &Reference::Digest(referrer))
                .await
                .expect("the digest delete must succeed");

            // The push enqueued by `put_manifest_direct` is still pending alongside it.
            let mut deletes = Vec::new();
            for key in job_store
                .list_pending(Queue::Replication, 16)
                .await
                .unwrap()
            {
                let envelope = job_store
                    .read_pending(Queue::Replication, &key)
                    .await
                    .unwrap();
                let payload: ReplicationJob =
                    serde_json::from_value(envelope.payload).expect("decode payload");
                if let ReplicationJob::Delete { subject, .. } = payload {
                    deletes.push(subject.map(|digest| digest.to_string()));
                }
            }
            assert_eq!(
                deletes,
                vec![Some(MISSING_SUBJECT_DIGEST.to_string())],
                "the delete job must carry the subject read before the manifest went away"
            );
        }

        #[tokio::test]
        async fn dispatch_replication_skips_reconcile_only_downstream() {
            initialize_metrics();
            let (registry, job_store, _dir) =
                build_registry_with(repository_with(ReplicationMode::ReconcileOnly, Vec::new()));

            dispatch_sample_push(&registry).await;

            assert_eq!(
                job_store
                    .count_pending(Queue::Replication, 0)
                    .await
                    .unwrap(),
                0,
                "a reconcile-only downstream must not enqueue on the event path"
            );
        }

        #[tokio::test]
        async fn dispatch_replication_skips_non_matching_namespace_filter() {
            initialize_metrics();
            let (registry, job_store, _dir) = build_registry_with(repository_with(
                ReplicationMode::EventReconcile,
                vec![Regex::new("^other/.*").unwrap()],
            ));

            dispatch_sample_push(&registry).await;

            assert_eq!(
                job_store
                    .count_pending(Queue::Replication, 0)
                    .await
                    .unwrap(),
                0,
                "a downstream whose filter excludes the namespace must not enqueue"
            );
        }
    }

    /// A replicated write whose `X-Angos-Source-Timestamp` predates the local tag
    /// must lose: the newer local manifest stays, and the writer is told the write
    /// was superseded.
    #[tokio::test]
    async fn backdated_source_ts_loses_to_newer_local_tag() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = Namespace::try_new("test-repo/lww").unwrap();
        let media_type = MediaType::oci_manifest();
        let tag = || Reference::Tag(Tag::try_new("latest").unwrap());

        // Distinct, reference-free manifests yield distinct digests with no blob
        // uploads of their own.
        let manifest_a =
        br#"{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","annotations":{"seam":"A"}}"#.to_vec();
        let manifest_b =
        br#"{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","annotations":{"seam":"B"}}"#.to_vec();

        // Seed the newer local tag at a known recent source_ts so created_at is
        // stamped deterministically rather than from the wall clock.
        let newer_ts = Utc::now() - Duration::seconds(10);
        let seeded = registry
            .handle_put_manifest(
                None,
                PutManifestRequest {
                    namespace: namespace.clone(),
                    reference: tag(),
                    content_type: Some(media_type.clone()),
                    tags: Vec::new(),
                    source_ts: Some(newer_ts),
                },
                Cursor::new(manifest_b),
            )
            .await
            .expect("seeding the newer local tag must succeed")
            .into_response()
            .unwrap();
        let kept_digest = response_digest(&seeded);

        let result = registry
            .handle_put_manifest(
                None,
                PutManifestRequest {
                    namespace: namespace.clone(),
                    reference: tag(),
                    content_type: Some(media_type.clone()),
                    tags: Vec::new(),
                    source_ts: Some(newer_ts - Duration::seconds(60)),
                },
                Cursor::new(manifest_a),
            )
            .await;

        assert!(
            matches!(result, Err(Error::ReplicationSuperseded(_))),
            "a backdated write must be reported as superseded, got {result:?}"
        );

        // Kill criterion: the tag must still point at the manifest seeded above. If
        // the source_ts were dropped, the backdated put would have overwritten it.
        let head = registry
            .handle_head_manifest(
                None,
                HeadManifestRequest {
                    namespace: namespace.clone(),
                    reference: tag(),
                    accepted_types: vec![MediaRange::from(media_type)],
                },
            )
            .await
            .expect("tag must still resolve")
            .into_response()
            .unwrap();
        assert_eq!(
            response_digest(&head),
            kept_digest,
            "a backdated push must not overwrite the newer local tag"
        );
    }

    /// A manifest and a rebuild of it, differing only by an annotation.
    const RELEASE: &[u8] =
        br#"{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json"}"#;
    const REBUILD: &[u8] = br#"{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","annotations":{"build":"2"}}"#;

    /// Immutability protects a tag from being moved, not from being created: the
    /// how-to promises the first push succeeds and only a second with different
    /// content fails. Refusing the create would make a release tag impossible to
    /// publish with the flag on.
    #[tokio::test]
    async fn an_immutable_tag_refuses_an_overwrite_but_not_its_first_push() {
        let test_case = FSRegistryTestCase::with_immutable_tags();
        let registry = test_case.registry();
        let namespace = Namespace::try_new("test-repo/app").unwrap();
        let tag = Tag::try_new("v1.0.0").unwrap();

        let push = async |body: &[u8]| {
            push_tag(
                registry,
                &namespace,
                tag.as_ref(),
                &MediaType::oci_manifest(),
                body,
                None,
            )
            .await
        };

        push(RELEASE)
            .await
            .expect("the first push of an immutable tag must succeed");
        push(RELEASE)
            .await
            .expect("a re-push of what the tag already holds moves nothing");

        let result = push(REBUILD).await;
        let Err(Error::Conflict(msg)) = result else {
            panic!("moving an immutable tag must be refused, got: {result:?}");
        };
        assert!(
            msg.contains("v1.0.0") && msg.contains("immutable"),
            "the refusal must name the tag, got: {msg}"
        );
    }

    /// The `?tag=` path carries the same rule: a by-digest push may create the
    /// immutable tag, and may not point it somewhere else afterwards.
    #[tokio::test]
    async fn a_by_digest_push_may_create_an_immutable_tag_but_not_move_it() {
        let test_case = FSRegistryTestCase::with_immutable_tags();
        let registry = test_case.registry();
        let namespace = Namespace::try_new("test-repo/app").unwrap();

        let push = async |body: &'static [u8]| {
            registry
                .handle_put_manifest(
                    None,
                    PutManifestRequest {
                        namespace: namespace.clone(),
                        reference: Reference::Digest(Digest::sha256_of_bytes(body)),
                        content_type: Some(MediaType::oci_manifest()),
                        tags: vec![Tag::try_new("v1.0.0").unwrap()],
                        source_ts: None,
                    },
                    Cursor::new(body.to_vec()),
                )
                .await
        };

        push(RELEASE)
            .await
            .expect("a `?tag=` creating an immutable tag must succeed");

        let result = push(REBUILD).await;
        assert!(
            matches!(result, Err(Error::Conflict(_))),
            "a `?tag=` moving an immutable tag must be refused, got: {result:?}"
        );
    }

    /// Of first pushes racing on an immutable tag, the claim admits one. With
    /// another digest's claim taken but its entry not yet written, as when a
    /// concurrent first push is mid-flight, a push of other content is refused
    /// while the claimed content still lands.
    #[tokio::test]
    async fn racing_first_pushes_of_an_immutable_tag_admit_only_the_claimant() {
        let test_case = FSRegistryTestCase::with_immutable_tags();
        let registry = test_case.registry();
        let namespace = Namespace::try_new("test-repo/app").unwrap();
        let tag = Tag::try_new("v1.0.0").unwrap();
        let claimed = registry
            .metadata_store
            .claim_tag(&namespace, &tag, &Digest::sha256_of_bytes(RELEASE))
            .await
            .unwrap();
        assert!(claimed);

        let push = async |body: &[u8]| {
            push_tag(
                registry,
                &namespace,
                tag.as_ref(),
                &MediaType::oci_manifest(),
                body,
                None,
            )
            .await
        };

        let result = push(REBUILD).await;
        assert!(
            matches!(result, Err(Error::Conflict(_))),
            "a push losing the claim must be refused, got: {result:?}"
        );
        push(RELEASE)
            .await
            .expect("the claimant's own push must land");
    }

    /// Deleting an immutable tag releases it, so it can be pushed anew with
    /// other content; deleting a tag that never landed frees the claim a
    /// failed push left behind.
    #[tokio::test]
    async fn deleting_an_immutable_tag_releases_it() {
        let test_case = FSRegistryTestCase::with_immutable_tags();
        let registry = test_case.registry();
        let namespace = Namespace::try_new("test-repo/app").unwrap();
        let tag = Tag::try_new("v1.0.0").unwrap();

        let push = async |tag: &Tag, body: &[u8]| {
            push_tag(
                registry,
                &namespace,
                tag.as_ref(),
                &MediaType::oci_manifest(),
                body,
                None,
            )
            .await
        };
        let delete = async |tag: &Tag| {
            registry
                .handle_delete_manifest(
                    None,
                    DeleteManifestRequest {
                        namespace: namespace.clone(),
                        reference: Reference::Tag(tag.clone()),
                        source_ts: None,
                    },
                )
                .await
                .expect("deleting the tag must succeed");
        };

        push(&tag, RELEASE).await.unwrap();
        delete(&tag).await;
        push(&tag, REBUILD)
            .await
            .expect("a deleted immutable tag must take new content");

        let stale = Tag::try_new("v2.0.0").unwrap();
        registry
            .metadata_store
            .claim_tag(&namespace, &stale, &Digest::sha256_of_bytes(RELEASE))
            .await
            .unwrap();
        delete(&stale).await;
        push(&stale, REBUILD)
            .await
            .expect("deleting must free a claim no entry backs");
    }
}
