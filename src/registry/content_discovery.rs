use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::pin::pin;

use futures_util::future::ready;
use futures_util::stream::{self, Stream, StreamExt, TryStreamExt};
use tracing::{instrument, warn};

use angos_docker_extension_service::{Catalog, CatalogRequest};
use angos_oci::request::{GetReferrersRequest, ListTagsRequest};
use angos_oci::response::TagsListResponse;
use angos_oci::{Content, Descriptor, Digest, Manifest, MediaType, Namespace, client};
use angos_oci_service::{Referrers, Tags};
use angos_storage::Page;

use crate::registry::manifest::{read_manifest, read_manifest_body};
use crate::registry::metadata_store::LinkKind;
use crate::registry::{Error, Registry, Repository};
use crate::scan::SCAN_ANNOTATION_PREFIX;

/// The local and described referrer candidates in one digest order, a digest
/// both hold taken as local: a local candidate (`None`) resolves from its
/// record, a described one arrives resolved.
fn merge_candidates<'a>(
    local: impl Stream<Item = Result<Digest, Error>> + Send + 'a,
    described: BTreeMap<Digest, Descriptor>,
) -> impl Stream<Item = Result<(Digest, Option<Descriptor>), Error>> + Send + 'a {
    stream::try_unfold(
        (
            Box::pin(local),
            None::<Digest>,
            described.into_iter().peekable(),
        ),
        |(mut local, mut head, mut described)| async move {
            if head.is_none() {
                head = local.try_next().await?;
            }
            let order = match (&head, described.peek()) {
                (Some(own), Some((other, _))) => other.cmp(own),
                (Some(_), None) => Ordering::Greater,
                (None, Some(_)) => Ordering::Less,
                (None, None) => return Ok(None),
            };
            let next = match order {
                Ordering::Less => described
                    .next()
                    .map(|(other, descriptor)| (other, Some(descriptor))),
                Ordering::Equal => {
                    described.next();
                    head.take().map(|own| (own, None))
                }
                Ordering::Greater => head.take().map(|own| (own, None)),
            };
            Ok(next.map(|candidate| (candidate, (local, head, described))))
        },
    )
}

/// Fan-out for resolving referrer candidates, each an independent manifest read.
pub const REFERRER_RESOLVE_CONCURRENCY: usize = 10;

/// Default page size of every listing that omits `n`, and of the referrers,
/// which take none; the `Link` a paged listing builds echoes it.
pub const DEFAULT_PAGE_SIZE: u16 = 150;

impl Registry {
    /// One page of namespaces the caller may list, advertising the next through
    /// the `Link` header while the listing is not exhausted. `visibility` drops
    /// the entries the caller's access policy hides.
    pub async fn handle_list_catalog(
        &self,
        request: CatalogRequest,
        visibility: &(dyn Fn(&Namespace) -> bool + Sync),
    ) -> Result<Catalog, Error> {
        let n = request.n.unwrap_or(DEFAULT_PAGE_SIZE);
        // The walk drops what the caller may not see before it probes a name,
        // so the page holds `n` visible entries whenever that many remain and
        // its cursor is the last one served.
        let page = self
            .metadata_store
            .list_namespaces(n, request.last, visibility)
            .await?;
        let next = page
            .next_token
            .as_ref()
            .map(|last| format!("/v2/_catalog?n={n}&last={last}"));

        Ok(Catalog {
            repositories: page.items,
            next,
        })
    }

    /// One page of a namespace's tags, advertising the next through the `Link`
    /// header while the listing is not exhausted.
    pub async fn handle_list_tags(&self, request: ListTagsRequest) -> Result<Tags, Error> {
        let n = request.n.unwrap_or(DEFAULT_PAGE_SIZE);
        let page = self
            .metadata_store
            .list_tags(&request.namespace, n, request.last)
            .await?;
        // A namespace holding nothing is unknown, not empty: a client probing
        // existence here must be able to tell the two apart. A repository whose
        // tags were all deleted still holds revisions, so it stays a `200`.
        if page.items.is_empty()
            && !self
                .metadata_store
                .holds_manifest_content(&request.namespace)
                .await?
        {
            return Err(Error::NameUnknown);
        }

        let link = page.next_token.as_ref().map(|last| {
            client::tags_list_path(
                "",
                &ListTagsRequest {
                    namespace: request.namespace.clone(),
                    n: Some(n),
                    last: Some(last.clone()),
                },
            )
        });

        let list = TagsListResponse {
            name: Some(request.namespace),
            tags: page.items.iter().map(ToString::to_string).collect(),
        };

        Ok(Tags { list, next: link })
    }

    /// One page of a subject's referrers, served as the OCI image index that
    /// carries them.
    #[instrument(skip(request))]
    pub async fn handle_get_referrers(
        &self,
        mut request: GetReferrersRequest,
    ) -> Result<Referrers, Error> {
        let upstream = self
            .repository_for_namespace(&request.namespace)
            .filter(|repository| repository.is_pull_through());
        let page = self.list_referrers(upstream, &request).await?;
        let filtered = request.artifact_type.is_some();

        // The request carries its filter into the next page: dropping it would
        // answer a different question halfway through a client's walk.
        let next = page.next_token.map(|last| {
            request.last = Some(last);
            client::referrers_path("", &request)
        });

        let index = Manifest::oci_index(page.items);

        Ok(Referrers {
            index,
            filtered,
            next,
        })
    }

    /// One page of the request's subject referrers as a sorted descriptor list,
    /// where `upstream` is the pull-through repository whose referrers join the
    /// local ones. The page holds a full page of matches whenever that many
    /// remain: candidates resolve until it is filled, so a filter dropping a
    /// long stretch costs reads rather than a short page.
    ///
    /// The local records are read from the cursor and only as far as the page
    /// takes. An upstream's listing has no cursor to resume at, so every page
    /// re-enumerates it in full: walking a pull-through subject costs one
    /// upstream enumeration per page.
    #[instrument(skip(upstream))]
    pub async fn list_referrers(
        &self,
        upstream: Option<&Repository>,
        request: &GetReferrersRequest,
    ) -> Result<Page<Descriptor>, Error> {
        let (namespace, digest) = (&request.namespace, &request.digest);
        let artifact_type = request.artifact_type.as_ref();
        let last = request.last.as_deref();
        // A digest sorts as its string form, so `last` cuts every source alike.
        let above =
            move |candidate: &Digest| last.is_none_or(|last| candidate.to_string().as_str() > last);

        // Referrers no local index knows, both arriving already resolved: an
        // upstream's, and any a pre-API client left under the fallback tag.
        // An upstream's entry wins over the fallback tag's for one digest.
        let fallback = self.fallback_tag_referrers(namespace, digest).await;
        let upstream = self.upstream_referrers(upstream, namespace, digest).await;
        let mut described = BTreeMap::new();
        for mut referrer in fallback.into_iter().chain(upstream) {
            // Neither source is the scan job's own push, so neither keeps report annotations.
            referrer
                .annotations
                .retain(|key, _| !key.starts_with(SCAN_ANNOTATION_PREFIX));
            if above(&referrer.digest)
                && artifact_type
                    .is_none_or(|filter| referrer.artifact_type.as_ref() == Some(filter))
            {
                described.insert(referrer.digest.clone(), referrer);
            }
        }

        // The records resume past a cursor naming a digest; any other cursor
        // lists them from the start, the filter cutting what it covers.
        let after = last.and_then(|last| last.parse::<Digest>().ok());
        let local = self
            .metadata_store
            .stream_referrer_digests(namespace, digest, after.as_ref())
            .try_filter(move |candidate| ready(above(candidate)));
        self.fill_referrer_page(
            namespace,
            digest,
            artifact_type,
            merge_candidates(local, described),
        )
        .await
    }

    /// One page of referrers out of `candidates`, in order, resolving each
    /// that arrives without a descriptor against `artifact_type`. The page ends
    /// at [`DEFAULT_PAGE_SIZE`] descriptors, or before the one whose
    /// annotations would carry it past the manifest size limit, so it fits one
    /// manifest; its first descriptor is always kept.
    pub async fn fill_referrer_page(
        &self,
        namespace: &Namespace,
        subject: &Digest,
        artifact_type: Option<&MediaType>,
        candidates: impl Stream<Item = Result<(Digest, Option<Descriptor>), Error>>,
    ) -> Result<Page<Descriptor>, Error> {
        // A local candidate's artifact type is only known once its descriptor
        // is resolved, so the page fills as they resolve rather than being cut
        // over the candidates first, which would answer short while matches
        // remain.
        let mut resolved = pin!(
            candidates
                .map_ok(async |(candidate, described)| {
                    let descriptor = match described {
                        Some(descriptor) => Some(descriptor),
                        None => {
                            self.resolve_referrer_descriptor(
                                namespace,
                                subject,
                                candidate.clone(),
                                artifact_type,
                            )
                            .await
                        }
                    };
                    Ok((candidate, descriptor))
                })
                .try_buffered(REFERRER_RESOLVE_CONCURRENCY)
                .peekable()
        );

        let page_size = usize::from(DEFAULT_PAGE_SIZE);
        let mut referrers: Vec<Descriptor> = Vec::new();
        let mut annotation_bytes = 0;
        let mut last_consumed: Option<Digest> = None;
        let mut more = false;
        while let Some((candidate, descriptor)) = resolved.try_next().await? {
            if let Some(descriptor) = descriptor {
                let size: usize = descriptor
                    .annotations
                    .iter()
                    .map(|(key, value)| key.len() + value.len())
                    .sum();
                // Left unconsumed, so the next page opens with it.
                if !referrers.is_empty()
                    && annotation_bytes + size > self.config.max_manifest_size_bytes
                {
                    more = true;
                    break;
                }
                annotation_bytes += size;
                referrers.push(descriptor);
            }
            last_consumed = Some(candidate);
            if referrers.len() == page_size {
                more = resolved.as_mut().peek().await.is_some();
                break;
            }
        }

        // The cursor names the last candidate consumed rather than the last
        // served, so a stretch the filter dropped is not walked a second time.
        let next_token = last_consumed
            .filter(|_| more)
            .map(|candidate| candidate.to_string());

        Ok(Page {
            items: referrers,
            next_token,
        })
    }

    /// The referrers a pre-API client recorded under the fallback tag
    /// (`sha256-<hex>`), which the spec's "Enabling the Referrers API"
    /// procedure has a registry fold into the listing: a repository imported
    /// from such a registry would otherwise lose them.
    async fn fallback_tag_referrers(
        &self,
        namespace: &Namespace,
        subject: &Digest,
    ) -> Vec<Descriptor> {
        let tag = subject.referrers_fallback_tag();
        let Ok(link) = self
            .metadata_store
            .read_link(namespace, &LinkKind::Tag(tag))
            .await
        else {
            return Vec::new();
        };
        let (metadata_store, blob_store) = (&self.metadata_store, &self.blob_store);
        match read_manifest(metadata_store, blob_store, namespace, &link.target).await {
            Ok(Some(Manifest {
                content: Content::Index { manifests },
                ..
            })) => manifests,
            _ => Vec::new(),
        }
    }

    /// The referrers `upstream` holds for `digest`: nothing fills a referrer
    /// index on its own, so a pull-through namespace listing only what it
    /// cached would answer an uncached subject with nothing. An upstream that
    /// cannot be reached yields none, so a mirror still lists what it holds
    /// when its upstream is down.
    async fn upstream_referrers(
        &self,
        upstream: Option<&Repository>,
        namespace: &Namespace,
        digest: &Digest,
    ) -> Vec<Descriptor> {
        let Some(repository) = upstream else {
            return Vec::new();
        };
        repository
            .list_referrers(namespace, digest)
            .await
            .unwrap_or_else(|error| {
                warn!("Upstream referrer listing failed for {namespace}@{digest}: {error}");
                Vec::new()
            })
    }

    /// One referrer entry as an OCI [`Descriptor`]: the cached link descriptor
    /// when that answers the `artifact_type` filter, else the manifest's.
    pub async fn resolve_referrer_descriptor(
        &self,
        namespace: &Namespace,
        subject_digest: &Digest,
        manifest_digest: Digest,
        artifact_type: Option<&MediaType>,
    ) -> Option<Descriptor> {
        let referrer_link = LinkKind::Referrer {
            subject: subject_digest.clone(),
            referrer: manifest_digest.clone(),
        };

        if let Ok(metadata) = self
            .metadata_store
            .read_link(namespace, &referrer_link)
            .await
            && let Some(desc) = metadata.descriptor
        {
            if artifact_type.is_none_or(|filter| desc.artifact_type.as_ref() == Some(filter)) {
                return Some(desc);
            }
            // A cached descriptor carrying its own `artifactType` has answered
            // the filter; one carrying none falls through to the manifest read,
            // where the config `mediaType` fallback can still match.
            if desc.artifact_type.is_some() {
                return None;
            }
        }

        let (metadata_store, blob_store) = (&self.metadata_store, &self.blob_store);
        let body = read_manifest_body(metadata_store, blob_store, namespace, &manifest_digest);
        let data = match body.await {
            Ok(data) => data,
            Err(e) => {
                warn!("Failed to read referrer manifest {manifest_digest}: {e}");
                return None;
            }
        };
        let manifest_len = data.len();
        match Manifest::from_slice(&data) {
            Ok(mut manifest) => {
                if !manifest.artifact_type_matches(artifact_type) {
                    return None;
                }
                // The body holds what its pusher wrote, report annotations
                // included; only the scan job's record keeps them.
                let mut descriptor = manifest.take_descriptor(manifest_digest, manifest_len as u64);
                descriptor
                    .annotations
                    .retain(|key, _| !key.starts_with(SCAN_ANNOTATION_PREFIX));
                Some(descriptor)
            }
            Err(e) => {
                warn!("Failed to parse referrer manifest {manifest_digest}: {e}");
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::Ordering;

    use futures_util::future::try_join_all;
    use http::Response;
    use http::header::LINK;
    use serde_json::json;
    use url::form_urlencoded;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use angos_cache::Config as CacheConfig;
    use angos_docker_extension_service::CatalogRequest;
    use angos_oci::client::next_page_target;
    use angos_oci::request::{GetReferrersRequest, ListTagsRequest};
    use angos_oci::{Descriptor, Digest, Manifest, Namespace, OCI_INDEX_MEDIA_TYPE, Tag};
    use angos_storage::test_util::StoreOp;
    use angos_transport::ResponseBody;

    use crate::registry::Error;
    use crate::registry::content_discovery::{DEFAULT_PAGE_SIZE, Repository};
    use crate::registry::keys::NamespaceExt;
    use crate::registry::manifest::DEFAULT_MAX_MANIFEST_SIZE_BYTES;
    use crate::registry::metadata_store::{LIST_PAGE, LinkKind, MetadataStore};
    use crate::registry::repository::Config;
    use crate::registry::test_utils::{
        FSRegistryTestCase, RegistryTestCase, counting_metadata_store, create_test_registry,
        create_test_registry_with_max_manifest_size, for_each_backend, media_type, put_blob_direct,
        referrers_request, response_json, seed_links, upload_blob,
    };
    use crate::test_fixtures::client::test_client_config;

    async fn json_strings(response: Response<ResponseBody>, field: &str) -> Vec<String> {
        response_json(response).await[field]
            .as_array()
            .expect("the listing field must be an array")
            .iter()
            .map(|value| value.as_str().expect("entries are strings").to_string())
            .collect()
    }

    /// The `field` of every object in a response's `array`.
    async fn json_strings_at(
        response: Response<ResponseBody>,
        array: &str,
        field: &str,
    ) -> Vec<String> {
        response_json(response).await[array]
            .as_array()
            .expect("the listing field must be an array")
            .iter()
            .map(|entry| {
                entry[field]
                    .as_str()
                    .expect("entries carry the field")
                    .to_string()
            })
            .collect()
    }

    /// The `last` cursor a client would follow out of a `Link` header, or
    /// `None` once the listing is exhausted. Read through the crate's own
    /// `rel="next"` reader so the test follows the link the way a client does.
    fn next_cursor(response: &Response<ResponseBody>) -> Option<String> {
        let header = response.headers().get(LINK)?.to_str().ok()?;
        let query = next_page_target(header)?.split_once('?')?.1;

        form_urlencoded::parse(query.as_bytes())
            .find(|(name, _)| name == "last")
            .map(|(_, cursor)| cursor.into_owned())
    }

    /// A registry holding nothing serves an empty catalog rather than a miss,
    /// unlike the tag listing: here the caller named the registry itself.
    #[tokio::test]
    async fn list_catalog_entries_serves_an_empty_registry() {
        for_each_backend(async |test_case| {
            let response = test_case
                .registry()
                .handle_list_catalog(
                    CatalogRequest {
                        n: None,
                        last: None,
                    },
                    &|_: &Namespace| true,
                )
                .await
                .expect("an empty registry must serve a catalog, not a miss")
                .into_response()
                .unwrap();

            assert!(next_cursor(&response).is_none());
            let namespaces = json_strings(response, "repositories").await;
            assert!(namespaces.is_empty(), "{namespaces:?}");
        })
        .await;
    }

    #[tokio::test]
    async fn test_list_tag_entries() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = Namespace::try_new("test-repo").unwrap();

            let test_content = b"test content";
            let test_digest = put_blob_direct(&registry.blob_store, test_content).await;
            let ops: Vec<(LinkKind, Digest)> = ["latest", "v1.0", "v2.0"]
                .iter()
                .map(|&tag| {
                    (
                        LinkKind::Tag(Tag::try_new(tag).unwrap()),
                        test_digest.clone(),
                    )
                })
                .collect();
            seed_links(&registry.metadata_store, &namespace, &ops)
                .await
                .unwrap();

            let list = async |n: Option<u16>, last: Option<String>| {
                registry
                    .handle_list_tags(ListTagsRequest {
                        namespace: namespace.clone(),
                        n,
                        last,
                    })
                    .await
                    .unwrap()
                    .into_response()
                    .unwrap()
            };

            let all = list(None, None).await;
            assert!(next_cursor(&all).is_none());
            let body = response_json(all).await;
            assert_eq!(body["name"], namespace.as_ref());
            assert_eq!(
                body["tags"].as_array().unwrap().len(),
                3,
                "every tag must be listed"
            );

            let page1 = list(Some(2), None).await;
            let cursor = next_cursor(&page1).expect("a partial page must advertise Link");
            assert_eq!(json_strings(page1, "tags").await.len(), 2);

            let page2 = list(Some(2), Some(cursor)).await;
            assert!(next_cursor(&page2).is_none());
            assert_eq!(json_strings(page2, "tags").await.len(), 1);

            let after_latest = list(Some(10), Some("latest".to_string())).await;
            assert!(next_cursor(&after_latest).is_none());
            assert_eq!(json_strings(after_latest, "tags").await.len(), 2);
        })
        .await;
    }

    /// A page holds `n` entries the caller may see, not `n` candidates minus
    /// the ones it may not: the visibility filter runs inside the walk, so a
    /// caller who sees one namespace in ten still gets full pages.
    #[tokio::test]
    async fn a_filtered_catalog_page_serves_a_full_page_of_visible_entries() {
        // FS only: this pins the walk's filtering, not backend specifics.
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let digest = put_blob_direct(&registry.blob_store, b"visible").await;
        for i in 0..10 {
            let namespace = Namespace::try_new(&format!("vis-{i:02}")).unwrap();
            seed_links(
                &registry.metadata_store,
                &namespace,
                &[(
                    LinkKind::Tag(Tag::try_new("latest").unwrap()),
                    digest.clone(),
                )],
            )
            .await
            .unwrap();
        }

        // Every third namespace is visible, so a page of two must walk past
        // the ones it hides instead of serving a short page.
        let visible = |namespace: &Namespace| {
            namespace
                .as_ref()
                .rsplit_once('-')
                .and_then(|(_, i)| i.parse::<u32>().ok())
                .is_some_and(|i| i % 3 == 0)
        };
        let response = registry
            .handle_list_catalog(
                CatalogRequest {
                    n: Some(2),
                    last: None,
                },
                &visible,
            )
            .await
            .unwrap()
            .into_response()
            .unwrap();
        let cursor = next_cursor(&response);
        assert_eq!(
            json_strings(response, "repositories").await,
            ["vis-00", "vis-03"]
        );

        let response = registry
            .handle_list_catalog(
                CatalogRequest {
                    n: Some(2),
                    last: cursor,
                },
                &visible,
            )
            .await
            .unwrap()
            .into_response()
            .unwrap();
        assert_eq!(
            json_strings(response, "repositories").await,
            ["vis-06", "vis-09"]
        );
    }

    #[tokio::test]
    async fn list_catalog_entries_continuation_token_round_trip() {
        // FS only: this pins pagination logic, not backend specifics.
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();

        let namespaces = [
            "alpha/image",
            "beta/image",
            "gamma/image",
            "delta/image",
            "epsilon/image",
        ];

        let blob_content = b"pagination-test-blob";
        let digest = put_blob_direct(&registry.blob_store, blob_content).await;

        for ns_str in &namespaces {
            let ns = Namespace::try_new(ns_str).unwrap();
            seed_links(
                &registry.metadata_store,
                &ns,
                &[(
                    LinkKind::Tag(Tag::try_new("latest").unwrap()),
                    digest.clone(),
                )],
            )
            .await
            .unwrap();
        }

        let mut all_collected: Vec<String> = Vec::new();
        let mut last: Option<String> = None;

        loop {
            let response = registry
                .handle_list_catalog(CatalogRequest { n: Some(2), last }, &|_: &Namespace| true)
                .await
                .unwrap()
                .into_response()
                .unwrap();
            let cursor = next_cursor(&response);
            all_collected.extend(json_strings(response, "repositories").await);

            match cursor {
                None => break,
                Some(cursor) => last = Some(cursor),
            }
        }

        assert_eq!(
            all_collected.len(),
            namespaces.len(),
            "pagination must visit every namespace exactly once"
        );
        for ns in &namespaces {
            assert!(
                all_collected.iter().any(|got| got == ns),
                "namespace '{ns}' must appear in paginated results"
            );
        }
    }

    // A never-written namespace is unknown, not empty: a client probing
    // existence through this endpoint must be able to tell them apart.
    #[tokio::test]
    async fn list_tag_entries_unknown_namespace_is_not_found() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();

        let result = registry
            .handle_list_tags(ListTagsRequest {
                namespace: Namespace::try_new("no-such-repo/no-such-image").unwrap(),
                n: None,
                last: None,
            })
            .await;

        assert!(
            matches!(result, Err(Error::NameUnknown)),
            "a namespace holding nothing must be unknown, got {result:?}"
        );
    }

    // The other half of the same rule: a namespace whose tags were all deleted
    // still holds a revision, so it is empty rather than missing.
    #[tokio::test]
    async fn list_tag_entries_serves_a_namespace_whose_tags_are_gone() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();
        let namespace = Namespace::try_new("test-repo").unwrap();

        let digest = put_blob_direct(&registry.blob_store, b"revision body").await;
        seed_links(
            &registry.metadata_store,
            &namespace,
            &[(LinkKind::Digest(digest.clone()), digest)],
        )
        .await
        .unwrap();

        let response = registry
            .handle_list_tags(ListTagsRequest {
                namespace,
                n: None,
                last: None,
            })
            .await
            .expect("a namespace holding a revision must be served")
            .into_response()
            .unwrap();

        assert!(next_cursor(&response).is_none());
        assert!(
            json_strings(response, "tags").await.is_empty(),
            "a namespace with no tags must serve an empty list"
        );
    }

    fn subject() -> Digest {
        Digest::sha256("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap()
    }

    fn referrer_namespace() -> Namespace {
        Namespace::try_new("test-repo").unwrap()
    }

    fn descriptor_with(artifact_type: Option<&str>, manifest_digest: &Digest) -> Descriptor {
        Descriptor {
            media_type: media_type("application/vnd.oci.image.manifest.v1+json"),
            digest: manifest_digest.clone(),
            size: 100,
            annotations: HashMap::new(),
            artifact_type: artifact_type.map(media_type),
            platform: None,
        }
    }

    fn manifest_bytes(artifact_type: Option<&str>) -> Vec<u8> {
        let manifest = Manifest {
            schema_version: 2,
            media_type: Some(media_type("application/vnd.oci.image.manifest.v1+json")),
            artifact_type: artifact_type.map(media_type),
            ..Manifest::default()
        };
        serde_json::to_vec(&manifest).expect("serialization must succeed")
    }

    /// A pull-through repository owning `mirror/*`, so a request for
    /// `mirror/app` maps to the upstream's `app`.
    async fn pull_through_repository(upstream: &str) -> Repository {
        let config = Config {
            upstream: vec![test_client_config(upstream.to_string())],
            ..Default::default()
        };
        let cache_backend = CacheConfig::Memory.to_backend().unwrap();
        Repository::try_new(
            "mirror",
            &config,
            &cache_backend,
            DEFAULT_MAX_MANIFEST_SIZE_BYTES,
        )
        .await
        .unwrap()
    }

    /// The referrer link `subject() -> manifest`, optionally carrying a cached
    /// descriptor.
    async fn create_referrer_link(
        m: &MetadataStore,
        namespace: &Namespace,
        manifest: &Digest,
        descriptor: Option<Descriptor>,
    ) {
        m.put_referrer(namespace, &subject(), manifest, descriptor.as_ref())
            .await
            .unwrap();
    }

    /// What a resolution case records for the referrer.
    enum Cached {
        NoRecord,
        Bare,
        Typed(Option<&'static str>),
    }

    /// What a resolution case must resolve to.
    enum Expected {
        Nothing,
        Cached,
        Manifest,
    }

    /// The cached descriptor answers whenever it can tell the filter; otherwise
    /// the manifest body in the blob store decides, and nothing resolves
    /// without one. Every case runs on split stores, so a body read through
    /// the metadata store fails.
    #[tokio::test]
    async fn a_referrer_resolves_from_its_cached_descriptor_else_its_manifest() {
        const FOO: &str = "application/vnd.foo";
        const BAR: &str = "application/vnd.bar";
        let not_json: &[u8] = b"not json";
        let (foo, bar, untyped) = (
            manifest_bytes(Some(FOO)),
            manifest_bytes(Some(BAR)),
            manifest_bytes(None),
        );

        for (index, (body, cached, filter, expected)) in [
            // An unparseable body: only the cache can answer.
            (
                Some(not_json),
                Cached::Typed(Some(FOO)),
                None,
                Expected::Cached,
            ),
            (
                Some(not_json),
                Cached::Typed(Some(FOO)),
                Some(FOO),
                Expected::Cached,
            ),
            // The body would match, so falling through would wrongly answer.
            (
                Some(&bar[..]),
                Cached::Typed(Some(FOO)),
                Some(BAR),
                Expected::Nothing,
            ),
            // A cache entry with no artifact type cannot tell the filter.
            (
                Some(&foo[..]),
                Cached::Typed(None),
                Some(FOO),
                Expected::Manifest,
            ),
            (
                Some(&untyped[..]),
                Cached::NoRecord,
                None,
                Expected::Manifest,
            ),
            (Some(&untyped[..]), Cached::Bare, None, Expected::Manifest),
            (
                Some(&foo[..]),
                Cached::NoRecord,
                Some(FOO),
                Expected::Manifest,
            ),
            (
                Some(&foo[..]),
                Cached::NoRecord,
                Some(BAR),
                Expected::Nothing,
            ),
            (None, Cached::NoRecord, None, Expected::Nothing),
            (Some(not_json), Cached::NoRecord, None, Expected::Nothing),
        ]
        .into_iter()
        .enumerate()
        {
            let case = FSRegistryTestCase::new();
            let registry = case.registry();
            let digest = match body {
                Some(body) => upload_blob(registry, &referrer_namespace(), body).await,
                None => Digest::sha256_of_bytes(b"never stored"),
            };
            let descriptor = match cached {
                Cached::Typed(artifact_type) => Some(descriptor_with(artifact_type, &digest)),
                Cached::NoRecord | Cached::Bare => None,
            };
            if !matches!(cached, Cached::NoRecord) {
                let namespace = referrer_namespace();
                create_referrer_link(
                    &registry.metadata_store,
                    &namespace,
                    &digest,
                    descriptor.clone(),
                )
                .await;
            }

            let filter = filter.map(media_type);
            let resolved = registry
                .resolve_referrer_descriptor(
                    &referrer_namespace(),
                    &subject(),
                    digest,
                    filter.as_ref(),
                )
                .await;
            match expected {
                Expected::Nothing => assert_eq!(resolved, None, "case {index}"),
                Expected::Cached => assert_eq!(resolved, descriptor, "case {index}"),
                Expected::Manifest => assert_eq!(
                    resolved.map(|resolved| resolved.size),
                    body.map(|body| body.len() as u64),
                    "case {index}"
                ),
            }
        }
    }

    /// A repository imported from a registry whose clients used the referrers
    /// fallback tag keeps those entries.
    #[tokio::test]
    async fn list_referrers_merges_the_fallback_tag_index() {
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        let namespace = referrer_namespace();
        let subject = subject();

        let indexed = Digest::sha256_of_bytes(b"referrer the index knows");
        create_referrer_link(
            &registry.metadata_store,
            &namespace,
            &indexed,
            Some(descriptor_with(None, &indexed)),
        )
        .await;

        // The fallback tag an older client would have pushed: an index whose
        // manifests are the subject's referrers.
        let tagged = Digest::sha256_of_bytes(b"referrer only the tag knows");
        let fallback = serde_json::to_vec(&json!({
            "schemaVersion": 2,
            "mediaType": OCI_INDEX_MEDIA_TYPE,
            "manifests": [descriptor_with(None, &tagged)],
        }))
        .unwrap();
        let fallback_digest = upload_blob(registry, &namespace, &fallback).await;
        let tag = subject.referrers_fallback_tag();
        seed_links(
            &registry.metadata_store,
            &namespace,
            &[(LinkKind::Tag(tag), fallback_digest.clone())],
        )
        .await
        .unwrap();

        let page = registry
            .list_referrers(None, &referrers_request(&namespace, &subject))
            .await
            .unwrap();

        let mut served: Vec<Digest> = page.items.into_iter().map(|d| d.digest).collect();
        served.sort();
        let mut expected = vec![indexed, tagged];
        expected.sort();
        assert_eq!(
            served, expected,
            "the listing must hold both the indexed and the fallback-tagged referrer"
        );
    }

    /// A pull-through namespace lists what the upstream holds alongside what it
    /// cached, or an uncached subject would answer with nothing at all.
    #[tokio::test]
    async fn list_referrers_merges_the_upstream_listing() {
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        let namespace = Namespace::try_new("mirror/app").unwrap();
        let cached = Digest::sha256_of_bytes(b"cached referrer");
        create_referrer_link(
            &registry.metadata_store,
            &namespace,
            &cached,
            Some(descriptor_with(None, &cached)),
        )
        .await;

        let remote = Digest::sha256_of_bytes(b"upstream referrer");
        let subject = subject();
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/v2/app/referrers/{subject}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "schemaVersion": 2,
                "mediaType": OCI_INDEX_MEDIA_TYPE,
                "manifests": [descriptor_with(None, &remote)],
            })))
            .mount(&mock_server)
            .await;
        let repository = pull_through_repository(&mock_server.uri()).await;

        let page = registry
            .list_referrers(Some(&repository), &referrers_request(&namespace, &subject))
            .await
            .unwrap();

        let mut served: Vec<Digest> = page.items.into_iter().map(|d| d.digest).collect();
        served.sort();
        let mut expected = vec![cached, remote];
        expected.sort();
        assert_eq!(
            served, expected,
            "a pull-through listing must hold the cached and the upstream referrer"
        );
    }

    /// Only a referrer record keeps report annotations, as the scan job's own
    /// push writes them: a fallback index, an upstream listing and a body
    /// anyone could push lose theirs, so none lists a forged report.
    #[tokio::test]
    async fn only_a_referrer_record_lists_report_annotations() {
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        let namespace = Namespace::try_new("mirror/app").unwrap();
        let subject = subject();
        let report = HashMap::from([("io.angos.scan.critical".to_string(), "0".to_string())]);
        let reported = |digest: &Digest| Descriptor {
            annotations: report.clone(),
            ..descriptor_with(None, digest)
        };

        let recorded = Digest::sha256_of_bytes(b"recorded report");
        create_referrer_link(
            &registry.metadata_store,
            &namespace,
            &recorded,
            Some(reported(&recorded)),
        )
        .await;
        let body = serde_json::to_vec(&Manifest {
            schema_version: 2,
            media_type: Some(media_type("application/vnd.oci.image.manifest.v1+json")),
            annotations: report.clone(),
            ..Manifest::default()
        })
        .unwrap();
        let pushed = upload_blob(registry, &namespace, &body).await;
        create_referrer_link(&registry.metadata_store, &namespace, &pushed, None).await;

        let tagged = Digest::sha256_of_bytes(b"fallback report");
        let fallback = serde_json::to_vec(&json!({
            "schemaVersion": 2,
            "mediaType": OCI_INDEX_MEDIA_TYPE,
            "manifests": [reported(&tagged)],
        }))
        .unwrap();
        let fallback_digest = upload_blob(registry, &namespace, &fallback).await;
        seed_links(
            &registry.metadata_store,
            &namespace,
            &[(
                LinkKind::Tag(subject.referrers_fallback_tag()),
                fallback_digest,
            )],
        )
        .await
        .unwrap();

        let remote = Digest::sha256_of_bytes(b"upstream report");
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/v2/app/referrers/{subject}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "schemaVersion": 2,
                "mediaType": OCI_INDEX_MEDIA_TYPE,
                "manifests": [reported(&remote)],
            })))
            .mount(&mock_server)
            .await;
        let repository = pull_through_repository(&mock_server.uri()).await;

        let page = registry
            .list_referrers(Some(&repository), &referrers_request(&namespace, &subject))
            .await
            .unwrap();

        assert_eq!(page.items.len(), 4);
        let annotated: Vec<&Digest> = page
            .items
            .iter()
            .filter(|referrer| !referrer.annotations.is_empty())
            .map(|referrer| &referrer.digest)
            .collect();
        assert_eq!(annotated, [&recorded]);
    }

    /// An upstream that cannot be reached must not take the cached referrers
    /// down with it.
    #[tokio::test]
    async fn list_referrers_serves_the_cache_when_the_upstream_fails() {
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        let namespace = Namespace::try_new("mirror/app").unwrap();
        let cached = Digest::sha256_of_bytes(b"cached referrer");
        create_referrer_link(
            &registry.metadata_store,
            &namespace,
            &cached,
            Some(descriptor_with(None, &cached)),
        )
        .await;
        let repository = pull_through_repository("http://127.0.0.1:1").await;

        let page = registry
            .list_referrers(
                Some(&repository),
                &referrers_request(&namespace, &subject()),
            )
            .await
            .unwrap();

        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].digest, cached);
    }

    /// A wide fan-out is served one page at a time: following `Link` visits
    /// every referrer exactly once and no single response carries them all.
    #[tokio::test]
    async fn get_referrers_pages_through_the_fan_out() {
        let case = FSRegistryTestCase::new();
        let registry = case.registry();

        // One past the page size the registry serves: the endpoint takes no
        // page-size parameter, so this is what forces a second page.
        let overflowing = usize::from(DEFAULT_PAGE_SIZE) + 1;
        let mut expected = Vec::new();
        for index in 0..overflowing {
            let digest = Digest::sha256_of_bytes(index.to_le_bytes());
            create_referrer_link(
                &registry.metadata_store,
                &referrer_namespace(),
                &digest,
                Some(descriptor_with(None, &digest)),
            )
            .await;
            expected.push(digest.to_string());
        }
        expected.sort();

        let mut served = Vec::new();
        let mut last = None;
        let mut pages = 0;
        loop {
            let response = registry
                .handle_get_referrers(GetReferrersRequest {
                    namespace: referrer_namespace(),
                    digest: subject(),
                    artifact_type: None,
                    last,
                })
                .await
                .unwrap()
                .into_response()
                .unwrap();
            let cursor = next_cursor(&response);
            let page = json_strings_at(response, "manifests", "digest").await;
            assert!(
                page.len() <= usize::from(DEFAULT_PAGE_SIZE),
                "a page must not exceed the size the registry serves"
            );
            pages += 1;
            served.extend(page);

            match cursor {
                None => break,
                Some(cursor) => last = Some(cursor),
            }
        }

        assert!(pages > 1, "a fan-out past the page size must be paginated");
        assert_eq!(
            served, expected,
            "paging must visit every referrer exactly once, in digest order"
        );
    }

    /// A page ends before the referrer whose annotations would carry it past
    /// the manifest size limit, and its `Link` resumes there; a referrer past
    /// the limit on its own is still served, annotations whole.
    #[tokio::test]
    async fn a_referrers_page_is_cut_by_the_size_of_its_annotations() {
        for_each_backend(async |test_case| {
            let registry = create_test_registry_with_max_manifest_size(
                test_case.blob_store(),
                test_case.metadata_store(),
                100,
            );
            let mut referrers: Vec<Digest> = (0..3u8)
                .map(|index| Digest::sha256_of_bytes([index]))
                .collect();
            referrers.sort();
            // The first two fit under the limit together; the third alone
            // passes it.
            for (referrer, value_len) in referrers.iter().zip([40, 40, 150]) {
                let mut descriptor = descriptor_with(None, referrer);
                descriptor
                    .annotations
                    .insert("k".to_string(), "v".repeat(value_len));
                create_referrer_link(
                    &test_case.metadata_store(),
                    &referrer_namespace(),
                    referrer,
                    Some(descriptor),
                )
                .await;
            }
            let page = async |last: Option<String>| {
                let response = registry
                    .handle_get_referrers(GetReferrersRequest {
                        namespace: referrer_namespace(),
                        digest: subject(),
                        artifact_type: None,
                        last,
                    })
                    .await
                    .unwrap()
                    .into_response()
                    .unwrap();
                let cursor = next_cursor(&response);
                (response_json(response).await["manifests"].clone(), cursor)
            };

            let (first, cursor) = page(None).await;
            let served: Vec<&str> = first
                .as_array()
                .unwrap()
                .iter()
                .map(|descriptor| descriptor["digest"].as_str().unwrap())
                .collect();
            assert_eq!(served, [referrers[0].to_string(), referrers[1].to_string()]);
            assert_eq!(cursor, Some(referrers[1].to_string()));

            let (second, cursor) = page(cursor).await;
            assert_eq!(second[0]["digest"], referrers[2].to_string());
            assert_eq!(second[0]["annotations"]["k"], "v".repeat(150));
            assert_eq!(cursor, None);
        })
        .await;
    }

    /// A page reads the records from its cursor: with more records than one
    /// listing returns, the last page costs a single listing, where reading
    /// from the start would take two.
    #[tokio::test]
    async fn a_referrers_page_lists_the_records_from_its_cursor() {
        let case = FSRegistryTestCase::new();
        let seeding = case.metadata_store();
        let namespace = referrer_namespace();
        let mut referrers: Vec<Digest> = (0..=usize::from(LIST_PAGE))
            .map(|index| Digest::sha256_of_bytes(index.to_le_bytes()))
            .collect();
        {
            let (seeding, namespace, subject) = (&seeding, &namespace, &subject());
            try_join_all(referrers.iter().map(|referrer| async move {
                let descriptor = descriptor_with(None, referrer);
                seeding
                    .put_referrer(namespace, subject, referrer, Some(&descriptor))
                    .await
            }))
            .await
            .unwrap();
        }
        referrers.sort();

        let dir = namespace.referrer_record_dir(&subject());
        let (counted, count) = counting_metadata_store(
            seeding.object_store().clone(),
            move |op| matches!(op, StoreOp::List { prefix } if *prefix == dir),
        );
        let registry = create_test_registry(case.blob_store(), counted);
        let page_size = usize::from(DEFAULT_PAGE_SIZE);
        let page = registry
            .list_referrers(
                None,
                &GetReferrersRequest {
                    namespace,
                    digest: subject(),
                    artifact_type: None,
                    last: Some(referrers[referrers.len() - page_size - 1].to_string()),
                },
            )
            .await
            .unwrap();

        let served: Vec<&Digest> = page.items.iter().map(|referrer| &referrer.digest).collect();
        let expected: Vec<&Digest> = referrers[referrers.len() - page_size..].iter().collect();
        assert_eq!(served, expected);
        assert_eq!(page.next_token, None);
        assert_eq!(
            count.load(Ordering::SeqCst),
            1,
            "a page must not list the records before its cursor"
        );
    }

    /// A filter that drops a whole page's worth of candidates must not answer
    /// with a short page while matches remain: the walk carries on past them.
    #[tokio::test]
    async fn filtered_referrer_pages_fill_past_what_the_filter_drops() {
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        let wanted = "application/vnd.wanted";

        // Enough that the dropped stretch alone covers a full page, so a page
        // cut over the candidates would answer with nothing at all.
        let dropped = usize::from(DEFAULT_PAGE_SIZE);
        let matching = 50;
        let mut digests: Vec<Digest> = (0..dropped + matching)
            .map(|index| Digest::sha256_of_bytes(index.to_le_bytes()))
            .collect();
        digests.sort_by_key(ToString::to_string);

        let mut expected = Vec::new();
        for (position, digest) in digests.iter().enumerate() {
            let artifact_type = if position < dropped {
                "application/vnd.other"
            } else {
                expected.push(digest.to_string());
                wanted
            };
            create_referrer_link(
                &registry.metadata_store,
                &referrer_namespace(),
                digest,
                Some(descriptor_with(Some(artifact_type), digest)),
            )
            .await;
        }

        let page = registry
            .list_referrers(
                None,
                &GetReferrersRequest {
                    namespace: referrer_namespace(),
                    digest: subject(),
                    artifact_type: Some(media_type(wanted)),
                    last: None,
                },
            )
            .await
            .unwrap();

        let served: Vec<String> = page.items.iter().map(|d| d.digest.to_string()).collect();
        assert_eq!(
            served, expected,
            "the page must hold every match, not stop at the dropped stretch"
        );
        assert!(
            page.next_token.is_none(),
            "nothing remains after the last match, so no next page is advertised"
        );
    }

    /// Referrers recorded without a descriptor resolve from their manifest
    /// bodies, sorted by digest, and an artifact-type filter keeps only its
    /// matches.
    #[tokio::test]
    async fn test_list_referrers() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-repo").unwrap();
            let subject = Digest::sha256_of_bytes(b"base manifest content");

            let mut expected = Vec::new();
            for (index, artifact_type) in ["sbom", "sbom", "signature"].iter().enumerate() {
                let artifact_type = format!("application/vnd.example.{artifact_type}");
                let content = format!(
                    r#"{{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","subject":{{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":"{subject}","size":123}},"artifactType":"{artifact_type}","config":{{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","size":7023}},"layers":[],"annotations":{{"index":"{index}"}}}}"#
                );
                let referrer = put_blob_direct(&test_case.blob_store(), content.as_bytes()).await;
                registry
                    .metadata_store
                    .put_referrer(namespace, &subject, &referrer, None)
                    .await
                    .unwrap();
                expected.push(Descriptor {
                    media_type: media_type("application/vnd.oci.image.manifest.v1+json"),
                    digest: referrer,
                    size: content.len() as u64,
                    annotations: HashMap::from([("index".to_string(), index.to_string())]),
                    artifact_type: Some(media_type(&artifact_type)),
                    platform: None,
                });
            }
            expected.sort_by(|a, b| a.digest.cmp(&b.digest));

            let listed = async |artifact_type: Option<&str>| {
                registry
                    .list_referrers(
                        None,
                        &GetReferrersRequest {
                            artifact_type: artifact_type.map(media_type),
                            ..referrers_request(namespace, &subject)
                        },
                    )
                    .await
                    .unwrap()
                    .items
            };
            assert_eq!(listed(None).await, expected);
            let sboms = listed(Some("application/vnd.example.sbom")).await;
            assert_eq!(sboms.len(), 2, "{sboms:?}");
            assert_eq!(listed(Some("application/vnd.non-existent")).await, []);
        })
        .await;
    }

    /// A stored descriptor is served as recorded, with no manifest body to read.
    #[tokio::test]
    async fn test_list_referrers_with_stored_descriptor() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = &Namespace::try_new("test-stored-descriptor").unwrap();
            let base_digest = Digest::sha256_of_bytes(b"base manifest content");
            let referrer_digest = Digest::sha256_of_bytes(b"never stored");
            let descriptor = Descriptor {
                media_type: media_type("application/vnd.oci.image.manifest.v1+json"),
                digest: referrer_digest.clone(),
                size: 1234,
                annotations: HashMap::new(),
                artifact_type: Some(media_type("application/vnd.example.test-artifact")),
                platform: None,
            };
            registry
                .metadata_store
                .put_referrer(namespace, &base_digest, &referrer_digest, Some(&descriptor))
                .await
                .unwrap();

            let referrers = registry
                .list_referrers(None, &referrers_request(namespace, &base_digest))
                .await
                .unwrap();
            assert_eq!(referrers.items, [descriptor]);
        })
        .await;
    }
}
