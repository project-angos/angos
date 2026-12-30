//! The `/v2/_angos` admin surface: repository and namespace info for the web UI,
//! plus the durable job list/retry/delete endpoints.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::num::{NonZeroU16, NonZeroUsize};
use std::ops::Range;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use futures_util::stream::{self, StreamExt, TryStreamExt};
use tokio::try_join;
use tracing::{instrument, warn};

use angos_extension_service::{
    AccessEntry, DeleteJobRequest, FailedJobEntry, FailedJobsBody, JobEntry, JobsBody,
    ListJobsRequest, ListNamespacesRequest, ListPullsRequest, ManifestEntry, NamespaceInfo,
    NamespacesBody, PageRequest, ParentRef, PullsBody, ReferrerInfo, RepositoriesBody,
    RepositoryInfo, RetryJobRequest, RevisionSelection, RevisionSort, RevisionsBody, SortOrder,
    UploadEntry, UploadsBody,
};
use angos_oci::request::GetReferrersRequest;
use angos_oci::{
    Content, Descriptor, Digest, IN_TOTO_PREDICATE_TYPE, Manifest, Namespace, Platform, Tag,
    UploadSessionId, namespace_belongs_to,
};
use angos_oci_service::NoContent;
use angos_storage::Page;

use crate::configuration::RegexPattern;
use crate::configuration::global::NamespaceCounts;
use crate::jobs::store::{Error as JobStoreError, parse_not_before};
use crate::registry::content_discovery::DEFAULT_PAGE_SIZE;
use crate::registry::metadata_store::LinkKind;
use crate::registry::{Error, Registry};
use crate::scan::SCAN_ANNOTATION_PREFIX;

/// Bounds the per-namespace stat fan-out so a repository with many namespaces
/// does not open one request per namespace at once.
const NAMESPACE_STAT_CONCURRENCY: usize = 32;

/// Manifests whose analysis the revision listing keeps in memory per replica.
pub const DEFAULT_REVISION_CACHE_ENTRIES: NonZeroUsize =
    NonZeroUsize::MIN.saturating_add(100_000 - 1);

/// Bound on the manifest body bytes the cached analyses were read from, per
/// replica.
const REVISION_CACHE_BYTES: usize = 256 * 1024 * 1024;

struct RepositoryConfig {
    pull_through_cache: bool,
    upstream_urls: Vec<String>,
    immutable_tags: bool,
    immutable_tags_exclusions: Vec<RegexPattern>,
}

/// A child descriptor that points back at a `subject` via the Docker reference
/// digest annotation.
struct DockerReferrerCandidate {
    subject: Digest,
    child_digest: Digest,
    /// Annotations are not yet enriched with the in-toto predicate type; the
    /// caller does that from the child's own analysis.
    info: ReferrerInfo,
}

/// What the revisions listing gathers over the whole namespace, in three
/// walks and one cached analysis per revision, to place every revision
/// before it reads anything for the entries it serves.
struct ListingInputs {
    revisions: Vec<Digest>,
    digest_to_tags: HashMap<Digest, Vec<Tag>>,
    /// Every referrer record, keyed by subject.
    referrers_by_subject: HashMap<Digest, Vec<Digest>>,
    /// The analysis of each revision whose body read.
    analyses: HashMap<Digest, Arc<ManifestAnalysis>>,
}

/// The children an index body lists, none for any other manifest, and the
/// in-toto predicate an attestation's layers carry. A digest fixes its body,
/// so an analysis never goes stale.
pub struct ManifestAnalysis {
    /// Index children that are not referrers, each paired with its platform.
    parent_links: Vec<(Digest, Option<Platform>)>,
    referrer_candidates: Vec<DockerReferrerCandidate>,
    in_toto_predicate: Option<String>,
    /// Length of the body, which bounds what the analysis holds.
    body_len: usize,
}

/// Partitions an index's child descriptors into parent-links and Docker-style
/// referrer candidates, the children whose reference digest annotation parses.
/// A child listed twice keeps its first parent-link only.
fn analyze_manifest(manifest: &Manifest, body_len: usize) -> ManifestAnalysis {
    let mut parent_links = Vec::new();
    let mut referrer_candidates = Vec::new();
    if let Content::Index { manifests } = &manifest.content {
        let mut linked = HashSet::new();
        for child in manifests {
            match child.docker_reference_subject() {
                Some(subject) => {
                    // The index's pusher wrote these annotations, not the scan job.
                    let mut info = ReferrerInfo::from(child);
                    info.annotations
                        .retain(|key, _| !key.starts_with(SCAN_ANNOTATION_PREFIX));
                    referrer_candidates.push(DockerReferrerCandidate {
                        subject,
                        child_digest: child.digest.clone(),
                        info,
                    });
                }
                None => {
                    if linked.insert(&child.digest) {
                        parent_links.push((child.digest.clone(), child.platform.clone()));
                    }
                }
            }
        }
    }
    ManifestAnalysis {
        parent_links,
        referrer_candidates,
        in_toto_predicate: manifest.in_toto_predicate_type().map(str::to_string),
        body_len,
    }
}

/// Adds `read` to `cache`, emptying it whole first when it would pass
/// `capacity` entries or [`REVISION_CACHE_BYTES`] of body, which only costs a
/// namespace larger than the cache its saving. An analysis that does not fit
/// an empty cache stays out.
fn cache_analyses(
    cache: &mut HashMap<Digest, Arc<ManifestAnalysis>>,
    read: &[(Digest, Arc<ManifestAnalysis>)],
    capacity: usize,
) {
    if read.is_empty() {
        return;
    }
    let mut bytes: usize = cache.values().map(|analysis| analysis.body_len).sum();
    let incoming: usize = read.iter().map(|(_, analysis)| analysis.body_len).sum();
    if cache.len() + read.len() > capacity || bytes + incoming > REVISION_CACHE_BYTES {
        cache.clear();
        bytes = 0;
    }
    for (digest, analysis) in read {
        if cache.len() < capacity && bytes + analysis.body_len <= REVISION_CACHE_BYTES {
            bytes += analysis.body_len;
            cache.insert(digest.clone(), analysis.clone());
        }
    }
}

/// Each child's parents, with the platform each lists it under.
type ChildParents = HashMap<Digest, Vec<(Digest, Option<Platform>)>>;

/// The parents of each `served` revision, and the Docker-style referrers of
/// each `served` subject, each with the in-toto predicate its child's
/// analysis found.
fn build_parent_and_referrer_maps(
    revisions: &[Digest],
    analyses: &HashMap<Digest, Arc<ManifestAnalysis>>,
    served: &HashSet<&Digest>,
) -> (ChildParents, HashMap<Digest, Vec<ReferrerInfo>>) {
    // Walked in revision order so each entry's parents are deterministic.
    let mut child_to_parents = ChildParents::new();
    let mut docker_referrers: HashMap<Digest, Vec<ReferrerInfo>> = HashMap::new();
    for digest in revisions {
        let Some(manifest) = analyses.get(digest) else {
            continue;
        };
        for (child, platform) in &manifest.parent_links {
            if served.contains(child) {
                child_to_parents
                    .entry(child.clone())
                    .or_default()
                    .push((digest.clone(), platform.clone()));
            }
        }
        for candidate in &manifest.referrer_candidates {
            if !served.contains(&candidate.subject) {
                continue;
            }
            let mut info = candidate.info.clone();
            if let Some(predicate) = analyses
                .get(&candidate.child_digest)
                .and_then(|child| child.in_toto_predicate.clone())
            {
                info.annotations
                    .insert(IN_TOTO_PREDICATE_TYPE.to_string(), predicate);
            }
            docker_referrers
                .entry(candidate.subject.clone())
                .or_default()
                .push(info);
        }
    }
    (child_to_parents, docker_referrers)
}

/// Reads one job record per storage key, keeping the keyset (time) order; a
/// record gone or unreadable mid-scan is skipped rather than failing the page.
async fn read_job_page<T, Fut>(
    storage_keys: Vec<String>,
    concurrency: usize,
    read: impl Fn(String) -> Fut,
) -> Result<Vec<T>, Error>
where
    Fut: Future<Output = Result<T, JobStoreError>>,
{
    let read = &read;
    stream::iter(storage_keys)
        .map(|storage_key| async move {
            match read(storage_key.clone()).await {
                Ok(entry) => Ok(Some(entry)),
                Err(JobStoreError::NotFound) => Ok(None),
                // Failing the page here would hide every other job on it.
                Err(JobStoreError::Corrupt(e)) => {
                    warn!("admin: skipping unreadable job record '{storage_key}': {e}");
                    Ok(None)
                }
                Err(e) => Err(Error::from(e)),
            }
        })
        .buffered(concurrency)
        .try_filter_map(|entry| async move { Ok(entry) })
        .try_collect()
        .await
}

/// The `ParentRef` list for `digest`, empty when it has no recorded parents.
fn parent_refs_for(
    digest: &Digest,
    child_to_parents: &HashMap<Digest, Vec<(Digest, Option<Platform>)>>,
) -> Vec<ParentRef> {
    child_to_parents.get(digest).map_or_default(|parents| {
        parents
            .iter()
            .map(|(parent_digest, platform)| ParentRef {
                digest: parent_digest.to_string(),
                platform: platform.clone(),
            })
            .collect()
    })
}

/// The tags of each tagged parent in `child_to_parents`, cloned once per
/// parent however many children name it.
fn parent_tags_of(
    child_to_parents: &HashMap<Digest, Vec<(Digest, Option<Platform>)>>,
    digest_to_tags: &HashMap<Digest, Vec<Tag>>,
) -> HashMap<String, Vec<Tag>> {
    let parents: HashSet<&Digest> = child_to_parents
        .values()
        .flatten()
        .map(|(parent, _)| parent)
        .collect();
    parents
        .into_iter()
        .filter_map(|parent| Some((parent.to_string(), digest_to_tags.get(parent)?.clone())))
        .collect()
}

/// `ordering` as a listing sorted in `order` reads it.
fn directed(ordering: Ordering, order: SortOrder) -> Ordering {
    match order {
        SortOrder::Asc => ordering,
        SortOrder::Desc => ordering.reverse(),
    }
}

/// The rows of `total` that `page` covers, and the next page's offset while
/// rows remain past it.
fn page_range(total: usize, page: PageRequest) -> (Range<usize>, Option<u32>) {
    let start = usize::try_from(page.offset)
        .unwrap_or(usize::MAX)
        .min(total);
    let end = start
        .saturating_add(usize::from(
            page.n.map_or(DEFAULT_PAGE_SIZE, NonZeroU16::get),
        ))
        .min(total);
    let next = (end < total).then(|| u32::try_from(end).unwrap_or(u32::MAX));
    (start..end, next)
}

/// `top` and the revisions it holds that `seen` lacks, in serving order.
fn reach(holds: &[Vec<usize>], top: usize, seen: &mut HashSet<usize>) -> Vec<usize> {
    let mut reached = Vec::new();
    let mut pending = vec![top];
    while let Some(index) = pending.pop() {
        if seen.insert(index) {
            reached.push(index);
            pending.extend(holds[index].iter().rev());
        }
    }
    reached
}

/// Whether the lowercase `filter` names `digest`, or one of its tags.
fn revision_matches(inputs: &ListingInputs, digest: &Digest, filter: &str) -> bool {
    // A digest matches from its start, as it is shown shortened, and from 4
    // characters: fewer would match hashes at random.
    let hash = filter.rsplit_once(':').map_or(filter, |(_, hash)| hash);
    (hash.len() >= 4 && digest.hash().starts_with(hash))
        || inputs.digest_to_tags.get(digest).is_some_and(|tags| {
            tags.iter()
                .any(|tag| tag.as_ref().to_lowercase().contains(filter))
        })
}

/// Which of `inputs.revisions` a listing serves, in order, with the top-level
/// count and the next page's offset. A top-level revision is one no other
/// holds, as the web UI nests them: each selected one is followed by what it
/// holds, its platform manifests and referrers, so a page renders whole.
fn select_revisions(
    inputs: &ListingInputs,
    selection: &RevisionSelection,
) -> (Vec<usize>, usize, Option<u32>) {
    let revisions = &inputs.revisions;
    let position: HashMap<&Digest, usize> = revisions
        .iter()
        .enumerate()
        .map(|(index, digest)| (digest, index))
        .collect();
    let mut holds: Vec<Vec<usize>> = vec![Vec::new(); revisions.len()];
    // A self-reference holds nothing, or the revision would list nowhere.
    let mut add_hold = |holder: &Digest, held: &Digest| {
        if let (Some(&holder), Some(&held)) = (position.get(holder), position.get(held))
            && holder != held
        {
            holds[holder].push(held);
        }
    };
    for digest in revisions {
        let Some(analysis) = inputs.analyses.get(digest) else {
            continue;
        };
        for (child, _) in &analysis.parent_links {
            add_hold(digest, child);
        }
        for candidate in &analysis.referrer_candidates {
            add_hold(&candidate.subject, &candidate.child_digest);
        }
    }
    // A subject holds the referrers its first page serves; any past it list
    // on their own.
    for (subject, referrers) in &inputs.referrers_by_subject {
        let mut first_page: Vec<&Digest> = referrers.iter().collect();
        first_page.sort();
        first_page.truncate(usize::from(DEFAULT_PAGE_SIZE));
        for referrer in first_page {
            add_hold(subject, referrer);
        }
    }

    let (tops, total, next) = match selection {
        RevisionSelection::Digest(digest) => {
            let tops: Vec<usize> = position.get(digest).copied().into_iter().collect();
            let total = tops.len();
            (tops, total, None)
        }
        &RevisionSelection::Page {
            sort,
            order,
            ref filter,
            page,
        } => {
            let held: HashSet<usize> = holds.iter().flatten().copied().collect();
            let mut tops: Vec<usize> = (0..revisions.len())
                .filter(|index| !held.contains(index))
                .collect();
            // Revisions holding each other in a cycle are all held, so the
            // first of a cycle no top-level revision reaches stands for it.
            let mut seen = HashSet::new();
            for &top in &tops {
                reach(&holds, top, &mut seen);
            }
            for index in 0..revisions.len() {
                if !reach(&holds, index, &mut seen).is_empty() {
                    tops.push(index);
                }
            }
            if !filter.is_empty() {
                let filter = filter.to_lowercase();
                tops.retain(|&top| {
                    reach(&holds, top, &mut HashSet::new())
                        .into_iter()
                        .any(|index| revision_matches(inputs, &revisions[index], &filter))
                });
            }
            tops.sort_unstable();
            let first_tag = |index: usize| {
                inputs
                    .digest_to_tags
                    .get(&revisions[index])
                    .and_then(|tags| tags.first())
            };
            // A tag sort keeps the untagged last in either order, in revision
            // order.
            tops.sort_by(|&a, &b| match sort {
                RevisionSort::Digest => directed(revisions[a].cmp(&revisions[b]), order),
                RevisionSort::Tag => match (first_tag(a), first_tag(b)) {
                    (Some(a), Some(b)) => directed(a.cmp(b), order),
                    (a, b) => a.is_none().cmp(&b.is_none()),
                },
            });
            let total = tops.len();
            let (range, next) = page_range(total, page);
            (tops[range].to_vec(), total, next)
        }
    };

    // An entry two selected ones hold is served once, under the first.
    let mut served = Vec::new();
    let mut seen = HashSet::new();
    for top in tops {
        served.extend(reach(&holds, top, &mut seen));
    }
    (served, total, next)
}

impl Registry {
    #[instrument(skip(self, visibility))]
    pub async fn handle_list_repositories(
        &self,
        order: SortOrder,
        filter: &str,
        page: PageRequest,
        visibility: &(dyn Fn(&Namespace) -> bool + Sync),
    ) -> Result<RepositoriesBody, Error> {
        // One walk bucketed in memory: listing per repository would re-scan the
        // whole store once per configured repository.
        let all_namespaces = self.collect_namespaces(None).await?;

        // Visible content is the whole criterion: testing the repository's own
        // name would read a namespace policy against a name that is none.
        // The filter reads whole names too, so a repository is found by what it
        // holds, and its count is of the namespaces that match.
        let filter = filter.to_lowercase();
        let mut namespace_counts: HashMap<&str, usize> = HashMap::new();
        for namespace in &all_namespaces {
            if let Some(name) = self.resolver.owner(namespace)
                && namespace.as_ref().contains(&filter)
                && visibility(namespace)
            {
                *namespace_counts.entry(name).or_default() += 1;
            }
        }

        let mut repositories = Vec::with_capacity(namespace_counts.len());
        for (name, namespace_count) in namespace_counts {
            let config = self.repository_config(name);
            repositories.push(RepositoryInfo {
                name: name.to_string(),
                namespace_count,
                pull_through_cache: config.pull_through_cache,
                upstream_urls: config.upstream_urls,
                immutable_tags: config.immutable_tags,
            });
        }

        repositories.sort_by(|a, b| directed(a.name.cmp(&b.name), order));
        let total = repositories.len();
        let (range, next) = page_range(total, page);

        Ok(RepositoriesBody {
            repositories: repositories.drain(range).collect(),
            total,
            next,
        })
    }

    #[instrument(skip(self, visibility))]
    pub async fn handle_list_namespaces(
        &self,
        request: ListNamespacesRequest,
        visibility: &(dyn Fn(&Namespace) -> bool + Sync),
    ) -> Result<NamespacesBody, Error> {
        let ListNamespacesRequest {
            repository,
            under,
            order,
            filter,
            page,
        } = request;
        let filter = filter.to_lowercase();
        let scope = under.as_ref().unwrap_or(&repository);
        let repository = repository.as_ref();
        if !namespace_belongs_to(scope.as_ref(), repository) {
            return Err(Error::NameUnknown);
        }
        if self.resolver.owner(repository) != Some(repository) {
            return Err(Error::NameUnknown);
        }
        let namespace_names = self.collect_namespaces(Some(scope.as_ref())).await?;

        // Filtering before the counts keeps a namespace the caller may not see
        // from costing three reads.
        let mut visible: Vec<Namespace> = namespace_names
            .into_iter()
            .filter(|name| visibility(name))
            .collect();

        // Nothing visible in scope answers as an absent repository, so an empty
        // listing cannot tell a repository that holds nothing from one held
        // back, and the upstreams and tag rules below stay with the content
        // they describe.
        if visible.is_empty() {
            return Err(Error::NameUnknown);
        }
        // `under` lists what nests below it, not itself. The filter comes after
        // the check above: a name that matches nothing is no absent repository.
        visible.retain(|name| Some(name) != under.as_ref() && name.as_ref().contains(&filter));
        visible.sort_by(|a, b| directed(a.cmp(b), order));
        let total = visible.len();
        let (range, next) = page_range(total, page);

        // Counting the page alone is what paging saves: the counts are three
        // enumerations per namespace, the names one walk for the whole scope.
        let counts = self.config.namespace_counts;
        let namespaces: Vec<NamespaceInfo> = stream::iter(visible.drain(range))
            .map(|name| async move {
                if counts == NamespaceCounts::Omitted {
                    return Ok(NamespaceInfo {
                        name: name.to_string(),
                        tag_count: None,
                        manifest_count: None,
                        upload_count: None,
                    });
                }
                // The three counts read disjoint prefixes, so they go out together
                // rather than paying one round trip after another per namespace.
                let (tag_count, manifest_count, upload_count) = try_join!(
                    self.metadata_store
                        .stream_live_tags(&name, None)
                        .try_fold(0usize, |count, _| async move { Ok(count + 1) }),
                    self.metadata_store
                        .stream_revisions(&name)
                        .try_fold(0usize, |count, _| async move { Ok(count + 1) }),
                    self.blob_store
                        .stream_uploads(&name)
                        .try_fold(0usize, |count, _| async move { Ok(count + 1) }),
                )?;
                Ok::<_, Error>(NamespaceInfo {
                    name: name.to_string(),
                    tag_count: Some(tag_count),
                    manifest_count: Some(manifest_count),
                    upload_count: Some(upload_count),
                })
            })
            .buffered(NAMESPACE_STAT_CONCURRENCY)
            .try_collect()
            .await?;

        let config = self.repository_config(repository);

        Ok(NamespacesBody {
            repository: repository.to_string(),
            namespaces,
            pull_through_cache: config.pull_through_cache,
            upstream_urls: config.upstream_urls,
            immutable_tags: config.immutable_tags,
            immutable_tags_exclusions: config
                .immutable_tags_exclusions
                .iter()
                .map(|pattern| pattern.as_source().to_string())
                .collect(),
            total,
            next,
        })
    }

    #[instrument(skip(self))]
    pub async fn handle_list_revisions(
        &self,
        namespace: &Namespace,
        selection: RevisionSelection,
    ) -> Result<RevisionsBody, Error> {
        // Placing each revision takes the whole namespace: three walks, which
        // go out together, and each revision's analysis, cached once read.
        // Every other read is for the served entries alone.
        let (revisions, digest_to_tags, referrers_by_subject) = try_join!(
            self.metadata_store
                .stream_revisions(namespace)
                .try_collect::<Vec<Digest>>(),
            self.build_digest_to_tags_map(namespace),
            self.metadata_store.collect_referrers(namespace),
        )?;
        let analyses = self.analyze_revisions(&revisions).await;
        let inputs = ListingInputs {
            revisions,
            digest_to_tags,
            referrers_by_subject,
            analyses,
        };
        let (served, total, next) = select_revisions(&inputs, &selection);
        let (manifests, parent_tags) = self
            .build_manifest_entries(namespace, &served, inputs)
            .await;

        Ok(RevisionsBody {
            name: namespace.to_string(),
            manifests,
            parent_tags,
            total,
            next,
        })
    }

    /// The newest recorded pulls of one tag or revision, newest first.
    #[instrument(skip(self))]
    pub async fn handle_list_pulls(&self, request: ListPullsRequest) -> Result<PullsBody, Error> {
        let ListPullsRequest {
            namespace,
            reference,
            page: PageRequest { offset, n },
        } = request;
        let n = n.map_or(DEFAULT_PAGE_SIZE, NonZeroU16::get);
        let (entries, more) = self
            .metadata_store
            .read_access_entries(
                &namespace,
                &LinkKind::from(&reference),
                usize::try_from(offset).unwrap_or(usize::MAX),
                usize::from(n),
            )
            .await?;
        let next =
            more.then(|| offset.saturating_add(u32::try_from(entries.len()).unwrap_or(u32::MAX)));
        let entries: Vec<AccessEntry> = entries
            .into_iter()
            .map(|entry| AccessEntry {
                client: entry.client,
                client_ip: entry.client_ip,
                method: entry.method,
                at: entry.at,
            })
            .collect();

        let history = self.metadata_store.settings.pull_history;
        Ok(PullsBody {
            target: reference.to_string(),
            max_pulls: history.max_pulls.get(),
            max_age_secs: history.max_age_secs,
            entries,
            next,
        })
    }

    #[instrument(skip(self))]
    pub async fn handle_list_uploads(
        &self,
        namespace: &Namespace,
        page: PageRequest,
    ) -> Result<UploadsBody, Error> {
        let mut session_ids: Vec<UploadSessionId> = self
            .blob_store
            .stream_uploads(namespace)
            .try_collect()
            .await?;
        session_ids.sort();
        let total = session_ids.len();
        let (range, next) = page_range(total, page);

        // `buffered` keeps the sorted order; an upload whose summary read fails
        // (reaped mid-listing) is skipped.
        let uploads: Vec<UploadEntry> = stream::iter(session_ids.drain(range))
            .map(|session_id| async move {
                let summary = self
                    .blob_store
                    .upload_summary(namespace, &session_id)
                    .await
                    .ok()?;
                Some(UploadEntry {
                    session_id,
                    size: summary.size,
                    started_at: summary.started_at,
                })
            })
            .buffered(self.config.listing_read_concurrency.get())
            .filter_map(|entry| async move { entry })
            .collect()
            .await;

        Ok(UploadsBody {
            name: namespace.to_string(),
            uploads,
            total,
            next,
        })
    }

    /// One keyset page of pending or in-flight durable jobs on `queue`, where
    /// `after` is the plain storage key from a previous page's `next`. A row
    /// deleted mid-scan is silently skipped.
    #[instrument(skip(self))]
    pub async fn handle_list_jobs(&self, request: ListJobsRequest) -> Result<JobsBody, Error> {
        let ListJobsRequest { queue, n, after } = request;
        let n = n.map_or(DEFAULT_PAGE_SIZE, NonZeroU16::get);
        let page = self
            .config
            .job_queue
            .list_pending_page(queue, n, after.as_deref())
            .await?;

        let jobs = read_job_page(
            page.items,
            self.config.listing_read_concurrency.get(),
            |storage_key| async move {
                let envelope = self
                    .config
                    .job_queue
                    .read_pending(queue, &storage_key)
                    .await?;
                let not_before = parse_not_before(&storage_key).unwrap_or(envelope.created_at);
                Ok(JobEntry {
                    storage_key,
                    id: envelope.id,
                    kind: envelope.kind,
                    lock_key: envelope.lock_key.to_string(),
                    attempts: envelope.attempts,
                    max_attempts: envelope.max_attempts.unwrap_or_default(),
                    created_at: envelope.created_at,
                    not_before,
                })
            },
        )
        .await?;

        Ok(JobsBody {
            jobs,
            next: page.next_token,
        })
    }

    /// One keyset page of dead-letter jobs on `queue`; see
    /// [`Self::handle_list_jobs`] for the cursor and skip semantics.
    #[instrument(skip(self))]
    pub async fn handle_list_failed_jobs(
        &self,
        request: ListJobsRequest,
    ) -> Result<FailedJobsBody, Error> {
        let ListJobsRequest { queue, n, after } = request;
        let n = n.map_or(DEFAULT_PAGE_SIZE, NonZeroU16::get);
        let page = self
            .config
            .job_queue
            .list_failed_page(queue, n, after.as_deref())
            .await?;

        let failed = read_job_page(
            page.items,
            self.config.listing_read_concurrency.get(),
            |storage_key| async move {
                let record = self
                    .config
                    .job_queue
                    .read_failed(queue, &storage_key)
                    .await?;
                Ok(FailedJobEntry {
                    storage_key,
                    id: record.envelope.id,
                    kind: record.envelope.kind,
                    lock_key: record.envelope.lock_key.to_string(),
                    attempts: record.envelope.attempts,
                    max_attempts: record.envelope.max_attempts.unwrap_or_default(),
                    created_at: record.envelope.created_at,
                    failed_at: record.failed_at,
                    last_error: record.last_error,
                })
            },
        )
        .await?;

        Ok(FailedJobsBody {
            failed,
            next: page.next_token,
        })
    }

    /// Requeue a dead-letter job on `queue` with its attempts reset to zero; a
    /// stale key surfaces as [`Error::NotFound`].
    #[instrument(skip(self))]
    pub async fn handle_retry_job(&self, request: RetryJobRequest) -> Result<NoContent, Error> {
        self.config
            .job_queue
            .retry_failed(request.queue, request.storage_key.as_str())
            .await?;

        Ok(NoContent)
    }

    /// Delete a job on `queue` in the given partition; a stale key surfaces as
    /// [`Error::NotFound`].
    #[instrument(skip(self))]
    pub async fn handle_delete_job(&self, request: DeleteJobRequest) -> Result<NoContent, Error> {
        self.config
            .job_queue
            .delete_job(request.queue, request.state, request.storage_key.as_str())
            .await?;

        Ok(NoContent)
    }

    fn repository_config(&self, name: &str) -> RepositoryConfig {
        let global_exclusions = || self.config.global_immutable_tags_exclusions.clone();

        let Some(repo) = self.resolver.get(name) else {
            return RepositoryConfig {
                pull_through_cache: false,
                upstream_urls: Vec::new(),
                immutable_tags: self.config.global_immutable_tags,
                immutable_tags_exclusions: global_exclusions(),
            };
        };

        let upstream_urls: Vec<String> = repo
            .upstreams
            .iter()
            .map(|u| u.client.url.clone())
            .collect();
        let immutable_tags_exclusions = if repo.immutable_tags_exclusions.is_empty() {
            global_exclusions()
        } else {
            repo.immutable_tags_exclusions.clone()
        };
        RepositoryConfig {
            pull_through_cache: !upstream_urls.is_empty(),
            upstream_urls,
            immutable_tags: repo.immutable_tags || self.config.global_immutable_tags,
            immutable_tags_exclusions,
        }
    }

    /// Each revision's push time from its record, keyed by digest. A record
    /// that will not read is absent, and its revision lists without one.
    async fn read_push_times(
        &self,
        namespace: &Namespace,
        revisions: &[Digest],
    ) -> HashMap<Digest, DateTime<Utc>> {
        stream::iter(revisions.iter().cloned())
            .map(|digest| async move {
                let record = self
                    .metadata_store
                    .read_link(namespace, &LinkKind::Digest(digest.clone()))
                    .await
                    .ok()?;
                Some((digest, record.created_at?))
            })
            .buffer_unordered(self.config.listing_read_concurrency.get())
            .filter_map(|pushed| async move { pushed })
            .collect()
            .await
    }

    /// Each revision's analysis, keyed by digest, read from its body only
    /// when this replica has not cached it yet. A body that will not read is
    /// left out and uncached, so the next listing retries it.
    async fn analyze_revisions(
        &self,
        revisions: &[Digest],
    ) -> HashMap<Digest, Arc<ManifestAnalysis>> {
        let mut analyses = HashMap::with_capacity(revisions.len());
        let mut unread = Vec::new();
        {
            let cache = self.manifest_analyses.lock().await;
            for digest in revisions {
                match cache.get(digest) {
                    Some(cached) => {
                        analyses.insert(digest.clone(), cached.clone());
                    }
                    None => unread.push(digest.clone()),
                }
            }
        }

        let read: Vec<(Digest, Arc<ManifestAnalysis>)> = stream::iter(unread)
            .map(|digest| async move {
                let body = self.blob_store.read(&digest).await.ok()?;
                let manifest = Manifest::from_slice(&body).ok()?;
                Some((digest, Arc::new(analyze_manifest(&manifest, body.len()))))
            })
            .buffer_unordered(self.config.listing_read_concurrency.get())
            .filter_map(|analysis| async move { analysis })
            .collect()
            .await;

        cache_analyses(
            &mut *self.manifest_analyses.lock().await,
            &read,
            self.config.revision_cache_entries.get(),
        );
        analyses.extend(read);
        analyses
    }

    /// The entries at `served` in `inputs.revisions`, with the reads they alone
    /// need: referrer descriptors, push and pull times.
    /// Alongside, the tags of each parent the entries name.
    async fn build_manifest_entries(
        &self,
        namespace: &Namespace,
        served: &[usize],
        inputs: ListingInputs,
    ) -> (Vec<ManifestEntry>, HashMap<String, Vec<Tag>>) {
        let ListingInputs {
            revisions,
            digest_to_tags,
            referrers_by_subject,
            analyses,
        } = inputs;
        let served: Vec<Digest> = served
            .iter()
            .map(|&index| revisions[index].clone())
            .collect();
        let is_served: HashSet<&Digest> = served.iter().collect();

        let tag_names: HashSet<Tag> = digest_to_tags.values().flatten().cloned().collect();
        // A subject is any revision holding referrer records, or carrying the
        // pre-API fallback tag that holds them instead.
        let subjects: Vec<Digest> = served
            .iter()
            .filter(|digest| {
                referrers_by_subject.contains_key(*digest)
                    || tag_names.contains(&digest.referrers_fallback_tag())
            })
            .cloned()
            .collect();
        let mut subject_referrers = self
            .resolve_subject_referrers(namespace, subjects, &referrers_by_subject, &tag_names)
            .await;

        // A revision recorded as another's referrer lists as a leaf under it,
        // where no push or pull time is shown: its record goes unread.
        let leaves: HashSet<&Digest> = referrers_by_subject.values().flatten().collect();
        let roots: Vec<Digest> = served
            .iter()
            .filter(|digest| !leaves.contains(*digest))
            .cloned()
            .collect();
        let pushed_at = self.read_push_times(namespace, &roots).await;
        let (child_to_parents, mut docker_referrers) =
            build_parent_and_referrer_maps(&revisions, &analyses, &is_served);
        let parent_tags = parent_tags_of(&child_to_parents, &digest_to_tags);

        let served: Vec<(Digest, ManifestEntry)> = served
            .into_iter()
            .map(|digest| {
                let tags = digest_to_tags.get(&digest).cloned().unwrap_or_default();
                let parents = parent_refs_for(&digest, &child_to_parents);
                // The index-annotation candidates join the recorded referrers,
                // which win where both name a manifest: they carry the
                // artifact type the annotation does not.
                let mut referrers = docker_referrers.remove(&digest).unwrap_or_default();
                let mut referrers_next = None;
                if let Some(listed) = subject_referrers.remove(&digest) {
                    let listed_infos: Vec<ReferrerInfo> =
                        listed.items.iter().map(ReferrerInfo::from).collect();
                    referrers.retain(|candidate| {
                        !listed_infos
                            .iter()
                            .any(|info| info.digest == candidate.digest)
                    });
                    referrers.extend(listed_infos);
                    referrers_next = listed.next_token;
                }
                let entry = ManifestEntry {
                    digest: digest.to_string(),
                    tags,
                    parents,
                    referrers,
                    referrers_next,
                    pushed_at: pushed_at.get(&digest).copied(),
                    last_pulled_at: None,
                };
                (digest, entry)
            })
            .collect();

        // Pull times exist only while pulls are recorded: with recording off
        // every read below would list an empty directory.
        if !self.config.update_pull_time {
            let entries: Vec<ManifestEntry> = served.into_iter().map(|(_, entry)| entry).collect();
            return (entries, parent_tags);
        }
        let tags: Vec<Tag> = served
            .iter()
            .flat_map(|(_, entry)| entry.tags.clone())
            .collect();
        let tag_pulls = &self.newest_tag_pulls(namespace, tags).await;
        let leaves = &leaves;
        let entries: Vec<ManifestEntry> = stream::iter(served)
            .map(|(digest, mut entry)| async move {
                // A revision's last pull lives in its access entries; a leaf
                // shows no pull time.
                let last_pulled_at = if leaves.contains(&digest) {
                    None
                } else {
                    self.metadata_store
                        .read_access_time(namespace, &LinkKind::Digest(digest))
                        .await
                        .ok()
                        .flatten()
                };
                // A tag pull stamps the tag alone, never its revision, so the
                // tags are folded in. A moved tag carries its history to the
                // new target: acceptable for an advisory timestamp, and cheaper
                // than stamping the revision on every tag pull.
                entry.last_pulled_at = entry
                    .tags
                    .iter()
                    .filter_map(|tag| tag_pulls.get(tag).copied())
                    .chain(last_pulled_at)
                    .max();
                entry
            })
            .buffered(self.config.listing_read_concurrency.get())
            .collect()
            .await;
        (entries, parent_tags)
    }

    /// Each subject's referrers as the listing serves them. Recorded referrers
    /// that fit one page resolve straight from their records, cut as a
    /// referrers page is; any other subject takes the OCI listing path, merging
    /// the fallback tag and a pull-through upstream, so the cursor the UI
    /// follows through that path cuts the same candidates.
    async fn resolve_subject_referrers(
        &self,
        namespace: &Namespace,
        subjects: Vec<Digest>,
        referrers_by_subject: &HashMap<Digest, Vec<Digest>>,
        tag_names: &HashSet<Tag>,
    ) -> HashMap<Digest, Page<Descriptor>> {
        let upstream = self
            .repository_for_namespace(namespace)
            .filter(|repository| repository.is_pull_through());
        stream::iter(subjects)
            .map(|subject| async move {
                let mut recorded = referrers_by_subject
                    .get(&subject)
                    .cloned()
                    .unwrap_or_default();
                let listed = if recorded.len() <= usize::from(DEFAULT_PAGE_SIZE)
                    && !tag_names.contains(&subject.referrers_fallback_tag())
                {
                    recorded.sort();
                    let candidates = stream::iter(recorded).map(|referrer| Ok((referrer, None)));
                    self.fill_referrer_page(namespace, &subject, None, candidates)
                        .await
                } else {
                    let listing = GetReferrersRequest {
                        namespace: namespace.clone(),
                        digest: subject.clone(),
                        artifact_type: None,
                        last: None,
                    };
                    self.list_referrers(upstream, &listing).await
                };
                let listed = listed.unwrap_or(Page {
                    items: Vec::new(),
                    next_token: None,
                });
                (subject, listed)
            })
            .buffer_unordered(self.config.listing_read_concurrency.get())
            .collect()
            .await
    }

    /// The newest recorded pull of every tag in `tags`, keyed by tag.
    /// A tag with no recorded pull is absent rather than present and null.
    async fn newest_tag_pulls(
        &self,
        namespace: &Namespace,
        tags: Vec<Tag>,
    ) -> HashMap<Tag, DateTime<Utc>> {
        stream::iter(tags)
            .map(|tag| async move {
                let at = self
                    .metadata_store
                    .read_access_time(namespace, &LinkKind::Tag(tag.clone()))
                    .await
                    .ok()
                    .flatten()?;
                Some((tag, at))
            })
            .buffered(self.config.listing_read_concurrency.get())
            .filter_map(|pull| async move { pull })
            .collect()
            .await
    }

    async fn build_digest_to_tags_map(
        &self,
        namespace: &Namespace,
    ) -> Result<HashMap<Digest, Vec<Tag>>, Error> {
        // The listing resolves each tag, so the map costs one walk and no
        // point read; sorting it keeps each digest's tag list deterministic.
        let mut tag_links: Vec<(Tag, Digest)> = self
            .metadata_store
            .stream_live_tags(namespace, None)
            .map_ok(|(tag, metadata)| (tag, metadata.target))
            .try_collect()
            .await?;
        tag_links.sort();

        Ok(tag_links
            .into_iter()
            .fold(HashMap::new(), |mut map, (tag, digest)| {
                map.entry(digest).or_default().push(tag);
                map
            }))
    }

    /// Every namespace across both stores, sorted and deduplicated; `scope`
    /// restricts the listing to one repository's key range. The blob store's
    /// `_uploads` listing is merged to surface a namespace holding only
    /// in-progress uploads.
    ///
    /// Names come straight off the `v2/cat` index with no per-namespace
    /// content probe: an admin listing showing a name whose content was just
    /// emptied, until scrub reaps the key, is worth far more than one extra
    /// round trip per namespace.
    async fn collect_namespaces(&self, scope: Option<&str>) -> Result<Vec<Namespace>, Error> {
        let (mut namespaces, upload_namespaces) = try_join!(
            self.metadata_store.list_indexed_namespaces(scope),
            self.blob_store.collect_upload_namespaces(scope),
        )?;
        namespaces.extend(upload_namespaces);

        namespaces.sort_unstable();
        namespaces.dedup();
        Ok(namespaces)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::num::NonZeroU16;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;
    use chrono::{DateTime, Duration as ChronoDuration, Utc};
    use serde_json::{Value, json};
    use tokio::time::sleep;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use angos_cache::Config as CacheConfig;
    use angos_extension_service::{
        ListNamespacesRequest, NamespacesBody, PageRequest, RevisionSelection, RevisionSort,
        SortOrder,
    };
    use angos_oci::{
        Content, DOCKER_REFERENCE_DIGEST, Descriptor, Digest, IN_TOTO_PREDICATE_TYPE, Manifest,
        Namespace, OCI_INDEX_MEDIA_TYPE, Platform, Reference, Tag, UploadSessionId,
    };
    use angos_storage::test_util::{HookedStore, StoreHook, StoreOp};
    use angos_storage::{Error as StorageError, ObjectStore};

    use crate::configuration::global::NamespaceCounts;
    use crate::registry::admin::{
        ListPullsRequest, ListingInputs, ManifestAnalysis, REVISION_CACHE_BYTES, analyze_manifest,
        cache_analyses, parent_refs_for, select_revisions,
    };
    use crate::registry::blob_store::BlobStore;
    use crate::registry::content_discovery::DEFAULT_PAGE_SIZE;
    use crate::registry::keys::{CAT_ROOT, NamespaceExt};
    use crate::registry::manifest::DEFAULT_MAX_MANIFEST_SIZE_BYTES;
    use crate::registry::metadata_store::{LinkKind, MetadataStore};
    use crate::registry::repository::{Config as RepositoryConfig, Repository};
    use crate::registry::repository_resolver::RepositoryResolver;
    use crate::registry::test_utils::{
        FSRegistryTestCase, FsTestStack, RegistryTestCase, create_test_blob, create_test_registry,
        create_test_registry_recording_pulls, create_test_registry_with_max_manifest_size,
        create_test_repositories, for_each_backend, fs_test_stack, media_type, metadata_store_over,
        put_access_entry_at, put_blob_direct, response_json, seed_links, single_repo_resolver,
        test_job_store,
    };
    use crate::registry::{Error as RegistryError, Registry, RegistryConfig};
    use crate::test_fixtures::client::test_client_config;

    /// Listing tests that are not about visibility admit every namespace.
    const ALL_VISIBLE: fn(&Namespace) -> bool = |_| true;

    /// The first page of a revision listing in its default order.
    const FIRST_REVISIONS: RevisionSelection = RevisionSelection::Page {
        sort: RevisionSort::Tag,
        order: SortOrder::Asc,
        filter: String::new(),
        page: PageRequest { offset: 0, n: None },
    };

    /// The first page of `repository`'s namespaces in their default order.
    fn namespaces_of(repository: &str) -> ListNamespacesRequest {
        ListNamespacesRequest {
            repository: Namespace::try_new(repository).unwrap(),
            under: None,
            order: SortOrder::Asc,
            filter: String::new(),
            page: PageRequest::default(),
        }
    }

    /// Holds every intercepted read for a beat and records whether a tag-side
    /// and a revision-side read were ever in flight together. Counting reads
    /// in aggregate would not do: one count's own reads already overlap, so
    /// only a cross-count overlap distinguishes the two orderings.
    struct OverlapProbe {
        tags_in_flight: Arc<AtomicUsize>,
        revisions_in_flight: Arc<AtomicUsize>,
        overlapped: Arc<AtomicBool>,
    }

    #[async_trait]
    impl StoreHook for OverlapProbe {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
            let (StoreOp::List { prefix } | StoreOp::ListChildren { prefix }) = op else {
                return Ok(());
            };
            let (side, other) = if prefix.contains("!tag") {
                (&self.tags_in_flight, &self.revisions_in_flight)
            } else if prefix.contains("!rev") {
                (&self.revisions_in_flight, &self.tags_in_flight)
            } else {
                return Ok(());
            };

            side.fetch_add(1, Ordering::SeqCst);
            if other.load(Ordering::SeqCst) > 0 {
                self.overlapped.store(true, Ordering::SeqCst);
            }
            sleep(Duration::from_millis(20)).await;
            if other.load(Ordering::SeqCst) > 0 {
                self.overlapped.store(true, Ordering::SeqCst);
            }
            side.fetch_sub(1, Ordering::SeqCst);
            Ok(())
        }
    }

    /// A namespace's tag and manifest counts are issued together, not one after
    /// the other: on a remote store each is a round trip, and the listing pays
    /// them for every namespace it returns.
    #[tokio::test]
    async fn namespace_counts_are_issued_concurrently() {
        let case = FSRegistryTestCase::new();
        let namespace = Namespace::try_new("test-repo/counted").unwrap();
        create_test_blob(case.registry(), &namespace, b"counted").await;

        let overlapped = Arc::new(AtomicBool::new(false));
        let hooked: Arc<dyn ObjectStore> = Arc::new(HookedStore::new(
            case.metadata_store().object_store().clone(),
            OverlapProbe {
                tags_in_flight: Arc::new(AtomicUsize::new(0)),
                revisions_in_flight: Arc::new(AtomicUsize::new(0)),
                overlapped: overlapped.clone(),
            },
        ));
        let registry = create_test_registry(case.blob_store(), metadata_store_over(hooked));

        registry
            .handle_list_namespaces(namespaces_of("test-repo"), &ALL_VISIBLE)
            .await
            .unwrap();

        assert!(
            overlapped.load(Ordering::SeqCst),
            "the tag and revision counts of one namespace must be in flight together"
        );
    }

    fn digest(hex_suffix: &str) -> Digest {
        let padded = format!("{hex_suffix:0>64}");
        format!("sha256:{padded}").parse().unwrap()
    }

    #[test]
    fn analyze_manifest_partitions_mixed_children_correctly() {
        let subject = digest("beef");
        let referrer_digest = digest("cafe");
        let index_child_digest = digest("1234");

        let referrer_child = Descriptor {
            media_type: media_type("application/vnd.oci.image.manifest.v1+json"),
            digest: referrer_digest.clone(),
            size: 0,
            annotations: HashMap::from([
                (DOCKER_REFERENCE_DIGEST.to_string(), subject.to_string()),
                ("io.angos.scan.critical".to_string(), "0".to_string()),
            ]),
            artifact_type: None,
            platform: None,
        };
        let index_child = Descriptor {
            media_type: media_type("application/vnd.oci.image.manifest.v1+json"),
            digest: index_child_digest.clone(),
            size: 0,
            annotations: HashMap::new(),
            artifact_type: None,
            platform: None,
        };
        let manifest = Manifest {
            content: Content::Index {
                manifests: vec![referrer_child, index_child],
            },
            ..Manifest::default()
        };

        let analysis = analyze_manifest(&manifest, 0);
        assert_eq!(analysis.parent_links.len(), 1);
        assert_eq!(analysis.referrer_candidates.len(), 1);
        assert_eq!(analysis.parent_links[0].0, index_child_digest);
        assert_eq!(analysis.referrer_candidates[0].subject, subject);
        assert_eq!(
            analysis.referrer_candidates[0].child_digest,
            referrer_digest
        );
        assert_eq!(
            analysis.referrer_candidates[0]
                .info
                .annotations
                .keys()
                .collect::<Vec<_>>(),
            [DOCKER_REFERENCE_DIGEST],
            "only the scan job's own record may carry report annotations"
        );
    }

    /// Past its byte bound the cache empties whole, and an analysis that
    /// cannot fit an empty cache is never cached.
    #[test]
    fn the_analysis_cache_is_bounded_by_body_bytes() {
        let analysis = |body_len| {
            Arc::new(ManifestAnalysis {
                parent_links: Vec::new(),
                referrer_candidates: Vec::new(),
                in_toto_predicate: None,
                body_len,
            })
        };
        let half = REVISION_CACHE_BYTES / 2;
        let mut cache = HashMap::new();
        cache_analyses(
            &mut cache,
            &[
                (digest("1"), analysis(REVISION_CACHE_BYTES + 1)),
                (digest("2"), analysis(half)),
            ],
            10,
        );
        assert_eq!(cache.keys().collect::<Vec<_>>(), [&digest("2")]);
        cache_analyses(&mut cache, &[(digest("3"), analysis(half + 1))], 10);
        assert_eq!(cache.keys().collect::<Vec<_>>(), [&digest("3")]);
    }

    /// Each parent carries the platform it lists the child under, in the order
    /// the parents were recorded.
    #[test]
    fn parent_refs_for_keeps_each_parent_in_order() {
        let child = digest("1234");
        let (parent_a, parent_b) = (digest("aaaa"), digest("bbbb"));
        let platform = Platform {
            os: "linux".to_string(),
            architecture: "arm64".to_string(),
            ..Platform::default()
        };
        let child_to_parents = HashMap::from([(
            child.clone(),
            vec![
                (parent_b.clone(), Some(platform.clone())),
                (parent_a.clone(), None),
            ],
        )]);

        let parents: Vec<(String, Option<Platform>)> = parent_refs_for(&child, &child_to_parents)
            .into_iter()
            .map(|parent| (parent.digest, parent.platform))
            .collect();
        assert_eq!(
            parents,
            [
                (parent_b.to_string(), Some(platform)),
                (parent_a.to_string(), None),
            ]
        );
    }

    /// A child an index lists twice names that parent once, and the parent's
    /// tags are listed once beside the entries rather than in every edge.
    #[tokio::test]
    async fn a_parent_is_named_once_with_its_tags_beside_the_entries() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = Namespace::try_new("test-repo/repeated").unwrap();
            let child = digest("c1");
            let listed = json!({
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "digest": child.to_string(),
                "size": 1
            });
            let index = json!({
                "schemaVersion": 2,
                "mediaType": OCI_INDEX_MEDIA_TYPE,
                "manifests": [listed, listed]
            });
            let index_digest = put_blob_direct(
                registry.blob_store.as_ref(),
                &serde_json::to_vec(&index).unwrap(),
            )
            .await;
            seed_tagged_revision(
                &registry.metadata_store,
                &namespace,
                &index_digest,
                &["v1", "v2"],
            )
            .await;
            seed_tagged_revision(&registry.metadata_store, &namespace, &child, &[]).await;

            let body = response_json(
                registry
                    .handle_list_revisions(&namespace, RevisionSelection::Digest(child.clone()))
                    .await
                    .unwrap()
                    .into_response()
                    .unwrap(),
            )
            .await;

            assert_eq!(
                body["manifests"][0]["parents"],
                json!([{ "digest": index_digest.to_string() }])
            );
            assert_eq!(
                body["parent_tags"],
                json!({ index_digest.to_string(): ["v1", "v2"] })
            );
        })
        .await;
    }

    /// A namespace holding only an in-progress upload has no `_manifests`
    /// child, yet must still be listed with its upload count, exactly once.
    #[tokio::test]
    async fn namespaces_info_includes_upload_only_namespace() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();

            let upload_only = Namespace::try_new("test-repo/upload-only").unwrap();
            registry
                .blob_store
                .create_upload(&upload_only, &UploadSessionId::generate(), None)
                .await
                .unwrap();

            let mixed = Namespace::try_new("test-repo/mixed").unwrap();
            create_test_blob(registry, &mixed, b"mixed content").await;
            registry
                .blob_store
                .create_upload(&mixed, &UploadSessionId::generate(), None)
                .await
                .unwrap();

            let response = registry
                .handle_list_namespaces(namespaces_of("test-repo"), &ALL_VISIBLE)
                .await
                .unwrap()
                .into_response()
                .unwrap();
            let body = response_json(response).await;
            let namespaces = body["namespaces"].as_array().unwrap();

            let entries: Vec<(&str, u64, u64)> = namespaces
                .iter()
                .map(|ns| {
                    (
                        ns["name"].as_str().unwrap(),
                        ns["manifest_count"].as_u64().unwrap(),
                        ns["upload_count"].as_u64().unwrap(),
                    )
                })
                .collect();
            assert!(
                entries.contains(&("test-repo/upload-only", 0, 1)),
                "an upload-only namespace must be listed with its upload count; got: {entries:?}"
            );
            assert_eq!(
                entries
                    .iter()
                    .filter(|(name, _, _)| *name == "test-repo/mixed")
                    .count(),
                1,
                "a namespace with manifests and uploads must be listed once; got: {entries:?}"
            );

            let response = registry
                .handle_list_repositories(SortOrder::Asc, "", PageRequest::default(), &ALL_VISIBLE)
                .await
                .unwrap()
                .into_response()
                .unwrap();
            let body = response_json(response).await;
            let count = body["repositories"][0]["namespace_count"].as_u64().unwrap();
            assert_eq!(
                count, 2,
                "the repository namespace count must include the upload-only namespace"
            );
        })
        .await;
    }

    /// Visible content is the whole listing criterion: a repository is served
    /// when the caller may see something in it, and answers as an absent one
    /// otherwise, so nothing tells a hidden repository from a missing one.
    #[tokio::test]
    async fn listings_serve_only_what_holds_visible_content() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();

            let namespace = Namespace::try_new("test-repo/private").unwrap();
            let (digest, _) = create_test_blob(registry, &namespace, b"private content").await;
            seed_links(
                &registry.metadata_store,
                &namespace,
                &[(LinkKind::Tag(Tag::try_new("v1").unwrap()), digest.clone())],
            )
            .await
            .unwrap();

            let hide_all: fn(&Namespace) -> bool = |_| false;
            // Admits the namespaces but not the repository's own name, which is
            // how a policy written about namespaces reads: the repository must
            // still be served, since its content is readable.
            let namespaces_only: fn(&Namespace) -> bool = |ns| ns.as_ref() != "test-repo";

            assert!(
                matches!(
                    registry
                        .handle_list_namespaces(namespaces_of("test-repo"), &hide_all)
                        .await,
                    Err(RegistryError::NameUnknown)
                ),
                "a repository with nothing visible must answer as unknown"
            );
            let body = response_json(
                registry
                    .handle_list_repositories(SortOrder::Asc, "", PageRequest::default(), &hide_all)
                    .await
                    .unwrap()
                    .into_response()
                    .unwrap(),
            )
            .await;
            assert!(
                body["repositories"].as_array().unwrap().is_empty(),
                "a repository with nothing visible must not be listed; got: {body}"
            );

            let body = response_json(
                registry
                    .handle_list_namespaces(namespaces_of("test-repo"), &namespaces_only)
                    .await
                    .unwrap()
                    .into_response()
                    .unwrap(),
            )
            .await;
            assert_eq!(
                body["namespaces"][0]["name"], "test-repo/private",
                "readable content must list even when the repository name is not \
                 itself an admitted namespace; got: {body}"
            );

            let body = response_json(
                registry
                    .handle_list_repositories(
                        SortOrder::Asc,
                        "",
                        PageRequest::default(),
                        &namespaces_only,
                    )
                    .await
                    .unwrap()
                    .into_response()
                    .unwrap(),
            )
            .await;
            assert_eq!(
                body["repositories"][0]["name"], "test-repo",
                "the repository holding that content must list too; got: {body}"
            );
        })
        .await;
    }

    /// With no repository configured, prune keeps every namespace, so the
    /// listings group them by first path segment instead of hiding them all.
    #[tokio::test]
    async fn listings_group_by_first_segment_without_configured_repositories() {
        for_each_backend(async |test_case| {
            let metadata_store = test_case.metadata_store();
            let registry = Registry::new(
                test_case.blob_store(),
                metadata_store.clone(),
                Arc::new(RepositoryResolver::try_new(Arc::new(HashMap::new())).unwrap()),
                RegistryConfig::new(test_job_store(&metadata_store)),
            );
            for name in ["solo", "team-a/app", "team-a/lib/x", "team-b/svc"] {
                let namespace = Namespace::try_new(name).unwrap();
                seed_tagged_revision(&metadata_store, &namespace, &digest("d1"), &["v1"]).await;
            }

            let body = registry
                .handle_list_repositories(SortOrder::Asc, "", PageRequest::default(), &ALL_VISIBLE)
                .await
                .unwrap();
            let repositories: Vec<(&str, usize)> = body
                .repositories
                .iter()
                .map(|repository| (repository.name.as_str(), repository.namespace_count))
                .collect();
            assert_eq!(repositories, [("solo", 1), ("team-a", 2), ("team-b", 1)]);

            let body = registry
                .handle_list_repositories(
                    SortOrder::Asc,
                    "LIB",
                    PageRequest::default(),
                    &ALL_VISIBLE,
                )
                .await
                .unwrap();
            let repositories: Vec<(&str, usize)> = body
                .repositories
                .iter()
                .map(|repository| (repository.name.as_str(), repository.namespace_count))
                .collect();
            assert_eq!(
                repositories,
                [("team-a", 1)],
                "a repository is found by a namespace it holds, and counts the matching ones"
            );

            let body = registry
                .handle_list_namespaces(namespaces_of("team-a"), &ALL_VISIBLE)
                .await
                .unwrap();
            let names: Vec<&str> = body.namespaces.iter().map(|ns| ns.name.as_str()).collect();
            assert_eq!(names, ["team-a/app", "team-a/lib/x"]);

            assert!(
                matches!(
                    registry
                        .handle_list_namespaces(namespaces_of("team-a/lib"), &ALL_VISIBLE)
                        .await,
                    Err(RegistryError::NameUnknown)
                ),
                "only a first segment names an unconfigured repository"
            );
        })
        .await;
    }

    /// Tags are counted from the tag directory, not derived from revisions: the
    /// seeded namespace carries two tags and no revision.
    #[tokio::test]
    async fn namespaces_info_counts_tags_not_manifests() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();

            let namespace = Namespace::try_new("test-repo/multi-tag").unwrap();
            let (digest, _) = create_test_blob(registry, &namespace, b"multi tag content").await;
            seed_links(
                &registry.metadata_store,
                &namespace,
                &[(LinkKind::Tag(Tag::try_new("v1.0").unwrap()), digest.clone())],
            )
            .await
            .unwrap();

            let response = registry
                .handle_list_namespaces(namespaces_of("test-repo"), &ALL_VISIBLE)
                .await
                .unwrap()
                .into_response()
                .unwrap();
            let body = response_json(response).await;
            let entry = body["namespaces"]
                .as_array()
                .unwrap()
                .iter()
                .find(|ns| ns["name"] == "test-repo/multi-tag")
                .expect("the seeded namespace must be listed");

            assert_eq!(entry["tag_count"], 2, "both tags must be counted: {entry}");
            assert_eq!(
                entry["manifest_count"], 0,
                "the counts come from different sources: {entry}"
            );
        })
        .await;
    }

    /// With `namespace_counts` off, the listing names each namespace and
    /// leaves its counts out rather than reporting zeros.
    #[tokio::test]
    async fn namespaces_info_omits_counts_when_disabled() {
        for_each_backend(async |test_case| {
            let metadata_store = test_case.metadata_store();
            let registry = Registry::new(
                test_case.blob_store(),
                metadata_store.clone(),
                Arc::new(RepositoryResolver::try_new(create_test_repositories()).unwrap()),
                RegistryConfig {
                    namespace_counts: NamespaceCounts::Omitted,
                    ..RegistryConfig::new(test_job_store(&metadata_store))
                },
            );
            let namespace = Namespace::try_new("test-repo/uncounted").unwrap();
            let (digest, _) = create_test_blob(&registry, &namespace, b"uncounted").await;
            seed_links(
                &registry.metadata_store,
                &namespace,
                &[(LinkKind::Tag(Tag::try_new("v1").unwrap()), digest)],
            )
            .await
            .unwrap();

            let response = registry
                .handle_list_namespaces(namespaces_of("test-repo"), &ALL_VISIBLE)
                .await
                .unwrap()
                .into_response()
                .unwrap();
            let body = response_json(response).await;
            let entry = body["namespaces"]
                .as_array()
                .unwrap()
                .iter()
                .find(|ns| ns["name"] == "test-repo/uncounted")
                .expect("the namespace must still be listed");

            for count in ["tag_count", "manifest_count", "upload_count"] {
                assert!(
                    entry.get(count).is_none(),
                    "{count} must be omitted: {entry}"
                );
            }
        })
        .await;
    }

    /// Pages count top-level revisions, and each carries the platform manifest
    /// it holds and that manifest's referrer, however the rows are ordered.
    #[test]
    fn select_revisions_pages_top_level_entries_with_what_they_hold() {
        let (index, child, attestation, top, untagged) = (
            digest("1"),
            digest(&"2".repeat(64)),
            digest("3"),
            digest("4"),
            digest("5"),
        );
        let tagged =
            |digest: &Digest, tag: &str| (digest.clone(), vec![Tag::try_new(tag).unwrap()]);
        let inputs = ListingInputs {
            revisions: vec![
                index.clone(),
                child.clone(),
                attestation.clone(),
                top.clone(),
                untagged,
            ],
            digest_to_tags: HashMap::from([tagged(&index, "b"), tagged(&top, "a")]),
            referrers_by_subject: HashMap::from([(child.clone(), vec![attestation])]),
            analyses: HashMap::from([(
                index,
                Arc::new(ManifestAnalysis {
                    parent_links: vec![(child.clone(), None)],
                    referrer_candidates: Vec::new(),
                    in_toto_predicate: None,
                    body_len: 0,
                }),
            )]),
        };
        let page = |offset, n| RevisionSelection::Page {
            sort: RevisionSort::Tag,
            order: SortOrder::Asc,
            filter: String::new(),
            page: PageRequest {
                offset,
                n: NonZeroU16::new(n),
            },
        };

        assert_eq!(
            select_revisions(&inputs, &page(0, 2)),
            (vec![3, 0, 1, 2], 3, Some(2))
        );
        assert_eq!(select_revisions(&inputs, &page(2, 2)), (vec![4], 3, None));
        let filtered = |filter: &str| {
            let selection = RevisionSelection::Page {
                sort: RevisionSort::Tag,
                order: SortOrder::Asc,
                filter: filter.to_string(),
                page: PageRequest::default(),
            };
            select_revisions(&inputs, &selection)
        };
        assert_eq!(
            filtered("B"),
            (vec![0, 1, 2], 1, None),
            "a tag matches whatever its case, and the rest leaves the total"
        );
        for filter in [child.to_string(), child.hash()[..12].to_string()] {
            assert_eq!(
                filtered(&filter),
                (vec![0, 1, 2], 1, None),
                "a held revision's digest, whole or shortened, finds the revision holding it"
            );
        }
        assert_eq!(
            filtered("0").1,
            0,
            "too short a filter matches no digest by chance"
        );
        assert_eq!(filtered("nothing"), (Vec::new(), 0, None));
        assert_eq!(
            select_revisions(&inputs, &RevisionSelection::Digest(child)),
            (vec![1, 2], 1, None),
            "a held revision is served on its own, with what it holds"
        );
    }

    /// An index whose subject is its own child holds the child and is held by
    /// it, and both must still be listed.
    #[test]
    fn select_revisions_lists_revisions_holding_each_other() {
        let (top, child, index) = (digest("1"), digest("2"), digest("3"));
        let inputs = ListingInputs {
            revisions: vec![top, child.clone(), index.clone()],
            digest_to_tags: HashMap::new(),
            referrers_by_subject: HashMap::from([(child.clone(), vec![index.clone()])]),
            analyses: HashMap::from([(
                index,
                Arc::new(ManifestAnalysis {
                    parent_links: vec![(child, None)],
                    referrer_candidates: Vec::new(),
                    in_toto_predicate: None,
                    body_len: 0,
                }),
            )]),
        };
        let selection = RevisionSelection::Page {
            sort: RevisionSort::Digest,
            order: SortOrder::Asc,
            filter: String::new(),
            page: PageRequest::default(),
        };

        assert_eq!(
            select_revisions(&inputs, &selection),
            (vec![0, 1, 2], 2, None)
        );
    }

    /// Records every key a store is asked to read.
    struct ReadLog(Arc<Mutex<Vec<String>>>);

    #[async_trait]
    impl StoreHook for ReadLog {
        async fn before(&self, op: StoreOp<'_>) -> Result<(), StorageError> {
            if let StoreOp::Get { key } | StoreOp::GetStream { key } = op {
                self.0.lock().unwrap().push(key.to_string());
            }
            Ok(())
        }
    }

    /// The first page analyzes every body; a later one reads only the record
    /// of what it serves, leaving the other pages' records and referrers be.
    #[tokio::test]
    async fn a_later_revision_page_reads_only_what_it_serves() {
        let FsTestStack {
            dir: _dir,
            metadata_store,
            blob_store,
        } = fs_test_stack();
        let namespace = Namespace::try_new("test-repo/paged").unwrap();
        let mut tops = Vec::new();
        for tag in ["a", "b", "c"] {
            let index = json!({
                "schemaVersion": 2,
                "mediaType": OCI_INDEX_MEDIA_TYPE,
                "manifests": [{
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": Digest::sha256_of_bytes(tag.as_bytes()).to_string(),
                    "size": 1
                }]
            });
            let top = put_blob_direct(&blob_store, &serde_json::to_vec(&index).unwrap()).await;
            seed_tagged_revision(&metadata_store, &namespace, &top, &[tag]).await;
            tops.push(top);
        }
        metadata_store
            .put_referrer(&namespace, &tops[2], &digest("5e"), None)
            .await
            .unwrap();

        let blob_reads = Arc::new(Mutex::new(Vec::new()));
        let metadata_reads = Arc::new(Mutex::new(Vec::new()));
        let registry = create_test_registry(
            Arc::new(BlobStore::new(
                Arc::new(HookedStore::new(
                    blob_store.object_store().clone(),
                    ReadLog(blob_reads.clone()),
                )),
                None,
            )),
            metadata_store_over(Arc::new(HookedStore::new(
                metadata_store.object_store().clone(),
                ReadLog(metadata_reads.clone()),
            ))),
        );
        let page = |offset| RevisionSelection::Page {
            sort: RevisionSort::Tag,
            order: SortOrder::Asc,
            filter: String::new(),
            page: PageRequest {
                offset,
                n: NonZeroU16::new(1),
            },
        };

        registry
            .handle_list_revisions(&namespace, page(0))
            .await
            .unwrap();
        assert_eq!(
            blob_reads.lock().unwrap().len(),
            3,
            "every body is analyzed"
        );
        blob_reads.lock().unwrap().clear();
        metadata_reads.lock().unwrap().clear();
        let body = registry
            .handle_list_revisions(&namespace, page(1))
            .await
            .unwrap();

        let served: Vec<&str> = body.manifests.iter().map(|m| m.digest.as_str()).collect();
        assert_eq!(served, [tops[1].to_string()]);
        assert_eq!(
            *blob_reads.lock().unwrap(),
            Vec::<String>::new(),
            "the analyses are cached"
        );
        assert_eq!(
            *metadata_reads.lock().unwrap(),
            [namespace.revision_record_path(&tops[1])],
            "only the served revision's record is read"
        );
    }

    /// A Docker-style attestation lists with the in-toto predicate its own
    /// analysis found, so a listing served from the cache reads no body.
    #[tokio::test]
    async fn a_docker_attestation_predicate_comes_from_its_cached_analysis() {
        let FsTestStack {
            dir: _dir,
            metadata_store,
            blob_store,
        } = fs_test_stack();
        let namespace = Namespace::try_new("test-repo/buildx").unwrap();
        let predicate = "https://slsa.dev/provenance/v1";
        let image = put_blob_direct(&blob_store, br#"{"schemaVersion":2}"#).await;
        let attestation = json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "layers": [{
                "mediaType": "application/vnd.in-toto+json",
                "digest": digest("1a").to_string(),
                "size": 1,
                "annotations": { IN_TOTO_PREDICATE_TYPE: predicate }
            }]
        });
        let attestation =
            put_blob_direct(&blob_store, &serde_json::to_vec(&attestation).unwrap()).await;
        let index = json!({
            "schemaVersion": 2,
            "mediaType": OCI_INDEX_MEDIA_TYPE,
            "manifests": [
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": image.to_string(),
                    "size": 1
                },
                {
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "digest": attestation.to_string(),
                    "size": 1,
                    "annotations": { DOCKER_REFERENCE_DIGEST: image.to_string() }
                }
            ]
        });
        let index = put_blob_direct(&blob_store, &serde_json::to_vec(&index).unwrap()).await;
        for revision in [&index, &image, &attestation] {
            seed_tagged_revision(&metadata_store, &namespace, revision, &[]).await;
        }

        let blob_reads = Arc::new(Mutex::new(Vec::new()));
        let registry = create_test_registry(
            Arc::new(BlobStore::new(
                Arc::new(HookedStore::new(
                    blob_store.object_store().clone(),
                    ReadLog(blob_reads.clone()),
                )),
                None,
            )),
            metadata_store,
        );
        registry
            .handle_list_revisions(&namespace, FIRST_REVISIONS)
            .await
            .unwrap();
        blob_reads.lock().unwrap().clear();
        let body = registry
            .handle_list_revisions(&namespace, FIRST_REVISIONS)
            .await
            .unwrap();

        assert_eq!(*blob_reads.lock().unwrap(), Vec::<String>::new());
        let entry = body
            .manifests
            .iter()
            .find(|entry| entry.digest == image.to_string())
            .unwrap();
        assert_eq!(
            entry.referrers[0]
                .annotations
                .get(IN_TOTO_PREDICATE_TYPE)
                .map(String::as_str),
            Some(predicate)
        );
    }

    #[tokio::test]
    async fn namespaces_page_through_the_scope_under_a_namespace() {
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        for name in ["test-repo/a", "test-repo/b", "test-repo/b/c", "test-repo/d"] {
            let namespace = Namespace::try_new(name).unwrap();
            seed_tagged_revision(&registry.metadata_store, &namespace, &digest("d1"), &["v1"])
                .await;
        }
        let names = |body: &NamespacesBody| -> Vec<String> {
            body.namespaces.iter().map(|ns| ns.name.clone()).collect()
        };

        let mut request = namespaces_of("test-repo");
        request.page.n = NonZeroU16::new(2);
        let body = registry
            .handle_list_namespaces(request.clone(), &ALL_VISIBLE)
            .await
            .unwrap();
        assert_eq!(names(&body), ["test-repo/a", "test-repo/b"]);
        assert_eq!((body.total, body.next), (4, Some(2)));

        request.page.offset = 2;
        let body = registry
            .handle_list_namespaces(request, &ALL_VISIBLE)
            .await
            .unwrap();
        assert_eq!(names(&body), ["test-repo/b/c", "test-repo/d"]);
        assert_eq!(body.next, None);

        for (filter, expected) in [
            ("O/B", vec!["test-repo/b", "test-repo/b/c"]),
            ("nothing", vec![]),
        ] {
            let mut request = namespaces_of("test-repo");
            request.filter = filter.to_string();
            let body = registry
                .handle_list_namespaces(request, &ALL_VISIBLE)
                .await
                .expect("a filter matching nothing is no absent repository");
            assert_eq!(names(&body), expected);
            assert_eq!(body.total, expected.len());
        }

        let mut request = namespaces_of("test-repo");
        request.under = Some(Namespace::try_new("test-repo/b").unwrap());
        let body = registry
            .handle_list_namespaces(request.clone(), &ALL_VISIBLE)
            .await
            .unwrap();
        assert_eq!(
            names(&body),
            ["test-repo/b/c"],
            "under lists below it, not itself"
        );
        assert_eq!(body.total, 1);

        request.under = Some(Namespace::try_new("other-repo/b").unwrap());
        assert!(
            matches!(
                registry.handle_list_namespaces(request, &ALL_VISIBLE).await,
                Err(RegistryError::NameUnknown)
            ),
            "under must lie in the repository"
        );
    }

    /// The fixture's digest order is its tag order reversed, so each sort is told apart.
    #[tokio::test]
    async fn revisions_sort_by_digest_or_first_tag() {
        let case = FSRegistryTestCase::new();
        let registry = case.registry();
        let namespace = Namespace::try_new("test-repo/sorted").unwrap();
        let (untagged, beta, alpha) = (digest("a1"), digest("b2"), digest("c3"));
        seed_tagged_revision(&registry.metadata_store, &namespace, &untagged, &[]).await;
        seed_tagged_revision(
            &registry.metadata_store,
            &namespace,
            &beta,
            &["beta", "zulu"],
        )
        .await;
        seed_tagged_revision(&registry.metadata_store, &namespace, &alpha, &["alpha"]).await;

        for (sort, order, expected) in [
            (
                RevisionSort::Tag,
                SortOrder::Asc,
                [&alpha, &beta, &untagged],
            ),
            (
                RevisionSort::Tag,
                SortOrder::Desc,
                [&beta, &alpha, &untagged],
            ),
            (
                RevisionSort::Digest,
                SortOrder::Asc,
                [&untagged, &beta, &alpha],
            ),
            (
                RevisionSort::Digest,
                SortOrder::Desc,
                [&alpha, &beta, &untagged],
            ),
        ] {
            let body = registry
                .handle_list_revisions(
                    &namespace,
                    RevisionSelection::Page {
                        sort,
                        order,
                        filter: String::new(),
                        page: PageRequest::default(),
                    },
                )
                .await
                .unwrap();
            let listed: Vec<&str> = body.manifests.iter().map(|m| m.digest.as_str()).collect();
            assert_eq!(
                listed,
                expected.map(ToString::to_string),
                "{sort:?} {order:?}"
            );
        }
    }

    /// The API reference and the web UI read an upload's identifier as `uuid`.
    #[tokio::test]
    async fn uploads_info_names_the_session_id_uuid() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = Namespace::try_new("test-repo/uploads").unwrap();
            let session_id = UploadSessionId::generate();
            registry
                .blob_store
                .create_upload(&namespace, &session_id, None)
                .await
                .unwrap();

            let body = response_json(
                registry
                    .handle_list_uploads(&namespace, PageRequest::default())
                    .await
                    .unwrap()
                    .into_response()
                    .unwrap(),
            )
            .await;
            let uploads = body["uploads"].as_array().unwrap();

            assert_eq!(uploads.len(), 1, "got: {uploads:?}");
            assert_eq!(
                uploads[0]["uuid"],
                serde_json::to_value(&session_id).unwrap()
            );
        })
        .await;
    }

    #[tokio::test]
    async fn namespaces_info_is_scoped_to_the_requested_repository() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();

            let kept = Namespace::try_new("test-repo/kept").unwrap();
            create_test_blob(registry, &kept, b"kept content").await;

            let other = Namespace::try_new("other-repo/hidden").unwrap();
            create_test_blob(registry, &other, b"hidden content").await;

            let response = registry
                .handle_list_namespaces(namespaces_of("test-repo"), &ALL_VISIBLE)
                .await
                .unwrap()
                .into_response()
                .unwrap();
            let body = response_json(response).await;
            let names: Vec<&str> = body["namespaces"]
                .as_array()
                .unwrap()
                .iter()
                .map(|ns| ns["name"].as_str().unwrap())
                .collect();

            assert_eq!(
                names,
                ["test-repo/kept"],
                "only the requested repository's namespaces must be listed; got: {names:?}"
            );
        })
        .await;
    }

    /// An index key whose name is not a valid namespace must not take the
    /// whole listing down with it.
    #[tokio::test]
    async fn namespaces_info_skips_an_invalid_namespace_key() {
        let test_case = FSRegistryTestCase::new();
        let registry = test_case.registry();

        let valid = Namespace::try_new("test-repo/valid").unwrap();
        create_test_blob(registry, &valid, b"valid content").await;

        // Uppercase is outside the namespace grammar, so this key can only
        // have arrived from outside the write paths.
        test_case
            .metadata_store()
            .object_store()
            .put(&format!("{CAT_ROOT}/test-repo/BAD!"), Bytes::new())
            .await
            .unwrap();

        let response = registry
            .handle_list_namespaces(namespaces_of("test-repo"), &ALL_VISIBLE)
            .await
            .expect("one invalid directory must not fail the listing")
            .into_response()
            .unwrap();
        let body = response_json(response).await;
        let names: Vec<&str> = body["namespaces"]
            .as_array()
            .unwrap()
            .iter()
            .map(|ns| ns["name"].as_str().unwrap())
            .collect();

        assert_eq!(names, ["test-repo/valid"]);
    }

    #[tokio::test]
    async fn pull_history_lists_a_tag_newest_first_with_the_configured_limit() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let metadata_store = test_case.metadata_store();
            let namespace = Namespace::try_new("test-repo/pulls").unwrap();
            let tag = Tag::try_new("v1").unwrap();
            let link = LinkKind::Tag(tag.clone());

            let now = Utc::now();
            put_access_entry_at(&metadata_store, &namespace, &link, "alice", now).await;
            put_access_entry_at(
                &metadata_store,
                &namespace,
                &link,
                "bob",
                now - ChronoDuration::hours(2),
            )
            .await;
            // An unparseable body must be skipped, not fail the listing.
            metadata_store
                .object_store()
                .put(
                    &namespace
                        .atime_entry_path(&link, now, "some-other-client")
                        .unwrap(),
                    Bytes::from_static(b"not json"),
                )
                .await
                .unwrap();

            let response = registry
                .handle_list_pulls(ListPullsRequest {
                    namespace: namespace.clone(),
                    reference: Reference::Tag(tag.clone()),
                    page: PageRequest::default(),
                })
                .await
                .unwrap()
                .into_response()
                .unwrap();
            let body = response_json(response).await;

            assert_eq!(body["target"], "v1");
            assert_eq!(body["max_pulls"], 1000);
            assert!(body.get("next").is_none(), "one page holds both pulls");
            let clients: Vec<&str> = body["entries"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| entry["client"].as_str().unwrap())
                .collect();
            assert_eq!(clients, ["alice", "bob"], "entries must be newest first");
        })
        .await;
    }

    /// A buildx index names its attestation manifest through the
    /// `vnd.docker.reference.digest` annotation, and the registry records that
    /// same manifest in the referrers index. The listing must carry it once,
    /// with the artifact type only the index entry knows.
    #[tokio::test]
    async fn a_docker_attestation_is_listed_once_with_its_artifact_type() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let namespace = Namespace::try_new("test-repo/buildx").unwrap();
            let subject = digest("50b1");
            let attestation = digest("a11e");

            let index = json!({
                "schemaVersion": 2,
                "mediaType": "application/vnd.oci.image.index.v1+json",
                "manifests": [
                    {
                        "mediaType": "application/vnd.oci.image.manifest.v1+json",
                        "digest": subject.to_string(),
                        "size": 1,
                        "platform": { "os": "linux", "architecture": "amd64" }
                    },
                    {
                        "mediaType": "application/vnd.oci.image.manifest.v1+json",
                        "digest": attestation.to_string(),
                        "size": 1,
                        "annotations": { DOCKER_REFERENCE_DIGEST: subject.to_string() }
                    }
                ]
            });
            let index_digest = put_blob_direct(
                registry.blob_store.as_ref(),
                &serde_json::to_vec(&index).unwrap(),
            )
            .await;

            seed_links(
                &registry.metadata_store,
                &namespace,
                &[
                    (LinkKind::Digest(index_digest.clone()), index_digest.clone()),
                    (LinkKind::Digest(subject.clone()), subject.clone()),
                ],
            )
            .await
            .unwrap();
            // The same manifest as the referrers index holds it, where it does
            // carry an artifact type.
            registry
                .metadata_store
                .put_referrer(
                    &namespace,
                    &subject,
                    &attestation,
                    Some(&Descriptor {
                        media_type: media_type("application/vnd.oci.image.manifest.v1+json"),
                        digest: attestation.clone(),
                        size: 1,
                        annotations: HashMap::new(),
                        artifact_type: Some(media_type(
                            "application/vnd.docker.attestation.manifest.v1+json",
                        )),
                        platform: None,
                    }),
                )
                .await
                .unwrap();

            let body = response_json(
                registry
                    .handle_list_revisions(&namespace, FIRST_REVISIONS)
                    .await
                    .unwrap()
                    .into_response()
                    .unwrap(),
            )
            .await;
            let entry = body["manifests"]
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["digest"] == subject.to_string())
                .unwrap_or_else(|| panic!("the subject must be listed: {body}"));
            let referrers = entry["referrers"].as_array().unwrap();

            assert_eq!(
                referrers.len(),
                1,
                "the attestation must be listed once, not once per source: {entry}"
            );
            assert_eq!(referrers[0]["digest"], attestation.to_string());
            assert_eq!(
                referrers[0]["artifactType"], "application/vnd.docker.attestation.manifest.v1+json",
                "the referrers-index entry carries the artifact type the annotation does not"
            );
        })
        .await;
    }

    /// A subject's referrers list as one referrers page would serve them: cut
    /// before the one whose annotations pass the manifest size limit, with the
    /// cursor the UI follows for the rest.
    #[tokio::test]
    async fn a_subject_lists_the_referrers_that_fit_one_manifest() {
        for_each_backend(async |test_case| {
            let registry = create_test_registry_with_max_manifest_size(
                test_case.blob_store(),
                test_case.metadata_store(),
                100,
            );
            let namespace = Namespace::try_new("test-repo/annotated").unwrap();
            let subject = digest("50b1");
            seed_tagged_revision(&registry.metadata_store, &namespace, &subject, &["v1"]).await;
            let referrers = [digest("a1"), digest("a2")];
            for referrer in &referrers {
                let descriptor = Descriptor {
                    media_type: media_type("application/vnd.oci.image.manifest.v1+json"),
                    digest: referrer.clone(),
                    size: 1,
                    annotations: HashMap::from([("k".to_string(), "v".repeat(60))]),
                    artifact_type: None,
                    platform: None,
                };
                registry
                    .metadata_store
                    .put_referrer(&namespace, &subject, referrer, Some(&descriptor))
                    .await
                    .unwrap();
            }

            let body = registry
                .handle_list_revisions(&namespace, RevisionSelection::Digest(subject))
                .await
                .unwrap();

            let entry = &body.manifests[0];
            let served: Vec<&str> = entry.referrers.iter().map(|r| r.digest.as_str()).collect();
            assert_eq!(served, [referrers[0].to_string()]);
            assert_eq!(entry.referrers_next, Some(referrers[0].to_string()));
        })
        .await;
    }

    /// A pull-through subject with more local referrers than one page cuts that
    /// page over its upstream's referrers too, so the cursor the UI follows
    /// through the referrers endpoint skips none of them.
    #[tokio::test]
    async fn a_paged_pull_through_subject_merges_its_upstream_on_the_first_page() {
        let FsTestStack {
            dir: _dir,
            metadata_store,
            blob_store,
        } = fs_test_stack();
        let namespace = Namespace::try_new("mirror/app").unwrap();
        let subject = Digest::sha256_of_bytes(b"subject");
        let descriptor = |digest: &Digest| Descriptor {
            media_type: media_type("application/vnd.oci.image.manifest.v1+json"),
            digest: digest.clone(),
            size: 1,
            annotations: HashMap::new(),
            artifact_type: None,
            platform: None,
        };
        seed_links(
            &metadata_store,
            &namespace,
            &[(LinkKind::Digest(subject.clone()), subject.clone())],
        )
        .await
        .unwrap();
        let page_size = usize::from(DEFAULT_PAGE_SIZE);
        let mut local: Vec<Digest> = (0..=page_size)
            .map(|i| Digest::sha256_of_bytes(format!("referrer {i}").as_bytes()))
            .collect();
        for referrer in &local {
            metadata_store
                .put_referrer(&namespace, &subject, referrer, Some(&descriptor(referrer)))
                .await
                .unwrap();
        }
        local.sort();
        // Sorts before the last referrer a local-only page would serve.
        let remote = (0..100)
            .map(|i| Digest::sha256_of_bytes(format!("upstream {i}").as_bytes()))
            .find(|digest| *digest < local[page_size - 1])
            .unwrap();
        let upstream = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("/v2/app/referrers/{subject}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "schemaVersion": 2,
                "mediaType": OCI_INDEX_MEDIA_TYPE,
                "manifests": [descriptor(&remote)],
            })))
            .mount(&upstream)
            .await;
        let repository = Repository::try_new(
            "mirror",
            &RepositoryConfig {
                upstream: vec![test_client_config(upstream.uri())],
                ..Default::default()
            },
            &CacheConfig::Memory.to_backend().unwrap(),
            DEFAULT_MAX_MANIFEST_SIZE_BYTES,
        )
        .await
        .unwrap();
        let registry = Registry::new(
            blob_store,
            metadata_store.clone(),
            single_repo_resolver("mirror", repository),
            RegistryConfig::new(test_job_store(&metadata_store)),
        );

        let body = response_json(
            registry
                .handle_list_revisions(&namespace, FIRST_REVISIONS)
                .await
                .unwrap()
                .into_response()
                .unwrap(),
        )
        .await;
        let entry = body["manifests"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["digest"] == subject.to_string())
            .unwrap_or_else(|| panic!("the subject must be listed: {body}"));

        let mut candidates = local;
        candidates.push(remote.clone());
        candidates.sort();
        let served: Vec<String> = entry["referrers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|referrer| referrer["digest"].as_str().unwrap().to_string())
            .collect();
        let expected: Vec<String> = candidates[..page_size]
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(served, expected, "the page must hold the upstream referrer");
        assert_eq!(
            entry["referrers_next"],
            candidates[page_size - 1].to_string()
        );
    }

    /// Seed one revision record and point `tags` at it, the shape a push
    /// leaves behind.
    async fn seed_tagged_revision(
        metadata_store: &MetadataStore,
        namespace: &Namespace,
        target: &Digest,
        tags: &[&str],
    ) {
        let mut ops = vec![(LinkKind::Digest(target.clone()), target.clone())];
        for tag in tags {
            ops.push((LinkKind::Tag(Tag::try_new(tag).unwrap()), target.clone()));
        }
        seed_links(metadata_store, namespace, &ops).await.unwrap();
    }

    /// An access entry is named by a millisecond ordinal, so a fixture instant
    /// is truncated to what a read of it can return.
    fn pulled_ago(ago: ChronoDuration) -> DateTime<Utc> {
        let at = Utc::now() - ago;
        DateTime::from_timestamp_millis(at.timestamp_millis()).unwrap()
    }

    async fn last_pulled_of(registry: &Registry, namespace: &Namespace, target: &Digest) -> Value {
        let response = registry
            .handle_list_revisions(&namespace.clone(), FIRST_REVISIONS)
            .await
            .unwrap()
            .into_response()
            .unwrap();
        let body = response_json(response).await;
        body["manifests"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["digest"] == target.to_string())
            .unwrap_or_else(|| panic!("the seeded revision must be listed: {body}"))["last_pulled_at"]
            .clone()
    }

    /// A tag pull stamps only the tag (a kubelet re-resolving `:main` sends
    /// just `HEAD .../manifests/main`), so a revision's last pull is the newest
    /// across its tags and its own entries.
    #[tokio::test]
    async fn last_pulled_at_takes_the_newest_pull_naming_the_revision() {
        for_each_backend(async |test_case| {
            // Pull times are listed only while pulls are recorded.
            let registry = create_test_registry_recording_pulls(
                test_case.blob_store(),
                test_case.metadata_store(),
            );
            let metadata_store = test_case.metadata_store();
            let namespace = Namespace::try_new("test-repo/pulled").unwrap();
            let (tagged, untagged, unpulled) = (digest("da61"), digest("da62"), digest("da63"));
            seed_tagged_revision(&metadata_store, &namespace, &tagged, &["old", "new"]).await;
            seed_tagged_revision(&metadata_store, &namespace, &untagged, &[]).await;
            seed_tagged_revision(&metadata_store, &namespace, &unpulled, &["quiet"]).await;

            let newest = pulled_ago(ChronoDuration::minutes(1));
            let by_digest = pulled_ago(ChronoDuration::minutes(2));
            for (link, client, at) in [
                (
                    LinkKind::Tag(Tag::try_new("old").unwrap()),
                    "alice",
                    pulled_ago(ChronoDuration::hours(6)),
                ),
                (LinkKind::Tag(Tag::try_new("new").unwrap()), "bob", newest),
                (LinkKind::Digest(untagged.clone()), "carol", by_digest),
            ] {
                put_access_entry_at(&metadata_store, &namespace, &link, client, at).await;
            }

            for (target, expected) in [
                (&tagged, Some(newest)),
                (&untagged, Some(by_digest)),
                (&unpulled, None),
            ] {
                let reported = last_pulled_of(&registry, &namespace, target).await;
                assert_eq!(
                    reported
                        .as_str()
                        .map(|at| at.parse::<DateTime<Utc>>().unwrap()),
                    expected,
                    "{target}: got {reported}"
                );
            }
        })
        .await;
    }

    #[tokio::test]
    async fn pull_history_lists_a_revision() {
        for_each_backend(async |test_case| {
            let registry = test_case.registry();
            let metadata_store = test_case.metadata_store();
            let namespace = Namespace::try_new("test-repo/pulls-rev").unwrap();
            let target = digest("beef1");
            put_access_entry_at(
                &metadata_store,
                &namespace,
                &LinkKind::Digest(target.clone()),
                "carol",
                Utc::now(),
            )
            .await;

            let response = registry
                .handle_list_pulls(ListPullsRequest {
                    namespace: namespace.clone(),
                    reference: Reference::Digest(target.clone()),
                    page: PageRequest::default(),
                })
                .await
                .unwrap()
                .into_response()
                .unwrap();
            let body = response_json(response).await;

            assert_eq!(body["target"], target.to_string());
            let entries = body["entries"].as_array().unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0]["client"], "carol");
        })
        .await;
    }

    /// A target nobody pulled answers with an empty list, not a 404.
    #[tokio::test]
    async fn pull_history_of_an_unpulled_target_is_empty() {
        for_each_backend(async |test_case| {
            let response = test_case
                .registry()
                .handle_list_pulls(ListPullsRequest {
                    namespace: Namespace::try_new("test-repo/quiet").unwrap(),
                    reference: Reference::Tag(Tag::try_new("never").unwrap()),
                    page: PageRequest::default(),
                })
                .await
                .unwrap()
                .into_response()
                .unwrap();
            let body = response_json(response).await;

            let entries = body["entries"].as_array().unwrap();
            assert!(entries.is_empty(), "{entries:?}");
        })
        .await;
    }
}
