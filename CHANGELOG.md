# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## 1.15.0 - Unreleased

### Added

- `[global] reference_write_concurrency`, 64 by default, sets how many reference keys a manifest push or pull-through fill writes at once.
- `SECURITY.md` names the supported versions and takes vulnerability reports through GitHub's private advisory form.
- `angos reconcile index --concurrency`, 25 by default, sets how many namespaces it checks and listings it reclaims at once.
- Upload-session responses on an S3 blob store carry `OCI-Chunk-Min-Length`, set to `multipart_part_size`.
- Every list of the web UI has a filter, kept in the address with the sort order, and the repository, namespace and revision listings take a `filter` parameter.
- The manifest page of the web UI opens on an Overview with the pull command, platforms, size and vulnerabilities; the raw manifest is under Technical details.
- The web UI follows the system's increased contrast setting, and has a skip link.

### Changed

- **Breaking:** the revision listing (`GET /v2/<ns>/_angos/revisions/list`) drops `tags` from each `parents` entry and lists each parent's tags once, in a top-level `parent_tags` map keyed by parent digest.
- The web UI shows delete controls only after **Select to delete**, and confirms every delete in a dialog that says what goes and what stays, instead of a second click on the same button, which a double click could trigger.
- The vulnerability report of the web UI groups findings by CVE.
- The web UI says what was deleted, explains errors with what to do next, shows dates beside relative times, and uses larger, higher-contrast text.
- A manifest push with a duplicated key fails with `MANIFEST_INVALID`, since no later read of that body could parse it.
- Opening a layer an older version indexed walks it again; `angos reconcile index --force` walks them all ahead of time.
- The kustomize deployment raises its memory limit from 512Mi to 1Gi, above the 400 MiB that S3 upload buffers take at the default part size.
- The Docker Compose and Kubernetes guides run Redis with a password.
- **Breaking:** Angos refuses a configuration with an unknown key at the top level, in `[global]`, `[global.scan]`, `[repository.<name>]`, `[auth.*]` and `[event_webhook.<name>]`, and in every `access_policy`, `scan` and `index` table, so a misspelled key such as `rule` fails the load and `angos validate` instead of silently dropping the control it names. `[metadata_store]` still accepts its retired keys, and the registry skips a `[scanner]` section.
- **Breaking:** the scanner service requires `[scanner] token` and the registry requires `[global.scan] token`, so the scanner no longer answers a scan request without the bearer token.
- **Breaking:** replication jobs get 24 runs whatever `[global.job_queue] max_attempts` says, and the default `retry_backoff_max_ms` rises from 10 seconds to 5 minutes, so replication jobs retry for about an hour before they dead-letter and a downstream outage no longer drops a replicated delete after 3 seconds.
- The TLS listener names the aws-lc-rs crypto provider instead of relying on the process default, so Angos builds with rustls 0.23.49 and rcgen 0.14.12.
- **Breaking:** event webhooks sign deliveries with the new `[event_webhook.<name>] signing_secret` instead of `token`, which the same request carries. The signature covers `"{timestamp}.{body}"`, with the time in `X-Registry-Timestamp`, so a receiver can refuse forged and replayed events. A webhook without a `signing_secret` sends no signature, and Angos refuses one equal to `token`.
- A blob reclaim deletes its gc run marker a few seconds after the delete instead of leaving it for the end of the run, so a manifest push during or after a large `angos scrub` or `angos prune` no longer lists one key per reclaimed blob.
- Listing one repository's namespaces stops at the end of that repository instead of also reading every namespace whose name merely starts the same way, such as `library/*` for `lib`.
- `angos prune` walks the upload tree once instead of twice, and a dry run lists each upload of an orphan namespace once.
- **Breaking:** a pull-through repository indexes a layer on demand only when it has an index policy, its own or `[global.index]`, so a reader can no longer have the registry fetch and index every layer the upstream holds. Without one, the layer entries endpoint answers `404` for a layer that has no listing; `default = "skip"` restores indexing on first open.
- **Breaking:** on an S3 blob store, a `PATCH` shorter than `multipart_part_size` that follows another short one answers `400 BLOB_UPLOAD_INVALID`, so a client pushing a blob in many small chunks no longer makes Angos download and upload the staged bytes again for each one.

### Removed

- The Docker Compose example no longer runs an unused, passwordless Valkey on host port 6379.

### Fixed

- The copy buttons of the web UI work over plain HTTP, where browsers offer no clipboard API.
- The web UI stops its spinners when the system asks for reduced motion.
- A refused configuration reload no longer leaves job loops running on the refused configuration, nor applies part of it to the server or the worker.
- A reload that switches the listener from TLS to insecure applies its non-listener changes, as the opposite switch already did.
- The layer entries endpoint answers `422 Unprocessable Entity` for a layer the indexer cannot walk, instead of enqueueing a new index job on every request, until `angos reconcile index --force` walks it again.
- The layer view of the web UI stops polling once you leave it.
- A manifest push or mount reads only the gc run markers covering its own blobs, whose keys now name the range they cover, instead of every marker a reclaim left behind.
- `angos prune` keeps a child manifest pushed after the index naming it for as long as the index resolves, instead of deleting it as untagged content before scrub records its pin.
- `angos scrub` verifies each blob reference with one existence check, so its time no longer grows quadratically with the number of revisions sharing a layer.
- A slow or refused upstream token exchange delays only the requests waiting for the same token, and gives up after 30 seconds.
- A job whose worker dies before it finishes spends one of its `max_attempts` when another worker takes it over, so the queue dead-letters a job that keeps crashing its worker instead of running it forever.
- Uploads to S3 hold at most 8 part buffers per replica, so upload memory stays under 8 × `multipart_part_size` and further uploads wait instead of exhausting memory.
- The Kustomize manifests under `contrib/kubernetes/` run `ghcr.io/project-angos/angos:1.14.0` instead of 1.8.0, which could not read their `configmap:` config source, and a release build fails when they name another version.
- The Docker Compose example sets `default = "allow"` on its two pull-through repositories, which the retired `default_allow` key left denying every request.
- While Redis is unreachable, a cache call gives up within about a second instead of waiting out a full reconnect schedule, and concurrent calls share one connection attempt instead of queueing.
- The S3 client sends a request body over 1 MiB as `UNSIGNED-PAYLOAD` instead of hashing it on every attempt, and completing an S3 upload streams its staged remainder into the last part or copies it server-side instead of reading it into memory.
- A re-push of the digest a tag already holds refreshes the tag's push time, so time-based and `top_pushed` retention no longer delete a tag CI has just pushed again. The re-push enqueues scan and index jobs like any push, and replicates: a replication push of a tag whose digest the downstream already holds sends the manifest again, without its blobs, so the downstream takes the newer push time.
- On S3, resolving a tag lists 8 entry names per request instead of 1,000.
- A `_catalog` page lists the catalog index 1,000 names at a time whatever page size the client asks for, so names hidden from the caller no longer cost one listing per two names.
- A manifest push checks at most 16 referenced blobs at once instead of all of them.
- Access and retention rules share one CEL environment instead of building the standard library on every evaluation.
- `angos prune` deletes an orphan manifest under a gc run marker, so a tag or index pushed onto it during the delete waits for the marker to expire and writes its references again, instead of naming a manifest the delete removes. A push that waits about ten seconds without the marker expiring answers `503 RECLAMATION_IN_PROGRESS` for the client to retry.
- `angos prune` judges and deletes up to 16 tags and 16 revisions of a namespace at a time instead of one after the other.
- Retention evaluation shares one copy of each tag ranking instead of copying it for every image, so its time no longer grows quadratically with the number of tags.
- `angos scrub` and `angos reconcile index` keep an 8-byte hash per tag, namespace, pull history, referenced blob and indexed layer instead of the full name, so their memory grows far more slowly with the registry.
- `angos scrub` moves a deleted tag's tombstone to the tag history once it is older than `gc_grace_secs`, so tag listings stop paging past deleted tags. After the move, a late replicated push authored before the delete recreates the tag.
- `angos scrub` reads and retires up to 16 pull records of a tag or revision at a time when it compacts pull history.
- A replicated delete that runs after a new push of its tag leaves the downstream tag in place.
- `angos reconcile replication` with `prune = true` keeps the referrers fallback tags that replication writes on OCI 1.0 downstreams.
- A hung downstream no longer stalls replication to the others: the server and each worker run at most half of `max_concurrent_replication_jobs` against one downstream, and a job finding its downstream at that limit waits a second without spending a run.
- An idle `angos worker` backs off from `--poll-interval` to 15 seconds between polls of an empty queue, and stops at shutdown without finishing its wait.
- A pull-through repository asks the upstream for every manifest type, whatever the client's `Accept` lists, so a client that accepts no index no longer caches a single-platform manifest under a multi-platform tag for everyone.
- A pull-through cache miss records its pull, `GET` and `HEAD` alike, so `last_pulled_at` and `top_pulled` retention no longer delete an image pulled only once.
- A pull of a cached mutable tag serves the cached copy when the upstream does not answer its check within 10 seconds, instead of waiting out the connect or read timeout.
- Concurrent pulls of one uncached manifest share a single upstream fetch, each waiting up to 10 seconds for it, instead of each fetching it.
- A Basic-auth login that succeeded in the last minute skips Argon2 verification, so a client sending credentials on every request no longer queues behind a flood of bad ones.
- A cross-repository mount without `from` calls the authorization webhook at most once, for the first source the access policies allow, and falls back to a normal upload when the webhook denies it.
- The scanner service kills a scanner that runs past the new `[scanner] timeout_secs` (540 by default) or whose request the registry dropped, and its error carries only the last 4 KiB of the scanner's stderr.
- The revision listing reads a Docker attestation's in-toto predicate from its cached analysis instead of reading the attestation manifest on every request.
- Each replica empties its revision-analysis cache once the manifest bodies its analyses came from pass 256 MiB, and never caches a larger one.
- The web UI no longer restarts sign-in while it exchanges the provider's code or after a refused sign-in, and a 401 that arrives before its configuration loads starts sign-in.
- "Load more" no longer shows a repository, namespace or upload twice when the listing changed between pages or a page loads twice.
- Synchronous event webhooks receive each event at the same time, and an operation stops delivering its events at the first one a required webhook fails.
- `query_timeout` counts from the start of each request instead of the connection, so it no longer cuts a long transfer on an old keep-alive connection.
- A replica whose clock runs ahead no longer deletes a gc run marker that still protects pushes on other replicas; scrub and prune reap a leftover marker only once it is `gc_grace_secs` past its expiry.
- `angos scrub` applies `--concurrency` to its filesystem listing reclaim instead of handling one namespace and one listing at a time.
- The scanner service stops on `SIGTERM` and kills the scans in flight instead of leaving their scanner processes behind; the registry retries their jobs.
- A chunk refused for its range has its body read, up to 64 MiB, before the `416`, so the client sees the answer instead of a connection reset.
- JSON and empty responses carry a `Content-Length` instead of going out chunked.
- The `_catalog` body lists only `repositories`, as the specification defines it, and no longer repeats the next page's path in a `next` field.
- The web UI disarms a delete confirmation when you leave the page, so the next page's Delete button asks again.
- The Vulnerabilities tab shows the report of the selected platform even when an earlier selection's report arrives last.
- Deleting a manifest page keeps its "Could not delete N of M manifests" banner when it returns to the namespace.
- A failed "Load more" shows its error above the repositories or pull history already loaded instead of replacing them.
- A `GET` of a manifest whose stored body is gone answers `MANIFEST_UNKNOWN`, as its `HEAD` does, instead of `BLOB_UNKNOWN`.
- A manifest push by sha512 digest names that digest in its webhook events, and re-pushing it onto the immutable tag that already holds it succeeds instead of answering `409`.
- A manifest push whose body does not match its digest fails before Angos sends its webhook events.
- A pull-through cache refuses an upstream manifest whose body does not match its `Docker-Content-Digest`, and answers a blob `HEAD` with the digest the client asked for.
- A pull-through cache stores a tag under the digest its upstream names, so it no longer fetches the tag again on every pull from an upstream that uses sha512.
- The revision listing shows manifests that refer to each other, such as an index whose `subject` is one of its own children.
- A single-request blob upload (`POST ?digest=`) that fails no longer leaves its upload session behind.
- A blob upload that lands while garbage collection runs over the same digest answers a retryable error instead of reporting a blob the collector may delete.
- OIDC discovery works for an issuer configured with a trailing slash, as Auth0 uses.
- One JWKS key of a type angos does not support no longer breaks every login of its OIDC provider, and Ed25519 (`EdDSA`) signing keys now work.
- The server refuses at startup an identity whose `password` no password can match, such as a hash of another algorithm or one cut short.
- With `retry_backoff_min_ms = 0`, a failed job no longer deletes itself while it reschedules.
- `angos reconcile scan --force` and `angos reconcile index --force` no longer lose an item that already has an ordinary job pending.
- Reclaiming unused layer listings spares one that an index job wrote within `gc_grace_secs`, so it no longer breaks a listing under construction.
- `angos scrub` quarantines a blob reference whose namespace is invalid, which used to keep its blob forever.
- The server refuses at startup an S3 `presign_ttl_secs` of 0 or above 604,800 (7 days) and a `multipart_copy_threshold` above 5 GiB, which S3 rejects on every request.
- On NFS, a create that the client had to send twice no longer reports that another writer won.
- With `sync_to_disk = true`, the filesystem store also syncs the directory of each file it writes, so a crash no longer loses the file after the server confirmed it.
- On shutdown the server stops claiming background jobs at once, so its connections and its jobs share one `shutdown_drain_secs` instead of taking two in a row.
- The server refuses at startup a scanner `url` that is not HTTP or HTTPS, and a scanner `timeout_secs` or event webhook `timeout_ms` of 0.
- A client can send an upload chunk again after it failed part-way, where the registry used to answer `DIGEST_INVALID` and drop the upload.
- Angos logs a warning at startup when the metadata filesystem ignores case, as macOS and Windows volumes do by default, because tags that differ only in case become one tag there.
- `angos reconcile`, and `angos prune` clearing orphan namespaces, no longer abort with `S3 operation exceeded 900s timeout` on a large registry: the namespace walk finishes its content probes before handing out a namespace, instead of leaving some to time out while one is processed.
- `angos reconcile replication` probes a tag again after half a second when a downstream answers with an error or not at all, instead of leaving the tag to the next run, and its warning about skipped tags gives the last error.
- `angos reconcile replication` delivers the pushes it queued even when its namespace walk fails, and still exits with the failure.
- A failed request to an upstream or a downstream logs its cause, such as a reset connection or a timeout, instead of only that sending failed, and leaves out the query of its URL.

### Security

- Basic-auth password checks run off the request threads, at most one per CPU core, so a flood of `Authorization: Basic` headers no longer stalls other requests; a registry with no identity configured runs none.
- Replication no longer records the downstream credential or the signed upload-session state in tracing spans.
- A client can no longer forge a scan report: a referrer keeps its `io.angos.scan.*` annotations only when the scan job of the same registry pushed it, so a report copied by replication or a pull-through fill lists without severity counts. The referrers and revision listings drop those annotations from fallback-tag indexes, upstream listings, referrer manifest bodies and index children, and a report's own page reads its severity counts from the subject's referrer entry.
- The secret scanner runs in linear time per line, so a layer of repeated `PRIVATE KEY-----` markers no longer makes indexing burn CPU for hours.
- A manifest naming tens of thousands of digests no longer makes Angos write one reference key per digest all at once.
- Angos reads a stored manifest only up to `max_manifest_size`, so a client naming a large layer in a digest delete or an index can no longer make it buffer the layer; lowering the setting makes larger stored manifests unreadable.
- Angos requires `url` 2.5.9 and `serde_json` 1.0.157, which fix RUSTSEC-2026-0592, RUSTSEC-2026-0649 and RUSTSEC-2026-0650; the first let a hostile upstream, downstream or OIDC issuer crash the process with a deeply nested `blob:` URL.
- Angos keeps each OIDC provider's JWKS and discovery documents in process memory instead of the configured cache, so whoever can write to a shared Redis can no longer plant a signing key and sign in as any user.
- Angos sends an OIDC provider's bearer token only to an `http` or `https` URL, and the registry client refuses a pagination `Link` or upload `Location` with another scheme, even one naming the registry's own origin.
- The authorization webhook receives one `X-Registry-Tag` header per tag a manifest push creates, so it can guard the `?tag=` tags of a push by digest, whose `X-Registry-Reference` is the digest.
- The registry client reads at most 64 KiB of a token or conflict response, and at most `max_manifest_size` of a whole tag or referrers listing, so a hostile upstream or downstream can no longer exhaust memory with a huge response.
- Of two `PATCH` requests at one upload offset, only the first writes and the other answers `416 Range Not Satisfiable`, so a pusher can no longer store bytes on S3 under a digest computed from other bytes.
- A manifest push no longer builds a JSON tree of its body before parsing it, so a body of tiny objects costs about its own size in memory instead of up to a hundred times that.
- The revision listing names each parent once, however often an index lists the child, so an index with repeated children and many tags no longer makes it use gigabytes of memory.
- A referrers page ends before the referrer whose annotations would carry it past `max_manifest_size`, so heavily annotated referrers no longer make one listing take hundreds of megabytes; the web UI's referrer lists use the same cut.
- Layer indexing refuses a path or link name longer than 4096 bytes and records at most 100 secrets per file, so a crafted layer can no longer exhaust memory through its names or secret records.
- The layer entries endpoint serves the gzipped listing the index job stored instead of rebuilding it on every request, and answers `304 Not Modified` to an `If-None-Match` naming its `ETag`.
- A client that stops reading a file of a gzipped layer no longer holds a blocking thread for up to an hour: at most 64 such decodes run at once, and a decode gives up after 30 seconds without a read.
- The layer file and details endpoints answer `422 Unprocessable Entity` for a read starting more than 64 MiB of output past the nearest checkpoint, instead of inflating a crafted layer's single huge deflate block on every request.
- CI runs `cargo audit` on every build. It tags and signs images and publishes a release only after the audit and the Rust, UI, conformance and Kubernetes tests pass, and each job holds only the token permissions it needs.
- A pull-through namespace serves a blob from local storage only after its own cache fill has fetched and verified it from the upstream, so an upstream naming another tenant's digest no longer grants read access to it through blob pulls, layer listings, layer files or cross-repository mounts.
- A pull-through cache fill refuses a blob whose upstream declares it larger than `global.max_blob_size` instead of staging it to disk.
- The registry client sends credentials and upload sessions only to the configured registry's origin: it answers no `401` challenge from a host the registry redirected it to, and refuses an upload `Location` or pagination `Link` off that origin.
- The registry client refuses a redirect from `https` to `http`, and a redirect to `localhost` or to a loopback, link-local or unspecified IP address unless the configured registry is itself on one, so a hostile upstream can no longer make Angos serve a cloud metadata or loopback service as a blob.
- The scanner service passes Trivy its pull identity through a Docker configuration that names the scanned registry alone, so the identity no longer reaches the registry Trivy downloads its database from.
- The web UI sends a Content-Security-Policy that admits only its own scripts and previews pushed images as `data:` URLs, and the layer file endpoint serves JavaScript as `text/plain`.
- Building from source runs `npm ci`, so the binary and image embed exactly the UI dependencies in `ui/package-lock.json`.
- CI pins grcov, cargo-audit, the OCI conformance suite and the Redis test image, checks the zot benchmark download against its sha256, and Renovate pins GitHub Actions by digest.
- A request whose authorization webhook is down answers `503 PROVIDER_UNAVAILABLE` instead of a `401` that carried the webhook's URL and a sign-in challenge, and a cross-repository mount answers the same instead of falling back to an upload.
- The web UI links a vulnerability finding to its help page only when the report gives an `http` or `https` address.
- The scanner service closes a connection whose request head takes longer than 30 seconds, so a client without the token can no longer hold one open forever.
- Replication offers a downstream as a blob mount source only a namespace of the pushing repository that the downstream replicates, so a bare-host downstream no longer learns the names of other repositories' namespaces.
- `authorization_webhook = ""` on a repository now disables the global webhook there, as the documentation states: until now the global webhook still applied. Remove the empty value from a repository that must keep the global webhook.

## 1.14.0

### Added

- `-c` reads Kubernetes ConfigMaps and Secrets through the API server: `configmap:NAME/KEY` and `secret:NAME/KEY` name one document, and `configmap-selector:SELECTOR` and `secret-selector:SELECTOR` merge every object a label selector matches, in name order, then key order. Angos watches every object it reads, so a change reloads the configuration within a second.
- `{ from_secret = "NAME", key = "KEY" }` and `{ from_configmap = "NAME", key = "KEY" }` take any string value from a key of a Secret or ConfigMap, which Angos watches like a source, so a credential rotates without a restart and an upstream entry keeps its password out of the main file.
- `--kubernetes-api-server`, `--kubernetes-namespace`, `--kubernetes-ca`, `--kubernetes-client-certificate` and `--kubernetes-client-key` read Kubernetes sources from outside a cluster; a pod uses its service account by default.
- A certificate or key setting (`server_certificate_bundle`, `server_private_key`, `client_ca_bundle`, `server_ca_bundle`, `client_certificate_bundle`, `client_private_key`) takes PEM text as well as a path, so it can reference a `kubernetes.io/tls` Secret.
- `SIGHUP` reloads the configuration of `angos server` and `angos worker`.
- `angos validate` loads the configuration as a start or a reload does, Kubernetes sources and references included, then exits 0, or 1 with the error, without touching storage.

### Changed

- A failed reload keeps the previous configuration, and Angos retries, backing off up to a minute, until a reload succeeds.
- The pods of the kustomize CronJobs no longer carry `app: angos`, so the `angos` Service stops routing registry traffic to a running scrub, prune or reconcile job.
- The kustomize deployment reads its ConfigMap and the Secrets it references through the API, with a Role granting read on exactly those objects; `credentials-secret.yaml` holds plain keys instead of a `secrets.toml` document.

### Removed

- The kubelet credential provider lives in its own repository, [angos-kubelet-credential-provider](https://github.com/project-angos/angos-kubelet-credential-provider), which releases its binaries and carries its DaemonSet. Angos releases no longer ship the `angos-credential-provider-*` binaries, and the kustomize deployment drops its `kubelet-credential-provider` component.

### Fixed

- A CEL rule that ends on an operator, such as `identity.username ==`, fails the configuration load with a syntax error instead of panicking.

## 1.13.0

### Added

- `prune_orphan_namespaces = false` in `[global]` keeps `angos prune` from clearing the namespaces no configured repository owns.

### Changed

- An idle in-process job loop (no `[global.job_queue]`) backs off from 1 to 15 seconds instead of polling every second; a local enqueue still wakes it at once.
- With no `[repository]` configured, the web UI lists every namespace, grouped by its first path segment, instead of showing nothing.

### Fixed

- The `grype` scanner pulls with the registry credentials it is configured with, instead of anonymously, so it scans images on a registry that refuses anonymous reads instead of failing with `UNAUTHORIZED`.
- `angos argon` hashes a password without loading a configuration file, instead of failing when none is present.

## 1.12.5

### Added

- `namespace_counts = false` in `[global]` makes the namespace listing skip each namespace's tag, manifest and upload counts, which the web UI's namespace pages then leave out, so they load fast on a large store.

### Changed

- Outbound HTTPS trusts only the system CA bundle (`SSL_CERT_FILE`, else `/etc/ssl/certs/ca-certificates.crt`) and a section's `server_ca_bundle`, no longer going through the platform verifier.
- Replication uploads each blob in its committing `PUT` instead of a `PATCH` followed by a `PUT`, and probes the downstream and the local mount source concurrently.
- Replication pushes the child manifests of a top-level index concurrently, up to `max_concurrent_pushes`.
- A blob existence or read check for a blob the namespace does not own costs one fewer storage round trip.
- The web UI keeps the current page on screen while the next one loads, with a progress bar for a slow navigation, instead of blanking it behind a spinner.
- The web UI shows every error, including an unknown page, in the same error box and wording.

### Fixed

- Job workers in one process no longer contend for the same pending jobs, so queue draining scales with `max_concurrent_*_jobs`.
- Job workers start each claim at a random point of the queue head, so several worker replicas rarely race for the same job.
- The web UI's jobs page shows why a retry or delete failed, instead of clearing the error as it refreshes.

## 1.12.4

### Changed

- An Argon2 password hash whose salt is shorter than 8 bytes, which the Argon2 specification forbids, fails the configuration load.

### Security

- Re-release to get rid of eMudhra intermediate CA compromise

## 1.12.3

### Added

- `angos_pull_through_total` counts a manifest served from the cache because the upstream was unavailable as `outcome="stale"`.

### Changed

- A pull-through pull of uncached content that no upstream is available to serve answers `503 UPSTREAM_UNAVAILABLE` instead of `404`.
- An upstream token service answering a `5xx` or `429` counts as unavailable, instead of as a refused credential.

### Fixed

- A retention tag delete no longer removes a push of the same tag that lands while it runs, locally or on a `prune` downstream.
- Two first pushes of an immutable tag with different content, on one replica or several, can no longer both succeed and move it.
- A job whose lock key is longer than a file name, built from a long namespace or tag, is no longer dropped on the filesystem backend.
- A pull-through repository serves a cached mutable tag while its upstream is unreachable, failing or rate-limited, instead of answering `404`, including a tag the upstream re-pointed but then failed to serve.

## 1.12.2

### Added

- Event webhooks and the scanner client take `server_ca_bundle`, `client_certificate_bundle` and `client_private_key`, to reach an endpoint behind a private CA or one requiring a client certificate.
- `revision_cache_entries` sets how many manifests each replica keeps the index children of for the revision listing.

### Changed

- An upstream, downstream or scanner service configured with only one of `username` and `password` fails the configuration load instead of running anonymously.
- The job listings reject `n=0`, as the other `_angos` listings do.

### Security

- A client can no longer spoof its IP with its own `X-Forwarded-For` line, or with `X-Real-IP` behind an unparsable `X-Forwarded-For` entry.
- An upstream manifest naming a blob another namespace stored no longer gives the pull-through namespace read access to it.
- A registry token stops validating once the password, username or OIDC provider settings it was minted from change, not only once they are removed.

### Fixed

- A deleted image's blobs are reclaimed by one prune and one scrub, instead of repeated runs of each.
- A storage error while reclaiming a blob no longer refuses pushes naming it for twice `gc_grace_secs`.
- Scrub deletes the expired reclamation markers it leaves, so the first push after a large scrub no longer reads each one.
- A manifest push refuses a reference whose bytes a concurrent scrub reclaimed, instead of committing an image with a missing blob.
- The metadata and job stores apply the S3 timeouts, retries and circuit breaker they inherit from `[blob_store.s3]`, and `[metadata_store.s3]` accepts them too.
- A denied scan or index job, and any job whose kind or payload the worker cannot read, dead-letters at once instead of using up its retries.
- The web UI shows and copies a sha512 manifest as `repo@sha512:<hex>`, the reference it is pulled by, instead of `repo:sha512:<hex>`.
- The web UI's vulnerability table reads a finding's severity as the report badge does, so the two no longer disagree.
- The web UI pages the referrers of a pull-through manifest with more than 150 of them without skipping upstream ones.
- Each page of the revision listing reads only the revisions it serves, instead of every record, referrer and index body in the namespace.
- The web UI reads the repository names once per page load, instead of on every navigation and every hovered link.
- Browsing a large layer's files decodes its stored listing off the request threads, so it no longer stalls other requests.
- On the filesystem backend, a listing page reads only the directories it pages through, instead of walking and sorting everything under its prefix.
- A blob mount without `from`, and replication's mount hint, read only the namespaces they use off the blob's reference index, instead of all of it.
- A manifest delete by digest finds the tags pointing at it from its reference keys, instead of walking every tag in the namespace.
- Each page of a subject's referrers reads its records from the page's cursor, instead of listing all of them again.
- The web UI's filesystem tree applies a path filter once typing pauses and shows at most 1000 rows, so filtering a large image no longer freezes the tab.
- A manifest GET by tag resolves the tag once; only a GET by digest tries the presigned redirect, as the docs now say.
- A HEAD on a pull-through tag the upstream moved checks the upstream once, instead of twice plus a read of the stale copy.
- A manifest push checks the ownership of the blobs it references concurrently rather than one at a time.
- A blob upload no longer cleans up its session twice or reads it twice per chunk, and on S3 skips a multipart listing at its start and a HEAD per chunk.
- An upload refused for a size mismatch aborts its S3 multipart instead of leaving the parts to the multipart sweep.
- Layer indexing builds the fixed Huffman codes once per layer rather than for every block that uses them.
- Scrub no longer holds a record of every revision it validated for the whole run.
- The web UI's pull history tab shows the error when the registry refuses it, instead of re-requesting in a loop.
- S3 conditional writes and multipart creates and completes are no longer replayed after a 500, 502 or 504, which could read a write's own success as a conflict, drop a job enqueue, or open a second multipart upload.
- On the filesystem backend, a create-if-absent that races the removal of its directory retries instead of failing as not found.
- A streamed S3 part whose endpoint never answers fails at `operation_attempt_timeout` once its body is sent, instead of hanging.
- A client that stalls or disconnects mid-part no longer counts as an S3 failure toward opening the circuit breaker.

## 1.12.1

### Added

- The repository, namespace and revision listings take `order=asc|desc` and the revision listing `sort=tag|digest`, which the web UI's sortable column headers use.
- The repository, namespace, revision and upload listings page with `offset` and `n` and report `total` and `next`, and the web UI loads further pages on demand.
- The namespace listing takes `under` to list only what nests below a namespace, and the revision listing `digest` to list one revision with what it holds.

### Changed

- The revision listing orders manifests by their first tag, untagged ones last.
- Every listing serves 150 entries unless `n` asks otherwise, from 100 for the catalog, tags, referrers, jobs and pull history, and the repository, namespace, revision and upload listings no longer serve everything at once.

### Fixed

- A blob stored as an empty object under a non-empty digest reads as missing, so it is fetched or pushed again.
- Moving an object by server-side copy checks the copy's size and retries before deleting the source.
- Completing an S3 upload that never opened a multipart puts its bytes instead of copying them.
- Completing a filesystem upload publishes a copy of the verified bytes, so a chunk still being written can no longer alter the stored blob.
- Manifests and blobs are served with `Content-Security-Policy: sandbox` and `X-Content-Type-Options: nosniff`, so a pushed HTML body runs no script on the web UI's origin.
- An image index with a child descriptor that does not parse is refused with `MANIFEST_INVALID` instead of being stored as an image manifest that references nothing.
- Describing an ELF file reads its first loader and dynamic section and at most four note segments, so a forged program header table cannot turn one request into thousands of storage reads.
- Replicating an index pushes each child manifest once, one at a time, so an index naming the same manifests many times no longer multiplies the work and memory at every nesting level.
- `angos prune` keeps an untagged manifest that a tag or index named after the run judged it, and never deletes a tag younger than `gc_grace_secs` along with a manifest.
- An event reaches only the webhooks `global.event_webhooks` or its repository's `event_webhooks` names, instead of every defined webhook receiving every repository's events.
- Layer indexing refuses a layer past the new `max_index_size` or `max_index_entries`, or holding a long name or PAX header over 1 MiB, rather than taking it into memory.
- A layer listing keeps its entries, sorted by path, and its checkpoints in chunks of about 1 MiB, so indexing never holds the checkpoints whole and opening a file reads one chunk of each instead of the whole listing.

## 1.12.0

### Added

- `image.namespace` joins the CEL variables of the retention, scan and index policies.
- Scrub packs old pull history into compacted chunks of up to 1000 pulls instead of deleting it, keeping up to `[global.pull_history] max_pulls` pulls per target (default 1000), optionally bounded in age by `max_age_secs`.
- `[global.pull_history] compact_after_pulls` compacts pulls past a count, alone or alongside `compact_after_secs`.
- The pulls endpoint pages with `offset` and `n`, and the web UI loads older pulls on demand.
- Layer listings record each file's SHA-256, SHA-512 and media type, gzipped for a client that takes it; a listing an older version wrote is indexed again when first read.
- Layer listings flag each private key, GitHub, GitLab, Slack or Stripe token, AWS access key ID, or AWS, Docker, npm, Git, netrc or kubeconfig credential anywhere in a text file, with its line, and record each file's Linux capabilities.
- The Filesystem tab opens a file beside the tree, linkable and keyboard-driven, with syntax colors, rendered markdown, images, certificates, ELF details and hardening, a diff against other layers, and its secrets' lines marked.
- The Filesystem tab lists every layer's secrets, the setuid, setgid, capability-granted and world-writable files, and the bytes wasted on overwritten, removed or duplicate files.
- The Filesystem tab says when it shows a listing an older version indexed, and swaps in the new one once the layer is indexed again.
- The layer file endpoint answers a `Range` request with `206 Partial Content`.
- A layer details endpoint decodes an ELF binary's header, hardening and libraries and a PEM file's certificates.
- The pull history records the client's IP address and how it authenticated (`basic`, `token`, `oidc`, `kubernetes`, `mtls`, `internal` or `anonymous`), which the web UI shows in an address column and as a pill beside the client; pulls recorded before the upgrade carry neither.

### Changed

- **Breaking:** `[global] atime_audit_window_secs` is now `[global.pull_history] compact_after_secs`; the old key is ignored.
- **Breaking:** an authorization webhook decides every request: its answer is no longer cached for `cache_ttl`, which joins the ignored keys, and the `cached_allow` and `cached_deny` values of the `result` label on `webhook_authorization_requests_total` are gone. A revoked grant takes effect on the next request, and the webhook sees the registry's full authorized-request rate.
- The pulls endpoint reports the history bounds as `max_pulls` and `max_age_secs` in place of `window_secs`.
- `max_concurrent_index_jobs` defaults to 4, up from 1.

### Fixed

- The pull history names OIDC and mTLS callers where it recorded them as `anonymous`: a Kubernetes service account as `<provider>:<namespace>/<service account>`, another OIDC token as `<provider>:<email, preferred_username or sub>`, and a client certificate by its common name. Webhook payloads are unchanged.

### Security

- The layer file endpoint sandboxes its responses, so an image's HTML or SVG opened from a link runs no script on the registry's origin.

## 1.11.0

### Changed

- **Breaking:** the `scan` and `index` tables are policies shaped like access policies, at both levels: `default` (`scan` or `skip`, `index` or `skip`) decides an image no rule matches and CEL `rules` over the image decide the opposite, judged as the image lands and again by `reconcile scan` and `reconcile index`; `[global.scan]` carries the scan policy beside the service settings, a repository table replaces the global one, and a table sets at least one of the two keys, so an empty table no longer opts in.
- **Breaking:** `scan.refresh` is gone; `image.scanned_at < now() - days(30)` among the scan `rules` refreshes reports the same way, and scans a new image as it lands since it was never scanned.

### Fixed

- A buildx attestation manifest, an index child whose layers are in-toto statements, no longer enqueues a scan job that every scanner rejects and dead-letters.

## 1.10.0

### Added

- Report refresh: `angos reconcile scan` scans an image again when a CEL rule of `[global.scan.refresh]`, or of the `[repository."<name>".scan.refresh]` table replacing it, finds its newest report due, so a scheduled run keeps reports current.
- `image.scanned_at`, the time of an image's newest scan report, joins the CEL variables.
- `[global.index]` indexes the filesystem of every repository's images as they land, where the repository `index` table does so for one.
- The kustomize contrib gains `reconcile-replication`, `reconcile-scan` and `reconcile-index` components, a daily CronJob for each `reconcile` pass to include once the configuration it acts on exists.

### Changed

- **Breaking:** a repository opts into scanning with a `[repository."<name>".scan]` table, which also holds its report refresh rules, and into filesystem indexing with a `[repository."<name>".index]` table, in place of `scan = true` and `index = true`.
- `angos prune` judges a scan report a newer angos report has superseded by the retention rules like any untagged manifest, where every referrer of a live image was shielded; the newest report and every other referrer stay shielded.

## 1.9.3

### Changed

- **Breaking:** the `-grype` and `-trivy` image tags are gone. The scanner service runs from the registry image with the scanner's upstream image mounted on `PATH`, a Docker image mount or a Kubernetes image volume, as the scan-images how-to shows.
- The Kubernetes kustomize contrib is reworked around the two-file configuration the deployment guide describes: `config.toml` in a ConfigMap and the secrets in a Secret, mounted as directories, with prune and scrub CronJobs, a ServiceAccount, optional components for Kubernetes service-account pulls, and a Gateway API overlay beside the Ingress ones. The Valkey deployment is gone, since a single replica needs no shared cache, and the overlays no longer each carry a copy of the whole configuration.

### Fixed

- The web UI's filesystem tab opens on a pull-through image whose layers were never pulled: the layer entries endpoint enqueues the cache fill and answers `202` where it answered `404`, whether the manifest pull linked the layer without its bytes or the namespace holds no grant for it and the upstream has it.
- `HEAD` on an uncached pull-through blob answers the upstream's descriptor where the upstream redirects to a CDN that omits `Docker-Content-Digest`.

## 1.9.2

### Fixed

- `angos_pull_through_total` publishes every outcome series of a repository with an upstream at zero from startup and from a configuration reload, so the first pull after a restart is a step `rate` and `increase` see instead of a series Prometheus only meets already counted.

## 1.9.1

### Changed

- **Breaking:** the `route` label on `http_requests_total` and `http_request_duration_ms` is the endpoint name rather than the access-policy action name: `get-api-version` is `check-version`, a `HEAD` is `head-manifest` or `head-blob` instead of being counted under the `get-` route, and the upload steps are `patch-upload`, `put-upload` and `delete-upload` in place of `update-upload`, `complete-upload` and `cancel-upload`.

## Fixed

- `http_request_duration_ms` has millisecond buckets from 1 ms to 60 s: it used the prometheus crate's defaults, which end at 10, so a `histogram_quantile` over it answered 10 ms for every route slower than that.
- `angos_pull_through_total` counts a cached blob served through a 307 redirect as a `hit`: the redirect fast path skipped the counter, so with `enable_blob_redirect` on (the default) every cached blob a client fetched with `GET` went uncounted and the blob hit ratio read as near zero.

## 1.9.0

### Added

- Deleting a manifest in the web UI now deletes what its going would orphan: the platform manifests no other index names and that carry no tag, and the referrers of everything removed. The armed confirm button names them. The registry's `DELETE` is unchanged and still per manifest; without this the orphans lingered until a retention policy reclaimed them, and indefinitely where none is configured.
- The web UI's manifest view has a **Select** mode: a checkbox per row, one in the header for the top-level rows, and a **delete selected (N)** action that deletes the ticked manifests with one request each and drops the rows that went without waiting for the refresh.
- `listing_read_concurrency` under `[global]` sets how many reads an admin listing behind the web UI keeps in flight per request, so a high-latency store can be given a wider fan-out than the default of 16.
- The web UI signs users in against an OIDC provider: `[ui.oidc]` names one of the configured `auth.oidc` providers and a public client id, and the browser runs the authorization code flow with PKCE and sends the resulting ID token as a bearer on every registry call. Sign-in starts on its own when the registry refuses a request, so a private registry needs no click and a public one is still browsed anonymously.

### Changed

- The revisions listing behind the web UI's manifest view costs a fraction of the storage round trips it did: every referrer record is read in one walk instead of one listing per revision, a manifest body is read only for an index since the revision record already names the media type, the pre-API fallback tag is probed only where the tag listing shows one, and a revision that is another's referrer, listed as a leaf, has neither its record nor its pull time read, since the descriptor read for its subject already names its media type. The three namespace walks the listing starts from run together. On a namespace of 255 revisions that is under 260 operations where it was 1525; `pushed_at` and `last_pulled_at` are no longer reported for a leaf.
- The link-metadata cache is gone and `link_cache_ttl` is ignored: every tag, revision and referrer read goes to the metadata store, so a replica never serves a tag a peer has already moved, and a shared Redis cache is no longer what makes replicas agree.
- A manifest pull whose access-time record cannot be written now fails instead of being served unrecorded, on the pull-through and redirect paths as it already did on the local one, since retention reclaims by that record.
- A tag entry's body is now empty: its key name already carries the ordinal, the kind and the digest, and no read path served the media type, size and annotations it held.
- **Breaking:** a reference key of the per-role shape an angos before 1.8.0 wrote (`r/layer`, `r/config`, `r/idx.*`) is no longer recognised, so `angos scrub` quarantines it like any unknown key; such a key has pinned nothing since 1.8.0, which pins each referenced digest through its referring manifest.
- **Breaking:** `namespace_walk_concurrency = 0` is refused when the configuration loads instead of being silently read as 1.

### Fixed

- `angos scrub` now removes the catalog index key of a namespace that holds no revision or tag, once the key is past the grace window, so a namespace whose content was all deleted leaves the `_angos/repositories/list` and `_angos/namespaces/list` listings and the web UI. The reference documented this reaping, but no code performed it: scrub only ever wrote a missing key, and an emptied namespace stayed listed with zero counts indefinitely.
- Deleting a tag in the web UI now drops it from the view as soon as the registry answers, instead of holding the view until the namespace had been listed again: that listing reads every manifest and its referrers, so on a namespace of any size it took far longer than the delete it was reflecting.
- The revisions listing no longer names a buildx attestation twice: the manifest an index points at through its `vnd.docker.reference.digest` annotation is recorded in the referrers index as well, and both were merged, so the entry appeared once without an artifact type and once with it. The web UI rendered the pair as duplicate rows and failed to expand the manifest.
- A filtered referrers listing now serves a full page whenever that many matches remain, where the page was cut over the candidates before the `artifactType` filter ran: a subject whose first hundred referrers were all of another type answered with an empty page, leaving a client that stops on one to miss every match behind it.
- The `_angos/repositories/list` and `_angos/namespaces/list` listings are now filtered by access policy, as the catalog already was: each serves a repository only while it holds a namespace the caller could list tags under, and `namespace_count` counts those alone, so a repository whose policy denies the caller is neither listed nor distinguishable from an empty or unconfigured one, which both now answer `404 NAME_UNKNOWN` as well. A global rule allowing `list-` actions previously exposed every repository, its namespace names and their tag and manifest counts to any caller it admitted. A configured repository is no longer listed before it holds content the caller may see.
- A tag push or delete landing in the same millisecond as the entry it supersedes now wins resolution, where the entry key's millisecond precision left the two tied and the tag decided by digest order instead: a re-point could leave the tag on the older digest, and a delete could answer `202` with the tag still live.

## 1.8.0

### Added

- Vulnerability scanning: a repository with `scan = true` enqueues a durable `scan` job for each image manifest pushed, or stored by a cache miss in a pull-through repository, and its handler asks the scanner service named by `[global.scan]` for a SARIF report and pushes it back as a referrer of the image through the registry's own write path, so the report lists under the referrers API, replicates with the image, and is reclaimed with it by retention.
- Image filesystem exploring: the web UI shows an image's layers merged into one browsable tree, as a list with guide lines or as icon tiles, with the layer that set each entry, a per-layer view of what the chosen layers added, changed or removed, any file opened inline or downloaded, and symlinks followed to their target. A durable `index` job walks each layer once and keeps its listing and gzip checkpoints by the layer digest, under new `_angos/layers/<digest>/entries` and `file` endpoints; a repository with `index = true` indexes each image as it lands, and any other image is indexed the first time someone opens its filesystem.
- `angos scanner grype` and `angos scanner trivy` run the scanner service those jobs call: a stateless `POST /scan` that pulls the named image under the identity of its own `[scanner]` section and answers with the report, with Grype's database pulled at start and refreshed once a day, and Trivy run one scan at a time since it locks its cache.
- The container image is also published with a scanner built in, as `ghcr.io/project-angos/angos:<version>-grype` and `-trivy`, so the scanner service runs as a container with its database under `/cache`.
- `angos worker` drains the `scan` queue whenever `[global.scan]` is configured, sized by `max_concurrent_scan_jobs`, and the server drains it in-process without a durable queue; the `_angos/jobs` admin API and the web UI's Jobs page list it like the other queues.
- `angos reconcile scan` enqueues a scan for every image of a `scan = true` repository that carries no report, or for every image with `--force`, so content pushed before scanning was enabled gets a report and a scanner update can refresh them all.
- The web UI badges a referrer holding a vulnerability report as `vuln`: a SARIF artifact, or an in-toto `vulns` or cosign `vuln` predicate. A report the scan handler attached carries its severity counts as `io.angos.scan.*` annotations, shown in a table beside the image's manifest, beside the report manifest itself, and next to the badge in listings; the counts show next to a `vuln` badge in listings, and the manifest view's Vulnerabilities tab lists every finding, filterable by severity, with package, installed and fixed versions and the advisory link. A predicate now decides the badge before the envelope's artifact type, so an SBOM attested inside an in-toto envelope reads as `SBOM` rather than `SLSA`.

### Changed

- The repositories page lists pull-through caches in their own table, with each cache's upstream, below the hosted repositories.
- Orphan-job clearing, the deletion of queued jobs whose downstream or repository is no longer configured, moved from `angos prune` to `angos scrub`, next to the other derivable state scrub reclaims; prune keeps retention, upload leftovers and orphan namespaces.
- The manifest view splits its detail into tabs, OCI, Pull History, Vulnerabilities (with the finding count) and Filesystem, the last two only when available, each but OCI addressed by a `#` anchor, the platform shown on an index's report following it, so a tab can be linked to; the standalone vulnerability report page was folded into the tab and removed.
- The web UI was redesigned around a calmer, document-like look: a single top bar carries the registry name, the breadcrumb trail, the page links and the theme switcher, pages open with a title, panels and tables use hairline rules and soft tag colours, and the bundled fonts gave way to the system UI font.
- A manifest page is titled by the full name it was opened by, `namespace:tag` or `namespace@digest`, with a copy button.
- A multi-platform index shows the vulnerabilities of its platform manifests in the same panel as an image, with one tab per platform.
- `angos reconcile index` enqueues a filesystem index job for every tar layer of an `index = true` repository that has no listing, or for every layer with `--force`, so listings are ready before an image is first opened, and reclaims the listings no `index = true` repository uses, so dropping the flag and running it frees what on-demand opens left behind; `angos scrub` runs the same reclaim after its walk.
- The Jobs page has one URL per queue, `/jobs/cache`, `/jobs/replication` and `/jobs/scan`, so a queue can be linked to; `/jobs` opens the cache queue.
- **Breaking:** `angos replicate` is now `angos reconcile replication`; options and behaviour are unchanged.
- **Breaking:** a referrer such as a signature, an SBOM or a scan report no longer pins its subject against retention and is no longer judged as untagged content of its own: `angos prune` skips it while its subject resolves and reclaims it with the subject in the same run.
- The container image runs as UID 65534 instead of root, so a bind-mounted data directory must be owned by that user and a mounted private key readable by it; see the upgrade guide.

### Fixed

- An upload whose earlier chunk wrote bytes it never checkpointed is now failed closed when the next chunk lands, instead of promoting a blob longer than its digest covers.
- The HTTP header-read timeout is now armed, so a client that dribbles request headers is dropped after 30 seconds instead of holding a connection for the whole `query_timeout`; an idle keep-alive is closed after the same 30 seconds.
- A configuration reload now reaches an already-open keep-alive connection, so a revoked credential or a tightened policy applies to its next request instead of only after it closes.
- A forwarded client IP is honored only when it parses as an address and is recorded in canonical form, and a proxy connecting over a dual-stack socket as an IPv4-mapped IPv6 address is now matched against IPv4 `trusted_proxies` entries.
- The request scheme a trusted proxy forwards through `X-Forwarded-Proto` is resolved once, so the bearer-token realm and the authorization webhook no longer disagree about whether a request arrived over HTTPS.
- The pull-through and replication client refuses an upload `Location` or a pagination `Link` that points to a different origin than the response, and will not send credentials to a non-HTTPS token endpoint for an HTTPS registry, so a hostile upstream cannot harvest them.
- The embedded web UI is served with `X-Content-Type-Options: nosniff` and `X-Frame-Options: DENY`, so the session-bearing HTML cannot be sniffed or framed.
- A CEL policy rule that errors on evaluated identity or request data no longer copies that value into the log or the denial reason; only the failing operator or method is recorded.
- The `/readyz` probe answers a failing backend with `storage backend not ready` and logs the cause, rather than returning the storage error, which named the bucket and endpoint, to an anonymous caller.
- `/v2/_catalog` now hides a repository the caller may not list: each entry is filtered by the global and the covering repository's access policy, per page. Callers must follow the `Link` header, since a filtered page may hold fewer than `n` names.

## 1.7.2

### Added

- `blob_stream_frame_size` (default `128KiB`) sets the read buffer each frame of a streamed blob response is filled from, replacing a fixed 4 KiB frame that cost a quarter of a million allocations and body writes per GiB served.
- The `/v2/_angos/<name>/namespaces/list` platform object carries the `os.version`, `os.features` and `features` an image index declares, where it previously kept only `os`, `architecture` and `variant`.

### Changed

- A zero in a setting that must be positive, such as `query_timeout` or `max_concurrent_cache_jobs`, and a value under the `claim_ttl_secs` or `pending_refresh_interval_secs` floor are reported by the TOML parser at the offending key rather than by a per-field message.

### Fixed

- The in-process job loops belong to the server rather than to the registry that was built alongside them, so a configuration reload stops the displaced generation's loops at the reload instead of when the last in-flight request releases the old registry.
- A shutdown stops the in-process job loops and waits for them within the drain grace period, so a cache fill or a replication push in flight finishes rather than being killed when the process exits.
- `/v2/_catalog` and `/v2/<name>/tags/list` serve each page from its `last` cursor, so paging no longer costs one content probe per namespace, or a listing of every tag entry, on every request.
- A client certificate file with no trailing newline no longer breaks every outbound mTLS client at startup, where its `END` marker ran into the key's `BEGIN` marker and the key was skipped.
- `max_concurrent_requests = 0` is rejected while the configuration is parsed instead of panicking inside the runtime builder once it was already reported as loaded.
- `angos scrub` and `angos prune` walk a filesystem store once rather than re-walking the whole subtree for every page, so their cost stops being quadratic in the number of objects.
- A chunked `PATCH` to an S3 blob store holds one `multipart_part_size` part instead of two, because the remainder staged by the previous request now streams back rather than being read whole.
- `multipart_part_size` above S3's 5 GiB per-part ceiling is rejected at startup, where a chunked `PATCH` would otherwise have tried to buffer a part that large before S3 refused it.
- A push slower than roughly 175 KB/s no longer times out against S3 and trips the circuit breaker for every other request, because a streamed part upload carries no S3-side deadline: the pushing client paces it.
- A response whose `Content-Length` exceeds what the allocator can serve fails the request instead of aborting the process, since the header no longer sizes the buffer it is collected into.
- An upstream token endpoint answering with an absurd `expires_in` no longer panics the task that caches the token, which on `angos worker` cost a worker slot per such response.
- `angos prune` leaves a manifest revision alone while its record is younger than `gc_grace_secs`, so retention and orphan-namespace clearing no longer delete the platform manifests of a multi-arch push before the index that names them lands.
- A retention tag deletion re-reads the tag and skips it when it points somewhere else by then, so a re-push landing between the policy snapshot and the delete is no longer swept away.
- The in-flight window that shields a push from the grant sweep is measured on the ownership grant rather than on the bytes it names, so a cross-repository mount of an old blob is no longer revoked mid-push.
- A finished reclamation run expires its `v2/gc/` marker a few seconds after the delete instead of removing it at once, so a push whose reference landed after the run's last liveness check backs off rather than committing a manifest onto reclaimed bytes.
- `sync_to_disk = true` now covers uploaded blob bytes, which were only flushed to the page cache, so a power loss can no longer leave a manifest pointing at a truncated blob.
- A lost response to `CreateMultipartUpload` is no longer replayed, where the replay could leave two open uploads for one key and fail the push at completion.
- A batch-delete error carrying no message fails the delete instead of reading as success, so `delete_prefix` no longer reports a prefix as emptied when it is not.
- `ListMultipartUploads` is scoped to the configured `key_prefix`, so upload cleanup on a shared bucket no longer sees another tenant's in-flight uploads.
- A 409 `ConditionalRequestConflict` from S3 is retried as the protocol defines rather than read as "the object already exists", where a scrub demotion could delete a tag-history entry it had never copied.
- A refused S3 request (a denied action, a malformed request) no longer counts as a circuit-breaker failure, so one denied IAM action can no longer open the breaker and fail every other operation.
- An S3 response carrying no `content-length` is an error rather than an empty object, which a `HEAD` reported as a zero-byte blob and a `GET` served truncated.
- `circuit_breaker_threshold = 0` and zero operation timeouts are rejected at startup, where they left the client answering nothing at all.
- The circuit breaker measures its cooldown on a monotonic clock, so a wall-clock step no longer stretches or skips it.
- Revision and referrer records honour `link_cache_ttl` like every other link instead of being cached for a year, so a manifest deleted on one replica or by `angos prune` stops answering `HEAD` and `GET` by digest on the others once the TTL elapses.
- A shutdown stops accepting and lets the requests in flight finish within `shutdown_drain_secs`, where connection tasks were detached and every in-flight `PATCH` or `PUT` was cut with a TCP reset when the runtime went down.
- A configuration reload no longer cancels the asynchronous webhook deliveries the displaced dispatcher had in flight, retries included, which went unlogged.
- A configuration the server refused is no longer cached by the file watcher, where a later certificate rotation would rebuild TLS from paths that never took effect.
- A local tag push or delete is stamped one millisecond above the entry it supersedes, so a replica whose peer's clock runs ahead no longer answers `201` or `202` for a write that lands as the loser and leaves the tag unmoved.
- `immutable_tags` refuses a push only when the tag already points at different content, so the first push of a protected tag and a re-push of what it holds now succeed, as its how-to always described.

## 1.7.1

### Added

- `angos_pull_through_total` counts pull-through cache outcomes per repository and content kind: `hit`, `miss`, and `refresh` for a mutable tag the upstream re-pointed.

### Fixed

- A configuration reload swaps the store and the cadence the job-queue depth gauges are refreshed from, so `angos_job_queue_pending` and `angos_job_queue_failed` describe the queue the server is enqueueing into rather than the one it booted with.
- The OIDC provider whose `issuer` a bearer names validates it first, so a token costs one provider's JWKS lookup instead of every provider's and an unreachable provider no longer delays tokens meant for another. The claim is read unverified and only orders the providers; the one it names still validates in full.
- An OIDC issuer that does not answer is remembered for the JWKS refresh cooldown, so a cold cache during an outage costs one connection attempt or timeout a minute instead of one per request. A refusal is not remembered, since two provider entries can share an issuer.

### Security

- A rejected basic-auth credential is held to a one-second floor and an unknown username is verified against a configured hash rather than a fixed one, so response timing no longer distinguishes an unknown username from a wrong password whatever cost parameters the configured hashes carry.
- A registry token minted from an `[auth.identity]` entry stops validating once that entry is removed from the configuration, as it already did for a removed OIDC provider. Deleting a leaked identity now revokes the tokens it minted rather than leaving them usable until they expire.
- An OIDC token that omits `iss`, or omits `aud` while the provider sets `required_audience`, is rejected instead of satisfying the pin, which compared the claims only when the token carried them.
- `HEAD` and `POST` on `/healthz`, `/readyz` and `/metrics` are refused instead of falling through to the web UI, which answered `index.html` with a 200 and made a `HEAD` probe read a replica as healthy while `/readyz` was answering 503.
- The HTTP metrics label a request method outside the set routes are served on as `other`, so a client can no longer grow the metrics registry by one counter and one histogram series per request.

## 1.7.0

### Removed

- The link-body access-time rewrite that append-only access entries superseded in 1.6.0 is removed. It was unreachable, so recorded pulls are unaffected.
- **Breaking:** legacy link files under `v2/repositories/` are no longer read, converted or repaired. Run `angos scrub` on 1.6.x before upgrading, or content stored only as a link file resolves as absent and its blobs are reclaimed. See [Upgrade Angos](doc/how-to/upgrade.md).
- **Breaking:** `angos migrate` is removed; it rewrote link files, a shape this version no longer reads. Run it, then `angos scrub`, on 1.6.x if your store was seeded from a raw `distribution` layout. See [Upgrade Angos](doc/how-to/upgrade.md).
- Transaction-engine `.tx-*` leftovers are no longer a recognized shape; `angos scrub` quarantines any that survive to `_lost_and_found/` instead of reclaiming them.
- **Breaking:** legacy blob-index shards (`v2/blobs/<digest>/refs/*.json`) are no longer read or converted. Run `angos scrub` on 1.6.x before upgrading, or a blob referenced only by a shard is reclaimed. See [Upgrade Angos](doc/how-to/upgrade.md).
- The legacy single access-time keys (`v2/ns/<ns>!atime/{tag,rev}/...`) are no longer read or retired; a target's last pull comes from its access entries alone. A leftover key is quarantined by `angos scrub`, and a target that has never been pulled since the upgrade reports no last-pull time until its next pull.
- The legacy upload artifacts (`startedat` and `hashstates/<offset>`) are no longer read; a session lives in its `session.json` alone. An upload begun by a pre-1.6 binary and never touched since cannot resume, and `angos prune` reaps it on its next run.
- The catalog, tag, revision and referrer listings read the current shapes alone; they no longer merge in a `v2/repositories/` tree walk. Content stored only as a legacy tree stops enumerating as well as resolving, so it no longer lists as an entry that 404s on read.

## 1.6.1

### Fixed

- `POST /token` answers `405` with `Allow: GET` instead of `400`. containerd probes the OAuth2 form of the token endpoint before the plain `GET /token` angos serves and falls back only on 401, 404 or 405, so the old `400` failed every BuildKit push with `unsupported route: POST /token`.
- `angos scrub` no longer recreates every referrer on every run. A referrer is recorded under `!ref/` and given no legacy link file, but its link check read only that file, so each run repaired links the repair could not affect and the next run reached the same verdict.

## 1.6.0

### Changed

- The internal transaction engine is removed: `lock_strategy` and `conditional_operations` are accepted and ignored, and `angos scrub` reclaims leftover `.tx-*` keys and repairs any torn legacy write from content.
- Registry metadata is stored as write-once keys under `v2/ref/`, `v2/ns/`, and `v2/cat/`; legacy shapes keep answering reads until `angos scrub` converts them, so no migration step is required.
- Blob reclamation moves entirely to `angos scrub`, fenced by `v2/gc/` run markers and the `[global] gc_grace_secs` knob (default 300).
- Deletes answer `202 Accepted` while the bytes wait for the next sweep, and a write racing an active reclamation answers 503 `RECLAMATION_IN_PROGRESS` with `Retry-After`.
- The durable job queue serialises workers with leased claim keys instead of distributed locks, using atomic create-if-absent where the backend supports it and advisory claims with a logged warning where it does not.
- `[global.job_queue] claim_ttl_secs` (default 60) bounds how quickly a crashed worker's jobs are taken over.
- Tag history is retained: timestamps carry millisecond precision and scrub demotes superseded entries to a per-namespace `!hist/` prefix, keeping the hot tag listing at one entry per tag.
- Tag entries record the manifest's size and annotations (reserved `org.opencontainers.distribution` keys excluded), so history can serve full descriptors once the tag-history API lands.
- The catalog and tag listings serve ordered pages straight off key listings, the catalog from the `v2/cat/` index alone; a namespace whose index key is missing lists again after the next scrub backfill.
- Pushes write none of the legacy layer/config/index-child link files, and `angos scrub` retires the existing ones, leaving `v2/repositories/` to upload sessions only.
- `angos scrub` also retires legacy link files for content whose bytes were never fetched, which a pull-through cache accumulates for every un-pulled platform of a multi-arch index.
- Upload-session metadata collapses into one `session.json` per session; sessions begun by an earlier version still resume, complete, and age out.
- Access times are append-only entries carrying the pulling client's identity, kept as a rolling audit log whose superseded entries `angos scrub` collects.
- The admin API exposes per-target pull history at `GET /v2/<name>/_angos/pulls/list`, and `[global] atime_audit_window_secs` (default 3600) sets how long it is retained.
- `access_time_debounce_secs` is accepted and ignored: every stamped pull writes its entry inline.
- `angos scrub` reclaims orphaned job left-over dedup indexes.
- The admin repository and namespace listings resolve names from the `v2/cat` index alone, reading only the requested repository's key range and dropping the per-namespace content probe. A namespace emptied since its last write lists, with zero counts, until scrub reaps its index key.
- A namespace listing issues each namespace's tag, manifest, and upload counts together rather than one after another, cutting the round trips behind the web UI's namespace table by a third.
- A manifest's last pull time counts pulls through its tags, not only those naming its digest, so a client that resolves a tag and stops there no longer reads as never pulled. Nothing extra is written on the pull path.

## 1.5.1

### Added

- `auth.oidc.<name>.bearer_token_file` presents a token on those fetches instead, read per fetch and sent only to the issuer's own origin, so angos reaches a closed kube-apiserver with its own service-account token.

## 1.5.0

### Added

- An optional token service exchanges a client's credential for a registry-signed bearer token at `GET /token`, so a short-lived CI credential no longer has to outlive the push it starts.
- `auth.oidc.<name>.required_claims` rejects a token that does not carry the claims listed, before any access policy runs.
- `server.handshake_timeout` bounds how long a client may take to complete its handshake, dropping the connection when it does not.
- `auth.oidc.<name>.server_ca_bundle` trusts a private CA for that provider's discovery and JWKS fetches, so an issuer such as a kube-apiserver needs no host-wide trust.
- `auth.oidc.<name>.client_certificate_bundle` and `client_private_key` present a client certificate on those fetches, so a cluster that keeps discovery closed to unauthenticated users can still back image pulls with projected service-account tokens.
- EXPERIMENTAL: `contrib/kubelet-credential-provider` hands the kubelet the pulling pod's service-account token as its registry credential, so an image pull authenticates as the workload instead of a shared `imagePullSecret`. It ships as a released Linux binary, with a DaemonSet that installs it on every node and restarts the kubelet only when the binary changes.
- The `has_repository_policy()` access-policy function lets a global rule admit only what a `[repository]` declaring its own `access_policy` will decide, instead of restating every repository rule globally.
- A `[repository]` declaring `namespace = "docker.io"` serves pulls naming it in the proxy `?ns=` parameter and echoes `OCI-Namespace`, so a mirroring client such as containerd needs no path prefix; an `ns` no repository declares, and `ns` on a write, are ignored.
- A blob upload `POST` carrying `?digest=` and the blob as its body now completes in that one request, returning `201 Created`, instead of answering `202` and making the client send every byte again.
- A blob upload started with `?digest-algorithm=` hashes each chunk under that algorithm alone rather than every supported one, and the hint reaches access policies as `request.digest_algorithm`.

### Changed

- **Breaking:** the angos extension endpoints moved from `/_ext/...` to `/v2/_angos/...`, the extension namespace the distribution spec reserves, and `/_ui/config` to `/v2/_angos/ui/config`; the web UI still serves from `/`, and [Upgrade Angos](doc/how-to/upgrade.md) maps every path.
- **Breaking:** the version check answers `GET /v2/` only, the endpoint the spec defines (end-1); the same path without its trailing slash now answers `404`.
- **Breaking:** the catalog and tag listings reject a `?n=` they cannot read (`n=abc`, a value above 65535) with `404` instead of silently serving an unpaginated page; an empty `?n=` still reads as absent.
- **Breaking:** a blob upload starts at `POST /v2/<name>/blobs/uploads/` only, the endpoint the spec defines; the same path without its trailing slash now answers `404`.
- **Breaking:** a chunk's `Content-Range` is read as `<start>-<end>` only, the grammar the spec pins to `^[0-9]+-[0-9]+$`; a `bytes=`-prefixed value and one naming no last byte (`0-`) now answer `416`.
- **Breaking:** `mediaType`, `artifactType` and the `?artifactType=` filter reject a parameter section (`; charset=utf-8`) instead of silently dropping it, only `Content-Type` still carrying one. See [Upgrade Angos](doc/how-to/upgrade.md).
- **Breaking:** an upload session is addressed by the canonical hyphenated UUID the registry issued; the braced, URN and unhyphenated spellings now answer `404`.
- **Breaking:** CEL access policies read an upload session as `request.session_id`; the field was named `request.uuid`.
- **Breaking:** OIDC providers are no longer typed. `provider = "github"` and `provider = "generic"` are gone; a provider is now an issuer plus how its tokens are validated, so every entry takes the same options. A GitHub Actions entry spells out the issuer it used to get for free; see [Upgrade Angos](doc/how-to/upgrade.md).
- **Breaking:** `identity.oidc.provider_type` is removed from access policies and the denial audit log. It only ever distinguished the two built-in provider types; `identity.oidc.provider_name`, the entry's own name, tells providers apart.
- Cached JWKS and discovery documents are keyed by issuer alone rather than by issuer and provider type, so two entries trusting one issuer share a fetch. Existing entries are refetched once on upgrade.
- **Breaking:** 4XX error bodies carry only the OCI codes the spec defines, so a client matching on the previous ones must update: `BAD_REQUEST` becomes `UNSUPPORTED`, `NOT_FOUND` becomes `NAME_UNKNOWN`, `RANGE_NOT_SATISFIABLE` becomes `SIZE_INVALID`, and the immutable-tag or concurrent-write `CONFLICT` becomes `DENIED`, each keeping its message and HTTP status. `REPLICATION_SUPERSEDED` is unchanged and answers replication writes only.
- **Breaking:** `[blob_store]` is required, and an `fs` backend whose `root_dir` is empty is refused. A configuration naming neither used to start a working registry rooted at the process working directory, which in a container is the ephemeral layer, so every pushed image was lost on restart.
- Response header names are emitted lowercase (`docker-content-digest`, `oci-subject`). HTTP header names are case-insensitive, so OCI clients are unaffected; a script matching the previous mixed-case spelling is not.
- A dead-lettered job that can never succeed records its `last_error` as `terminal failure: ...`, where an authorization denial used to read `denied: ...`; the same jobs dead-letter as before.
- The referrers endpoint pages at 100 entries and advertises the next page in a `Link` header, so a widely referenced subject is no longer resolved and served in one response; the web UI reaches the later pages through a "Load more referrers" control.

### Fixed

- Replicating a sha512 subject to an OCI-1.0 downstream no longer fails: the referrers fallback tag is truncated to the schema the registry itself serves, instead of a name too long to be a tag.
- A replication push whose manifest body cannot parse dead-letters at once instead of spending its whole retry budget on bytes that will never change.
- A referrer replicated to an OCI-1.0 downstream keeps its annotations and, lacking its own `artifactType`, its config media type, so the fallback tag index lists what the referrers endpoint would.
- A client that connects and then stalls no longer holds up every other connection on that listener: handshakes run per connection instead of inline in the accept loop, and each is bound by `handshake_timeout`.
- A listener survives a transient accept failure such as an exhausted descriptor table, backing off and retrying instead of terminating the server.
- Content pushed to a namespace no `[repository]` entry matches can now be pulled back: retrieval required a configured repository while every other route did not, so such a namespace was writable, listable, and unreadable.
- A global authorization webhook now also gates a request to a namespace no `[repository]` declares, which used to skip it entirely and be decided by the global access policy alone.
- A JWKS key angos cannot turn into a decoding key now reports the provider unavailable, as the fetch and parse before it already did, instead of surfacing as an internal error.
- A basic-auth username matching an OIDC provider name is refused at startup instead of locking that user out, since a Basic credential naming a provider is read as that provider's token.
- An authorization webhook now receives the caller's OIDC provider and subject, so it can decide per user and its decision cache no longer serves one answer to every OIDC caller performing the same action.
- An upstream token response that omits `expires_in` is now cached for the 60 seconds the spec defines as its default rather than an hour, so angos stops sending a token long after its issuer stopped honouring it.
- An `auth.oidc.<name>.allowed_algorithms` naming more than one key family, such as `RS256` and `ES256`, admits a token signed with any of them instead of rejecting every token that provider issues.
- A referrers request whose digest or `artifactType` is malformed is answered with `400 DIGEST_INVALID` as the spec requires, instead of the `404` an unserved path gets.
- A blob `GET` carrying a `Range` angos cannot read (an unknown unit, or syntax that does not parse) serves the whole blob as RFC 9110 requires, instead of `416`, which now answers only a range that reads correctly and cannot be met.
- A manifest pushed with parameters on its `Content-Type` (`; charset=utf-8`) is accepted rather than refused as a media-type mismatch, and the parameters are dropped instead of stored and echoed on pull.
- Listing the tags of a namespace that holds nothing answers `404 NAME_UNKNOWN` instead of `200` with an empty list, so a client can tell an absent repository from one whose tags were all deleted, which still answers `200`.
- A referrers listing on a pull-through repository merges the upstream's referrers with the cached ones, an unreachable upstream being left out rather than failing the request; the tag listing still reports cached tags only, see [API Endpoints](doc/reference/api-endpoints.md).
- A referrer whose manifest carries no `mediaType` is listed under the type its shape implies rather than dropped from the listing.
- The referrers listing folds in the entries a client recorded under the fallback tag before the API existed, so a repository imported from such a registry keeps them.
- A chunk upload whose `Content-Range` disagrees with its own `Content-Length` is refused with `416` before a byte is committed, and a chunked body that does not fill the window it announced is refused too, cancelling the session.
- A blob `HEAD` carries `Accept-Ranges`, which only `GET` sent, so a client learns a blob is rangeable without fetching it.
- A manifest larger than `global.max_manifest_size` is refused with `413`, matching the blob size limit, instead of `400`.
- A ranged blob pull on a pull-through repository forwards the range to the upstream instead of returning `416` until the blob is cached, so one URL no longer answers `206` or `416` depending on cache state.
- `top_pushed(n)` and `top_pulled(n)` rank only the tags carrying the time they order by, so a namespace holding n tags or fewer no longer keeps every tag forever whatever its push and pull history.
- `prune` collects an orphan manifest and everything under it in a single run, where it used to free one nesting level per run and let digest order decide what a run reclaimed.
- A manifest delete whose body cannot be read is refused rather than committing a cascade that names no config, layer or child links, which used to strand those links holding their blobs with no body left to replan the cascade from.
- `scrub` no longer reclaims a blob's bytes when its shard walk read references the per-blob index read did not, so a backend that drops a key from a listing can no longer make a referenced blob look unreferenced.
- An S3 listing that reports itself truncated but names nowhere to resume from is refused as a protocol error, where it used to be served as a complete listing (and, for multipart parts, re-request the first page forever while the collected parts grew unbounded).
- A job record whose body will not parse is discarded by the claim scan, deletable through the admin API, and left out of a listing rather than failing it; one truncated record used to make every job queued after it unreachable, with hand-deleting the object the only way back. A discarded cache fill re-enqueues on the next pull-through and a replication push on the next write or `angos replicate` sweep.

## 1.4.5

### Fixed

- A transaction intent record that no longer decodes is reclaimed by the engine janitor once it ages out, instead of sitting in the log forever and holding off every scrub repair as though a transaction were still in flight.
- A manifest declaring both image content (`config`/`layers`) and index content (`manifests`) is refused on push, since the image spec makes the two mutually exclusive; one already stored stays readable as the index it lists.
- A malformed `?artifactType=` on the referrers endpoint is rejected rather than silently dropped, which used to turn a bad filter into an unfiltered listing of every referrer.
- A transaction read that recorded a key as absent now conflicts when a zero-length object appears at that key, instead of mistaking it for the absence it recorded and writing over another writer's fresh entry.
- A multipart part upload whose response carries no `ETag` now fails at that part, naming it, instead of defaulting to an empty string that the S3 backend rejects later at `CompleteMultipartUpload` with no clue which part was at fault.
- `angos migrate` now rewrites each link inside a transaction that reads it, so a tag push landing mid-run is kept instead of being silently reverted to its pre-push target.
- A blob PUT naming a session the registry does not hold is refused at the upload endpoint rather than relying on the storage layer to reject the write.
- A job's `lock_key` is now a validating type that rejects the `%` reserved by the dedup-index encoding, so two distinct lock keys can no longer encode to one index path and falsely coalesce.
- The namespace listing skips a directory whose name is not a valid namespace instead of failing the whole request, so one stray directory no longer breaks the web UI's view of a repository.
- The cross-namespace blob-reference check now reads shard contents rather than presence alone, so a legacy or corrupt empty shard in another namespace no longer blocks a blob's reclamation forever.
- The Redis cache URL is held in the redacting `Secret` wrapper, so a password carried in its userinfo no longer reaches logs when the loaded configuration is debug-formatted.
- Every failing required event webhook is now logged, so when several fail in one dispatch the ones after the first are no longer visible in metrics alone.
- Redis connections are managed rather than per-call: the lock backend opens one connection instead of one per operation, and both it and the cache backend reconnect on their own, so a Redis restart no longer disables the authorization, JWKS, and upstream-token caches until angos is restarted.
- Aborting an upload another replica already aborted now counts as done rather than failing, so two prune runs sharing a bucket no longer report a spurious error.
- S3 multipart uploads respect the protocol's part limits: a large append is split to stay under the 5 GiB per-part ceiling instead of failing the push, a configured part size below the 5 MiB floor is raised to it rather than failing at completion, and an upload past 10,000 parts is refused before its bytes are streamed.
- An upload write whose body is longer than its declared length is rejected on the S3 backend as it already was on the others, instead of silently discarding the excess.
- A chunked upload now keeps one hasher checkpoint instead of one per chunk, so the listing every append and finalize performs no longer grows with the number of chunks, and completing an upload probes its liveness marker rather than reading the whole session.
- Cached upstream bearer tokens are scoped to the credential that obtained them, so two clients configured against the same registry with different usernames no longer serve each other's tokens and act as the wrong identity.
- Upstream request logging moved to debug and no longer includes the query string, keeping the signed state in a server-assigned upload-session URL out of the logs and pull-through probe traffic out of info-level output.
- `angos migrate` now warns past a link it cannot read or rewrite and reports the count in its summary, instead of one defective object aborting the whole run.
- A JWT whose key id is absent from the cached JWKS now forces at most one provider refetch a minute rather than one per request, so unauthenticated tokens carrying random key ids can no longer amplify into outbound requests to the identity provider.
- Resuming a child listing from a directory name on the S3 backend no longer re-emits that directory forever or skips siblings sorting between it and its delimiter, so paging through a namespace's children terminates and returns every child.
- An upstream or storage outage is no longer reported to clients as a missing image: a non-404 upstream status on a blob fetch and a backend fault on a local manifest read now surface as errors instead of collapsing into 404, and a routine manifest miss is logged at debug rather than error.
- A cached upstream token now indexes the URL it served, so requests to a token-auth upstream stop paying an extra unauthenticated round trip and 401 for every URL other than the one that first obtained the token.
- A streamed blob download from S3 is no longer cut off once the per-attempt timeout elapses, so pulling a large layer over a slow connection completes; a transfer that stalls is still ended by a read timeout that resets on every read.
- Multipart cleanup now treats only a genuinely absent session marker as proof that an upload was abandoned, so a transient backend failure during a prune pass no longer aborts an in-progress upload and destroys the parts it had already committed.
- An upstream that refuses a request after angos refreshes its token now reports a denial rather than an opaque failure, so a replication job whose credential lacks the scope dead-letters immediately instead of retrying to its attempt limit, and reads classify it the same way writes already did.
- Raising `angos prune --concurrency` no longer multiplies into that many in-flight metadata reads squared, since the per-namespace tag reads keep their own fixed fan-out instead of borrowing the knob that already bounds the namespace walk.
- A client header listed in an authorization webhook's `forward_headers` now reaches the webhook with every one of its values instead of just the first, and the extra values are part of the decision cache key.
- A replication push whose blob or child-manifest transfer fails now lets its siblings finish instead of dropping them mid-transfer, which left their upload sessions open on the downstream until its own garbage collection.
- A replication delete job now carries the referrer's subject, so a retry that finds the manifest already gone downstream can still drop its stale descriptor from the OCI 1.0 referrers fallback index.
- Pushing a manifest whose `schemaVersion` is not 2 is now refused instead of stored with none of its blobs linked, leaving them to be reclaimed as orphans.
- A malformed `?from=` on a blob-upload POST is now refused instead of ignored when no `?mount=` accompanies it, matching the `?mount=` and `?digest=` values on the same request.
- An upload directory whose name is not a session id is now quarantined by scrub like any other unrecognized key, instead of being reported as a session that only prune could reach.
- A directory whose name is not a valid namespace no longer appears in the `_catalog` listing or the admin namespace listing, matching how a malformed tag directory is already dropped; scrub still reports and reclaims it.
- An `Accept` member that is not a media range is dropped instead of being relayed verbatim to an upstream on a pull-through request; the wildcard forms clients actually send (`*/*`, `type/*`) are unaffected.
- An upload session whose stored state no longer decodes is now reaped by prune instead of kept forever, since re-reading it returns the same bytes; a session whose read failed transiently is still kept.

## 1.4.4

### Added

- The namespace listing reports a `tag_count` alongside the manifest and upload counts, which the web UI shows as a column.

### Fixed

- A completed upload is now promoted only when the assembled object is exactly as long as the bytes the session hashed, so an append that failed after durably writing bytes can no longer leave a resumed upload serving a blob whose content does not hash to its digest.
- A `[server.tls]` section that does not parse now fails startup instead of falling through to a plaintext listener, so a malformed TLS configuration can no longer silently downgrade the registry to HTTP.
- Repository names accept the full distribution-spec separator set, so a name using a double underscore or a run of dashes such as `a__b` or `a--b` is no longer rejected on push, pull, and pull-through mirroring.
- `request.reference` reaches CEL access policies as the documented string rather than a tagged object, so a rule such as `request.reference == "latest"` now matches instead of never firing.
- The web UI discards responses from a superseded load and guards `Load more` while a page is in flight, so navigating or paging quickly no longer shows stale data or appends a page twice.
- A failed action in the web UI is reported in a banner above the view it was taken on instead of replacing the page, and deleting the tag being viewed navigates to the digest rather than stranding the user on a 404.
- The web UI downloads a layer through a plain link, so the browser streams it to disk instead of holding a blob that is routinely multiple gigabytes in tab memory.
- Repository, namespace and manifest rows in the web UI carry a real link, so the primary drill-down is reachable by keyboard.
- The web UI resolves a browse path against the configured repository names, so a repository whose name contains a slash such as `team/website` opens its own listing instead of being read as the repository `team` and reporting 404.
- The web UI lists the namespaces nested under the path being browsed, so an intermediate level of a name such as `team/website/backend` shows what lives below it instead of an empty manifest list.
- A browse URL with a trailing or doubled slash now names the same path as one without, instead of resolving to an invalid namespace and reporting 404.
- Deleting a tag or cancelling an upload in the web UI no longer refetches the namespace listing, which costs a store walk and three backend listings per namespace, so an action on a repository holding many namespaces completes without that delay.
- A remote that omits the SHOULD-level `Docker-Content-Digest` header no longer breaks pull-through or replication: a manifest GET recovers the digest by hashing the body, and a HEAD that cannot report one refetches or pushes instead of failing.
- A `Docker-Content-Digest` that is present but unparseable is no longer read as an absent one, so a blob mount advertising garbage is rejected instead of being accepted as converged, and a manifest push whose echo cannot be parsed logs a warning rather than silently skipping the divergence check.

## 1.4.3

### Added

- `-c` is repeatable: configuration files are merged in order with later files winning, so credentials can live in their own file and rotate without a restart.

### Fixed

- The configuration watcher now matches events against every spelling of a watched path, so hot reload and certificate rotation keep working on Linux when the path is reached through a symlink, as it is under a Kubernetes Secret or ConfigMap mount.
- The `X-Forwarded-Proto` header sent to authorization webhooks now reports the scheme the listener served the request on, so a TLS listener reports `https` instead of always `http`.

## 1.4.2

### Changed

- The web UI's embedded assets are served straight from the binary instead of being copied into a fresh buffer on every request.

### Fixed

- A manifest push now checks reference ownership inside the link transaction (strict rejects, permissive drops the link), so a delete or prune reclaiming a referenced blob mid-push can no longer slip a manifest whose layer bytes are gone past the pre-write validation.
- The pull-through cache-fill grant path now checks byte presence inside the blob-data lock, so a reclaim racing the fill can no longer leave a dangling ownership grant on deleted bytes.
- A committed link delete no longer sweeps its directory prefix afterwards (the transaction removes the link and the FS backend prunes emptied directories itself), so the sweep can no longer erase a tag or revision a concurrent push re-created after its 201.
- Blob-index removals now re-check under the blob-data lock that the entry is still byteless or dangling before applying, and the delete path's reclaim decision now shares the commit-validated shard read, so a concurrent push, upload, or cache fill can no longer lose its just-written grant or have a referenced blob's bytes reclaimed.
- A link transaction now plans one mutation per repeated operation, so pushing a manifest that lists the same layer digest twice no longer erases that layer's other referrers and drops its link when the manifest is deleted.
- A lock heartbeat or release that has to re-read the lock object now checks the body's writer nonce first and gives the lease up one tick before the TTL expires, so a holder whose refresh failed can no longer reclaim or delete the lock a peer took over after expiry.
- A lock-coordinated transaction that aborts after one of its mutations applied now reports a non-retriable partial commit, so the caller's retry can no longer commit fresh state that the recovery loop later reverts by replaying the preserved intent.
- A manifest delete by digest now resolves and plans its tag cascade inside the blob-data lock, so a tag pushed to that digest while the delete waits is deleted with it instead of surviving as a tag that serves a revision the delete removed.
- The recovery loop now re-reads an intent after taking its lock, so a transaction its owner finished or advanced in that window is no longer replayed from a stale snapshot (which could delete an object a later transaction re-created) or rolled back after its first mutation committed.
- Scrub now repairs a manifest's child links and grants only for digests the namespace already references, so with `allow_missing_manifest_references` enabled it can no longer hand a namespace the cross-namespace read access the push deliberately withheld.
- A lock object whose body no longer parses is now reclaimed by the lock janitor once its object mtime ages past the longest permitted lock TTL, instead of blocking every acquire on that key until an operator deleted it by hand.
- A job claim whose dedup index cannot be retired is now left for the next scan instead of running with that index live (which coalesced every same-`lock_key` enqueue into the running job and dropped its write), and a rescheduled retry no longer overwrites an index a concurrent enqueue just pointed at its own fresh job.
- Error paths now reclaim what they staged instead of leaving it for scrub: an aborted transaction discards its staged bodies, a failed or rejected pull-through cache fill drops its upload session, and a completion whose bytes hash to the wrong digest aborts the session rather than keeping a full blob on disk.
- `HEAD /v2/` now answers the API version check instead of falling through to the web UI and serving `index.html` with a `200`.

## 1.4.1

### Fixed

- `angos migrate` now backfills a manifest link's `media_type` from the body, so a tag or revision served after migration advertises the `Content-Type` that go-containerregistry clients such as kaniko require and reject when absent.
- Contended CAS transaction retries (blob-index shard merges and the whole-transaction retry loop) now back off with jitter instead of retrying in lockstep, so concurrent writers on a shared shard converge in-band on S3 rather than stranding partial commits for the recovery loop.
- Scrub's repair-settle check is now budgeted by re-check attempts instead of a wall-clock deadline, so a slow intent-log scan on S3 no longer exhausts the budget before a single real re-check and defers every repair.

## 1.4.0

### Security

- Debug-formatting a registry client (pull-through upstream or replication downstream) no longer exposes the configured password; the client stores it in the redacting `Secret` wrapper.
- A pull-through cache fill now rejects a fetched blob whose bytes do not hash to the requested digest, so a compromised or man-in-the-middle upstream can no longer poison the cache with content stored under a trusted digest.
- A 5xx response body no longer includes the internal error string (which could carry a backend URL or connection detail); the full detail is logged server-side and the client receives only the error code and a request id to quote.
- The authorization-webhook decision cache is now keyed on the full set of forwarded request headers (host, URI, and operator-forwarded headers) rather than just identity and action, so a cached allow can no longer be replayed across a different forwarded context the webhook could have denied.

### Added

- New `angos migrate` command rewrites pre-JSON bare-digest link files as JSON, converting registries seeded from a raw Docker `distribution` on-disk layout.
- New `scrub --delete-unknown` flag deletes unrecognized keys outright instead of quarantining them under `_lost_and_found/`.
- New `prune --concurrency` option (default 25) checks namespaces, uploads, blobs, and shards concurrently within each sweep, like the scrub walk.
- New OIDC provider options `http_request_timeout_secs` (default 30) and `jwks_refresh_timeout_secs` (default 5) make the previously hardcoded JWKS/discovery fetch timeouts configurable per provider.
- Previously hardcoded operational constants are now configurable (the S3 circuit breaker, children-scan and namespace-walk fan-outs, presigned-URL TTL, durable-queue retry policy, S3 lock ambiguous-write retries, and shutdown drain grace), and the prune/replicate sweep fan-outs derive from their concurrency options.

### Changed

- Scrub is rewritten as a single concurrent walk that categorizes and validates every object key: all checks always run, unreadable objects are deleted, and unrecognized keys are quarantined under `_lost_and_found/`; run scrub from the same version as the server fleet.
- Prune now owns configuration-relative and age-gated reclamation: orphan namespaces and orphan jobs are always cleared, and a single `-u/--uploads` window (default 1h) gates upload sessions, orphan S3 multiparts, and byteless blob-index entries.
- Grant-only blob ownership (a blob uploaded whose manifest never landed) is now decided by the retention policies like any other untagged content, with the `-u` window shielding in-flight pushes.
- The transaction engine's garbage janitors (orphaned staging bodies, expired lock objects) no longer run as background loops in the server and worker; `angos scrub` sweeps them instead, while the recovery loop stays in serving processes.
- A `put-manifest` CEL policy input now exposes `request.digest` (by-digest push) and `request.tags` (the tags the push creates) instead of `request.reference`; update any access policy that gated a manifest push on `request.reference`.
- The `_ext` namespace walk now lists a directory's siblings concurrently, and a single-repository listing walks only that repository's subtree, so the repository and namespace listings are no longer bottlenecked by sequential whole-store scans on S3.
- `angos prune` now fails to start when a retention rule uses `last_pulled_at` or `top_pulled` while `update_pull_time` is disabled, instead of silently treating every image as never pulled.
- Every listing-driven operation now streams pages lazily and fans out its per-item reads with bounded concurrency, so maintenance sweeps, the `_ext` info endpoints, and the engine janitors are bound by backend latency instead of serialized round-trips; whole-store blob enumeration additionally walks its hash-shard prefixes in parallel.
- Complete child enumerations (notably the tags listing) now read the directory once on the filesystem backend and scan disjoint name ranges concurrently on S3, instead of chaining every page through one continuation token.
- `/readyz` now probes storage with one bounded listing instead of enumerating the whole namespace catalog on every poll, and the namespace walk keeps its scan fan-out saturated instead of pausing at every tree level.

### Fixed

- A failing required event webhook no longer skips that event's delivery to the remaining endpoints; the failure is surfaced after every matching webhook got its delivery.
- Async event-webhook deliveries no longer accumulate one finished task handle per event for the life of the server, and their delivery-duration metric now measures the actual delivery instead of the task spawn.
- A configuration reload now applies `query_timeout` and `query_timeout_grace_period` changes to the non-TLS listener; previously only the TLS listener picked them up without a restart.
- Delete and reclaim decisions no longer treat a failed blob-index read as an absent index: a corrupt shard fails the transaction and a prune revision whose index read errors is skipped, instead of either green-lighting deletion.
- A replication or cache-fill job whose downstream or upstream returns `403` is now dead-lettered immediately as a terminal denial instead of retrying until its budget is exhausted, since retrying cannot clear a permission failure.
- A transient backend failure while retiring an orphaned job dedup index is now surfaced instead of being swallowed as a miss, so the lingering index can no longer make an enqueue collide on its `PutIfAbsent` and silently drop a distinct job as a false duplicate.
- A job claim now re-reads the pending file after acquiring the execution lock, so a job completed by another worker in the gap between the first read and the lock is skipped instead of being re-run and possibly dead-lettered a second time.
- The S3 client's `User-Agent` now advertises the angos release version instead of the internal transport crate's `0.1.0`.
- A blob `HEAD` now returns `500` for a transient or internal storage fault instead of reporting the blob absent with a `404`, matching the `GET` path; only a genuine miss is a `404`.
- A `prune = true` reconcile no longer enqueues a delete for a downstream tag on the strength of a stale local snapshot; each prune candidate is re-checked against live local state, so a tag pushed mid-reconcile is not reaped.
- Retention no longer treats content with an unknown push time (a migrated legacy link carries none) as pushed at the Unix epoch; an age rule like `image.pushed_at > now() - days(30)` now keeps it instead of deleting it, while never-pulled content stays eligible for pull-age deletion.
- The web UI manifest tree no longer hides a manifest that lists itself as a parent or referrer; the self-reference is ignored so the manifest still renders.
- Navigating the web UI quickly between manifests or namespaces no longer lets a slow earlier response overwrite the current view; a superseded load is discarded.
- A repository access policy written as `default = "deny"` with no rules now denies as configured; it was previously indistinguishable from an absent policy and silently ignored.
- Concurrent pushes sharing a layer no longer strand a blob-index shard update as a permanent partial commit that the recovery loop logged "precondition failed" for on every sweep; shard updates are now idempotent merges that converge under contention.
- The recovery loop now abandons a committed transaction that stays unreconcilable past a one-hour grace instead of replaying it forever, clearing legacy stranded intents after upgrade; the blob index is reconciled by `angos scrub`.
- The web UI could not display a manifest or download a blob when redirects were enabled, because a browser cannot follow the cross-origin redirect to a pre-signed S3 URL; GET requests carrying the `X-Angos-No-Redirect` header are now served inline.
- The transaction engine's body janitor never actually reclaimed orphaned `.tx-bodies/` staging: it mishandled the listing's relative names and always concluded there was nothing to delete.
- On the filesystem backend, deleting a single object sometimes left its now-empty parent directories behind, and directory-based listings served them back (a deleted tag kept appearing in the tag list).
- Referrer listing now reads fallback manifest content through the blob store, so referrers resolve when the blob and metadata stores use separate backends.
- A multi-key lock acquisition hitting a hard storage error during stale-lock recovery no longer leaks its already-acquired lock objects until TTL expiry.

### Removed

- The deprecated `access_policy.default_allow` boolean is removed; set the typed `default = "allow"` or `default = "deny"` instead.
- The deprecated `cache_store` config section is removed; use `cache`.
- The deprecated `storage` config section is removed; use `blob_store`.
- The deprecated `global.enable_redirect` boolean is removed; use `global.enable_blob_redirect` and `global.enable_manifest_redirect`.
- The legacy single-file blob index (`index.json`) runtime fallback and its scrub migration are removed; run `angos scrub` on the prior version before upgrading, or references held only in an un-migrated `index.json` are lost.
- The pre-JSON bare-digest link-metadata runtime fallback is removed; such links no longer resolve until `angos migrate` rewrites them as JSON.
- The manifest `media_type` runtime fallback and its `scrub --media-types` backfill are removed; run `scrub --media-types` on the prior version before upgrading, or a manifest whose link lacks a `media_type` is served without a `Content-Type`.
- Scrub no longer prunes the dead pre-1.3 namespace-registry objects (`_registry/`); run `scrub` on the prior version before upgrading to have them removed automatically, otherwise the inert objects can be deleted manually.
- The deprecated `scrub --retention` and `scrub --replicate` flags are removed; use `angos prune` and `angos replicate`.
- All scrub selection flags (`--tags`, `--manifests`, `--blobs`, `--links`, `--reconcile-blob-index`, `--referrers`, `--replication-orphans`, `--cache-orphans`, `--uploads`, `--multipart`, `--orphan-grants`, `--orphan-namespaces`) are removed; every structural check always runs and the rest moved to `angos prune`.
- The deprecated `[metadata_store.s3.capabilities]` table is removed; set `conditional_operations` (a config still carrying `capabilities` now ignores it and probes at startup).
- The pre-JSON resumable-hash checkpoint fallback is removed; a chunked upload checkpointed by a pre-1.3 build restarts on resume across the upgrade instead of continuing.

## 1.3.2

### Security

- `X-Forwarded-For`/`X-Real-IP` are no longer trusted unconditionally: the client IP used by access policies and webhooks now comes from these headers only when the peer is listed in the new `global.trusted_proxies` option, otherwise from the socket address.
- Basic-auth response timing no longer reveals whether a username exists: an unknown username now costs the same Argon2 verification as a known one.
- Duplicate usernames across `[auth.identity]` entries are now rejected at startup instead of nondeterministically shadowing each other's identity id.

### Added

- New `manifest.pull` and `blob.pull` event-webhook kinds fire on successful `GET` requests (including redirect responses), so pulls can be tracked externally; prefer the `async` delivery policy for these high-volume events.
- Event payloads gain an `actor.internal` field naming the internal process behind an operation: retention deletions now emit `manifest.delete`/`tag.delete` with `internal = "prune"`, and pull-through cache fills emit `manifest.push`/`blob.push` with `internal = "cache"`.

### Changed

- On an S3 metadata store, an unset `lock_strategy` now defaults to the shared S3 lock when the provider supports conditional operations, instead of the in-process memory lock.
- With CAS coordination, access times are now stamped inline as a single conditional write whose lost races are no-ops; `access_time_debounce_secs` only applies to lock-coordinated deployments.
- Retention deletions (`angos prune`) now run through the registry's standard delete path: blob bytes are reclaimed immediately once unreferenced, and the deletion replicates to downstreams marked `prune = true` only.
- Graceful shutdown now drains in-flight async webhook deliveries to completion instead of abandoning them after a fixed timeout; each delivery stays bounded by its own request timeout, retry cap, and backoff ceiling.
- Replication and pull-through no longer cap a whole transfer at 5 minutes: the registry client uses a connection timeout plus a per-read stall timeout (new `connect_timeout_secs`/`read_timeout_secs`), so a large blob that keeps progressing is not dead-lettered.
- `required`-policy webhooks now default to `max_retries = 3` (with the existing exponential backoff), so a transient endpoint failure no longer immediately fails the client operation; an explicit `max_retries` still wins.
- Webhook events now fire before the operation is performed instead of after it commits: delivery is at-least-once, so a performed operation can no longer go unnotified, while a rejected or failed operation may leave a false-positive intent event.

### Fixed

- The `webhook_authorization_*` and `event_webhook_*` metrics are now exported on `/metrics`; they were previously registered against a registry the endpoint does not serve.
- The S3 circuit breaker now covers multipart-upload and listing operations, so an unhealthy backend fails fast instead of being hammered by blob-upload part traffic.
- The repository and namespace listings of the web UI now include namespaces whose only content is in-progress uploads, so those uploads can be inspected and cancelled.
- Upload-only namespaces are now discovered on the blob store, where upload sessions live, so the web UI listings and `scrub --orphan-namespaces` see them when the blob and metadata stores are separate backends.

## 1.3.1

### Added

- New `angos replicate` and `angos prune` commands reconcile replication downstreams and enforce retention policies as standalone runs.
- The web UI upload list has per-row checkboxes and a select-all toggle, so many in-progress uploads can be cancelled in one action.
- New `conditional_operations` boolean on `[metadata_store.s3]` declares the provider's conditional-request support as one all-or-nothing set.

### Deprecated

- `scrub --replicate` and `scrub --retention` are deprecated in favor of `angos replicate` and `angos prune`.
- The `[metadata_store.s3.capabilities]` table is deprecated in favor of `conditional_operations`; it is still accepted and enables CAS only when all three flags are true.

### Changed

- Storage coordination now runs entirely on the metadata store: the blob store holds only blob bytes (its backend no longer carries `.tx-log/`/`.tx-bodies/` prefixes) and the in-process job queue persists on the metadata store.
- S3 CAS coordination now requires conditional deletes (`DeleteObject` with `If-Match`) alongside conditional puts, making lock release and lock reclaim race-free; providers lacking the full set fall back to lock-based coordination.

## 1.3.0

### Added

- Bi-directional replication mirrors manifest pushes and deletes to per-repository downstreams over the durable job queue; `scrub --replicate` reconciles on demand.
- A path on a pull-through upstream's or replication downstream's `url` is the namespace prefix the content maps to (`<repo>/x` ↔ `<path>/x`), so a repository can mirror a prefixed remote namespace or fan out into sibling repositories; a bare host maps verbatim.
- New `scrub --replication-orphans` and `scrub --cache-orphans` flags delete pending and dead-lettered replication and cache jobs whose downstream or pull-through repository is no longer configured.
- New `scrub --orphan-namespaces` (`-n`) flag removes revisions, tags, and in-flight uploads for namespaces not owned by any configured repository and reclaims their layer/config blob bytes (combine with `--blobs` to also reclaim manifest blob bytes); it is destructive (dry-run first) and refuses to run when no repositories are configured.
- Cross-repository blob mount (`POST /v2/{namespace}/blobs/uploads/?mount={digest}[&from={repository}]`) grants an already-present blob to the target namespace with no upload.
- Blob and manifest pushes, pulls, and deletes now accept sha512 digests in addition to sha256.
- A by-digest manifest push supports the `?tag=` query parameter to create one or more tags pointing at the pushed manifest, returning the accepted tags in an `OCI-Tag` response header.
- The `_jobs` admin API accepts `?queue=cache|replication` (default `cache`), so failed replication jobs can be listed, retried, and deleted like cache jobs.
- New `angos_replication_*` metrics (`angos_replication_push_total`, `angos_replication_last_success_timestamp_seconds`, `angos_replication_reconcile_total`) expose per-downstream push health and reconcile outcomes, and the existing `angos_job_queue_pending` gauge gains a `queue="replication"` series for the new replication queue backlog.
- New server-published `angos_job_queue_failed{queue}` gauge reports dead-lettered jobs per queue, so replication failures stay observable even when `angos worker` drains the queue.
- New `[global] allow_missing_manifest_references` knob (default `true`) accepts manifest pushes with absent or unowned references, leaving them unreadable; set `false` to reject with `MANIFEST_BLOB_UNKNOWN`.
- New `[global] max_blob_size` knob (default `100GiB`) caps the total size of a single blob upload, rejecting a larger upload with `BLOB_UPLOAD_INVALID`.
- Scrub `--tags` removes tag directories whose names violate the OCI tag grammar.
- New `scrub --reconcile-blob-index` flag rebuilds blob-index grants missing relative to the manifests that reference each blob, repairing an index corrupted out-of-band; it reads every manifest, so it is expensive.

### Changed

- S3 operation retries now wait an exponential, jittered backoff instead of retrying immediately, so a throttled bucket is no longer hammered.
- The server's in-process job drain backs off exponentially after a claim error instead of retrying every 100ms.
- Webhook delivery retry backoff is capped at ten seconds.
- A blob-upload `POST` carrying `?mount=` is authorized as the new `mount-blob` action; container clients send it opportunistically on push, so a default-deny policy must grant `mount-blob` alongside `start-upload` or those pushes fail.
- `angos worker` with no `--queue` now drains both the `cache` and `replication` queues (pass `--queue cache` for the former cache-only behavior) and rejects unknown `--queue` values at startup.
- A `[global.job_queue]` using the in-process `memory` lock strategy is now rejected at startup (breaking): set the metadata store's `lock_strategy` to `s3` or `redis`, or remove `[global.job_queue]` to use the in-process queue.
- A blob-upload `POST` with a malformed `?digest=`, `?mount=`, or `?from=` now returns `400` instead of silently starting an upload session that ignores the value.
- The `_catalog` listing is derived directly from stored content (deterministic and strongly consistent); the maintained namespace-registry index is removed and its now-unused `_registry/` objects are pruned by `scrub`.
- Tags, repository names, upload session IDs, and manifest/descriptor media types are now strictly validated against their OCI grammars, so a request carrying a malformed value is rejected with `400` where an earlier version might have accepted it.
- Repository names exceeding the OCI 255-character limit are now rejected where an earlier version accepted them.

### Fixed

- Blob uploads using chunked transfer-encoding without `Content-Length`, as sent by `docker push`, are now accepted and streamed to EOF.
- Manifests are now stored in the blob store, so a registry with its blob and metadata stores on separate backends no longer returns 404 on manifest read or delete.
- Pulling a pull-through upstream at the repository root now maps the namespace verbatim instead of building a malformed `/v2//` request URL that upstreams reject.

## 1.2.0 - 2026-06-03

### Added

- Stale lock objects under `.tx-locks/` are reclaimed automatically by a periodic janitor running on every server and worker replica; no operator action is required.
- New `scrub --referrers` flag: checks every revision in each namespace and removes any referrer link whose referrer manifest no longer has a current digest revision link, preventing ghost descriptors from appearing in the OCI Referrers API response.
- Durable cache jobs: the optional `[global.job_queue]` section persists pull-through cache-fill jobs in the `[metadata_store]` backend so they survive restarts, drained by the new `angos worker` subcommand.
- Maximum manifest body size enforcement.
- Warning log when a listener flips between insecure and TLS during configuration hot-reload.

### Changed

- Blob upload sessions use a single resumable streaming upload; in-flight sessions do not survive the upgrade, so clients retry and `scrub --uploads` reaps the stale staging artifacts.
- The angos extension API moved from the `/v2/_ext/...` prefix to the top-level `/_ext/...` prefix (breaking): update clients of the v1.1.1 `/v2/_ext/...` endpoints to the new paths.
- The registry subsystems now write atomically through a per-subsystem transactional engine, adding new top-level prefixes (`.tx-log/`, `.tx-bodies/`, `.tx-locks/`, and `_jobs/` when the durable job queue is enabled) that operators should factor into bucket policies.
- Blob deletion follows the OCI distribution lifecycle, with blob ownership tracked independently from manifest references.
- Manifests with missing blob or descriptor references are rejected at push time.
- Stricter OCI semantics for blob range requests and request-header parsing.
- Pull-through cached blobs are indexed, so they participate in reachability checks and garbage collection.
- Upstream blob failures and 404s return `BLOB_UNKNOWN` instead of `MANIFEST_UNKNOWN`.
- OCI digest validation rejects uppercase algorithm and hex characters.
- Server errors return the OCI `INTERNAL_ERROR` code in JSON responses.
- Non-boolean CEL access-policy rule results are fail-closed in both `allow` and `deny` modes.
- Access-policy CEL runtime evaluation errors are now fail-closed: a DENY rule that throws at request time denies the request instead of falling through to default-allow.
- Empty or whitespace-only CEL rules now fail with a clear configuration error at load time instead of panicking the process.
- Configuration is fully validated at load time (URLs, Redis cache URLs, Argon2 hashes, CEL rules, sampling rates, webhook refs, regexes, listener timeouts); invalid values now fail at startup with a clear error instead of later at runtime.
- OIDC providers are tried in deterministic order, and the `mTLS` `auth_method` label is preserved when basic auth also succeeds.
- Auth-webhook transport failures surface as errors instead of silent denials.
- Webhook authorization responses with status 429 or 5xx no longer pin denials in the decision cache; only explicit 2xx and 401/403 outcomes are cached, and unavailable responses re-probe the webhook on the next request.
- OIDC authentication debug logs no longer include the full token claims map; only provider name/type and the `sub`/`iss` claims are logged to avoid leaking user/CI metadata at `debug` level.
- TLS listeners support an explicit `client_auth = "optional" | "required"` setting so operators can enforce mTLS at the handshake.
- Outbound `[registry_client]` blocks with a partial mTLS pair (`client_certificate` set without `client_private_key`, or vice versa) now fail at configuration load instead of silently disabling outbound client authentication.
- Webhook retries are capped at 16 with saturating backoff arithmetic.
- The S3 shard-key hash uses SHA-256, so shard placement is stable across processes and builds.
- Filesystem metadata now uses the same sharded blob-index and namespace-registry layout as S3, with legacy `index.json` and `namespace_registry.json` files still readable until `scrub` migrates them.
- The Redis client reuses a multiplexed connection across operations and backs off on lock contention.
- The S3 backend now uses a custom HTTP client in place of the AWS SDK, dropping the AWS SDK transitive dependencies and shrinking the binary.
- Filesystem cleanup of empty ancestor directories walks up from a deleted leaf, removing empty parents until the first non-empty directory or the store root, and is rooted-subtree guarded; a misshaped path can never walk above the configured root.
- UI, documentation-website and Rust dependencies upgraded.
- Scrub's orphan manifest deletion now also removes tag links pointing at an orphaned digest and tolerates unparseable manifest blobs while still surfacing blob-read failures.
- Overlapping repository prefixes (e.g. `team` and `team/app`) are rejected at startup rather than resolved non-deterministically at runtime.
- `fs::BlobStore::read` on a missing blob now returns `BlobNotFound` (previously `ReferenceNotFound`), aligning the FS backend with S3.
- The six S3 connection fields duplicated across `blob_store`, `metadata_store`, and `job_store` are now defined once in `registry::s3_connection::S3ConnectionConfig`, and `[blob_store.s3]` now requires the `region` key.

#### Performance

- Uniform S3 object writes are streamed end-to-end through S3's multipart API; large-blob copies use S3 multipart copy.
- Blob-index lock contention reduced; ownership checks and GC cleanup no longer read the full index, and redundant writes are skipped.
- Filesystem metadata link locks now include namespace, reducing unrelated repository contention while blob-index locks stay digest-global across metadata backends.
- Existing blob data is reused on upload completion; empty / zero-byte rewrites are skipped on both uniform and nonuniform paths.
- Lower per-frame overhead in upload streaming.

### Deprecated

- The boolean `default_allow` flag is now an alias for the typed `AccessMode` setting and will be removed in a future release.
- The `cache_store` and `storage` configuration keys are legacy aliases.

### Removed

- Deprecated fields removed from `config.example.toml`.

### Fixed

- Transactional-engine recovery is now race-free against the original owner and idempotent on replay, so a crashed write picked up by another replica cannot collide with the original or re-apply mutations that already landed.
- Scrub now flushes the metadata store's access-time buffer at exit so retention timestamps are persisted across runs on the S3 backend.
- Scrub reliably removes orphaned and stale links, tags, media-types, and blob-index entries, cascading deletions and tolerating missing or unreadable manifest blobs without aborting the namespace.
- Scrub orphan manifest deletion no longer removes blobs still referenced by other manifests.
- Scrub orphan-blob deletion acquires the blob-data lock and re-checks ownership before deleting, so a concurrent upload cannot lose its bytes.
- Scrub on S3 converges namespaces whose only artifact is an upload session, so `scrub --uploads` cleans up their stale bytes and aborts the recorded in-flight multipart upload.
- Hardened S3 uploads and blob-index locking against contention and partial-failure scenarios.
- Failed upload cleanups no longer abort the client request; orphaned S3 probe objects are surfaced via warning instead of silently leaking.
- Multipart uploads and parts are aborted on drop or panic, so failed uploads don't leave orphans on S3.
- Repository initialization no longer blocks the async runtime, fixing startup stalls on registries with many repositories.
- Upstream bearer tokens: per-upstream cache scope, serialized refreshes, TTL cache, and URL-encoded query parameters.
- The registry client fails with a clear error on missing upstream host authority instead of falling back to an `"unknown"` cache key.
- `rustls` is initialized before custom CA bundles so configured roots are honored, and the `TlsAcceptor` is cloned out of its `ArcSwap` guard before the handshake, fixing a race during certificate hot-reload.
- Shutdown logs `SIGTERM` registration failures (falling back to ctrl-c) and shuts the tracer provider down gracefully.
- Registry-initialization errors are preserved and surfaced to the operator.
- Error responses no longer panic the handler; a 500 is always produced.
- A poisoned capability-cache mutex is recovered from instead of crashing.
- Circuit-breaker race fixed: the breaker no longer occasionally stays open after recovery.
- Authentication: invalid basic credentials rejected, OIDC algorithm allowlist enforced, missing OIDC claims return `Unauthorized`, OIDC fetch failures return 503, JWKs refresh on unknown `kid`, and webhook auth configs validated at construction.
- Webhook async deliveries abort cleanly on shutdown timeout.
- Valkey `contrib/kubernetes` manifest: corrected an inverted `securityContext`.
- Documentation: fixed read-only example snippets.

### Security

- Webhook, S3 and basic-auth secrets wrapped in a `Secret` type to prevent leaks via debug logging.
- OIDC claims redacted from authorization-denial logs; webhook cache keys hashed.
- Argon2id parameters pinned explicitly to OWASP-recommended values.
- Several dependency vulnerabilities addressed.

## [1.1.1] - 2026-04-09

See the corresponding GitHub release notes.

[Unreleased]: https://github.com/project-angos/angos/compare/v1.1.1...HEAD
[1.1.1]: https://github.com/project-angos/angos/releases/tag/v1.1.1
