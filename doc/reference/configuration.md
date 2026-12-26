---
displayed_sidebar: reference
sidebar_position: 1
title: "Configuration"
---

# Configuration Reference

Angos reads its TOML configuration from files or from Kubernetes ConfigMaps and
Secrets (default: `config.toml`). A running server or worker reloads it when a
source changes, and on `SIGHUP`.

## Configuration Sources

`-c` is repeatable. Angos merges sources in the order given, and a later one
wins:

| Source                        | Reads                                                   |
|-------------------------------|---------------------------------------------------------|
| `PATH`                        | A file                                                  |
| `configmap:NAME/KEY`          | One key of a ConfigMap                                  |
| `secret:NAME/KEY`             | One key of a Secret                                     |
| `configmap-selector:SELECTOR` | Every key of every ConfigMap the label selector matches |
| `secret-selector:SELECTOR`    | Every key of every Secret the label selector matches    |

```bash
angos -c /etc/angos/config.toml -c /etc/angos/overrides.toml server
angos -c configmap:angos-config/config.toml -c 'configmap-selector:angos.dev/config=main' server
```

Write a path that starts with one of these prefixes as `./configmap:...`.

Merge rules:

| Value  | Behaviour                                                                              |
|--------|----------------------------------------------------------------------------------------|
| Table  | Merged recursively, so a later source can add keys to a table an earlier source opened |
| Scalar | Replaced by the last source that sets it                                               |
| Array  | Replaced as a whole, never appended to                                                 |

Because arrays are replaced, an array of tables such as
`[[repository."hub".upstream]]` must sit entirely in one source. A
[value reference](#value-references) keeps one of its values, such as a
password, elsewhere.

Only the merged result has to be a valid configuration, so an overriding source
holds just the keys it changes.

A syntax error names the source it came from. An error found after merging
names the offending key path and the sources Angos merged, because a merged
document has no single source line to quote.

Angos refuses a key it does not know at the top level, among the keys of
`[global]` and `[repository.<name>]`, in `[auth.*]`, `[event_webhook.<name>]`
and `[global.scan]`, and in every `access_policy`, `scan` and `index` table.
There a misspelled key fails the load and `angos validate` with an error naming
it, since ignoring it could drop a control: a misspelled `rules` under an
`access_policy` whose `default` is `"allow"` would admit every request. Other
sections ignore unknown keys, so `[metadata_store]` keeps accepting the
[retired keys](#unknown-keys). The registry skips `[scanner]`, which
`angos scanner` reads, so both can share one file.

### Kubernetes Sources

Angos reads ConfigMaps and Secrets through the Kubernetes API, from one
namespace. In a pod, it uses its service account: the token and CA bundle under
`/var/run/secrets/kubernetes.io/serviceaccount`, and the pod's own namespace.
From outside a cluster, global flags name the API server:

| Flag                                     | Description                                                                   |
|------------------------------------------|-------------------------------------------------------------------------------|
| `--kubernetes-api-server <url>`          | The API server, `https://` or `http://`                                       |
| `--kubernetes-namespace <name>`          | The namespace to read from; required with `--kubernetes-api-server`           |
| `--kubernetes-ca <path>`                 | A CA bundle to trust for the API server, beside the system CAs                |
| `--kubernetes-client-certificate <path>` | A client certificate to authenticate with; requires `--kubernetes-client-key` |
| `--kubernetes-client-key <path>`         | Its private key                                                               |

`kubectl proxy` serves the API locally with the credentials of your kubeconfig:

```bash
kubectl proxy --port 8001 &
angos --kubernetes-api-server http://127.0.0.1:8001 --kubernetes-namespace angos \
  -c configmap:angos-config/config.toml server
```

A selector merges the objects it matches in name order, then each object's keys
in key order, so names such as `10-base` and `20-team-a` set the order. Every
key must hold TOML. A selector matching nothing adds nothing. Anyone who can
create a matching object in the namespace can reconfigure the registry, its
access policies and identities included, so restrict who may write ConfigMaps
or Secrets there.

The service account needs `get`, `list` and `watch` on every object Angos
reads. Grant a named source or reference by name:

```yaml
rules:
  - apiGroups: [""]
    resources: [configmaps]
    resourceNames: [angos-config]
    verbs: [get, list, watch]
  - apiGroups: [""]
    resources: [secrets]
    resourceNames: [angos-credentials]
    verbs: [get, list, watch]
```

A selector needs `list` and `watch` on every object of its kind in the
namespace, without `resourceNames`: RBAC cannot narrow a list by label.

## Value References

Any string value can come from a key of a Secret or a ConfigMap instead of the
configuration itself:

```toml
[blob_store.s3]
access_key_id = { from_secret = "angos-s3", key = "access-key-id" }
secret_key = { from_secret = "angos-s3", key = "secret-key" }

[[repository."hub".upstream]]
url = "https://registry-1.docker.io"
username = "ci"
password = { from_secret = "docker-hub", key = "token" }
```

`from_configmap` reads a ConfigMap the same way. Angos uses the value verbatim,
a trailing newline included. A reference works in any source, files included; a
missing object or key fails the load and names the key path.

Certificate and key settings (`server_certificate_bundle`,
`server_private_key`, `client_ca_bundle`, `server_ca_bundle`,
`client_certificate_bundle`, `client_private_key`) take PEM text as well as a
path: a value starting with `-----BEGIN ` is the PEM itself. Reference
a `kubernetes.io/tls` Secret, such as one cert-manager issues, directly:

```toml
[server.tls]
server_certificate_bundle = { from_secret = "registry-tls", key = "tls.crt" }
server_private_key = { from_secret = "registry-tls", key = "tls.key" }
```

## Reloading

A server or worker reloads its whole configuration:

- within about a second of a change to a file it reads, the certificate and
  key files of its TLS listener included;
- within about a second of a change to a ConfigMap or Secret it reads, which it
  watches through the API;
- on `SIGHUP`, re-reading every source.

Angos watches the directory of each file, so an editor's atomic save and an
update to a mounted ConfigMap or Secret both count as a change. A reload that
fails, on an invalid configuration or an unreachable API server, keeps the
previous configuration in effect, and Angos retries, backing off up to a minute,
until a reload succeeds.

Most configuration changes take effect at the reload. The following options require a restart:

- `server.bind_address`
- `server.port`
- `observability.tracing.sampling_rate`
- Enabling or disabling TLS
- Changing storage backend type (filesystem ↔ S3)
- Adding or removing `[global.job_queue]`
- `max_concurrent_cache_jobs` / `max_concurrent_replication_jobs` on a standalone `angos worker`: the worker's pool size is fixed at startup, so a running worker must be restarted to change it (the server's in-process drain applies the change on reload).

---

## Outbound TLS Trust

Every outbound HTTPS connection (registries, S3, OIDC, webhooks, scanner) trusts the system CA
bundle: `SSL_CERT_FILE` or `SSL_CERT_DIR` when set, otherwise `/etc/ssl/certs/ca-certificates.crt`
in the image, the same file a mounted scanner uses. Replace that file or set `SSL_CERT_FILE` to
change what is trusted; a section's `server_ca_bundle` adds CAs for that client alone.

---

## Server (`server`)

| Option                            | Type         | Default  | Description                                        |
|-----------------------------------|--------------|----------|----------------------------------------------------|
| `bind_address`                    | string       | required | Address to bind (e.g., `"0.0.0.0"`, `"127.0.0.1"`) |
| `port`                            | u16          | `8000`   | Port number                                        |
| `query_timeout`                   | non-zero u64 | `3600`   | Seconds a request may run before the grace period  |
| `query_timeout_grace_period`      | non-zero u64 | `60`     | Grace period for queries in seconds                |
| `handshake_timeout`               | non-zero u64 | `10`     | Seconds a client may take to finish its handshake  |

Timeout values must be greater than zero.

### TLS (`server.tls`)

When omitted, the server runs without TLS (insecure). A section that is present
but incomplete or invalid fails startup rather than falling back to a plaintext
listener.

| Option                      | Type   | Default      | Description                                                                                                                                                                                                                                                          |
|-----------------------------|--------|--------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `server_certificate_bundle` | string | required     | Server certificate chain: PEM, or a path to it                                                                                                                                                                                                                       |
| `server_private_key`        | string | required     | Server private key: PEM, or a path to it                                                                                                                                                                                                                             |
| `client_ca_bundle`          | string | -            | Client CA bundle for mTLS: PEM, or a path to it                                                                                                                                                                                                                      |
| `client_auth`               | string | `"optional"` | `"optional"` accepts both anonymous clients and clients whose certificate validates against `client_ca_bundle`; `"required"` rejects the TLS handshake without a valid client certificate and needs `client_ca_bundle` set. Ignored when `client_ca_bundle` is unset |

---

## Global Options (`global`)

| Option                      | Type     | Default  | Description                                 |
|-----------------------------|----------|----------|---------------------------------------------|
| `max_concurrent_requests`   | non-zero usize | `64` | Tokio worker threads (minimum `1`, see Performance Tuning) |
| `max_concurrent_cache_jobs` | usize    | `4`      | Maximum concurrent cache jobs (minimum `1`). With `[global.job_queue]` enabled, also bounds the number of jobs each `angos worker` processes in parallel. |
| `max_concurrent_replication_jobs` | non-zero usize | `4` | Concurrency for replication jobs (minimum `1`). Bounds how many replication pushes are handled in parallel by each `angos worker`, the server's in-process drain, and the `angos reconcile replication` end-of-run drain. A worker or the server runs at most half of them, rounded up, against one downstream, so a hung downstream leaves the rest to the others. |
| `max_concurrent_scan_jobs` | usize | `2` | Worker concurrency for the scan queue |
| `max_concurrent_index_jobs` | usize | `4` | Worker concurrency for the layer index queue; a job inflates one layer on one core |
| `max_index_size`            | string   | `"50GiB"` | Uncompressed bytes an index job reads of one layer, which bounds how long it runs; a larger layer is not indexed |
| `max_index_entries`         | usize    | `500000` | Entries one layer listing may hold, about 1 KiB of memory each while indexing; a layer with more is not indexed |
| `max_manifest_size`         | string   | `"5MiB"` | Maximum manifest body size accepted from clients or upstream registries, and read back from storage; it also caps the total size of a tag or referrers listing read from an upstream or downstream registry, and the annotations one referrers page carries. Lowering it makes larger manifests that a version before 1.15 stored unreadable |
| `max_blob_size`             | string   | `"100GiB"` | Maximum total size of a single blob upload; a larger upload is rejected with `BLOB_UPLOAD_INVALID` (HTTP 413), and a pull-through cache fill refuses a larger blob |
| `blob_stream_frame_size`    | string   | `"128KiB"` | Read buffer each frame of a streamed blob response is filled from; larger frames cost fewer allocations and body writes per blob served, at one buffer per in-flight response |
| `update_pull_time`          | bool     | `false`  | Track pull times for retention policies     |
| `enable_blob_redirect`      | bool     | `true`   | Allow HTTP 307 redirects for blob downloads. |
| `enable_manifest_redirect`  | bool     | `true`   | Allow HTTP 307 redirects for downloads by digest of manifests that a version before 1.15 stored. Whatever this option says, Angos answers a download by tag, and any download of a manifest that 1.15 stored, directly from its metadata store. The redirect sets `response-content-type` to preserve the media type. |
| `immutable_tags`            | bool     | `false`  | Global immutable tags default               |
| `immutable_tags_exclusions` | [string] | `[]`     | Regex patterns for mutable tags             |
| `allow_missing_manifest_references` | bool | `true` | When `true` (default), accept a manifest push whose referenced blobs or child manifests are not yet present/owned in the namespace; the missing references stay unreadable until their content is pushed. Set to `false` to reject such pushes with `MANIFEST_BLOB_UNKNOWN`. See note below. |
| `authorization_webhook`     | string   | -        | Name of webhook for authorization           |
| `event_webhooks`            | [string] | `[]`     | Event webhook names for all repositories    |
| `shutdown_drain_secs`       | u64      | `30`     | Seconds to keep draining in-flight work on shutdown before forcing exit: the server stops accepting, lets the requests in flight finish, then drains the queued webhook deliveries. |
| `namespace_walk_concurrency`| usize > 0| `128`    | Concurrent directory scans a catalog / upload-namespace walk keeps in flight, hiding per-request backend latency on S3. Zero is refused. |
| `listing_read_concurrency`  | usize > 0| `16`     | Concurrent reads an admin listing behind the web UI keeps in flight per request: revision records, referrer descriptors, job records. It also bounds the referrer descriptors a scan job, `angos reconcile scan` and `angos prune` read at once to find an image's scan reports. Raise it on a high-latency store to shorten the manifest view's load; zero is refused. |
| `reference_write_concurrency` | usize > 0 | `64` | Reference keys a manifest push or pull-through fill writes at once, one per digest the manifest names. A manifest naming more takes one more round trip per batch; zero is refused. |
| `revision_cache_entries`    | usize > 0| `100000` | Manifests whose index children each replica keeps in memory, about 200 bytes each and more for an index, so paging the revision listing reads each manifest body once. Each replica also empties its cache whole once the manifest bodies its analyses came from pass 256 MiB. A namespace past either bound reads every body on every page; zero is refused. |
| `namespace_counts`          | bool     | `true`   | Count each listed namespace's tags, manifests and uploads, three full enumerations per namespace the namespace listing returns. Set to `false` on a large store to make that listing, and the web UI's namespace pages, fast; the counts are then left out of the response and the UI hides those columns. |
| `prune_orphan_namespaces`   | bool     | `true`   | Let `angos prune` clear the namespaces no configured repository owns. Set to `false` to keep them; their content then falls to the global retention policy. See [Clearing Orphan Namespaces](../how-to/run-storage-maintenance.md#clearing-orphan-namespaces). |
| `gc_grace_secs`             | u64      | `300`    | Reclamation grace period, used by the serving process and scrub alike: young keys read as live, the push path re-checks the collector after this long, and gc run markers derive their TTL from it. Lower it only in a maintenance config for offline runs against a store with no live traffic; the serving processes must keep a value that exceeds clock skew plus the longest write stall. |
| `gc_window_secs`            | u64 > 0  | `86400`  | How long the online collector keeps a layer no manifest uses, counted from the last time Angos told a client the layer is there. Keep it above the longest time a push takes from its first layer to its manifest. Angos raises it to the longest request it allows, which is the longest of `query_timeout` plus `query_timeout_grace_period`, the lifetime of a presigned URL, and the `operation_timeout_secs` of an S3 blob or metadata store. Only a store that keeps [blobs in place](#in_place_blobs) uses it. Set the same value, and the same timeouts, in every process that shares the store; zero is refused. |
| `in_place_blobs`            | bool     | `false`  | Switch the store to the layout that writes a layer once, in place, and reclaims it online. **The switch is permanent for the store and rules out 1.14 on it**: see the note below. |
| `trusted_proxies`           | [string] | `[]`     | Proxy IPs or CIDR networks (e.g. `"10.0.0.1"`, `"10.0.0.0/8"`) whose `X-Forwarded-For`/`X-Real-IP` headers are honored as the client IP. From any other peer those headers are ignored and the socket address is used. The set must name proxies only: a range that also covers clients lets them spoof the forwarded header. |

`max_manifest_size`, `max_blob_size`, `max_index_size` and `blob_stream_frame_size` must be greater than zero.

#### `in_place_blobs`

With `true`, the first process that starts, or reloads its configuration, switches the store: Angos then writes a layer once, at its final place, instead of copying it when the upload ends, and the servers reclaim unused layers while they serve. Everything the store already holds stays where it is and stays valid. Follow the steps in [Switching to Blobs in Place](../how-to/upgrade.md#switching-to-blobs-in-place).

- **The store decides, not the setting.** Every process of version 1.15 or later that shares the store follows it within a minute, whatever its own configuration says. Setting `in_place_blobs` back to `false` does not undo the switch; Angos logs that the setting has no effect.
- **Do not run 1.14 on a switched store.** A 1.14 server does not find the layers pushed since the switch, and a 1.14 `angos scrub` moves the new keys to `_lost_and_found/` and can delete layers. Upgrade every process, scheduled `scrub` and `prune` runs included, before you turn the setting on.
- **Until then you can go back.** With the default `false`, Angos 1.15 writes the layout of 1.14, so you can return to 1.14 at any moment. See [Going Back to 1.14](../how-to/upgrade.md#going-back-to-114).
- **A process has to hear which layout the store uses.** One that has not switched and cannot read the key `v2/layout` of the metadata store for five minutes answers uploads, pushes, mounts, deletes and blob `HEAD` requests with an error until it can. It goes on serving pulls.
- **An upload does not stay open for ever.** On a switched store, Angos answers `BLOB_UPLOAD_UNKNOWN` to a client that returns to an upload it left idle for longer than the longest request, which [`gc_window_secs`](#global-options-global) defines, and the client uploads the layer again.
- **Afterwards only a backup takes you back.** Stop every Angos process that uses the store, scheduled `scrub` and `prune` runs included, restore the blob store and the metadata store from one backup taken before the switch, set `in_place_blobs` to `false`, and start again. A process left running switches the restored store again. Whatever the backup, both stores must come from the same moment; [run scrub](../how-to/run-storage-maintenance.md#after-restoring-a-backup) once they are back.

#### `allow_missing_manifest_references`

This controls whether the live manifest-push path enforces the OCI distribution-spec *option* of rejecting a manifest whose descriptors reference content the registry does not have.

- **`true` (default).** A push is accepted even if a referenced config, layer, or child manifest is absent from or not owned by the target namespace. The unowned references are not granted to the namespace: they resolve as unknown on a later pull (`BLOB_UNKNOWN` for a blob, `MANIFEST_UNKNOWN` for a child manifest) until their content is pushed. An owned reference must still have its bytes, or the push is rejected with `MANIFEST_BLOB_UNKNOWN`. This maximizes compatibility with clients such as `docker buildx`/`bake`, which push multi-manifest image indexes and provenance/SBOM attestations whose children are not always namespace-local at validation time.
- **`false`.** A push whose references are missing is rejected outright with `MANIFEST_BLOB_UNKNOWN` (HTTP 404). This is stricter and conformance-oriented.

Either setting preserves namespace isolation: a caller never gains read access to a blob digest it never uploaded. Inbound replicated manifest pushes follow the same rule; angos-to-angos replication pushes a manifest's children and blobs before the manifest itself, so its references are always owned. `subject` references (referrers) are always accepted regardless of this setting, per the spec. Pull-through cache fills ignore this flag but keep the same isolation: the cache namespace reads a blob another namespace stored only once it has fetched it from its upstream.

### Durable Job Queue (`global.job_queue`)

Optional. Controls where the job queue is drained. When absent (default),
`angos server` drains the queue itself in-process. When present, `angos server`
enqueues jobs and publishes the queue-depth gauge on `/metrics`, and one or
more `angos worker` processes drain it. Either way, jobs persist under the
`[metadata_store]` backend's `_jobs/` prefix and survive restarts.

An idle in-process drain polls its queue at a wait that grows from 1 to 15
seconds, plus jitter. A job the server enqueues itself starts at once; one
enqueued by another replica, or left by a crashed one, waits for the next poll.

The queue does not have its own storage backend. Durable jobs are written to
the **same backend configured for `[metadata_store]`** (filesystem or S3,
whichever metadata uses), under a hardcoded top-level `_jobs/` prefix. There is
no job-queue-level backend, credential, or prefix setting: the section accepts
only the tunables below.

> **An honest atomic create is preferred and probed at startup.** The durable
> queue is drained by separate processes that serialise on leased claim keys
> created atomically (`link(2)` on FS, `If-None-Match: *` on S3). A startup
> probe creates a scratch claim key twice; a backend where the second create
> succeeds cannot enforce the atomic create and degrades to advisory claims
> with a logged warning, where a claim race may run an idempotent job more
> than once. Correctness is unaffected either way.

| Option | Type | Default | Description |
|---|---|---|---|
| `pending_refresh_interval_secs` | u64 | `15` | How often the server refreshes the `angos_job_queue_pending` gauge. Must be at least `5` (sub-5s ticks induce LIST storms on S3). |
| `pending_ready_horizon_secs` | u64 | `600` | Readiness horizon for the `angos_job_queue_pending` gauge. Only envelopes whose `not_before` falls within `[..., now + horizon]` are counted. Set comfortably larger than your worker pod startup time so KEDA has lead time to scale up before the work becomes claimable. |
| `max_attempts` | u32 | `5` | Runs a job gets before the queue dead-letters it: each failure counts, and so does a run whose worker stopped before it finished. Replication jobs ignore it and get 24 runs, which with the default backoff span a downstream outage of about an hour. |
| `retry_backoff_min_ms` | u64 | `100` | First retry backoff delay; the exponential schedule grows from here. |
| `retry_backoff_max_ms` | u64 | `300000` | Ceiling on the exponential retry backoff. |
| `claim_ttl_secs` | u64 | `60` | Lease on a job claim, in seconds. A crashed worker's jobs are taken over after this long; the holder refreshes the lease at a third of it. Minimum `3`. |

> **Crash takeover is bounded by `claim_ttl_secs`.** A worker that claims a job leases the job's claim key for `claim_ttl_secs` and refreshes the lease at a third of it. If the holder dies mid-job, another worker takes the claim over once the lease lapses and re-runs the job after a retry backoff; handlers are idempotent, so the re-run duplicates work at worst. The run that died counts against `max_attempts`, so the queue dead-letters a job that keeps crashing its worker instead of running it forever. A shutdown that outlasts its grace period likewise costs each job it cuts short one attempt. Transient refresh errors are tolerated while the last verified lease still covers the holder.

See [Enable Durable Cache Jobs](../how-to/durable-cache-jobs.md) for a full
setup guide including `angos worker` invocation and KEDA autoscaling.

### Global Access Policy (`global.access_policy`)

| Option          | Type     | Default | Description                        |
|-----------------|----------|---------|------------------------------------|
| `default`       | string   | `"deny"` | Default action when no rules match (`"allow"` or `"deny"`). |
| `rules`         | [string] | `[]`    | CEL expressions for access control |

Every policy table has this shape: `access_policy`, [`scan`](#scanning-globalscan) and [`index`](#index-globalindex) each take a `default` for what no rule matches and `rules` that decide the opposite.

### Global Retention Policy (`global.retention_policy`)

| Option  | Type     | Default | Description                   |
|---------|----------|---------|-------------------------------|
| `rules` | [string] | `[]`    | CEL expressions for retention |

### Pull History (`global.pull_history`)

How each tag's and revision's pull history is kept once [`update_pull_time`](#global-options-global) records it. Scrub compacts older pulls into chunks of up to 1000 and trims the history to its bounds; the newest pull is always kept, since retention reads it.

| Option                | Type    | Default | Description |
|-----------------------|---------|---------|-------------|
| `max_pulls`           | u32 > 0 | `1000`  | Pulls kept per target, which the pulls endpoint pages through. |
| `max_age_secs`        | u64     | unset   | Age past which a pull leaves the history (e.g. `31536000` keeps a year). |
| `compact_after_secs`  | u64     | `3600`  | Age past which a pull is compacted. The default applies only when `compact_after_pulls` is unset too. |
| `compact_after_pulls` | u32 > 0 | unset   | Newest pulls kept uncompacted per target. Set with `compact_after_secs`, a pull past either is compacted. |

Compaction changes only how pulls are stored: each uncompacted pull is one key under `!atime/`, so the `compact_after_*` gates bound that key count, while `max_pulls` and `max_age_secs` bound what the history holds.

### Index (`global.index`)

The index policy of every repository without an [`index`](#index-repositorynamespaceindex) table of its own: which images have their filesystem indexed as they land, and whose listings `angos reconcile index` keeps. An image outside the policy is indexed the first time someone opens its filesystem; in a pull-through repository, only when the repository has an index policy, this one or its own.

| Option    | Type     | Default | Description                                                  |
|-----------|----------|---------|--------------------------------------------------------------|
| `default` | string   | `skip`  | `index` or `skip`: what an image no rule matches gets        |
| `rules`   | [string] | `[]`    | CEL rules over the [retention variables](cel-expressions.md#retention-policy-variables); an image a rule matches gets the opposite of `default`. `last_pulled_at` and `top_pulled` require `update_pull_time = true` |

The table sets at least one of the two keys.

---

## Cache (`cache`)

What the registry caches: the bearer tokens it holds against pull-through
upstreams. Each expires after a TTL and Angos can fetch it again, so the default
in-memory cache is safe across any number of replicas: nothing in it decides
what a replica serves. Redis is optional, and shares those tokens so a new replica starts warm.
Each process keeps the JWKS and discovery documents of its OIDC providers in its
own memory whatever this setting, so a write to Redis cannot plant a signing key.

### Redis Cache (`cache.redis`)

| Option       | Type   | Default  | Description                                  |
|--------------|--------|----------|----------------------------------------------|
| `url`        | string | required | Redis URL (e.g., `"redis://localhost:6379"`) |
| `key_prefix` | string | required | Prefix for cache keys                        |

While Redis is unreachable, a cache call gives up after two connection attempts
of at most 500 ms each, and Angos requests the upstream token as on a miss.

---

## Blob Storage (`blob_store`)

Required. Choose one: `blob_store.fs` or `blob_store.s3`. A configuration
naming neither fails to load, and so does an `fs` backend whose `root_dir` is
empty, which would otherwise resolve every object against the process working
directory.

### Filesystem (`blob_store.fs`)

| Option         | Type   | Default  | Description                |
|----------------|--------|----------|----------------------------|
| `root_dir`     | string | required | Directory for blob storage |
| `sync_to_disk` | bool   | `false`  | Force fsync after writes   |

### S3 (`blob_store.s3`)

| Option                           | Type   | Default   | Description                        |
|----------------------------------|--------|-----------|------------------------------------|
| `access_key_id`                  | string | required  | AWS access key ID                  |
| `secret_key`                     | string | required  | AWS secret key                     |
| `endpoint`                       | string | required  | S3 endpoint URL                    |
| `bucket`                         | string | required  | S3 bucket name                     |
| `region`                         | string | required  | AWS region                         |
| `key_prefix`                     | string | -         | Prefix for S3 keys                 |
| `multipart_part_size`            | string | `"50MiB"` | Minimum multipart part size (5 MiB to 5 GiB), and the `OCI-Chunk-Min-Length` announced to clients |
| `multipart_copy_threshold`       | string | `"5GB"`   | Blob size above which S3 upload completion uses multipart copy |
| `multipart_copy_chunk_size`      | string | `"100MB"` | Server-side part size for multipart copy |
| `multipart_copy_jobs`            | usize  | `4`       | Max concurrent multipart copy jobs |
| `multipart_uniform_parts`        | bool   | `false`   | Use uniform multipart upload mode  |
| `max_attempts`                   | u32    | `3`       | Retry attempts for S3 operations   |
| `operation_timeout_secs`         | u64    | `900`     | Total operation timeout; a streamed upload body is exempt, since the pushing client paces it |
| `operation_attempt_timeout_secs` | u64    | `300`     | Per-attempt timeout, and the read timeout that cuts a stalled transfer short; a streamed upload body is exempt |
| `circuit_breaker_threshold`      | u32    | `5`       | Consecutive failures that trip the circuit breaker open |
| `circuit_breaker_cooldown_secs`  | u64    | `10`      | Seconds the tripped breaker stays open before a half-open probe |
| `children_scan_concurrency`      | usize  | `16`      | Concurrent range chains a truncated children/flat scan fans out to |
| `presign_ttl_secs`               | u64    | `1800`    | Lifetime of a generated presigned download URL |

#### S3 Blob Upload Modes

The registry supports two modes for uploading blobs to S3, controlled by `multipart_uniform_parts`:

**Non-uniform mode (default, `multipart_uniform_parts = false`)**

Each OCI `PATCH` request streams into a long-lived S3 multipart upload, with no intermediate objects or assembly phase. When the client completes the upload with a `PUT` request, the multipart upload is finalized and the blob is copied to its content-addressed path. This mode works with most S3-compatible providers.

A `PATCH` that carries a `Content-Length` is uploaded directly as an `UploadPart` with that known length, split into equal parts only where it would breach S3's 5 GiB per-part ceiling. A chunked `PATCH` (no `Content-Length`, as `docker push` sends) is drained to EOF, flushing an `UploadPart` each time `multipart_part_size` bytes accumulate and restaging the trailing remainder.

Memory usage per upload: for a known-length `PATCH`, up to one ~1 MiB streaming read frame for full parts, plus the sub-part remainder until Angos stages it. For a chunked `PATCH`, one `multipart_part_size` part while it fills; the remainder the previous `PATCH` staged streams back into it, so the bound stays one part size per in-flight request. Across all uploads a replica holds at most 8 part buffers, so upload memory stays under 8 × `multipart_part_size`, and a request waits while all 8 are in use.

**Uniform mode (`multipart_uniform_parts = true`)**

A long-lived S3 multipart upload is maintained across all `PATCH` requests. Both a known-length `PATCH` and a chunked `PATCH` (no `Content-Length`, as `docker push` sends) commit non-final parts of exactly `multipart_part_size` bytes; the final part may be smaller. The S3 protocol only requires non-final parts to be ≥ 5 MiB; uniform sizing is an additional constraint imposed by some S3 storage providers. Use this mode only if your provider rejects uploads with variable part sizes.

Memory usage per upload: streaming read frames for full parts, plus at most one trailing staged chunk smaller than `multipart_part_size`. A chunked `PATCH` buffers up to one `multipart_part_size` part, the same as the known-length remainder. Both draw on the same 8 part buffers per replica.

```toml
# Most S3 providers (AWS S3, Exoscale, etc.)
[blob_store.s3]
multipart_uniform_parts = false  # Default

# Strict S3 providers (if non-uniform mode fails)
[blob_store.s3]
multipart_uniform_parts = true
```

---

## Metadata Storage (`metadata_store`)

Optional. Defaults to the blob store's backend and settings.

### Unknown Keys

`[metadata_store]` ignores unknown keys, so configs carrying knobs of removed
subsystems (`lock_strategy`, `conditional_operations`,
`access_time_debounce_secs`, `link_cache_ttl`) keep loading. Remove them at
your convenience.

### Filesystem (`metadata_store.fs`)

| Option         | Type         | Default    | Description                                     |
|----------------|--------------|------------|-----------------------------------------------|
| `root_dir`     | string       | -          | Directory for metadata (defaults to blob store) |
| `sync_to_disk` | bool         | `false`    | Force fsync after writes                        |

### S3 (`metadata_store.s3`)

The same options as `blob_store.s3`. The timeouts, retries, circuit breaker and
`children_scan_concurrency` apply to the metadata and job stores; the multipart
and presign options have no effect there.

> **Warning:** With `update_pull_time` enabled, every stamped manifest pull adds one storage write (the append-only access entry). At scale with many concurrent pulls this adds latency and API costs; disable access time tracking if it is not needed for retention policies.

### Distributed Locking

There is no lock backend: reads and writes are lock-free, blob reclamation is
fenced by the `v2/gc/` marker protocol, and the durable job queue serialises
workers with atomically created claim keys. `[metadata_store]` ignores
its retired `lock_strategy` tables (see [Unknown Keys](#unknown-keys)).

---

## Authentication (`auth`)

### Basic Auth (`auth.identity.<name>`)

| Option     | Type   | Default  | Description          |
|------------|--------|----------|----------------------|
| `username` | string | required | Username             |
| `password` | string | required | Argon2 password hash |

Password hashes are validated when the configuration is parsed. An invalid Argon2 hash causes the server to fail to start with a clear error. Use `angos argon` to generate a valid hash.

Usernames must be unique across all `auth.identity` entries, and none may match
an `auth.oidc` provider name: a Basic credential naming a provider is read as
that provider's token. Either collision causes the server to fail to start.

### OIDC (`auth.oidc.<name>`)

Every provider takes the same options: a provider is an issuer plus how its
tokens are validated, so there is no provider type to select.

| Option                  | Type   | Default    | Description                                  |
|-------------------------|--------|------------|----------------------------------------------|
| `issuer`                | string | required   | OIDC issuer URL                              |
| `jwks_uri`              | string | -          | Custom JWKS URI (auto-discovered if not set) |
| `server_ca_bundle`      | string | -          | PEM CA bundle trusted for this provider's HTTPS fetches |
| `client_certificate_bundle` | string | -      | PEM client certificate presented on those fetches, requires `client_private_key` |
| `client_private_key`    | string | -          | PEM key for `client_certificate_bundle`      |
| `bearer_token_file`     | string | -          | File holding a bearer token sent on those fetches, read per fetch |
| `required_claims`       | array  | `[]`       | Claims a token must carry; a missing or null one is rejected |
| `jwks_refresh_interval` | u64    | `3600`     | JWKS refresh interval (seconds)              |
| `required_audience`     | string | -          | Audience the token must carry and match; unset accepts any `aud`, including none |
| `clock_skew_tolerance`  | u64    | `60`       | Clock skew tolerance (seconds)               |
| `allowed_algorithms`    | array  | `["RS256"]` | Allowed JWT signing algorithms              |
| `http_request_timeout_secs` | u64 | `30`     | Timeout for a JWKS or discovery HTTP fetch (seconds) |
| `jwks_refresh_timeout_secs` | u64 | `5`      | Timeout for the forced JWKS refetch on key rotation (seconds) |

GitHub Actions, for example, is one such entry:

```toml
[auth.oidc.github-actions]
issuer = "https://token.actions.githubusercontent.com"
jwks_uri = "https://token.actions.githubusercontent.com/.well-known/jwks"
required_claims = ["repository", "actor"]
```

Set `server_ca_bundle` for an issuer whose certificate the system roots do not
cover, such as a kube-apiserver signed by the cluster CA. It applies to the
discovery and JWKS fetches for that provider alone; other providers keep the
system roots.

Set `client_certificate_bundle` and `client_private_key` for an issuer that
refuses an anonymous caller on those endpoints, a kube-apiserver serving
discovery to authenticated users only being the usual case. Configuring one
without the other fails startup rather than fetching anonymously.

Set `bearer_token_file` instead for an issuer that authenticates callers with a
token, such as the same kube-apiserver reached with angos's own projected
service-account token. The file is read on every fetch, so a token the kubelet
rotates in place stays current, and an unreadable path fails startup. The token
is sent only to URLs on the issuer's own origin: `jwks_uri` comes out of the
discovery document, and an issuer naming another host is not handed it.

`required_claims` checks presence only. Predicates over claim *values* belong in
the access policy, which sees the whole claim map.

`allowed_algorithms` accepts JWT algorithm names such as `"RS256"`, `"RS384"`, `"RS512"`, `"ES256"`, and `"ES384"`. Angos rejects tokens whose header claims an algorithm outside the provider allowlist before signature verification to prevent algorithm-confusion attacks.

### Token Service (`auth.token_service`)

Issues registry-signed bearer tokens at `GET /token`, so a client holding a
short-lived credential can exchange it once and keep pushing after that
credential expires. Present the section to enable it.

| Option       | Type   | Default  | Description                                                     |
|--------------|--------|----------|-----------------------------------------------------------------|
| `secret_key` | string | required | Base64 HMAC signing key, at least 32 bytes decoded               |
| `realm`      | string | -        | Absolute token URL advertised to clients, path must end with `/token` |
| `ttl_secs`   | u64    | `3600`   | Token lifetime in seconds, at most `86400`                      |

With the section present, a `401` carries `WWW-Authenticate: Bearer` instead of
`Basic`, for every client rather than only OIDC ones. Left unset, the challenge
is built from each request's own `Host`, which is what a registry serving
several hostnames wants; behind a TLS-terminating proxy, list the proxy in
`global.trusted_proxies` so its `X-Forwarded-Proto` decides the scheme. Set
`realm` when anything in front of the registry caches responses, so the
challenge cannot follow a `Host` a client chose, and when a proxy strips a path
prefix, so the advertised URL is the prefixed one clients must call.

Generate `secret_key` with `openssl rand -base64 32`: it is decoded before use,
so its strength is the randomness of those bytes and not the length of a
passphrase. Rotating it invalidates every outstanding token; clients recover by
fetching a new one. An issued token freezes the identity it was minted from but
not its permissions: access policies are still evaluated per request. A token
cannot otherwise be revoked before it expires, so `ttl_secs` is the window a
stolen one stays usable. Removing, renaming or changing the `auth.identity`
entry (its `username` or `password`) or `auth.oidc` entry (its `issuer`,
`jwks_uri`, `required_audience` or `required_claims`) a token was minted from
invalidates it. The section reloads without a
restart, `secret_key` included, so rotating the key during an incident costs no
downtime.

`GET /token` is subject to the access policy like any other route. Under
`default = "deny"`, add a rule for it:

```toml
[global.access_policy]
default = "deny"
rules = [
  "request.action == 'get-token' && identity.oidc != null",
]
```

### Webhooks (`auth.webhook.<name>`)

| Option                      | Type     | Default  | Description                            |
|-----------------------------|----------|----------|----------------------------------------|
| `url`                       | string   | required | Webhook URL                            |
| `timeout_ms`                | u64      | required | Request timeout in milliseconds        |
| `bearer_token`              | string   | -        | Bearer token for authentication        |
| `basic_auth.username`       | string   | -        | Basic auth username                    |
| `basic_auth.password`       | string   | -        | Basic auth password                    |
| `client_certificate_bundle` | string   | -        | Client cert for mTLS                   |
| `client_private_key`        | string   | -        | Client key for mTLS                    |
| `server_ca_bundle`          | string   | -        | CA bundle for server verification      |
| `forward_headers`           | [string] | `[]`     | Headers to forward from client         |

`url` and `forward_headers` are validated when the configuration is loaded.
`client_certificate_bundle` and `client_private_key` are set together or not
at all, here and on every outbound client below.

---

## Repository (`repository."<namespace>"`)

Repository namespace keys must not overlap: a key like `team` and a key like `team/app` are considered overlapping because one is a namespace-prefix of the other. The registry rejects this configuration at startup, as it does two repositories declaring the same `namespace`.

| Option                      | Type     | Default  | Description                     |
|-----------------------------|----------|----------|---------------------------------|
| `namespace`                 | string   | none     | Registry namespace this repository mirrors (`docker.io`), as a client names it in the `?ns=` proxy parameter. A request naming it is served from this repository whatever path it asks for; see [Upstream Selection](../explanation/pull-through-caching.md#upstream-selection-and-the-ns-parameter) |
| `immutable_tags`            | bool     | `false`  | Enable immutable tags for this repository. The effective flag is this value OR `global.immutable_tags`, so a repository can add immutability but never opt out of a global `true` |
| `immutable_tags_exclusions` | [string] | inherits | Replaces the global exclusion list when non-empty |
| `scan` | table | - | Which images pushed here, or stored by a cache miss in a pull-through repository, are sent to the scanner service, and when their reports are refreshed; see [Scan](#scan-repositorynamespacescan) |
| `index` | table | - | Which images pushed here, or stored by a cache miss, have their filesystem indexed as they land, so the web UI browses them at once; see [Index](#index-repositorynamespaceindex) |
| `authorization_webhook`     | string   | inherits | Webhook name (empty to disable) |
| `event_webhooks`            | [string] | inherits | Replaces the global event webhook names when non-empty |

### Upstream (`repository."<namespace>".upstream`)

Array of upstream registries for pull-through cache.

| Option               | Type   | Default  | Description                       |
|----------------------|--------|----------|-----------------------------------|
| `url`                | string | required | Upstream registry URL. A bare host pulls from the registry root after stripping the repository name (`<repo>/x` → upstream `x`); a path (`https://host/team`) becomes the upstream namespace prefix instead (`<repo>/x` → upstream `team/x`). Pulling the repository root `<repo>` itself maps to `<repo>` for a bare host and to `<path>` for a path URL. Angos talks to the OCI `/v2/` root, so the path is mapped into the namespace, not the HTTP path. |
| `max_redirect`       | u8     | `5`      | Maximum redirects to follow       |
| `connect_timeout_secs` | u64  | `30`     | Timeout for establishing the connection (TCP + TLS handshake) |
| `read_timeout_secs`  | u64    | `300`    | Per-read inactivity timeout during a transfer; not a whole-transfer cap, so a large blob is never limited by total time |
| `server_ca_bundle`   | string | -        | CA bundle for server verification |
| `client_certificate` | string | -        | Client certificate for mTLS (`client_certificate_bundle` also accepted) |
| `client_private_key` | string | -        | Client key for mTLS               |
| `username`           | string | -        | Basic auth username               |
| `password`           | string | -        | Basic auth password               |

The certificate and key, like `username` and `password`, are set together or
not at all; half a pair fails the configuration load.

### Downstream (`repository."<namespace>".downstream`)

Array of downstream registries to which this repository's mutations are replicated. See [Configure Replication](../how-to/configure-replication.md).

| Option                  | Type     | Default            | Description                                                              |
|-------------------------|----------|--------------------|--------------------------------------------------------------------------|
| `name`                  | string   | required           | Local identifier for this downstream (logs, `downstream` metric label)   |
| `url`                   | string   | required           | Downstream registry URL. A bare host (`http://host:8000`) mirrors the namespace verbatim; a path (`http://host:8000/team`) becomes the namespace prefix the content lands under, replacing the source repository prefix (`<repo>/x` → `team/x`). The repository root `<repo>` itself maps to `<repo>` for a bare host and to `<path>` for a path URL. Angos serves the OCI API at the root, so the path is mapped into the namespace, not the HTTP path. |
| `mode`                  | string   | `"event+reconcile"` | `"event+reconcile"`, `"event-only"`, or `"reconcile-only"`              |
| `namespace_filter`      | [string] | `[]` (all)         | Regex patterns; a namespace replicates here only if it matches one       |
| `max_concurrent_pushes` | usize    | `4`                | Concurrent blob pushes per manifest, and concurrent child-manifest pushes per top-level index, for this downstream (positive integer, >= 1) |
| `prune`                 | bool     | `false`            | When `true`, reconciliation also deletes downstream-only tags (authoritative one-way mirror; unsafe for active-active peers) |
| `max_redirect`          | u8       | `5`                | Maximum redirects to follow                                              |
| `connect_timeout_secs`  | u64      | `30`               | Timeout for establishing the connection (TCP + TLS handshake)            |
| `read_timeout_secs`     | u64      | `300`              | Per-read inactivity timeout during a transfer; not a whole-transfer cap, so a large blob push is never limited by total time |
| `username`              | string   | -                  | Basic auth username                                                      |
| `password`              | string   | -                  | Basic auth password                                                      |
| `server_ca_bundle`      | string   | -                  | CA bundle for downstream TLS verification                               |
| `client_certificate`    | string   | -                  | Client certificate for mTLS (requires `client_private_key`)             |
| `client_private_key`    | string   | -                  | Client key for mTLS (requires `client_certificate`)                     |

`mode` values:
- `event+reconcile` (default): push on every local mutation **and** include in `angos reconcile replication`.
- `event-only`: push on local mutations; excluded from `angos reconcile replication` reconciliation.
- `reconcile-only`: excluded from live pushes; mirrored only via `angos reconcile replication`.

If either `client_certificate` or `client_private_key` is set, both must be set.

### Access Policy (`repository."<namespace>".access_policy`)

Same as `global.access_policy`.

### Retention Policy (`repository."<namespace>".retention_policy`)

Same as `global.retention_policy`.

### Scan (`repository."<namespace>".scan`)

The scan policy of this repository's images, in place of the one in [`global.scan`](#scanning-globalscan): the same `default`, `scan` or `skip`, and `rules`. Requires `[global.scan]`, and sets at least one of the two keys.

### Index (`repository."<namespace>".index`)

The index policy of this repository's images, in place of [`global.index`](#index-globalindex): the same `default`, `index` or `skip`, and `rules`. Sets at least one of the two keys.

A pull-through repository needs an index policy, this one or `global.index`, to index anything: without one, [opening an image](api-endpoints.md#layer-entries) neither fetches nor indexes its layers, since any reader could otherwise have the registry fetch and index every layer the upstream holds. `default = "skip"` indexes such a repository's images on first open and none as they land.

---

## Event Webhooks (`event_webhook.<name>`)

HTTP POST notifications for registry operations. See [Event Webhooks Reference](event-webhooks.md) for full details.

| Option              | Type     | Default  | Description                                      |
|---------------------|----------|----------|--------------------------------------------------|
| `url`               | string   | required | HTTP/HTTPS endpoint URL                          |
| `policy`            | string   | required | Delivery policy: `required`, `optional`, `async` |
| `events`            | [string] | required | Event types to deliver (at least one)            |
| `token`             | string   | -        | Bearer token sent with each delivery             |
| `signing_secret`    | string   | -        | HMAC key signing each delivery, never sent       |
| `timeout_ms`        | u64      | `5000`   | HTTP request timeout in milliseconds             |
| `max_retries`       | u32      | policy   | Maximum retry attempts after initial failure (max 16); defaults to `3` for `required`, `0` otherwise |
| `repository_filter` | [string] | -        | Regex patterns to match repository names         |
| `server_ca_bundle`  | string   | -        | CA bundle trusted for the endpoint, beside the system roots |
| `client_certificate_bundle` | string | - | Client certificate for mTLS                      |
| `client_private_key` | string  | -        | Client key for mTLS                              |

`url`, `events`, `token`, `signing_secret`, and `repository_filter` are
validated when the configuration is loaded. `token` and `signing_secret` must
not be empty when set, and must differ from each other.

Webhooks are enabled by referencing their names:

| Location                   | Option           | Type     | Description                        |
|----------------------------|------------------|----------|------------------------------------|
| `global`                   | `event_webhooks` | [string] | Webhook names for all repositories |
| `repository."<namespace>"` | `event_webhooks` | [string] | Webhook names for this repository  |

---

## Scanning (`global.scan`)

The scanner service scanning repositories send their image pushes to, and the scan policy of every repository without a `scan` table of its own.

| Option         | Type     | Default  | Description                                                  |
|----------------|----------|----------|--------------------------------------------------------------|
| `url`          | string   | required | Base URL of the scanner service; the job posts to its `/scan` |
| `token`        | string   | required | Bearer token the service expects, its `[scanner]` `token`    |
| `timeout_secs` | u64      | `600`    | Bound on one scan request, pull and analysis included        |
| `server_ca_bundle` | string | -      | CA bundle trusted for the scanner service, beside the system roots |
| `client_certificate_bundle` | string | - | Client certificate for mTLS                             |
| `client_private_key` | string | -    | Client key for mTLS                                          |
| `default`      | string   | `skip`   | `scan` or `skip`: what an image no rule matches gets, as it lands and on every `angos reconcile scan` run |
| `rules`        | [string] | `[]`     | CEL rules over the [retention variables](cel-expressions.md#retention-policy-variables) and `image.scanned_at`, the time of the image's newest report; an image a rule matches gets the opposite of `default`. `last_pulled_at` and `top_pulled` require `update_pull_time = true` |

A repository with a `scan` table follows that table instead; one without `[global.scan]` fails validation. With neither `default` nor `rules` here, only repositories with a table scan. `max_concurrent_scan_jobs` in `[global]` sizes the scan queue's worker pool.

A policy is judged as an image lands, with `image.scanned_at` at 0 and the pushed tags as the whole ranking, and again by `angos reconcile scan` with the image's real times, so `image.scanned_at < now() - days(30)` alone scans a new image and refreshes its report monthly. See [Scan Images](../how-to/scan-images.md#step-7-refresh-reports-on-a-schedule). A report a newer one supersedes is judged by the retention rules like any untagged manifest; see [Configure Retention Policies](../how-to/configure-retention-policies.md).

## Scanner Service (`scanner`)

Read by `angos scanner` alone, so a scanner host's configuration can hold this section and nothing else; the registry ignores it.

| Option                 | Type   | Default   | Description                                                  |
|------------------------|--------|-----------|--------------------------------------------------------------|
| `bind_address`         | string | `0.0.0.0` | Address the service listens on                               |
| `port`                 | u16    | `8766`    | Port the service listens on                                  |
| `token`                | string | required  | Bearer token a scan request must carry                       |
| `max_concurrent_scans` | usize  | `2`       | Scanner processes run at once; further requests wait. Trivy locks its cache and runs one at a time whatever the value |
| `timeout_secs`         | u64    | `540`     | Bound on one scan: the service kills a scanner that runs longer. Keep it below the registry's `[global.scan]` `timeout_secs` |
| `registry.url`         | string | required  | Registry the scanner pulls images from                       |
| `registry.username`    | string | -         | Identity the scanner pulls with; set with `registry.password` or not at all |
| `registry.password`    | string | -         | Its password                                                 |

---

## Observability

### Tracing (`observability.tracing`)

| Option          | Type   | Default  | Description               |
|-----------------|--------|----------|---------------------------|
| `endpoint`      | string | required | OpenTelemetry endpoint    |
| `sampling_rate` | f64    | required | Sampling rate (0.0 - 1.0) |

### Prometheus Metrics

Angos emits Prometheus metrics on the `/metrics` endpoint. See the [Metrics Reference](metrics.md) for the metric names and label values.

---

## Web UI (`ui`)

| Option    | Type   | Default   | Description                |
|-----------|--------|-----------|----------------------------|
| `enabled` | bool   | `false`   | Enable web interface       |
| `name`    | string | `"Angos"` | Registry name in UI header |

---

## Performance Tuning

### max_concurrent_requests

Controls the number of Tokio worker threads handling HTTP requests. Default: `64`.

Registry operations are likely I/O-bound (network transfers, storage I/O), so more threads than CPU cores typically improves throughput.

**Rule of thumb:** Start with 8-16x your CPU core count and adjust based on monitoring.

---

## Example Configuration

```toml
[server]
bind_address = "0.0.0.0"
port = 8000

[server.tls]
server_certificate_bundle = "/tls/server.crt"
server_private_key = "/tls/server.key"

[global]
update_pull_time = true
immutable_tags = true
immutable_tags_exclusions = ["^latest$"]

[blob_store.fs]
root_dir = "/var/registry/blobs"

[metadata_store.fs]
root_dir = "/var/registry/metadata"

[cache.redis]
url = "redis://localhost:6379"
key_prefix = "angos"

[auth.identity.admin]
username = "admin"
password = "$argon2id$v=19$m=19456,t=2,p=1$..."

[auth.oidc.github-actions]
issuer = "https://token.actions.githubusercontent.com"
required_claims = ["repository", "actor"]

[global.access_policy]
default = "deny"
rules = ["identity.username != null"]

[repository."docker-io"]
[[repository."docker-io".upstream]]
url = "https://registry-1.docker.io"

[ui]
enabled = true
name = "My Registry"
```

### S3-Only Multi-Instance Deployment

This example uses S3 for both blob and metadata storage; multiple instances need no coordination infrastructure:

```toml
[server]
bind_address = "0.0.0.0"
port = 8000

[global]
update_pull_time = true

[blob_store.s3]
# Example credentials - replace for production
access_key_id = "your-access-key-id"
secret_key = "your-secret-key"
endpoint = "https://s3.example.com"
bucket = "registry"
region = "us-east-1"

[metadata_store.s3]
# Example credentials - replace for production
access_key_id = "your-access-key-id"
secret_key = "your-secret-key"
endpoint = "https://s3.example.com"
bucket = "registry-metadata"
region = "us-east-1"

[auth.identity.admin]
username = "admin"
password = "$argon2id$v=19$m=19456,t=2,p=1$..."
```
