---
displayed_sidebar: reference
sidebar_position: 4
title: "API Endpoints"
---

# API Endpoints Reference

Angos implements the [OCI Distribution Specification v1.1](https://github.com/opencontainers/distribution-spec/releases/tag/v1.1.0) plus extension endpoints.

---

## OCI Distribution API

Base path: `/v2/`

Comma-separated `Accept` header values are parsed and ordered by quality (`q`) before Angos uses them for upstream pull-through requests.

The optional `ns` query parameter ([Registry Proxying](https://github.com/opencontainers/distribution-spec/blob/main/spec.md#registry-proxying)) names the registry namespace a mirroring client believes it is addressing. On a pull, a request naming one a `[repository]` declares (`namespace = "docker.io"`) is served from that repository whatever path it asks for, and the response echoes `OCI-Namespace`. A namespace no repository declares is ignored, as is `ns` on a write, and no header is sent. See [Upstream Selection and the `ns` Parameter](../explanation/pull-through-caching.md#upstream-selection-and-the-ns-parameter).

### API Version Check

```
GET /v2/
HEAD /v2/
```

Returns `200 OK` if the registry is available. Used for authentication challenges.

### Blobs

```
HEAD /v2/{namespace}/blobs/{digest}
GET  /v2/{namespace}/blobs/{digest}
```

Check existence or download a blob by digest. A blob is visible only within namespaces that own it;
a digest that exists in storage but is not linked to the requested namespace returns `BLOB_UNKNOWN`.
The answer carries `Content-Security-Policy: sandbox` and `X-Content-Type-Options: nosniff`, so a
blob opened from a link runs no script on the registry's origin.

`GET` supports a single byte range through the `Range` header:

- `Range: bytes=<start>-<end>` returns `206 Partial Content`.
- `Range: bytes=<start>-` returns from `<start>` through the end of the blob.
- `Range: bytes=-<suffix-length>` returns the final `<suffix-length>` bytes.
- If `<end>` is beyond the blob length, Angos clamps it to the final byte.
- If `<suffix-length>` is longer than the blob, Angos returns the full blob as `206 Partial Content`.
- Multiple ranges are not supported; Angos ignores them and returns the normal full `200 OK` response.
- A `Range` Angos cannot read is ignored the same way, returning `200 OK`: an unknown unit (`items=0-5`), a missing one (`100-200`), a non-numeric bound, or an inverted window (`bytes=500-499`).
- A range that reads correctly but cannot be met returns `416 Range Not Satisfiable`: a start at or beyond the blob length, or a zero-length suffix range.
- For an empty blob, Angos ignores a syntactically valid range and returns the normal `200 OK` empty body.

On a pull-through repository, a range over a blob that is not cached yet is forwarded to the upstream: its `206` is passed through with the upstream's `Content-Range`, and an upstream that ignores the range answers the full `200 OK` body. The blob is still queued for caching, so later ranges are served locally.

When blob redirects are enabled (`global.enable_blob_redirect`, default `true`) and the blob store supports presigned URLs, `GET` may answer with a `307` redirect. Sending an `X-Angos-No-Redirect` header with any non-empty value other than `0` or `false` forces an inline body instead. The web UI sends it because a browser `fetch` cannot follow the cross-origin presigned redirect; OCI clients never send it.

```
DELETE /v2/{namespace}/blobs/{digest}
```

Delete a blob owned by the namespace. If the digest is still referenced by manifest metadata in
that namespace, Angos returns `DENIED` (HTTP 405, the status the spec lists for a refused blob
delete) and leaves the blob unchanged; the message names the reason, which the client resolves by
deleting the manifest first. After those references are removed, deleting the blob removes that
namespace's ownership and answers `202 Accepted`; when no namespace references the digest, the
blob's bytes are reclaimed by the next `angos scrub` sweep, or by the servers on a store that keeps
[blobs in place](configuration.md#in_place_blobs).

### Blob Upload

```
POST /v2/{namespace}/blobs/uploads/
```

Start a new blob upload. Returns `202 Accepted` with a `Location` header pointing at the upload
session, or `201 Created` when the blob is already available or was uploaded by this request
(see `digest` / `mount` below).

On an S3 blob store every upload-session response carries `OCI-Chunk-Min-Length`, set to
`multipart_part_size`: the smallest chunk Angos takes in a `PATCH` that is not the upload's last. A
filesystem store has no minimum and sends no header.

On a store that keeps [blobs in place](configuration.md#in_place_blobs), an upload that its client
left idle for longer than the longest request is gone: a status request, another chunk, or a closing
`PUT` for a blob the namespace does not hold returns `BLOB_UPLOAD_UNKNOWN`, and the client starts a
new one.

Query parameters:
- `digest` - Return the existing blob (returns `201 Created`) when the requested namespace already
  owns it. Otherwise, a request declaring a `Content-Length` carries the blob as its body and
  completes the upload here, returning `201 Created`; a declared `0` is the empty blob, not an
  absent body. A request declaring no length at all (a chunked body) starts an upload session the
  client then closes with a `PUT`. A body that does not hash to `digest` is rejected with
  `DIGEST_INVALID` and stores nothing.
- `digest-algorithm` - The algorithm (`sha256` or `sha512`) the upload will be closed with. The
  session then hashes each chunk under that one alone instead of every supported algorithm, which is
  what a session must do when it cannot know the algorithm before the closing `PUT`. Completing a
  hinted session with a digest of another algorithm returns `DIGEST_INVALID`, and an unsupported
  value returns `400 Bad Request`.
- `mount` (with optional `from`) - Cross-repository blob mount. `?mount={digest}` requests that an
  existing blob be referenced by the target namespace with no body transfer:
  - With `from`: the mount succeeds when the blob exists, is held by `{repository}`, and the caller is
    authorized to read it from there.
  - Without `from` (automatic content discovery): the mount succeeds when the blob exists and the
    caller is authorized to read it from a namespace that already references it.

  On success the server returns `201 Created` with the blob `Location`. When the blob cannot be
  mounted (absent, not held by the named source, or not readable by the caller), the server falls
  back to a normal upload session (`202 Accepted`). A mount request never fails for this reason.
  The session fall-back covers *unsatisfiable* mounts only: a syntactically malformed `?digest=`,
  `?mount=`, or `?from=` value returns `400 Bad Request`.

  **Authorization.** A mount only grants a reference to a blob the caller could already read: the
  server evaluates the caller's read access (`get-blob`) against the source namespace (the `from`
  repository, or for a `from`-less mount a namespace that references the blob) and falls back to a
  normal upload session when none is readable, so a mount never hands over a blob the caller could
  not otherwise pull. A mount is also its own route and CEL action, `mount-blob`, distinct from
  `start-upload`, so you can additionally restrict who may mount at all with a
  `request.action == 'mount-blob'` rule (denying it rejects the mount; Angos's replication falls back
  to a normal upload). Container clients send `?mount=` opportunistically on push, so a default-deny
  policy should grant `mount-blob` alongside `start-upload` or those pushes fail. See
  [Restrict cross-repository blob mount](../how-to/set-up-access-control.md#restrict-cross-repository-blob-mount).

```
GET /v2/{namespace}/blobs/uploads/{uuid}
```

Get upload status.

```
PATCH /v2/{namespace}/blobs/uploads/{uuid}
```

Upload a chunk. Use `Content-Range` for the chunk range, spelled `<start>-<end>` as the specification defines it, and `Content-Length` for the exact chunk size. The `bytes=` unit belongs to the `Range` header and is rejected here. A `Content-Range` must resume at the committed offset and, when it names a last byte, must agree with the `Content-Length` sent with it; either mismatch returns `416 Range Not Satisfiable` before a byte is committed. Of two `PATCH` requests racing at one offset, only the first writes; the other returns `416` without writing a byte. When the connection breaks or the server dies in the middle of a chunk, ask for the upload status and send the rest from the offset it gives; after the death of a server, that request waits about 20 seconds before it writes. Angos ends a request whose client sends nothing for 60 seconds in the middle of its body, for a client that vanished never says so; until then the other request gets `416`. A missing `Content-Length` is accepted as a chunked upload streamed to EOF, and a chunked body that does not fill the window it announced returns `416` and cancels the session; an invalid `Content-Length` returns `400 Bad Request`. A body shorter than the `Content-Length` it declared commits what arrived and answers `202` with the bytes actually committed in `Range`, leaving the closing `PUT` to refuse the digest. An upload whose cumulative size exceeds `global.max_blob_size` is rejected with `BLOB_UPLOAD_INVALID` (HTTP 413).

On an S3 blob store, once a `PATCH` was shorter than `OCI-Chunk-Min-Length`, a further non-empty `PATCH` that does not declare at least that length returns `400 Bad Request` with `BLOB_UPLOAD_INVALID`. The session stays open, so the client can still send the rest of the blob in the closing `PUT`, whose body may have any size.

```
PUT /v2/{namespace}/blobs/uploads/{uuid}?digest={digest}
```

Complete the upload with final digest. A final chunk sent with a `Content-Length` uses that chunk size; a final chunk sent chunked (a body without `Content-Length`) is streamed to EOF. A `PUT` with no body completes the upload with the chunks Angos already has.

```
DELETE /v2/{namespace}/blobs/uploads/{uuid}
```

Cancel an upload.

### Manifests

```
HEAD /v2/{namespace}/manifests/{reference}
GET  /v2/{namespace}/manifests/{reference}
```

Check existence or download a manifest. `{reference}` can be a tag or digest. As for blobs, the
answer is sandboxed, since its `Content-Type` is whatever media type the manifest was pushed with.

When manifest redirects are enabled (`global.enable_manifest_redirect`, default `true`) and the blob store supports presigned URLs, a `GET` by digest of a manifest that a version before 1.15 stored may answer with a `307` redirect. Angos answers any other `GET` directly, that of a manifest which 1.15 stored included. As for blobs, an `X-Angos-No-Redirect` header with any non-empty value other than `0` or `false` forces an inline body instead.

```
PUT /v2/{namespace}/manifests/{reference}
```

Push a manifest. Manifest bodies larger than `global.max_manifest_size` are rejected with
`MANIFEST_INVALID` (HTTP 413). When `global.allow_missing_manifest_references = false`, config, layer, and
child manifest digests referenced by the manifest must already exist and be readable in the
namespace, and missing references are rejected with `MANIFEST_BLOB_UNKNOWN`. By default
(`allow_missing_manifest_references = true`) the push is accepted, but a referenced digest the
namespace does not already own is not made readable: it resolves as unknown on a later pull
(`BLOB_UNKNOWN` for a blob, `MANIFEST_UNKNOWN` for a child manifest) until its content is pushed.
Subject digests used for referrers are not required to exist in either mode.

A `Content-Type` that disagrees with the body's own `mediaType` is rejected with `MANIFEST_INVALID`.
Parameters on the header (`; charset=utf-8`) take no part in that comparison and are not stored, so a
pull serves the bare media type whatever the push sent.

When pushing by digest, one or more `?tag=` query parameters create the listed tags pointing at the
pushed manifest, for example `PUT /v2/{namespace}/manifests/{digest}?tag=1.2.3&tag=latest`. Each
value must be a valid tag; a value that is not a valid tag is rejected at routing with a generic
`400`, like any other malformed reference. The response carries an `OCI-Tag` header listing the
accepted tags, comma and space separated. Tag query parameters on a by-tag push are ignored.

```
DELETE /v2/{namespace}/manifests/{reference}
```

Delete a manifest by tag or digest, answering `202 Accepted`. Deleting by tag removes only that
tag. Deleting by digest also removes tags pointing at the digest; the manifest body's bytes are
reclaimed by the next `angos scrub` sweep once no namespace references it. Config and layer blobs
remain owned by the namespace until a client deletes them through the blob endpoint, or until
`angos prune` [finds that no retention rule keeps them](../how-to/run-storage-maintenance.md#what-prune-does).
On a store that keeps [blobs in place](configuration.md#in_place_blobs), the servers reclaim
all of them once no manifest has used them for `gc_window_secs`.

#### Replication request header

Manifest `PUT` and `DELETE` accept an optional replication header, set automatically by Angos when
mirroring a change to a configured downstream (it is not used by ordinary clients):

| Header                     | Value                          | Purpose                                                                 |
|----------------------------|--------------------------------|-------------------------------------------------------------------------|
| `X-Angos-Source-Timestamp` | event timestamp (RFC 3339)     | Last-writer-wins: the receiver compares it against the creation time of the affected tags and rejects the write with `409 REPLICATION_SUPERSEDED` when the local copy is strictly newer. |

Last-writer-wins applies only when `X-Angos-Source-Timestamp` is present and parses as RFC 3339,
and is always evaluated against tag creation times. A tag `PUT` or `DELETE` is compared against the
local tag's recorded creation time. A `DELETE` by digest cascades to every tag pointing at the
revision, so it is guarded through those tags: when any pointing tag is strictly newer than the
incoming timestamp, the whole delete is rejected with `409 REPLICATION_SUPERSEDED`: the newer tag,
and the revision it still references, must not be dropped by the older delete. A `PUT` by digest is
content-addressed (there is nothing to resolve) and is not LWW-guarded. A missing, empty, or
malformed timestamp simply disables LWW for that request: the write is applied as an ordinary
client write rather than failing. A local tag with no recorded creation time is treated as oldest
and never blocks the incoming write.

A future-dated timestamp is **clamped to the receiver's current time**, so a client cannot pin a
permanent last-writer-wins victory. A *backdated* timestamp is accepted and persisted verbatim as
the tag's creation time, where it weakens that write in later LWW races and feeds age-based
retention and the `top_pushed` ranking with the supplied date. The header is honored from **any
identity allowed to push** and cannot be gated separately from `put-manifest`, so a push-capable
identity can backdate a tag far enough to make it eligible for pruning on the next `angos
prune` run, an indirect delete even without a `delete-manifest` grant. Treat push on a
replicated repository as trust over `created_at`, and restrict it via the CEL `access_policy` (see
[Restrict replication writes](../how-to/set-up-access-control.md#restrict-replication-writes)).

A `409 REPLICATION_SUPERSEDED` is convergence, not failure: the sender treats it as success and
completes the replication job. It is distinct on the wire from the immutable-tag `409 DENIED`, which
surfaces so the job retries or dead-letters.

### Tags

```
GET /v2/{namespace}/tags/list
```

List tags for a namespace.

Query parameters:
- `n` - Maximum number of results (default 150)
- `last` - Pagination marker

A namespace holding no manifest content at all returns `NAME_UNKNOWN` (HTTP 404), so a client can probe existence here. A namespace whose tags were all deleted still holds its revisions and returns `200` with an empty list, until those are deleted too.

On a pull-through repository the listing reports the tags this registry has cached, not the upstream's catalogue: enumerating the upstream would walk its whole tag list on every request. Pull a tag to cache it, or list tags against the upstream directly.

### Catalog

```
GET /v2/_catalog
```

List repositories. A Docker Registry V2 endpoint the OCI distribution specification does not define; angos serves it at its long-standing path.

Query parameters:
- `n` - Maximum number of results (default 150)
- `last` - Pagination marker

The returned names are derived directly from stored content: a namespace is listed exactly when it holds at least one revision or tag, and stops being listed as soon as the last one is deleted.

The listing is filtered by access policy: a namespace is included only when the caller could list its tags under the global policy and the covering repository's policy, so a repository a caller cannot read is hidden from its catalog. The walk applies that filter as it goes rather than trimming a finished page, so a page holds `n` names whenever that many admitted ones remain, crossing a hidden stretch to fill itself; follow the `Link` header until it is absent. The authorization webhook is not consulted for this filtering.

### Referrers

```
GET /v2/{namespace}/referrers/{digest}
```

List manifests that reference a subject digest.

Query parameters:
- `artifactType` - Filter by artifact type
- `last` - Pagination marker. The specification paginates this endpoint through the `Link` header alone, so this is the cursor Angos puts in the `Link` it advertises rather than one a client composes; it takes no page-size parameter, and Angos sizes the page at 150 entries or fewer

A malformed request is rejected with `DIGEST_INVALID` (HTTP 400): a digest that is not valid syntax, or an `artifactType` that is not a media type. A registry serving this endpoint must never answer `404` to it, so an unreadable request is a bad one rather than an unserved path, unlike the other listings.

Referrers a client recorded under the fallback tag (`<algorithm>-<hex>`, an index of referring descriptors) before this registry served the API are folded into the listing, as the spec's "Enabling the Referrers API" procedure requires, so a repository imported from such a registry keeps them.

On a pull-through repository the listing merges the upstream's referrers with the cached ones, since nothing fills a referrer index on its own and an uncached subject would otherwise report none. An upstream that cannot be reached is left out rather than failing the request, so the cached referrers are still served. The `artifactType` filter is applied to both.

A subject with more referrers than the page size is served one page at a time, with the next page advertised in a `Link` header carrying `rel="next"`; the link repeats the `artifactType` filter so following it keeps the listing filtered, percent-encoding it so a `+json` suffix survives the round trip. A page holds 150 entries whenever that many matches remain: the candidates resolve until it is filled, so a filter that drops a long stretch makes a page cost more reads rather than answer short. A page also ends before the entry whose annotations would carry their total past `max_manifest_size`, so it fits in one manifest, though it always holds its first entry, annotations whole.

Merging a pull-through listing needs both sides whole, so each page re-reads the upstream's referrers in full: paginating a widely referenced subject on a mirror costs one upstream enumeration per page.

---

## Extension API (not part of the OCI specification)

Base path: `/v2/_angos/` for the registry, `/v2/<name>/_angos/` for one namespace (`<name>` being the OCI repository name).

These sit in the extension namespace the distribution spec reserves, whose shape is `_<extension>/<component>/<module>`; `angos` is the extension name. See the spec's [extensions document](https://github.com/opencontainers/distribution-spec/blob/main/extensions/README.md).

> **Note:** the top-level `/_ext/` prefix is not served; clients must use the `/v2/_angos/...` equivalents. [Upgrade Angos](../how-to/upgrade.md#extension-api-moved-into-the-reserved-namespace-breaking-change) maps each pre-1.5.0 path to its replacement.

### Listing Pages

The repository, namespace, revision and upload listings are paged. `offset` (default 0) skips rows
and `n` (1 to 65535, default 150) caps the page. Each response carries `total`, the rows across
every page, and `next`, the `offset` of the following page, present only when one follows. A
malformed `offset`, `n`, `sort` or `order` returns `404` rather than falling back to the default.

A page is cut from the whole listing sorted in memory, since storage lists keys in ascending order
only; paging bounds the per-row reads, not the walk that finds the rows.

### List Repositories

```
GET /v2/_angos/repositories/list
```

List the configured repositories with their namespace counts.

Query parameters:
- `order` - `asc` (default) or `desc`, by name
- `offset`, `n` - The [page](#listing-pages)

It is filtered by access policy, as the catalog is. Visible content is the criterion: a
repository is listed only while it holds at least one namespace the caller could list tags under,
and `namespace_count` counts those alone. A repository holding nothing, holding nothing the caller
may see, or not configured at all are therefore one answer, so the listing tells no one what exists
beyond what they may read. The authorization webhook is not consulted for this filtering.

**Response:**
```json
{
  "repositories": [
    {
      "name": "library",
      "namespace_count": 15,
      "pull_through_cache": true,
      "upstream_urls": ["https://registry-1.docker.io"],
      "immutable_tags": true
    }
  ],
  "total": 1
}
```

### List Namespaces

```
GET /v2/_angos/namespaces/list?repository={repository}
```

List namespaces within a repository, with the repository's effective configuration.

Query parameters:
- `repository` - The repository to list (required)
- `under` - Lists only the namespaces nested below this one, which must be the repository or one of its namespaces
- `order` - `asc` (default) or `desc`, by name
- `offset`, `n` - The [page](#listing-pages)

The listing is filtered by access policy: only the namespaces the caller could list tags under are
returned. A repository holding none of them (none at or below `under`, when given) answers `404 NAME_UNKNOWN`, exactly as one that holds
nothing or is not configured at all, so neither its existence nor its upstreams and tag rules are
revealed. A configured repository is therefore not listable until it holds content the caller may
see; pushing to it does not depend on that. The authorization webhook is not consulted for this
filtering.

Names are served from the `v2/cat` index alone, reading only the key range of the repository, or of `under`. A
namespace emptied since its last write can therefore still be listed, with zero counts, until
`angos scrub` reaps its index key.

Each namespace's counts are a full enumeration of its tags, revisions, and upload sessions, taken for
the page's namespaces alone. The three are issued together per namespace, and the namespaces
themselves are counted concurrently, so the page costs one round of enumerations rather than one
after another. With `namespace_counts = false` in `[global]` none of this is read, and each
namespace is listed by its name alone, without the three count fields.

**Response:**
```json
{
  "repository": "library",
  "namespaces": [
    {
      "name": "library/nginx",
      "tag_count": 12,
      "manifest_count": 25,
      "upload_count": 0
    }
  ],
  "pull_through_cache": true,
  "upstream_urls": ["https://registry-1.docker.io"],
  "immutable_tags": false,
  "immutable_tags_exclusions": [],
  "total": 1
}
```

### List Revisions

```
GET /v2/{namespace}/_angos/revisions/list
```

List manifest revisions with tags, parent relationships, and referrers.

Query parameters:
- `sort` - `tag` (default), each revision's first tag with untagged revisions last in either order, or `digest`
- `order` - `asc` (default) or `desc`
- `offset`, `n` - The [page](#listing-pages), counted in top-level revisions
- `digest` - Lists that revision instead of a page, wherever it sits; `sort`, `order` and the page are ignored

A page holds top-level revisions, those no other revision holds, each followed by the revisions it
holds: an index's platform manifests, and the referrers of either. `total` counts top-level
revisions. A revision held from two pages is listed on each.

A revision that is itself another's referrer is listed as a leaf: the web UI shows it under its
subject with no push or pull time, so neither `pushed_at` nor `last_pulled_at` is reported for it.
`last_pulled_at` is reported for the rest only while `update_pull_time` records pulls. Each
request walks the namespace's revisions, tags and referrers, and reads only the manifest bodies the
replica has not cached (see `revision_cache_entries`). Push times, referrer descriptors and pull
times are read for the served revisions alone, with the fan-out set by `listing_read_concurrency`.

**Response:**
```json
{
  "name": "library/nginx",
  "manifests": [
    {
      "digest": "sha256:abc123...",
      "tags": ["1.25.0", "latest"],
      "parents": [
        {
          "digest": "sha256:def456...",
          "platform": {"os": "linux", "architecture": "amd64"}
        }
      ],
      "referrers": [
        {
          "digest": "sha256:789abc...",
          "artifactType": "application/vnd.dev.cosign.artifact.sig.v1+json"
        }
      ],
      "pushed_at": "2026-01-01T12:00:00Z",
      "last_pulled_at": "2026-01-02T08:30:00Z"
    }
  ],
  "parent_tags": {
    "sha256:def456...": ["latest"]
  },
  "total": 1
}
```

`tags` is in ascending order. `parents` names each parent once, however many times the parent lists the revision, and `parent_tags` holds the tags of every tagged parent the served revisions name, once each. The response omits `parents`, `referrers` and `parent_tags` when empty, and `pushed_at` and `last_pulled_at` when not recorded.

### List Pulls

```
GET /v2/{namespace}/_angos/pulls/list?tag={tag}
GET /v2/{namespace}/_angos/pulls/list?digest={algorithm}:{hex}
```

List the recorded pulls of one manifest target, newest first. Exactly one of `tag` or `digest` is
required: a missing, empty, ambiguous, or unparseable target returns `404` rather than silently
narrowing to one of the two.

Pulls are only recorded when [`update_pull_time`](configuration.md#global-options-global) is enabled, which is off by
default; with it disabled every target reports an empty list.

**Response:**
```json
{
  "target": "1.25.0",
  "max_pulls": 1000,
  "entries": [
    {
      "client": "alice",
      "at": "2026-01-02T08:30:00Z"
    }
  ],
  "next": 100
}
```

`target` echoes the requested reference; `max_pulls` and `max_age_secs` report the configured
[pull history](configuration.md#pull-history-globalpull_history) bounds, the latter omitted when
unset. Anonymous pulls are recorded as
`anonymous`. A target with no recorded pulls returns an empty `entries` list rather than `404`;
the endpoint does not check that the target exists.

The optional `n` (default 150) and `offset` (default 0) query parameters page through the
history; `next` is the offset of the following page and is omitted on the last one. Live and
compacted entries read as one timeline. Only the newest entry is retained indefinitely: scrub
drops compacted pulls past `max_pulls` or `max_age_secs`, so this is a bounded audit log.

This endpoint is gated by the same `list-revisions` CEL action as
[List Revisions](#list-revisions).

### Layer Entries

```
GET /v2/{namespace}/_angos/layers/{algorithm}:{hex}/entries
```

The filesystem listing of one layer: every tar entry, sorted by path, with its kind, size, mode,
owner, modification time, link target, the offset of its data in the uncompressed stream and
the Linux `capabilities` its `security.capability` extended attribute permits, such as
`cap_net_bind_service`, plus for a file its `content`: SHA-256 and SHA-512 in hex, a media type and, when the file
holds credentials, its `secrets`.
The first request for a layer that was never indexed enqueues the index job and answers
`202 Accepted` with `{"status": "indexing"}`; ask again once it ran. A layer the job cannot
walk, one that is not a tar stream, holds a malformed archive, names a path or link target
longer than 4096 bytes, or runs past `max_index_size` or `max_index_entries`, answers
`422 Unprocessable Entity` with an `UNSUPPORTED` error that says
why, and keeps that answer until `angos reconcile index --force` walks it again or a reclaim
drops its listing. A layer the namespace does not own is `404`, like the blob itself.

On a pull-through namespace, the request starts work only when the repository has an
[index policy](configuration.md#index-repositorynamespaceindex), its own or `[global.index]`,
whatever that policy's `default` and `rules` say: a layer the upstream has and the cache does
not is then fetched first, behind the same `202`. Without a policy, a layer that has no listing
is `404 BLOB_UNKNOWN`, whether the cache holds it or not, and the request neither reaches the
upstream nor enqueues a job.

A listing an older version wrote, its `content` missing or judged by older
rules, is served as it is, with `refreshing` set, while an index job walks the layer again;
ask again until it is not. On a pull-through namespace without an index policy no job runs, so
`refreshing` stays unset.

The listing is gzipped for a client whose `Accept-Encoding` takes it. It carries a weak
`ETag` that changes when a newer version indexes the layer again, and a request whose
`If-None-Match` names it gets `304 Not Modified` with no body.

**Response:**
```json
{
  "refreshing": false,
  "compressed": true,
  "uncompressed_size": 7340032,
  "entries": [
    { "path": "etc", "kind": "dir", "size": 0, "mode": 493, "uid": 0, "gid": 0, "mtime": 1700000000, "offset": 512 },
    { "path": "etc/motd", "kind": "whiteout", "size": 0, "mode": 420, "uid": 0, "gid": 0, "mtime": 1700000000, "offset": 3584 },
    { "path": "etc/os-release", "kind": "file", "size": 10, "mode": 420, "uid": 0, "gid": 0, "mtime": 1700000000, "offset": 1536,
      "content": { "sha256": "c8fa7610cf5d4ab2dfb774392e4fd5d789579c9aa357616b3879633e184d2a05", "sha512": "8881e1b6d16c746ad2d0f7e48a2c8cef43a10a342f8a07c19d22df46c0619d3ef0584f201366adaa85d9c07f7352671627816420b673a06f76779d0845d3af26", "mime_type": "text/plain" } },
    { "path": "root/.docker/config.json", "kind": "file", "size": 96, "mode": 384, "uid": 0, "gid": 0, "mtime": 1700000000, "offset": 3072,
      "content": { "sha256": "…", "sha512": "…", "mime_type": "application/json", "secrets": [{ "kind": "registry-auth", "line": 4 }] } }
  ]
}
```

`kind` is one of `file`, `dir`, `symlink`, `hardlink`, `whiteout`, `opaque` or `other`; a
whiteout names the path the layer removes from the ones below it, an opaque marker the
directory it empties. Paths are normalised without a leading `./` or trailing `/`.

A file's `mime_type` is `application/x-executable` for an ELF binary and
`application/x-pem-file` for one opening with a PEM block, otherwise follows the extension, then the interpreter of a `#!` line, and falls back to `text/plain`, or
`application/octet-stream` when its first 8 KiB hold a NUL byte.

`secrets` lists, in line order, the first 100 credentials anywhere in a text file, one whose
first 8 KiB hold no NUL byte, each as its `kind` and the `line` it is on from 1; a line is
read up to its first 64 KiB:

- `private-key`: a PEM, OpenSSH or PGP private key block opening a line or set as a JSON
  `private_key`, with base64 key material after its `BEGIN` line.
- `aws-credentials`: an `aws_secret_access_key` line set to a 40-character key.
- `aws-access-key`, `github-token`, `gitlab-token`, `slack-token` and `stripe-key`: an `AKIA`
  or `ASIA`; `ghp_`, `gho_`, `ghu_`, `ghs_`, `ghr_` or `github_pat_`; `glpat-`; `xoxb-` or
  `xoxp-`; `sk_live_` or `rk_live_` token that mixes letters and digits.
- `registry-auth`: the `auth` entry of a Docker `config.json`.
- `kubeconfig`: a `client-key-data` set to base64, or a `token` in a file named
  `kubeconfig`, `*.kubeconfig` or `.kube/config`.
- `npm-token`, `git-credentials` and `netrc`: an `.npmrc` `_auth`, `_authToken` or
  `:_password` set to a value, a `.git-credentials` URL with a user and a password, and a
  `.netrc` password, each only in a file of that name, since documentation quotes their lines.

A value holding `EXAMPLE`, as AWS's documentation shows, does not count. A hard link carries
no `content`: its target does.

### Layer File

```
GET /v2/{namespace}/_angos/layers/{algorithm}:{hex}/file?path={path}
GET /v2/{namespace}/_angos/layers/{algorithm}:{hex}/file?path={path}&download
```

The bytes of one file of the layer, `path` as the listing spells it; a hard link serves its
target. The content type is the listing's media type, guessed from the name for a listing
without one, and `download` adds a `Content-Disposition: attachment` header. A
`Range: bytes=…` header gets `206 Partial Content` with that part of the file only. The
response carries `Content-Security-Policy: sandbox` and `X-Content-Type-Options: nosniff`, so
an HTML or SVG file opened from a link runs no script on the registry's origin. JavaScript
goes out as `text/plain`, so no page there can load it as a script either. A gzipped
layer is decoded from the nearest of the checkpoints the index job recorded, at the first
deflate block boundary past every 4 MiB of output, rather than from its start. A read that
starts more than 64 MiB of output past that checkpoint, which only a layer compressed into
blocks that long has, is `422`. At most 64 such decodes run at once, the next requests
waiting their turn, and the registry cuts short the body of a client that reads nothing for
30 s. A path that is not a file, or a layer not yet indexed, is `404`.

### Layer File Details

```
GET /v2/{namespace}/_angos/layers/{algorithm}:{hex}/details?path={path}
```

What one file of the layer holds once decoded, `path` as for the file endpoint. An ELF binary
gets `elf`: its type, architecture, entry point, loader, the libraries it needs, the name a
shared library answers to, its GNU build ID, its `relro` (`full` when every symbol binds at
load, `partial`, or `none`) and whether its stack is executable. Past the header, only the program headers,
the first loader and dynamic section, up to four note segments and the stretch of string table naming
the libraries are read, each capped at 1 MiB, so any binary costs a few small reads. A file whose first 64 KiB hold a
`-----BEGIN CERTIFICATE-----` line gets `certificates`: every PEM block of its first 4 MiB in
order, a certificate with its subject, issuer, validity and DNS and IPv4 names, anything else
by its label. Any other file answers `{}`. A path that is not a file, or a layer not yet
indexed, is `404`, and a read too far past a checkpoint `422`, as for the file endpoint.

**Response:**
```json
{
  "elf": {
    "type": "PIE executable", "machine": "x86-64", "bits": 64, "endian": "little", "entry": "0x1040",
    "interpreter": "/lib/ld-musl-x86_64.so.1", "dynamic": true,
    "needed": ["libc.musl-x86_64.so.1", "libz.so.1"], "soname": null, "build_id": "deadbeef",
    "relro": "full", "executable_stack": false
  }
}
```

```json
{
  "certificates": [
    { "label": "CERTIFICATE", "certificate": { "subject": "CN=example.com", "issuer": "CN=example.com",
      "not_before": "2026-01-01T00:00:00Z", "not_after": "2027-01-01T00:00:00Z", "names": ["example.com"] } },
    { "label": "PRIVATE KEY" }
  ]
}
```

The three endpoints are gated by the `get-blob` CEL action of the layer's namespace.

### List Uploads

```
GET /v2/{namespace}/_angos/uploads/list
```

List blob uploads in progress, by session ID.

Query parameters:
- `offset`, `n` - The [page](#listing-pages)

**Response:**
```json
{
  "name": "library/nginx",
  "uploads": [
    {
      "uuid": "123e4567-e89b-12d3-a456-426614174000",
      "size": 1048576,
      "started_at": "2026-01-01T12:00:00Z"
    }
  ],
  "total": 1
}
```

`started_at` is when Angos last stored bytes of the upload, or when the upload began if it has none.

### List Jobs

```
GET /v2/_angos/jobs/list
```

List pending and in-flight jobs on a durable job queue (see
[Enable Durable Cache Jobs](../how-to/durable-cache-jobs.md), which introduces the queues and this
admin API).

Query parameters:
- `n` - Maximum number of results (default 150)
- `after` - Pagination cursor: the `next` value from the previous page
- `queue` - Queue to administer: `cache` (default), `replication`, `scan` or `index`. The `gc` queue
  of a store that keeps [blobs in place](configuration.md#in_place_blobs) is not among them: its
  jobs repeat themselves until they succeed

An unknown `queue` value, or any malformed query value (for example a non-numeric or zero `n`), rejects the
request rather than silently falling back to the default `cache` queue: the `GET` listings return
`404` and the retry/delete mutations return `400`.

Like the cross-repository blob mount, job administration uses its own CEL actions (`list-jobs`,
`list-failed-jobs`, `retry-job`, and `delete-job`) so it can be gated behind higher privilege than
registry reads; `queue` is exposed to CEL so the `replication` queue can be gated separately.

**Response:**
```json
{
  "jobs": [
    {
      "storage_key": "0000019700a1b2c3-123e4567-e89b-12d3-a456-426614174000",
      "id": "123e4567-e89b-12d3-a456-426614174000",
      "kind": "cache.fetch_blob",
      "lock_key": "cache.library/nginx:sha256:abc123...",
      "attempts": 1,
      "max_attempts": 5,
      "created_at": "2026-01-01T12:00:00Z",
      "not_before": "2026-01-01T12:05:00Z"
    }
  ],
  "next": "0000019700a1b2c3-123e4567-e89b-12d3-a456-426614174000"
}
```

`not_before` is the earliest instant a worker may pick the job up, decoded from the storage key's
time prefix. `next` is present only when another page follows; pass it back as `after`.

### List Failed Jobs

```
GET /v2/_angos/jobs/failed
```

List dead-lettered jobs, i.e. jobs that exhausted their retry budget. Same query parameters and
rejection rules as `GET /v2/_angos/jobs/list`.

**Response:**
```json
{
  "failed": [
    {
      "storage_key": "0000019700a1b2c3-123e4567-e89b-12d3-a456-426614174000",
      "id": "123e4567-e89b-12d3-a456-426614174000",
      "kind": "replication.push_manifest",
      "lock_key": "replication.push.backup:library/nginx:latest",
      "attempts": 23,
      "max_attempts": 24,
      "created_at": "2026-01-01T12:00:00Z",
      "failed_at": "2026-01-01T13:07:00Z",
      "last_error": "..."
    }
  ],
  "next": "0000019700a1b2c3-123e4567-e89b-12d3-a456-426614174000"
}
```

### Retry Failed Job

```
POST /v2/_angos/jobs/failed?key={key}
```

Requeue a dead-lettered job with its attempt counter reset to zero. `{key}` is the job's
`storage_key` from the failed listing. Accepts `?queue=` like the listings. Returns
`204 No Content` on success, or `404` when the key does not exist.

### Delete Job

```
DELETE /v2/_angos/jobs/failed?key={key}
DELETE /v2/_angos/jobs/pending?key={key}
```

Delete a dead-lettered or pending job by `storage_key`. Accepts `?queue=` like the listings.
Returns `204 No Content` on success, or `404` when the key does not exist.

---

## Health and Metrics

### Health Check (Liveness)

```
GET /healthz
```

Returns `200 OK` if the service is running. Use this for Kubernetes liveness probes to detect hung processes.

### Readiness Check

```
GET /readyz
```

Returns `200 OK` when the metadata store answers a single bounded listing. The check does not walk the namespace tree and does not probe the blob store.

Use this for Kubernetes readiness probes to detect when a replica is unable to serve traffic.

**Success Response:**
```json
{"status":"ready"}
```

**Service Unavailable Response (503):**
```json
{"status":"not_ready","error":"storage backend not ready"}
```

The log of the server names the cause.

### Prometheus Metrics

```
GET /metrics
```

Returns metrics in Prometheus exposition format.

---

## Web UI

When the UI is enabled, non-API paths serve the web interface.

### UI Routes

| Route                                | Description                |
|--------------------------------------|----------------------------|
| `/`                                  | Repository list            |
| `/{repository}`                      | Namespace list             |
| `/{repository}/{namespace}`          | Manifest list              |
| `/{repository}/{namespace}:{tag}`    | Manifest details by tag    |
| `/{repository}/{namespace}@{digest}` | Manifest details by digest |

### UI Configuration

```
GET /v2/_angos/ui/config
```

Returns UI configuration.

**Response:**
```json
{
  "name": "My Container Registry"
}
```

---

## Authentication

Every route passes through the access policy, including `/healthz`, `/readyz` and `/token` (actions `healthz`, `readyz` and `get-token`). A default-deny policy must allow those actions or health probes and token exchange fail.

### Token Service

```
GET /token
```

Exchanges the credential that authenticated the request for a registry-signed bearer token, so a client holding a short-lived credential can keep working after it expires. Returns `404` unless [`auth.token_service`](configuration.md#token-service-authtoken_service) is configured.

The endpoint is advertised in the `WWW-Authenticate` header of a `401`, and OCI clients follow it on their own. A request with no credentials gets a token carrying no identity, which the access policy then evaluates as anonymous.

`GET` is the only method it serves. The OAuth2 form of the token endpoint, `POST /token`, is not implemented: it answers `405` with `Allow: GET`, which is what lets a client that probes the OAuth2 form first — containerd does whenever it holds a password — fall back to the plain form and complete the exchange.

**Success Response:**
```json
{"token":"<jwt>","expires_in":3600}
```

Present it as `Authorization: Bearer <token>` on subsequent requests. The token declares its own type, `angos+jwt`, which is what tells it apart from a provider's bearer on the same header. The token carries the identity, never the client certificate or IP: those are read from the live request, so an mTLS client keeps its certificate identity while using a token.

The response is `Cache-Control: no-store`, and presenting a registry token here is refused with a `401`: renewing one would let a token outlive the credential it was minted from for as long as a client kept asking, and `ttl_secs` would bound nothing.

### Methods

**Basic Authentication:**
```
Authorization: Basic base64(username:password)
```

**Bearer Token (OIDC):**
```
Authorization: Bearer <jwt-token>
```

**Bearer Token (registry):**
```
Authorization: Bearer <token from GET /token>
```

Both bearers share the header. Angos tells them apart by the type each declares,
so a token it did not issue is left for the OIDC providers to validate.

**OIDC via Basic Auth (Docker compatibility):**
```
Authorization: Basic base64(provider-name:jwt-token)
```

Authentication schemes are parsed case-insensitively, so `basic` and `bearer` are accepted the same as `Basic` and `Bearer`.

When the username matches an OIDC provider name, the password is validated as a JWT token. This enables Docker clients to authenticate with OIDC tokens:

```bash
echo "$OIDC_TOKEN" | docker login registry.example.com \
  --username github-actions --password-stdin
```

**mTLS:**

Present a client certificate during TLS handshake.

### Authentication Flow

1. Client makes unauthenticated request
2. Server returns `401 Unauthorized` with `WWW-Authenticate` header
3. Client retries with credentials, or, when the header names a `Bearer` realm,
   exchanges them at that realm for a registry token and retries with it
4. Server validates and processes request

---

## Error Responses

Errors follow OCI Distribution error format:

```json
{
  "errors": [
    {
      "code": "MANIFEST_INVALID",
      "message": "Provided digest does not match computed digest",
      "detail": {"request_id": "4bf92f3577b34da6a3ce929d0e0e4736"}
    }
  ]
}
```

`message` is `null` where the code says it all, and in every 5XX answer. `detail` is there only when
[tracing](configuration.md#tracing-observabilitytracing) is on, and gives the trace ID that the log
of the server names.

### Error Codes

| Code                  | HTTP Status  | Description               |
|-----------------------|--------------|---------------------------|
| `BLOB_UNKNOWN`        | 404          | Blob does not exist       |
| `BLOB_UPLOAD_INVALID` | 413, or 400 for a short chunk | Blob upload exceeds `global.max_blob_size`, or a chunk shorter than `OCI-Chunk-Min-Length` follows another short one |
| `BLOB_UPLOAD_UNKNOWN` | 404          | Upload session not found  |
| `DIGEST_INVALID`      | 400          | Uploaded blob does not match its digest, or malformed referrers request |
| `MANIFEST_BLOB_UNKNOWN` | 404        | Manifest reference is missing |
| `MANIFEST_INVALID`    | 400, or 413 when the body exceeds `global.max_manifest_size` | Invalid manifest content  |
| `MANIFEST_UNKNOWN`    | 404          | Manifest does not exist   |
| `NAME_INVALID`        | 400          | Invalid repository name   |
| `NAME_UNKNOWN`        | 404          | Repository not found      |
| `SIZE_INVALID`        | 416          | Requested range not satisfiable |
| `UNAUTHORIZED`        | 401          | Authentication required, or access denied by policy |
| `DENIED`              | 403, 405, or 409 | Pull refused by the upstream registry (403), a still-referenced blob (405), or a write rejected such as an immutable tag that cannot be overwritten (409) |
| `UNSUPPORTED`         | 400, 405, or 422 | Unsupported operation, and the code carried by any other malformed request; also `POST /token` (405) and a layer that cannot be indexed (422) |
| `REPLICATION_SUPERSEDED` | 409       | Replication write rejected by last-writer-wins (the local copy is strictly newer) |

The spec fixes the `code` of a 4XX body to the identifiers above; `REPLICATION_SUPERSEDED` is the one exception, and only ever answers a replication write (a manifest `PUT` or `DELETE` carrying `X-Angos-Source-Timestamp`). A 5XX body carries `INTERNAL_ERROR`, `PROVIDER_UNAVAILABLE`, `RECLAMATION_IN_PROGRESS` (a `503` with `Retry-After`, answering a write that races an active blob reclamation), or `UPSTREAM_UNAVAILABLE` (a `503` answering a pull-through pull of uncached content that no upstream was available to serve), which the rule does not cover.
