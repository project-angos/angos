---
displayed_sidebar: reference
sidebar_position: 5
title: "Web UI"
---

# Web UI Reference

Reference for the Angos web interface.

---

## Configuration

```toml
[ui]
enabled = true
name = "My Registry"
```

| Option    | Type   | Default             | Description                           |
|-----------|--------|---------------------|---------------------------------------|
| `enabled` | bool   | `false`             | Enable the web interface              |
| `name`    | string | `"Angos"` | Registry name displayed in the top bar |

### Sign-in

```toml
[ui.oidc]
provider = "dex"
client_id = "angos-ui"
```

| Option      | Type   | Default                  | Description                                          |
|-------------|--------|--------------------------|------------------------------------------------------|
| `provider`  | string | required                 | The `auth.oidc` provider to sign in against          |
| `client_id` | string | required                 | The provider's public client, holding no secret      |
| `scopes`    | string | `"openid profile email"` | The OAuth `scope` parameter, verbatim                |

`provider` names a configured `[auth.oidc.<name>]` section and the registry refuses
to start when no such provider exists. The issuer is read from it, so the browser
can only be sent to an issuer the registry validates tokens from.

Without this section the UI offers no sign-in and sends no credentials, which is
what a registry readable anonymously or fronted by an authenticating proxy wants.

---

## URL Structure

URLs follow Docker reference format:

| URL                                  | View             | Description                 |
|--------------------------------------|------------------|-----------------------------|
| `/`                                  | Repository list  | All configured repositories, or every first path segment when none is configured |
| `/{repository}`                      | Namespace list   | Images within a repository  |
| `/{repository}/{namespace}`          | Manifest list    | All manifests for an image  |
| `/{repository}/{namespace}:{tag}`    | Manifest details | Manifest by tag             |
| `/{repository}/{namespace}@{digest}` | Manifest details | Manifest by digest          |
| `...#history`, `...#vulnerabilities`, `...#filesystem` | Manifest details | A manifest's Pull History, Vulnerabilities or Filesystem tab; no anchor opens the OCI tab, and `...#vulnerabilities/linux/arm64` one platform's report of an index |
| `/jobs/{queue}`                      | Jobs             | Pending and failed jobs of the `cache`, `replication` or `scan` queue; `/jobs` opens the cache queue |

**Examples:**
- `/` - List all repositories
- `/library` - List namespaces in the "library" repository
- `/library/nginx` - List all nginx manifests
- `/library/nginx:latest` - Details for the latest tag
- `/library/nginx@sha256:abc123...` - Details for a specific digest

---

## API Endpoints

### UI Configuration

```
GET /v2/_angos/ui/config
```

Returns the UI configuration.

**Response:**
```json
{
  "name": "My Registry",
  "oidc": {
    "issuer": "https://dex.example.com",
    "client_id": "angos-ui",
    "scopes": "openid profile email"
  }
}
```

The `oidc` object is present only when `[ui.oidc]` is configured. Every field in
it is public by nature: the client holds no secret. The endpoint itself needs no
credentials, since the UI reads it before anyone has signed in.

### Static Assets

Static assets have no dedicated URL prefix. Every `GET` or `HEAD` request outside the API routes (`/v2/...`, `/healthz`, `/readyz`, `/metrics`) serves the embedded single-page app, falling back to `index.html` for paths that match no bundled asset.

---

## Access Control Actions

UI-specific actions for access policies:

| Action              | Description                               |
|---------------------|-------------------------------------------|
| `ui-asset`          | Static files (JS, CSS, images)            |
| `ui-config`         | UI configuration endpoint (`/v2/_angos/ui/config`) |
| `list-repositories` | Repository list view                      |
| `list-namespaces`   | Namespace list view                       |
| `list-revisions`    | Manifest list view                        |
| `list-uploads`      | Active uploads view                       |

Allowing `list-repositories` and `list-namespaces` does not expose every
repository: both listings serve a repository only while it holds a namespace the
caller could list tags under. A repository whose `access_policy` denies them
stays out of the UI and answers as an absent one when opened directly, and so
does a repository that is simply empty, which is what keeps the two apart from
being told apart.

### Minimal Policy for UI Access

```toml
[global.access_policy]
default = "deny"
rules = [
  # Allow UI to load
  "request.action == 'ui-asset' || request.action == 'ui-config'",

  # Allow authenticated users to browse
  "identity.username != null && request.action.startsWith('list-')",

  # Allow reading manifests
  "identity.username != null && request.action == 'get-manifest'"
]
```

### Read-Only Policy

```toml
rules = [
  "request.action == 'ui-asset' || request.action == 'ui-config'",
  "identity.username != null && request.action.startsWith('list-')",
  "identity.username != null && request.action == 'get-manifest'",
  "identity.username != null && request.action == 'get-referrers'",
  "identity.username != null && request.action == 'get-blob'"
]
```

### Full Access Policy

```toml
rules = [
  "request.action == 'ui-asset' || request.action == 'ui-config'",
  "identity.username != null"
]
```

---

## Views

Every list has a **Filter** box. What is typed there, and the order a table is sorted in, are kept in
the address, so they survive a reload, the back button and a shared link. Repositories and namespaces
are matched on their full name, manifests on a tag they or what they hold carry, or on the first
characters of a digest, at least 4 of them.

Times are shown as a date with how long ago that was, digests by their first 12 characters with a
button that copies the whole digest.

### Repository List

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/ui-repositories-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="../images/ui-repositories-light.png" />
  <img alt="Repository List" src="../images/ui-repositories-light.png" />
</picture>

Displays the configured repositories in two tables, **Hosted here** and, when any are configured, **Copies of other registries (pull-through caches)**, each with:
- Repository name
- Upstream registry, for a cache
- **tags cannot change** badge, when immutable tags are enabled
- Namespace count

### Namespace List

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/ui-namespaces-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="../images/ui-namespaces-light.png" />
  <img alt="Namespace List" src="../images/ui-namespaces-light.png" />
</picture>

Displays images within a repository:
- Image name (namespace)
- Tag, manifest and upload counts
- Where a cache copies from, and what immutable tags allow

### Manifest List

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/ui-manifests-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="../images/ui-manifests-light.png" />
  <img alt="Manifest List" src="../images/ui-manifests-light.png" />
</picture>

Tree view of all manifests:
- Tags as links, or the platform (e.g., `linux/amd64`) or attachment (SBOM, SLSA provenance, signature, vulnerability report) a nested row is
- What a row holds, such as "7 platforms", opened with the button before it
- Digest
- Push time
- Last pull time (if tracked): the newest pull by digest or through any of its tags. Opening a manifest in the web UI reads it like any client does, so it is recorded as a pull too

### Manifest Details

The page opens with a **title**, the full name it was addressed by (`namespace:tag` or `namespace@digest`) with a copy button, and splits the detail into tabs. Each tab has its own URL, the anchor naming it (`#history`, `#vulnerabilities`, `#filesystem`) and none for Overview, so a tab can be linked to; an anchor naming a tab the manifest lacks opens Overview. On a multi-platform index the platform shown follows, as in `#vulnerabilities/linux/arm64`.

#### Overview

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/ui-manifest-details-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="../images/ui-manifest-details-light.png" />
  <img alt="Manifest Details, Overview tab" src="../images/ui-manifest-details-light.png" />
</picture>

What an image is mostly opened for: the command that downloads it, with a copy button (`docker pull`, or `helm pull` for a chart and `oras pull` for any other artifact), its tags, platforms, download size and push time, the vulnerabilities found, and what is attached to it. An ORAS artifact lists its files with download links.

**Technical details**, closed until opened and then open on every manifest until the page is reloaded, holds the rest: the manifest (digest, media type, artifact type, subject, annotations), the config, the layers, an index's platform manifests, the attachments (signatures, SBOMs, reports), and what the manifest is part of. Attachments load the first 100 with the view; a "Load more attachments" control fetches the next page, which needs the `get-referrers` action. **Delete** holds the [delete](#delete-operations) buttons.

For a multi-platform index, the technical details list the platform manifests with their attachments nested beneath:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/ui-manifest-index-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="../images/ui-manifest-index-light.png" />
  <img alt="Manifest details for a multi-platform index" src="../images/ui-manifest-index-light.png" />
</picture>

#### Pull History

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/ui-pull-history-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="../images/ui-pull-history-light.png" />
  <img alt="Pull History tab" src="../images/ui-pull-history-light.png" />
</picture>

The recorded pulls of the reference the view was addressed by, a tag and a digest recorded separately, newest first and 100 at a time, each naming the client that pulled. The filter matches the client and its address among the pulls loaded. The heading states the configured retention, since superseded entries are collected past it; recording happens only when `update_pull_time` is enabled.

#### Vulnerabilities

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/ui-vulnerabilities-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="../images/ui-vulnerabilities-light.png" />
  <img alt="Vulnerabilities tab" src="../images/ui-vulnerabilities-light.png" />
</picture>

Shown only when a report is attached, with the worst severity found and its count on the tab: one row per vulnerability, worst first, with a link to the advisory and every package it affects, each with its installed and fixed versions. Rows can be narrowed to a severity and filtered by CVE, package or description. Each affected package counts as one finding, here and wherever else counts are shown, such as beside a report in the manifest list, always with the severity in words. A multi-platform index gets a sub-tab per platform manifest that has a report.

#### Filesystem

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/ui-filesystem-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="../images/ui-filesystem-light.png" />
  <img alt="Filesystem tab, list view" src="../images/ui-filesystem-light.png" />
</picture>

Shown only for an image with tar layers: the layers merged into one tree, the way a runtime applies them, whiteouts removing what lower layers put there, and every entry carrying the layer that last set it. Opening a file shows it beside the list, in view while the list scrolls: its metadata and digests over its text with numbered lines, syntax colored for common languages, markdown rendered, images shown, an ELF binary's type, architecture, loader, hardening and the libraries it needs, a PEM file's certificates listed with their expiry, a diff against another layer's version, the first 512 KiB of a larger one, a chip per layer holding a version of it, and a Download button; a symlink is followed to its target. Both go through the registry's layer endpoints, which need the `get-blob` action. The open file is in the URL (`#filesystem/<path>`, `@L<n>` for another layer's version), Esc closes it, and the arrow keys and Enter walk each view. The first visit to an image nobody indexed shows "Indexing" until the registry's index jobs have walked its layers, or says there is no listing in a pull-through repository without an [index policy](configuration.md#index-repositorynamespaceindex), and a listing an older version indexed shows with a notice until its layer is indexed again. Beside the **Tree** and **Icons** views, a **Secrets** view lists the files of any layer holding a private key, a service token or a credential anywhere in their text, removed ones included, with the lines they are on, marked when the file opens, a **Permissions** view lists the setuid, setgid and world-writable files and folders and the files granted Linux capabilities, and a **Waste** view measures the bytes later layers overwrote or removed and the bytes spent on identical files, each file of either opening on click, the overwritten ones as their layer holds them.

The **icon view** walks the tree folder by folder as tiles:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/ui-filesystem-icons-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="../images/ui-filesystem-icons-light.png" />
  <img alt="Filesystem tab, icon view" src="../images/ui-filesystem-icons-light.png" />
</picture>

The **layers menu** narrows the tree to what the checked layers added, changed or removed, and a path filter narrows it to matching names:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/ui-filesystem-layers-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="../images/ui-filesystem-layers-light.png" />
  <img alt="Filesystem tab, layers menu" src="../images/ui-filesystem-layers-light.png" />
</picture>

### Uploads

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/ui-uploads-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="../images/ui-uploads-light.png" />
  <img alt="Uploads" src="../images/ui-uploads-light.png" />
</picture>

Shows in-progress blob uploads:
- Upload UUID
- Current size
- Start time

**Select to delete** adds a checkbox per upload, and **Cancel selected** cancels the ticked ones.

### Jobs

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/ui-jobs-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="../images/ui-jobs-light.png" />
  <img alt="Jobs" src="../images/ui-jobs-light.png" />
</picture>

Lists the durable background work of each queue, one URL per queue (`/jobs/cache`, `/jobs/replication`, `/jobs/scan`, `/jobs/index`), selected by the tabs at the top; `/jobs` opens the cache queue. Two tables:

- **Failed**: the jobs that exhausted their attempts and dead-lettered, with the last error and a **Retry** that queues one again.
- **Waiting or running**: the type, target, attempt count and queued time of each job, with a **waiting to retry** badge on one waiting out a retry delay.

**Select to delete** adds a checkbox per job, and **Delete selected** deletes the ticked ones still on screen. The filter matches the type, target and last error of the jobs loaded.

---

## Interactive Features

### Delete Operations

A list shows no delete control until **Select to delete** is pressed, and a manifest page keeps its own under **Delete**. Every one opens the same dialog, which says what will be deleted and what will stay, and that it cannot be undone. **Cancel** has the focus, so Enter and Esc both leave everything as it is, and a double click on the button that opened the dialog confirms nothing.

A message at the bottom of the page says what was deleted, and stays until it is dismissed or another page is opened. When a delete fails, the dialog stays open, says how many went, and **Try again** finishes the rest.

**Deletable items:**
- Tags (removes tag, keeps the manifest unless a retention policy allows its deletion)
- Manifests (by digest), with what their going would orphan
- Uploads (cancels in-progress uploads)
- Jobs

**Deleting a manifest takes its orphans with it.** Deleting an index also deletes the platform
manifests no other index names and that carry no tag of their own, and the referrers (signatures,
SBOMs, scan reports) of everything removed, since a referrer without its subject has nothing left
to describe. A platform manifest another index still names, and anything tagged, stays. The
registry's own `DELETE` is per manifest and unchanged: this is the web UI deleting what a retention policy would
otherwise reclaim later, which matters most when no retention policy is configured, since untagged
manifests are then kept indefinitely.

**Deleting several manifests:** **Select to delete** puts a checkbox on every row, with one in the
header that covers the rows at the top level, and a delete button on every tag. What a ticked
manifest would take with it is shown ticked too, and can be unticked to keep it. **Delete selected
(N)** opens the dialog and then sends one delete per manifest; the rows that went disappear at once
and the refresh reconciles the rest. **Done** leaves select mode, and so does opening another page;
the whole checkbox cell is the target, not only the box.

### Copy to Clipboard

The manifest page's title carries a copy button; it copies the full name, `namespace:tag` or `namespace@sha256:...`, so what is copied can be pulled as is. The pull command and every digest have a copy button too. A button that copied keeps its check mark until something else is copied. Copying works over plain HTTP too; if the browser refuses, a prompt shows the text to copy by hand.

### Theme Toggle

Toggle between light, dark and system themes with the switcher at the right of the top bar. Preference is saved in browser local storage.

![Dark and Light Theme](../images/ui-dark-light.png)

### Accessibility

Text has a contrast of at least 4.5:1 against its background in both themes, and nothing is told by colour alone. The UI follows the system's **reduce motion** and **increase contrast** settings, never refreshes a list on its own and never closes a message on a timer. Everything works from the keyboard, with a **Skip to the content** link first on every page.

### Annotations Expansion

**Show annotations** expands them. Well-known annotation keys are displayed with friendly names:
- `org.opencontainers.image.title` → Title
- `org.opencontainers.image.description` → Description
- `org.opencontainers.image.version` → Version
- `org.opencontainers.image.created` → Created
- `org.opencontainers.image.source` → Source

---

## ORAS Artifacts

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/ui-oras-files-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="../images/ui-oras-files-light.png" />
  <img alt="ORAS Files" src="../images/ui-oras-files-light.png" />
</picture>

For OCI artifacts (non-container content), the UI displays:
- Filename (from annotations or media type)
- Media type
- Size
- Download button

Download URL format:
```
/v2/{namespace}/blobs/{digest}
```

---

## Platform Display

Multi-platform images show platform information:

| Badge           | Meaning                |
|-----------------|------------------------|
| `linux/amd64`   | Linux on x86_64        |
| `linux/arm64`   | Linux on ARM64         |
| `linux/arm/v7`  | Linux on ARMv7         |
| `windows/amd64` | Windows on x86_64      |
| `platform not stated` | Platform not specified |

---

## Error States

An error says what did not happen, why, and what to do next, with a **Try again** button where trying again may help and the HTTP status and the registry's own message as a technical detail.

| State        | Display                              |
|--------------|--------------------------------------|
| Loading      | Spinner and the word "Loading"       |
| Not found    | It does not exist, or the account cannot see it |
| Unauthorized | Sign-in starts, or a message to sign in again when already signed in |
| Forbidden    | The account is not allowed, and whom to ask |
| No answer, or a registry error | **Try again** |
| Server error | 500 message with retry option        |

---

## Browser Requirements

- Modern browser with JavaScript enabled
- ES2020+ support (Chrome 80+, Firefox 74+, Safari 14+, Edge 80+)
- CSS Grid and Flexbox support

---

## Related

- [Enable the Web UI](../how-to/enable-web-ui.md) - Setup guide
- [Set Up Access Control](../how-to/set-up-access-control.md) - Policy configuration
- [API Endpoints Reference](api-endpoints.md) - Extension APIs used by UI
