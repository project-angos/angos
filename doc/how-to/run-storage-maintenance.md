---
displayed_sidebar: howto
sidebar_position: 10
title: "Storage Maintenance"
---

# Run Storage Maintenance

Repair storage inconsistencies with the `scrub` command and reclaim aged or policy-expired data with the `prune` command.

## Prerequisites

- Angos installed
- Access to the same configuration and storage as the running registry

## Deletes and Scheduled Maintenance

A delete removes records immediately and answers `202 Accepted`; the freed blob bytes wait for the next `angos scrub` sweep to be reclaimed. Schedule scrub periodically or storage only grows. A store that keeps [blobs in place](../reference/configuration.md#in_place_blobs) is the exception: its servers reclaim the bytes, as [described below](#on-a-store-that-keeps-blobs-in-place).

The `scrub` and `prune` commands run as **separate periodic processes** that operate alongside the live server (no shutdown required). The split is:

- **scrub deletes only what is dead or derivable.** It walks every object key, validates it, repairs derivable state, and quarantines anything that does not belong in an angos store. Its configuration-relative decisions, which filesystem listings to keep and which queued jobs still resolve, concern state that comes back on its own. It takes no age thresholds.
- **prune deletes live content by policy.** It enforces retention policies, clears namespaces no configured repository owns, and reclaims upload-lifecycle leftovers older than the `-u` window.

## What Scrub Does

Scrub streams every key in both stores (blob and metadata), categorizes it by shape, and validates it concurrently, in three ordered passes: tag entries, records and job records, then the blob-index reference keys, then blob data. Every check always runs; there are no per-check flags.

Before applying a cross-key repair, scrub confirms the inconsistency is settled damage rather than a push caught between its write waves: the repair proceeds only when a fresh re-read still observes it, and every reclaim is age-gated by `gc_grace_secs`, so a key younger than the grace period reads as live. This is what makes scrub safe to run against a live server.

| Concern | Behavior |
|---|---|
| Manifest-derived records | Re-issues the revision and referrer records a manifest implies, and writes a manifest missing from the blob store back from its revision record |
| Blob-index grants | Re-issues grants the index is missing relative to the manifests; removes entries nothing backs |
| Withheld references | Left alone: a reference the namespace holds no grant for is never re-derived, so scrub cannot grant read access a permissive push refused |
| Dangling references | Removes tags and revisions whose manifest neither store holds any more, and orphan referrer records |
| Emptied namespaces | Removes the catalog index key of a namespace holding no revision or tag, so it leaves the admin listings; a namespace that gains content again is re-indexed by the push |
| Invalid names | Deletes upload directories whose namespace violates the OCI grammar (nothing can address them) |
| Corrupt content | Deletes job records, access entries and upload sessions whose content does not parse |
| Orphan blobs | Reclaims blobs with no live references, past a grace period and fenced by a `v2/gc/` run marker at apply time |
| Filesystem listings | Reclaims the listings of layers no image an index policy applies to uses, as `reconcile index` does; an image opened outside those repositories indexes again, except in a pull-through repository without an index policy |
| Orphan jobs | Deletes queued jobs, pending or dead-lettered, whose downstream or repository is no longer configured; `reconcile` re-issues the work if the configuration returns |
| Unrecognized keys | Moves them to `_lost_and_found/` in the same store, preserving their bytes. This covers every retired shape, including the pre-1.7 link files and the transaction engine's `.tx-*` keys |

| Option | Short | Description |
|---|---|---|
| `--dry-run` | `-d` | Preview changes without applying them |
| `--concurrency <N>` | | Keys validated concurrently per pass (default 25) |
| `--delete-unknown` | | Delete unrecognized keys outright instead of quarantining them |

### The lost-and-found prefix

A key that matches no known angos layout is **moved, not deleted**, to `_lost_and_found/<original key>` in the store it was found in. Inspect that prefix after a run; restore a key by moving it back, or delete the prefix once satisfied. Scrub never re-processes quarantined objects.

When the bytes are not worth keeping (a store polluted by a foreign writer, or a quarantine already reviewed), `scrub --delete-unknown` deletes unrecognized keys outright instead. The deletion is unrecoverable, so prefer a `scrub -d` preview first.

Because scrub quarantines (or with `--delete-unknown`, deletes) what it does not recognize, **run it from the same angos version as the server fleet**. After an upgrade, run `scrub -d` first and review the report.

:::danger
Never run `angos scrub` or `angos prune` of version 1.14 or older against a store that keeps [blobs in place](../reference/configuration.md#in_place_blobs). It does not know the new keys: it moves them to `_lost_and_found/` and can delete layers that images still use. Angos moves such keys back when it finds them, but it cannot bring back deleted layers.
:::

### After restoring a backup

Restore the blob store and the metadata store from the same moment, before you start Angos, then run `angos scrub`. Between two backups of different moments, one store names what the other lacks: on a store that keeps [blobs in place](../reference/configuration.md#in_place_blobs), a namespace can then hold a layer whose bytes are gone, and Angos tells clients that they need not push it again. Scrub finds and removes such holds, so the next push uploads the layer.

### Convergence

A repair can create new derivable state (a recreated revision record lets the next pass re-issue the grants it implies), so a heavily damaged store may need more than one run to fully converge. Run scrub until it reports zero changes; every run is safe to repeat.

## What Prune Does

Prune first enforces retention policies (see [Configure Retention Policies](configure-retention-policies.md)), then reclaims everything gated on the `-u` age window (default `1h`):

| Concern | Behavior |
|---|---|
| Upload sessions | Deletes sessions older than the window, or with broken session state |
| Orphan S3 multiparts | Aborts in-flight multipart uploads older than the window whose session marker is gone |
| Grant-only blob ownership | Retention policies decide, like any untagged content (no tag, `pushed_at` = upload time); the `-u` window only shields in-flight pushes, and with no policies configured the grant is retained |
| Byteless index entries | Removes blob-index entries whose blob bytes never landed |
| Orphan namespaces | Clears revisions, tags, in-flight uploads, and blob grants of every namespace not owned by any configured repository (on unless `prune_orphan_namespaces = false`; see below) |

These need an age threshold because a structural check cannot distinguish an in-flight push (blob uploaded, manifest seconds away) from an abandoned one; the `-u` window is exactly that upload-lifecycle age. A revision is left alone while its record, or a tag or index naming it, is younger than `gc_grace_secs`, for the same reason: a multi-arch push writes its platform manifests by digest before the index that names them, so a manifest with no tag may simply be mid-push, and a tag may land on an old revision after the run judged it. The delete itself runs under a `v2/gc/` run marker, which expires five seconds after the delete. A push naming the revision meanwhile waits for that, and answers `503 RECLAMATION_IN_PROGRESS` for the client to retry only if the marker is still there after about ten seconds. Deleting a revision never drops a tag younger than that window. The `-u` window must exceed the longest push you expect, since a deleting retention policy revokes grant-only blobs older than it. Run prune against the same configuration file the servers use.

| Option | Short | Description |
|---|---|---|
| `--dry-run` | `-d` | Preview what would be deleted without changes |
| `--uploads <dur>` | `-u` | Age window for upload-lifecycle reclamation (default `1h`) |
| `--concurrency <N>` | | Namespaces, uploads, blobs, or index entries checked concurrently per sweep (default 25) |

### On a store that keeps blobs in place

On a store that keeps [blobs in place](../reference/configuration.md#in_place_blobs), the servers reclaim unused layers and end idle uploads while they serve, so storage no longer grows between two runs. The bytes of a layer go once no manifest has used it for `gc_window_secs` plus four times the longest request: about 28 hours with the defaults. Keep both commands scheduled. They keep the duties above, with these differences:

- **Scrub audits what the servers rely on.** It removes what crashes and incomplete backups leave: holds whose bytes are gone, marks and announcements nobody came back to, records of manifests that no longer exist. It also records again what a stored manifest uses.
- **Scrub hands to the servers what may go.** It queues a job for each layer that no manifest uses and for bytes that nothing holds, and a server checks them again before it deletes anything. `--dry-run` lists each of them on a line that starts with `have the collector`. The bytes go once a server has run the jobs, so a second scrub right after the first can list some of them again.
- **Run scrub once after the switch.** It finds the layers of manifests that an earlier version deleted, which no server looks at by itself.
- **Prune leaves unused layers alone.** [`gc_window_secs`](../reference/configuration.md#global-options-global) decides how long they stay, whatever `-u` and the retention policies say. Retention policies still delete tags and manifests, whose layers the servers then free.
- **Prune leaves the uploads that began after the switch to the servers.** It still deletes those that began before, and aborts the S3 multipart uploads that no session names any more.
- **Give both commands the timeouts of the servers.** They tell the traces of a crash from a running request by its age, which `query_timeout`, `query_timeout_grace_period`, `presign_ttl_secs` and `operation_timeout_secs` bound.

To see that the servers keep up, watch these:

- **The queue.** [`angos_job_queue_pending{queue="gc"}`](../reference/metrics.md#angos_job_queue_pending) counts the jobs of the collector that are due within ten minutes. If it keeps growing, look for errors in the logs of the servers. A job that fails comes back, however often it fails, so none ever dead-letters. The jobs API and the web UI leave this queue out.
- **The result.** [`angos_gc_reclaimed_blobs_total` and `angos_gc_reclaimed_bytes_total`](../reference/metrics.md#angos_gc_reclaimed_blobs_total) count what the servers deleted, and each deleted blob gives one line in the log at level `info`.
- **An unreadable manifest.** The servers read once each manifest that was in a namespace before the switch, to learn what it uses. If they cannot read one, they delete no layer of that namespace, name the manifest in an error log, and try again, about once an hour with the defaults. `angos scrub` reports the manifest as corrupt. Push it again, delete it by its digest, or raise `max_manifest_size` if the manifest is larger. Other namespaces do not wait for it.

---

## Basic Usage

```bash
# Preview everything both commands would do
./angos -c config.toml scrub --dry-run
./angos -c config.toml prune --dry-run

# Full maintenance
./angos -c config.toml scrub
./angos -c config.toml prune

# Faster walk on a large store
./angos -c config.toml scrub --concurrency 32

# Keep in-flight uploads alive for up to a day
./angos -c config.toml prune --uploads 24h

# With logging
RUST_LOG=info ./angos -c config.toml scrub
```

---

## Scheduling

Schedule maintenance with a systemd timer (host installs) or a Kubernetes CronJob; both are shown below.

The `_catalog` listing is derived directly from stored content: a namespace appears exactly when it holds at least one revision or tag, and disappears as soon as the last one is deleted. No scrub run or namespace registration step is involved.

Blob ownership markers are kept until the client issues an explicit `DELETE /v2/<name>/blobs/<digest>` request or prune reclaims a grant whose manifest never landed; on a store that keeps [blobs in place](../reference/configuration.md#in_place_blobs), until no manifest has used the blob for `gc_window_secs`. This reflects the OCI blob lifecycle and is not a leak.

### Systemd Timer

Create `/etc/systemd/system/registry-scrub.service`:

```ini
[Unit]
Description=Registry Storage Maintenance

[Service]
Type=oneshot
ExecStart=/usr/bin/angos -c /etc/registry/config.toml scrub
ExecStart=/usr/bin/angos -c /etc/registry/config.toml prune
Environment=RUST_LOG=info
```

Create `/etc/systemd/system/registry-scrub.timer`:

```ini
[Unit]
Description=Daily registry storage maintenance

[Timer]
OnCalendar=*-*-* 03:00:00
Persistent=true

[Install]
WantedBy=timers.target
```

Enable:

```bash
systemctl enable --now registry-scrub.timer
```

### Kubernetes CronJob

```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: registry-scrub
  namespace: registry
spec:
  schedule: "0 3 * * *"
  concurrencyPolicy: Forbid
  successfulJobsHistoryLimit: 3
  failedJobsHistoryLimit: 3
  jobTemplate:
    spec:
      template:
        spec:
          containers:
            - name: scrub
              image: ghcr.io/project-angos/angos:latest
              args: ["-c", "/config/config.toml", "scrub"]
              env:
                - name: RUST_LOG
                  value: info
              volumeMounts:
                - name: config
                  mountPath: /config
                  readOnly: true
          volumes:
            - name: config
              secret:
                secretName: registry-config
          restartPolicy: OnFailure
```

Schedule `angos prune` the same way for retention enforcement and upload reclamation; see [Configure Retention Policies](configure-retention-policies.md) for a complete CronJob example.

### Docker Compose

```yaml
services:
  scrub:
    image: ghcr.io/project-angos/angos:latest
    command: ["-c", "/config/config.toml", "scrub"]
    volumes:
      - ./config:/config:ro
      - ./data:/data
    profiles:
      - maintenance
  prune:
    image: ghcr.io/project-angos/angos:latest
    command: ["-c", "/config/config.toml", "prune"]
    volumes:
      - ./config:/config:ro
      - ./data:/data
    profiles:
      - maintenance
```

Run manually:

```bash
docker compose --profile maintenance run --rm scrub
docker compose --profile maintenance run --rm prune
```

To run them periodically, drive these commands from a systemd timer on the host (see [Systemd Timer](#systemd-timer) above).

---

## Retention Policy Configuration

Define what to keep in `config.toml`:

```toml
[global]
update_pull_time = true  # Track pull times

[global.retention_policy]
rules = [
  'image.tag == "latest"',
  'image.pushed_at > now() - days(30)'
]
```

See [Configure Retention Policies](configure-retention-policies.md) for detailed options.

---

## What Gets Deleted

| Item | Condition |
|---|---|
| Tagged manifest | `prune`: doesn't match any retention rule |
| Untagged manifest | `prune`: doesn't match any retention rule |
| Blob | `scrub`: not referenced by any manifest |
| Upload | `prune`: broken session or older than the `-u` window |
| Grant-only blob | `prune`: no manifest reference, past the `-u` window, and no retention rule keeps it |
| Queued job | `scrub`: downstream or repository not configured |
| Corrupt object | `scrub`: content does not parse (job record, access entry, upload session) |
| Unrecognized key | `scrub`: quarantined to `_lost_and_found/` |
| Whole namespace | `prune`: not owned by any configured `[repository]` (revisions, tags, in-flight uploads, plus the namespace's blob-ownership grants) |

On a store that keeps [blobs in place](#on-a-store-that-keeps-blobs-in-place), the servers delete the blobs and the uploads.

### Clearing Orphan Namespaces

Orphan-namespace clearing runs on **every prune** unless `prune_orphan_namespaces = false` is set in `[global]`. When a `[repository]` is removed from configuration (or data predates it), the namespaces it held resolve to no repository, yet their manifests, tags, and blobs would linger forever. Prune removes the revisions, tags, and in-flight uploads of every such namespace and reclaims their blob bytes by revoking those blobs' ownership grants when no still-configured namespace shares them, so the blast radius is **every namespace whose owning repository is not in your config**, not just empty ones.

Safeguards apply:

- **Dry-run after config changes.** Run `angos prune --dry-run` after removing or renaming a `[repository]` and confirm the listed deletions only cover namespaces you intend to drop.
- **Byte reclaim may take a follow-up scrub.** Prune clears the namespace's links and grants; a scrub reclaims blob bytes the cascade freed, or the servers do on a store that keeps [blobs in place](#on-a-store-that-keeps-blobs-in-place).
- **Run with no writers on orphan namespaces.** A client can still push to a namespace that maps to no repository; a later prune mops up anything pushed during the clear.
- **Opt out.** With `prune_orphan_namespaces = false`, prune leaves namespaces no repository owns alone; the global retention policy still applies to their content.
- **Empty-config guard.** If no `[repository]` is configured, every namespace would be an orphan, so the clearing is skipped with a warning and nothing is deleted; an emptied config can never wipe the registry.

Cleared namespaces drop out of `_catalog` automatically, since the catalog is derived from stored content.

### Protected Items

Skipped by retention while their parent resolves, and reclaimed with it:
- Child manifests of a multi-platform index
- Referrers (signatures, SBOMs, scan reports) of a subject

This scope is retention only. Orphan-namespace clearing removes the entire orphan namespace, including index children and referrer/signature manifests.

---

## Monitoring

Every scrub run ends with a one-line summary: keys walked, repairs, quarantined keys, corrupt deletions, and per-key failures.

Check storage before and after:

```bash
# Filesystem
du -sh /data/registry

# S3
aws s3 ls s3://my-bucket --summarize --recursive
```

Count manifests per namespace of a repository (each entry carries a `manifest_count`):

```bash
curl http://localhost:8000/v2/_angos/namespaces/list?repository=<repository> | jq
```

---

## Troubleshooting

### Nothing Deleted

- Check retention policies match expected behavior
- Verify manifests aren't protected
- Use dry-run with debug logging:
  ```bash
  RUST_LOG=debug ./angos -c config.toml prune --dry-run
  RUST_LOG=debug ./angos -c config.toml scrub --dry-run
  ```

### Storage Not Reduced

- Blobs may be shared across manifests
- Run scrub after prune or a manifest deletion; it reclaims the blobs they leave unreferenced. On a store that keeps blobs in place, the servers do, [about a day later](#on-a-store-that-keeps-blobs-in-place)
- Check for incomplete uploads (`prune -u`)

### Unexpected Keys in `_lost_and_found/`

- A 1.14 scrub that runs after 1.15 moves the bodies of layer listings (`v2/layers/.../listing.json.gz`) and the chunk claims of open uploads (`_uploads/<uuid>/chunk/<offset>` and `_uploads/<uuid>/takeover/<offset>.<n>`) there. Both are harmless: 1.15 indexes the layer again when someone opens it, and the upload still finishes on either version. Delete them.
- A newer angos version may have written key shapes this scrub does not know; restore them by moving them back and re-run scrub from the matching version
- Anything else under the prefix is junk that never belonged to angos; delete it once inspected

### Concurrent Runs

- Only run one scrub instance at a time; scrub is safe alongside live traffic, but concurrent scrubs duplicate work and log noise

### S3 Errors

- Verify S3 credentials have delete permissions
- Check network connectivity
- Review S3 operation timeout settings

---

## Best Practices

1. **Always dry-run first** in production
2. **Run during low-traffic periods** to minimize impact
3. **Monitor storage trends** after scheduled runs
4. **Keep retention policies conservative** initially
5. **Re-run scrub from the same binary version as the fleet**, especially right after upgrades

## Reference

- [Configure Retention Policies](configure-retention-policies.md) - Policy syntax
- [CLI Reference](../reference/cli.md) - scrub and prune command options
