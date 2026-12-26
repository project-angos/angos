use std::cell::RefCell;
use std::fs::create_dir_all;
use std::io::{self, Cursor, Error, ErrorKind, Read, Write};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use http::{Response, StatusCode};
use http_body_util::BodyExt;
use serde::Deserialize;
use serde_json::Value;
use tar::{Builder, EntryType, Header};
use tokio::io::AsyncReadExt;
use tokio::time::advance;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use angos_cache::Config as CacheConfig;
use angos_extension_service::SecretKind::{
    self, AwsAccessKey, AwsCredentials, GitCredentials, GithubToken, GitlabToken, Kubeconfig,
    Netrc, NpmToken, PrivateKey, RegistryAuth, SlackToken, StripeKey,
};
use angos_extension_service::{
    ElfDetails, EntryKind, LayerEntriesRequest, LayerFileDetailsRequest, LayerFileRequest,
};
use angos_oci::http_range::RequestRange;
use angos_oci::request::PutManifestRequest;
use angos_oci::{Digest, MediaType, Namespace, Reference};

use crate::jobs::Queue;
use crate::jobs::store::{ClaimMode, Error as JobError, JobHandler, JobStore};
use crate::layer::handler::IndexLayerJobHandler;
use crate::layer::{
    Checkpoints, IndexAction, IndexLayerPayload, IndexLimits, Indexed, Listing, SecretScanner,
    classify, elf, extract_gzip, index_stream, mime_type, pem,
};
use crate::policy::{ImagePolicy, PolicyConfig};
use crate::registry::blob_store::BlobStore;
use crate::registry::keys::DigestExt;
use crate::registry::layers::{DECODE_STALL, MAX_DECODE_SKIP};
use crate::registry::manifest::DEFAULT_MAX_MANIFEST_SIZE_BYTES;
use crate::registry::metadata_store::MetadataStore;
use crate::registry::repository::Config;
use crate::registry::test_utils::{
    EVERY_LAYOUT, FsTestStack, RegistryTestCase, for_each_backend, fs_test_stack, fs_test_stack_in,
    repository_with_replication, seed_manifest, single_repo_resolver, upload_blob,
};
use crate::registry::{Error as RegistryError, Registry, RegistryConfig, Repository};
use crate::test_fixtures::client::test_client_config;
use crate::test_fixtures::tls;

/// No bound: the tests below exercise what indexing records, not what it refuses.
const LIMITS: IndexLimits = IndexLimits {
    max_size: u64::MAX,
    max_entries: usize::MAX,
};

/// A layer as a build produces it: directories, files, links, whiteouts and
/// a name too long for the classic header, with `padding` bytes of filler
/// first so a checkpoint lands before the interesting entries.
fn layer_tar(padding: usize) -> Vec<u8> {
    let mut builder = Builder::new(Vec::new());
    let mut add = |path: &str, kind: EntryType, data: &[u8], link: Option<&str>| {
        let mut header = Header::new_gnu();
        header.set_entry_type(kind);
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_mtime(1_700_000_000);
        header.set_uid(0);
        header.set_gid(0);
        if let Some(link) = link {
            builder
                .append_link(&mut header, path, link)
                .expect("link entry");
        } else {
            builder
                .append_data(&mut header, path, data)
                .expect("data entry");
        }
    };
    let filler: Vec<u8> = (0..padding).map(|i| b"lorem ipsum "[i % 12]).collect();
    add("./filler.bin", EntryType::Regular, &filler, None);
    add("./usr/", EntryType::Directory, &[], None);
    add("./usr/bin/", EntryType::Directory, &[], None);
    add(
        "./usr/bin/hello",
        EntryType::Regular,
        b"#!/bin/sh\necho hello\n",
        None,
    );
    add("./usr/bin/hi", EntryType::Symlink, &[], Some("hello"));
    add(
        "./usr/bin/hello-again",
        EntryType::Link,
        &[],
        Some("usr/bin/hello"),
    );
    add("./etc/.wh.motd", EntryType::Regular, &[], None);
    add("./var/cache/.wh..wh..opq", EntryType::Regular, &[], None);
    let long = format!(
        "./opt/{}/deep.txt",
        "a-rather-long-directory-name-".repeat(5)
    );
    add(&long, EntryType::Regular, b"deep", None);
    builder.into_inner().expect("tar bytes")
}

async fn put_layer(stack: &FsTestStack, compressed: Vec<u8>) -> Digest {
    let digest = Digest::sha256_of_bytes(&compressed);
    stack
        .blob_store
        .put_blob(&digest, compressed.into())
        .await
        .unwrap();
    digest
}

async fn owned_layer(stack: &FsTestStack, namespace: &Namespace, compressed: Vec<u8>) -> Digest {
    let digest = put_layer(stack, compressed).await;
    stack
        .metadata_store
        .grant(namespace, &digest)
        .await
        .unwrap();
    digest
}

fn indexer(stack: &FsTestStack) -> IndexLayerJobHandler {
    IndexLayerJobHandler::new(
        stack.blob_store.clone(),
        stack.metadata_store.clone(),
        LIMITS,
    )
}

/// The layer's stored listing, which must be one.
async fn stored_listing(stack: &FsTestStack, digest: &Digest) -> Listing {
    match stack.metadata_store.read_listing(digest).await.unwrap() {
        Some(Indexed::Listing(listing)) => listing,
        other => panic!("a listing, not {other:?}"),
    }
}

/// A registry over the `apps` repository and the job store it enqueues into.
fn apps_registry(stack: &FsTestStack) -> (Arc<Registry>, Arc<JobStore>) {
    let job_store = Arc::new(JobStore::new(
        &stack.metadata_store,
        "index-test",
        ClaimMode::Atomic,
    ));
    let registry = Registry::new(
        stack.blob_store.clone(),
        stack.metadata_store.clone(),
        single_repo_resolver("apps", repository_with_replication("apps", Vec::new())),
        RegistryConfig::new(job_store.clone()),
    );
    (registry, job_store)
}

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::new(6));
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

#[test]
fn classify_names_whiteouts_and_normalises_paths() {
    let file = EntryType::Regular;
    assert_eq!(
        classify("./usr/bin/", EntryType::Directory),
        Some(("usr/bin".to_string(), EntryKind::Dir))
    );
    assert_eq!(
        classify("etc/.wh.motd", file),
        Some(("etc/motd".to_string(), EntryKind::Whiteout))
    );
    assert_eq!(
        classify(".wh.top", file),
        Some(("top".to_string(), EntryKind::Whiteout))
    );
    assert_eq!(
        classify("var/cache/.wh..wh..opq", file),
        Some(("var/cache".to_string(), EntryKind::Opaque))
    );
    assert_eq!(classify("./", EntryType::Directory), None);
    assert_eq!(classify(".", EntryType::Directory), None);
}

#[test]
fn mime_type_trusts_magic_then_the_extension_then_the_bytes() {
    assert_eq!(
        mime_type("usr/lib/libc.so.6", b"\x7fELF\x02\x01"),
        "application/x-executable"
    );
    assert_eq!(mime_type("app/main.PY", b"import os\n"), "text/x-python");
    assert_eq!(mime_type("etc/app.json", b"{}"), "application/json");
    assert_eq!(mime_type("etc/passwd", b"root:x:0:0\n"), "text/plain");
    assert_eq!(mime_type("etc/.profile", b"export A=1\n"), "text/plain");
    assert_eq!(
        mime_type("var/lib/blob", b"\x01\x00\x02"),
        "application/octet-stream"
    );
    assert_eq!(
        mime_type("usr/bin/pip", b"#!/usr/bin/env -S python3.12 -u\n"),
        "text/x-python"
    );
    assert_eq!(
        mime_type("entrypoint", b"#!/bin/bash\r\nset -e\n"),
        "application/x-sh"
    );
    assert_eq!(mime_type("run.py", b"#!/bin/sh\n"), "text/x-python");
    assert_eq!(
        mime_type("usr/bin/awkish", b"#!/usr/bin/awk -f\n"),
        "text/plain"
    );
    assert_eq!(
        mime_type("etc/ssl/server.key.pem", b"-----BEGIN PRIVATE KEY-----\n"),
        "application/x-pem-file"
    );
    assert_eq!(
        mime_type("etc/ssl/certs/ca.crt", b"\n-----BEGIN CERTIFICATE-----\n"),
        "application/x-pem-file"
    );
    assert_eq!(mime_type("docs/README.md", b"# Title\n"), "text/markdown");
}

#[test]
fn secret_spots_keys_and_credential_files_only() {
    let found = |path: &str, head: &[u8]| scan(path, head, 8192);
    let file = |head: &[u8]| found("app/config", head);
    assert_eq!(
        file(b"-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXktdjEAAAAA\n"),
        [(PrivateKey, 1)]
    );
    assert_eq!(
        file(b"{\n  \"private_key\": \"-----BEGIN PRIVATE KEY-----\\nMIIEvQIBADANBgkq\"\n}"),
        [(PrivateKey, 2)]
    );
    assert_eq!(
        file(b"[default]\naws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCY8Hq2Lk9Tz3\n"),
        [(AwsCredentials, 2)]
    );
    // Every one, in line order.
    assert_eq!(
        file(
            b"{\n\"auths\": {\n\"a.io\": {\"auth\": \"dTpw\"},\n\"b.io\": {\"auth\": \"dTpw\"}\n}}"
        ),
        [(RegistryAuth, 3), (RegistryAuth, 4)]
    );
    assert_eq!(
        file(b"{\"auths\":{\"ghcr.io\":{\"auth\":\"dTpw\"}}}"),
        [(RegistryAuth, 1)]
    );
    let none = [
        b"-----BEGIN CERTIFICATE-----\nMIIB\n".as_slice(),
        b"    aws_secret_access_key=None,\n",
        b"aws_secret_access_key = <secret>\n",
        // Documentation showing a key's shape holds none.
        b"    \"private_key\": \"-----BEGIN EC PRIVATE KEY-----\\n<key bytes>\\n\",\n",
        // Only a key after `"private_key"` is its value.
        b"{\"pem\": \"-----BEGIN PRIVATE KEY-----\\nMIIEvQIBADANBgkq\", \"private_key\": \"\"}\n",
        b"-----BEGIN RSA PRIVATE KEY-----\n...\n-----END RSA PRIVATE KEY-----\n",
        b"{\"auths\": {}}",
        b"{\"auths\": {\"ghcr.io\": {\"auth\": \"\"}}}",
        b"  <match value=\"-----BEGIN RSA PRIVATE KEY-----\" type=\"string\"/>\n",
        b"\x1c\x04\0-----BEGIN RSA PRIVATE KEY-----\n",
    ];
    for head in none {
        assert_eq!(file(head), [], "{}", String::from_utf8_lossy(head));
    }

    // Logins documentation quotes count only in the file that holds them.
    let npmrc = b"registry=https://npm.example.com/\n//npm.example.com/:_authToken=npm_abc\n";
    assert_eq!(found("root/.npmrc", npmrc), [(NpmToken, 2)]);
    assert_eq!(found("docs/npmrc.md", npmrc), []);
    let unset = b"//npm.example.com/:_authToken=${NPM_TOKEN}\n";
    assert_eq!(found("root/.npmrc", unset), []);
    let url = b"https://ci:ghp_abc@github.com\n";
    assert_eq!(found("root/.git-credentials", url), [(GitCredentials, 1)]);
    assert_eq!(found("docs/urls.txt", url), []);
    assert_eq!(
        found("root/.git-credentials", b"https://host:8443/a@b\n"),
        []
    );
    let netrc = b"machine api.example.com\n  login ci\n  password s3cret\n";
    assert_eq!(found("root/.netrc", netrc), [(Netrc, 3)]);
    assert_eq!(found("contrib/test.netrc", netrc), []);
}

/// A file's secrets as kinds and lines, its bytes fed `chunk` at a time.
fn scan(path: &str, bytes: &[u8], chunk: usize) -> Vec<(SecretKind, usize)> {
    let mut scanner = SecretScanner::new(path);
    for part in bytes.chunks(chunk) {
        scanner.feed(part);
    }
    scanner
        .finish()
        .into_iter()
        .map(|secret| (secret.kind, secret.line))
        .collect()
}

#[test]
fn secrets_are_found_past_the_first_bytes_however_they_arrive() {
    let mut text = "# notes\n".repeat(2000).into_bytes();
    text.extend_from_slice(b"-----BEGIN OPENSSH PRIVATE KEY-----\r\nb3BlbnNzaC1rZXktdjEAAAAA\r\n");
    for chunk in [1, 7, 8192] {
        assert_eq!(scan("app/key", &text, chunk), [(PrivateKey, 2001)]);
    }
    // A NUL past the first 8 KiB leaves a text file text; one before makes it binary.
    let mut late = text.clone();
    late.insert(9000, 0);
    assert_eq!(scan("app/key", &late, 4096), [(PrivateKey, 2001)]);
    let mut early = text;
    early.insert(100, 0);
    assert_eq!(scan("app/key", &early, 4096), []);
}

#[test]
fn a_file_records_its_first_hundred_secrets() {
    let text = format!("aws_secret_access_key = {}\n", "A1b2".repeat(10)).repeat(150);
    let found = scan("root/.aws/credentials", text.as_bytes(), 8192);
    assert_eq!(found.len(), 100);
    assert_eq!(found.last(), Some(&(AwsCredentials, 100)));
}

#[test]
fn service_tokens_count_when_they_look_random() {
    // Assembled here, so nothing token-shaped is committed.
    let random = "q7Rk2Vx9LmP4sT8wZc3Nf6Hj1Bd5Gy0Ea2Ku";
    let env = [
        format!("GITHUB_TOKEN=ghp_{random}"),
        format!("export GH=github_pat_{random}_{random}"),
        format!("gitlab: glpat-{}", &random[..20]),
        format!("slack = \"xoxb-1234567890-{}\"", &random[..24]),
        format!("STRIPE=sk_live_{}", &random[..24]),
        format!("AWS_ACCESS_KEY_ID=AKIA{}", "Z7QXK2MPL4RB9TNC"),
        // Documentation's placeholders, and a prefix inside a longer word.
        format!("GITHUB_TOKEN=ghp_{}", "x".repeat(36)),
        format!("aws_access_key_id = AKIA{}", "IOSFODNN7EXAMPLE"),
        "aws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
        format!("not_ghp_{random}"),
    ]
    .join("\n");
    assert_eq!(
        scan("app/.env", env.as_bytes(), 8192),
        [
            (GithubToken, 1),
            (GithubToken, 2),
            (GitlabToken, 3),
            (SlackToken, 4),
            (StripeKey, 5),
            (AwsAccessKey, 6)
        ]
    );

    let kubeconfig = format!(
        "users:\n- name: ci\n  user:\n    client-key-data: {}\n    token: {random}\n",
        "LS0tLS1CRUdJTiBSU0EgUFJJVkFURSBLRVkt"
    );
    assert_eq!(
        scan("root/.kube/config", kubeconfig.as_bytes(), 8192),
        [(Kubeconfig, 4), (Kubeconfig, 5)]
    );
    // A bearer token counts only in a kubeconfig, and a redacted key nowhere.
    assert_eq!(
        scan("ci/workflow.yaml", kubeconfig.as_bytes(), 8192),
        [(Kubeconfig, 4)]
    );
    let redacted = b"    client-key-data: DATA+OMITTED\n    token: REDACTED\n";
    assert_eq!(scan("root/.kube/config", redacted, 8192), []);
}

#[test]
fn capabilities_come_from_the_security_xattr() {
    // Revision 2, effective: cap_net_raw, bit 13, and cap_bpf, bit 39.
    let mut value = 0x0200_0001u32.to_le_bytes().to_vec();
    for word in [1u32 << 13, 0, 1 << 7, 0] {
        value.extend(word.to_le_bytes());
    }
    let mut builder = Builder::new(Vec::new());
    builder
        .append_pax_extensions([("SCHILY.xattr.security.capability", value.as_slice())])
        .unwrap();
    for path in ["usr/bin/ping", "usr/bin/true"] {
        let mut header = Header::new_gnu();
        header.set_size(4);
        header.set_mode(0o755);
        header.set_uid(0);
        header.set_gid(0);
        builder
            .append_data(&mut header, path, b"\x7fELF".as_slice())
            .unwrap();
    }
    let (_, entries) = index_stream(
        Cursor::new(builder.into_inner().unwrap()),
        LIMITS,
        |_, _| Ok(()),
    )
    .unwrap();
    assert_eq!(entries[0].capabilities, ["cap_net_raw", "cap_bpf"]);
    assert!(
        entries[1].capabilities.is_empty(),
        "{:?}",
        entries[1].capabilities
    );
}

/// The listing carries every entry, sorted by path, with its kind and offset,
/// the checkpoints let a file past the first megabytes be read without
/// decoding them again, and a plain tar lists the same with no checkpoints.
#[test]
fn indexes_a_gzipped_layer_and_extracts_a_file_from_a_checkpoint() {
    let tar = layer_tar(6 * 1024 * 1024);
    let compressed = gzip(&tar);
    let mut chunks = Vec::new();
    let (listing, entries) = index_stream(Cursor::new(&compressed), LIMITS, |_, chunk| {
        chunks.push(chunk);
        Ok(())
    })
    .unwrap();
    assert!(listing.compressed);
    assert_eq!(listing.uncompressed_size, tar.len() as u64);
    assert_eq!(listing.chunks, ["etc/motd"]);
    let kinds: Vec<(&str, EntryKind)> = entries
        .iter()
        .map(|entry| (entry.path.as_str(), entry.kind))
        .collect();
    assert!(
        kinds[2].0.starts_with("opt/") && kinds[2].0.ends_with("/deep.txt"),
        "long names survive: {}",
        kinds[2].0
    );
    assert_eq!(
        [&kinds[..2], &kinds[3..]].concat(),
        [
            ("etc/motd", EntryKind::Whiteout),
            ("filler.bin", EntryKind::File),
            ("usr", EntryKind::Dir),
            ("usr/bin", EntryKind::Dir),
            ("usr/bin/hello", EntryKind::File),
            ("usr/bin/hello-again", EntryKind::Hardlink),
            ("usr/bin/hi", EntryKind::Symlink),
            ("var/cache", EntryKind::Opaque),
        ]
    );
    let hello = &entries[5];
    assert_eq!(hello.size, 21);
    assert_eq!(hello.mode, 0o644);
    assert_eq!(
        &tar[usize::try_from(hello.offset).unwrap()..usize::try_from(hello.offset).unwrap() + 21],
        b"#!/bin/sh\necho hello\n"
    );
    assert_eq!(entries[6].link.as_deref(), Some("usr/bin/hello"));
    assert_eq!(entries[7].link.as_deref(), Some("hello"));
    let content = hello.content.as_ref().expect("a file carries its content");
    assert_eq!(
        content.sha256,
        "bfdeaeb08cffb6a36438bcd12dda25417e3cdd36f1e7e482a2849d539225288b"
    );
    assert_eq!(
        content.sha512,
        "21c8b1b3d6bb72ee5a2025efa2a9eab0e18f79bc346e30f269b474b9865edf2c53cb02538027314d4511bc21ef7f4dd46296c8dd7f885a97afe4420dac62cca4"
    );
    assert_eq!(content.mime_type, "application/x-sh");
    assert!(
        entries
            .iter()
            .filter(|entry| entry.kind != EntryKind::File)
            .all(|entry| entry.content.is_none()),
        "only files carry content"
    );

    let chunk = listing
        .checkpoint_chunk(hello.offset)
        .expect("6 MiB of filler must produce a checkpoint before the file");
    let stored = Checkpoints::from_inflater(chunks.swap_remove(chunk));
    let checkpoint = stored
        .before(hello.offset)
        .expect("a checkpoint before the file");
    assert!(
        checkpoint.out_offset > 1024 * 1024,
        "the checkpoint sits past the filler's start"
    );
    let mut out = Vec::new();
    extract_gzip(
        Cursor::new(&compressed[usize::try_from(checkpoint.in_offset).unwrap()..]),
        Some(&checkpoint),
        hello.offset,
        hello.size,
        |chunk| {
            out.extend_from_slice(chunk);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(out, b"#!/bin/sh\necho hello\n");

    let (plain, plain_entries) = index_stream(Cursor::new(&tar), LIMITS, |_, _| {
        Err(Error::other("a plain tar has no checkpoints"))
    })
    .unwrap();
    assert!(!plain.compressed);
    assert!(plain.checkpoints.is_empty(), "{:?}", plain.checkpoints);
    assert_eq!(plain_entries, entries);
}

/// A read resumes from the chunk holding the last checkpoint at or before it,
/// and before the first one from the stream start; a path is looked up in the
/// chunk of entries whose range holds it.
#[test]
fn a_read_finds_the_chunk_holding_it() {
    let listing = Listing {
        version: 0,
        compressed: true,
        uncompressed_size: 0,
        chunks: vec!["bin".to_string(), "usr/lib".to_string()],
        checkpoints: vec![4, 132, 260],
    };
    let checkpoints: Vec<Option<usize>> = [0, 4, 131, 132, 1000]
        .into_iter()
        .map(|offset| listing.checkpoint_chunk(offset))
        .collect();
    assert_eq!(checkpoints, [None, Some(0), Some(0), Some(1), Some(2)]);
    let entries: Vec<Option<usize>> = ["app", "bin", "usr", "usr/lib", "var"]
        .into_iter()
        .map(|path| listing.entry_chunk(path))
        .collect();
    assert_eq!(entries, [None, Some(0), Some(0), Some(1), Some(1)]);
}

/// A layer past its size or entry count is refused, and so is a long name the
/// tar reader would load whole ahead of its entry, however large the limits,
/// or a path or link name past `PATH_MAX`.
#[test]
fn indexing_refuses_a_layer_past_its_limits() {
    let refused = |tar: &[u8], limits| {
        index_stream(Cursor::new(tar), limits, |_, _| Ok(()))
            .map(|_| ())
            .map_err(|e| e.kind())
            == Err(ErrorKind::FileTooLarge)
    };
    let tar = gzip(&layer_tar(1024 * 1024));
    let small = IndexLimits {
        max_size: 64 * 1024,
        ..LIMITS
    };
    let few = IndexLimits {
        max_entries: 1,
        ..LIMITS
    };
    assert!(refused(&tar, small));
    assert!(refused(&tar, few));

    let mut builder = Builder::new(Vec::new());
    let mut long_name = Header::new_gnu();
    long_name.set_entry_type(EntryType::GNULongName);
    long_name.set_size(2 * 1024 * 1024);
    long_name.set_cksum();
    builder
        .append(&long_name, io::repeat(b'a').take(2 * 1024 * 1024))
        .unwrap();
    builder
        .append_data(&mut Header::new_gnu(), "file", io::empty())
        .unwrap();
    assert!(refused(&builder.into_inner().unwrap(), LIMITS));

    let name = "a".repeat(4097);
    let header = |kind: EntryType| {
        let mut header = Header::new_gnu();
        header.set_entry_type(kind);
        header.set_size(0);
        header.set_mode(0o644);
        header.set_uid(0);
        header.set_gid(0);
        header.set_mtime(0);
        header
    };
    let mut builder = Builder::new(Vec::new());
    builder
        .append_data(&mut header(EntryType::Regular), &name, io::empty())
        .unwrap();
    assert!(refused(&builder.into_inner().unwrap(), LIMITS));
    let mut builder = Builder::new(Vec::new());
    builder
        .append_link(&mut header(EntryType::Symlink), "link", &name)
        .unwrap();
    assert!(refused(&builder.into_inner().unwrap(), LIMITS));
}

/// The job stores the listing and its checkpoints by the layer digest, and a
/// second run finds them and does nothing.
#[tokio::test]
async fn the_job_indexes_a_stored_layer_once() {
    let stack = fs_test_stack();
    let digest = put_layer(&stack, gzip(&layer_tar(16))).await;
    let handler = indexer(&stack);
    handler.index(&digest, false).await.unwrap();
    let listing = stored_listing(&stack, &digest).await;
    assert_eq!(listing.chunks.len(), 1);
    let entries = stack.metadata_store.read_entries(&digest, 0).await.unwrap();
    assert_eq!(entries.len(), 9);
    handler.index(&digest, false).await.unwrap();

    let gone = Digest::sha256_of_bytes(b"never stored");
    handler.index(&gone, false).await.unwrap();
    assert!(
        stack
            .metadata_store
            .read_listing(&gone)
            .await
            .unwrap()
            .is_none()
    );
}

/// What 1.14, whose own listings are of version 4, makes of the listing key.
#[derive(Deserialize)]
struct FormerListing {
    #[serde(default)]
    version: u32,
    #[serde(rename = "compressed")]
    _compressed: bool,
    #[serde(rename = "uncompressed_size")]
    _uncompressed_size: u64,
    chunks: Vec<String>,
    #[serde(default)]
    checkpoints: Vec<u64>,
}

/// Bytes indexing cannot walk are refused for good: the job fails terminally,
/// the entries endpoint answers why instead of enqueueing it again, and only a
/// forced walk, here under larger limits, tries the layer again.
#[tokio::test]
async fn a_layer_indexing_cannot_walk_is_refused_until_forced() {
    let stack = fs_test_stack();
    let namespace = Namespace::try_new("apps/web").unwrap();
    let config = owned_layer(&stack, &namespace, br#"{"os":"linux"}"#.to_vec()).await;
    let error = indexer(&stack).index(&config, false).await.unwrap_err();
    assert!(matches!(error, JobError::Terminal(_)), "{error}");

    let (registry, job_store) = apps_registry(&stack);
    let Err(error) = registry
        .handle_list_layer_entries(LayerEntriesRequest {
            namespace: namespace.clone(),
            digest: config.clone(),
            gzip: false,
            if_none_match: Vec::new(),
        })
        .await
    else {
        panic!("a refusal");
    };
    assert!(matches!(error, RegistryError::Unindexable(_)), "{error}");
    assert_eq!(job_store.count_pending(Queue::Index, 0).await.unwrap(), 0);

    // 1.14, which knows no refusal, must find an older listing it can parse: it
    // fails every request for the layer otherwise.
    let (store, key) = (
        stack.metadata_store.object_store(),
        config.layer_listing_path(),
    );
    let former: FormerListing = serde_json::from_slice(&store.get(&key).await.unwrap()).unwrap();
    assert!(former.version < 4 && former.chunks.is_empty() && former.checkpoints.is_empty());
    // What this version wrote before stays a refusal.
    let older = Bytes::from_static(br#"{"reason":"not a tar stream"}"#);
    store.put(&key, older).await.unwrap();
    let listed = stack.metadata_store.read_listing(&config).await.unwrap();
    assert!(
        matches!(&listed, Some(Indexed::Unindexable { reason, .. }) if reason == "not a tar stream"),
        "{listed:?}"
    );

    let layer = owned_layer(&stack, &namespace, gzip(&layer_tar(16))).await;
    let few = IndexLayerJobHandler::new(
        stack.blob_store.clone(),
        stack.metadata_store.clone(),
        IndexLimits {
            max_entries: 1,
            ..LIMITS
        },
    );
    let error = few.index(&layer, false).await.unwrap_err();
    assert!(matches!(error, JobError::Terminal(_)), "{error}");
    let handler = indexer(&stack);
    handler.index(&layer, false).await.unwrap();
    assert!(matches!(
        stack.metadata_store.read_listing(&layer).await.unwrap(),
        Some(Indexed::Unindexable { .. })
    ));
    handler.index(&layer, true).await.unwrap();
    assert_eq!(stored_listing(&stack, &layer).await.chunks.len(), 1);
}

/// A read that storage fails is retried, and leaves no refusal behind.
#[tokio::test]
async fn a_storage_failure_while_indexing_is_retried() {
    let stack = fs_test_stack();
    let digest = Digest::sha256_of_bytes(b"unreadable");
    // A directory where the bytes belong opens, then fails every read.
    let data = stack.dir.path().join("blob").join(digest.blob_path());
    create_dir_all(data.join("entry")).unwrap();
    let error = indexer(&stack).index(&digest, false).await.unwrap_err();
    assert!(matches!(error, JobError::Execution(_)), "{error}");
    assert!(
        stack
            .metadata_store
            .read_listing(&digest)
            .await
            .unwrap()
            .is_none()
    );
}

/// The entries endpoint answers 202 and enqueues the job for a layer the
/// namespace owns, then the listing once it ran; the file endpoint streams a
/// file, follows a hard link, and refuses what is not a file.
#[tokio::test]
async fn the_endpoints_index_on_demand_and_serve_a_file() {
    for layout in EVERY_LAYOUT {
        check_the_endpoints(fs_test_stack_in(*layout).await).await;
    }
}

async fn check_the_endpoints(stack: FsTestStack) {
    let namespace = Namespace::try_new("apps/web").unwrap();
    let layer = gzip(&layer_tar(16));
    let (registry, job_store) = apps_registry(&stack);
    let elsewhere = Namespace::try_new("apps/other").unwrap();
    let digest = upload_blob(&registry, &elsewhere, &layer).await;
    let entries = |namespace: &Namespace| {
        registry.handle_list_layer_entries(LayerEntriesRequest {
            namespace: namespace.clone(),
            digest: digest.clone(),
            gzip: false,
            if_none_match: Vec::new(),
        })
    };

    // Not owned: as unknown as the blob would be.
    assert!(entries(&namespace).await.is_err());
    upload_blob(&registry, &namespace, &layer).await;

    let response = entries(&namespace)
        .await
        .unwrap()
        .into_response(registry.blob_stream_frame_size())
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(job_store.count_pending(Queue::Index, 0).await.unwrap(), 1);
    indexer(&stack).index(&digest, false).await.unwrap();
    let response = entries(&namespace)
        .await
        .unwrap()
        .into_response(registry.blob_stream_frame_size())
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let listing: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(listing["entries"].as_array().map(Vec::len), Some(9));
    assert_eq!(listing["refreshing"], false);

    let file = |path: &str| {
        registry.handle_get_layer_file(LayerFileRequest {
            namespace: namespace.clone(),
            digest: digest.clone(),
            path: path.to_string(),
            download: true,
            range: None,
        })
    };
    let response = file("usr/bin/hello")
        .await
        .unwrap()
        .into_response(registry.blob_stream_frame_size())
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-disposition"],
        "attachment; filename=\"hello\""
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"#!/bin/sh\necho hello\n");

    let body = file("usr/bin/hello-again")
        .await
        .unwrap()
        .into_response(registry.blob_stream_frame_size())
        .unwrap()
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(
        &body[..],
        b"#!/bin/sh\necho hello\n",
        "a hard link serves its target"
    );
    assert!(
        file("usr/bin/hi").await.is_err(),
        "a symlink has no bytes of its own"
    );
    assert!(file("nope").await.is_err());
}

/// The entries endpoint serves the body indexing stored, reading no chunk,
/// and answers a client holding its entity tag with 304.
#[tokio::test]
async fn the_listing_is_served_as_indexing_stored_it() {
    for_each_backend(async |case: &dyn RegistryTestCase| {
        let namespace = Namespace::try_new("test-repo").unwrap();
        let layer = gzip(&layer_tar(16));
        let digest = Digest::sha256_of_bytes(&layer);
        let metadata_store = case.metadata_store();
        case.blob_store()
            .put_blob(&digest, layer.into())
            .await
            .unwrap();
        metadata_store.grant(&namespace, &digest).await.unwrap();
        IndexLayerJobHandler::new(case.blob_store(), metadata_store.clone(), LIMITS)
            .index(&digest, false)
            .await
            .unwrap();
        metadata_store
            .object_store()
            .delete(&digest.layer_entries_chunk_path(0))
            .await
            .unwrap();

        let registry = case.registry();
        let entries = |if_none_match: Vec<String>| {
            registry.handle_list_layer_entries(LayerEntriesRequest {
                namespace: namespace.clone(),
                digest: digest.clone(),
                gzip: true,
                if_none_match,
            })
        };
        let response = entries(Vec::new())
            .await
            .unwrap()
            .into_response(registry.blob_stream_frame_size())
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["content-encoding"], "gzip");
        let etag = response.headers()["etag"].to_str().unwrap().to_string();
        let zipped = response.into_body().collect().await.unwrap().to_bytes();
        let mut json = Vec::new();
        GzDecoder::new(&zipped[..]).read_to_end(&mut json).unwrap();
        let served: Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(served["entries"].as_array().map(Vec::len), Some(9));

        let tag = etag.strip_prefix("W/").unwrap_or(&etag).to_string();
        let response = entries(vec![tag])
            .await
            .unwrap()
            .into_response(registry.blob_stream_frame_size())
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(response.headers()["etag"], etag.as_str());
    })
    .await;
}

/// A scrub of 1.14 moves the body away, which it does not know. The chunks still
/// have it all, and a job stores the body again.
#[tokio::test]
async fn a_listing_without_its_body_is_served_and_made_again() {
    let stack = fs_test_stack();
    let namespace = Namespace::try_new("apps/web").unwrap();
    let digest = owned_layer(&stack, &namespace, gzip(&layer_tar(16))).await;
    let handler = indexer(&stack);
    handler.index(&digest, /* force= */ false).await.unwrap();
    let body = digest.layer_listing_body_path();
    let store = stack.metadata_store.object_store();
    let (registry, job_store) = apps_registry(&stack);
    let entries = async |gzip: bool, if_none_match: Vec<String>| {
        let response = registry
            .handle_list_layer_entries(LayerEntriesRequest {
                namespace: namespace.clone(),
                digest: digest.clone(),
                gzip,
                if_none_match,
            })
            .await
            .unwrap();
        response
            .into_response(registry.blob_stream_frame_size())
            .unwrap()
    };
    let tag = |response: &Response<_>| {
        let tag = response.headers()["etag"].to_str().unwrap();
        tag.strip_prefix("W/").unwrap().to_string()
    };
    let whole = tag(&entries(/* gzip= */ false, Vec::new()).await);

    for gzip in [false, true] {
        store.delete(&body).await.unwrap();
        // Whoever has the whole listing needs no other.
        let response = entries(gzip, vec![whole.clone()]).await;
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(job_store.count_pending(Queue::Index, 0).await.unwrap(), 0);

        let response = entries(gzip, Vec::new()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let partial = tag(&response);
        assert_ne!(partial, whole, "the next one must replace it");
        let mut served = response.into_body().collect().await.unwrap().to_bytes();
        if gzip {
            let mut json = Vec::new();
            GzDecoder::new(&served[..]).read_to_end(&mut json).unwrap();
            served = json.into();
        }
        let served: Value = serde_json::from_slice(&served).unwrap();
        assert_eq!(served["entries"].as_array().map(Vec::len), Some(9));
        assert_eq!(served["refreshing"], true);
        let response = entries(gzip, vec![partial.clone()]).await;
        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);

        let claimed = job_store.claim_one(Queue::Index).await.unwrap().claimed;
        let job = claimed.expect("a job stores the body again");
        handler.execute(&job.envelope).await.unwrap();
        job_store.complete(job).await.unwrap();
        assert!(store.exists(&body).await.unwrap());
        let response = entries(gzip, vec![partial]).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(tag(&response), whole);
    }
}

/// A listing an older version wrote, its files without contents, is served as
/// it is while a job walks the layer again and fills them in.
#[tokio::test]
async fn an_older_listing_is_served_and_walked_again() {
    let stack = fs_test_stack();
    let namespace = Namespace::try_new("apps/web").unwrap();
    let digest = owned_layer(&stack, &namespace, gzip(&layer_tar(16))).await;
    let handler = indexer(&stack);
    handler.index(&digest, false).await.unwrap();
    let mut listing = stored_listing(&stack, &digest).await;
    listing.version = 0;
    let mut entries = stack.metadata_store.read_entries(&digest, 0).await.unwrap();
    for entry in &mut entries {
        entry.content = None;
    }
    stack
        .metadata_store
        .put_entries(&digest, 0, &entries)
        .await
        .unwrap();
    stack
        .metadata_store
        .put_listing(&digest, &Indexed::Listing(listing))
        .await
        .unwrap();

    let (registry, job_store) = apps_registry(&stack);
    let response = registry
        .handle_list_layer_entries(LayerEntriesRequest {
            namespace,
            digest: digest.clone(),
            gzip: true,
            if_none_match: Vec::new(),
        })
        .await
        .unwrap()
        .into_response(registry.blob_stream_frame_size())
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-encoding"], "gzip");
    let zipped = response.into_body().collect().await.unwrap().to_bytes();
    let mut json = Vec::new();
    GzDecoder::new(&zipped[..]).read_to_end(&mut json).unwrap();
    let served: Value = serde_json::from_slice(&json).unwrap();
    let served_entries = served["entries"].as_array().expect("entries");
    assert_eq!(served_entries.len(), 9);
    assert!(
        served_entries
            .iter()
            .all(|entry| entry["content"].is_null()),
        "the outdated listing, served as it is"
    );
    assert_eq!(served["refreshing"], true);

    let claimed = job_store
        .claim_one(Queue::Index)
        .await
        .unwrap()
        .claimed
        .expect("a job walks the layer again");
    let payload: IndexLayerPayload = serde_json::from_value(claimed.envelope.payload).unwrap();
    // No need to force it: the outdated listing counts as none.
    handler.index(&digest, payload.force).await.unwrap();
    let entries = stack.metadata_store.read_entries(&digest, 0).await.unwrap();
    assert!(
        entries
            .iter()
            .filter(|entry| entry.kind == EntryKind::File)
            .all(|entry| entry.content.is_some())
    );
}

/// A `Range` gets the part of the file it names, decoded from the checkpoint
/// before it, sandboxed like the whole file; one past its end is refused.
#[tokio::test]
async fn the_file_endpoint_serves_a_range() {
    let stack = fs_test_stack();
    let namespace = Namespace::try_new("apps/web").unwrap();
    let digest = owned_layer(&stack, &namespace, gzip(&layer_tar(6 * 1024 * 1024))).await;
    indexer(&stack).index(&digest, false).await.unwrap();
    // Without its chunk the read would still succeed, decoding from the start.
    assert!(
        stack
            .metadata_store
            .object_store()
            .exists(&digest.layer_checkpoints_path(0))
            .await
            .unwrap()
    );
    let (registry, _) = apps_registry(&stack);
    let file = |range: &str| {
        registry.handle_get_layer_file(LayerFileRequest {
            namespace: namespace.clone(),
            digest: digest.clone(),
            path: "usr/bin/hello".to_string(),
            download: false,
            range: RequestRange::parse(range).unwrap(),
        })
    };

    let response = file("bytes=10-13")
        .await
        .unwrap()
        .into_response(registry.blob_stream_frame_size())
        .unwrap();
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(response.headers()["content-range"], "bytes 10-13/21");
    assert_eq!(response.headers()["content-security-policy"], "sandbox");
    assert_eq!(response.headers()["x-content-type-options"], "nosniff");
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"echo");
    let body = file("bytes=-6")
        .await
        .unwrap()
        .into_response(registry.blob_stream_frame_size())
        .unwrap()
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(&body[..], b"hello\n");
    assert!(matches!(
        file("bytes=21-").await,
        Err(RegistryError::RangeNotSatisfiable)
    ));
}

/// The UI admits scripts from its own origin, so a file listed as JavaScript
/// is served as plain text, which a browser refuses to run.
#[tokio::test]
async fn the_file_endpoint_serves_a_script_as_text() {
    let stack = fs_test_stack();
    let namespace = Namespace::try_new("apps/web").unwrap();
    let digest = owned_layer(&stack, &namespace, gzip(&layer_tar(16))).await;
    indexer(&stack).index(&digest, false).await.unwrap();
    let mut entries = stack.metadata_store.read_entries(&digest, 0).await.unwrap();
    for entry in &mut entries {
        if let Some(content) = &mut entry.content {
            content.mime_type = "text/javascript".to_string();
        }
    }
    stack
        .metadata_store
        .put_entries(&digest, 0, &entries)
        .await
        .unwrap();
    let (registry, _) = apps_registry(&stack);
    let file = registry
        .handle_get_layer_file(LayerFileRequest {
            namespace,
            digest,
            path: "usr/bin/hello".to_string(),
            download: false,
            range: None,
        })
        .await
        .unwrap();
    assert_eq!(file.content_type, "text/plain");
}

/// A deflate block has no length limit and checkpoints sit between blocks, so
/// a file listed far past the nearest one is refused rather than decoded to.
#[tokio::test]
async fn a_file_far_past_its_checkpoint_is_refused() {
    let stack = fs_test_stack();
    let namespace = Namespace::try_new("apps/web").unwrap();
    let digest = owned_layer(&stack, &namespace, gzip(&layer_tar(16))).await;
    indexer(&stack).index(&digest, false).await.unwrap();
    // The listing of a layer whose first 64 MiB deflate as one block.
    let mut entries = stack.metadata_store.read_entries(&digest, 0).await.unwrap();
    for entry in &mut entries {
        entry.offset += MAX_DECODE_SKIP;
    }
    stack
        .metadata_store
        .put_entries(&digest, 0, &entries)
        .await
        .unwrap();
    let (registry, _) = apps_registry(&stack);
    let file = registry
        .handle_get_layer_file(LayerFileRequest {
            namespace,
            digest,
            path: "usr/bin/hello".to_string(),
            download: false,
            range: None,
        })
        .await;
    assert!(matches!(file, Err(RegistryError::Unindexable(_))));
}

/// A client that stops reading a file of a gzipped layer frees the blocking
/// thread decoding it once the stall timeout passes, its body cut short.
#[tokio::test(start_paused = true)]
async fn a_stalled_reader_gives_its_decode_up() {
    let stack = fs_test_stack();
    let namespace = Namespace::try_new("apps/web").unwrap();
    let size = 1024 * 1024;
    let digest = owned_layer(&stack, &namespace, gzip(&layer_tar(size))).await;
    indexer(&stack).index(&digest, false).await.unwrap();
    let (registry, _) = apps_registry(&stack);
    let mut file = registry
        .handle_get_layer_file(LayerFileRequest {
            namespace,
            digest,
            path: "filler.bin".to_string(),
            download: false,
            range: None,
        })
        .await
        .unwrap();
    // Real time for the decode to fill its channel, then the clock past the
    // stall, for the chunk it waits to send and for the error after it.
    for _ in 0..10 {
        thread::sleep(Duration::from_millis(20));
        advance(DECODE_STALL).await;
    }
    let mut body = Vec::new();
    let _ = file.reader.read_to_end(&mut body).await;
    assert!(body.len() < size, "{} of {size} bytes", body.len());
}

/// A layer of more entries than one chunk holds finds each file, and a hard
/// link's target, in the chunk its path falls in.
#[tokio::test]
async fn a_file_is_found_across_entry_chunks() {
    let stack = fs_test_stack();
    let namespace = Namespace::try_new("apps/web").unwrap();
    let mut builder = Builder::new(Vec::new());
    for index in 0..5000 {
        let body = format!("file {index}\n");
        let mut header = Header::new_gnu();
        header.set_size(body.len() as u64);
        header.set_mode(0o644);
        header.set_uid(0);
        header.set_gid(0);
        header.set_mtime(0);
        builder
            .append_data(&mut header, format!("data/{index:05}"), body.as_bytes())
            .unwrap();
    }
    // Sorting first, in the first chunk, to a file in the last one.
    let mut link = Header::new_gnu();
    link.set_entry_type(EntryType::Link);
    link.set_size(0);
    link.set_mode(0o644);
    link.set_uid(0);
    link.set_gid(0);
    link.set_mtime(0);
    builder
        .append_link(&mut link, "a-link", "data/04999")
        .unwrap();
    let digest = owned_layer(&stack, &namespace, gzip(&builder.into_inner().unwrap())).await;
    indexer(&stack).index(&digest, false).await.unwrap();
    let listing = stored_listing(&stack, &digest).await;
    assert_eq!(listing.chunks.len(), 3);
    let (registry, _) = apps_registry(&stack);

    for (path, expected) in [
        ("data/00000", "file 0\n"),
        ("data/02048", "file 2048\n"),
        ("data/04999", "file 4999\n"),
        ("a-link", "file 4999\n"),
    ] {
        let body = registry
            .handle_get_layer_file(LayerFileRequest {
                namespace: namespace.clone(),
                digest: digest.clone(),
                path: path.to_string(),
                download: false,
                range: None,
            })
            .await
            .unwrap()
            .into_response(registry.blob_stream_frame_size())
            .unwrap()
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(&body[..], expected.as_bytes(), "{path}");
    }
}

/// A 64-bit x86-64 PIE, `size` bytes long, its dynamic section at
/// `dynamic_at` and the names that points at 1 KiB further.
fn elf_binary(size: usize, dynamic_at: usize) -> Vec<u8> {
    const BASE: u64 = 0x10000;
    let strings_at = dynamic_at + 1024;
    let interpreter = b"/lib/ld-musl-x86_64.so.1\0";
    let note = b"\x04\0\0\0\x04\0\0\0\x03\0\0\0GNU\0\xde\xad\xbe\xef";
    let mut elf = vec![0; size];
    let mut put = |at: usize, bytes: &[u8]| elf[at..at + bytes.len()].copy_from_slice(bytes);
    put(0, b"\x7fELF\x02\x01\x01");
    put(16, &3u16.to_le_bytes());
    put(18, &62u16.to_le_bytes());
    put(24, &0x1040u64.to_le_bytes());
    put(32, &64u64.to_le_bytes());
    put(54, &56u16.to_le_bytes());
    put(56, &6u16.to_le_bytes());
    // EntryKind, flags, offset and size; each loads at `BASE` past its offset.
    let segments = [
        (3u32, 4u32, 512, interpreter.len()),
        (4, 4, 600, note.len()),
        (1, 5, 0, size),
        (2, 6, dynamic_at, 112),
        (0x6474_e551, 6, 0, 0),
        (0x6474_e552, 4, dynamic_at, 112),
    ];
    for (index, (kind, flags, offset, length)) in segments.into_iter().enumerate() {
        let at = 64 + index * 56;
        put(at, &kind.to_le_bytes());
        put(at + 4, &flags.to_le_bytes());
        put(at + 8, &(offset as u64).to_le_bytes());
        put(at + 16, &(BASE + offset as u64).to_le_bytes());
        put(at + 32, &(length as u64).to_le_bytes());
    }
    put(512, interpreter);
    put(600, note);
    let dynamic = [
        (1u64, 1u64),
        (1, 23),
        (14, 33),
        (5, BASE + strings_at as u64),
        (10, 64),
        (30, 8),
        (0, 0),
    ];
    for (index, (tag, value)) in dynamic.into_iter().enumerate() {
        put(dynamic_at + index * 16, &tag.to_le_bytes());
        put(dynamic_at + index * 16 + 8, &value.to_le_bytes());
    }
    put(
        strings_at,
        b"\0libc.musl-x86_64.so.1\0libz.so.1\0libapp.so\0",
    );
    elf
}

fn demo_elf_details() -> ElfDetails {
    ElfDetails {
        kind: "PIE executable".to_string(),
        machine: "x86-64".to_string(),
        bits: 64,
        endian: "little".to_string(),
        entry: "0x1040".to_string(),
        interpreter: Some("/lib/ld-musl-x86_64.so.1".to_string()),
        dynamic: true,
        needed: vec!["libc.musl-x86_64.so.1".to_string(), "libz.so.1".to_string()],
        soname: Some("libapp.so".to_string()),
        build_id: Some("deadbeef".to_string()),
        relro: "full".to_string(),
        executable_stack: false,
    }
}

/// Past the head, only the dynamic section and the stretch of the string
/// table holding the names are read.
#[tokio::test]
async fn describe_reads_an_elf_binary_past_its_head() {
    let binary = elf_binary(4096, 2048);
    let reads = RefCell::new(Vec::new());
    let details = elf::describe(&binary[..1024], |offset, length| {
        reads.borrow_mut().push((offset, length));
        let range = usize::try_from(offset).unwrap()..usize::try_from(offset + length).unwrap();
        let bytes = binary[range].to_vec();
        async move { Ok::<_, ()>(bytes) }
    })
    .await
    .unwrap();
    assert_eq!(details, Some(demo_elf_details()));
    assert_eq!(*reads.borrow(), [(2048, 112), (3073, 63)]);

    let none = elf::describe(b"#!/bin/sh\n", |_, _| async { Ok::<_, ()>(Vec::new()) }).await;
    assert_eq!(none, Ok(None));
}

/// A forged table repeating every segment a detail is read from costs one
/// read for the loader, one for the dynamic section and four for notes, not
/// one per entry.
#[tokio::test]
async fn describe_reads_a_bounded_number_of_segments() {
    let count = 900;
    let mut head = vec![0; 64 + 56 * count];
    head[..7].copy_from_slice(b"\x7fELF\x02\x01\x01");
    head[32..40].copy_from_slice(&64u64.to_le_bytes());
    head[54..56].copy_from_slice(&56u16.to_le_bytes());
    head[56..58].copy_from_slice(&u16::try_from(count).unwrap().to_le_bytes());
    for index in 0..count {
        let at = 64 + index * 56;
        let kind = [3u32, 4, 2][index % 3];
        head[at..at + 4].copy_from_slice(&kind.to_le_bytes());
        head[at + 8..at + 16].copy_from_slice(&(1u64 << 30).to_le_bytes());
        head[at + 32..at + 40].copy_from_slice(&16u64.to_le_bytes());
    }
    let reads = RefCell::new(0);
    let details = elf::describe(&head, |_, length| {
        *reads.borrow_mut() += 1;
        async move { Ok::<_, ()>(vec![0; usize::try_from(length).unwrap()]) }
    })
    .await
    .unwrap();
    assert!(details.is_some());
    assert_eq!(*reads.borrow(), 6);
}

#[test]
fn pem_blocks_decode_certificates_and_name_the_rest() {
    let text = format!("{}{}", tls::server_cert_pem(), tls::server_key_pem());
    assert!(pem::holds_certificates(text.as_bytes()));
    assert!(!pem::holds_certificates(tls::server_key_pem().as_bytes()));
    let blocks = pem::blocks(text.as_bytes());
    assert_eq!(blocks.len(), 2);
    assert_eq!(blocks[0].label, "CERTIFICATE");
    let certificate = blocks[0].certificate.as_ref().expect("a certificate");
    assert_eq!(certificate.subject, "CN=example.com");
    assert_eq!(certificate.issuer, "CN=example.com");
    assert_eq!(certificate.names, ["example.com"]);
    assert!(certificate.not_before < certificate.not_after);
    assert_eq!(blocks[1].label, "PRIVATE KEY");
    assert_eq!(blocks[1].certificate, None);
}

/// Details decode a binary whose libraries lie past the bytes first read and
/// a PEM file's certificates, out of a gzipped layer, and are empty otherwise.
#[tokio::test]
async fn details_describe_binaries_and_certificates() {
    let stack = fs_test_stack();
    let namespace = Namespace::try_new("apps/web").unwrap();
    let mut builder = Builder::new(Vec::new());
    let files: [(&str, &[u8]); 3] = [
        ("usr/bin/app", &elf_binary(128 * 1024, 100 * 1024)),
        ("etc/ssl/cert.pem", tls::server_cert_pem().as_bytes()),
        ("etc/motd", b"hello\n"),
    ];
    for (path, data) in files {
        let mut header = Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o755);
        header.set_uid(0);
        header.set_gid(0);
        builder.append_data(&mut header, path, data).unwrap();
    }
    let digest = owned_layer(&stack, &namespace, gzip(&builder.into_inner().unwrap())).await;
    indexer(&stack).index(&digest, false).await.unwrap();
    let (registry, _) = apps_registry(&stack);
    let details = |path: &str| {
        registry.handle_get_layer_file_details(LayerFileDetailsRequest {
            namespace: namespace.clone(),
            digest: digest.clone(),
            path: path.to_string(),
        })
    };

    let binary = details("usr/bin/app").await.unwrap();
    assert_eq!(binary.elf, Some(demo_elf_details()));
    assert_eq!(binary.certificates, None);
    let certificates = details("etc/ssl/cert.pem").await.unwrap();
    assert_eq!(certificates.elf, None);
    assert_eq!(
        certificates.certificates.unwrap()[0]
            .certificate
            .as_ref()
            .map(|certificate| certificate.subject.as_str()),
        Some("CN=example.com")
    );
    let text = details("etc/motd").await.unwrap();
    assert_eq!((text.elf, text.certificates), (None, None));
    assert!(matches!(
        details("etc/none").await,
        Err(RegistryError::NotFound)
    ));
}

/// A push an index policy applies to enqueues one job per tar layer,
/// none for the config or a zstd layer, and none at all without the flag.
#[tokio::test]
async fn a_push_enqueues_an_index_job_per_tar_layer_of_an_indexing_repository() {
    let stack = fs_test_stack();
    let namespace = Namespace::try_new("apps/web").unwrap();
    let (_, config, layer) =
        seed_manifest(&stack.blob_store, &stack.metadata_store, &namespace).await;
    let job_store = Arc::new(JobStore::new(
        &stack.metadata_store,
        "index-test",
        ClaimMode::Atomic,
    ));
    let mut repository = repository_with_replication("apps", Vec::new());
    repository.index = Some(ImagePolicy::new(&PolicyConfig {
        default: Some(IndexAction::Index),
        rules: Vec::new(),
    }));
    let registry = Registry::new(
        stack.blob_store.clone(),
        stack.metadata_store.clone(),
        single_repo_resolver("apps", repository),
        RegistryConfig {
            validate_manifest_references: false,
            ..RegistryConfig::new(job_store.clone())
        },
    );
    let descriptor = |media: &str, digest: &Digest| {
        format!(r#"{{"mediaType":"{media}","digest":"{digest}","size":1}}"#)
    };
    let zstd = Digest::sha256_of_bytes(b"zstd layer");
    let image = format!(
        r#"{{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{},"layers":[{},{},{}]}}"#,
        descriptor("application/vnd.oci.image.config.v1+json", &config),
        descriptor("application/vnd.oci.image.layer.v1.tar+gzip", &layer),
        descriptor("application/vnd.docker.image.rootfs.diff.tar.gzip", &config),
        descriptor("application/vnd.oci.image.layer.v1.tar+zstd", &zstd),
    );
    let request = PutManifestRequest {
        namespace: namespace.clone(),
        reference: Reference::Digest(Digest::sha256_of_bytes(image.as_bytes())),
        content_type: Some(MediaType::oci_manifest()),
        tags: Vec::new(),
        source_ts: None,
    };
    registry
        .handle_put_manifest(None, request, Cursor::new(image.into_bytes()))
        .await
        .unwrap();
    assert_eq!(
        job_store.count_pending(Queue::Index, 0).await.unwrap(),
        2,
        "the two tar layers, not the config nor the zstd layer"
    );
}

/// A `mirror` registry pulling through `upstream` and the job store it
/// enqueues into.
async fn mirror_registry(
    blob_store: Arc<BlobStore>,
    metadata_store: Arc<MetadataStore>,
    upstream: &MockServer,
    index: Option<PolicyConfig<IndexAction>>,
) -> (Arc<Registry>, Arc<JobStore>) {
    let job_store = Arc::new(JobStore::new(
        &metadata_store,
        "mirror-test",
        ClaimMode::Atomic,
    ));
    let config = Config {
        upstream: vec![test_client_config(upstream.uri())],
        index,
        ..Default::default()
    };
    let cache_backend = CacheConfig::Memory.to_backend().unwrap();
    let repository = Repository::try_new(
        "mirror",
        &config,
        &cache_backend,
        DEFAULT_MAX_MANIFEST_SIZE_BYTES,
    )
    .await
    .unwrap();
    let registry = Registry::new(
        blob_store,
        metadata_store,
        single_repo_resolver("mirror", repository),
        RegistryConfig::new(job_store.clone()),
    );
    (registry, job_store)
}

/// A pull-through layer the namespace holds no grant for is asked of the
/// upstream, one the manifest pull linked before its bytes were fetched is
/// not; both get the cache fill enqueued behind 202, and a layer the upstream
/// does not have stays as unknown as the blob. An `index` table allows it
/// whatever its default is.
#[tokio::test]
async fn the_entries_endpoint_fills_the_cache_of_a_pull_through_layer() {
    let stack = fs_test_stack();
    let namespace = Namespace::try_new("mirror/app").unwrap();
    let digest = Digest::sha256_of_bytes(b"never fetched");
    let upstream = MockServer::start().await;
    Mock::given(method("HEAD"))
        .and(path(format!("/v2/app/blobs/{digest}")))
        .respond_with(ResponseTemplate::new(200).insert_header("Content-Length", "13"))
        .mount(&upstream)
        .await;
    let skip = PolicyConfig {
        default: Some(IndexAction::Skip),
        rules: Vec::new(),
    };
    let (registry, job_store) = mirror_registry(
        stack.blob_store.clone(),
        stack.metadata_store.clone(),
        &upstream,
        Some(skip),
    )
    .await;
    let entries = |digest: &Digest| {
        registry.handle_list_layer_entries(LayerEntriesRequest {
            namespace: namespace.clone(),
            digest: digest.clone(),
            gzip: false,
            if_none_match: Vec::new(),
        })
    };

    assert!(
        entries(&Digest::sha256_of_bytes(b"not upstream"))
            .await
            .is_err()
    );

    let response = entries(&digest)
        .await
        .unwrap()
        .into_response(registry.blob_stream_frame_size())
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(job_store.count_pending(Queue::Cache, 0).await.unwrap(), 1);

    stack
        .metadata_store
        .grant(&namespace, &digest)
        .await
        .unwrap();
    let response = entries(&digest)
        .await
        .unwrap()
        .into_response(registry.blob_stream_frame_size())
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(job_store.count_pending(Queue::Cache, 0).await.unwrap(), 1);
    assert_eq!(job_store.count_pending(Queue::Index, 0).await.unwrap(), 0);
}

/// Without an index policy, no request of a pull-through namespace reaches the
/// upstream or enqueues a job, whether the layer is cached or not; a stored
/// listing is served, an older version's without the promise of a newer one.
#[tokio::test]
async fn a_pull_through_layer_is_not_indexed_on_demand_without_an_index_policy() {
    for_each_backend(async |case: &dyn RegistryTestCase| {
        let namespace = Namespace::try_new("mirror/app").unwrap();
        let (blob_store, metadata_store) = (case.blob_store(), case.metadata_store());
        let layer = gzip(&layer_tar(16));
        let digest = Digest::sha256_of_bytes(&layer);
        blob_store.put_blob(&digest, layer.into()).await.unwrap();
        let upstream = MockServer::start().await;
        let (registry, job_store) =
            mirror_registry(blob_store.clone(), metadata_store.clone(), &upstream, None).await;
        let entries = || {
            registry.handle_list_layer_entries(LayerEntriesRequest {
                namespace: namespace.clone(),
                digest: digest.clone(),
                gzip: false,
                if_none_match: Vec::new(),
            })
        };

        assert!(matches!(entries().await, Err(RegistryError::BlobUnknown)));
        metadata_store.grant(&namespace, &digest).await.unwrap();
        assert!(matches!(entries().await, Err(RegistryError::BlobUnknown)));

        IndexLayerJobHandler::new(blob_store, metadata_store.clone(), LIMITS)
            .index(&digest, false)
            .await
            .unwrap();
        let Some(Indexed::Listing(mut listing)) =
            metadata_store.read_listing(&digest).await.unwrap()
        else {
            panic!("the job must store a listing");
        };
        listing.version = 0;
        metadata_store
            .put_listing(&digest, &Indexed::Listing(listing))
            .await
            .unwrap();
        let response = entries()
            .await
            .unwrap()
            .into_response(registry.blob_stream_frame_size())
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let served: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(served["refreshing"], false);

        for queue in [Queue::Cache, Queue::Index] {
            assert_eq!(job_store.count_pending(queue, 0).await.unwrap(), 0);
        }
        assert!(upstream.received_requests().await.unwrap().is_empty());
    })
    .await;
}
