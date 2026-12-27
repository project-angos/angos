use std::collections::{BTreeMap, BTreeSet};
use std::io::Cursor;
use std::sync::{Mutex, MutexGuard};

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;

use crate::upload_session::{Closing, check_length, claim_key, close_upload, non_empty};
use crate::{
    BoxedReader, ByteStream, ChildrenPage, Claim, Error, IsCurrent, ObjectMeta, ObjectStore, Page,
    Taken, UploadProgress, UploadTarget,
};

/// Trails the bytes of an in-place upload until it is finished, as a failed
/// append may on disk, so that reading one too early yields the wrong bytes.
const UNFINISHED: &[u8] = b"<unfinished>";

struct Object {
    data: Bytes,
    modified: DateTime<Utc>,
}

#[derive(Default)]
struct State {
    objects: BTreeMap<String, Object>,
    /// Bytes of the uploads addressed by key alone, which no read sees.
    uploads: BTreeMap<String, BytesMut>,
}

impl State {
    fn put(&mut self, key: &str, data: Bytes) {
        let modified = Utc::now();
        self.objects
            .insert(key.to_string(), Object { data, modified });
    }

    fn object(&self, key: &str) -> Result<&Object, Error> {
        self.objects.get(key).ok_or(Error::NotFound)
    }

    /// The keys under the directory `prefix`, relative to it.
    fn under<'a>(&'a self, prefix: &str) -> impl Iterator<Item = &'a str> + use<'a> {
        let directory = directory(prefix);
        self.objects
            .range(directory.clone()..)
            .map_while(move |(key, _)| key.strip_prefix(&directory))
    }
}

/// An [`ObjectStore`] in memory, whose every call is one atomic step. No claim is
/// watched: one that is held is a conflict at once.
#[derive(Default)]
pub struct MemoryStore(Mutex<State>);

impl MemoryStore {
    /// Makes the object at `key`, if any, read as last written at `modified`.
    pub fn set_modified(&self, key: &str, modified: DateTime<Utc>) {
        if let Some(object) = self.state().objects.get_mut(key) {
            object.modified = modified;
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap()
    }
}

/// `prefix` as the string every key under it starts with; empty for the root.
fn directory(prefix: &str) -> String {
    match prefix.trim_end_matches('/') {
        "" => String::new(),
        prefix => format!("{prefix}/"),
    }
}

async fn collect(body: ByteStream, len: Option<u64>) -> Result<BytesMut, Error> {
    let body: BytesMut = body.try_collect().await?;
    check_length(len, body.len() as u64)?;
    Ok(body)
}

#[async_trait]
impl ObjectStore for MemoryStore {
    async fn get(&self, key: &str) -> Result<Vec<u8>, Error> {
        Ok(self.state().object(key)?.data.to_vec())
    }

    async fn get_stream(
        &self,
        key: &str,
        offset: Option<u64>,
    ) -> Result<(BoxedReader, u64), Error> {
        let data = self.state().object(key)?.data.clone();
        let total = data.len() as u64;
        let mut reader = Cursor::new(data);
        reader.set_position(offset.unwrap_or(0));
        Ok((Box::new(reader), total))
    }

    async fn put(&self, key: &str, data: Bytes) -> Result<(), Error> {
        self.state().put(key, data);
        Ok(())
    }

    async fn create_if_absent(&self, key: &str, data: Bytes) -> Result<bool, Error> {
        let mut state = self.state();
        let absent = !state.objects.contains_key(key);
        if absent {
            state.put(key, data);
        }
        Ok(absent)
    }

    async fn delete(&self, key: &str) -> Result<(), Error> {
        self.state().objects.remove(key);
        Ok(())
    }

    async fn delete_prefix(&self, prefix: &str) -> Result<(), Error> {
        let directory = directory(prefix);
        if !directory.is_empty() {
            self.state()
                .objects
                .retain(|key, _| !key.starts_with(&directory));
        }
        Ok(())
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, Error> {
        let state = self.state();
        let object = state.object(key)?;
        Ok(ObjectMeta {
            size: object.data.len() as u64,
            last_modified: Some(object.modified),
        })
    }

    async fn list_after(
        &self,
        prefix: &str,
        n: u16,
        token: Option<String>,
        start_after: Option<String>,
    ) -> Result<Page<String>, Error> {
        let n = usize::from(n);
        let after = token.or(start_after);
        let state = self.state();
        let mut items: Vec<String> = state
            .under(prefix)
            .filter(|key| after.as_deref().is_none_or(|after| *key > after))
            .take(n + 1)
            .map(str::to_string)
            .collect();
        let more = items.len() > n;
        items.truncate(n);
        let next_token = more.then(|| items.last().cloned()).flatten();
        Ok(Page { items, next_token })
    }

    async fn list_children(
        &self,
        prefix: &str,
        n: u16,
        token: Option<String>,
        start_after: Option<String>,
    ) -> Result<ChildrenPage, Error> {
        let after = token.or(start_after);
        let state = self.state();
        let children: BTreeSet<(&str, bool)> = state
            .under(prefix)
            .map(|key| match key.split_once('/') {
                Some((name, _)) => (name, true),
                None => (key, false),
            })
            .filter(|(name, _)| after.as_deref().is_none_or(|after| *name > after))
            .collect();

        let mut page = ChildrenPage {
            sub_prefixes: Vec::new(),
            objects: Vec::new(),
            next_token: None,
        };
        let mut last = None;
        for (position, (name, is_directory)) in children.into_iter().enumerate() {
            if position == usize::from(n) {
                page.next_token = last;
                break;
            }
            let names = if is_directory {
                &mut page.sub_prefixes
            } else {
                &mut page.objects
            };
            names.push(name.to_string());
            last = Some(name.to_string());
        }
        Ok(page)
    }

    async fn copy(&self, source: &str, destination: &str) -> Result<u64, Error> {
        let mut state = self.state();
        let data = state.object(source)?.data.clone();
        let size = data.len() as u64;
        state.put(destination, data);
        Ok(size)
    }

    async fn write_upload(
        &self,
        key: &str,
        body: ByteStream,
        len: Option<u64>,
    ) -> Result<u64, Error> {
        let body = collect(body, len).await?;
        let mut state = self.state();
        let upload = state.uploads.entry(key.to_string()).or_default();
        upload.extend_from_slice(&body);
        Ok(upload.len() as u64)
    }

    async fn complete_upload(&self, key: &str) -> Result<(), Error> {
        let mut state = self.state();
        let written = state.uploads.remove(key);
        if written.is_some() || !state.objects.contains_key(key) {
            state.put(key, written.unwrap_or_default().freeze());
        }
        Ok(())
    }

    async fn abort_upload(&self, key: &str) -> Result<(), Error> {
        self.state().uploads.remove(key);
        Ok(())
    }

    async fn append_upload(
        &self,
        target: UploadTarget<'_>,
        progress: &UploadProgress,
        body: ByteStream,
        len: Option<u64>,
        _current: &IsCurrent<'_>,
    ) -> Result<Option<(UploadProgress, Claim)>, Error> {
        let Some(body) = non_empty(body, len).await? else {
            return Ok(None);
        };
        let body = collect(body, len).await?;
        let name = |number| claim_key(target, number);
        let claim = Claim::take(self, name, progress.claims, None).await?;

        let mut data = BytesMut::new();
        if progress.size > 0 {
            let before = held(&self.state(), target, progress).map(<[u8]>::to_vec);
            match before {
                Ok(before) => data.extend_from_slice(&before),
                Err(e) => {
                    claim.release(self).await;
                    return Err(e);
                }
            }
        }
        data.extend_from_slice(&body);
        let size = data.len() as u64;
        data.extend_from_slice(UNFINISHED);
        self.state().put(target.key, data.freeze());
        let progress = UploadProgress {
            size,
            claims: claim.number + 1,
            ..progress.clone()
        };
        Ok(Some((progress, claim)))
    }

    async fn close_upload(
        &self,
        target: UploadTarget<'_>,
        progress: &UploadProgress,
        record: &[u8],
        _current: &IsCurrent<'_>,
    ) -> Result<Taken, Error> {
        close_upload(self, target, progress, Closing::Finish(record), None).await
    }

    async fn finish_upload(
        &self,
        target: UploadTarget<'_>,
        progress: &UploadProgress,
        _closed: Taken,
    ) -> Result<(), Error> {
        let mut state = self.state();
        let data = match progress.size {
            0 => Bytes::new(),
            _ => Bytes::copy_from_slice(held(&state, target, progress)?),
        };
        state.put(target.key, data);
        Ok(())
    }

    async fn discard_upload(&self, target: UploadTarget<'_>) -> Result<(), Error> {
        self.delete(target.key).await?;
        self.delete_prefix(target.scratch).await
    }
}

/// The bytes an upload holds as of `progress`.
fn held<'a>(
    state: &'a State,
    target: UploadTarget<'_>,
    progress: &UploadProgress,
) -> Result<&'a [u8], Error> {
    let data = &state.object(target.key)?.data;
    usize::try_from(progress.size)
        .ok()
        .and_then(|size| data.get(..size))
        .ok_or_else(|| {
            Error::Backend(format!(
                "upload holds {} of its {} bytes",
                data.len(),
                progress.size
            ))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::object_store_conformance;

    object_store_conformance!((MemoryStore::default(), ()));
}
