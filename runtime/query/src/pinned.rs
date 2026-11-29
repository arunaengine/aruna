//! Reads one exact object version through a bucket's store: every get and head carries the
//! version id, so a later write to the key never changes what a pinned input reads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

/// A read-only view of `inner` that answers every read with `version`.
#[derive(Debug)]
pub struct PinnedStore {
    inner: Arc<dyn ObjectStore>,
    version: String,
}

impl PinnedStore {
    pub fn new(inner: Arc<dyn ObjectStore>, version: String) -> Self {
        Self { inner, version }
    }

    fn refused() -> object_store::Error {
        object_store::Error::NotSupported {
            source: "a pinned input is read-only".into(),
        }
    }
}

impl std::fmt::Display for PinnedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PinnedStore({}, {})", self.inner, self.version)
    }
}

#[async_trait]
impl ObjectStore for PinnedStore {
    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Err(Self::refused())
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(Self::refused())
    }

    async fn get_opts(&self, location: &Path, mut options: GetOptions) -> Result<GetResult> {
        options.version = Some(self.version.clone());
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        use futures::StreamExt;
        locations.map(|_| Err(Self::refused())).boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(Self::refused())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;

    /// Records the version each read asked for.
    #[derive(Debug, Default)]
    struct Asked(std::sync::Mutex<Vec<Option<String>>>, InMemory);

    impl std::fmt::Display for Asked {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Asked")
        }
    }

    #[async_trait]
    impl ObjectStore for Asked {
        async fn put_opts(
            &self,
            path: &Path,
            body: PutPayload,
            options: PutOptions,
        ) -> Result<PutResult> {
            self.1.put_opts(path, body, options).await
        }
        async fn put_multipart_opts(
            &self,
            path: &Path,
            options: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>> {
            self.1.put_multipart_opts(path, options).await
        }
        async fn get_opts(&self, path: &Path, mut options: GetOptions) -> Result<GetResult> {
            self.0.lock().unwrap().push(options.version.take());
            self.1.get_opts(path, options).await
        }
        fn delete_stream(
            &self,
            paths: BoxStream<'static, Result<Path>>,
        ) -> BoxStream<'static, Result<Path>> {
            self.1.delete_stream(paths)
        }
        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            self.1.list(prefix)
        }
        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
            self.1.list_with_delimiter(prefix).await
        }
        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
            self.1.copy_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn reads_carry_version() {
        let asked = Arc::new(Asked::default());
        let path = Path::from("runs/a.csv");
        asked
            .put(&path, PutPayload::from_static(b"id\n1\n"))
            .await
            .unwrap();
        let pinned = PinnedStore::new(asked.clone(), "01JVERSION".to_string());

        pinned.head(&path).await.unwrap();
        pinned.get_range(&path, 0..2).await.unwrap();
        let write = pinned.put(&path, PutPayload::from_static(b"x")).await;

        let versions = asked.0.lock().unwrap().clone();
        assert_eq!(versions, vec![Some("01JVERSION".to_string()); 2]);
        assert!(write.is_err());
    }
}
