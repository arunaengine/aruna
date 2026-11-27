//! Serves Iceberg file access from one `object_store` bucket, so Iceberg and DataFusion share
//! one S3 client and no second OpenDAL stack is linked.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use iceberg::io::{
    FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig,
    StorageFactory,
};
use iceberg::{Error, ErrorKind, Result};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use serde::{Deserialize, Serialize};

/// Iceberg storage confined to `s3://<bucket>/`. Writes create only, and deletes are refused:
/// table files are removed by the node's fenced purge, never by a worker.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BucketStorage {
    bucket: String,
    /// Clients and credentials never serialize; a worker binds its own store.
    #[serde(skip)]
    store: Option<Arc<dyn ObjectStore>>,
}

impl BucketStorage {
    pub fn new(bucket: impl Into<String>, store: Arc<dyn ObjectStore>) -> Self {
        Self {
            bucket: bucket.into(),
            store: Some(store),
        }
    }

    fn store(&self) -> Result<&Arc<dyn ObjectStore>> {
        self.store.as_ref().ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "The storage has no bound object store",
            )
        })
    }

    /// The object key of `location`, refusing every other scheme, bucket or unsafe key.
    pub fn object_path(&self, location: &str) -> Result<Path> {
        let refused = || {
            let message = format!("{location} is outside s3://{}/", self.bucket);
            Error::new(ErrorKind::DataInvalid, message)
        };
        let rest = location.strip_prefix("s3://").ok_or_else(refused)?;
        let (bucket, key) = rest.split_once('/').ok_or_else(refused)?;
        if bucket != self.bucket || key.is_empty() {
            return Err(refused());
        }
        let path = Path::parse(key).map_err(|error| refused().with_source(error))?;
        // A key the parser rewrote, such as one with a leading slash, names another object.
        match path.as_ref() == key {
            true => Ok(path),
            false => Err(refused()),
        }
    }
}

pub(crate) fn store_error(error: object_store::Error) -> Error {
    let kind = match &error {
        object_store::Error::NotFound { .. } => ErrorKind::DataInvalid,
        object_store::Error::AlreadyExists { .. } => ErrorKind::PreconditionFailed,
        _ => ErrorKind::Unexpected,
    };
    Error::new(kind, "Object store request failed").with_source(error)
}

fn refused_delete(path: &str) -> Error {
    let message = format!("Deleting {path} is refused: table files leave by the fenced purge");
    Error::new(ErrorKind::FeatureUnsupported, message)
}

#[async_trait]
#[typetag::serde]
impl Storage for BucketStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        match self.store()?.head(&self.object_path(path)?).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(error) => Err(store_error(error)),
        }
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        let meta = self.store()?.head(&self.object_path(path)?).await;
        let size = meta.map_err(store_error)?.size;
        Ok(FileMetadata { size })
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let result = self.store()?.get(&self.object_path(path)?).await;
        result
            .map_err(store_error)?
            .bytes()
            .await
            .map_err(store_error)
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        Ok(Box::new(ObjectRead {
            store: self.store()?.clone(),
            path: self.object_path(path)?,
        }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        create(self.store()?, &self.object_path(path)?, bs).await
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        Ok(Box::new(ObjectWrite {
            store: self.store()?.clone(),
            path: self.object_path(path)?,
            buffer: Vec::new(),
            closed: false,
        }))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        Err(refused_delete(path))
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        Err(refused_delete(path))
    }

    async fn delete_stream(&self, _paths: BoxStream<'static, String>) -> Result<()> {
        Err(refused_delete("a stream of paths"))
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        self.object_path(path)?;
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        self.object_path(path)?;
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

/// Table files are immutable, so every write is create-only (`If-None-Match: *`).
async fn create(store: &Arc<dyn ObjectStore>, path: &Path, bytes: Bytes) -> Result<()> {
    let options = PutOptions::from(PutMode::Create);
    let put = store.put_opts(path, PutPayload::from(bytes), options).await;
    put.map(drop).map_err(store_error)
}

/// Builds the same bound storage for every `FileIO` it serves.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BucketStorageFactory {
    storage: BucketStorage,
}

impl BucketStorageFactory {
    pub fn new(storage: BucketStorage) -> Self {
        Self { storage }
    }
}

#[typetag::serde]
impl StorageFactory for BucketStorageFactory {
    fn build(&self, _config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(self.storage.clone()))
    }
}

pub(crate) struct ObjectRead {
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) path: Path,
}

#[async_trait]
impl FileRead for ObjectRead {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        let bytes = self.store.get_range(&self.path, range).await;
        bytes.map_err(store_error)
    }
}

/// Buffers the file and creates it in one request on close.
struct ObjectWrite {
    store: Arc<dyn ObjectStore>,
    path: Path,
    buffer: Vec<u8>,
    closed: bool,
}

#[async_trait]
impl FileWrite for ObjectWrite {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        if self.closed {
            return Err(Error::new(ErrorKind::Unexpected, "The file is closed"));
        }
        self.buffer.extend_from_slice(&bs);
        Ok(())
    }

    async fn close(&mut self) -> Result<FileMetadata> {
        if self.closed {
            return Err(Error::new(ErrorKind::Unexpected, "The file is closed"));
        }
        self.closed = true;
        let bytes = Bytes::from(std::mem::take(&mut self.buffer));
        let size = bytes.len() as u64;
        create(&self.store, &self.path, bytes).await?;
        Ok(FileMetadata { size })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    fn storage() -> BucketStorage {
        BucketStorage::new("tables", Arc::new(InMemory::new()))
    }

    #[test]
    fn confines_locations() {
        let storage = storage();
        let path = storage.object_path("s3://tables/_tables/ns/t/data/a.parquet");
        assert_eq!(path.unwrap().as_ref(), "_tables/ns/t/data/a.parquet");
        for location in [
            "s3://other/_tables/a",
            "s3a://tables/_tables/a",
            "file:///tables/a",
            "s3://tables/",
            "s3://tables/_tables/../secret",
            "s3://tables//a",
        ] {
            assert!(storage.object_path(location).is_err(), "{location}");
        }
    }

    #[tokio::test]
    async fn writes_create_only() {
        let storage = storage();
        let location = "s3://tables/_tables/ns/t/metadata/v1.metadata.json";
        storage
            .write(location, Bytes::from_static(b"one"))
            .await
            .unwrap();

        let again = storage.write(location, Bytes::from_static(b"two")).await;
        let mut writer = storage.writer(location).await.unwrap();
        writer.write(Bytes::from_static(b"three")).await.unwrap();

        assert_eq!(again.unwrap_err().kind(), ErrorKind::PreconditionFailed);
        assert!(writer.close().await.is_err());
        assert_eq!(storage.read(location).await.unwrap(), "one");
        let reader = storage.reader(location).await.unwrap();
        assert_eq!(reader.read(1..3).await.unwrap(), "ne");
        assert!(storage.delete(location).await.is_err());
        assert!(storage.exists(location).await.unwrap());
    }

    #[tokio::test]
    async fn unbound_after_serde() {
        // A serialized storage carries only its bucket, never a client or credentials.
        let json = serde_json::to_string(&storage()).unwrap();
        let restored: BucketStorage = serde_json::from_str(&json).unwrap();

        assert_eq!(json, r#"{"bucket":"tables"}"#);
        assert!(restored.exists("s3://tables/a").await.is_err());
    }
}
