//! Reads one scan's files from where a job staged them: each original `s3://<bucket>/<key>` a
//! plan names maps to its own staged path, so Iceberg and DataFusion keep the original locations.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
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
use object_store::{ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};

use crate::storage::{ObjectRead, store_error};

/// A read-only storage of one scan: exactly the mapped locations, each at its staged path.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MappedStorage {
    map: Arc<HashMap<String, String>>,
    #[serde(skip)]
    store: Option<Arc<dyn ObjectStore>>,
}

impl MappedStorage {
    /// Maps each original location to a staged path of `store`, such as `query/f3`.
    pub fn new(map: HashMap<String, String>, store: Arc<dyn ObjectStore>) -> Self {
        Self {
            map: Arc::new(map),
            store: Some(store),
        }
    }

    fn bound(&self, location: &str) -> Result<(&Arc<dyn ObjectStore>, Path)> {
        let store = self.store.as_ref().ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "The storage has no bound object store",
            )
        })?;
        let staged = self.map.get(location).ok_or_else(|| {
            let message = format!("{location} is no input of this scan");
            Error::new(ErrorKind::DataInvalid, message)
        })?;
        Ok((store, Path::from(staged.as_str())))
    }
}

fn refused(path: &str) -> Error {
    let message = format!("Writing or deleting {path} is refused: a scan only reads its inputs");
    Error::new(ErrorKind::FeatureUnsupported, message)
}

#[async_trait]
#[typetag::serde]
impl Storage for MappedStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        let (store, staged) = self.bound(path)?;
        match store.head(&staged).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(error) => Err(store_error(error)),
        }
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        let (store, staged) = self.bound(path)?;
        let size = store.head(&staged).await.map_err(store_error)?.size;
        Ok(FileMetadata { size })
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let (store, staged) = self.bound(path)?;
        let result = store.get(&staged).await.map_err(store_error)?;
        result.bytes().await.map_err(store_error)
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let (store, staged) = self.bound(path)?;
        Ok(Box::new(ObjectRead {
            store: store.clone(),
            path: staged,
        }))
    }

    async fn write(&self, path: &str, _bs: Bytes) -> Result<()> {
        Err(refused(path))
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        Err(refused(path))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        Err(refused(path))
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        Err(refused(path))
    }

    async fn delete_stream(&self, _paths: BoxStream<'static, String>) -> Result<()> {
        Err(refused("a stream of paths"))
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        self.bound(path)?;
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Err(refused(path))
    }
}

/// Builds the same mapped storage for every `FileIO` of one scan.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MappedStorageFactory {
    storage: MappedStorage,
}

impl MappedStorageFactory {
    pub fn new(storage: MappedStorage) -> Self {
        Self { storage }
    }
}

#[typetag::serde]
impl StorageFactory for MappedStorageFactory {
    fn build(&self, _config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(self.storage.clone()))
    }
}
