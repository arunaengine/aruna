//! Compares the files that `check` wrote on the nodes of one realm.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::error::CliError;
use crate::merge::refused;
use aruna_core::placement::cover::ShardSet;
use aruna_core::structs::identity::realm::RealmId;
use commonstorage::backup::BackupError;
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{BufReader, Write};
use std::path::{Path, PathBuf};

pub async fn compare_nodes(files: Vec<PathBuf>) -> Result<(), CliError> {
    let files = files.len();
    Err(refused(format!("this build cannot compare {files} files yet")).into())
}

/// The shards whose holders do not hold the same documents, so that each of them announces all it
/// has. A JSON file: `{"realm": "<id>", "shards": {"<strategy id>": [3, 17]}}`.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OpenShards {
    pub(super) realm: String,
    /// Empty if somebody compared and nothing differs.
    pub(super) shards: ShardSet,
}

impl OpenShards {
    /// Writes a new file and never replaces one.
    pub(super) fn write(&self, path: &Path) -> Result<(), BackupError> {
        let mut file = File::create_new(path)?;
        file.write_all(&serde_json::to_vec(self).map_err(std::io::Error::from)?)?;
        Ok(file.sync_all()?)
    }
}

/// Reads the file that [`OpenShards::write`] made for `realm`, and refuses that of another one.
pub(super) fn read_shards(path: &Path, realm: &RealmId) -> Result<OpenShards, BackupError> {
    let open: OpenShards = serde_json::from_reader(BufReader::new(File::open(path)?))
        .map_err(|error| refused(format!("{} names no shards: {error}", path.display())))?;
    if open.realm != realm.to_string() {
        return Err(refused(format!(
            "{} names the shards of realm {}, and this node is in realm {realm}",
            path.display(),
            open.realm
        )));
    }
    Ok(open)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::structs::placement::record::PlacementRef;
    use ulid::Ulid;

    #[test]
    fn shards_survive_file() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("shards.json");
        let realm = RealmId::from_bytes([7; 32]);
        let shard = |shard| PlacementRef {
            strategy_id: Ulid::from_bytes([3; 16]),
            shard,
        };
        let shards = [shard(3), shard(17)].into_iter().collect();
        let open = OpenShards {
            realm: realm.to_string(),
            shards,
        };
        open.write(&path).unwrap();
        assert_eq!(read_shards(&path, &realm).unwrap(), open);
        assert!(open.write(&path).is_err(), "no file is replaced");

        let other = read_shards(&path, &RealmId::from_bytes([8; 32])).unwrap_err();
        assert!(other.to_string().contains("this node is in realm"));
        for text in ["", "{}", r#"{"realm": "x", "shards": [], "more": 1}"#] {
            std::fs::write(&path, text).unwrap();
            let odd = read_shards(&path, &realm).unwrap_err();
            assert!(odd.to_string().contains("names no shards"), "{odd}");
        }
    }
}
