//! Shared test fixtures: the process environment lock and a seeded node without incoming loops.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub(crate) mod fixtures {
    use aruna_api::server::state::ServerState;
    use aruna_blob::blob::{BlobHandle, BlobHandler};
    use aruna_config::settings::read_settings;
    use aruna_config::{Config, resolve_config};
    use aruna_core::keyspaces::{GRAPH_SPACE_PREFIX, SYNC_SPACE_PREFIX};
    use aruna_core::stream::BackendStream;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::node_layout::LAYOUT_NUMBER;
    use aruna_core::structs::storage::blob::{Backend, BackendConfig, BucketInfo};
    use aruna_core::structs::storage::format::Compression;
    use aruna_core::user::id::UserId;
    use aruna_ops_data::s3::access::create::{
        CreateUserConfig, CreateUserOperation, DEFAULT_CREDENTIAL_TTL,
    };
    use aruna_ops_data::s3::bucket::create::CreateBucketOperation;
    use aruna_ops_data::s3::object::put::{PutObjectConfig, PutObjectInput, PutObjectOperation};
    use aruna_ops_identity::groups::create_group::{CreateGroupConfig, CreateGroupOperation};
    use aruna_ops_identity::groups::routing::{BucketRules, SnapshotOperation};
    use aruna_ops_identity::node_layout::CheckLayoutOperation;
    use aruna_ops_identity::realm::claim_admin::{ClaimInitialInput, ClaimInitialOperation};
    use aruna_ops_identity::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
    use aruna_p2p::NetHandle;
    use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
    use aruna_runner::driver::{DriverContext, drive, node_routing};
    use aruna_scheduler::TaskHandle;
    use aruna_storage::snapshot::{MAIN_PREFIX, METADATA_PREFIX, SYNC_PREFIX};
    use aruna_storage::storage::handle::StorageHandle;
    use aruna_storage::storage::worker::FjallStorage;
    use commonstorage::backup::{BackupReader, BackupRecord, RowWriter};
    use commonstorage::{
        Database, DatabaseKind, Durability, ErrorKind, KeyspaceOptions, OpenOptions,
    };
    use std::io::{BufReader, Read};
    use std::path::Path;
    use std::sync::{Arc, OnceLock};
    use std::time::SystemTime;
    use tokio::sync::Mutex;
    use tokio_util::io::ReaderStream;
    use tokio_util::sync::CancellationToken;
    use ulid::Ulid;

    pub(crate) const BUCKET: &str = "snapshot-bucket";
    pub(crate) const OBJECT_KEY: &str = "hello.txt";
    pub(crate) const OBJECT_DATA: &[u8] = b"tiny snapshot object";

    /// A stopped node that the last release with three databases wrote with Craqle 1654f49, whose
    /// rows are of format 1.0. One graph has a replaced topic, another one only a policy.
    const OLD_GRAPHS: &[u8] = include_bytes!("../tests/fixtures/old_graphs.backup");

    /// Realms of three stopped nodes after `aruna-doctor migrate` of a7e94a903a. The first, with waiting
    /// creates and refused changes, and the second, with revoked S3 keys and encrypted buckets, come
    /// from release 3.0.0-alpha.159, the third from 3.0.0-alpha.232. Their keys open nothing else.
    const OLD_REALMS: [&[u8]; 3] = [
        include_bytes!("../tests/fixtures/old_realm.backup.zst"),
        include_bytes!("../tests/fixtures/second_realm.backup.zst"),
        include_bytes!("../tests/fixtures/later_realm.backup.zst"),
    ];

    pub(crate) fn env_lock() -> &'static Mutex<()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
    }

    /// The database that `ARUNA_DATABASE` names, or the default one.
    pub(crate) fn named_kind() -> DatabaseKind {
        let name = std::env::var("ARUNA_DATABASE");
        name.map_or(DatabaseKind::default(), |name| name.parse().unwrap())
    }

    /// Opens the database `folder` holds, or creates the default one.
    pub(crate) fn open_database(folder: impl AsRef<Path>) -> Database {
        let kind = DatabaseKind::detect(&folder)
            .unwrap()
            .unwrap_or_else(named_kind);
        Database::open(kind, folder, OpenOptions::new()).unwrap()
    }

    /// The document sync rows in the node database `main`, created if they are not there.
    pub(crate) fn open_sync(main: &Database) -> irokle::DatabaseStorage {
        let pressure = irokle::storage::StoragePressure::default();
        let (prefix, durability) = (SYNC_SPACE_PREFIX, Durability::SyncAll);
        irokle::DatabaseStorage::open_shared(main.clone(), prefix, durability, pressure).unwrap()
    }

    /// The metadata graphs in the node database `main`, with their search files below `craqle`.
    pub(crate) fn open_graphs(main: &Database, craqle: &Path) -> craqle::CraqleNode {
        let shared = craqle::SharedStore {
            database: main.clone(),
            prefix: GRAPH_SPACE_PREFIX,
            search_folder: &craqle.join("search"),
        };
        craqle::CraqleNode::open_shared(shared, craqle::CraqleOptions::new()).unwrap()
    }

    /// Writes the node of [`OLD_GRAPHS`] below `root` as it was, with three databases of `kind`.
    pub(crate) fn write_old_node(root: &Path, kind: DatabaseKind) {
        write_stores(root, kind, OLD_GRAPHS, "");
    }

    /// Writes node `number` of [`OLD_REALMS`] below `root` as it was, with three databases of
    /// `kind`: 1 to 3 are the nodes of the first realm, 4 to 6 those of the second, 7 to 9 the third.
    pub(crate) fn write_realm_node(root: &Path, kind: DatabaseKind, number: u8) {
        let (realm, number) = ((number - 1) / 3, (number - 1) % 3 + 1);
        let backup = zstd::Decoder::new(OLD_REALMS[usize::from(realm)]).unwrap();
        write_stores(
            root,
            kind,
            BufReader::new(backup),
            &format!("node-{number}/"),
        );
    }

    /// Writes the keyspaces of `backup` whose names begin with `node` into the three databases.
    fn write_stores(root: &Path, kind: DatabaseKind, backup: impl Read, node: &str) {
        let parts = [
            (MAIN_PREFIX, ""),
            (SYNC_PREFIX, "document-sync"),
            (METADATA_PREFIX, "craqle/store"),
        ];
        let stores = parts.map(|(prefix, folder)| {
            let folder = root.join(folder);
            std::fs::create_dir_all(&folder).unwrap();
            (
                prefix,
                Database::open(kind, folder, OpenOptions::new()).unwrap(),
            )
        });
        let (mut reader, mut rows) = (BackupReader::new(backup).unwrap(), None);
        while let Some(record) = reader.next_record().unwrap() {
            match record {
                BackupRecord::Keyspace(name) => {
                    let name = name.strip_prefix(node);
                    rows = stores.iter().find_map(|(prefix, database)| {
                        let name = name?.strip_prefix(prefix)?;
                        let keyspace = database.keyspace(name, KeyspaceOptions::default());
                        Some(RowWriter::new(database, keyspace.unwrap()))
                    });
                }
                BackupRecord::Entry { key, value } => {
                    if let Some(rows) = &mut rows {
                        rows.insert(key, value).unwrap();
                    }
                }
                BackupRecord::EndKeyspace => {
                    if let Some(rows) = rows.take() {
                        rows.finish().unwrap();
                    }
                }
            }
        }
    }

    /// The durable databases this build has an adapter for.
    pub(crate) fn built_kinds() -> Vec<DatabaseKind> {
        let is_built = |kind: &DatabaseKind| {
            let folder = tempfile::tempdir().unwrap();
            let opened = Database::open(*kind, folder.path(), OpenOptions::new());
            !opened.is_err_and(|error| error.kind() == ErrorKind::Unsupported)
        };
        DatabaseKind::DURABLE
            .iter()
            .copied()
            .filter(is_built)
            .collect()
    }

    /// The node settings of a test node on the store `database` and the blob folder `blobs`.
    pub(crate) fn node_env(database: &Path, blobs: &Path) -> Vec<(&'static str, String)> {
        let path = |path: &Path| path.to_str().expect("a UTF-8 test path").to_string();
        vec![
            ("DATABASE_DIR", path(database)),
            ("ARUNA_DATABASE", named_kind().label().to_string()),
            ("CRAQLE_STORAGE_PATH", path(&database.join("craqle"))),
            (
                "DOCUMENT_SYNC_STORAGE_PATH",
                path(&database.join("document-sync")),
            ),
            ("CONTENT_DIR", path(blobs)),
            ("BLOB_BUCKET_PREFIX", "aruna_test".to_string()),
            ("BLOB_MAX_BUCKET_SIZE", "100000".to_string()),
            ("SOCKET_ADDRESS", "127.0.0.1:0".to_string()),
            ("P2P_SOCKET_ADDRESS", "127.0.0.1:0".to_string()),
            ("S3_HOST", "127.0.0.1:0".to_string()),
            ("S3_ADDRESS", "127.0.0.1:0".to_string()),
            ("OIDC_PROVIDER_IDS", "".to_string()),
        ]
    }

    /// A node on the store and blob folder the environment names. No incoming loops are
    /// started: a background writer would conflict the fixture.
    pub(crate) struct TestNode {
        pub config: Config,
        pub context: Arc<DriverContext>,
        pub net: NetHandle,
        task: TaskHandle,
        blob: BlobHandle,
        server: ServerState,
    }

    /// The S3 credentials of the realm admin [`seed_node`] created.
    pub(crate) struct Seeded {
        pub access_key: String,
        pub secret: String,
    }

    pub(crate) async fn start_node() -> TestNode {
        let (config, storage_handle) = first_start().await;
        let task = TaskHandle::new();
        let net = NetHandle::new(
            NetConfig {
                bind_addr: "127.0.0.1:0".parse().expect("valid bind addr"),
                secret_key: Some(config.net_secret_key.clone()),
                realm_id: config.realm_id,
                peer_nodes: Vec::new(),
                discovery_method: DiscoveryMethod::None,
                relay_method: RelayMethod::None,
                ..Default::default()
            },
            storage_handle.clone(),
        )
        .await
        .unwrap();
        let blob = BlobHandler::new(
            BackendConfig {
                backend_type: Backend::FileSystem,
                bucket_prefix: config.blob_bucket_prefix.clone(),
                max_bucket_size: config.blob_bucket_size,
                multipart_bucket: config.blob_multipart_bucket.clone(),
                root: config.blob_root.clone(),
                service_config: std::collections::HashMap::new(),
                timeouts: config.blob_timeout_config(),
            },
            storage_handle.clone(),
            net.clone(),
        )
        .await
        .unwrap();
        let context = Arc::new(DriverContext {
            storage_handle,
            net_handle: Some(net.clone()),
            blob_handle: Some(blob.clone()),
            graph_handle: None,
            task_handle: Some(task.clone()),
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        });
        let server = ServerState::new(
            context.clone(),
            config.realm_id,
            config.node_id,
            config.node_capabilities.clone(),
            false,
            None,
            aruna_runner::jobs::runtime::JobsRuntime::new(),
        )
        .await;
        TestNode {
            config,
            context,
            net,
            task,
            blob,
            server,
        }
    }

    impl TestNode {
        pub(crate) async fn stop(self) {
            drop(self.server);
            drop(self.context);
            drop(self.task);
            drop(self.blob);
            self.net.shutdown().await;
        }
    }

    /// Opens the store the environment names and starts on it as a node does: a fresh store gets
    /// its layout number first, then its identity through the node's configuration step.
    pub(crate) async fn first_start() -> (Config, StorageHandle) {
        let settings = read_settings().unwrap();
        let storage = FjallStorage::open_database(
            settings.database,
            &settings.storage_path,
            settings.fjall_persist_policy,
            settings.fjall_cache_bytes,
            settings.fjall_slow_call,
        )
        .unwrap();
        let context = DriverContext::storage_only(storage.clone());
        drive(CheckLayoutOperation::new(LAYOUT_NUMBER), &context)
            .await
            .unwrap();
        drop(context);
        let stop = CancellationToken::new();
        let config = resolve_config(settings, storage.clone(), &stop)
            .await
            .unwrap()
            .expect("a start without a stop resolves its configuration");
        (config, storage)
    }

    /// Creates the realm, its admin with S3 credentials sealed by the node key, a group, the
    /// bucket [`BUCKET`] and the object [`OBJECT_KEY`] in it.
    pub(crate) async fn seed_node(node: &TestNode) -> Seeded {
        let config = &node.config;
        let context = node.context.as_ref();
        let admin = UserId::local(Ulid::generate(), config.realm_id);
        let actor = Actor {
            node_id: config.node_id,
            user_id: admin,
            realm_id: config.realm_id,
        };
        drive(
            CreateRealmOperation::new(CreateRealmConfig {
                actor: actor.clone(),
                realm_description: "Snapshot Test Realm".to_string(),
                oidc_providers: Vec::new(),
                node_location: None,
                node_weight: None,
                node_labels: Default::default(),
            }),
            context,
        )
        .await
        .unwrap();
        drive(
            ClaimInitialOperation::new(ClaimInitialInput {
                actor: actor.clone(),
            }),
            context,
        )
        .await
        .unwrap();
        let group = drive(
            CreateGroupOperation::new(CreateGroupConfig {
                actor,
                display_name: "Snapshot Test Group".to_string(),
                owner_cap: None,
            }),
            context,
        )
        .await
        .unwrap();
        let group_id = group.0.group_id;

        let credentials = drive(
            CreateUserOperation::new(
                CreateUserConfig {
                    user_identity: admin,
                    group_id,
                    expiry: SystemTime::now() + DEFAULT_CREDENTIAL_TTL,
                    path_restrictions: None,
                    issued_by: *config.node_id.as_bytes(),
                    session: None,
                },
                node.net.credential_encryption_key(),
            ),
            context,
        )
        .await
        .unwrap();

        drive(
            CreateBucketOperation::new(
                BUCKET.to_string(),
                BucketInfo {
                    group_id,
                    created_at: SystemTime::now(),
                    created_by: admin,
                    cors_configuration: None,
                    storage_routing: Vec::new(),
                    placement_policies: Vec::new(),
                    placement_policy_generation: 0,
                    compression: Compression::Off,
                    distribution: None,
                },
            ),
            context,
        )
        .await
        .unwrap();
        let routing = drive(
            SnapshotOperation::new(
                &node_routing(context),
                group_id,
                BucketRules::Named(BUCKET.to_string()),
            ),
            context,
        )
        .await
        .unwrap();
        let upload = drive(
            PutObjectOperation::new(PutObjectConfig {
                user_id: admin,
                group_id,
                realm_id: config.realm_id,
                node_id: config.node_id,
                request: PutObjectInput {
                    bucket: BUCKET.to_string(),
                    key: OBJECT_KEY.to_string(),
                    content_length: Some(OBJECT_DATA.len() as u64),
                    body: Some(BackendStream::new(ReaderStream::new(OBJECT_DATA))),
                },
                expected_checksums: vec![],
                checksum_type: None,
                version_source: None,
                preassigned_version_id: None,
                quota_ceiling: None,
                exists: false,
                routing,
            }),
            context,
        )
        .await
        .unwrap();
        assert_eq!(upload.location.blob_size, OBJECT_DATA.len() as u64);
        Seeded {
            access_key: credentials.0,
            secret: credentials.1.expose().to_string(),
        }
    }
}

/// The nodes were killed at different moments, so they hold different numbers of rows.
#[test]
fn reads_old_realm() {
    use crate::repair::node_layout::read_layout;
    use aruna_core::keyspaces::{EVENT_LOG_KEYSPACE, SYNC_OUTBOX_KEYSPACE};
    use commonstorage::KeyspaceOptions;

    for (number, expected) in [
        (1, [76, 90, 17183]),
        (2, [76, 82, 17151]),
        (3, [79, 95, 17108]),
        (4, [88, 132, 18848]),
        (5, [85, 375, 20098]),
        (6, [60, 0, 18297]),
    ] {
        let root = tempfile::tempdir().unwrap();
        fixtures::write_realm_node(root.path(), fixtures::named_kind(), number);
        let count = |folder: &str, keyspace: &str| {
            let database = fixtures::open_database(root.path().join(folder));
            let rows = database.keyspace(keyspace, KeyspaceOptions::default());
            rows.unwrap().iter().count()
        };
        let counts = [
            count("", EVENT_LOG_KEYSPACE),
            count("", SYNC_OUTBOX_KEYSPACE),
            count("document-sync", "records"),
        ];
        assert_eq!(counts, expected, "node {number}");
        assert_ne!(count("craqle/store", "graphs"), 0);
        assert_eq!(read_layout(root.path().to_str().unwrap()).unwrap(), Some(3));
    }
}
