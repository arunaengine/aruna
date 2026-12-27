//! Defines the doctor command line parser and every subcommand it accepts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![expect(
    clippy::large_unopt_stack_frames,
    reason = "the derive builds all commands in one function, which runs once"
)]

use crate::migrate::release::Release;
use clap::{Parser, Subcommand, ValueEnum};
use commonstorage::DatabaseKind;
use std::path::PathBuf;

/// Operational CLI for inspecting, recovering and maintaining an Aruna node.
#[derive(Parser, Debug)]
#[command(version, about, long_about = None, name = "aruna-doctor")]
pub(crate) struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    CreateToken {
        #[arg(long)]
        oidc_username: String,
        /// OIDC password. Prefer `ARUNA_OIDC_PASSWORD`: a value passed on the
        /// command line is visible to every process on the host.
        #[arg(long, env = "ARUNA_OIDC_PASSWORD", hide_env_values = true)]
        oidc_password: String,
        #[arg(long, default_value = "openid")]
        oidc_scope: String,
        #[arg(short = 'e', long)]
        oidc_only: bool,
        #[arg(short = 'b', long)]
        bootstrap_secret: Option<String>,
    },
    ViewToken {
        token: String,
    },
    /// Re-mint an initial-administrator onboarding secret on local storage.
    RecoverAdmin,
    Snapshot {
        database_path: String,
        target_path: String,
    },
    Explore {
        #[command(subcommand)]
        command: ExploreCommands,
    },
    /// Answer SQL queries over the database of a stopped node or a restored backup. It only
    /// reads, and shows no secret. Without QUERY it reads one query per line and lists the tables.
    Sql {
        database_path: String,
        /// SQLite query, for example "SELECT * FROM queues".
        query: Option<String>,
        /// The text table cuts long cells; JSON and CSV keep them whole.
        #[arg(long, value_enum, default_value_t = SqlFormat::Table)]
        format: SqlFormat,
    },
    /// Write the tables of `sql` to a new file: a `.sql` script that SQLite and PostgreSQL read,
    /// or an SQLite database (`.db`, `.sqlite`, `.sqlite3`). It holds no secret.
    SqlExport {
        database_path: String,
        target_path: String,
        /// Table or view to write; repeat it for more. Without it all tables are written.
        #[arg(long = "table")]
        tables: Vec<String>,
        /// Replace an existing target file.
        #[arg(long)]
        overwrite: bool,
    },
    Topics {
        #[command(subcommand)]
        command: TopicsCommands,
    },
    Topic {
        #[command(subcommand)]
        command: TopicCommands,
    },
    Metadata {
        #[command(subcommand)]
        command: MetadataCommands,
    },
    Heartbeat {
        #[command(subcommand)]
        command: HeartbeatCommands,
    },
    NodeState {
        #[arg(long)]
        database_path: String,
        /// Also print the private keys and the ticket, which show as `[hidden]` otherwise.
        #[arg(long)]
        show_secrets: bool,
    },
    Import {
        snapshot_path: String,
        target_path: String,
        /// Database to create: `fjall` or `sqlite`. The node needs the same `ARUNA_DATABASE`.
        #[arg(long, default_value_t)]
        database: DatabaseKind,
    },
    /// Write a consistent backup of the running node that uses `database_dir` to a new file,
    /// read from its `backup.sock` (Unix only). The node keeps serving while the backup runs.
    /// Blob contents (`CONTENT_DIR` and other storage backends) are not included.
    Backup {
        database_dir: String,
        target_path: String,
    },
    /// Write a quiesced bundle of the stopped node that uses `database_dir` to a new file: its
    /// stores, Git repositories, local blobs, `.env`, optional `backends.toml` and identity.
    /// Refuses while the node runs.
    Bundle {
        database_dir: String,
        target_path: String,
        /// The node's `.env` file.
        #[arg(long)]
        env_file: String,
        /// The node's `backends.toml`, when it has one.
        #[arg(long)]
        backends_file: Option<String>,
        /// Local blob folder (`CONTENT_DIR`); defaults to `<database_dir>/blobstore`.
        #[arg(long)]
        content_dir: Option<String>,
        /// Metadata folder (`CRAQLE_STORAGE_PATH`); defaults to `<database_dir>/craqle`. A
        /// node with a database of an earlier release in it is refused.
        #[arg(long)]
        craqle_path: Option<String>,
    },
    /// Build a new storage directory from a backup or bundle file, but not from one of an earlier
    /// release. A bundle's blobs land in its `blobstore` and its configuration in its `config`
    /// folder. The started node checks every bucket and lists versions whose blob is missing.
    #[command(
        after_help = "The restored node numbers its changes in a new random series, so its peers \
                      take them and return the changes that the backup lacks. It serves nobody \
                      until it caught up with them. A storage folder copied back by hand has \
                      neither: write a `bundle` of it and restore that. Never run two copies of \
                      one node at the same time."
    )]
    Restore {
        /// Backup or bundle file. With `--no-wait` alone: the folder of a stopped node that was
        /// restored before.
        backup_path: String,
        /// New folder for the node; it must not exist.
        #[arg(required_unless_present = "no_wait")]
        target_path: Option<String>,
        /// Database to create: `fjall` or `sqlite`. The node needs the same `ARUNA_DATABASE`.
        #[arg(long, default_value_t)]
        database: DatabaseKind,
        /// Serve at the next start without catching up first, when all other nodes are gone for
        /// good.
        #[arg(long)]
        no_wait: bool,
    },
    /// Copy a stopped node into a new folder on another database: its rows, Git repositories,
    /// open file server writes and full text index. Compares every row and file before the new
    /// folder appears. Refuses while the node runs.
    CopyDatabase {
        /// Folder of the stopped node (`DATABASE_DIR`).
        #[arg(long)]
        from: PathBuf,
        /// New folder for the copy; it must not exist, but its parent must.
        #[arg(long)]
        to: PathBuf,
        /// Database of the copy: `fjall` or `sqlite`.
        #[arg(long)]
        database: DatabaseKind,
        /// Metadata folder with the full text index (`CRAQLE_STORAGE_PATH`); defaults to
        /// `<from>/craqle`.
        #[arg(long)]
        craqle_path: Option<PathBuf>,
    },
    /// Bring a stopped node of an old release into a new folder and compare every row. First run
    /// `migrate` of the image built from a7e94a903a, which changes the old folder: keep a copy from
    /// before it. This command changes no row there, but the database can tidy its files.
    Migrate {
        /// Folder of the stopped node (`DATABASE_DIR`, formerly `STORAGE_PATH`).
        #[arg(long)]
        from: PathBuf,
        /// New folder of the node; it must not exist, but its parent must.
        #[arg(long, required_unless_present = "dry_run")]
        to: Option<PathBuf>,
        /// Metadata folder (`CRAQLE_STORAGE_PATH`); defaults to `<from>/craqle`.
        #[arg(long)]
        craqle_path: Option<PathBuf>,
        /// Document sync database (`DOCUMENT_SYNC_STORAGE_PATH`); defaults to
        /// `<from>/document-sync`.
        #[arg(long)]
        sync_path: Option<PathBuf>,
        /// List of the shards whose holders differ, which `compare` made from the present files of
        /// all nodes. Without it this node announces its documents in every shard as if the holders
        /// differed. A node of a realm with others needs it if a dataset was deleted there.
        #[arg(long)]
        open_shards: Option<PathBuf>,
        /// Release that wrote the data. The data shows the later one by itself, except for a server
        /// that never started completely.
        #[arg(long)]
        release: Option<Release>,
        /// Read everything, write nothing and name each row that cannot be migrated.
        #[arg(long)]
        dry_run: bool,
    },
    /// Read a stopped node completely, before or after `migrate`, and write what it holds into a file
    /// for `compare`. Refuses what it does not know, and tells what of release 3.0.0-alpha.232 stops
    /// the migration or gets lost. It changes no row, but the database can tidy its files.
    Check {
        /// Folder of the stopped node (`DATABASE_DIR`, formerly `STORAGE_PATH`).
        #[arg(long)]
        database_path: PathBuf,
        /// Metadata folder (`CRAQLE_STORAGE_PATH`) before `migrate`; defaults to
        /// `<database_path>/craqle`.
        #[arg(long)]
        craqle_path: Option<PathBuf>,
        /// Document sync database (`DOCUMENT_SYNC_STORAGE_PATH`) before `migrate`; defaults to
        /// `<database_path>/document-sync`.
        #[arg(long)]
        sync_path: Option<PathBuf>,
        /// New file for the result; without it the result is printed.
        #[arg(long)]
        output: Option<PathBuf>,
        /// Folder with the files of the default storage, if they are not at the path their rows
        /// name, as for a copy or a restored backup.
        #[arg(long)]
        files_at: Option<PathBuf>,
        /// Compare the hash of each stored file too. It reads all data, which takes about two hours
        /// per terabyte at 150 MB/s.
        #[arg(long)]
        hash_files: bool,
        /// Release that wrote the data, as for `migrate`.
        #[arg(long)]
        release: Option<Release>,
    },
    /// Compare the files that `check` wrote: of the nodes of one realm, or of one node before and
    /// after `migrate`. Ends with 0 only if nothing is missing and nothing differs, with 1 if
    /// something does, and with 3 if nothing does but not everything could be compared.
    Compare {
        #[arg(required = true)]
        files: Vec<PathBuf>,
        /// New file for the shards whose holders differ, which `migrate` reads on each node. It has
        /// to be made from the present files of all nodes.
        #[arg(long)]
        shards: Option<PathBuf>,
        /// The code of the list of datasets that one node deleted and another still has. They end on
        /// all nodes, so the file for `migrate` is only written once somebody has agreed.
        #[arg(long)]
        confirm: Option<String>,
    },
    /// Decide over the rights, users and settings of a realm whose nodes were all migrated. No
    /// node starts before that: `export` on every node, `decide` on one, `take` on every node.
    Realm {
        #[command(subcommand)]
        command: RealmCommands,
    },
    Iroh {
        #[command(subcommand)]
        command: IrohCommands,
    },
    Portal {
        #[command(subcommand)]
        command: PortalCommands,
    },
    Info {
        /// Realm token used to read node topology and backend detail. Falls back
        /// to ARUNA_TOKEN.
        #[arg(long)]
        token: Option<String>,
    },
    Reclaim {
        #[command(subcommand)]
        command: ReclaimCommands,
    },
    /// Write the current objects of a bucket as record rows for a `record` table import: one
    /// TSV per connector id plus `empty.tsv`. Reads the store, so run it on a stopped node or
    /// on a copy of its database.
    Export {
        database_path: String,
        bucket: String,
        target_path: String,
    },
    /// Write the stored rows of one database of a stopped node to a new file for other programs.
    /// The file holds every secret of the node, such as its private key: keep it as safe as the
    /// node. On Unix only its owner can read it. Refuses while the node runs.
    ExportRaw {
        /// Folder of the database (`DATABASE_DIR`).
        database_path: PathBuf,
        /// New file, for example `node.sqlite`.
        target_path: PathBuf,
        #[arg(long, value_enum, default_value_t = RawFormat::Sqlite)]
        format: RawFormat,
        /// Keyspace to write; repeat it for more. Without it all are written.
        #[arg(long = "keyspace")]
        keyspaces: Vec<String>,
    },
    /// Print the node report, one section per subject; its first section counts job records.
    /// Writes no records and creates no keyspace; it opens the database like `explore`, so stop
    /// the node first.
    Report {
        #[arg(long)]
        database_path: String,
    },
}

#[derive(ValueEnum, Clone, Copy, Debug)]
pub enum RawFormat {
    /// One SQLite file with a table for each keyspace.
    Sqlite,
    /// One JSON object for each row, with keys and values in hex.
    JsonLines,
}

#[derive(ValueEnum, Clone, Copy, Debug)]
pub enum SqlFormat {
    Table,
    Json,
    Csv,
}

#[derive(Subcommand, Debug)]
pub enum RealmCommands {
    /// Write what a migrated node holds of the rights, users, groups and settings into a file for
    /// `decide`. The file holds personal data and sealed secrets.
    Export {
        /// Folder of the stopped node after `migrate`.
        #[arg(long)]
        database_path: PathBuf,
        /// New file for the result.
        #[arg(long)]
        output: PathBuf,
    },
    /// Join the files of all nodes and sign the result with the key of the realm. Prints every
    /// difference between the nodes first, and writes nothing until the list is confirmed.
    Decide {
        /// Folder of the stopped management node that decides.
        #[arg(long)]
        database_path: PathBuf,
        /// The files that `export` wrote, one of each node.
        #[arg(required = true)]
        files: Vec<PathBuf>,
        /// New file for the result.
        #[arg(long)]
        output: PathBuf,
        /// The code that this command printed below the list of differences.
        #[arg(long)]
        confirm: Option<String>,
    },
    /// Write the decided documents into a node. It can start once every node of the realm has taken
    /// them. A run that is stopped changes nothing.
    Take {
        /// Folder of the stopped node after `export`.
        #[arg(long)]
        database_path: PathBuf,
        /// The file that `decide` wrote.
        #[arg(long)]
        cut: PathBuf,
    },
}

#[derive(Subcommand, Debug)]
pub enum ReclaimCommands {
    /// Queue every stored copy on one backend, for garbage that predates a
    /// switch to reclaim. Run with the node stopped.
    Seed {
        database_path: String,
        /// Backend key: `n:<name>` for a node backend, `g:<ulid>` for a tenant one.
        #[arg(long)]
        backend: String,
    },
    /// Queue depth and stuck physical deletes per backend.
    Status { database_path: String },
}

#[derive(Subcommand, Debug)]
pub enum ExploreCommands {
    Keyspaces {
        database_path: String,
    },
    Entries {
        database_path: String,
        keyspace: String,
    },
    /// Lists stored locations whose backend no longer resolves.
    Locations {
        database_path: String,
        /// Backends file to resolve node backends against. Without it only the
        /// implicit `default` backend counts as registered.
        #[arg(long)]
        backends_path: Option<String>,
    },
}

#[derive(Subcommand, Debug)]
pub enum TopicsCommands {
    List {
        #[arg(long)]
        database_path: String,
    },
}

#[derive(Subcommand, Debug)]
pub enum TopicCommands {
    Status {
        #[arg(long)]
        database_path: String,
        #[arg(long)]
        id: String,
    },
    Placements {
        #[arg(long)]
        database_path: String,
        #[arg(long)]
        id: Option<String>,
    },
    /// Delete one document sync topic with its cursors, quarantine rows and queued publishes, so
    /// the node joins the realm's topic again. Run with the node stopped; without `--apply` it
    /// only lists what it would delete.
    Purge {
        #[arg(long)]
        database_path: String,
        /// Topic id as 64 hex characters.
        #[arg(long)]
        id: String,
        #[arg(long)]
        apply: bool,
    },
}

#[derive(Subcommand, Debug)]
pub enum MetadataCommands {
    /// Move one metadata graph's sync cursor from a replaced genesis onto the current one. Refuses
    /// when the genesis is unchanged or actor sequences could collide. Run with the node stopped;
    /// without `--apply` it only reports both branches and every actor the graph applied.
    RepairCursor {
        #[arg(long)]
        database_path: String,
        /// Graph IRI of the metadata document.
        #[arg(long)]
        graph: String,
        #[arg(long)]
        apply: bool,
    },
}

#[derive(Subcommand, Debug)]
pub enum HeartbeatCommands {
    /// Replace an unreadable heartbeat floor row, which stops the node's heartbeats, with a floor
    /// from the wall clock; the value is safe when the host clock is about right. A readable row
    /// stays. Run with the node stopped; without `--apply` it only reports the row.
    RepairFloor {
        #[arg(long)]
        database_path: String,
        #[arg(long)]
        apply: bool,
    },
}

#[derive(Subcommand, Debug)]
pub enum IrohCommands {
    Check {
        #[arg(long)]
        info_url: Option<String>,
        #[arg(long, default_value_t = 10)]
        timeout_secs: u64,
        /// Realm token used to read node topology. Falls back to ARUNA_TOKEN.
        #[arg(long)]
        token: Option<String>,
    },
}

#[derive(Subcommand, Debug)]
pub enum PortalCommands {
    Update {
        #[arg(long)]
        portal_dir: Option<PathBuf>,
        #[arg(long)]
        artifact_url: Option<String>,
        #[arg(long)]
        artifact_sha256: Option<String>,
        #[arg(long)]
        latest_website_prerelease: bool,
    },
}
