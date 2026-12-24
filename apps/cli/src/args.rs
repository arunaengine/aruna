//! Defines the command line: global options, commands and their arguments.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use clap::{Args, Parser, Subcommand, ValueEnum};
use std::path::PathBuf;

const AFTER_HELP: &str = "\
Remote paths are written bucket/key or s3://bucket/key. For cp and sync, the source decides the \
direction: an existing local source uploads, any other source downloads. A bucket name that \
exists on several nodes needs --node.

Sign in with a Bearer token from the portal (Settings, Access, Sign-ins):
  aruna-cli login --api https://node.example --token <TOKEN>
Scripts may skip login and set ARUNA_API and ARUNA_TOKEN instead.";

/// A command line client for an Aruna realm's REST and S3 APIs.
#[derive(Debug, Parser)]
#[command(name = "aruna-cli", version, after_help = AFTER_HELP)]
pub struct Cli {
    /// The node's API URL, such as https://node.example; login stores it.
    #[arg(long, global = true, env = "ARUNA_API")]
    pub api: Option<String>,
    /// Folder for the profile; login keeps the token in the OS keyring.
    #[arg(long, global = true, env = "ARUNA_CONFIG_DIR")]
    pub config_dir: Option<PathBuf>,
    /// The node that hosts a bucket, when its name exists on several nodes.
    #[arg(long, global = true)]
    pub node: Option<String>,
    /// S3 endpoint for a node that publishes none.
    #[arg(long, global = true, env = "ARUNA_S3_ENDPOINT")]
    pub s3_endpoint: Option<String>,
    /// Print JSON instead of tables.
    #[arg(long, global = true)]
    pub json: bool,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Sign in with a realm token and create a CLI session (label cli@<host>).
    Login(LoginArgs),
    /// End the CLI session and forget the token.
    Logout,
    /// Show the signed-in user, node and session.
    Whoami,
    /// Show the realm or its nodes.
    #[command(subcommand)]
    Realm(RealmCommand),
    /// List groups, or the members of one group.
    Groups {
        #[command(subcommand)]
        command: Option<GroupsCommand>,
    },
    /// List or create buckets.
    #[command(subcommand)]
    Buckets(BucketsCommand),
    /// List the objects and folders below bucket/prefix.
    Ls {
        /// bucket or bucket/prefix
        path: String,
        /// List every object below the prefix, not one folder level.
        #[arg(short, long)]
        recursive: bool,
    },
    /// Search the realm for datasets, buckets, groups and users.
    Search {
        query: String,
        /// Comma-separated subset of documents,buckets,groups,users.
        #[arg(long)]
        types: Option<String>,
        #[arg(long, default_value_t = 10)]
        limit: usize,
    },
    /// Copy one file between a local path and bucket/key.
    Cp(CopyArgs),
    /// Copy what differs between a local folder and bucket/prefix, in one direction.
    Sync(SyncArgs),
    /// Mount a bucket locally over an HTTPS SMB tunnel, or Windows Cloud Files on Windows.
    Mount(MountArgs),
    /// S3 credentials for other tools.
    #[command(subcommand)]
    S3(S3Command),
    /// Submit and follow compute jobs through the GA4GH TES API.
    #[command(subcommand)]
    Jobs(JobsCommand),
    /// Create, find, validate and export RO-Crate metadata.
    #[command(subcommand)]
    Meta(MetaCommand),
    /// Create a share link for a bucket, folder or file.
    Share(ShareArgs),
    /// Show the columns, statistics and sample rows of a tabular file at bucket/key.
    Inspect {
        /// bucket/key of a Parquet, Arrow IPC, CSV, TSV or JSON Lines file
        path: String,
        /// The first sample row, counted from zero.
        #[arg(long, default_value_t = 0)]
        offset: u64,
        #[arg(long, default_value_t = 20)]
        rows: u64,
    },
    /// Run one read-only SQL statement over a bucket's files.
    Query(QueryArgs),
    /// Start and build WASM plugins.
    #[command(subcommand)]
    Plugin(PluginCommand),
}

#[derive(Debug, Args)]
pub struct LoginArgs {
    /// A Bearer token from Settings, Access, Sign-ins; read from standard input when omitted.
    #[arg(long, env = "ARUNA_LOGIN_TOKEN", hide_env_values = true)]
    pub token: Option<String>,
    /// The realm website for share links; defaults to the portal the realm publishes, else the
    /// API's origin.
    #[arg(long)]
    pub website: Option<String>,
}

/// Languages with a project template whose toolchain was checked to build a plugin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Language {
    /// cargo with the aruna-plugin crate.
    Rust,
    /// jco componentize, run through npx.
    Javascript,
    /// componentize-py, run through uv.
    Python,
}

#[derive(Debug, Subcommand)]
pub enum PluginCommand {
    /// Start a plugin project with plugin.toml and a first handler.
    New {
        /// Plugin name, such as dataset-announcer.
        name: String,
        /// Language of the project; its toolchain builds the component.
        #[arg(long, value_enum, default_value_t = Language::Rust)]
        language: Language,
        /// Folder to create; defaults to the name.
        #[arg(long)]
        path: Option<PathBuf>,
    },
    /// Build the plugin in a folder into one checked artifact for publishing.
    Build {
        /// Folder with plugin.toml and Cargo.toml.
        #[arg(default_value = ".")]
        path: PathBuf,
    },
    /// Publish a built artifact to the realm; needs realm admin rights.
    Publish {
        /// The .wasm file `plugin build` wrote.
        artifact: PathBuf,
    },
    /// List the plugin versions published to the realm.
    List {
        /// Only versions of this plugin.
        #[arg(long)]
        name: Option<String>,
    },
    /// Install a published plugin into a group; needs group admin rights.
    Install {
        /// Plugin name.
        name: String,
        /// The group the plugin acts in.
        #[arg(long)]
        group: String,
        /// The published digest to pin; the newest version when omitted.
        #[arg(long)]
        version: Option<String>,
        /// A setting as `name=value`; a JSON value is read as JSON, anything else as text.
        #[arg(long = "setting", value_name = "NAME=VALUE")]
        settings: Vec<String>,
        /// A grant as `read=pattern` or `write=pattern`, repeated for more; `write=` removes it.
        #[arg(long = "grant", value_name = "ACCESS=PATTERN")]
        grants: Vec<String>,
        /// A secret slot's secret as `slot=group:name`, `slot=realm:name` or `slot=node:name`.
        #[arg(long = "secret", value_name = "SLOT=SECRET")]
        secrets: Vec<String>,
        /// Show the summary and an install id without installing.
        #[arg(long)]
        preview: bool,
        /// The install id a preview showed; installing with it again resumes that install.
        #[arg(long)]
        id: Option<String>,
    },
    /// List the plugin installs of a group.
    Installs {
        /// The group whose installs to list.
        #[arg(long)]
        group: String,
    },
    /// Replace the grants of an install; `read` or `write` left out gets all of the group.
    Grants {
        /// The install id.
        id: String,
        /// A grant as `read=pattern` or `write=pattern`, repeated for more; `write=` removes it.
        #[arg(long = "grant", value_name = "ACCESS=PATTERN")]
        grants: Vec<String>,
    },
    /// Move an install to another published version of its plugin.
    Update {
        /// The install id.
        id: String,
        /// The published digest to move to.
        version: String,
    },
    /// Pause an install; it runs nothing until resumed.
    Pause {
        /// The install id.
        id: String,
    },
    /// Resume a paused install.
    Resume {
        /// The install id.
        id: String,
    },
    /// Remove an install and deactivate its account.
    Remove {
        /// The install id.
        id: String,
    },
    /// Start a run of an install's manual trigger.
    Run {
        /// The install id.
        id: String,
        /// The values of the manual form as a JSON object; `{}` when omitted.
        #[arg(long)]
        input: Option<String>,
    },
    /// List the runs of an install, or show one run with its log.
    Runs {
        /// The install id.
        id: String,
        /// A run id; shows that run with its log lines.
        run: Option<String>,
    },
    /// Show an install's waiting events and the events it did not get.
    Delivery {
        /// The install id.
        id: String,
    },
    /// Decide a run that needs attention: whether its effects happened.
    Resolve {
        /// The install id.
        id: String,
        /// The run id.
        run: String,
        /// `true` when the run's effects happened, else `false`.
        #[arg(long)]
        done: bool,
    },
    /// Queue a failed or cancelled run again; its jobs keep their ids.
    Retry {
        /// The install id.
        id: String,
        /// The run id.
        run: String,
    },
    /// Drop the held end of a finished job, so no `job_finished` run follows for it.
    Drop {
        /// The install id.
        id: String,
        /// The job id.
        job: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum RealmCommand {
    /// Realm id, description, identity providers and node count.
    Info,
    /// The realm's nodes with kind, status and addresses.
    Nodes,
}

#[derive(Debug, Subcommand)]
pub enum GroupsCommand {
    /// List the members of a group, by id or name.
    Members { group: String },
}

#[derive(Debug, Subcommand)]
pub enum BucketsCommand {
    /// List the buckets you can read across the realm.
    Ls {
        /// Only buckets of this group, by id or name.
        #[arg(long)]
        group: Option<String>,
    },
    /// Create a bucket for a group on the signed-in node, or on --node.
    Create {
        name: String,
        /// The owning group, by id or name.
        #[arg(long)]
        group: String,
    },
}

#[derive(Debug, Args)]
pub struct QueryArgs {
    /// The bucket whose files the tables name.
    pub bucket: String,
    /// One SELECT, WITH or EXPLAIN statement.
    pub sql: String,
    /// A table as name=key, or name=prefix/:format for every object below a prefix, such as
    /// samples=runs/2026/:csv. Repeat for more tables.
    #[arg(long = "table", required = true)]
    pub tables: Vec<String>,
    /// Store the whole result at bucket/key, or in bucket/ under _query_results/.
    #[arg(long)]
    pub output: Option<String>,
    /// The stored format: parquet, csv, tsv, arrow_ipc or xlsx.
    #[arg(long, default_value = "parquet")]
    pub output_format: String,
    /// Keep the stored result instead of letting it expire.
    #[arg(long)]
    pub keep: bool,
    /// Copy the stored result to this local path.
    #[arg(long, requires = "output")]
    pub download: Option<String>,
}

#[derive(Debug, Args)]
pub struct CopyArgs {
    pub source: String,
    pub target: String,
    /// Part size in MiB; larger files use multipart uploads that resume.
    #[arg(long, default_value_t = 64, value_parser = clap::value_parser!(u64).range(5..=5120))]
    pub part_size: u64,
}

#[derive(Debug, Args)]
pub struct SyncArgs {
    pub source: String,
    pub target: String,
    /// Show the planned transfers and change nothing.
    #[arg(long)]
    pub dry_run: bool,
    /// Part size in MiB for multipart uploads.
    #[arg(long, default_value_t = 64, value_parser = clap::value_parser!(u64).range(5..=5120))]
    pub part_size: u64,
}

#[derive(Debug, Subcommand)]
pub enum S3Command {
    /// Print the S3 endpoint and a one-hour session as shell exports.
    Env {
        /// The group whose data the session reaches, by id or name.
        #[arg(long)]
        group: String,
        /// Print the secret key and session token too; anyone who sees them can use them.
        #[arg(long)]
        show_secret: bool,
    },
    /// Long-lived S3 credentials of a group's service accounts.
    #[command(subcommand)]
    Credential(CredentialCommand),
}

#[derive(Debug, Subcommand)]
pub enum CredentialCommand {
    /// Issue a credential for a service account; it works only on the node that issues it.
    Create {
        /// The group that owns the service account, by id or name.
        #[arg(long)]
        group: String,
        /// The service account id, in the form <ulid>@<realm>.
        #[arg(long)]
        account: String,
        /// Lifetime such as 30d or 12h, or an RFC 3339 time; without it the key never expires.
        #[arg(long)]
        expires: Option<String>,
        /// Confine the credential to a path such as `bucket/prefix/**`, repeated for more;
        /// a `read=` or `write=` prefix sets the permission, write by default.
        #[arg(long = "path", value_name = "[PERMISSION=]PATTERN", value_parser = parse_scope)]
        paths: Vec<PathScope>,
    },
}

/// One path restriction of a credential.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathScope {
    pub pattern: String,
    pub permission: &'static str,
}

fn parse_scope(raw: &str) -> Result<PathScope, String> {
    let (permission, pattern) = match raw.split_once('=') {
        Some((permission, pattern)) if permission.eq_ignore_ascii_case("read") => ("READ", pattern),
        Some((permission, pattern)) if permission.eq_ignore_ascii_case("write") => {
            ("WRITE", pattern)
        }
        _ => ("WRITE", raw),
    };
    if pattern.is_empty() {
        return Err("the path pattern is empty".to_string());
    }
    let pattern = pattern.to_string();
    Ok(PathScope {
        pattern,
        permission,
    })
}

#[derive(Debug, Subcommand)]
pub enum JobsCommand {
    /// Submit a TES task from a JSON file.
    Submit { file: PathBuf },
    /// List TES tasks.
    Ls {
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    /// Show one task.
    Status { id: String },
    /// Cancel a task.
    Cancel { id: String },
    /// Poll a task until it ends, and fail unless it completed.
    Watch {
        id: String,
        /// Seconds between polls.
        #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..))]
        interval: u64,
    },
}

#[derive(Debug, Subcommand)]
pub enum MetaCommand {
    /// Create a metadata document from ro-crate-metadata.json, a crate folder or a zip.
    Create(MetaCreateArgs),
    /// Import a crate archive or folder with its files into a bucket, as a job.
    Import(MetaImportArgs),
    /// Replace a document's RO-Crate with a new one.
    Update {
        id: String,
        /// ro-crate-metadata.json, a crate folder or a zip
        source: PathBuf,
        #[command(flatten)]
        visibility: Visibility,
        #[arg(long)]
        message: Option<String>,
    },
    /// Open a document's RO-Crate in $EDITOR and save the result.
    Edit {
        id: String,
        #[arg(long)]
        message: Option<String>,
    },
    /// Check a crate against the structural rules and its Profile, storing nothing.
    Validate {
        source: PathBuf,
        /// The group it would be saved in, by id or name; its private Profiles then apply.
        #[arg(long)]
        group: Option<String>,
        /// A Profile IRI to add to the root's conformsTo before checking.
        #[arg(long)]
        profile: Option<String>,
        /// Check it as a public dataset, which also lists files the public cannot read.
        #[arg(long)]
        public: bool,
    },
    /// List metadata documents, most recently changed first.
    Ls {
        /// Only this group, by id or name.
        #[arg(long)]
        group: Option<String>,
        /// Only public documents, read without your token.
        #[arg(long)]
        public: bool,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long, default_value_t = 0)]
        offset: usize,
    },
    /// Full-text search over datasets and their metadata across the realm.
    Search {
        query: String,
        /// Only this group, by id or name.
        #[arg(long)]
        group: Option<String>,
        /// Only documents that conform to this specification or Profile IRI.
        #[arg(long)]
        conforms_to: Option<String>,
        #[arg(long, default_value_t = 25)]
        limit: usize,
        /// The next_cursor of a previous page.
        #[arg(long)]
        cursor: Option<String>,
    },
    /// Show a document's registry summary.
    Show { id: String },
    /// Write a document's RO-Crate JSON-LD to a file or standard output.
    Export {
        id: String,
        #[arg(short, long)]
        output: Option<PathBuf>,
    },
    /// Create a dataset that describes a whole bucket and link it to the bucket.
    Link(MetaLinkArgs),
}

#[derive(Debug, Args)]
pub struct Visibility {
    /// Make the document public.
    #[arg(long, conflicts_with = "private")]
    pub public: bool,
    /// Make the document private.
    #[arg(long)]
    pub private: bool,
}

impl Visibility {
    pub fn choice(&self) -> Option<bool> {
        match (self.public, self.private) {
            (true, _) => Some(true),
            (_, true) => Some(false),
            _ => None,
        }
    }
}

#[derive(Debug, Args)]
pub struct MetaCreateArgs {
    /// ro-crate-metadata.json, a crate folder or a zip
    pub source: PathBuf,
    /// The owning group, by id or name.
    #[arg(long)]
    pub group: String,
    /// Metadata path; defaults to datasets/<root name>.
    #[arg(long)]
    pub path: Option<String>,
    /// Make the document public; it is private otherwise.
    #[arg(long)]
    pub public: bool,
    #[arg(long)]
    pub message: Option<String>,
}

#[derive(Debug, Args)]
pub struct MetaImportArgs {
    /// A crate archive (.zip, .eln) or a crate folder, which is packed first.
    pub source: PathBuf,
    #[arg(long)]
    pub group: String,
    /// The bucket on the signed-in node that receives the crate's files.
    #[arg(long)]
    pub bucket: String,
    #[arg(long, default_value = "")]
    pub prefix: String,
    /// Metadata path; defaults to datasets/<root name>.
    #[arg(long)]
    pub path: Option<String>,
    #[arg(long)]
    pub public: bool,
    /// Wait until the import job ends.
    #[arg(long)]
    pub wait: bool,
}

#[derive(Debug, Args)]
pub struct MetaLinkArgs {
    /// The bucket the dataset describes; folders are not supported by the API.
    pub bucket: String,
    #[arg(long)]
    pub title: String,
    #[arg(long)]
    pub description: String,
    #[arg(long)]
    pub license: Option<String>,
    #[arg(long)]
    pub public: bool,
    /// Metadata path for the new dataset.
    #[arg(long)]
    pub path: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum ShareMode {
    Read,
    ReadUpload,
    Upload,
}

#[derive(Debug, Args)]
pub struct ShareArgs {
    /// bucket, bucket/folder/ or bucket/key
    pub path: String,
    #[arg(long, value_enum, default_value = "read")]
    pub mode: ShareMode,
    /// Lifetime such as 7d, 12h or 30m, or an RFC 3339 time.
    #[arg(long)]
    pub expires: Option<String>,
    #[arg(long, default_value = "Shared from aruna-cli")]
    pub label: String,
    /// Ask visitors for this password.
    #[arg(long)]
    pub password: Option<String>,
    /// Share a folder even when the path does not end with a slash.
    #[arg(long)]
    pub folder: bool,
}

/// Mount backend selected for `aruna-cli mount`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
pub enum MountDriver {
    /// Choose the best driver for this OS and mount target.
    #[default]
    Auto,
    /// Local loopback SMB 3.1.1 proxy tunneled over HTTPS WebSocket.
    Smb,
    /// Native Windows Cloud Files sync root backed by S3 (Windows only).
    CloudFiles,
}

#[derive(Debug, Args)]
pub struct MountArgs {
    /// Bucket or bucket/prefix to mount, such as data or data/raw/.
    pub target: String,
    /// Local mount folder, or a Windows drive letter such as Z: for SMB.
    pub mountpoint: Option<PathBuf>,
    /// Mount backend to run.
    #[arg(long, value_enum, default_value_t = MountDriver::Auto)]
    pub driver: MountDriver,
    /// Local loopback TCP port for the SMB tunnel (0 picks a free port).
    #[arg(long, default_value_t = 0)]
    pub port: u16,
    /// Mount read-only, enforced server-side on the SMB tunnel and locally by Cloud Files.
    #[arg(long)]
    pub read_only: bool,
    /// S3 access key for mount authentication; mints a scoped temporary key when omitted.
    /// Automatic mounts pass credentials in-process or over private stdin/file descriptors.
    #[arg(long, env = "ARUNA_MOUNT_ACCESS_KEY", requires = "secret_key")]
    pub access_key: Option<String>,
    /// S3 secret key paired with --access-key.
    #[arg(
        long,
        env = "ARUNA_MOUNT_SECRET_KEY",
        hide_env_values = true,
        requires = "access_key"
    )]
    pub secret_key: Option<String>,
    /// Start the tunnel or provider without invoking the OS mount helper.
    #[arg(long)]
    pub no_mount: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    fn parse(line: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(std::iter::once("aruna-cli").chain(line.iter().copied()))
    }

    #[test]
    fn checks_definition() {
        Cli::command().debug_assert();
    }

    #[test]
    fn parses_copy_options() {
        let cli = parse(&["--json", "cp", "a.txt", "data/a.txt", "--part-size", "8"]).unwrap();
        assert!(cli.json);
        let Command::Cp(args) = cli.command else {
            panic!("expected cp");
        };
        assert_eq!((args.source.as_str(), args.part_size), ("a.txt", 8));
        assert!(parse(&["cp", "a", "b", "--part-size", "1"]).is_err());
    }

    #[test]
    fn parses_plugin_install() {
        let line = [
            "plugin",
            "install",
            "announcer",
            "--group",
            "g",
            "--grant",
            "read=b",
            "--grant",
            "write=",
            "--secret",
            "api_key=realm:shared",
        ];
        let Command::Plugin(PluginCommand::Install {
            grants,
            secrets,
            preview,
            ..
        }) = parse(&line).unwrap().command
        else {
            panic!("expected plugin install");
        };
        assert_eq!(
            (grants, preview),
            (vec!["read=b".to_string(), "write=".to_string()], false)
        );
        assert_eq!(secrets, ["api_key=realm:shared"]);
        assert!(parse(&["plugin", "install", "announcer"]).is_err());
    }

    #[test]
    fn parses_plugin_runs() {
        let line = ["plugin", "run", "i1", "--input", "{\"a\":1}"];
        let Command::Plugin(PluginCommand::Run { input, .. }) = parse(&line).unwrap().command
        else {
            panic!("expected plugin run");
        };
        assert_eq!(input.as_deref(), Some("{\"a\":1}"));
        let line = ["plugin", "resolve", "i1", "r1", "--done"];
        let Command::Plugin(PluginCommand::Resolve { done, .. }) = parse(&line).unwrap().command
        else {
            panic!("expected plugin resolve");
        };
        assert!(done);
        assert!(parse(&["plugin", "resolve", "i1"]).is_err());
        let line = ["plugin", "retry", "i1", "r1"];
        let Command::Plugin(PluginCommand::Retry { run, .. }) = parse(&line).unwrap().command
        else {
            panic!("expected plugin retry");
        };
        assert_eq!(run, "r1");
        let line = ["plugin", "drop", "i1", "j1"];
        let Command::Plugin(PluginCommand::Drop { job, .. }) = parse(&line).unwrap().command else {
            panic!("expected plugin drop");
        };
        assert_eq!(job, "j1");
        let line = ["plugin", "delivery", "i1"];
        let parsed = parse(&line).unwrap().command;
        assert!(matches!(parsed, Command::Plugin(PluginCommand::Delivery { id }) if id == "i1"));
    }

    #[test]
    fn parses_trailing_globals() {
        let cli = parse(&["sync", "dir", "data/x", "--dry-run", "--node", "n1"]).unwrap();
        assert_eq!(cli.node.as_deref(), Some("n1"));
        assert!(matches!(
            cli.command,
            Command::Sync(SyncArgs { dry_run: true, .. })
        ));
    }

    #[test]
    fn parses_meta_commands() {
        let cli = parse(&["meta", "create", "crate", "--group", "g", "--public"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Meta(MetaCommand::Create(MetaCreateArgs { public: true, .. }))
        ));
        let cli = parse(&["meta", "update", "id", "f.json", "--private"]).unwrap();
        let Command::Meta(MetaCommand::Update { visibility, .. }) = cli.command else {
            panic!("expected update");
        };
        assert_eq!(visibility.choice(), Some(false));
        assert!(parse(&["meta", "update", "id", "f", "--public", "--private"]).is_err());
        assert!(parse(&["meta", "create", "crate"]).is_err());
    }

    #[test]
    fn parses_credential_create() {
        let line = [
            "s3",
            "credential",
            "create",
            "--group",
            "lab",
            "--account",
            "a@r",
        ];
        let Command::S3(S3Command::Credential(command)) = parse(&line).unwrap().command else {
            panic!("expected s3 credential");
        };
        let CredentialCommand::Create {
            group,
            account,
            expires,
            paths,
        } = command;
        assert_eq!(
            (group.as_str(), account.as_str(), expires),
            ("lab", "a@r", None)
        );
        assert!(paths.is_empty());
        let longer = [&line[..], &["--expires", "30d"]].concat();
        assert!(parse(&longer).is_ok());
        assert!(parse(&line[..5]).is_err(), "the account is required");

        let scoped = [&line[..], &["--path", "shared-bucket/elabftw/**"]].concat();
        let scoped = [&scoped[..], &["--path", "READ=shared-bucket/a=b"]].concat();
        let Command::S3(S3Command::Credential(command)) = parse(&scoped).unwrap().command else {
            panic!("expected s3 credential");
        };
        let CredentialCommand::Create { paths, .. } = command;
        let scope = |pattern: &str, permission| PathScope {
            pattern: pattern.to_string(),
            permission,
        };
        let expected = [
            scope("shared-bucket/elabftw/**", "WRITE"),
            scope("shared-bucket/a=b", "READ"),
        ];
        assert_eq!(paths, expected);
        let empty = [&line[..], &["--path", "write="]].concat();
        assert!(parse(&empty).is_err(), "an empty pattern is refused");
    }

    #[test]
    fn parses_share_mode() {
        let cli = parse(&[
            "share",
            "data/x/",
            "--mode",
            "read-upload",
            "--expires",
            "7d",
        ])
        .unwrap();
        let Command::Share(args) = cli.command else {
            panic!("expected share");
        };
        assert_eq!(args.mode, ShareMode::ReadUpload);
        assert!(parse(&["share", "data", "--mode", "write"]).is_err());
    }

    #[test]
    fn parses_groups_members() {
        let cli = parse(&["groups"]).unwrap();
        assert!(matches!(cli.command, Command::Groups { command: None }));
        let cli = parse(&["groups", "members", "lab"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Groups {
                command: Some(GroupsCommand::Members { .. })
            }
        ));
    }

    #[test]
    fn parses_mount_options() {
        let cli = parse(&[
            "mount",
            "data/raw/",
            "Z:",
            "--driver",
            "cloud-files",
            "--port",
            "14450",
            "--read-only",
            "--no-mount",
        ])
        .unwrap();
        let Command::Mount(args) = cli.command else {
            panic!("expected mount");
        };
        assert_eq!(args.target, "data/raw/");
        assert_eq!(args.mountpoint, Some(PathBuf::from("Z:")));
        assert_eq!(args.driver, MountDriver::CloudFiles);
        assert_eq!(args.port, 14450);
        assert!(args.read_only);
        assert!(args.no_mount);
        assert!(parse(&["mount", "data", "--access-key", "AK1"]).is_err());
    }

    #[test]
    fn checks_query_options() {
        // A query needs a table, downloads only a stored result, and stores Parquet by default.
        let base = ["query", "data", "SELECT 1", "--table", "t=a.csv"];
        let Command::Query(args) = parse(&base).unwrap().command else {
            panic!("expected query");
        };
        assert_eq!(args.output_format, "parquet");
        assert!(parse(&base[..3]).is_err());
        assert!(parse(&[&base[..], &["--download", "o.parquet"]].concat()).is_err());
        let stored = [&base[..], &["--output", "data/r", "--download", "o"]].concat();
        assert!(parse(&stored).is_ok());
    }

    #[test]
    fn bounds_part_size() {
        // S3 parts are 5 MiB to 5 GiB, so copy and sync refuse sizes outside that range.
        for command in ["cp", "sync"] {
            for (size, valid) in [("4", false), ("5", true), ("5120", true), ("5121", false)] {
                let line = [command, "a", "data/a", "--part-size", size];
                assert_eq!(parse(&line).is_ok(), valid, "{command} {size}");
            }
        }
    }

    #[test]
    fn parses_scope_prefixes() {
        // Only read= and write= in any case set the permission; other text stays in the pattern.
        let scope = |raw: &str| {
            let parsed = parse_scope(raw).unwrap();
            (parsed.pattern, parsed.permission)
        };
        assert_eq!(scope("Read=b/**"), ("b/**".to_string(), "READ"));
        assert_eq!(scope("wRiTe=b/**"), ("b/**".to_string(), "WRITE"));
        assert_eq!(scope("admin=b/**"), ("admin=b/**".to_string(), "WRITE"));
        assert_eq!(scope("b/a=c"), ("b/a=c".to_string(), "WRITE"));
        assert!(parse_scope("").is_err());
        assert!(parse_scope("read=").is_err());
    }

    #[test]
    fn keeps_mount_defaults() {
        // Without options a mount picks its driver and a free port and stays writable.
        let Command::Mount(args) = parse(&["mount", "data"]).unwrap().command else {
            panic!("expected mount");
        };
        assert_eq!(
            (args.driver, args.port, args.read_only, args.no_mount),
            (MountDriver::Auto, 0, false, false)
        );
        assert_eq!(args.mountpoint, None);
        assert!(parse(&["mount", "data", "--port", "65536"]).is_err());
        assert!(parse(&["mount", "data", "--driver", "nfs"]).is_err());
    }
}
