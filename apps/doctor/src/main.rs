//! Runs the operator CLI and dispatches each subcommand to its handler.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![recursion_limit = "256"]

use crate::after_restore::set_next_start;
use crate::backup::{backup, restore};
use crate::bundle::{BundleSources, bundle};
use crate::cli::{
    Cli, Commands, ExploreCommands, HeartbeatCommands, IrohCommands, MetadataCommands,
    PortalCommands, RealmCommands, ReclaimCommands, TopicCommands, TopicsCommands,
};
use crate::copy::{CopyRequest, copy_database};
use crate::error::{CliError, error_text};
use crate::explorer::commands::{
    explore_entries, explore_keyspaces, print_node_state, print_topic_placements,
    print_topic_status, print_topics_list, scan_locations,
};
use crate::explorer::sql::{export_sql, run_sql};
use crate::export::export_bucket;
use crate::info::print_info;
use crate::iroh_check::print_iroh_check;
use crate::migrate::check::{CheckRequest, check_node};
use crate::migrate::compare::{CompareRequest, compare_nodes};
use crate::migrate::decide::{DecideRequest, decide_realm};
use crate::migrate::export::{ExportRequest, export_states};
use crate::migrate::take::{TakeRequest, take_decision};
use crate::migrate::{MigrateRequest, migrate_node};
use crate::portal::update_portal;
use crate::raw_export::{RawExport, export_raw};
use crate::reclaim::{print_status as reclaim_status, seed_backend};
use crate::repair::cursor_repair::{CursorRepair, repair_cursor};
use crate::repair::floor_repair::repair_floor;
use crate::repair::topic_purge::purge_topic;
use crate::report::print_report;
use crate::storage::{import, snapshot};
use crate::tokens::{create_bootstrap_token, create_oidc_token, recover_initial_admin, view_token};
use clap::Parser;
use std::process::ExitCode;

mod after_restore;
mod backup;
mod bundle;
mod cli;
mod copy;
mod error;
mod explorer;
mod export;
mod info;
mod iroh_check;
mod migrate;
mod portal;
mod raw_export;
mod reclaim;
mod repair;
mod report;
mod storage;
#[cfg(test)]
mod tests;
mod tokens;

/// Exit status of a comparison that found nothing but could not compare everything. Clap ends with 2.
const NOT_COMPARED_EXIT: u8 = 3;

#[tokio::main]
async fn main() -> ExitCode {
    match run_command().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            // The last words of a command line tool, so standard error and not tracing: the
            // operator reads the message and its causes instead of the Debug form.
            eprintln!("{}", error_text(&error));
            match error {
                CliError::NotCompared => ExitCode::from(NOT_COMPARED_EXIT),
                _ => ExitCode::FAILURE,
            }
        }
    }
}

/// Parses the command line and runs the chosen subcommand.
async fn run_command() -> Result<(), CliError> {
    aruna_storage::limits::raise_open_files();
    let args = Cli::parse();

    match args.command {
        Commands::CreateToken {
            oidc_username,
            oidc_password,
            oidc_scope,
            oidc_only,
            bootstrap_secret,
        } => {
            let token = if let Some(secret) = bootstrap_secret {
                create_bootstrap_token(oidc_username, oidc_password, oidc_scope, secret).await?
            } else {
                create_oidc_token(oidc_username, oidc_password, oidc_scope, oidc_only).await?
            };
            println!("{}", token)
        }
        Commands::ViewToken { token } => {
            let token = view_token(token).await?;
            println!("{}", token);
        }
        Commands::RecoverAdmin => {
            let secret = recover_initial_admin().await?;
            println!("{}", secret);
        }
        Commands::Snapshot {
            database_path,
            target_path,
        } => snapshot(database_path, target_path).await?,
        Commands::Explore { command } => match command {
            ExploreCommands::Keyspaces { database_path } => {
                explore_keyspaces(database_path).await?
            }
            ExploreCommands::Entries {
                database_path,
                keyspace,
            } => explore_entries(database_path, keyspace, false).await?,
            ExploreCommands::Locations {
                database_path,
                backends_path,
            } => scan_locations(database_path, backends_path).await?,
        },
        Commands::Sql {
            database_path,
            query,
            format,
        } => run_sql(database_path, query, format).await?,
        Commands::SqlExport {
            database_path,
            target_path,
            tables,
            overwrite,
        } => export_sql(database_path, target_path, tables, overwrite).await?,
        Commands::Topics { command } => match command {
            TopicsCommands::List { database_path } => print_topics_list(database_path).await?,
        },
        Commands::Topic { command } => match command {
            TopicCommands::Status { database_path, id } => {
                print_topic_status(database_path, id).await?
            }
            TopicCommands::Placements { database_path, id } => {
                print_topic_placements(database_path, id).await?
            }
            TopicCommands::Purge {
                database_path,
                id,
                apply,
            } => purge_topic(database_path, id, apply).await?,
        },
        Commands::Metadata { command } => match command {
            MetadataCommands::RepairCursor {
                database_path,
                graph,
                apply,
            } => {
                repair_cursor(CursorRepair {
                    database_path,
                    graph,
                    apply,
                })
                .await?
            }
        },
        Commands::Heartbeat { command } => match command {
            HeartbeatCommands::RepairFloor {
                database_path,
                apply,
            } => repair_floor(database_path, apply).await?,
        },
        Commands::NodeState {
            database_path,
            show_secrets,
        } => print_node_state(database_path, show_secrets).await?,
        Commands::Import {
            snapshot_path,
            target_path,
            database,
        } => import(snapshot_path, target_path, database).await?,
        Commands::Backup {
            database_dir,
            target_path,
        } => backup(database_dir, target_path).await?,
        Commands::Bundle {
            database_dir,
            target_path,
            env_file,
            backends_file,
            content_dir,
            craqle_path,
        } => {
            let content_dir = content_dir.unwrap_or_else(|| format!("{database_dir}/blobstore"));
            let craqle_path = craqle_path.unwrap_or_else(|| format!("{database_dir}/craqle"));
            let sources = BundleSources {
                database_dir: database_dir.into(),
                craqle_path: craqle_path.into(),
                content_dir: content_dir.into(),
                env_file: env_file.into(),
                backends_file: backends_file.map(Into::into),
            };
            bundle(sources, target_path).await?
        }
        Commands::Restore {
            backup_path,
            target_path,
            database,
        } => restore(backup_path, target_path, database).await?,
        Commands::AfterRestore {
            database_path,
            next_start,
        } => set_next_start(&database_path, next_start)?,
        Commands::CopyDatabase {
            from,
            to,
            database,
            craqle_path,
        } => {
            copy_database(CopyRequest {
                from,
                to,
                kind: database,
                craqle_path,
            })
            .await?
        }
        Commands::Migrate {
            from,
            to,
            craqle_path,
            sync_path,
            open_shards,
            release,
            dry_run,
        } => {
            let request = MigrateRequest {
                from,
                to,
                craqle_path,
                sync_path,
                open_shards,
                dry_run,
            };
            migrate_node(request, release).await?
        }
        Commands::Check {
            database_path,
            craqle_path,
            sync_path,
            output,
            files_at,
            hash_files,
            release,
        } => {
            check_node(CheckRequest {
                database_path,
                craqle_path,
                sync_path,
                output,
                files_at,
                hash_files,
                release,
            })
            .await?
        }
        Commands::Compare {
            files,
            shards,
            confirm,
        } => {
            let request = CompareRequest {
                files,
                shards,
                confirm,
            };
            compare_nodes(request).await?
        }
        Commands::Realm { command } => match command {
            RealmCommands::Export {
                database_path,
                output,
            } => {
                export_states(ExportRequest {
                    database_path,
                    output,
                })
                .await?
            }
            RealmCommands::Decide {
                database_path,
                files,
                output,
                confirm,
            } => {
                decide_realm(DecideRequest {
                    database_path,
                    files,
                    output,
                    confirm,
                })
                .await?
            }
            RealmCommands::Take { database_path, cut } => {
                take_decision(TakeRequest { database_path, cut }).await?
            }
        },
        Commands::Iroh { command } => match command {
            IrohCommands::Check {
                info_url,
                timeout_secs,
                token,
            } => print_iroh_check(info_url, timeout_secs, token).await?,
        },
        Commands::Portal { command } => match command {
            PortalCommands::Update {
                portal_dir,
                artifact_url,
                artifact_sha256,
                latest_website_prerelease,
            } => {
                update_portal(
                    portal_dir,
                    artifact_url,
                    artifact_sha256,
                    latest_website_prerelease,
                )
                .await?
            }
        },
        Commands::Info { token } => print_info(token).await?,
        Commands::Reclaim { command } => match command {
            ReclaimCommands::Seed {
                database_path,
                backend,
            } => seed_backend(database_path, backend).await?,
            ReclaimCommands::Status { database_path } => reclaim_status(database_path).await?,
        },
        Commands::Export {
            database_path,
            bucket,
            target_path,
        } => export_bucket(database_path, bucket, target_path).await?,
        Commands::ExportRaw {
            database_path,
            target_path,
            format,
            keyspaces,
        } => {
            export_raw(RawExport {
                database_path,
                target_path,
                format,
                keyspaces,
            })
            .await?
        }
        Commands::Report { database_path } => print_report(database_path).await?,
    };

    Ok(())
}
