//! Runs `aruna-cli mount`: HTTPS SMB tunnel on all OSes and Windows Cloud Files on Windows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::path::PathBuf;
use std::time::{Duration, Instant};

use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::Context;
use crate::args::MountArgs;
use crate::client::Api;
use crate::error::CliError;
use crate::mount::cloud::{CloudMountConfig, run_cloud_mount};
use crate::mount::helper::{
    ActiveMount, MountSpec, default_folder, display_url, is_drive_letter, manual_cifs_mounts,
    manual_hint, mount_share, unmount_share, write_credentials_file,
};
use crate::mount::s3_store::S3Source;
use crate::mount::tunnel::{TunnelConfig, probe_tunnel, start_tunnel, validate_mount_url};
use crate::mount::{ResolvedDriver, SMB_PORT_BUILD, TargetOs, current_os, select_driver};
use crate::remote::{self, Placement, RemotePath};
use crate::transfer::{self, S3_REGION};

/// Lifetime of an ephemeral S3 credential minted specifically for one SMB tunnel mount (12 hours).
const CREDENTIAL_LIFETIME_SECS: u64 = 12 * 60 * 60;
/// Safety margin before credential expiry at which the CLI cleanly detaches an ephemeral mount.
const CREDENTIAL_DETACH_MARGIN: Duration = Duration::from_secs(5 * 60);
/// Pause between automatic unmount retries while detaching before credential expiry.
const EXPIRY_UNMOUNT_RETRY: Duration = Duration::from_secs(5);
/// Window in which a second shutdown signal forces teardown even if the OS mount is still busy.
const FORCE_STOP_WINDOW: Duration = Duration::from_secs(3);

#[derive(Debug, Deserialize)]
struct CreatedCredential {
    access_key_id: String,
    access_secret: String,
}

struct MountCredential {
    access_key: String,
    secret_key: String,
    ephemeral: bool,
    expires_at: Option<Instant>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MountStop {
    Signal,
    Expiring { expires_at: Instant },
}

#[derive(Serialize)]
struct MountStatus<'a> {
    driver: &'a str,
    bucket: &'a str,
    prefix: &'a str,
    node_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    local_addr: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    share_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mountpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    credentials_file: Option<String>,
    read_only: bool,
}

pub async fn mount(context: &mut Context<'_>, args: MountArgs) -> Result<(), CliError> {
    let target = RemotePath::parse(&args.target)?;
    let os = current_os();
    let driver = select_driver(args.driver, os, args.mountpoint.as_deref())?;

    let api = context.api()?;
    validate_mount_url(api.base())?;
    let (placement, node_api) =
        remote::locate(&api, &target.bucket, context.node.as_deref()).await?;
    validate_mount_url(node_api.base())?;

    match driver {
        ResolvedDriver::Smb => run_smb(context, &node_api, &placement, &target, &args, os).await,
        ResolvedDriver::CloudFiles => {
            run_cloud(context, &node_api, &placement, &target, &args).await
        }
    }
}

async fn run_smb(_: &mut Context<'_>, _: &Api, _: &Placement, _: &RemotePath, _: &MountArgs, _: TargetOs) -> Result<(), CliError> { Err(CliError::usage("pending")) }
async fn run_cloud(_: &mut Context<'_>, _: &Api, _: &Placement, _: &RemotePath, _: &MountArgs) -> Result<(), CliError> { Err(CliError::usage("pending")) }
async fn wait_for_shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).ok();
        let mut hangup = signal(SignalKind::hangup()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                match terminate.as_mut() {
                    Some(stream) => {
                        let _ = stream.recv().await;
                    }
                    None => std::future::pending::<()>().await,
                }
            } => {}
            _ = async {
                match hangup.as_mut() {
                    Some(stream) => {
                        let _ = stream.recv().await;
                    }
                    None => std::future::pending::<()>().await,
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn open_source(
    node_api: &Api,
    placement: &Placement,
    fallback: Option<&str>,
    args: &MountArgs,
) -> Result<S3Source, CliError> {
    if let Some(url) = fallback {
        validate_mount_url(url)?;
    }
    if let (Some(access_key), Some(secret_key)) = (&args.access_key, &args.secret_key) {
        let endpoint = transfer::node_endpoint(node_api, fallback, &placement.node_id).await?;
        validate_mount_url(&endpoint)?;
        let credentials = Credentials::new(access_key, secret_key, None, None, "aruna-cli-mount");
        let config = aws_sdk_s3::config::Builder::new()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(S3_REGION))
            .endpoint_url(&endpoint)
            .force_path_style(true)
            .credentials_provider(credentials)
            .build();
        return Ok(S3Source::from_client(aws_sdk_s3::Client::from_conf(config)));
    }
    let access =
        transfer::S3Access::open(node_api, &placement.group_id, fallback, args.read_only).await?;
    if let Err(error) = validate_mount_url(access.endpoint()) {
        access.revoke().await;
        return Err(error);
    }
    Ok(S3Source::from_session(access))
}

fn cloud_remote_id(placement: &Placement, prefix: &str) -> String {
    match &placement.set_id {
        Some(set_id) => format!(
            "distributed\0{set_id}\0{}\0{}\0{prefix}",
            placement.group_id, placement.bucket
        ),
        None => format!(
            "node\0{}\0{}\0{}\0{prefix}",
            placement.node_id, placement.group_id, placement.bucket
        ),
    }
}

fn credential_scope(target: &RemotePath, read_only: bool) -> (String, &'static str) {
    let prefix = target.key.trim_matches('/');
    let pattern = if prefix.is_empty() {
        format!("{}/**", target.bucket)
    } else {
        format!("{}/{prefix}/**", target.bucket)
    };
    let permission = if read_only { "READ" } else { "WRITE" };
    (pattern, permission)
}

async fn acquire_credential(
    node_api: &Api,
    placement: &Placement,
    target: &RemotePath,
    args: &MountArgs,
) -> Result<MountCredential, CliError> {
    if let (Some(access_key), Some(secret_key)) = (&args.access_key, &args.secret_key) {
        return Ok(MountCredential {
            access_key: access_key.clone(),
            secret_key: secret_key.clone(),
            ephemeral: false,
            expires_at: None,
        });
    }
    let minted_at = Instant::now();
    let (pattern, permission) = credential_scope(target, args.read_only);
    let body = serde_json::json!({
        "group_id": placement.group_id,
        "expires_in_seconds": CREDENTIAL_LIFETIME_SECS,
        "path_restrictions": [{
            "pattern": pattern,
            "permission": permission,
        }],
    });
    let created: CreatedCredential = node_api
        .send(Method::POST, "access/credentials", &body)
        .await?;
    Ok(MountCredential {
        access_key: created.access_key_id,
        secret_key: created.access_secret,
        ephemeral: true,
        expires_at: Some(minted_at + Duration::from_secs(CREDENTIAL_LIFETIME_SECS)),
    })
}

async fn cleanup_credential(node_api: &Api, credential: &MountCredential) {
    if !credential.ephemeral {
        return;
    }
    let path = format!("access/credentials/{}", credential.access_key);
    if let Err(error) = node_api.delete(&path).await {
        eprintln!(
            "warning: mount credential {} was not revoked: {error}",
            credential.access_key
        );
    }
}

