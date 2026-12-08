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
use crate::mount::tunnel::{probe_tunnel, refreshing_tunnel, validate_mount_url};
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
    check_manual_keys(os, &args)?;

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

/// Refuses minting temporary credentials for manual-attach modes before driver dispatch.
fn check_manual_keys(os: TargetOs, args: &MountArgs) -> Result<(), CliError> {
    if args.no_mount && args.access_key.is_none() {
        return Err(CliError::usage(
            "--no-mount requires --access-key and --secret-key because a temporary 12-hour session cannot be safely attached without automatic unmount",
        ));
    }
    if matches!(os, TargetOs::Linux) && args.mountpoint.is_some() && args.access_key.is_none() {
        return Err(CliError::usage(
            "an explicit mountpoint on Linux uses manual `mount -t cifs` and requires --access-key and --secret-key; omit the mountpoint to auto-mount via gio with a temporary session key",
        ));
    }
    Ok(())
}

async fn run_smb(
    context: &mut Context<'_>,
    node_api: &Api,
    placement: &Placement,
    target: &RemotePath,
    args: &MountArgs,
    os: TargetOs,
) -> Result<(), CliError> {
    if placement.set_id.is_some() {
        return Err(CliError::usage(
            "SMB mounts only support local ordinary buckets, not distributed buckets; on Windows use --driver cloud-files instead",
        ));
    }
    if matches!(os, TargetOs::Windows { .. })
        && let Some(path) = &args.mountpoint
        && !is_drive_letter(path)
    {
        return Err(CliError::usage(
            "Windows SMB mounts require a drive letter such as Z: or no target; pass --driver cloud-files to mount into a local folder",
        ));
    }
    if let TargetOs::Windows { build } = os
        && build > 0
        && build < SMB_PORT_BUILD
        && args.port != 445
    {
        eprintln!(
            "warning: Windows build {build} is older than Windows 11 24H2 ({SMB_PORT_BUILD}) and does not support custom SMB ports; use --driver cloud-files or --port 445"
        );
    }

    validate_mount_url(node_api.base())?;
    let profile = context.profile()?;
    let config = crate::config::Config::new(Some(context.config.dir.clone()))?;
    probe_tunnel(node_api).await?;

    let credential = acquire_credential(node_api, placement, target, args).await?;
    let tunnel_profile = profile.clone();
    let tunnel = match refreshing_tunnel(node_api.base(), args.port, args.read_only, move || {
        config.load_token(&tunnel_profile)
    })
    .await
    {
        Ok(tunnel) => tunnel,
        Err(error) => {
            cleanup_credential(node_api, &credential).await;
            return Err(error);
        }
    };

    let local_addr = tunnel.local_addr();
    let spec = MountSpec {
        port: local_addr.port(),
        bucket: target.bucket.clone(),
        prefix: target.key.trim_matches('/').to_string(),
        access_key: credential.access_key.clone(),
        secret_key: credential.secret_key.clone(),
        mountpoint: args.mountpoint.clone(),
        read_only: args.read_only,
    };

    let active_mount = if args.no_mount {
        None
    } else {
        match mount_share(os, &spec).await {
            Ok(mounted) => mounted,
            Err(error) => {
                tunnel.stop().await;
                cleanup_credential(node_api, &credential).await;
                return Err(error);
            }
        }
    };
    if active_mount.is_none() && credential.ephemeral {
        tunnel.stop().await;
        cleanup_credential(node_api, &credential).await;
        return Err(CliError::usage(
            "automatic mount did not attach; pass --access-key and --secret-key to run a manual SMB tunnel (a temporary 12-hour session cannot be safely torn down without automatic unmount)",
        ));
    }

    let credentials_file = if active_mount.is_none() && os == TargetOs::Linux {
        match write_credentials_file(&spec.access_key, &spec.secret_key) {
            Ok(file) => Some(file),
            Err(error) => {
                tunnel.stop().await;
                cleanup_credential(node_api, &credential).await;
                return Err(error);
            }
        }
    } else {
        None
    };

    let share = display_url(local_addr.port(), &spec.bucket, &spec.prefix);
    let mounted_at = active_mount.as_ref().map(|mount| mount.display_target());
    let credentials_path = credentials_file.as_ref().map(|file| file.path());
    let status = SmbStatus {
        node_id: &placement.node_id,
        local_addr,
        share,
        mounted_at,
        credentials_path,
        read_only: args.read_only,
        ephemeral: credential.ephemeral,
    };
    let output_result = print_smb_status(context, os, &spec, status);
    let exit_result = match output_result {
        Ok(()) => {
            let _ = context.out.out.flush();
            match wait_mount_lifetime(credential.expires_at).await {
                MountStop::Signal => {
                    detach_active_mount(active_mount.as_ref(), &spec, true, credential.expires_at)
                        .await
                }
                MountStop::Expiring { expires_at } => {
                    eprintln!(
                        "warning: temporary SMB mount credential expires shortly; detaching mount cleanly. Re-run `aruna-cli mount` to remount or pass --access-key for a persistent key."
                    );
                    detach_before_expiry(active_mount.as_ref(), expires_at).await
                }
            }
        }
        Err(output_error) => {
            eprintln!("warning: failed to write mount status: {output_error}");
            let detach_result =
                detach_active_mount(active_mount.as_ref(), &spec, false, credential.expires_at)
                    .await;
            detach_result.and(Err(output_error))
        }
    };
    drop(credentials_file);
    tunnel.stop().await;
    if credential.ephemeral {
        let refreshed = context
            .config
            .load_token(&profile)
            .and_then(|token| Api::new(node_api.base(), Some(token)));
        cleanup_credential(refreshed.as_ref().unwrap_or(node_api), &credential).await;
    }
    exit_result
}

async fn wait_mount_lifetime(expires_at: Option<Instant>) -> MountStop {
    let Some(expiry) = expires_at else {
        wait_for_shutdown().await;
        return MountStop::Signal;
    };
    let detach_at = expiry
        .checked_sub(CREDENTIAL_DETACH_MARGIN)
        .unwrap_or(expiry);
    tokio::select! {
        _ = wait_for_shutdown() => MountStop::Signal,
        _ = tokio::time::sleep_until(tokio::time::Instant::from_std(detach_at)) => {
            MountStop::Expiring { expires_at: expiry }
        }
    }
}

async fn detach_before_expiry(
    active_mount: Option<&ActiveMount>,
    expires_at: Instant,
) -> Result<(), CliError> {
    let Some(active) = active_mount else {
        return Ok(());
    };
    let target = active.display_target();
    detach_expiring_with(
        &target,
        expires_at,
        EXPIRY_UNMOUNT_RETRY,
        || unmount_share(active),
        wait_for_shutdown,
    )
    .await
}

async fn detach_expiring_with<U, UFut, W, WFut>(
    target: &str,
    expires_at: Instant,
    retry_interval: Duration,
    mut unmount: U,
    mut wait: W,
) -> Result<(), CliError>
where
    U: FnMut() -> UFut,
    UFut: std::future::Future<Output = Result<(), CliError>>,
    W: FnMut() -> WFut,
    WFut: std::future::Future<Output = ()>,
{
    let mut warned = false;
    loop {
        match unmount().await {
            Ok(()) => return Ok(()),
            Err(error) => {
                let Some(remaining) = expires_at.checked_duration_since(Instant::now()) else {
                    eprintln!(
                        "warning: temporary SMB credential expired before {target} unmounted; stopping tunnel"
                    );
                    return Err(error);
                };
                if !warned {
                    eprintln!(
                        "warning: {target} is busy ({error}); retrying unmount until credential expiry ({}s remaining) or press Ctrl+C to force stop",
                        remaining.as_secs()
                    );
                    warned = true;
                }
                let sleep_for = remaining.min(retry_interval);
                tokio::select! {
                    _ = wait() => {
                        eprintln!(
                            "warning: forcing tunnel shutdown while {target} may still be mounted"
                        );
                        return Err(error);
                    }
                    _ = tokio::time::sleep(sleep_for) => {}
                }
            }
        }
    }
}

/// Keeps the tunnel and credentials alive until an active OS mount detaches cleanly or the user
/// explicitly forces teardown by signalling twice within [`FORCE_STOP_WINDOW`].
async fn detach_active_mount(
    active_mount: Option<&ActiveMount>,
    spec: &MountSpec,
    signaled_once: bool,
    expires_at: Option<Instant>,
) -> Result<(), CliError> {
    let Some(active) = active_mount else {
        let manual = manual_cifs_mounts(spec);
        if manual.is_empty() {
            return Ok(());
        }
        let target = manual.join(", ");
        return detach_with(
            &target,
            signaled_once,
            expires_at,
            || async move {
                let remaining = manual_cifs_mounts(spec);
                if remaining.is_empty() {
                    Ok(())
                } else {
                    Err(CliError::usage(format!(
                        "manual CIFS mount still active (run `sudo umount {}`)",
                        remaining.join(" ")
                    )))
                }
            },
            wait_for_shutdown,
        )
        .await;
    };
    let target = active.display_target();
    detach_with(
        &target,
        signaled_once,
        expires_at,
        || unmount_share(active),
        wait_for_shutdown,
    )
    .await
}

async fn detach_with<U, UFut, W, WFut>(
    target: &str,
    mut signaled_once: bool,
    expires_at: Option<Instant>,
    mut unmount: U,
    mut wait: W,
) -> Result<(), CliError>
where
    U: FnMut() -> UFut,
    UFut: std::future::Future<Output = Result<(), CliError>>,
    W: FnMut() -> WFut,
    WFut: std::future::Future<Output = ()>,
{
    loop {
        match unmount().await {
            Ok(()) => return Ok(()),
            Err(error) => {
                eprintln!("warning: could not unmount {target}: {error}");
                if !signaled_once {
                    eprintln!(
                        "warning: keeping tunnel and credentials alive; close open files and press Ctrl+C to retry unmount"
                    );
                } else {
                    eprintln!(
                        "warning: press Ctrl+C again within {}s to force stop",
                        FORCE_STOP_WINDOW.as_secs()
                    );
                }
                let failed_at = Instant::now();
                if let Some(expiry) = expires_at {
                    let detach_at = expiry
                        .checked_sub(CREDENTIAL_DETACH_MARGIN)
                        .unwrap_or(expiry);
                    tokio::select! {
                        _ = tokio::time::sleep_until(detach_at.into()) => {
                            return detach_expiring_with(target, expiry, EXPIRY_UNMOUNT_RETRY, unmount, wait).await;
                        }
                        _ = wait() => {}
                    }
                } else {
                    wait().await;
                }
                if signaled_once && failed_at.elapsed() <= FORCE_STOP_WINDOW {
                    eprintln!(
                        "warning: forcing tunnel shutdown while {target} may still be mounted"
                    );
                    return Err(error);
                }
                signaled_once = true;
            }
        }
    }
}

/// What an SMB mount reports: the serving node, the tunnel, the share and how it is mounted.
struct SmbStatus<'a> {
    node_id: &'a str,
    local_addr: std::net::SocketAddr,
    share: String,
    mounted_at: Option<String>,
    credentials_path: Option<&'a std::path::Path>,
    read_only: bool,
    ephemeral: bool,
}

fn print_smb_status(
    context: &mut Context<'_>,
    os: TargetOs,
    spec: &MountSpec,
    status: SmbStatus<'_>,
) -> Result<(), CliError> {
    let SmbStatus {
        node_id,
        local_addr,
        share,
        mounted_at,
        credentials_path,
        read_only,
        ephemeral,
    } = status;
    if context.out.json {
        context.out.json(&MountStatus {
            driver: ResolvedDriver::Smb.label(),
            bucket: &spec.bucket,
            prefix: &spec.prefix,
            node_id,
            local_addr: Some(local_addr.to_string()),
            share_url: Some(share),
            mountpoint: mounted_at,
            credentials_file: credentials_path.map(|path| path.display().to_string()),
            read_only,
        })?;
    } else {
        context.out.line(format!(
            "SMB tunnel listening on {local_addr} -> {} (node {node_id})",
            spec.bucket
        ))?;
        if let Some(location) = mounted_at {
            context.out.line(format!("Mounted at: {location}"))?;
        } else {
            context.out.line(format!(
                "Mount manually:\n  {}",
                manual_hint(os, spec, credentials_path)
            ))?;
            if let Some(path) = credentials_path {
                context.out.line(format!(
                    "Temporary SMB credentials file (mode 0600, deleted on exit): {}",
                    path.display()
                ))?;
            } else {
                context
                    .out
                    .line(format!("SMB username (access key): {}", spec.access_key))?;
            }
        }
        if ephemeral {
            context.out.line(format!(
                "Temporary SMB credential expires in {}h (detaches cleanly beforehand; pass --access-key for a persistent key).",
                CREDENTIAL_LIFETIME_SECS / 3600
            ))?;
        }
        context.out.line("Press Ctrl+C to unmount and stop.")?;
    }
    Ok(())
}

async fn run_cloud(
    context: &mut Context<'_>,
    node_api: &Api,
    placement: &Placement,
    target: &RemotePath,
    args: &MountArgs,
) -> Result<(), CliError> {
    let sync_root = match &args.mountpoint {
        Some(path) if is_drive_letter(path) => {
            return Err(CliError::usage(
                "Windows Cloud Files mounts to a local NTFS folder, not a drive letter; pass a folder path or omit it to use ~/Aruna/<bucket>",
            ));
        }
        Some(path) => path.clone(),
        None => default_folder(&target.bucket),
    };

    validate_mount_url(node_api.base())?;
    let source = open_source(node_api, placement, context.s3_endpoint.as_deref(), args).await?;
    let prefix = target.folder();
    let display_name = if prefix.is_empty() {
        format!("Aruna ({})", target.bucket)
    } else {
        format!("Aruna ({}/{})", target.bucket, prefix.trim_end_matches('/'))
    };

    let output_result = print_cloud_status(
        context,
        &target.bucket,
        prefix.trim_end_matches('/'),
        &placement.node_id,
        &sync_root,
        args.read_only,
    );
    if let Err(error) = output_result {
        source.close().await;
        return Err(error);
    }
    let _ = context.out.out.flush();

    let shutdown = CancellationToken::new();
    let signal_stop = shutdown.clone();
    let signal_task = tokio::spawn(async move {
        wait_for_shutdown().await;
        signal_stop.cancel();
    });

    let remote_id = cloud_remote_id(placement, &prefix);
    let state_dir = context.config.dir.join("cloud-files");
    let result = run_cloud_mount(
        CloudMountConfig {
            bucket: target.bucket.clone(),
            prefix,
            remote_id,
            sync_root: PathBuf::from(&sync_root),
            state_dir,
            read_only: args.read_only,
            source,
            display_name,
        },
        shutdown,
    )
    .await;
    signal_task.abort();
    result
}

fn print_cloud_status(
    context: &mut Context<'_>,
    bucket: &str,
    prefix: &str,
    node_id: &str,
    sync_root: &std::path::Path,
    read_only: bool,
) -> Result<(), CliError> {
    if context.out.json {
        context.out.json(&MountStatus {
            driver: ResolvedDriver::CloudFiles.label(),
            bucket,
            prefix,
            node_id,
            local_addr: None,
            share_url: None,
            mountpoint: Some(sync_root.display().to_string()),
            credentials_file: None,
            read_only,
        })?;
    } else {
        context.out.line(format!(
            "Windows Cloud Files sync root ready at {} -> {bucket} (node {node_id})",
            sync_root.display(),
        ))?;
        context.out.line("Press Ctrl+C to disconnect and stop.")?;
    }
    Ok(())
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scopes_ephemeral_credentials() {
        let bucket = RemotePath::parse("data").unwrap();
        assert_eq!(
            credential_scope(&bucket, false),
            ("data/**".to_string(), "WRITE")
        );
        assert_eq!(
            credential_scope(&bucket, true),
            ("data/**".to_string(), "READ")
        );
        let sub = RemotePath::parse("data/raw/run1/").unwrap();
        assert_eq!(
            credential_scope(&sub, false),
            ("data/raw/run1/**".to_string(), "WRITE")
        );
        assert_eq!(
            credential_scope(&sub, true),
            ("data/raw/run1/**".to_string(), "READ")
        );
    }

    #[tokio::test]
    async fn unmount_waits_signal() {
        let mut attempts = 0usize;
        let mut signals = 0usize;
        let outcome = detach_with(
            "/mnt/data",
            false,
            None,
            || {
                attempts += 1;
                async move {
                    if attempts == 1 {
                        Err(CliError::usage("busy"))
                    } else {
                        Ok(())
                    }
                }
            },
            || {
                signals += 1;
                async {}
            },
        )
        .await;
        assert!(outcome.is_ok());
        assert_eq!(attempts, 2);
        assert_eq!(signals, 1);

        let mut attempts = 0usize;
        let mut signals = 0usize;
        let forced = detach_with(
            "/mnt/data",
            false,
            None,
            || {
                attempts += 1;
                async { Err(CliError::usage("still busy")) }
            },
            || {
                signals += 1;
                async {}
            },
        )
        .await;
        assert!(forced.is_err());
        assert_eq!(attempts, 2);
        assert_eq!(signals, 2);
    }

    #[tokio::test]
    async fn busy_mount_expires() {
        let mut attempts = 0;
        let result = detach_with(
            "/mnt/data",
            true,
            Some(Instant::now()),
            || {
                attempts += 1;
                std::future::ready(if attempts == 1 {
                    Err(CliError::usage("busy"))
                } else {
                    Ok(())
                })
            },
            std::future::pending::<()>,
        )
        .await;
        assert!(result.is_ok());
        assert_eq!(attempts, 2);
    }

    #[tokio::test]
    async fn detaches_before_expiry() {
        let mut attempts = 0usize;
        let deadline = Instant::now() + Duration::from_secs(2);
        let outcome = detach_expiring_with(
            "/mnt/data",
            deadline,
            Duration::from_millis(20),
            || {
                attempts += 1;
                async move {
                    if attempts == 1 {
                        Err(CliError::usage("busy"))
                    } else {
                        Ok(())
                    }
                }
            },
            std::future::pending::<()>,
        )
        .await;
        assert!(outcome.is_ok());
        assert_eq!(attempts, 2);

        let expired = Instant::now() + Duration::from_millis(30);
        let failed = detach_expiring_with(
            "/mnt/data",
            expired,
            Duration::from_millis(15),
            || async { Err(CliError::usage("still busy")) },
            std::future::pending::<()>,
        )
        .await;
        assert!(failed.is_err());
    }

    #[test]
    fn scopes_remote_ids() {
        let node_a = Placement {
            bucket: "data".to_string(),
            node_id: "node-a".to_string(),
            group_id: "grp-1".to_string(),
            set_id: None,
        };
        let node_b = Placement {
            node_id: "node-b".to_string(),
            ..node_a.clone()
        };
        assert_ne!(
            cloud_remote_id(&node_a, "raw/"),
            cloud_remote_id(&node_b, "raw/")
        );
        let dist_a = Placement {
            set_id: Some("set-9".to_string()),
            ..node_a
        };
        let dist_b = Placement {
            set_id: Some("set-9".to_string()),
            ..node_b
        };
        assert_eq!(
            cloud_remote_id(&dist_a, "raw/"),
            cloud_remote_id(&dist_b, "raw/")
        );
    }

    #[test]
    fn checks_manual_keys() {
        let mut args = MountArgs {
            target: "data".to_string(),
            mountpoint: None,
            driver: crate::args::MountDriver::CloudFiles,
            port: 0,
            read_only: false,
            no_mount: true,
            access_key: None,
            secret_key: None,
        };
        assert!(check_manual_keys(TargetOs::Windows { build: 26100 }, &args).is_err());
        args.access_key = Some("AK1".to_string());
        args.secret_key = Some("SK1".to_string());
        assert!(check_manual_keys(TargetOs::Windows { build: 26100 }, &args).is_ok());

        args.no_mount = false;
        args.access_key = None;
        args.secret_key = None;
        args.mountpoint = Some(PathBuf::from("/mnt/aruna"));
        assert!(check_manual_keys(TargetOs::Linux, &args).is_err());
        assert!(check_manual_keys(TargetOs::Windows { build: 26100 }, &args).is_ok());
    }
}
