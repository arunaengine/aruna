//! Lists and creates buckets, lists objects, searches the realm, shares paths and prints S3 access.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{Context, account, resolve_group};
use crate::args::{BucketsCommand, CredentialCommand, ShareArgs, ShareMode};
use crate::client::Api;
use crate::config::Profile;
use crate::error::{CliError, s3_error};
use crate::output::human_size;
use crate::remote::{self, BucketHit, BucketPage, RemotePath};
use crate::transfer::{self, S3_REGION};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub async fn buckets(context: &mut Context<'_>, command: BucketsCommand) -> Result<(), CliError> {
    let api = context.api()?;
    match command {
        BucketsCommand::Ls { group } => {
            let mut query = vec![("q", String::new()), ("limit", "50".to_string())];
            if let Some(group) = group {
                query.push(("group_id", resolve_group(&api, &group).await?));
            }
            let mut hits: Vec<BucketHit> = Vec::new();
            let mut failed = 0;
            let mut last_cursor: Option<String> = None;
            loop {
                let page: BucketPage = api.get("search/buckets", &query).await?;
                failed = failed.max(page.nodes_failed);
                hits.extend(page.hits);
                match page.next_cursor {
                    Some(cursor)
                        if !cursor.is_empty()
                            && last_cursor.as_deref() != Some(cursor.as_str()) =>
                    {
                        last_cursor = Some(cursor.clone());
                        query.retain(|(name, _)| *name != "cursor");
                        query.push(("cursor", cursor));
                    }
                    _ => break,
                }
            }
            if failed > 0 {
                eprintln!("warning: {failed} nodes did not answer; their buckets are missing");
            }
            let rows = hits
                .iter()
                .map(|hit| {
                    vec![
                        hit.bucket.clone(),
                        hit.group_name
                            .clone()
                            .unwrap_or_else(|| hit.group_id.clone()),
                        hit.node_id.clone(),
                        match &hit.set_id {
                            Some(_) => "distributed".to_string(),
                            None => String::new(),
                        },
                        hit.created_at.clone(),
                    ]
                })
                .collect();
            context
                .out
                .listing(&hits, &["BUCKET", "GROUP", "NODE", "KIND", "CREATED"], rows)
        }
        BucketsCommand::Create { name, group } => {
            let group_id = resolve_group(&api, &group).await?;
            let node_api = match &context.node {
                Some(node) => api.for_node(node).await?,
                None => api,
            };
            let session =
                transfer::open_session(&node_api, &group_id, context.s3_endpoint.as_deref())
                    .await?;
            let created = transfer::s3_client(&session)
                .create_bucket()
                .bucket(&name)
                .send()
                .await
                .map_err(s3_error);
            transfer::revoke_session(&node_api, &session).await;
            created?;
            let node = session.token.issuer_node.node_id;
            match context.out.json {
                true => context.out.json(&serde_json::json!({
                    "bucket": name, "group_id": group_id, "node_id": node,
                })),
                false => context
                    .out
                    .line(format!("Created bucket {name} on node {node}.")),
            }
        }
    }
}

#[derive(Serialize)]
struct Listing<'a> {
    bucket: &'a str,
    node_id: &'a str,
    prefixes: Vec<String>,
    objects: Vec<remote::ObjectEntry>,
}

pub async fn list(context: &mut Context<'_>, path: &str, recursive: bool) -> Result<(), CliError> {
    let api = context.api()?;
    let target = RemotePath::parse(path)?;
    let (placement, node_api) =
        remote::locate(&api, &target.bucket, context.node.as_deref()).await?;
    // A key without a slash may still be a folder, so it is listed as a prefix.
    let prefix = match target.key.is_empty() || target.key.ends_with('/') {
        true => target.key.clone(),
        false => format!("{}/", target.key),
    };
    let mut listing = Listing {
        bucket: &target.bucket,
        node_id: &placement.node_id,
        prefixes: Vec::new(),
        objects: Vec::new(),
    };
    let mut cursor: Option<String> = None;
    loop {
        let page = remote::list_page(
            &node_api,
            &target.bucket,
            &prefix,
            !recursive,
            cursor.clone(),
        )
        .await?;
        listing.prefixes.extend(page.prefixes);
        listing.objects.extend(page.objects);
        match page.next_cursor {
            Some(next) if !next.is_empty() && cursor.as_deref() != Some(next.as_str()) => {
                cursor = Some(next)
            }
            _ => break,
        }
    }
    if listing.objects.is_empty() && listing.prefixes.is_empty() && !target.key.is_empty() {
        // The path may name one object rather than a folder.
        if let Some(entry) = remote::find_object(&node_api, &target.bucket, &target.key).await? {
            listing.objects.push(entry);
        }
    }
    let mut rows: Vec<Vec<String>> = listing
        .prefixes
        .iter()
        .map(|prefix| vec!["PRE".into(), String::new(), String::new(), prefix.clone()])
        .collect();
    rows.extend(listing.objects.iter().map(|entry| {
        vec![
            entry.size.map(human_size).unwrap_or_default(),
            entry.last_modified.clone().unwrap_or_default(),
            entry
                .blake3()
                .map(|digest| digest.chars().take(12).collect())
                .unwrap_or_default(),
            entry.key.clone(),
        ]
    }));
    context
        .out
        .listing(&listing, &["SIZE", "MODIFIED", "BLAKE3", "KEY"], rows)
}

pub async fn search(
    context: &mut Context<'_>,
    query: &str,
    types: Option<String>,
    limit: usize,
) -> Result<(), CliError> {
    let api = context.api()?;
    let mut params = vec![("q", query.to_string()), ("limit", limit.to_string())];
    if let Some(types) = types {
        params.push(("types", types));
    }
    let answer: Value = api.get("search", &params).await?;
    if context.out.json {
        return context.out.json(&answer);
    }
    let field = |value: &Value, name: &str| value[name].as_str().unwrap_or_default().to_string();
    let mut rows = Vec::new();
    let sections = [
        ("documents", "dataset", "title", "document_id"),
        ("buckets", "bucket", "bucket", "node_id"),
        ("groups", "group", "display_name", "group_id"),
        ("users", "user", "name", "user_id"),
    ];
    for (section, kind, name, id) in sections {
        let part = &answer[section];
        for hit in part["hits"].as_array().into_iter().flatten() {
            rows.push(vec![kind.to_string(), field(hit, name), field(hit, id)]);
        }
        if let Some(failed) = part["nodes_failed"].as_u64().filter(|failed| *failed > 0) {
            eprintln!("warning: {failed} nodes did not answer for {section}; hits may be missing");
        }
    }
    context.out.listing(&answer, &["TYPE", "NAME", "ID"], rows)
}

pub async fn s3_env(
    context: &mut Context<'_>,
    group: String,
    show_secret: bool,
) -> Result<(), CliError> {
    let api = context.api()?;
    let group_id = resolve_group(&api, &group).await?;
    let node_api = match &context.node {
        Some(node) => api.for_node(node).await?,
        None => api,
    };
    let session =
        transfer::open_session(&node_api, &group_id, context.s3_endpoint.as_deref()).await?;
    if show_secret {
        eprintln!(
            "warning: anyone who sees these values can use your access until {}",
            session.token.expires_at
        );
    }
    if context.out.json {
        let mut value = serde_json::json!({
            "endpoint": session.endpoint,
            "region": S3_REGION,
            "access_key_id": session.token.access_key_id,
            "expires_at": session.token.expires_at,
            "node_id": session.token.issuer_node.node_id,
            "group_id": group_id,
        });
        if show_secret {
            value["secret_access_key"] = session.token.secret_access_key.clone().into();
            value["session_token"] = session.token.session_token.clone().into();
        }
        return context.out.json(&value);
    }
    let lines = [
        format!(
            "# S3 session of group {group_id} on node {}",
            session.token.issuer_node.node_id
        ),
        format!(
            "# valid until {}; path-style addressing",
            session.token.expires_at
        ),
        format!("export AWS_ENDPOINT_URL={}", session.endpoint),
        format!("export AWS_DEFAULT_REGION={S3_REGION}"),
        format!("export AWS_ACCESS_KEY_ID={}", session.token.access_key_id),
    ];
    for line in lines {
        context.out.line(line)?;
    }
    match show_secret {
        true => {
            context.out.line(format!(
                "export AWS_SECRET_ACCESS_KEY={}",
                session.token.secret_access_key
            ))?;
            context.out.line(format!(
                "export AWS_SESSION_TOKEN={}",
                session.token.session_token
            ))?;
        }
        false => context
            .out
            .line("# secret key and session token hidden; add --show-secret")?,
    }
    // rclone reads the AWS variables when env_auth is on.
    for line in [
        "export RCLONE_CONFIG_ARUNA_TYPE=s3".to_string(),
        "export RCLONE_CONFIG_ARUNA_PROVIDER=Other".to_string(),
        "export RCLONE_CONFIG_ARUNA_ENV_AUTH=true".to_string(),
        format!("export RCLONE_CONFIG_ARUNA_ENDPOINT={}", session.endpoint),
    ] {
        context.out.line(line)?;
    }
    Ok(())
}

#[derive(Debug, Deserialize, Serialize)]
struct ShareDetails {
    share: Value,
    token: String,
}

pub async fn share(context: &mut Context<'_>, args: ShareArgs) -> Result<(), CliError> {
    let profile = context.profile()?;
    let api = context.api()?;
    let target = RemotePath::parse(&args.path)?;
    let (placement, node_api) =
        remote::locate(&api, &target.bucket, context.node.as_deref()).await?;
    if placement.set_id.is_some() && args.mode != ShareMode::Read {
        return Err(CliError::routing(format!(
            "bucket {} is distributed; upload links are not supported for it yet",
            target.bucket
        )));
    }
    let share_target = if target.key.is_empty() {
        serde_json::json!({ "kind": "bucket", "bucket": target.bucket })
    } else if args.folder || target.key.ends_with('/') {
        serde_json::json!({ "kind": "folder", "bucket": target.bucket, "prefix": target.folder() })
    } else {
        serde_json::json!({ "kind": "object", "bucket": target.bucket, "key": target.key })
    };
    let mode = match args.mode {
        ShareMode::Read => "read",
        ShareMode::ReadUpload => "read_upload",
        ShareMode::Upload => "upload",
    };
    let mut body = serde_json::json!({ "target": share_target, "mode": mode, "label": args.label });
    if let Some(expires) = &args.expires {
        body["expires_at"] = parse_expiry(expires, chrono::Utc::now())?.into();
    }
    if let Some(password) = &args.password {
        body["password"] = password.clone().into();
    }
    // Asked first, as the token of a created share is shown only once.
    let website = share_website(&api, &profile).await?;
    let created: ShareDetails = share_request(&node_api, &body).await?;
    let link = format!(
        "{}/s/{}#{}",
        website.trim_end_matches('/'),
        placement.node_id,
        created.token
    );
    match context.out.json {
        true => context
            .out
            .json(&serde_json::json!({ "share": created.share, "url": link })),
        false => context.out.line(link),
    }
}

/// The website given at login to this realm, else the portal the realm publishes, else the API's.
async fn share_website(api: &Api, profile: &Profile) -> Result<String, CliError> {
    // An older profile does not say whether the website was given.
    if profile.website_given || profile.website != account::origin(&profile.api) {
        // Another --api can belong to another realm, where this website opens no share.
        let same_realm = api.base() == profile.api || {
            let info: Value = api.get("system/info", &[]).await?;
            let saved = profile.realm_id.as_deref();
            saved.is_some_and(|realm| info["node"]["realm_id"] == realm)
        };
        if same_realm {
            return Ok(profile.website.clone());
        }
    }
    let portal = match api.get::<Value>("system/realm/descriptor", &[]).await {
        Ok(descriptor) => descriptor["payload"]["portal_url"]
            .as_str()
            .map(String::from),
        Err(CliError::Api(error)) if error.status == 404 => None,
        Err(error) => return Err(error),
    };
    Ok(portal.unwrap_or_else(|| {
        eprintln!(
            "note: the realm publishes no portal address, so the link uses the API's; \
             sign in again with --website <url> to name the portal"
        );
        account::origin(api.base())
    }))
}

async fn share_request(api: &Api, body: &Value) -> Result<ShareDetails, CliError> {
    api.send(Method::POST, "shares", body).await
}

#[derive(Deserialize)]
struct IssuedCredential {
    access_key_id: String,
    access_secret: String,
}

/// Issues a service account credential on the chosen node and prints its secret once.
pub async fn s3_credential(
    context: &mut Context<'_>,
    command: CredentialCommand,
) -> Result<(), CliError> {
    let CredentialCommand::Create {
        group,
        account,
        expires,
        paths,
    } = command;
    let api = context.api()?;
    let group_id = resolve_group(&api, &group).await?;
    let node_api = match &context.node {
        Some(node) => api.for_node(node).await?,
        None => api,
    };
    let mut body = serde_json::json!({});
    if let Some(expires) = &expires {
        body["expires_in_seconds"] = lifetime_secs(expires, chrono::Utc::now())?.into();
    }
    if !paths.is_empty() {
        let scopes = paths.iter().map(
            |scope| serde_json::json!({ "pattern": scope.pattern, "permission": scope.permission }),
        );
        body["path_restrictions"] = scopes.collect::<Vec<_>>().into();
    }
    // Looked up first: once the credential exists, its secret must reach the caller.
    let fallback = context.s3_endpoint.as_deref();
    let endpoint = transfer::node_endpoint(&node_api, fallback, node_api.base()).await;
    let path = format!("access/groups/{group_id}/service-accounts/{account}/credentials");
    let issued: IssuedCredential = node_api.send(Method::POST, &path, &body).await?;
    eprintln!("warning: the secret is shown only now; anyone who sees it can use the credential");
    let endpoint = endpoint.ok();
    if context.out.json {
        return context.out.json(&serde_json::json!({
            "endpoint": endpoint,
            "region": S3_REGION,
            "group_id": group_id,
            "account_id": account,
            "access_key_id": issued.access_key_id,
            "secret_access_key": issued.access_secret,
        }));
    }
    let lines = [
        format!("# S3 credential of {account} in group {group_id}; valid only on this node"),
        match endpoint {
            Some(endpoint) => format!("endpoint: {endpoint}"),
            None => "# this node publishes no S3 endpoint; pass --s3-endpoint".to_string(),
        },
        format!("region: {S3_REGION}"),
        format!("access_key_id: {}", issued.access_key_id),
        format!("secret_access_key: {}", issued.access_secret),
    ];
    for line in lines {
        context.out.line(line)?;
    }
    Ok(())
}

/// Whole seconds from `now` until `raw`, a lifetime or a time as `parse_expiry` reads them.
fn lifetime_secs(raw: &str, now: chrono::DateTime<chrono::Utc>) -> Result<i64, CliError> {
    let now = chrono::SubsecRound::trunc_subsecs(now, 0);
    let end = parse_expiry(raw, now)?;
    let end = chrono::DateTime::parse_from_rfc3339(&end)
        .map_err(|error| CliError::usage(format!("{raw}: {error}")))?;
    let seconds = (end.with_timezone(&chrono::Utc) - now).num_seconds();
    if seconds <= 0 {
        return Err(CliError::usage(format!("{raw} is not in the future")));
    }
    Ok(seconds)
}

/// An RFC 3339 time, or a lifetime such as `7d`, `12h` or `30m` from `now`.
pub fn parse_expiry(raw: &str, now: chrono::DateTime<chrono::Utc>) -> Result<String, CliError> {
    let invalid = || {
        CliError::usage(format!(
            "{raw} is neither a lifetime like 7d nor an RFC 3339 time"
        ))
    };
    if let Ok(time) = chrono::DateTime::parse_from_rfc3339(raw) {
        return Ok(time
            .with_timezone(&chrono::Utc)
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
    }
    let Some(unit) = raw.chars().last() else {
        return Err(invalid());
    };
    let number = &raw[..raw.len() - unit.len_utf8()];
    let amount: i64 = number.parse().map_err(|_| invalid())?;
    let span = match unit {
        'd' => chrono::Duration::try_days(amount),
        'h' => chrono::Duration::try_hours(amount),
        'm' => chrono::Duration::try_minutes(amount),
        _ => None,
    }
    .filter(|span| *span > chrono::Duration::zero())
    .ok_or_else(invalid)?;
    let time = now.checked_add_signed(span).ok_or_else(invalid)?;
    Ok(time.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The origin of a node in the realm `asked`, which publishes `portal`.
    async fn asked_node(portal: Option<&'static str>) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = [0u8; 4096];
                let read = stream.read(&mut request).await.unwrap();
                let info = String::from_utf8_lossy(&request[..read]).contains("/system/info ");
                let (status, body) = match (info, portal) {
                    (true, _) => (200, serde_json::json!({ "node": { "realm_id": "asked" } })),
                    (false, Some(portal)) => {
                        let payload = serde_json::json!({ "portal_url": portal });
                        (200, serde_json::json!({ "payload": payload }))
                    }
                    (false, None) => (404, Value::Null),
                };
                let body = body.to_string();
                let length = body.len();
                let reply = format!(
                    "HTTP/1.1 {status} Reply\r\nconnection: close\r\n\
                     content-length: {length}\r\n\r\n{body}"
                );
                stream.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        origin
    }

    /// The website of a share link at the node `asked` for a saved login.
    async fn linked_website(asked: &str, login: Value) -> String {
        let profile = serde_json::from_value(login).unwrap();
        let api = Api::new(asked, None).unwrap();
        share_website(&api, &profile).await.unwrap()
    }

    #[tokio::test]
    async fn given_website_wins() {
        // Also when it is the address of the API, and at another node of the same realm.
        let asked = asked_node(Some("https://portal.example")).await;
        let own = serde_json::json!({ "api": format!("{asked}/api/v1/"), "website": asked,
            "website_given": true, "realm_id": "asked" });
        assert_eq!(linked_website(&asked, own).await, asked);
        let sibling = serde_json::json!({ "api": "https://saved.example/api/v1/",
            "website": "https://saved.example", "website_given": true, "realm_id": "asked" });
        let website = linked_website(&asked, sibling).await;
        assert_eq!(website, "https://saved.example");
    }

    #[tokio::test]
    async fn older_login_counts() {
        // A login saved without the mark names a website when it differs from the API's address.
        let asked = asked_node(Some("https://portal.example")).await;
        for (website, expected) in [
            ("https://www.example", "https://www.example"),
            (asked.as_str(), "https://portal.example"),
        ] {
            let login = serde_json::json!({ "api": format!("{asked}/api/v1/"),
                "website": website, "realm_id": "asked" });
            assert_eq!(linked_website(&asked, login).await, expected);
        }
    }

    #[tokio::test]
    async fn other_realm_portal() {
        // The website of the saved login opens no share of another realm.
        let asked = asked_node(Some("https://portal.example")).await;
        let login = serde_json::json!({ "api": "https://saved.example/api/v1/",
            "website": "https://www.saved.example", "website_given": true, "realm_id": "saved" });
        let website = linked_website(&asked, login).await;
        assert_eq!(website, "https://portal.example");
    }

    #[tokio::test]
    async fn fallback_follows_api() {
        // The realm of another --api publishes no portal, and the saved login names another realm.
        let asked = asked_node(None).await;
        for website in ["https://saved.example", "https://www.saved.example"] {
            let login = serde_json::json!({ "api": "https://saved.example/api/v1/",
                "website": website, "realm_id": "saved" });
            assert_eq!(linked_website(&asked, login).await, asked);
        }
    }

    #[test]
    fn lifetime_in_seconds() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-11-01T10:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        assert_eq!(lifetime_secs("365d", now).unwrap(), 31_536_000);
        assert_eq!(lifetime_secs("2026-11-01T11:00:00Z", now).unwrap(), 3_600);
        assert!(lifetime_secs("2026-11-01T09:00:00Z", now).is_err());
        let fractional = now + chrono::Duration::milliseconds(500);
        assert_eq!(lifetime_secs("1m", fractional).unwrap(), 60);
    }

    #[test]
    fn parses_share_expiry() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-11-01T10:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        assert_eq!(parse_expiry("7d", now).unwrap(), "2026-11-08T10:00:00Z");
        assert_eq!(parse_expiry("30m", now).unwrap(), "2026-11-01T10:30:00Z");
        assert_eq!(
            parse_expiry("2026-12-01T00:00:00+01:00", now).unwrap(),
            "2026-11-30T23:00:00Z"
        );
        for bad in ["", "7", "0d", "-1h", "7w", "soon"] {
            assert!(parse_expiry(bad, now).is_err(), "{bad}");
        }
    }
}
