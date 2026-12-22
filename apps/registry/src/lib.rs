//! Lists realms that registered themselves with a signed registration. A listing grants
//! nothing and proves no institutional identity; KPIs are self-reported.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![recursion_limit = "256"]

pub mod admin;
pub mod admin_api;
pub mod host;
pub mod resolver;
pub mod store;
pub mod verify;

use std::num::NonZeroU32;
use std::sync::Arc;

use aruna_blob::egress::EgressGuard;
use aruna_clock::unix_timestamp_secs;
use aruna_core::federation::{
    FederationError, RealmTotals, Registration, Signed, Withdrawal, valid_federation_url,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::global_id::GlobalId;
use aruna_core::structs::storage::replication::ArunaArn;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderValue, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use axum::{Json, Router};
use governor::{DefaultDirectRateLimiter, Quota, RateLimiter};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::Semaphore;
use tracing::warn;

use crate::admin::{RealmStatus, ResolveGate};
use crate::admin_api::AdminAuth;
use crate::store::{Entry, Store, StoreError, is_stale};
use crate::verify::{RouteProblem, verify_routes};

/// Writes accepted per minute across all clients, and their burst.
const WRITES_PER_MINUTE: u32 = 60;
const WRITE_BURST: u32 = 20;
/// Largest accepted totals body; a signed totals payload is a few hundred bytes.
const MAX_TOTALS_BODY: usize = 4096;
/// Registrations whose descriptor routes are fetched at the same time.
const VERIFY_SLOTS: usize = 4;
/// The registry route that resolves Aruna data w3ids.
const RESOLVE_PREFIX: &str = "/v1/resolve/";
/// The node route a resolved id goes to, under the realm's API base path.
const NODE_RESOLVE_ROUTE: &str = "resolve";

pub struct RegistryState {
    pub store: Store,
    pub egress: EgressGuard,
    pub admin_auth: AdminAuth,
    writes: DefaultDirectRateLimiter,
    verifications: Semaphore,
}

impl RegistryState {
    pub fn new(store: Store, egress: EgressGuard) -> Self {
        let quota = Quota::per_minute(NonZeroU32::new(WRITES_PER_MINUTE).expect("nonzero rate"))
            .allow_burst(NonZeroU32::new(WRITE_BURST).expect("nonzero burst"));
        Self {
            store,
            egress,
            admin_auth: AdminAuth::Disabled,
            writes: RateLimiter::direct(quota),
            verifications: Semaphore::new(VERIFY_SLOTS),
        }
    }

    pub fn with_admin(mut self, admin_auth: AdminAuth) -> Self {
        self.admin_auth = admin_auth;
        self
    }

    /// Counts one write; runs before any signature check or fetch.
    fn admit_write(&self) -> Result<(), RegistryError> {
        self.writes.check().map_err(|_| RegistryError::RateLimited)
    }

    /// Runs store work on the blocking pool, so database locks and commits never hold a
    /// request worker.
    pub(crate) async fn with_store<T, F>(self: &Arc<Self>, work: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&Store) -> Result<T, StoreError> + Send + 'static,
    {
        let state = Arc::clone(self);
        tokio::task::spawn_blocking(move || work(&state.store))
            .await
            .map_err(|_| StoreError::Poisoned)?
    }
}

#[derive(Debug, Error)]
pub enum RegistryError {
    #[error("path is not a realm id")]
    BadRealm,
    #[error("the listing cursor is not one this registry issued")]
    BadCursor,
    #[error("descriptor URLs must be HTTPS, or HTTP to a loopback host")]
    BadUrl,
    #[error("invalid descriptor: {0}")]
    BadDescriptor(FederationError),
    #[error("invalid totals: {0}")]
    BadTotals(FederationError),
    #[error("too many registry writes, retry later")]
    RateLimited,
    #[error(transparent)]
    Signature(#[from] FederationError),
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl IntoResponse for RegistryError {
    fn into_response(self) -> Response {
        let status = match &self {
            Self::BadRealm
            | Self::BadCursor
            | Self::BadUrl
            | Self::BadDescriptor(_)
            | Self::BadTotals(_) => StatusCode::BAD_REQUEST,
            Self::RateLimited => StatusCode::TOO_MANY_REQUESTS,
            Self::Store(StoreError::NotFound) => StatusCode::NOT_FOUND,
            Self::Signature(_) => StatusCode::FORBIDDEN,
            Self::Store(StoreError::Replayed | StoreError::FutureIssued) => StatusCode::CONFLICT,
            Self::Store(error) => {
                warn!(error = %error, "Registry storage failed");
                StatusCode::INTERNAL_SERVER_ERROR
            }
        };
        (status, self.to_string()).into_response()
    }
}

/// One listed realm. `verified` means both descriptor routes were reachable from the registry
/// and served the registered descriptor.
#[derive(Debug, Serialize)]
pub struct Listing {
    pub realm_id: String,
    pub registration: Signed<Registration>,
    pub received_at: u64,
    pub verified: bool,
    /// Short reasons the descriptor routes did not verify, without addresses or error chains.
    pub problems: Vec<String>,
    /// The KPIs were observed more than 24 hours ago.
    pub stale: bool,
    /// Registry-owned status; `approved` realms are resolved through w3id.org.
    pub status: RealmStatus,
    /// The latest self-reported totals; `None` for a realm that never sent any.
    pub totals: Option<RealmTotals>,
}

impl Listing {
    fn new(entry: Entry, now: u64, status: RealmStatus, totals: Option<RealmTotals>) -> Self {
        Self {
            realm_id: entry
                .registration
                .payload
                .descriptor
                .payload
                .realm_id
                .to_string(),
            stale: is_stale(&entry, now),
            received_at: entry.received_at,
            verified: entry.verified,
            problems: entry.problems.iter().map(RouteProblem::summary).collect(),
            registration: entry.registration,
            status,
            totals,
        }
    }
}

pub fn router(state: Arc<RegistryState>) -> Router {
    Router::new()
        .route("/v1/realms", get(list_realms))
        .route(
            "/v1/realms/{realm_id}",
            get(get_realm).put(put_realm).delete(delete_realm),
        )
        .route(
            "/v1/realms/{realm_id}/totals",
            put(put_totals).layer(DefaultBodyLimit::max(MAX_TOTALS_BODY)),
        )
        .merge(admin_api::router())
        .with_state(state)
}

/// The data id resolve route, which belongs to the resolver host.
pub fn resolve_router(state: Arc<RegistryState>) -> Router {
    Router::new()
        .route("/v1/resolve/{*id}", get(resolve_id))
        .with_state(state)
}

pub(crate) fn parse_realm(value: &str) -> Result<RealmId, RegistryError> {
    RealmId::from_base64(value).map_err(|_| RegistryError::BadRealm)
}

/// Public reads may come from any origin; writes get no CORS headers.
fn public(body: impl Serialize) -> Response {
    let mut response = Json(body).into_response();
    response.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    response
}

/// The registration and its descriptor must both be signed for the path realm, the descriptor
/// URLs must follow the federation URL rule and its facts the realm settings bounds.
fn check_registration(
    realm_id: &RealmId,
    signed: &Signed<Registration>,
) -> Result<(), RegistryError> {
    signed.verify(realm_id)?;
    let descriptor = &signed.payload.descriptor;
    descriptor.verify(realm_id)?;
    if !valid_federation_url(&descriptor.payload.api_url)
        || !valid_federation_url(&descriptor.payload.portal_url)
    {
        return Err(RegistryError::BadUrl);
    }
    descriptor
        .payload
        .check_facts()
        .map_err(RegistryError::BadDescriptor)
}

/// One page of the public listing.
#[derive(Debug, Default, Deserialize)]
pub struct RealmsQuery {
    /// The `x-next-cursor` header of the previous page.
    pub cursor: Option<String>,
    /// Realms per page, 1 to 1000; 100 by default.
    pub limit: Option<usize>,
}

/// The header that continues the public listing; absent on the last page.
const NEXT_CURSOR: &str = "x-next-cursor";

/// Listed and approved realms, approved first, a page at a time; hidden and retired ones are
/// left out. The body stays a list, and the `x-next-cursor` header continues it.
async fn list_realms(
    State(state): State<Arc<RegistryState>>,
    Query(query): Query<RealmsQuery>,
) -> Result<Response, RegistryError> {
    let now = unix_timestamp_secs();
    let after = (query.cursor.as_deref())
        .map(aruna_core::cursor::decode)
        .transpose()
        .map_err(|_| RegistryError::BadCursor)?;
    let limit = query.limit.unwrap_or(100).clamp(1, 1000);
    let page = move |store: &Store| store.listing_page(now, after.as_deref(), limit);
    let (listed, next) = state.with_store(page).await?;
    let listings: Vec<_> = (listed.into_iter())
        .map(|(entry, admin, totals)| Listing::new(entry, now, admin.status, totals))
        .collect();
    let mut response = public(listings);
    if let Some(next) = next
        && let Ok(value) = HeaderValue::from_str(&aruna_core::cursor::encode(next))
    {
        let headers = response.headers_mut();
        headers.insert(NEXT_CURSOR, value);
        let exposed = HeaderValue::from_static(NEXT_CURSOR);
        headers.insert(header::ACCESS_CONTROL_EXPOSE_HEADERS, exposed);
    }
    Ok(response)
}

async fn get_realm(
    State(state): State<Arc<RegistryState>>,
    Path(realm_id): Path<String>,
) -> Result<Response, RegistryError> {
    let now = unix_timestamp_secs();
    let realm_id = parse_realm(&realm_id)?;
    let found = state.with_store(move |store| match store.entry(&realm_id, now)? {
        Some(entry) => {
            let status = store.admin(&realm_id)?.status;
            Ok(Some((entry, status, store.totals(&realm_id)?)))
        }
        None => Ok(None),
    });
    match found.await? {
        Some((entry, status, totals)) => Ok(public(Listing::new(entry, now, status, totals))),
        None => Ok(StatusCode::NOT_FOUND.into_response()),
    }
}

/// The realm and the re-serialized node route path of a w3id data tail: a global id (version,
/// bucket or prefix form) or a node ARN. Anything else is refused.
fn parse_tail(tail: &str) -> Option<(RealmId, String)> {
    if tail.starts_with("arn:") {
        let arn = ArunaArn::parse(tail).ok()?;
        return Some((arn.realm_id, arn.to_string()));
    }
    let id = GlobalId::parse(&format!("/{tail}")).ok()?;
    let path = id.to_string();
    Some((id.realm_id(), path.trim_start_matches('/').to_string()))
}

/// The node `route` for `path` under the realm's API base path; only an `https` API URL without
/// user info, query or fragment qualifies, and the target never carries one either.
pub(crate) fn resolve_target(api_url: &url::Url, route: &str, path: &str) -> Option<String> {
    let usable = api_url.scheme() == "https"
        && api_url.host().is_some()
        && api_url.username().is_empty()
        && api_url.password().is_none()
        && api_url.query().is_none()
        && api_url.fragment().is_none();
    if !usable {
        return None;
    }
    let base = api_url.as_str().trim_end_matches('/');
    let target = format!("{base}/{route}/{path}");
    let parsed = url::Url::parse(&target).ok()?;
    (parsed.query().is_none() && parsed.fragment().is_none()).then_some(target)
}

/// A resolve answer; never cached, so withdrawals and endpoint changes apply at once.
fn uncached(status: StatusCode, location: Option<&str>, message: impl Into<String>) -> Response {
    let mut response = (status, message.into()).into_response();
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Some(value) = location.and_then(|location| HeaderValue::from_str(location).ok()) {
        headers.insert(header::LOCATION, value);
    }
    response
}

fn storage_unavailable(error: StoreError) -> Response {
    warn!(error = %error, "Registry storage failed");
    uncached(
        StatusCode::SERVICE_UNAVAILABLE,
        None,
        "registry unavailable",
    )
}

/// Why a retired realm's ids answer 410, naming the realm by its last known name.
pub(crate) async fn retired_message(state: &Arc<RegistryState>, realm_id: RealmId) -> String {
    let names = state.with_store(move |store| store.names(&realm_id)).await;
    match names.unwrap_or_default().last() {
        Some(record) => format!("realm {} is retired", record.name),
        None => "realm is retired".to_string(),
    }
}

/// Sends a w3id data id to its realm: 307 to the realm API's resolve route for a leased,
/// approved realm, 410 for a retired realm, 404 otherwise.
async fn resolve_id(State(state): State<Arc<RegistryState>>, uri: Uri) -> Response {
    let tail = uri.path().strip_prefix(RESOLVE_PREFIX).unwrap_or_default();
    let Some((realm_id, path)) = parse_tail(tail) else {
        return uncached(StatusCode::NOT_FOUND, None, "not an Aruna data id");
    };
    match state
        .with_store(move |store| store.may_resolve(&realm_id))
        .await
    {
        Ok(ResolveGate::Allowed) => {}
        Ok(ResolveGate::Retired) => {
            let message = retired_message(&state, realm_id).await;
            return uncached(StatusCode::GONE, None, message);
        }
        Ok(ResolveGate::Refused) => {
            return uncached(StatusCode::NOT_FOUND, None, "realm not approved");
        }
        Err(error) => return storage_unavailable(error),
    }
    let now = unix_timestamp_secs();
    let entry = match state
        .with_store(move |store| store.entry(&realm_id, now))
        .await
    {
        Ok(Some(entry)) => entry,
        Ok(None) => return uncached(StatusCode::NOT_FOUND, None, "realm not found"),
        Err(error) => return storage_unavailable(error),
    };
    let api_url = &entry.registration.payload.descriptor.payload.api_url;
    match resolve_target(api_url, NODE_RESOLVE_ROUTE, &path) {
        Some(target) => uncached(StatusCode::TEMPORARY_REDIRECT, Some(&target), ""),
        None => uncached(StatusCode::NOT_FOUND, None, "realm not publicly reachable"),
    }
}

async fn put_realm(
    State(state): State<Arc<RegistryState>>,
    Path(realm_id): Path<String>,
    Json(signed): Json<Signed<Registration>>,
) -> Result<Json<Listing>, RegistryError> {
    state.admit_write()?;
    let realm_id = parse_realm(&realm_id)?;
    check_registration(&realm_id, &signed)?;
    let now = unix_timestamp_secs();
    // Checked before the fetches too, so a replay costs no outbound requests.
    let issued_at = signed.payload.issued_at;
    let check = move |store: &Store| store.check_issued(&realm_id, issued_at, now);
    state.with_store(check).await?;
    let problems = {
        let _slot = state
            .verifications
            .acquire()
            .await
            .map_err(|_| RegistryError::Store(StoreError::Poisoned))?;
        verify_routes(&state.egress, &signed.payload.descriptor).await
    };
    let entry = Entry {
        registration: signed,
        received_at: now,
        verified: problems.is_empty(),
        problems,
    };
    let stored = state.with_store(move |store| {
        store.register(&realm_id, &entry, now)?;
        let status = store.admin(&realm_id)?.status;
        Ok((entry, status, store.totals(&realm_id)?))
    });
    let (entry, status, totals) = stored.await?;
    Ok(Json(Listing::new(entry, now, status, totals)))
}

/// Keeps a registered realm's latest totals, signed by that realm; never changes its entry.
async fn put_totals(
    State(state): State<Arc<RegistryState>>,
    Path(realm_id): Path<String>,
    Json(signed): Json<Signed<RealmTotals>>,
) -> Result<StatusCode, RegistryError> {
    state.admit_write()?;
    let realm_id = parse_realm(&realm_id)?;
    signed.verify(&realm_id)?;
    signed.payload.check().map_err(RegistryError::BadTotals)?;
    let now = unix_timestamp_secs();
    let totals = signed.payload;
    state
        .with_store(move |store| store.put_totals(&totals, now))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_realm(
    State(state): State<Arc<RegistryState>>,
    Path(realm_id): Path<String>,
    Json(signed): Json<Signed<Withdrawal>>,
) -> Result<StatusCode, RegistryError> {
    state.admit_write()?;
    let realm_id = parse_realm(&realm_id)?;
    signed.verify(&realm_id)?;
    let (issued_at, now) = (signed.payload.issued_at, unix_timestamp_secs());
    state
        .with_store(move |store| store.withdraw(&realm_id, issued_at, now))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests;
