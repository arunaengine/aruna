//! Carries out outbound HTTP and mail effects and keeps the in-memory delivery backoffs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod backoff;
pub mod connection;
mod dns;
mod git_fetch;
pub mod mail;
pub mod member_read;
mod pack_unpack;
pub mod range_listing;
mod smart_http;
pub mod transfers;

use std::sync::Arc;

use aruna_core::egress::EgressPolicy;
use aruna_core::extra_roots::ExtraRoots;
use aruna_core::outbound::{
    HttpMethod, HttpPost, HttpRequest, MailRequest, OutboundEffect, OutboundError, OutboundEvent,
};

use backoff::Backoffs;
use connection::ConnectionSender;
use connection::ScreenedSender;
use mail::{MailBuilder, check_smtp, valid_address};
use mail::{MailProfiles, smtp_builder};
use member_read::{MemberClients, fetch_member};
use range_listing::list_range;

/// The outbound backend: one screened HTTP client, the mail sender of the current realm email
/// profile and the delivery backoffs. Clones share all three.
#[derive(Clone)]
pub struct OutboundHandle {
    inner: Arc<Inner>,
}

struct Inner {
    http: reqwest::Client,
    policy: EgressPolicy,
    mail: MailProfiles,
    backoffs: Backoffs,
    connections: Arc<dyn ConnectionSender>,
    roots: ExtraRoots,
    members: std::sync::OnceLock<MemberClients>,
    /// Made on the first lookup, inside the runtime that answers it.
    resolver: std::sync::OnceLock<iroh::dns::DnsResolver>,
}

impl OutboundHandle {
    /// `http` must screen every address it connects to and follow no redirect; `policy`
    /// screens a literal host before the request starts.
    pub fn new(http: reqwest::Client, policy: EgressPolicy) -> Self {
        Self::with_roots(http, policy, ExtraRoots::default())
    }

    /// Like [`OutboundHandle::new`], with mail and member requests also trusting `roots`.
    pub fn with_roots(http: reqwest::Client, policy: EgressPolicy, roots: ExtraRoots) -> Self {
        Self::screened((http, policy), smtp_builder(roots.clone()), roots)
    }

    /// Like [`OutboundHandle::new`] with another mail sender builder, as tests use.
    pub fn with_mail(http: reqwest::Client, policy: EgressPolicy, builder: MailBuilder) -> Self {
        Self::screened((http, policy), builder, ExtraRoots::default())
    }

    /// Like [`OutboundHandle::new`] with another connection sender, as tests use.
    pub fn with_connections(
        http: reqwest::Client,
        policy: EgressPolicy,
        connections: Arc<dyn ConnectionSender>,
    ) -> Self {
        let roots = ExtraRoots::default();
        Self::assembled(
            (http, policy),
            smtp_builder(roots.clone()),
            connections,
            roots,
        )
    }

    fn screened(
        (http, policy): (reqwest::Client, EgressPolicy),
        builder: MailBuilder,
        roots: ExtraRoots,
    ) -> Self {
        let connections = Arc::new(ScreenedSender {
            http: http.clone(),
            policy: policy.clone(),
        });
        Self::assembled((http, policy), builder, connections, roots)
    }

    fn assembled(
        (http, policy): (reqwest::Client, EgressPolicy),
        builder: MailBuilder,
        connections: Arc<dyn ConnectionSender>,
        roots: ExtraRoots,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                http,
                policy,
                mail: MailProfiles::new(builder),
                backoffs: Backoffs::default(),
                connections,
                roots,
                members: std::sync::OnceLock::new(),
                resolver: std::sync::OnceLock::new(),
            }),
        }
    }

    /// The clients of member requests, made on the first one.
    pub fn members(&self) -> &MemberClients {
        (self.inner.members).get_or_init(|| MemberClients::new(&self.inner.roots))
    }

    pub async fn run(&self, effect: OutboundEffect) -> OutboundEvent {
        match effect {
            OutboundEffect::Post(post) => OutboundEvent::Posted {
                result: self.post(*post).await,
            },
            OutboundEffect::Mail(request) => OutboundEvent::MailSent {
                result: self.mail(*request).await,
            },
            OutboundEffect::Backoff(request) => OutboundEvent::Backoff {
                stored: self.inner.backoffs.apply(request),
            },
            OutboundEffect::Request(request) => OutboundEvent::Answered {
                result: self.request(*request).await,
            },
            OutboundEffect::CheckSmtp(settings) => OutboundEvent::SmtpChecked {
                result: check_smtp(&settings, &self.inner.roots),
            },
            OutboundEffect::CheckAddress(address) => OutboundEvent::AddressChecked {
                valid: valid_address(&address),
            },
            OutboundEffect::RefreshMail(current) => {
                self.inner.mail.refresh(current);
                OutboundEvent::MailRefreshed
            }
            OutboundEffect::ListRange(listing) => OutboundEvent::RangeListed(Box::new(
                list_range(self.members(), *listing, &range_listing::NoSigner).await,
            )),
            OutboundEffect::MemberFetch(request) => {
                let seal = std::sync::Arc::new(member_read::NoSeal);
                let answer = fetch_member(self.members(), *request, seal).await;
                OutboundEvent::MemberAnswered(Box::new(answer))
            }
            OutboundEffect::Connection(call) => OutboundEvent::ConnectionAnswered {
                result: self.inner.connections.send(*call).await,
            },
            OutboundEffect::Dns(query) => {
                let resolver =
                    (self.inner.resolver).get_or_init(|| dns::resolver(&self.inner.roots));
                OutboundEvent::DnsAnswered {
                    result: Ok(dns::lookup(resolver, *query).await),
                }
            }
            OutboundEffect::GitFetch(request) => OutboundEvent::GitFetched {
                result: Box::pin(git_fetch::fetch_git(
                    &self.inner.http,
                    &self.inner.policy,
                    *request,
                ))
                .await,
            },
        }
    }

    async fn post(&self, post: HttpPost) -> Result<u16, OutboundError> {
        self.request(HttpRequest {
            method: HttpMethod::Post,
            url: post.url,
            headers: post.headers,
            body: post.body,
            deadline: post.deadline,
        })
        .await
    }

    async fn request(&self, call: HttpRequest) -> Result<u16, OutboundError> {
        let url = reqwest::Url::parse(&call.url)
            .map_err(|error| OutboundError::Permanent(error.to_string()))?;
        let host = url
            .host_str()
            .ok_or_else(|| OutboundError::Permanent("the URL has no host".to_string()))?;
        (self.inner.policy.check_host(host))
            .map_err(|error| OutboundError::Permanent(format!("egress screen: {error}")))?;
        let method = match call.method {
            HttpMethod::Head => reqwest::Method::HEAD,
            HttpMethod::Post => reqwest::Method::POST,
            HttpMethod::Put => reqwest::Method::PUT,
            HttpMethod::Delete => reqwest::Method::DELETE,
        };
        let mut request = self.inner.http.request(method, url).body(call.body);
        for (name, value) in call.headers {
            request = request.header(name, value);
        }
        let response = tokio::time::timeout(call.deadline, request.send())
            .await
            .map_err(|_| OutboundError::Retryable("the receiver did not answer in time".into()))?
            .map_err(|error| {
                OutboundError::Retryable(format!("request: {}", error.without_url()))
            })?;
        Ok(response.status().as_u16())
    }

    async fn mail(&self, request: MailRequest) -> Result<(), OutboundError> {
        let sender = match (self.inner.mail.cached(request.revision), request.settings) {
            (Some(sender), _) => sender,
            (None, Some(settings)) => (self.inner.mail.build(request.revision, &settings))
                .map_err(OutboundError::Permanent)?,
            (None, None) => return Err(OutboundError::NoSender),
        };
        sender.send(request.mail).await
    }
}
