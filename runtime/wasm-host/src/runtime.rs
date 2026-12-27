//! Compiles, caches and runs plugin components under node admission and per-run budgets.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use lru::LruCache;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use wasmtime::component::types::ComponentItem;
use wasmtime::component::{
    Component, ComponentNamedList, HasSelf, InstancePre, Lift, Linker, Lower,
};
use wasmtime::{Config, Engine, Store, Trap, UpdateDeadline};

use aruna_plugin_contract::artifact::{ArtifactDigest, SectionError, read_manifest};
use aruna_plugin_contract::calls::{
    Document, Entry, ErrorKind, HostError, Intent, Listing, ObjectInfo, ObjectPage, Response,
};
use aruna_plugin_contract::manifest::{Manifest, ManifestError};
use aruna_plugin_contract::permission::Permission;

use crate::broker::{Broker, CallContext, MetadataPatch, SendRequest, StatePut};
use crate::host::wit::aruna::plugin::types::{Failure, Field, Invocation as GuestCall, Trigger};
use crate::host::{Exceeded, Grants, Limit, Session, wit};
use crate::limits::{Limits, RuntimeConfig};

/// Time between two epoch ticks; a running guest yields to the executor on each tick.
const TICK: std::time::Duration = std::time::Duration::from_millis(10);
/// Live component handles per store, including async subtasks and waitables.
const MAX_HANDLES: usize = 1_024;
const MAX_TRAP_TEXT: usize = 512;
/// The export every run calls; the code picks its function by the invocation's trigger.
const HANDLE_EXPORT: &str = "handle";
/// The export that lists the triggers the code registered functions for.
const TRIGGERS_EXPORT: &str = "triggers";

type HandleParams = (GuestCall,);
type HandleResult = (Result<Option<String>, Failure>,);
type TriggersResult = (Vec<String>,);

/// One run of a trigger with its pinned identity, settings, grants and budget.
#[derive(Clone, Debug)]
pub struct Invocation {
    pub run: String,
    pub install: String,
    pub group: String,
    /// The install's settings as a JSON object.
    pub settings: String,
    pub trigger: Trigger,
    /// Permissions granted at all; the broker checks each resource.
    pub permissions: BTreeSet<Permission>,
    /// Connections granted to send through.
    pub connections: BTreeSet<String>,
    pub limits: Limits,
    pub cancel: CancellationToken,
}

/// Why a run produced no result. Guest failures carry the guest's class.
#[derive(Debug, thiserror::Error)]
pub enum InvokeError {
    #[error("plugin reported a {:?} failure: {}", .0.kind, .0.message)]
    Guest(Failure),
    #[error("plugin trapped: {0}")]
    Trap(String),
    #[error("plugin exceeded its {0} limit")]
    Limit(Limit),
    #[error("plugin exceeded its time limit")]
    Timeout,
    #[error("plugin run was cancelled")]
    Cancelled,
    #[error("plugin runtime has no free run slot")]
    Overloaded,
    #[error("plugin runtime is closed")]
    Closed,
}

/// Why an artifact cannot be compiled.
#[derive(Debug, thiserror::Error)]
pub enum CompileError {
    #[error("artifact has {size} bytes, more than the limit of {limit}")]
    TooLarge { size: usize, limit: usize },
    #[error(transparent)]
    Section(#[from] SectionError),
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    #[error("the `handle` or `triggers` export is missing or has the wrong type: {0}")]
    Export(String),
    #[error("artifact does not compile: {0}")]
    Wasm(String),
    #[error("plugin runtime is closed")]
    Closed,
}

/// A compiled, checked artifact ready for independent runs.
pub struct Compiled {
    pub digest: ArtifactDigest,
    pub manifest: Manifest,
    pre: InstancePre<Session>,
}

/// The stack of one plugin run. The node's work for a call of the plugin runs on it too, and an
/// overflow would end the whole node.
const STACK_BYTES: usize = 4 * 1024 * 1024;

/// The node plugin runtime. Cloning shares the engine, cache and admission slots.
#[derive(Clone)]
pub struct Runtime {
    inner: Arc<Inner>,
}

struct Inner {
    engine: Engine,
    linker: Linker<Session>,
    config: RuntimeConfig,
    cache: Mutex<LruCache<ArtifactDigest, Arc<Compiled>>>,
    runs: Arc<Semaphore>,
    compiles: Arc<Semaphore>,
    tracker: TaskTracker,
}

impl Runtime {
    /// Builds the engine and host linker: the plugin imports, and WASI for toolchains that need
    /// it, with no files, environment, arguments or network.
    pub fn new(config: RuntimeConfig) -> Result<Self, CompileError> {
        let mut engine_config = Config::new();
        engine_config.consume_fuel(true);
        engine_config.epoch_interruption(true);
        engine_config.async_stack_size(STACK_BYTES);
        let engine = Engine::new(&engine_config).map_err(wasm_error)?;
        spawn_ticker(&engine);
        let mut linker = Linker::new(&engine);
        wit::Plugin::add_to_linker::<Session, HasSelf<Session>>(&mut linker, |session| session)
            .map_err(wasm_error)?;
        wasmtime_wasi::p2::add_to_linker_async(&mut linker).map_err(wasm_error)?;
        crate::host::bounded_wasi(&mut linker).map_err(wasm_error)?;
        let cache = NonZeroUsize::new(config.cache).unwrap_or(NonZeroUsize::MIN);
        Ok(Self {
            inner: Arc::new(Inner {
                engine,
                linker,
                runs: Arc::new(Semaphore::new(config.invocations)),
                compiles: Arc::new(Semaphore::new(config.compiles.max(1))),
                cache: Mutex::new(LruCache::new(cache)),
                tracker: TaskTracker::new(),
                config,
            }),
        })
    }

    /// Checks and compiles `bytes` on a blocking thread, at most `compiles` at a time
    /// on this node. The size is checked first and the digest computed once, off the async
    /// workers. Never runs guest code.
    pub async fn prepare(&self, bytes: Vec<u8>) -> Result<Arc<Compiled>, CompileError> {
        self.within_limit(&bytes)?;
        let hashed = tokio::task::spawn_blocking(move || {
            let digest = ArtifactDigest::of(&bytes);
            (bytes, digest)
        });
        let (bytes, digest) = hashed
            .await
            .map_err(|err| CompileError::Wasm(err.to_string()))?;
        if let Some(compiled) = self.inner.cached(&digest) {
            return Ok(compiled);
        }
        let slot = self
            .inner
            .compiles
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| CompileError::Closed)?;
        let runtime = self.clone();
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            runtime.build(&bytes, digest)
        })
        .await
        .map_err(|err| CompileError::Wasm(err.to_string()))?
    }

    /// Checks and compiles `bytes` on the calling thread, without node admission.
    pub fn compile(&self, bytes: &[u8]) -> Result<Arc<Compiled>, CompileError> {
        self.within_limit(bytes)?;
        self.build(bytes, ArtifactDigest::of(bytes))
    }

    fn within_limit(&self, bytes: &[u8]) -> Result<(), CompileError> {
        let limit = self.inner.config.max_artifact;
        if bytes.len() > limit {
            return Err(CompileError::TooLarge {
                size: bytes.len(),
                limit,
            });
        }
        Ok(())
    }

    /// Compiles checked `bytes` whose digest is `digest`, unless the cache holds them by now.
    fn build(&self, bytes: &[u8], digest: ArtifactDigest) -> Result<Arc<Compiled>, CompileError> {
        let inner = &self.inner;
        if let Some(compiled) = inner.cached(&digest) {
            return Ok(compiled);
        }
        let manifest = read_manifest(bytes)?;
        let component = Component::new(&inner.engine, bytes).map_err(wasm_error)?;
        let ty = component.component_type();
        let instances = ty.imports(&inner.engine).filter_map(|(name, item)| {
            matches!(item.ty, ComponentItem::ComponentInstance(_)).then_some(name)
        });
        manifest.check_imports(instances)?;
        let export = |name: &str| match ty.get_export(&inner.engine, name).map(|e| e.ty) {
            Some(ComponentItem::ComponentFunc(func)) => Ok(func),
            _ => Err(CompileError::Export(format!("no function export `{name}`"))),
        };
        let instance = ty.instance_type();
        (export(HANDLE_EXPORT)?.typecheck::<HandleParams, HandleResult>(&instance))
            .map_err(|err| CompileError::Export(err.to_string()))?;
        (export(TRIGGERS_EXPORT)?.typecheck::<(), TriggersResult>(&instance))
            .map_err(|err| CompileError::Export(err.to_string()))?;
        let pre = inner
            .linker
            .instantiate_pre(&component)
            .map_err(wasm_error)?;
        let compiled = Arc::new(Compiled {
            digest: digest.clone(),
            manifest,
            pre,
        });
        inner.lock_cache().put(digest, compiled.clone());
        Ok(compiled)
    }

    /// Runs one trigger in a fresh instance and store. Any trap, budget or deadline ends it
    /// without a result, but only after its started writes recorded their outcome.
    pub async fn invoke(
        &self,
        compiled: &Compiled,
        call: Invocation,
        broker: Arc<dyn Broker>,
    ) -> Result<Option<String>, InvokeError> {
        let limits = call.limits.within(&self.inner.config.ceiling);
        let input = call.run.len() + call.install.len() + call.group.len() + call.settings.len();
        if input + trigger_size(&call.trigger) > limits.input {
            return Err(InvokeError::Limit(Limit::Input));
        }
        let _permit = acquire(&self.inner.runs)?;
        let _token = self.inner.tracker.token();
        let cx = CallContext {
            run: call.run.clone(),
            install: call.install.clone(),
            max_bytes: limits.call_bytes,
        };
        let writes = TaskTracker::new();
        let declared = &compiled.manifest.connections;
        let connections = (call.connections.into_iter())
            .filter(|name| declared.contains_key(name))
            .collect();
        let grants = Grants {
            permissions: call.permissions,
            connections,
        };
        let trackers = (self.inner.tracker.clone(), writes.clone());
        let session = Session::new(broker, cx, grants, trackers, limits);
        let params = (GuestCall {
            run: call.run,
            install: call.install,
            group: call.group,
            settings: call.settings,
            trigger: call.trigger,
        },);
        let ended: Result<HandleResult, _> =
            (self.run(compiled, session, HANDLE_EXPORT, params, &call.cancel)).await;
        // Started writes record their outcome before any end of this run is reported.
        writes.close();
        writes.wait().await;
        match ended?.0 {
            Ok(Some(output)) if output.len() > limits.output => {
                Err(InvokeError::Limit(Limit::Output))
            }
            Ok(output) => Ok(output),
            Err(failure) if failure.message.len() > limits.output => {
                Err(InvokeError::Limit(Limit::Output))
            }
            Err(failure) => Err(InvokeError::Guest(failure)),
        }
    }

    /// The triggers the code registered functions for, asked of a fresh instance that is granted
    /// nothing; `build` checks them against the manifest.
    pub async fn triggers(&self, compiled: &Compiled) -> Result<BTreeSet<String>, InvokeError> {
        let limits = Limits::default().within(&self.inner.config.ceiling);
        let _permit = acquire(&self.inner.runs)?;
        let cx = CallContext {
            run: String::new(),
            install: String::new(),
            max_bytes: limits.call_bytes,
        };
        let grants = Grants {
            permissions: BTreeSet::new(),
            connections: BTreeSet::new(),
        };
        let trackers = (self.inner.tracker.clone(), TaskTracker::new());
        let session = Session::new(Arc::new(Refusing), cx, grants, trackers, limits);
        let cancel = CancellationToken::new();
        let (names,): TriggersResult =
            (self.run(compiled, session, TRIGGERS_EXPORT, (), &cancel)).await?;
        Ok(names.into_iter().collect())
    }

    /// Stops admitting new runs and compilations; running ones continue.
    pub fn close(&self) {
        self.inner.runs.close();
        self.inner.compiles.close();
        self.inner.tracker.close();
    }

    /// Waits until every admitted run and its writes have finished, after [`Runtime::close`].
    pub async fn drain(&self) {
        self.inner.tracker.wait().await;
    }

    /// Advances the engine epoch once, as the ticker does, so tests can place a tick exactly.
    #[doc(hidden)]
    pub fn tick_epoch(&self) {
        self.inner.engine.increment_epoch();
    }

    async fn run<P, R>(
        &self,
        compiled: &Compiled,
        session: Session,
        export: &str,
        params: P,
        cancel: &CancellationToken,
    ) -> Result<R, InvokeError>
    where
        P: ComponentNamedList + Lower + Send + Sync,
        R: ComponentNamedList + Lift + Send + Sync + 'static,
    {
        let limits = session.limits();
        let mut store = Store::new(&self.inner.engine, session);
        store.limiter(|session| session);
        // Each epoch tick yields to the executor, so deadlines and cancellation are observed.
        store.set_epoch_deadline(1);
        store.epoch_deadline_callback(|_| Ok(UpdateDeadline::Yield(1)));
        store.set_hostcall_fuel(limits.call_bytes);
        store.set_max_component_handles(MAX_HANDLES);
        store
            .set_fuel(limits.fuel)
            .map_err(|err| InvokeError::Trap(err.to_string()))?;
        let work = async {
            let instance = compiled.pre.instantiate_async(&mut store).await?;
            let func = instance.get_typed_func::<P, R>(&mut store, export)?;
            func.call_async(&mut store, params).await
        };
        let outcome = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(InvokeError::Cancelled),
            result = tokio::time::timeout(limits.wall, work) => result,
        };
        match outcome {
            Err(_) => Err(InvokeError::Timeout),
            Ok(Ok(value)) => Ok(value),
            Ok(Err(err)) => Err(classify(&err, store.data())),
        }
    }
}

impl Inner {
    fn lock_cache(&self) -> std::sync::MutexGuard<'_, LruCache<ArtifactDigest, Arc<Compiled>>> {
        self.cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn cached(&self, digest: &ArtifactDigest) -> Option<Arc<Compiled>> {
        self.lock_cache().get(digest).cloned()
    }
}

/// The broker of a build-time call: the code may list its triggers, never reach the node.
struct Refusing;

fn refused() -> HostError {
    HostError::new(
        ErrorKind::Unavailable,
        "host calls are only possible inside a handler",
    )
}

#[async_trait::async_trait]
impl Broker for Refusing {
    async fn metadata_get(&self, _: &CallContext, _: &str) -> Result<Document, HostError> {
        Err(refused())
    }

    async fn metadata_list(
        &self,
        _: &CallContext,
        _: Option<String>,
    ) -> Result<Listing, HostError> {
        Err(refused())
    }

    async fn metadata_patch(&self, _: &CallContext, _: MetadataPatch) -> Result<String, HostError> {
        Err(refused())
    }

    async fn objects_info(
        &self,
        _: &CallContext,
        _: &str,
        _: Option<String>,
    ) -> Result<ObjectInfo, HostError> {
        Err(refused())
    }

    async fn objects_list(
        &self,
        _: &CallContext,
        _: &str,
        _: Option<String>,
    ) -> Result<ObjectPage, HostError> {
        Err(refused())
    }

    async fn connection_send(
        &self,
        _: &CallContext,
        _: SendRequest,
    ) -> Result<Response, HostError> {
        Err(refused())
    }

    async fn state_get(&self, _: &CallContext, _: &str) -> Result<Option<Entry>, HostError> {
        Err(refused())
    }

    async fn state_put(&self, _: &CallContext, _: StatePut) -> Result<u64, HostError> {
        Err(refused())
    }

    async fn abandoned(&self, _: &CallContext, _: &Intent) {}
}

fn acquire(slots: &Arc<Semaphore>) -> Result<OwnedSemaphorePermit, InvokeError> {
    slots.clone().try_acquire_owned().map_err(|err| match err {
        TryAcquireError::Closed => InvokeError::Closed,
        TryAcquireError::NoPermits => InvokeError::Overloaded,
    })
}

/// Advances the engine's epoch every [`TICK`] on its own thread until the engine is dropped.
fn spawn_ticker(engine: &Engine) {
    let weak = engine.weak();
    std::thread::spawn(move || {
        while let Some(engine) = weak.upgrade() {
            engine.increment_epoch();
            drop(engine);
            std::thread::sleep(TICK);
        }
    });
}

fn classify(err: &wasmtime::Error, session: &Session) -> InvokeError {
    if let Some(limit) = session.exceeded {
        return InvokeError::Limit(limit);
    }
    if let Some(limit) = session.stream_limit() {
        return InvokeError::Limit(limit);
    }
    if let Some(Exceeded(limit)) = err.downcast_ref::<Exceeded>() {
        return InvokeError::Limit(*limit);
    }
    if let Some(Trap::OutOfFuel) = err.downcast_ref::<Trap>() {
        return InvokeError::Limit(Limit::Fuel);
    }
    let mut text = err.root_cause().to_string();
    if text.len() > MAX_TRAP_TEXT {
        let mut end = MAX_TRAP_TEXT;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
    InvokeError::Trap(text)
}

fn wasm_error(err: wasmtime::Error) -> CompileError {
    CompileError::Wasm(format!("{err:#}"))
}

fn fields_size(fields: &[Field]) -> usize {
    fields.iter().map(|f| f.name.len() + f.value.len()).sum()
}

fn trigger_size(trigger: &Trigger) -> usize {
    match trigger {
        Trigger::Manual(input) => input.len(),
        Trigger::Webhook(delivery) => {
            let request = &delivery.request;
            delivery.delivery_id.as_ref().map_or(0, String::len)
                + request.method.len()
                + request.query.len()
                + request.body.len()
                + fields_size(&request.headers)
        }
        Trigger::Event(event) => {
            event.kind.len() + event.path.len() + event.resource.len() + event.revision.len()
        }
        Trigger::Timer(_) => 8,
    }
}
