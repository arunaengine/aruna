//! The tool catalog of the groups: lists, adds, reads and removes tool definitions, extracts them
//! from workflows and suggests tools whose ports fit a given port.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::keyspaces::WORKFLOW_TOOL_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::workflow::{
    StoredFile, StoredWorkflowLanguage, ToolCuration, ToolRecord, WorkflowFiles, tool_key,
    tool_version_prefix,
};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::features::Feature;
use aruna_core::types::{GroupId, Key};
use aruna_core::workflow::WorkflowError;
use aruna_workflow_contract::preflight::{
    Diagnostic, Severity, SourceFile, SuggestDirection, WorkflowSource,
};
use aruna_workflow_contract::{PreflightKind, PreflightResult};
use serde_json::Value;
use ulid::Ulid;

use super::import::{
    GitInput, check_git, checked_files, git_fetch_answer, git_fetch_call, git_source_files,
    infer_entrypoint,
};
use super::versions::{GetVersionOperation, VersionView};
use super::{
    Access, CatalogError, GroupAccessOperation, MAX_SOURCE_BYTES, ScanOperation, access_answer,
    diagnostic, feature_answer, feature_call, from_text, page_of, preflight_answer, preflight_call,
    scan_answer, to_text,
};

/// The tools of the groups the caller may read, filtered, in key order.
#[derive(Debug, PartialEq)]
pub struct ListToolsOperation {
    auth: AuthContext,
    filter: ToolFilter,
    after: Option<Key>,
    limit: usize,
    found: Option<Vec<(Key, ToolView)>>,
}

impl ListToolsOperation {
    pub fn new(auth: &AuthContext, filter: ToolFilter, after: Option<Key>, limit: usize) -> Self {
        Self {
            auth: auth.clone(),
            filter,
            after,
            limit,
            found: None,
        }
    }
}

impl Operation for ListToolsOperation {
    type Output = ToolPage;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<ToolPage>, CatalogError> {
        let groups = self.filter.group_id.map(|group| [group].into());
        Ok(Next::Call(IoCall::child(
            ScanOperation::<ToolRecord>::of_groups(groups),
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<ToolPage>, CatalogError> {
        let Some(found) = self.found.take() else {
            let mut found = Vec::new();
            for (key, record) in scan_answer::<ToolRecord>(result)? {
                let tool = ToolView::of(record)?;
                if self.filter.keeps(&tool) {
                    found.push((key, tool));
                }
            }
            let groups: Vec<GroupId> = found.iter().map(|(_, tool)| tool.record.group_id).collect();
            self.found = Some(found);
            return Ok(Next::Call(IoCall::child(GroupAccessOperation::new(
                &self.auth, groups,
            ))));
        };
        let access = access_answer(result)?;
        let readable = (found.into_iter()).filter(|(_, tool)| {
            access
                .get(&tool.record.group_id)
                .is_some_and(|access| access.read)
        });
        let (items, next, total) = page_of(readable.collect(), self.after.as_ref(), self.limit);
        Ok(Next::Done(ToolPage { items, next, total }))
    }
}

/// Adds a tool definition to the catalog of a group the caller may write.
#[derive(Debug, PartialEq)]
pub struct CreateToolOperation {
    auth: AuthContext,
    group_id: GroupId,
    disabled_features: BTreeSet<Feature>,
    definition: Value,
    record: Option<ToolRecord>,
    now_ms: u64,
    step: CreateToolStep,
}

impl CreateToolOperation {
    pub fn new(auth: &AuthContext, group_id: GroupId, definition: Value) -> Self {
        Self {
            auth: auth.clone(),
            group_id,
            disabled_features: BTreeSet::new(),
            definition,
            record: None,
            now_ms: 0,
            step: CreateToolStep::Access,
        }
    }

    pub fn with_disabled_features(mut self, disabled: BTreeSet<Feature>) -> Self {
        self.disabled_features = disabled;
        self
    }
}

impl Operation for CreateToolOperation {
    type Output = ToolView;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<ToolView>, CatalogError> {
        named(&self.definition)?;
        let check = GroupAccessOperation::new(&self.auth, [self.group_id]);
        Ok(Next::Call(IoCall::child(check)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<ToolView>, CatalogError> {
        match self.step {
            CreateToolStep::Access => {
                let access: Access = access_answer(result)?
                    .get(&self.group_id)
                    .copied()
                    .unwrap_or_default();
                if !access.write {
                    return Err(CatalogError::Forbidden);
                }
                self.step = CreateToolStep::Feature;
                Ok(Next::Call(feature_call(
                    self.auth.realm_id,
                    self.group_id,
                    &self.disabled_features,
                )))
            }
            CreateToolStep::Feature => {
                feature_answer(result)?;
                let stamp = (self.auth.user_id, self.now_ms);
                let record = record_of(self.group_id, &self.definition, Vec::new(), stamp)?;
                self.record = Some(record.clone());
                let store = StoreToolsOperation {
                    records: vec![record],
                    replace: false,
                    written: false,
                };
                self.step = CreateToolStep::Store;
                Ok(Next::Call(IoCall::child(store)))
            }
            CreateToolStep::Store => {
                result.child::<(), CatalogError>()??;
                let record = self.record.take().ok_or(IoError::Unfinished)?;
                Ok(Next::Done(ToolView::of(record)?))
            }
        }
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn expected_error(error: &CatalogError) -> bool {
        matches!(
            error,
            CatalogError::Forbidden
                | CatalogError::FeatureOff(..)
                | CatalogError::Conflict(_)
                | CatalogError::Invalid(_)
        )
    }
}

/// Reads a tool version from the first group in id order whose catalog the caller may read.
#[derive(Debug, PartialEq)]
pub struct GetToolOperation {
    copies: Option<ToolCopiesOperation>,
}

impl GetToolOperation {
    pub fn new(auth: &AuthContext, tool_id: &str, version: &str) -> Self {
        Self {
            copies: Some(ToolCopiesOperation {
                auth: auth.clone(),
                tool_id: tool_id.to_owned(),
                version: version.to_owned(),
                copies: None,
            }),
        }
    }
}

impl Operation for GetToolOperation {
    type Output = ToolView;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<ToolView>, CatalogError> {
        let copies = self.copies.take().ok_or(IoError::Unfinished)?;
        Ok(Next::Call(IoCall::child(copies)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<ToolView>, CatalogError> {
        let copies = result.child::<Vec<(Key, ToolRecord, Access)>, CatalogError>()??;
        let (_, record, _) = copies.into_iter().next().ok_or(CatalogError::NotFound)?;
        Ok(Next::Done(ToolView::of(record)?))
    }

    fn expected_error(error: &CatalogError) -> bool {
        matches!(error, CatalogError::NotFound)
    }
}

/// Removes a tool version from every group catalog the caller may write; one it only reads is
/// forbidden, one it does not see is not found.
#[derive(Debug, PartialEq)]
pub struct DeleteToolOperation {
    copies: Option<ToolCopiesOperation>,
    deleting: bool,
}

impl DeleteToolOperation {
    pub fn new(auth: &AuthContext, tool_id: &str, version: &str) -> Self {
        Self {
            copies: Some(ToolCopiesOperation {
                auth: auth.clone(),
                tool_id: tool_id.to_owned(),
                version: version.to_owned(),
                copies: None,
            }),
            deleting: false,
        }
    }
}

impl Operation for DeleteToolOperation {
    type Output = ();
    type Error = CatalogError;

    /// The listed copies go whatever they hold by now.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<()>, CatalogError> {
        let copies = self.copies.take().ok_or(IoError::Unfinished)?;
        Ok(Next::Call(IoCall::child(copies)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, CatalogError> {
        if self.deleting {
            result.done()?;
            return Ok(Next::Done(()));
        }
        let copies = result.child::<Vec<(Key, ToolRecord, Access)>, CatalogError>()??;
        if copies.is_empty() {
            return Err(CatalogError::NotFound);
        }
        let writable: Vec<_> = (copies.into_iter())
            .filter(|(_, _, access)| access.write)
            .map(|(key, _, _)| (WORKFLOW_TOOL_KEYSPACE, key))
            .collect();
        if writable.is_empty() {
            return Err(CatalogError::Forbidden);
        }
        self.deleting = true;
        Ok(Next::Call(IoCall::Delete(writable)))
    }

    fn expected_error(error: &CatalogError) -> bool {
        matches!(error, CatalogError::NotFound | CatalogError::Forbidden)
    }
}

/// Extracts the tool definitions of a workflow; with `save` they join the group's catalog, each
/// with the file its source names, below a folder of its own.
#[derive(Debug, PartialEq)]
pub struct ExtractToolsOperation {
    auth: AuthContext,
    group_id: GroupId,
    disabled_features: BTreeSet<Feature>,
    source: Option<ExtractSource>,
    save: bool,
    now_ms: u64,
    stage: ExtractStage,
}

impl ExtractToolsOperation {
    pub fn new(auth: &AuthContext, group_id: GroupId, source: ExtractSource, save: bool) -> Self {
        Self {
            auth: auth.clone(),
            group_id,
            disabled_features: BTreeSet::new(),
            source: Some(source),
            save,
            now_ms: 0,
            stage: ExtractStage::Access,
        }
    }

    pub fn with_disabled_features(mut self, disabled: BTreeSet<Feature>) -> Self {
        self.disabled_features = disabled;
        self
    }
}

impl Operation for ExtractToolsOperation {
    type Output = ExtractReport;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<ExtractReport>, CatalogError> {
        if let Some(ExtractSource::Git { git, .. }) = &self.source {
            check_git(git)?;
        }
        let check = GroupAccessOperation::new(&self.auth, [self.group_id]);
        Ok(Next::Call(IoCall::child(check)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<ExtractReport>, CatalogError> {
        match std::mem::replace(&mut self.stage, ExtractStage::Version) {
            ExtractStage::Access => {
                let access = access_answer(result)?
                    .get(&self.group_id)
                    .copied()
                    .unwrap_or_default();
                if !access.read || (self.save && !access.write) {
                    return Err(CatalogError::Forbidden);
                }
                self.stage = ExtractStage::Feature;
                Ok(Next::Call(feature_call(
                    self.auth.realm_id,
                    self.group_id,
                    &self.disabled_features,
                )))
            }
            ExtractStage::Feature => {
                feature_answer(result)?;
                match self.source.take().ok_or(IoError::Unfinished)? {
                    ExtractSource::Workflow {
                        workflow_id,
                        version,
                    } => {
                        let read =
                            GetVersionOperation::new(&self.auth, workflow_id, version).with_files();
                        Ok(Next::Call(IoCall::child(read)))
                    }
                    ExtractSource::Files {
                        files,
                        entrypoint,
                        language,
                    } => {
                        let files = checked_files(files, &entrypoint)?;
                        self.extract(WorkflowSource { files }, entrypoint, Some(language))
                    }
                    ExtractSource::Git { git, language } => {
                        check_git(&git)?;
                        self.stage = ExtractStage::Git(git.entrypoint.clone(), language);
                        Ok(Next::Call(git_fetch_call(&git)))
                    }
                }
            }
            ExtractStage::Version => {
                let view = result.child::<VersionView, CatalogError>()??;
                let files: WorkflowFiles = view.files.ok_or(IoError::Unfinished)?;
                let version = view.version;
                self.extract(files.source(), version.entrypoint, Some(version.language))
            }
            ExtractStage::Git(explicit, language) => {
                let fetched = git_fetch_answer(result)?;
                let (_, files) = git_source_files(fetched);
                let entrypoint = infer_entrypoint(explicit.as_deref(), &files)?;
                let files = checked_files(files, &entrypoint)?;
                self.extract(WorkflowSource { files }, entrypoint, language)
            }
            ExtractStage::Extract(source) => {
                let tools = match preflight_answer(result)? {
                    Ok(PreflightResult::ExtractTools { tools }) => tools,
                    Ok(_) => return Err(super::unexpected("PreflightResult::ExtractTools")),
                    Err(WorkflowError::Refused(refusal)) => {
                        return Ok(Next::Done(ExtractReport {
                            tools: Vec::new(),
                            diagnostics: vec![diagnostic(Severity::Error, refusal.to_string())],
                        }));
                    }
                    Err(error) => return Err(CatalogError::Coordinator(error)),
                };
                let records = self.records(&source, &tools)?;
                if !self.save {
                    let views = records
                        .into_iter()
                        .map(ToolView::of)
                        .collect::<Result<_, _>>()?;
                    return Ok(Next::Done(ExtractReport {
                        tools: views,
                        diagnostics: Vec::new(),
                    }));
                }
                self.stage = ExtractStage::Store(records.clone());
                let store = StoreToolsOperation {
                    records,
                    replace: true,
                    written: false,
                };
                Ok(Next::Call(IoCall::child(store)))
            }
            ExtractStage::Store(records) => {
                result.child::<(), CatalogError>()??;
                let views = records
                    .into_iter()
                    .map(ToolView::of)
                    .collect::<Result<_, _>>()?;
                Ok(Next::Done(ExtractReport {
                    tools: views,
                    diagnostics: Vec::new(),
                }))
            }
        }
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn expected_error(error: &CatalogError) -> bool {
        error.is_expected()
    }
}

impl ExtractToolsOperation {
    fn extract(
        &mut self,
        source: WorkflowSource,
        entrypoint: String,
        language: Option<StoredWorkflowLanguage>,
    ) -> Result<Next<ExtractReport>, CatalogError> {
        self.stage = ExtractStage::Extract(source.clone());
        Ok(Next::Call(preflight_call(PreflightKind::ExtractTools {
            source,
            language: language.and_then(StoredWorkflowLanguage::contract),
            entrypoint,
        })?))
    }

    /// The records of the definitions, each source address moved below `<id>/<version>/`.
    fn records(
        &self,
        source: &WorkflowSource,
        tools: &[Value],
    ) -> Result<Vec<ToolRecord>, CatalogError> {
        let mut records = Vec::with_capacity(tools.len());
        for tool in tools {
            let mut definition = tool.clone();
            let (id, version, _) = named(&definition)?;
            let mut files = Vec::new();
            let address = definition["source"]["address"].as_str().map(str::to_owned);
            // A tool of a packed document names itself after a `#` behind the file.
            let found = address.as_deref().and_then(|address| {
                let (packed, _) = address.split_once('#').unwrap_or((address, ""));
                let file = source.file(address).or_else(|| source.file(packed))?;
                Some((file, &address[file.path.len()..]))
            });
            if let Some((file, name)) = found {
                let place = |file: &SourceFile| format!("{id}/{version}/{}", file.path);
                let address = format!("{}{name}", place(file));
                definition["source"]["address"] = Value::String(address);
                let needed = needed_files(source, file).into_iter();
                files.extend(needed.map(|file| StoredFile {
                    path: place(file),
                    content: file.content.clone(),
                    executable: file.executable,
                }));
            }
            let stamp = (self.auth.user_id, self.now_ms);
            records.push(record_of(self.group_id, &definition, files, stamp)?);
        }
        Ok(records)
    }
}

/// Suggests tools of a group, or of every group the caller reads, that can follow an output or
/// feed an input.
#[derive(Debug, PartialEq)]
pub struct SuggestToolsOperation {
    auth: AuthContext,
    group_id: Option<GroupId>,
    query: PortQuery,
    stage: SuggestStage,
}

impl SuggestToolsOperation {
    pub fn new(auth: &AuthContext, group_id: Option<GroupId>, query: PortQuery) -> Self {
        Self {
            auth: auth.clone(),
            group_id,
            query,
            stage: SuggestStage::Scan,
        }
    }
}

impl Operation for SuggestToolsOperation {
    type Output = Vec<SuggestionView>;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<Self::Output>, CatalogError> {
        let groups = self.group_id.map(|group| [group].into());
        Ok(Next::Call(IoCall::child(
            ScanOperation::<ToolRecord>::of_groups(groups),
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, CatalogError> {
        match std::mem::replace(&mut self.stage, SuggestStage::Scan) {
            SuggestStage::Scan => {
                let tools: Vec<ToolRecord> = scan_answer(result)?
                    .into_iter()
                    .map(|(_, tool)| tool)
                    .collect();
                let mut groups: Vec<GroupId> = tools.iter().map(|tool| tool.group_id).collect();
                groups.extend(self.group_id);
                self.stage = SuggestStage::Access(tools);
                Ok(Next::Call(IoCall::child(GroupAccessOperation::new(
                    &self.auth, groups,
                ))))
            }
            SuggestStage::Access(tools) => {
                let access = access_answer(result)?;
                let reads = |group: &GroupId| access.get(group).is_some_and(|access| access.read);
                if self.group_id.as_ref().is_some_and(|group| !reads(group)) {
                    return Err(CatalogError::Forbidden);
                }
                let mut catalog = BTreeMap::new();
                for tool in tools.into_iter().filter(|tool| reads(&tool.group_id)) {
                    let key = (tool.tool_id.clone(), tool.version.clone());
                    catalog.entry(key).or_insert(tool);
                }
                if catalog.is_empty() {
                    return Ok(Next::Done(Vec::new()));
                }
                let catalog_tools = (catalog.values())
                    .map(|tool| from_text(&tool.definition))
                    .collect::<Result<Vec<Value>, _>>()?;
                let query = self.query.clone();
                self.stage = SuggestStage::Suggest(catalog);
                Ok(Next::Call(preflight_call(PreflightKind::SuggestTools {
                    catalog_tools,
                    direction: query.direction,
                    kind: query.kind,
                    cardinality: query.cardinality,
                    formats: query.formats,
                    conditions: query.conditions,
                    limit: query.limit,
                })?))
            }
            SuggestStage::Suggest(catalog) => {
                let suggestions = match preflight_answer(result)?.map_err(super::refused)? {
                    PreflightResult::SuggestTools { suggestions } => suggestions,
                    _ => return Err(super::unexpected("PreflightResult::SuggestTools")),
                };
                let mut found = Vec::with_capacity(suggestions.len());
                for suggestion in suggestions {
                    let text =
                        |field: &str| suggestion[field].as_str().unwrap_or_default().to_owned();
                    let Some(record) = catalog.get(&(text("tool"), text("version"))) else {
                        continue;
                    };
                    let check = &suggestion["check"];
                    found.push(SuggestionView {
                        tool: ToolView::of(record.clone())?,
                        port: text("port"),
                        fit: check["fit"].as_str().unwrap_or("unknown").to_owned(),
                        scatter: check["scatter"].as_bool().unwrap_or(false),
                    });
                }
                Ok(Next::Done(found))
            }
        }
    }

    fn expected_error(error: &CatalogError) -> bool {
        matches!(error, CatalogError::Forbidden | CatalogError::Invalid(_))
    }
}

/// A stored tool with its definition read.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolView {
    pub record: ToolRecord,
    pub definition: Value,
}

impl ToolView {
    fn of(record: ToolRecord) -> Result<Self, CatalogError> {
        let definition = from_text(&record.definition)?;
        Ok(Self { record, definition })
    }

    /// The language of the tool's source, as the portal names it.
    pub fn language(&self) -> Option<&'static str> {
        tool_language(&self.definition)
    }

    /// Whether a port of the tool takes or gives `format`.
    fn has_format(&self, format: &str) -> bool {
        let named = |port: &Value| {
            let terms = port["format"]["terms"].as_array().into_iter().flatten();
            let taken = port["formats"].as_array().into_iter().flatten();
            terms.chain(taken).any(|term| term == format)
        };
        let ports = ["inputs", "outputs"].map(|side| self.definition[side].as_array());
        ports.into_iter().flatten().flatten().any(named)
    }
}

/// What a tool list keeps.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolFilter {
    pub group_id: Option<GroupId>,
    pub language: Option<String>,
    pub format: Option<String>,
    pub curation: Option<ToolCuration>,
    pub text: Option<String>,
}

impl ToolFilter {
    fn keeps(&self, tool: &ToolView) -> bool {
        let words = self.text.as_deref().map(str::to_lowercase);
        let described = |words: &str| {
            let title = tool.record.title.to_lowercase();
            let description = tool.definition["description"].as_str().unwrap_or_default();
            title.contains(words)
                || tool.record.tool_id.to_lowercase().contains(words)
                || description.to_lowercase().contains(words)
        };
        (self.language.as_deref()).is_none_or(|language| tool.language() == Some(language))
            && (self.format.as_deref()).is_none_or(|format| tool.has_format(format))
            && self
                .curation
                .is_none_or(|curation| curation == tool.record.curation)
            && words.as_deref().is_none_or(described)
    }
}

/// One page of tools, the key to continue after, and how many match in all.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolPage {
    pub items: Vec<ToolView>,
    pub next: Option<Key>,
    pub total: usize,
}

/// Where tool definitions are extracted from.
#[derive(Clone, Debug, PartialEq)]
pub enum ExtractSource {
    Workflow {
        workflow_id: Ulid,
        version: u32,
    },
    Files {
        files: Vec<SourceFile>,
        entrypoint: String,
        language: StoredWorkflowLanguage,
    },
    Git {
        git: GitInput,
        language: Option<StoredWorkflowLanguage>,
    },
}

/// The extracted tools and what the extraction found.
#[derive(Clone, Debug, PartialEq)]
pub struct ExtractReport {
    pub tools: Vec<ToolView>,
    pub diagnostics: Vec<Diagnostic>,
}

/// The port a suggestion starts from, in uwe's tool-definition terms.
#[derive(Clone, Debug, PartialEq)]
pub struct PortQuery {
    pub direction: SuggestDirection,
    pub kind: Value,
    pub cardinality: Value,
    pub formats: Vec<String>,
    pub conditions: Vec<Value>,
    pub limit: u32,
}

/// A tool port that fits the query, with how well.
#[derive(Clone, Debug, PartialEq)]
pub struct SuggestionView {
    pub tool: ToolView,
    pub port: String,
    pub fit: String,
    pub scatter: bool,
}

/// The language of a definition's source: a workflow language, `container` or `other`.
pub fn tool_language(definition: &Value) -> Option<&'static str> {
    match definition["source"]["kind"].as_str()? {
        "nf_core" | "nextflow" => Some("nextflow"),
        "snakemake" => Some("snakemake"),
        "cwl" => Some("cwl"),
        "wdl" => Some("wdl"),
        "galaxy" => Some("galaxy"),
        "argo" => Some("argo"),
        "container" => Some("container"),
        _ => Some("other"),
    }
}

#[derive(Debug, PartialEq)]
enum CreateToolStep {
    Access,
    Feature,
    Store,
}

#[derive(Debug, PartialEq)]
enum ExtractStage {
    Access,
    Feature,
    Version,
    Git(Option<String>, Option<StoredWorkflowLanguage>),
    Extract(WorkflowSource),
    Store(Vec<ToolRecord>),
}

#[derive(Debug, PartialEq)]
enum SuggestStage {
    Scan,
    Access(Vec<ToolRecord>),
    Suggest(BTreeMap<(String, String), ToolRecord>),
}

/// Stores tool records, replacing a group's earlier copy of the same tool version when asked.
#[derive(Debug, PartialEq)]
struct StoreToolsOperation {
    records: Vec<ToolRecord>,
    replace: bool,
    written: bool,
}

impl Operation for StoreToolsOperation {
    type Output = ();
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<()>, CatalogError> {
        let keys = (self.records.iter())
            .map(|tool| {
                let key = tool_key(&tool.tool_id, &tool.version, tool.group_id);
                (WORKFLOW_TOOL_KEYSPACE, key)
            })
            .collect();
        Ok(Next::Call(IoCall::Read(keys)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, CatalogError> {
        if self.written {
            result.done()?;
            return Ok(Next::Done(()));
        }
        let stored = result.values()?;
        if !self.replace && stored.iter().any(Option::is_some) {
            return Err(CatalogError::Conflict(
                "the group's catalog holds this tool version already".into(),
            ));
        }
        let mut rows = Vec::with_capacity(self.records.len());
        for tool in &self.records {
            let key = tool_key(&tool.tool_id, &tool.version, tool.group_id);
            rows.push((WORKFLOW_TOOL_KEYSPACE, key, tool.to_bytes()?.into()));
        }
        self.written = true;
        Ok(Next::Call(IoCall::Write(rows)))
    }

    fn transaction(&self) -> aruna_core::operation::TransactionMode {
        aruna_core::operation::TransactionMode::Write
    }
}

/// The groups' copies of one tool version and the caller's access to each group.
#[derive(Debug, PartialEq)]
struct ToolCopiesOperation {
    auth: AuthContext,
    tool_id: String,
    version: String,
    copies: Option<Vec<(Key, ToolRecord)>>,
}

impl Operation for ToolCopiesOperation {
    type Output = Vec<(Key, ToolRecord, Access)>;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<Self::Output>, CatalogError> {
        let prefix = tool_version_prefix(&self.tool_id, &self.version);
        Ok(Next::Call(IoCall::child(
            ScanOperation::<ToolRecord>::below(prefix),
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, CatalogError> {
        let Some(copies) = self.copies.take() else {
            let copies = scan_answer::<ToolRecord>(result)?;
            if copies.is_empty() {
                return Err(CatalogError::NotFound);
            }
            let groups: Vec<GroupId> = copies.iter().map(|(_, tool)| tool.group_id).collect();
            self.copies = Some(copies);
            return Ok(Next::Call(IoCall::child(GroupAccessOperation::new(
                &self.auth, groups,
            ))));
        };
        let access = access_answer(result)?;
        let seen = (copies.into_iter()).filter_map(|(key, tool)| {
            let granted = access.get(&tool.group_id).copied().unwrap_or_default();
            granted.read.then_some((key, tool, granted))
        });
        Ok(Next::Done(seen.collect()))
    }
}

/// A definition's id, version and title, which every tool needs.
fn named(definition: &Value) -> Result<(String, String, String), CatalogError> {
    let text = |field: &str| {
        (definition[field].as_str())
            .filter(|text| !text.trim().is_empty())
            .map(str::to_owned)
            .ok_or_else(|| CatalogError::Invalid(format!("a tool definition needs its {field}")))
    };
    Ok((text("id")?, text("version")?, text("title")?))
}

/// The files that the tool in `main` runs with: itself, each script or import that one of them
/// names, and the `nextflow.config` beside it, which Nextflow reads unasked. Imports leave the
/// ending of a file out, and Nextflow takes the name of a folder for the `main.nf` in it.
fn needed_files<'a>(source: &'a WorkflowSource, main: &'a SourceFile) -> Vec<&'a SourceFile> {
    let mut needed = vec![main];
    if let Some(stem) = main.path.strip_suffix(".nf") {
        let folder = stem.rfind('/').map_or("", |end| &stem[..=end]);
        needed.extend(source.file(&format!("{folder}nextflow.config")));
    }
    let mut read = 0;
    while let Some(text) = needed.get(read).map(|file| &file.content) {
        read += 1;
        let text = String::from_utf8_lossy(text);
        let word = |c: char| c.is_alphanumeric() || matches!(c, '.' | '_' | '-');
        let words: BTreeSet<&str> = text.split(|c| !word(c)).collect();
        for file in &source.files {
            let name = file.path.rsplit('/').next().unwrap_or_default();
            let import = [".nf", ".py"]
                .iter()
                .find_map(|ending| name.strip_suffix(ending));
            let folder = file.path.strip_suffix("/main.nf");
            let folder = folder.and_then(|path| path.rsplit('/').next());
            let named = [Some(name), import, folder];
            let named = named.into_iter().flatten().any(|name| words.contains(name));
            if named && needed.iter().all(|known| known.path != file.path) {
                needed.push(file);
            }
        }
    }
    needed
}

fn curation_of(definition: &Value) -> ToolCuration {
    match definition["curation"].as_str() {
        Some("curated") => ToolCuration::Curated,
        Some("imported") => ToolCuration::Imported,
        _ => ToolCuration::Unchecked,
    }
}

/// A record of a definition in a group, with the files its source names.
fn record_of(
    group_id: GroupId,
    definition: &Value,
    files: Vec<StoredFile>,
    (created_by, now_ms): (aruna_core::user::id::UserId, u64),
) -> Result<ToolRecord, CatalogError> {
    let (tool_id, version, title) = named(definition)?;
    let size: u64 = files.iter().map(|file| file.content.len() as u64).sum();
    if size > MAX_SOURCE_BYTES {
        return Err(CatalogError::Invalid(
            "the files of the tool are too large".into(),
        ));
    }
    Ok(ToolRecord {
        tool_id,
        version,
        group_id,
        title,
        curation: curation_of(definition),
        definition: to_text(definition)?,
        files,
        created_by,
        created_at_ms: now_ms,
    })
}
