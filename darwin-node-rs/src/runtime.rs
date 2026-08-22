use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::deployment_identity::{
    deploy_cache_key, deploy_template_key, extend_deployment_digest, DeploymentDigestBuilder,
};
use crate::dma::{
    ChipSyncPhase, DmaBackend, DmaError, DmaOutput, DmaPhase, DmaTraceContext, DmaTransfer,
    DMA_SWITCH_TIME_STEP, DMA_TRANSACTION_END, DMA_TRANSACTION_START,
};
use crate::protocol::{
    task_id_from_request_id, CmdType, CommonBody, DeployBody, ErrorCode, FiredSpikeGroup, Message,
    NodeSyncTarget, Payload, ProtocolError, RustCachedDeployBinding, RustDeployStreamBegin,
    RustDeployStreamData, RustNodeStatusBody, RustNodeTaskStatus, TensorBody,
    TensorComputationGraphBody, TensorComputationGraphTarget, COMMON_BODY_HEADER_BYTES,
    COMMON_UNIT_HEADER_BYTES, NODE_SYNC_TARGET_BYTES, RUST_CACHED_DEPLOY_MAX_MESSAGES,
    RUST_NODE_STATUS_FORMAT_VERSION, RUST_NODE_STATUS_RECOVERY_REQUIRED,
};
use crate::reply::NODE_REPLY_PORT_END;
use crate::telemetry::{input_spike_groups, unix_time_ms};
use crate::trace::{emit, TraceEvent};

static RUNTIME_EPOCH_SEQUENCE: AtomicU64 = AtomicU64::new(1);
const MAX_TENSOR_DMA_CHANNEL: u32 = 7;
const DEPLOY_CACHE_MAX_BINDING_TRANSITIONS: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TensorGraphState {
    pub input_channel: u32,
    pub output_channel: u32,
    pub targets: Vec<TensorComputationGraphTarget>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TaskState {
    pub task_id: u32,
    pub deploy_commands: u32,
    pub time_parity: u32,
    pub enable_flits: BTreeMap<u32, Vec<u32>>,
    pub disable_flits: BTreeMap<u32, Vec<u32>>,
    pub tick_length_flits: BTreeMap<u32, u32>,
    pub sync_target_count: usize,
    pub deployment_digest: Option<[u8; 32]>,
    pub tensor_graph: Option<TensorGraphState>,
    pub scheduled_tick_count: u32,
    pub tick_length: u32,
}

#[derive(Debug, Clone)]
struct DeployTemplateUnit {
    flits: Arc<[u32]>,
}

#[derive(Debug)]
struct DeployCacheTemplate {
    resident_bytes: usize,
    enable_units: Vec<DeployTemplateUnit>,
    disable_units: Vec<DeployTemplateUnit>,
    deploy_units: Vec<DeployTemplateUnit>,
}

impl DeployCacheTemplate {
    fn from_body(body_bytes: usize, body: DeployBody) -> Self {
        let sync_target_count = body.sync_targets.len();
        Self {
            // Sync endpoints are part of the binding, not the immutable object.
            resident_bytes: body_bytes.saturating_sub(sync_target_count * NODE_SYNC_TARGET_BYTES),
            enable_units: common_to_template_units(body.task_enable_flits),
            disable_units: common_to_template_units(body.task_disable_flits),
            deploy_units: common_to_template_units(body.task_deploy_flits),
        }
    }

    fn validate_binding(&self, binding: &RustCachedDeployBinding) -> Result<(), String> {
        for (phase, expected, actual) in [
            (
                "enable",
                self.enable_units.len(),
                binding.enable_dma_ports.len(),
            ),
            (
                "disable",
                self.disable_units.len(),
                binding.disable_dma_ports.len(),
            ),
            (
                "deploy",
                self.deploy_units.len(),
                binding.deploy_dma_ports.len(),
            ),
        ] {
            if expected != actual {
                return Err(format!(
                    "{phase} binding has {actual} DMA ports, template requires {expected}"
                ));
            }
        }
        Ok(())
    }

    fn deploy_transfers(
        &self,
        binding: &RustCachedDeployBinding,
    ) -> Result<Vec<DmaTransfer>, String> {
        self.validate_binding(binding)?;
        Ok(self
            .deploy_units
            .iter()
            .zip(&binding.deploy_dma_ports)
            .map(|(unit, port)| DmaTransfer {
                port: *port,
                flits: Arc::clone(&unit.flits),
            })
            .collect())
    }

    fn merge_enable_disable(
        &self,
        binding: &RustCachedDeployBinding,
        candidate: &mut TaskState,
    ) -> Result<(), String> {
        self.validate_binding(binding)?;
        merge_template_units(
            &mut candidate.enable_flits,
            &self.enable_units,
            &binding.enable_dma_ports,
        );
        merge_template_units(
            &mut candidate.disable_flits,
            &self.disable_units,
            &binding.disable_dma_ports,
        );
        candidate.sync_target_count = binding.sync_targets.len();
        Ok(())
    }

    fn deployment_digest(
        &self,
        binding: &RustCachedDeployBinding,
        previous: Option<&[u8; 32]>,
        task_id: u32,
        board_node_id: u32,
        deploy_sequence: u32,
    ) -> Result<[u8; 32], RuntimeError> {
        self.validate_binding(binding)
            .map_err(RuntimeError::InvalidCachedDeploy)?;
        let body_bytes = self.body_bytes(binding)?;
        let mut digest = DeploymentDigestBuilder::new(
            previous,
            task_id,
            board_node_id,
            deploy_sequence,
            body_bytes as u64,
        );
        update_template_common_digest(&mut digest, &self.enable_units, &binding.enable_dma_ports)?;
        update_template_common_digest(
            &mut digest,
            &self.disable_units,
            &binding.disable_dma_ports,
        )?;
        update_template_common_digest(&mut digest, &self.deploy_units, &binding.deploy_dma_ports)?;
        digest.update(&(binding.sync_targets.len() as u32).to_le_bytes());
        for target in &binding.sync_targets {
            update_sync_target_digest(&mut digest, target);
        }
        Ok(digest.finalize())
    }

    fn body_bytes(&self, binding: &RustCachedDeployBinding) -> Result<usize, RuntimeError> {
        let common_bytes = [&self.enable_units, &self.disable_units, &self.deploy_units]
            .into_iter()
            .try_fold(0_usize, |total, units| {
                total.checked_add(template_common_body_bytes(units)?)
            })
            .ok_or(ProtocolError::LengthOverflow("cached Deploy body"))?;
        common_bytes
            .checked_add(4)
            .and_then(|bytes| {
                binding
                    .sync_targets
                    .len()
                    .checked_mul(NODE_SYNC_TARGET_BYTES)
                    .and_then(|targets| bytes.checked_add(targets))
            })
            .ok_or_else(|| ProtocolError::LengthOverflow("cached Deploy body").into())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct DeployDigestTransitionInput {
    previous: Option<[u8; 32]>,
    deploy_sequence: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DeployBindingTransitionKey {
    template_key: [u8; 32],
    task_id: u32,
    board_node_id: u32,
    binding: RustCachedDeployBinding,
    transition_input: DeployDigestTransitionInput,
}

#[derive(Debug)]
struct DeployCacheLegacyAlias {
    task_id: u32,
    board_node_id: u32,
    template_key: [u8; 32],
    binding: RustCachedDeployBinding,
    transitions: HashMap<DeployDigestTransitionInput, [u8; 32]>,
}

#[derive(Debug)]
struct DeployCacheInsert {
    legacy_key: [u8; 32],
    template_key: [u8; 32],
    task_id: u32,
    board_node_id: u32,
    template: DeployCacheTemplate,
    binding: RustCachedDeployBinding,
    transition_input: DeployDigestTransitionInput,
    transition_output: [u8; 32],
}

impl DeployCacheInsert {
    fn from_body(
        task_id: u32,
        board_node_id: u32,
        raw_body: &[u8],
        body: DeployBody,
        transition_input: DeployDigestTransitionInput,
        transition_output: [u8; 32],
    ) -> Self {
        let template_key = deploy_template_key(&body);
        let binding = RustCachedDeployBinding::from_deploy(&body);
        Self {
            legacy_key: deploy_cache_key(task_id, board_node_id, raw_body),
            template_key,
            task_id,
            board_node_id,
            template: DeployCacheTemplate::from_body(raw_body.len(), body),
            binding,
            transition_input,
            transition_output,
        }
    }
}

#[derive(Debug, Default)]
struct DeployCache {
    capacity_bytes: usize,
    used_bytes: usize,
    templates: HashMap<[u8; 32], Arc<DeployCacheTemplate>>,
    legacy_aliases: HashMap<[u8; 32], DeployCacheLegacyAlias>,
    binding_transitions: HashMap<DeployBindingTransitionKey, [u8; 32]>,
    binding_transition_lru: VecDeque<DeployBindingTransitionKey>,
    lru: VecDeque<[u8; 32]>,
}

impl DeployCache {
    fn with_capacity(capacity_bytes: usize) -> Self {
        Self {
            capacity_bytes,
            ..Self::default()
        }
    }

    fn can_stage(&self, bytes: usize) -> bool {
        self.capacity_bytes != 0 && bytes <= self.capacity_bytes
    }

    fn insert(&mut self, insert: DeployCacheInsert) {
        let binding_transition_key = DeployBindingTransitionKey {
            template_key: insert.template_key,
            task_id: insert.task_id,
            board_node_id: insert.board_node_id,
            binding: insert.binding.clone(),
            transition_input: insert.transition_input,
        };
        if !self.templates.contains_key(&insert.template_key) {
            if !self.can_stage(insert.template.resident_bytes) {
                return;
            }
            while self
                .used_bytes
                .saturating_add(insert.template.resident_bytes)
                > self.capacity_bytes
            {
                let Some(oldest) = self.lru.pop_front() else {
                    break;
                };
                if let Some(evicted) = self.templates.remove(&oldest) {
                    self.used_bytes = self.used_bytes.saturating_sub(evicted.resident_bytes);
                    self.legacy_aliases
                        .retain(|_, alias| alias.template_key != oldest);
                    self.binding_transitions
                        .retain(|key, _| key.template_key != oldest);
                    self.binding_transition_lru
                        .retain(|key| key.template_key != oldest);
                }
            }
            self.used_bytes += insert.template.resident_bytes;
            self.templates
                .insert(insert.template_key, Arc::new(insert.template));
        }

        let alias = self
            .legacy_aliases
            .entry(insert.legacy_key)
            .or_insert_with(|| DeployCacheLegacyAlias {
                task_id: insert.task_id,
                board_node_id: insert.board_node_id,
                template_key: insert.template_key,
                binding: insert.binding.clone(),
                transitions: HashMap::new(),
            });
        if alias.task_id != insert.task_id
            || alias.board_node_id != insert.board_node_id
            || alias.template_key != insert.template_key
            || alias.binding != insert.binding
        {
            *alias = DeployCacheLegacyAlias {
                task_id: insert.task_id,
                board_node_id: insert.board_node_id,
                template_key: insert.template_key,
                binding: insert.binding,
                transitions: HashMap::new(),
            };
        }
        alias
            .transitions
            .insert(insert.transition_input, insert.transition_output);
        self.remember_binding_transition(binding_transition_key, insert.transition_output);
        self.touch(insert.template_key);
    }

    fn get_legacy(
        &mut self,
        key: &[u8; 32],
        task_id: u32,
        board_node_id: u32,
        transition_input: DeployDigestTransitionInput,
    ) -> Option<(Arc<DeployCacheTemplate>, RustCachedDeployBinding, [u8; 32])> {
        let alias = self.legacy_aliases.get(key)?;
        if alias.task_id != task_id || alias.board_node_id != board_node_id {
            return None;
        }
        let transition_output = *alias.transitions.get(&transition_input)?;
        let template_key = alias.template_key;
        let binding = alias.binding.clone();
        let template = Arc::clone(self.templates.get(&template_key)?);
        self.touch(template_key);
        Some((template, binding, transition_output))
    }

    fn get_template_transition(
        &mut self,
        template_key: &[u8; 32],
        task_id: u32,
        board_node_id: u32,
        binding: &RustCachedDeployBinding,
        transition_input: DeployDigestTransitionInput,
    ) -> Option<(Arc<DeployCacheTemplate>, Option<[u8; 32]>)> {
        let template = Arc::clone(self.templates.get(template_key)?);
        let key = DeployBindingTransitionKey {
            template_key: *template_key,
            task_id,
            board_node_id,
            binding: binding.clone(),
            transition_input,
        };
        let transition = self.binding_transitions.get(&key).copied();
        if transition.is_some() {
            self.touch_binding_transition(key);
        }
        self.touch(*template_key);
        Some((template, transition))
    }

    fn remember_binding_transition(&mut self, key: DeployBindingTransitionKey, output: [u8; 32]) {
        self.binding_transitions.insert(key.clone(), output);
        self.touch_binding_transition(key);
        while self.binding_transitions.len() > DEPLOY_CACHE_MAX_BINDING_TRANSITIONS {
            let Some(oldest) = self.binding_transition_lru.pop_front() else {
                break;
            };
            self.binding_transitions.remove(&oldest);
        }
    }

    fn touch_binding_transition(&mut self, key: DeployBindingTransitionKey) {
        self.binding_transition_lru
            .retain(|candidate| candidate != &key);
        self.binding_transition_lru.push_back(key);
    }

    fn touch(&mut self, key: [u8; 32]) {
        self.lru.retain(|candidate| *candidate != key);
        self.lru.push_back(key);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionReport {
    pub request_id: Option<u64>,
    pub task_id: Option<u32>,
    pub cmd_type: CmdType,
    pub outputs: Vec<DmaOutput>,
    pub response_body: Option<Vec<u8>>,
    pub fired_spike_groups: Vec<FiredSpikeGroup>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchExecutionMode {
    ParallelDeploy,
    ParallelSpike,
    Sequential { reason: String },
}

#[derive(Debug)]
pub struct BatchExecutionReport {
    pub mode: BatchExecutionMode,
    pub reports: Vec<Result<ExecutionReport, RuntimeError>>,
}

#[derive(Debug)]
struct DeployStreamUnitState {
    dma_port: u32,
    flit_count: u64,
    received_flits: u64,
}

#[derive(Debug)]
struct PreparedDeployStreamCache {
    legacy_key: [u8; 32],
    template_key: [u8; 32],
    resident_bytes: usize,
    binding: RustCachedDeployBinding,
    enable_units: Vec<DeployTemplateUnit>,
    disable_units: Vec<DeployTemplateUnit>,
    deploy_units: Vec<Vec<u32>>,
}

impl PreparedDeployStreamCache {
    fn into_insert(
        self,
        task_id: u32,
        board_node_id: u32,
        transition_input: DeployDigestTransitionInput,
        transition_output: [u8; 32],
    ) -> DeployCacheInsert {
        DeployCacheInsert {
            legacy_key: self.legacy_key,
            template_key: self.template_key,
            task_id,
            board_node_id,
            template: DeployCacheTemplate {
                resident_bytes: self.resident_bytes,
                enable_units: self.enable_units,
                disable_units: self.disable_units,
                deploy_units: self
                    .deploy_units
                    .into_iter()
                    .map(|flits| DeployTemplateUnit {
                        flits: flits.into(),
                    })
                    .collect(),
            },
            binding: self.binding,
            transition_input,
            transition_output,
        }
    }
}

#[derive(Debug)]
enum DeployStreamCacheStage {
    LegacyBody(Vec<u8>),
    Prepared(PreparedDeployStreamCache),
}

#[derive(Debug)]
struct DeployStreamEntryState {
    request_ids: Vec<u64>,
    board_node_id: u32,
    task_id: u32,
    candidate: TaskState,
    previous_digest: Option<[u8; 32]>,
    deploy_sequence: u32,
    digest: Option<DeploymentDigestBuilder>,
    units: Vec<DeployStreamUnitState>,
    current_unit: usize,
    sync_suffix: Vec<u8>,
    cache_stage: Option<DeployStreamCacheStage>,
    outputs: Vec<DmaOutput>,
}

#[derive(Debug)]
struct DeployStreamState {
    stream_id: u64,
    next_chunk_index: u32,
    successful_data_commands: u32,
    entries: Vec<DeployStreamEntryState>,
}

#[derive(Debug)]
pub(crate) struct DeployStreamCommitEntry {
    pub(crate) request_ids: Vec<u64>,
    pub(crate) board_node_id: u32,
    pub(crate) report: ExecutionReport,
}

#[derive(Debug)]
pub(crate) struct CachedDeployRequest {
    pub(crate) request_ids: Vec<u64>,
    pub(crate) board_node_id: u32,
    pub(crate) cache_key: [u8; 32],
    pub(crate) binding: Option<RustCachedDeployBinding>,
}

#[derive(Debug)]
pub(crate) struct CachedDeployCommitEntry {
    pub(crate) request_ids: Vec<u64>,
    pub(crate) board_node_id: u32,
    pub(crate) report: ExecutionReport,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryState {
    pub operation: String,
    pub detail: String,
}

#[derive(Debug, Clone)]
pub enum RuntimeError {
    Protocol(ProtocolError),
    Dma(DmaError),
    MissingRequestId,
    TaskNotDeployed(u32),
    DeployCommandCountOverflow(u32),
    Unsupported(CmdType),
    InvalidTickLengthBody,
    InvalidTickLengthUnit { port: u32, flit_count: usize },
    InvalidTensorDmaChannel { field: &'static str, channel: u32 },
    TensorGraphNotConfigured(u32),
    TensorForwardingUnsupported { task_id: u32, target_count: usize },
    EmptyTensorInput,
    DestroyTaskMismatch { request_task: u32, body_task: u32 },
    DeployStreamActive(u64),
    InvalidDeployStream(String),
    InvalidCachedDeploy(String),
    HardwareRecoveryRequired(RecoveryState),
}

#[derive(Debug, Clone)]
struct BatchRequest {
    request_id: Option<u64>,
    task_id: u32,
    cmd_type: CmdType,
}

#[derive(Debug)]
struct DeployBatchPlan {
    requests: Vec<BatchRequest>,
    transfers: Vec<DmaTransfer>,
    port_owners: BTreeMap<u32, usize>,
    candidates: HashMap<u32, TaskState>,
    cache_entries: Vec<DeployCacheInsert>,
}

#[derive(Debug)]
struct ParallelSpikePlan {
    requests: Vec<BatchRequest>,
    tasks: Vec<TaskState>,
    bodies: Vec<crate::protocol::SpikeBody>,
    spike_transfers: Vec<DmaTransfer>,
    port_owners: BTreeMap<u32, usize>,
    tick_length_flits: BTreeMap<u32, u32>,
    enable_flits: BTreeMap<u32, Vec<u32>>,
    disable_flits: BTreeMap<u32, Vec<u32>>,
    tick_count: usize,
    time_parity: u32,
    fired_time: u64,
}

fn claim_batch_port(
    port_owners: &mut BTreeMap<u32, usize>,
    port: u32,
    request_index: usize,
    operation: &str,
) -> Result<(), String> {
    if let Some(previous) = port_owners.insert(port, request_index) {
        if previous != request_index {
            return Err(format!(
                "{operation} DMA port {port} is shared by requests {previous} and {request_index}"
            ));
        }
    }
    Ok(())
}



impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol(error) => write!(f, "{error}"),
            Self::Dma(error) => write!(f, "{error}"),
            Self::MissingRequestId => write!(f, "command has no request ID"),
            Self::TaskNotDeployed(task_id) => write!(f, "task {task_id} is not deployed"),
            Self::DeployCommandCountOverflow(task_id) => {
                write!(f, "task {task_id} Deploy command count overflows u32")
            }
            Self::Unsupported(cmd) => write!(f, "command {cmd:?} is not executable yet"),
            Self::InvalidTickLengthBody => {
                write!(f, "SET_TICK_LEN body must contain at least one DMA port")
            }
            Self::InvalidTickLengthUnit { port, flit_count } => write!(
                f,
                "SET_TICK_LEN port {port} must contain exactly one flit, found {flit_count}"
            ),
            Self::InvalidTensorDmaChannel { field, channel } => write!(
                f,
                "Tensor graph {field} channel {channel} exceeds protocol DMA channel {MAX_TENSOR_DMA_CHANNEL}"
            ),
            Self::TensorGraphNotConfigured(task_id) => {
                write!(f, "task {task_id} has no Tensor computation graph configuration")
            }
            Self::TensorForwardingUnsupported {
                task_id,
                target_count,
            } => write!(
                f,
                "task {task_id} has {target_count} Tensor forwarding targets; this single-board runtime only supports terminal Tensor nodes"
            ),
            Self::EmptyTensorInput => write!(f, "Tensor input must contain at least one word"),
            Self::DestroyTaskMismatch {
                request_task,
                body_task,
            } => write!(
                f,
                "destroy task mismatch: request encodes {request_task}, body names {body_task}"
            ),
            Self::DeployStreamActive(stream_id) => write!(
                f,
                "Deploy stream {stream_id} is active; finish or abort it before another command"
            ),
            Self::InvalidDeployStream(detail) => write!(f, "invalid Deploy stream: {detail}"),
            Self::InvalidCachedDeploy(detail) => write!(f, "invalid cached Deploy: {detail}"),
            Self::HardwareRecoveryRequired(state) => write!(
                f,
                "hardware recovery required after {}: {}; send NODE_RESET before another command",
                state.operation, state.detail
            ),
        }
    }
}

impl std::error::Error for RuntimeError {}

impl RuntimeError {
    pub fn error_code(&self) -> ErrorCode {
        match self {
            Self::Protocol(_)
            | Self::MissingRequestId
            | Self::Unsupported(_)
            | Self::DestroyTaskMismatch { .. }
            | Self::InvalidDeployStream(_)
            | Self::InvalidCachedDeploy(_)
            | Self::InvalidTickLengthBody
            | Self::InvalidTickLengthUnit { .. }
            | Self::InvalidTensorDmaChannel { .. }
            | Self::EmptyTensorInput => ErrorCode::InvalidArgument,
            Self::TaskNotDeployed(_)
            | Self::DeployCommandCountOverflow(_)
            | Self::TensorGraphNotConfigured(_)
            | Self::TensorForwardingUnsupported { .. }
            | Self::DeployStreamActive(_)
            | Self::HardwareRecoveryRequired(_) => ErrorCode::StepError,
            Self::Dma(
                DmaError::Timeout { .. } | DmaError::TxTimeout { .. } | DmaError::RxTimeout { .. },
            ) => ErrorCode::Timeout,
            Self::Dma(DmaError::Safety(_)) => ErrorCode::PermissionDenied,
            Self::Dma(_) => ErrorCode::StepError,
        }
    }
}

impl From<ProtocolError> for RuntimeError {
    fn from(value: ProtocolError) -> Self {
        Self::Protocol(value)
    }
}

impl From<DmaError> for RuntimeError {
    fn from(value: DmaError) -> Self {
        Self::Dma(value)
    }
}

#[derive(Debug)]
pub struct NodeRuntime<B> {
    backend: B,
    runtime_epoch: u64,
    tasks: HashMap<u32, TaskState>,
    current_tick_length: BTreeMap<u32, u32>,
    current_time_parity: u32,
    recovery: Option<RecoveryState>,
    deploy_stream: Option<DeployStreamState>,
    deploy_cache: DeployCache,
    trace_context: DmaTraceContext,
}

impl<B: DmaBackend> NodeRuntime<B> {
    pub fn new(backend: B) -> Self {
        Self::with_deploy_cache_capacity(backend, 0)
    }

    pub fn with_deploy_cache_capacity(backend: B, capacity_bytes: usize) -> Self {
        Self::with_runtime_epoch_and_cache(backend, next_runtime_epoch(), capacity_bytes)
    }

    pub fn with_runtime_epoch(backend: B, runtime_epoch: u64) -> Self {
        Self::with_runtime_epoch_and_cache(backend, runtime_epoch, 0)
    }

    fn with_runtime_epoch_and_cache(
        backend: B,
        runtime_epoch: u64,
        cache_capacity_bytes: usize,
    ) -> Self {
        Self {
            backend,
            runtime_epoch,
            tasks: HashMap::new(),
            current_tick_length: BTreeMap::new(),
            current_time_parity: 0,
            recovery: None,
            deploy_stream: None,
            deploy_cache: DeployCache::with_capacity(cache_capacity_bytes),
            trace_context: DmaTraceContext::default(),
        }
    }

    pub fn backend(&self) -> &B {
        &self.backend
    }

    pub fn backend_mut(&mut self) -> &mut B {
        &mut self.backend
    }

    pub fn task(&self, task_id: u32) -> Option<&TaskState> {
        self.tasks.get(&task_id)
    }

    pub fn tasks(&self) -> impl Iterator<Item = &TaskState> {
        self.tasks.values()
    }

    pub fn recovery_state(&self) -> Option<&RecoveryState> {
        self.recovery.as_ref()
    }

    pub fn current_time_parity(&self) -> u32 {
        self.current_time_parity
    }

    pub fn runtime_epoch(&self) -> u64 {
        self.runtime_epoch
    }

    pub fn deploy_cache_usage(&self) -> (usize, usize, usize) {
        (
            self.deploy_cache.templates.len(),
            self.deploy_cache.used_bytes,
            self.deploy_cache.capacity_bytes,
        )
    }

    pub fn status(&self) -> RustNodeStatusBody {
        let mut tasks = self
            .tasks
            .values()
            .map(|task| RustNodeTaskStatus {
                task_id: task.task_id,
                deploy_commands: task.deploy_commands,
                time_parity: task.time_parity,
                sync_target_count: task.sync_target_count as u32,
                deployment_digest: task.deployment_digest,
                tick_length_flits: task
                    .tick_length_flits
                    .iter()
                    .map(|(port, flit)| (*port, *flit))
                    .collect(),
            })
            .collect::<Vec<_>>();
        tasks.sort_by_key(|task| task.task_id);
        RustNodeStatusBody {
            format_version: RUST_NODE_STATUS_FORMAT_VERSION,
            flags: if self.recovery.is_some() {
                RUST_NODE_STATUS_RECOVERY_REQUIRED
            } else {
                0
            },
            runtime_epoch: self.runtime_epoch,
            current_time_parity: self.current_time_parity,
            tasks,
        }
    }

    pub(crate) fn begin_deploy_stream(
        &mut self,
        begin: RustDeployStreamBegin,
    ) -> Result<(), RuntimeError> {
        self.ensure_recovery_clear()?;
        if let Some(stream) = &self.deploy_stream {
            return Err(RuntimeError::DeployStreamActive(stream.stream_id));
        }

        let staged_cache_bytes = begin.entries.iter().try_fold(0_usize, |total, entry| {
            let bytes = usize::try_from(entry.raw_body_bytes()?)
                .map_err(|_| ProtocolError::LengthOverflow("Deploy stream cache body"))?;
            total
                .checked_add(bytes)
                .ok_or(ProtocolError::LengthOverflow("Deploy stream cache bodies"))
        })?;
        let cache_stream = self.deploy_cache.can_stage(staged_cache_bytes);
        let mut task_ids = BTreeSet::new();
        let mut entries = Vec::with_capacity(begin.entries.len());
        for entry in begin.entries {
            let request_id = entry.request_ids.first().copied().ok_or_else(|| {
                RuntimeError::InvalidDeployStream("entry has no request ID".into())
            })?;
            let task_id = task_id_from_request_id(request_id);
            if !entry
                .request_ids
                .iter()
                .all(|request_id| task_id_from_request_id(*request_id) == task_id)
            {
                return Err(RuntimeError::InvalidDeployStream(format!(
                    "entry for task {task_id} mixes task IDs"
                )));
            }
            if !task_ids.insert(task_id) {
                return Err(RuntimeError::InvalidDeployStream(format!(
                    "stream repeats task {task_id}"
                )));
            }
            if entry
                .deploy_units
                .iter()
                .any(|unit| unit.flit_count == 0 || unit.flit_count % 4 != 0)
            {
                return Err(RuntimeError::InvalidDeployStream(format!(
                    "task {task_id} Deploy units must contain complete four-flit write packages"
                )));
            }

            let raw_body_bytes = entry.raw_body_bytes()?;
            let raw_body_capacity = usize::try_from(raw_body_bytes)
                .map_err(|_| ProtocolError::LengthOverflow("Deploy stream cache body"))?;
            let crate::protocol::RustDeployStreamEntry {
                request_ids,
                board_node_id,
                cache_identity,
                task_enable_flits,
                task_disable_flits,
                deploy_units,
                sync_targets,
            } = entry;

            let mut candidate = self.tasks.get(&task_id).cloned().unwrap_or(TaskState {
                task_id,
                ..TaskState::default()
            });
            let previous_digest = candidate.deployment_digest;
            let deploy_sequence = candidate
                .deploy_commands
                .checked_add(1)
                .ok_or(RuntimeError::DeployCommandCountOverflow(task_id))?;
            candidate.deploy_commands = deploy_sequence;
            merge_common(&mut candidate.enable_flits, &task_enable_flits);
            merge_common(&mut candidate.disable_flits, &task_disable_flits);
            candidate.sync_target_count = sync_targets.len();

            let mut digest = DeploymentDigestBuilder::new(
                candidate.deployment_digest.as_ref(),
                task_id,
                board_node_id,
                deploy_sequence,
                raw_body_bytes,
            );
            let enable_body = task_enable_flits.encode();
            let disable_body = task_disable_flits.encode();
            let deploy_header = deploy_stream_common_header(&deploy_units)?;
            let first_unit_header = deploy_stream_unit_header(&deploy_units[0]);
            digest.update(&enable_body);
            digest.update(&disable_body);
            digest.update(&deploy_header);
            digest.update(&first_unit_header);
            let sync_suffix = deploy_stream_sync_suffix(&sync_targets);
            let cache_stage = if cache_stream {
                if let Some(identity) = cache_identity {
                    let staged_units = deploy_units
                        .iter()
                        .map(|unit| {
                            usize::try_from(unit.flit_count)
                                .map(Vec::with_capacity)
                                .map_err(|_| {
                                    ProtocolError::LengthOverflow("Deploy stream cache unit")
                                })
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    Some(DeployStreamCacheStage::Prepared(
                        PreparedDeployStreamCache {
                            legacy_key: identity.legacy_key,
                            template_key: identity.template_key,
                            resident_bytes: raw_body_capacity
                                .saturating_sub(sync_targets.len() * NODE_SYNC_TARGET_BYTES),
                            binding: RustCachedDeployBinding {
                                enable_dma_ports: task_enable_flits
                                    .units
                                    .iter()
                                    .map(|unit| unit.dma_port)
                                    .collect(),
                                disable_dma_ports: task_disable_flits
                                    .units
                                    .iter()
                                    .map(|unit| unit.dma_port)
                                    .collect(),
                                deploy_dma_ports: deploy_units
                                    .iter()
                                    .map(|unit| unit.dma_port)
                                    .collect(),
                                sync_targets,
                            },
                            enable_units: common_to_template_units(task_enable_flits),
                            disable_units: common_to_template_units(task_disable_flits),
                            deploy_units: staged_units,
                        },
                    ))
                } else {
                    let mut body = Vec::with_capacity(raw_body_capacity);
                    body.extend_from_slice(&enable_body);
                    body.extend_from_slice(&disable_body);
                    body.extend_from_slice(&deploy_header);
                    body.extend_from_slice(&first_unit_header);
                    Some(DeployStreamCacheStage::LegacyBody(body))
                }
            } else {
                None
            };

            let units = deploy_units
                .into_iter()
                .map(|unit| DeployStreamUnitState {
                    dma_port: unit.dma_port,
                    flit_count: unit.flit_count,
                    received_flits: 0,
                })
                .collect();
            entries.push(DeployStreamEntryState {
                request_ids,
                board_node_id,
                task_id,
                candidate,
                previous_digest,
                deploy_sequence,
                digest: Some(digest),
                units,
                current_unit: 0,
                sync_suffix,
                cache_stage,
                outputs: Vec::new(),
            });
        }
        self.deploy_stream = Some(DeployStreamState {
            stream_id: begin.stream_id,
            next_chunk_index: 0,
            successful_data_commands: 0,
            entries,
        });
        Ok(())
    }

    pub(crate) fn push_deploy_stream_data(
        &mut self,
        data: RustDeployStreamData,
    ) -> Result<(), RuntimeError> {
        self.ensure_recovery_clear()?;
        let (transfers, port_owners) = {
            let stream = self.deploy_stream.as_ref().ok_or_else(|| {
                RuntimeError::InvalidDeployStream(format!(
                    "stream {} has not begun",
                    data.stream_id
                ))
            })?;
            if stream.stream_id != data.stream_id {
                return Err(RuntimeError::InvalidDeployStream(format!(
                    "active stream is {}, request names {}",
                    stream.stream_id, data.stream_id
                )));
            }
            if stream.next_chunk_index != data.chunk_index {
                return Err(RuntimeError::InvalidDeployStream(format!(
                    "stream {} expects data command {}, got {}",
                    data.stream_id, stream.next_chunk_index, data.chunk_index
                )));
            }

            let mut ports = BTreeSet::new();
            let mut entry_indexes = BTreeSet::new();
            let mut port_owners = BTreeMap::new();
            let mut transfers = Vec::with_capacity(data.chunks.len());
            for chunk in &data.chunks {
                let entry_index = usize::try_from(chunk.message_index).map_err(|_| {
                    RuntimeError::InvalidDeployStream("message index overflows usize".into())
                })?;
                let entry = stream.entries.get(entry_index).ok_or_else(|| {
                    RuntimeError::InvalidDeployStream(format!(
                        "message index {} is out of range",
                        chunk.message_index
                    ))
                })?;
                let unit_index = usize::try_from(chunk.unit_index).map_err(|_| {
                    RuntimeError::InvalidDeployStream("unit index overflows usize".into())
                })?;
                if unit_index != entry.current_unit {
                    return Err(RuntimeError::InvalidDeployStream(format!(
                        "task {} expects unit {}, got {unit_index}",
                        entry.task_id, entry.current_unit
                    )));
                }
                let unit = entry.units.get(unit_index).ok_or_else(|| {
                    RuntimeError::InvalidDeployStream(format!(
                        "task {} has no unit {unit_index}",
                        entry.task_id
                    ))
                })?;
                if chunk.flit_offset != unit.received_flits {
                    return Err(RuntimeError::InvalidDeployStream(format!(
                        "task {} unit {unit_index} expects offset {}, got {}",
                        entry.task_id, unit.received_flits, chunk.flit_offset
                    )));
                }
                let chunk_flits = u64::try_from(chunk.flits.len()).map_err(|_| {
                    RuntimeError::InvalidDeployStream("chunk flit count overflows u64".into())
                })?;
                let chunk_end = chunk.flit_offset.checked_add(chunk_flits).ok_or_else(|| {
                    RuntimeError::InvalidDeployStream("chunk flit range overflows".into())
                })?;
                if chunk.flit_offset % 4 != 0 || chunk_flits % 4 != 0 || chunk_end > unit.flit_count
                {
                    return Err(RuntimeError::InvalidDeployStream(format!(
                        "task {} unit {unit_index} chunk is not a bounded four-flit package range",
                        entry.task_id
                    )));
                }
                if !ports.insert(unit.dma_port) {
                    return Err(RuntimeError::InvalidDeployStream(format!(
                        "data command repeats DMA port {}",
                        unit.dma_port
                    )));
                }
                if !entry_indexes.insert(entry_index) {
                    return Err(RuntimeError::InvalidDeployStream(format!(
                        "data command repeats task entry {entry_index}"
                    )));
                }
                port_owners.insert(unit.dma_port, entry_index);
                transfers.push(DmaTransfer {
                    port: unit.dma_port,
                    flits: chunk.flits.clone().into(),
                });
            }
            (transfers, port_owners)
        };

        if transfers.len() > 1 {
            self.set_batch_trace_context();
        } else if let Some(chunk) = data.chunks.first() {
            let entry = &self
                .deploy_stream
                .as_ref()
                .expect("validated stream remains active")
                .entries[chunk.message_index as usize];
            self.trace_context = DmaTraceContext {
                request_id: entry.request_ids.first().copied(),
                task_id: Some(entry.task_id),
            };
            self.backend.set_trace_context(self.trace_context);
        }
        let mut outputs = Vec::new();
        self.transact(DmaPhase::Deploy, transfers, &mut outputs)?;

        let stream = self
            .deploy_stream
            .as_mut()
            .expect("validated stream remains active after successful DMA");
        for chunk in &data.chunks {
            let entry = &mut stream.entries[chunk.message_index as usize];
            update_deploy_stream_entry(entry, &chunk.flits)?;
        }
        for output in outputs {
            let entry_index = port_owners.get(&output.port).copied().ok_or_else(|| {
                RuntimeError::InvalidDeployStream(format!(
                    "DMA returned unowned stream port {}",
                    output.port
                ))
            })?;
            stream.entries[entry_index].outputs.push(output);
        }
        stream.next_chunk_index = stream.next_chunk_index.checked_add(1).ok_or_else(|| {
            RuntimeError::InvalidDeployStream("data command index overflows u32".into())
        })?;
        stream.successful_data_commands = stream
            .successful_data_commands
            .checked_add(1)
            .ok_or_else(|| {
                RuntimeError::InvalidDeployStream("data command count overflows u32".into())
            })?;
        Ok(())
    }

    pub(crate) fn commit_deploy_stream(
        &mut self,
        stream_id: u64,
    ) -> Result<Vec<DeployStreamCommitEntry>, RuntimeError> {
        self.ensure_recovery_clear()?;
        let stream = self.deploy_stream.as_ref().ok_or_else(|| {
            RuntimeError::InvalidDeployStream(format!("stream {stream_id} has not begun"))
        })?;
        if stream.stream_id != stream_id {
            return Err(RuntimeError::InvalidDeployStream(format!(
                "active stream is {}, request names {stream_id}",
                stream.stream_id
            )));
        }
        for entry in &stream.entries {
            if entry.current_unit != entry.units.len() {
                return Err(RuntimeError::InvalidDeployStream(format!(
                    "task {} has received {}/{} Deploy units",
                    entry.task_id,
                    entry.current_unit,
                    entry.units.len()
                )));
            }
        }

        let stream = self
            .deploy_stream
            .take()
            .expect("validated stream remains active");
        let mut committed = Vec::with_capacity(stream.entries.len());
        let mut candidates = Vec::with_capacity(stream.entries.len());
        let mut cache_entries = Vec::with_capacity(stream.entries.len());
        for mut entry in stream.entries {
            let transition_output = entry
                .digest
                .take()
                .expect("active stream entry retains its digest")
                .finalize();
            entry.candidate.deployment_digest = Some(transition_output);
            let transition_input = DeployDigestTransitionInput {
                previous: entry.previous_digest,
                deploy_sequence: entry.deploy_sequence,
            };
            if let Some(cache_stage) = entry.cache_stage.take() {
                match cache_stage {
                    DeployStreamCacheStage::LegacyBody(body) => {
                        if let Ok(parsed) = DeployBody::parse(&body) {
                            cache_entries.push(DeployCacheInsert::from_body(
                                entry.task_id,
                                entry.board_node_id,
                                &body,
                                parsed,
                                transition_input,
                                transition_output,
                            ));
                        }
                    }
                    DeployStreamCacheStage::Prepared(prepared) => {
                        cache_entries.push(prepared.into_insert(
                            entry.task_id,
                            entry.board_node_id,
                            transition_input,
                            transition_output,
                        ));
                    }
                }
            }
            candidates.push((entry.task_id, entry.candidate));
            committed.push(DeployStreamCommitEntry {
                request_ids: entry.request_ids.clone(),
                board_node_id: entry.board_node_id,
                report: ExecutionReport {
                    request_id: entry.request_ids.first().copied(),
                    task_id: Some(entry.task_id),
                    cmd_type: CmdType::Deploy,
                    outputs: entry.outputs,
                    response_body: None,
                    fired_spike_groups: Vec::new(),
                },
            });
        }
        for (task_id, candidate) in candidates {
            self.tasks.insert(task_id, candidate);
        }
        for cache_entry in cache_entries {
            self.deploy_cache.insert(cache_entry);
        }
        Ok(committed)
    }

    pub(crate) fn abort_deploy_stream(&mut self, stream_id: u64) -> Result<(), RuntimeError> {
        let stream = self.deploy_stream.as_ref().ok_or_else(|| {
            RuntimeError::InvalidDeployStream(format!("stream {stream_id} has not begun"))
        })?;
        if stream.stream_id != stream_id {
            return Err(RuntimeError::InvalidDeployStream(format!(
                "active stream is {}, request names {stream_id}",
                stream.stream_id
            )));
        }
        let wrote_hardware = stream.successful_data_commands != 0;
        self.deploy_stream = None;
        if wrote_hardware {
            let detail = format!("Deploy stream {stream_id} aborted after partial DMA writes");
            self.mark_manual_recovery("streamed Deploy abort", detail);
            return Err(RuntimeError::HardwareRecoveryRequired(
                self.recovery
                    .clone()
                    .expect("manual recovery was just recorded"),
            ));
        }
        Ok(())
    }

    pub(crate) fn execute_cached_deploy_batch(
        &mut self,
        requests: Vec<CachedDeployRequest>,
    ) -> Result<Option<Vec<CachedDeployCommitEntry>>, RuntimeError> {
        self.ensure_hardware_ready()?;
        if !(1..=RUST_CACHED_DEPLOY_MAX_MESSAGES).contains(&requests.len()) {
            return Err(RuntimeError::InvalidCachedDeploy(format!(
                "batch must contain 1..={RUST_CACHED_DEPLOY_MAX_MESSAGES} entries, found {}",
                requests.len()
            )));
        }

        let mut candidates = HashMap::<u32, TaskState>::new();
        let mut transfers = Vec::new();
        let mut port_owners = BTreeMap::new();
        let mut prepared = Vec::with_capacity(requests.len());

        for (index, request) in requests.into_iter().enumerate() {
            let request_id = request.request_ids.first().copied().ok_or_else(|| {
                RuntimeError::InvalidCachedDeploy(format!("entry {index} has no request ID"))
            })?;
            let task_id = task_id_from_request_id(request_id);
            if !request
                .request_ids
                .iter()
                .all(|request_id| task_id_from_request_id(*request_id) == task_id)
            {
                return Err(RuntimeError::InvalidCachedDeploy(format!(
                    "entry {index} for task {task_id} mixes task IDs"
                )));
            }

            let candidate = candidates.entry(task_id).or_insert_with(|| {
                self.tasks.get(&task_id).cloned().unwrap_or(TaskState {
                    task_id,
                    ..TaskState::default()
                })
            });
            let deploy_sequence = candidate
                .deploy_commands
                .checked_add(1)
                .ok_or(RuntimeError::DeployCommandCountOverflow(task_id))?;
            let transition_input = DeployDigestTransitionInput {
                previous: candidate.deployment_digest,
                deploy_sequence,
            };
            let (template, binding, transition_output) =
                if let Some(binding) = request.binding.clone() {
                    let Some((template, cached_transition)) =
                        self.deploy_cache.get_template_transition(
                            &request.cache_key,
                            task_id,
                            request.board_node_id,
                            &binding,
                            transition_input,
                        )
                    else {
                        return Ok(None);
                    };
                    let transition_output = if let Some(output) = cached_transition {
                        output
                    } else {
                        let output = template.deployment_digest(
                            &binding,
                            candidate.deployment_digest.as_ref(),
                            task_id,
                            request.board_node_id,
                            deploy_sequence,
                        )?;
                        self.deploy_cache.remember_binding_transition(
                            DeployBindingTransitionKey {
                                template_key: request.cache_key,
                                task_id,
                                board_node_id: request.board_node_id,
                                binding: binding.clone(),
                                transition_input,
                            },
                            output,
                        );
                        output
                    };
                    (template, binding, transition_output)
                } else {
                    let Some(cached) = self.deploy_cache.get_legacy(
                        &request.cache_key,
                        task_id,
                        request.board_node_id,
                        transition_input,
                    ) else {
                        return Ok(None);
                    };
                    cached
                };
            let deploy_transfers = template
                .deploy_transfers(&binding)
                .map_err(RuntimeError::InvalidCachedDeploy)?;
            if deploy_transfers.is_empty() {
                return Err(RuntimeError::InvalidCachedDeploy(format!(
                    "task {task_id} template has no DMA transfer"
                )));
            };
            for transfer in &deploy_transfers {
                if let Some(owner) = port_owners.insert(transfer.port, index) {
                    return Err(RuntimeError::InvalidCachedDeploy(format!(
                        "DMA port {} is shared by cached Deploy entries {owner} and {index}",
                        transfer.port
                    )));
                }
            }

            candidate.deployment_digest = Some(transition_output);
            candidate.deploy_commands = deploy_sequence;
            template
                .merge_enable_disable(&binding, candidate)
                .map_err(RuntimeError::InvalidCachedDeploy)?;
            transfers.extend(deploy_transfers);
            prepared.push((request, task_id));
        }

        self.set_batch_trace_context();
        let mut outputs = Vec::new();
        self.transact(DmaPhase::Deploy, transfers, &mut outputs)?;
        let partitioned = self.partition_batch_outputs(
            outputs,
            &port_owners,
            prepared.len(),
            "cached parallel Deploy",
        )?;
        for (task_id, candidate) in candidates {
            self.tasks.insert(task_id, candidate);
        }

        Ok(Some(
            prepared
                .into_iter()
                .zip(partitioned)
                .map(|((request, task_id), outputs)| CachedDeployCommitEntry {
                    report: ExecutionReport {
                        request_id: request.request_ids.first().copied(),
                        task_id: Some(task_id),
                        cmd_type: CmdType::Deploy,
                        outputs,
                        response_body: None,
                        fired_spike_groups: Vec::new(),
                    },
                    request_ids: request.request_ids,
                    board_node_id: request.board_node_id,
                })
                .collect(),
        ))
    }

    pub fn execute(&mut self, message: &Message<'_>) -> Result<ExecutionReport, RuntimeError> {
        let request_id = message.request_id();
        let request_task = message.task_id();
        self.trace_context = DmaTraceContext {
            request_id,
            task_id: request_task,
        };
        self.backend.set_trace_context(self.trace_context);
        let payload = message.payload()?;
        let mut outputs = Vec::new();
        let mut fired_spike_groups = Vec::new();

        if !matches!(
            message.header.cmd_type,
            CmdType::NodeReset | CmdType::RustNodeStatus
        ) {
            self.ensure_hardware_ready()?;
        }

        let mut response_body = None;

        match (message.header.cmd_type, payload) {
            (CmdType::Deploy, Payload::Deploy(body)) => {
                let task_id = request_task.ok_or(RuntimeError::MissingRequestId)?;
                self.deploy(
                    task_id,
                    message.header.board_node_id,
                    message.body,
                    body,
                    &mut outputs,
                )?;
            }
            (CmdType::SetTickLen, Payload::Common(body)) => {
                let task_id = request_task.ok_or(RuntimeError::MissingRequestId)?;
                self.set_tick_length(task_id, &body)?;
            }
            (CmdType::Spk, Payload::Spike(body)) => {
                let task_id = request_task.ok_or(RuntimeError::MissingRequestId)?;
                let task = self
                    .tasks
                    .get(&task_id)
                    .cloned()
                    .ok_or(RuntimeError::TaskNotDeployed(task_id))?;

                fired_spike_groups = input_spike_groups(
                    task_id,
                    unix_time_ms(),
                    task.tick_length,
                    task.scheduled_tick_count,
                    &body,
                );
                self.run_spike(&task, &body, &mut outputs)?;
            }
            (
                CmdType::TensorComputationGraphDeploy,
                Payload::TensorComputationGraphDeploy(body),
            ) => {
                let task_id = request_task.ok_or(RuntimeError::MissingRequestId)?;
                self.cache_tensor_graph(task_id, body)?;
            }
            (CmdType::Tensor, Payload::Tensor(body)) => {
                let task_id = request_task.ok_or(RuntimeError::MissingRequestId)?;
                response_body = Some(self.run_tensor(task_id, body, &mut outputs)?);
            }
            (CmdType::Reset, Payload::Common(body)) => {
                self.transact_common(DmaPhase::Reset, &body, &mut outputs)?;
            }
            (CmdType::Read, Payload::Common(body)) => {
                self.transact_common(DmaPhase::Read, &body, &mut outputs)?;
            }
            (CmdType::Write, Payload::Common(body)) => {
                self.transact_common(DmaPhase::Write, &body, &mut outputs)?;
            }
            (CmdType::Destroy, Payload::Destroy { task_id: body_task }) => {
                if let Some(request_task) = request_task {
                    if request_task != body_task {
                        return Err(RuntimeError::DestroyTaskMismatch {
                            request_task,
                            body_task,
                        });
                    }
                }
                self.tasks.remove(&body_task);
            }
            (CmdType::NodeReset, Payload::NodeReset) => {
                self.tasks.clear();
                self.current_tick_length.clear();
                self.current_time_parity = 0;
                self.deploy_stream = None;
                match self.backend.reset() {
                    Ok(()) => self.recovery = None,
                    Err(error) => {
                        self.recovery = Some(RecoveryState {
                            operation: "NodeReset".to_string(),
                            detail: error.to_string(),
                        });
                        return Err(error.into());
                    }
                }
            }
            (CmdType::RustNodeStatus, Payload::RustNodeStatusRequest) => {
                response_body = Some(self.status().encode());
            }
            (cmd, _) => return Err(RuntimeError::Unsupported(cmd)),
        }

        Ok(ExecutionReport {
            request_id,
            task_id: request_task,
            cmd_type: message.header.cmd_type,
            outputs,
            response_body,
            fired_spike_groups,
        })
    }

    /// Executes a queued group while preserving the official one-request/one-reply protocol.
    /// Disjoint Deploy commands may share one DMA round. SPK batches remain ordered because
    /// independent ingress tick markers cannot preserve one global hardware time step.
    pub fn execute_batch(&mut self, messages: &[Message<'_>]) -> BatchExecutionReport {
        if messages.len() < 2 {
            return self
                .execute_sequential_batch(messages, "batch contains fewer than two requests");
        }

        let command = messages[0].header.cmd_type;
        if messages
            .iter()
            .any(|message| message.header.cmd_type != command)
        {
            return self.execute_sequential_batch(messages, "batch mixes command types");
        }

        match command {
            CmdType::Deploy => match self.plan_parallel_deploy(messages) {
                Ok(plan) => {
                    let task_count = plan.candidates.len();
                    let started = std::time::Instant::now();
                    let reports = match self.execute_parallel_deploy(plan) {
                        Ok(reports) => reports.into_iter().map(Ok).collect(),
                        Err(error) => vec![Err(error); messages.len()],
                    };
                    emit(
                        TraceEvent::new("node", "command_batch")
                            .command("Deploy")
                            .duration(started)
                            .detail(format!(
                                "mode=parallel requests={} tasks={task_count}",
                                messages.len()
                            )),
                    );
                    BatchExecutionReport {
                        mode: BatchExecutionMode::ParallelDeploy,
                        reports,
                    }
                }
                Err(reason) => self.execute_sequential_batch(messages, reason),
            },
            // A physical SPK advances one chip-global tick stream.  Combining
            // two ordinary tasks here would merge their Enable/Disable flits
            // and make their phase state look disjoint at the DMA layer while
            // remaining shared in hardware.  Empty ticks do not create a
            // second clock domain, so this path is deliberately serialized.
            // TickDomain's composite-owner bulk path is the only supported
            // multi-member optimization because it emits one owner clock and
            // demultiplexes logical outputs above it.
            CmdType::Spk => self.execute_sequential_batch(
                messages,
                "ordinary multi-task SPK is serialized: Enable/Disable share the chip-global tick/phase; use TickDomain composite bulk for co-scheduled members",
            ),
            _ => self.execute_sequential_batch(
                messages,
                format!("command {command:?} is not parallelizable"),
            ),
        }
    }

    fn plan_parallel_spike(
        &self,
        messages: &[Message<'_>],
    ) -> Result<ParallelSpikePlan, String> {
        let mut requests = Vec::with_capacity(messages.len());
        let mut tasks = Vec::with_capacity(messages.len());
        let mut bodies = Vec::with_capacity(messages.len());
        let mut spike_transfers = Vec::new();
        let mut port_owners = BTreeMap::<u32, usize>::new();
        let mut tick_length_flits = BTreeMap::<u32, u32>::new();
        let mut enable_flits = BTreeMap::<u32, Vec<u32>>::new();
        let mut disable_flits = BTreeMap::<u32, Vec<u32>>::new();
        let mut shared_tick_count = None;
        let mut shared_tick_length = None;
        let mut shared_time_parity = None;

        for (index, message) in messages.iter().enumerate() {
            let task_id = message
                .task_id()
                .ok_or_else(|| format!("SPK request {index} has no task ID"))?;
            let payload = message
                .payload()
                .map_err(|error| format!("SPK request {index} is invalid: {error}"))?;
            let Payload::Spike(body) = payload else {
                return Err(format!("SPK request {index} has the wrong payload"));
            };
            let task = self
                .tasks
                .get(&task_id)
                .cloned()
                .ok_or_else(|| format!("SPK task {task_id} is not deployed"))?;

            let tick_count = body.ticks.len();
            if tick_count == 0 {
                return Err(format!("SPK task {task_id} has an empty tick body"));
            }
            if shared_tick_count.get_or_insert(tick_count) != &tick_count {
                return Err(
                    "parallel SPK requires equal tick counts so one global time step is preserved"
                        .to_string(),
                );
            }
            if shared_tick_length.get_or_insert(task.tick_length) != &task.tick_length {
                return Err(
                    "parallel SPK requires equal task tick lengths to preserve one physical tick"
                        .to_string(),
                );
            }
            if shared_time_parity.get_or_insert(task.time_parity) != &task.time_parity {
                return Err(
                    "parallel SPK requires equal task time parity before the shared round"
                        .to_string(),
                );
            }

            for port in task
                .tick_length_flits
                .keys()
                .chain(task.enable_flits.keys())
                .chain(task.disable_flits.keys())
            {
                claim_batch_port(&mut port_owners, *port, index, "parallel SPK")?;
            }
            let transfers = transfers_from_spike(&body);
            for transfer in &transfers {
                claim_batch_port(&mut port_owners, transfer.port, index, "parallel SPK")?;
            }

            for (port, value) in &task.tick_length_flits {
                if let Some(previous) = tick_length_flits.insert(*port, *value) {
                    if previous != *value {
                        return Err(format!(
                            "parallel SPK task {task_id} tick length conflicts on DMA port {port}"
                        ));
                    }
                }
            }
            for (port, flits) in &task.enable_flits {
                enable_flits.insert(*port, flits.clone());
            }
            for (port, flits) in &task.disable_flits {
                disable_flits.insert(*port, flits.clone());
            }

            requests.push(BatchRequest {
                request_id: message.request_id(),
                task_id,
                cmd_type: CmdType::Spk,
            });
            tasks.push(task);
            bodies.push(body.clone());
            spike_transfers.extend(transfers);
        }

        let Some(shared_time_parity) = shared_time_parity else {
            return Err("parallel SPK has no tasks".to_string());
        };
        Ok(ParallelSpikePlan {
            requests,
            tasks,
            bodies,
            spike_transfers,
            port_owners,
            tick_length_flits,
            enable_flits,
            disable_flits,
            tick_count: shared_tick_count.expect("parallel SPK tick count is set"),
            time_parity: shared_time_parity,
            fired_time: unix_time_ms(),
        })
    }

    fn execute_parallel_spike(
        &mut self,
        plan: ParallelSpikePlan,
    ) -> Result<Vec<ExecutionReport>, RuntimeError> {
        self.ensure_hardware_ready()?;
        self.set_batch_trace_context();
        let mut outputs = Vec::new();

        self.apply_tick_length(&plan.tick_length_flits, &mut outputs)?;
        self.align_time_parity(plan.time_parity)?;

        if let Err(error) = self.transact_map(DmaPhase::Enable, &plan.enable_flits, &mut outputs) {
            let _ = self.transact_map(DmaPhase::Disable, &plan.disable_flits, &mut outputs);
            return Err(error);
        }
        if let Err(error) = self.synchronize(ChipSyncPhase::BeforeSpike) {
            let _ = self.transact_map(DmaPhase::Disable, &plan.disable_flits, &mut outputs);
            return Err(error);
        }

        let leading_empty_tick = std::env::var("DARWIN_NODE_RS_PARALLEL_SPIKE_LEADING_EMPTY_TICK")
            .as_deref()
            == Ok("1");
        let spike_transfers = if leading_empty_tick {
            plan.spike_transfers
                .iter()
                .map(prepend_empty_output_tick)
                .collect()
        } else {
            plan.spike_transfers
        };
        let physical_ticks = if leading_empty_tick {
            plan.tick_count + 1
        } else {
            plan.tick_count
        };
        let spike_result = self.transact(
            DmaPhase::Spike {
                ticks: physical_ticks,
            },
            spike_transfers,
            &mut outputs,
        );
        let post_sync_result = self.synchronize(ChipSyncPhase::AfterSpike);
        let disable_result = self.transact_map(DmaPhase::Disable, &plan.disable_flits, &mut outputs);

        spike_result?;
        post_sync_result?;
        disable_result?;

        if leading_empty_tick {
            strip_first_output_tick(&mut outputs);
        }

        let parity_delta = (plan.tick_count as u32) & 1;
        self.current_time_parity = (self.current_time_parity + parity_delta) & 1;

        let partitioned = self.partition_batch_outputs(
            outputs,
            &plan.port_owners,
            plan.requests.len(),
            "parallel SPK",
        )?;

        let mut reports = Vec::with_capacity(plan.requests.len());
        for (index, request) in plan.requests.into_iter().enumerate() {
            let task = &plan.tasks[index];
            let body = &plan.bodies[index];
            let fired_spike_groups = input_spike_groups(
                task.task_id,
                plan.fired_time,
                task.tick_length,
                task.scheduled_tick_count,
                body,
            );
            if let Some(stored_task) = self.tasks.get_mut(&task.task_id) {
                stored_task.time_parity = (stored_task.time_parity + parity_delta) & 1;
                stored_task.scheduled_tick_count = stored_task
                    .scheduled_tick_count
                    .wrapping_add(plan.tick_count as u32);
            }
            reports.push(ExecutionReport {
                request_id: request.request_id,
                task_id: Some(request.task_id),
                cmd_type: request.cmd_type,
                outputs: partitioned[index].clone(),
                response_body: None,
                fired_spike_groups,
            });
        }
        Ok(reports)
    }

    fn execute_sequential_batch(
        &mut self,
        messages: &[Message<'_>],
        reason: impl Into<String>,
    ) -> BatchExecutionReport {
        let reason = reason.into();
        emit(
            TraceEvent::new("node", "command_batch")
                .command(format!(
                    "{:?}",
                    messages.first().map(|item| item.header.cmd_type)
                ))
                .outcome("fallback")
                .detail(format!(
                    "mode=sequential requests={}: {reason}",
                    messages.len()
                )),
        );
        BatchExecutionReport {
            mode: BatchExecutionMode::Sequential {
                reason: reason.clone(),
            },
            reports: messages
                .iter()
                .map(|message| self.execute(message))
                .collect(),
        }
    }

    fn plan_parallel_deploy(&self, messages: &[Message<'_>]) -> Result<DeployBatchPlan, String> {
        let mut requests = Vec::with_capacity(messages.len());
        let mut transfers = Vec::new();
        let mut port_owners = BTreeMap::new();
        let mut candidates = HashMap::<u32, TaskState>::new();
        let mut cache_entries = Vec::with_capacity(messages.len());

        for (index, message) in messages.iter().enumerate() {
            let task_id = message
                .task_id()
                .ok_or_else(|| format!("Deploy request {index} has no task ID"))?;
            let payload = message
                .payload()
                .map_err(|error| format!("Deploy request {index} is invalid: {error}"))?;
            let Payload::Deploy(body) = payload else {
                return Err(format!("Deploy request {index} has the wrong payload"));
            };
            let candidate = candidates.entry(task_id).or_insert_with(|| {
                self.tasks.get(&task_id).cloned().unwrap_or(TaskState {
                    task_id,
                    ..TaskState::default()
                })
            });
            let previous_digest = candidate.deployment_digest;
            let deploy_sequence = candidate
                .deploy_commands
                .checked_add(1)
                .ok_or_else(|| format!("task {task_id} Deploy command count overflows u32"))?;
            let transition_output = extend_deployment_digest(
                previous_digest.as_ref(),
                task_id,
                message.header.board_node_id,
                deploy_sequence,
                message.body,
            );
            candidate.deployment_digest = Some(transition_output);
            candidate.deploy_commands = deploy_sequence;
            merge_common(&mut candidate.enable_flits, &body.task_enable_flits);
            merge_common(&mut candidate.disable_flits, &body.task_disable_flits);
            candidate.sync_target_count = body.sync_targets.len();

            let cache_entry = DeployCacheInsert::from_body(
                task_id,
                message.header.board_node_id,
                message.body,
                body,
                DeployDigestTransitionInput {
                    previous: previous_digest,
                    deploy_sequence,
                },
                transition_output,
            );
            let deploy_transfers = cache_entry
                .template
                .deploy_transfers(&cache_entry.binding)
                .map_err(|error| format!("task {task_id} has an invalid binding: {error}"))?;
            if deploy_transfers.is_empty() {
                return Err(format!("task {task_id} Deploy request has no DMA transfer"));
            }
            for transfer in &deploy_transfers {
                if let Some(owner) = port_owners.insert(transfer.port, index) {
                    return Err(format!(
                        "DMA port {} is shared by Deploy requests {owner} and {index}",
                        transfer.port
                    ));
                }
            }

            requests.push(BatchRequest {
                request_id: message.request_id(),
                task_id,
                cmd_type: CmdType::Deploy,
            });
            cache_entries.push(cache_entry);
            transfers.extend(deploy_transfers);
        }

        Ok(DeployBatchPlan {
            requests,
            transfers,
            port_owners,
            candidates,
            cache_entries,
        })
    }

    fn execute_parallel_deploy(
        &mut self,
        plan: DeployBatchPlan,
    ) -> Result<Vec<ExecutionReport>, RuntimeError> {
        self.ensure_hardware_ready()?;
        self.set_batch_trace_context();
        let mut outputs = Vec::new();
        self.transact(DmaPhase::Deploy, plan.transfers, &mut outputs)?;
        let partitioned = self.partition_batch_outputs(
            outputs,
            &plan.port_owners,
            plan.requests.len(),
            "parallel Deploy",
        )?;
        for cache_entry in plan.cache_entries {
            self.deploy_cache.insert(cache_entry);
        }
        for (task_id, candidate) in plan.candidates {
            self.tasks.insert(task_id, candidate);
        }
        Ok(plan
            .requests
            .into_iter()
            .zip(partitioned)
            .map(|(request, outputs)| ExecutionReport {
                request_id: request.request_id,
                task_id: Some(request.task_id),
                cmd_type: request.cmd_type,
                outputs,
                response_body: None,
                fired_spike_groups: Vec::new(),
            })
            .collect())
    }

    fn set_batch_trace_context(&mut self) {
        self.trace_context = DmaTraceContext::default();
        self.backend.set_trace_context(self.trace_context);
    }

    fn partition_batch_outputs(
        &mut self,
        outputs: Vec<DmaOutput>,
        port_owners: &BTreeMap<u32, usize>,
        request_count: usize,
        operation: &str,
    ) -> Result<Vec<Vec<DmaOutput>>, RuntimeError> {
        let mut partitioned = vec![Vec::new(); request_count];
        for output in outputs {
            let Some(owner) = port_owners.get(&output.port).copied() else {
                let error = DmaError::Protocol(format!(
                    "{operation} returned unowned DMA port {}",
                    output.port
                ));
                self.mark_recovery(format!("{operation} output demultiplex"), &error);
                return Err(error.into());
            };
            partitioned[owner].push(output);
        }
        Ok(partitioned)
    }

    fn cache_tensor_graph(
        &mut self,
        task_id: u32,
        body: TensorComputationGraphBody,
    ) -> Result<(), RuntimeError> {
        validate_tensor_channel("input", body.input_channel)?;
        validate_tensor_channel("output", body.output_channel)?;
        let task = self
            .tasks
            .get_mut(&task_id)
            .ok_or(RuntimeError::TaskNotDeployed(task_id))?;
        task.tensor_graph = Some(TensorGraphState {
            input_channel: body.input_channel,
            output_channel: body.output_channel,
            targets: body.targets,
        });
        Ok(())
    }

    fn run_tensor(
        &mut self,
        task_id: u32,
        body: TensorBody,
        outputs: &mut Vec<DmaOutput>,
    ) -> Result<Vec<u8>, RuntimeError> {
        if body.data.is_empty() {
            return Err(RuntimeError::EmptyTensorInput);
        }
        let graph = self
            .tasks
            .get(&task_id)
            .ok_or(RuntimeError::TaskNotDeployed(task_id))?
            .tensor_graph
            .clone()
            .ok_or(RuntimeError::TensorGraphNotConfigured(task_id))?;
        if !graph.targets.is_empty() {
            return Err(RuntimeError::TensorForwardingUnsupported {
                task_id,
                target_count: graph.targets.len(),
            });
        }

        let first_output = outputs.len();
        self.transact(
            DmaPhase::Tensor,
            vec![DmaTransfer {
                port: graph.input_channel,
                flits: body.data.into(),
            }],
            outputs,
        )?;
        let data = outputs[first_output..]
            .iter()
            .flat_map(|output| output.flits.iter().copied())
            .collect();
        Ok(TensorBody::new(data).encode())
    }

    fn deploy(
        &mut self,
        task_id: u32,
        board_node_id: u32,
        raw_body: &[u8],
        body: DeployBody,
        outputs: &mut Vec<DmaOutput>,
    ) -> Result<(), RuntimeError> {
        let mut candidate = self.tasks.get(&task_id).cloned().unwrap_or(TaskState {
            task_id,
            ..TaskState::default()
        });
        let deploy_sequence = candidate
            .deploy_commands
            .checked_add(1)
            .ok_or(RuntimeError::DeployCommandCountOverflow(task_id))?;
        let previous_digest = candidate.deployment_digest;
        let transition_output = extend_deployment_digest(
            previous_digest.as_ref(),
            task_id,
            board_node_id,
            deploy_sequence,
            raw_body,
        );
        candidate.deployment_digest = Some(transition_output);
        candidate.deploy_commands = deploy_sequence;
        merge_common(&mut candidate.enable_flits, &body.task_enable_flits);
        merge_common(&mut candidate.disable_flits, &body.task_disable_flits);
        candidate.sync_target_count = body.sync_targets.len();

        let cache_entry = DeployCacheInsert::from_body(
            task_id,
            board_node_id,
            raw_body,
            body,
            DeployDigestTransitionInput {
                previous: previous_digest,
                deploy_sequence,
            },
            transition_output,
        );
        let deploy_transfers = cache_entry
            .template
            .deploy_transfers(&cache_entry.binding)
            .map_err(RuntimeError::InvalidCachedDeploy)?;

        self.transact(DmaPhase::Deploy, deploy_transfers, outputs)?;
        self.deploy_cache.insert(cache_entry);
        self.tasks.insert(task_id, candidate);
        Ok(())
    }

    fn run_spike(
        &mut self,
        task: &TaskState,
        body: &crate::protocol::SpikeBody,
        outputs: &mut Vec<DmaOutput>,
    ) -> Result<(), RuntimeError> {
        self.apply_tick_length(&task.tick_length_flits, outputs)?;
        self.align_time_parity(task.time_parity)?;

        if let Err(error) = self.transact_map(DmaPhase::Enable, &task.enable_flits, outputs) {
            let _ = self.transact_map(DmaPhase::Disable, &task.disable_flits, outputs);
            return Err(error);
        }
        if let Err(error) = self.synchronize(ChipSyncPhase::BeforeSpike) {
            let _ = self.transact_map(DmaPhase::Disable, &task.disable_flits, outputs);
            return Err(error);
        }

        let spike_result = self.transact(
            DmaPhase::Spike {
                ticks: body.ticks.len(),
            },
            transfers_from_spike(body),
            outputs,
        );
        let post_sync_result = self.synchronize(ChipSyncPhase::AfterSpike);
        let disable_result = self.transact_map(DmaPhase::Disable, &task.disable_flits, outputs);

        spike_result?;
        post_sync_result?;
        disable_result?;

        let parity_delta = (body.ticks.len() as u32) & 1;
        self.current_time_parity = (self.current_time_parity + parity_delta) & 1;
        if let Some(stored_task) = self.tasks.get_mut(&task.task_id) {
            stored_task.time_parity = (stored_task.time_parity + parity_delta) & 1;
            stored_task.scheduled_tick_count = stored_task
                .scheduled_tick_count
                .wrapping_add(body.ticks.len() as u32);
        }
        Ok(())
    }

    fn set_tick_length(&mut self, task_id: u32, body: &CommonBody) -> Result<(), RuntimeError> {
        if body.units.is_empty() {
            return Err(RuntimeError::InvalidTickLengthBody);
        }

        let mut values = BTreeMap::new();
        for unit in &body.units {
            if unit.flits.len() != 1 {
                return Err(RuntimeError::InvalidTickLengthUnit {
                    port: unit.dma_port,
                    flit_count: unit.flits.len(),
                });
            }
            // The official task map uses assignment, so a later duplicate port
            // in the same command replaces the earlier value.
            values.insert(unit.dma_port, unit.flits[0]);
        }

        let task = self
            .tasks
            .get_mut(&task_id)
            .ok_or(RuntimeError::TaskNotDeployed(task_id))?;
        task.tick_length_flits.extend(values);
        task.tick_length = parse_tick_length(body.units[0].flits[0]);
        Ok(())
    }

    fn apply_tick_length(
        &mut self,
        configured: &BTreeMap<u32, u32>,
        outputs: &mut Vec<DmaOutput>,
    ) -> Result<(), RuntimeError> {
        let changed = configured
            .iter()
            .filter(|(port, value)| self.current_tick_length.get(port) != Some(value))
            .map(|(port, value)| DmaTransfer {
                port: *port,
                flits: vec![*value].into(),
            })
            .collect::<Vec<_>>();
        self.transact(DmaPhase::TickLength, changed.clone(), outputs)?;
        for transfer in changed {
            self.current_tick_length
                .insert(transfer.port, transfer.flits[0]);
        }
        Ok(())
    }

    fn transact_common(
        &mut self,
        phase: DmaPhase,
        body: &CommonBody,
        outputs: &mut Vec<DmaOutput>,
    ) -> Result<(), RuntimeError> {
        self.transact(phase, transfers_from_common(body), outputs)
    }

    fn transact_map(
        &mut self,
        phase: DmaPhase,
        flits: &BTreeMap<u32, Vec<u32>>,
        outputs: &mut Vec<DmaOutput>,
    ) -> Result<(), RuntimeError> {
        let transfers = flits
            .iter()
            .map(|(port, flits)| DmaTransfer {
                port: *port,
                flits: flits.clone().into(),
            })
            .collect();
        self.transact(phase, transfers, outputs)
    }

    fn transact(
        &mut self,
        phase: DmaPhase,
        transfers: Vec<DmaTransfer>,
        outputs: &mut Vec<DmaOutput>,
    ) -> Result<(), RuntimeError> {
        if transfers.is_empty() {
            return Ok(());
        }
        let operation = format!("DMA {phase:?}");
        let phase_name = format!("{phase:?}");
        let ticks = match &phase {
            DmaPhase::Spike { ticks } => Some(*ticks),
            _ => None,
        };
        let input_flits = transfers.iter().map(|transfer| transfer.flits.len()).sum();
        let started = std::time::Instant::now();
        match self.backend.transact(phase, &transfers) {
            Ok(received) => {
                let output_flits = received.iter().map(|output| output.flits.len()).sum();
                let mut event = TraceEvent::new("node", "dma_round")
                    .request_id(self.trace_context.request_id)
                    .task_id(self.trace_context.task_id)
                    .dma_phase(phase_name)
                    .duration(started)
                    .input_flits(input_flits)
                    .output_flits(output_flits);
                if let Some(ticks) = ticks {
                    event = event.ticks(ticks);
                }
                emit(event);
                outputs.extend(received);
                Ok(())
            }
            Err(error) => {
                let mut event = TraceEvent::new("node", "dma_round")
                    .request_id(self.trace_context.request_id)
                    .task_id(self.trace_context.task_id)
                    .dma_phase(phase_name)
                    .outcome("error")
                    .duration(started)
                    .input_flits(input_flits)
                    .detail(error.to_string());
                if let Some(ticks) = ticks {
                    event = event.ticks(ticks);
                }
                emit(event);
                self.mark_recovery(operation, &error);
                Err(error.into())
            }
        }
    }

    fn synchronize(&mut self, phase: ChipSyncPhase) -> Result<(), RuntimeError> {
        let operation = format!("chip synchronization {phase:?}");
        let started = std::time::Instant::now();
        match self.backend.synchronize(phase) {
            Ok(()) => {
                emit(
                    TraceEvent::new("node", "chip_sync")
                        .request_id(self.trace_context.request_id)
                        .task_id(self.trace_context.task_id)
                        .dma_phase(format!("{phase:?}"))
                        .duration(started),
                );
                Ok(())
            }
            Err(error) => {
                emit(
                    TraceEvent::new("node", "chip_sync")
                        .request_id(self.trace_context.request_id)
                        .task_id(self.trace_context.task_id)
                        .dma_phase(format!("{phase:?}"))
                        .outcome("error")
                        .duration(started)
                        .detail(error.to_string()),
                );
                self.mark_recovery(operation, &error);
                Err(error.into())
            }
        }
    }

    fn align_time_parity(&mut self, task_time_parity: u32) -> Result<(), RuntimeError> {
        if task_time_parity == self.current_time_parity {
            return Ok(());
        }

        let started = std::time::Instant::now();
        match self.backend.align_time_parity() {
            Ok(()) => {
                emit(
                    TraceEvent::new("node", "time_parity_align")
                        .request_id(self.trace_context.request_id)
                        .task_id(self.trace_context.task_id)
                        .duration(started),
                );
                self.current_time_parity = (self.current_time_parity + 1) & 1;
                Ok(())
            }
            Err(error) => {
                emit(
                    TraceEvent::new("node", "time_parity_align")
                        .request_id(self.trace_context.request_id)
                        .task_id(self.trace_context.task_id)
                        .outcome("error")
                        .duration(started)
                        .detail(error.to_string()),
                );
                self.mark_recovery("time parity alignment".to_string(), &error);
                Err(error.into())
            }
        }
    }

    fn ensure_hardware_ready(&self) -> Result<(), RuntimeError> {
        self.ensure_recovery_clear()?;
        if let Some(stream) = &self.deploy_stream {
            return Err(RuntimeError::DeployStreamActive(stream.stream_id));
        }
        Ok(())
    }

    fn ensure_recovery_clear(&self) -> Result<(), RuntimeError> {
        match &self.recovery {
            Some(state) => Err(RuntimeError::HardwareRecoveryRequired(state.clone())),
            None => Ok(()),
        }
    }

    fn mark_recovery(&mut self, operation: String, error: &DmaError) {
        self.mark_manual_recovery(operation, error.to_string());
    }

    fn mark_manual_recovery(&mut self, operation: impl Into<String>, detail: impl Into<String>) {
        if self.recovery.is_none() {
            self.recovery = Some(RecoveryState {
                operation: operation.into(),
                detail: detail.into(),
            });
        }
    }
}

fn deploy_stream_common_header(
    units: &[crate::protocol::RustDeployStreamUnit],
) -> Result<Vec<u8>, ProtocolError> {
    let body_bytes =
        units
            .iter()
            .try_fold(crate::protocol::COMMON_BODY_HEADER_BYTES, |total, unit| {
                let flits = usize::try_from(unit.flit_count)
                    .map_err(|_| ProtocolError::LengthOverflow("Deploy stream flits"))?;
                total
                    .checked_add(crate::protocol::COMMON_UNIT_HEADER_BYTES)
                    .and_then(|value| {
                        flits
                            .checked_mul(4)
                            .and_then(|bytes| value.checked_add(bytes))
                    })
                    .ok_or(ProtocolError::LengthOverflow("Deploy stream common body"))
            })?;
    let mut output = Vec::with_capacity(crate::protocol::COMMON_BODY_HEADER_BYTES);
    output.extend_from_slice(&(body_bytes as u64).to_le_bytes());
    output.extend_from_slice(&(units.len() as u32).to_le_bytes());
    Ok(output)
}

fn deploy_stream_unit_header(unit: &crate::protocol::RustDeployStreamUnit) -> Vec<u8> {
    deploy_stream_unit_header_values(unit.flit_count, unit.dma_port)
}

fn deploy_stream_unit_header_values(flit_count: u64, dma_port: u32) -> Vec<u8> {
    let mut output = Vec::with_capacity(crate::protocol::COMMON_UNIT_HEADER_BYTES);
    output.extend_from_slice(&flit_count.to_le_bytes());
    output.extend_from_slice(&dma_port.to_le_bytes());
    output
}

fn deploy_stream_sync_suffix(targets: &[crate::protocol::NodeSyncTarget]) -> Vec<u8> {
    let mut output =
        Vec::with_capacity(4 + targets.len() * crate::protocol::NODE_SYNC_TARGET_BYTES);
    output.extend_from_slice(&(targets.len() as u32).to_le_bytes());
    for target in targets {
        output.extend_from_slice(&target.sync_ip_addr.to_le_bytes());
        output.extend_from_slice(&target.sync_port.to_le_bytes());
        output.extend_from_slice(&target.board_id.to_le_bytes());
        output.extend_from_slice(&target.node_id.to_le_bytes());
        output.extend_from_slice(&target.dma_port);
    }
    output
}

fn update_deploy_stream_entry(
    entry: &mut DeployStreamEntryState,
    flits: &[u32],
) -> Result<(), RuntimeError> {
    let unit_index = entry.current_unit;
    let unit = entry.units.get_mut(unit_index).ok_or_else(|| {
        RuntimeError::InvalidDeployStream(format!(
            "task {} received data after all units completed",
            entry.task_id
        ))
    })?;
    let digest = entry
        .digest
        .as_mut()
        .expect("active stream entry retains its digest");
    update_deployment_digest_flits(digest, flits);
    if let Some(cache_stage) = entry.cache_stage.as_mut() {
        match cache_stage {
            DeployStreamCacheStage::LegacyBody(body) => append_deploy_body_flits(body, flits),
            DeployStreamCacheStage::Prepared(prepared) => {
                prepared.deploy_units[unit_index].extend_from_slice(flits)
            }
        }
    }
    unit.received_flits = unit
        .received_flits
        .checked_add(flits.len() as u64)
        .ok_or_else(|| RuntimeError::InvalidDeployStream("received flits overflow u64".into()))?;
    if unit.received_flits == unit.flit_count {
        entry.current_unit += 1;
        if let Some(next) = entry.units.get(entry.current_unit) {
            let header = deploy_stream_unit_header_values(next.flit_count, next.dma_port);
            digest.update(&header);
            if let Some(DeployStreamCacheStage::LegacyBody(body)) = entry.cache_stage.as_mut() {
                body.extend_from_slice(&header);
            }
        } else {
            digest.update(&entry.sync_suffix);
            if let Some(DeployStreamCacheStage::LegacyBody(body)) = entry.cache_stage.as_mut() {
                body.extend_from_slice(&entry.sync_suffix);
            }
        }
    }
    Ok(())
}

fn next_runtime_epoch() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or_default();
    let sequence = RUNTIME_EPOCH_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    nanos ^ u64::from(std::process::id()).rotate_left(32) ^ sequence
}

fn validate_tensor_channel(field: &'static str, channel: u32) -> Result<(), RuntimeError> {
    if channel > MAX_TENSOR_DMA_CHANNEL {
        return Err(RuntimeError::InvalidTensorDmaChannel { field, channel });
    }
    Ok(())
}

fn parse_tick_length(flit: u32) -> u32 {
    ((flit & 0x00ff_ffff).wrapping_add(1)) / 50_000
}

fn merge_common(target: &mut BTreeMap<u32, Vec<u32>>, body: &CommonBody) {
    for unit in &body.units {
        target
            .entry(unit.dma_port)
            .or_default()
            .extend_from_slice(&unit.flits);
    }
}

fn common_to_template_units(common: CommonBody) -> Vec<DeployTemplateUnit> {
    common
        .units
        .into_iter()
        .map(|unit| DeployTemplateUnit {
            flits: unit.flits.into(),
        })
        .collect()
}

#[cfg(target_endian = "little")]
fn flits_as_le_bytes(flits: &[u32]) -> &[u8] {
    let byte_len = flits
        .len()
        .checked_mul(std::mem::size_of::<u32>())
        .expect("flit byte length exceeds usize");
    // A byte slice may alias any initialized value, and Darwin's supported
    // ARM and x86 hosts are little-endian, matching the wire representation.
    unsafe { std::slice::from_raw_parts(flits.as_ptr().cast::<u8>(), byte_len) }
}

fn update_deployment_digest_flits(digest: &mut DeploymentDigestBuilder, flits: &[u32]) {
    #[cfg(target_endian = "little")]
    digest.update(flits_as_le_bytes(flits));

    #[cfg(not(target_endian = "little"))]
    for flit in flits {
        digest.update(&flit.to_le_bytes());
    }
}

fn append_deploy_body_flits(body: &mut Vec<u8>, flits: &[u32]) {
    #[cfg(target_endian = "little")]
    body.extend_from_slice(flits_as_le_bytes(flits));

    #[cfg(not(target_endian = "little"))]
    for flit in flits {
        body.extend_from_slice(&flit.to_le_bytes());
    }
}

fn merge_template_units(
    target: &mut BTreeMap<u32, Vec<u32>>,
    units: &[DeployTemplateUnit],
    ports: &[u32],
) {
    for (unit, port) in units.iter().zip(ports) {
        target
            .entry(*port)
            .or_default()
            .extend_from_slice(&unit.flits);
    }
}

fn template_common_body_bytes(units: &[DeployTemplateUnit]) -> Option<usize> {
    units
        .iter()
        .try_fold(COMMON_BODY_HEADER_BYTES, |total, unit| {
            unit.flits
                .len()
                .checked_mul(4)
                .and_then(|flit_bytes| COMMON_UNIT_HEADER_BYTES.checked_add(flit_bytes))
                .and_then(|unit_bytes| total.checked_add(unit_bytes))
        })
}

fn update_template_common_digest(
    digest: &mut DeploymentDigestBuilder,
    units: &[DeployTemplateUnit],
    ports: &[u32],
) -> Result<(), RuntimeError> {
    let body_bytes = template_common_body_bytes(units)
        .ok_or(ProtocolError::LengthOverflow("cached Deploy common body"))?;
    let unit_count = u32::try_from(units.len())
        .map_err(|_| ProtocolError::LengthOverflow("cached Deploy DMA units"))?;
    digest.update(&(body_bytes as u64).to_le_bytes());
    digest.update(&unit_count.to_le_bytes());
    for (unit, port) in units.iter().zip(ports) {
        let flit_count = u64::try_from(unit.flits.len())
            .map_err(|_| ProtocolError::LengthOverflow("cached Deploy flits"))?;
        digest.update(&flit_count.to_le_bytes());
        digest.update(&port.to_le_bytes());
        for flit in unit.flits.iter() {
            digest.update(&flit.to_le_bytes());
        }
    }
    Ok(())
}

fn update_sync_target_digest(digest: &mut DeploymentDigestBuilder, target: &NodeSyncTarget) {
    digest.update(&target.sync_ip_addr.to_le_bytes());
    digest.update(&target.sync_port.to_le_bytes());
    digest.update(&target.board_id.to_le_bytes());
    digest.update(&target.node_id.to_le_bytes());
    digest.update(&target.dma_port);
}

fn transfers_from_common(body: &CommonBody) -> Vec<DmaTransfer> {
    body.units
        .iter()
        .map(|unit| DmaTransfer {
            port: unit.dma_port,
            flits: unit.flits.clone().into(),
        })
        .collect()
}


fn prepend_empty_output_tick(transfer: &DmaTransfer) -> DmaTransfer {
    let mut flits = Vec::with_capacity(transfer.flits.len() + 1);
    flits.push(DMA_TRANSACTION_START);
    flits.push(DMA_SWITCH_TIME_STEP);
    flits.extend(transfer.flits.iter().skip(1).copied());
    DmaTransfer {
        port: transfer.port,
        flits: flits.into(),
    }
}

fn strip_first_output_tick(outputs: &mut Vec<DmaOutput>) {
    for output in outputs {
        let mut stripped = Vec::with_capacity(output.flits.len());
        let mut first_marker_seen = false;
        let mut first_tick_done = false;
        for &flit in &output.flits {
            if !first_marker_seen {
                if flit == DMA_SWITCH_TIME_STEP {
                    first_marker_seen = true;
                }
                continue;
            }
            if !first_tick_done {
                if flit == DMA_SWITCH_TIME_STEP {
                    first_tick_done = true;
                    stripped.push(flit);
                } else if flit == NODE_REPLY_PORT_END {
                    stripped.push(flit);
                }
                continue;
            }
            stripped.push(flit);
        }
        output.flits = stripped;
    }
}


fn transfers_from_spike(body: &crate::protocol::SpikeBody) -> Vec<DmaTransfer> {
    let ports = body
        .ticks
        .iter()
        .flat_map(|tick| tick.units.iter().map(|unit| unit.dma_port))
        .collect::<BTreeSet<_>>();

    ports
        .into_iter()
        .map(|port| {
            let mut flits = vec![DMA_TRANSACTION_START];
            for tick_body in &body.ticks {
                // One switch is emitted for every logical input tick, including
                // ticks where this port has no events.
                flits.push(DMA_SWITCH_TIME_STEP);
                for unit in tick_body.units.iter().filter(|unit| unit.dma_port == port) {
                    flits.extend_from_slice(&unit.flits);
                }
            }
            flits.push(DMA_TRANSACTION_END);
            DmaTransfer {
                port,
                flits: flits.into(),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{
        transfers_from_spike, BatchExecutionMode, DeployBindingTransitionKey, DeployCacheTemplate,
        DeployDigestTransitionInput, NodeRuntime, DEPLOY_CACHE_MAX_BINDING_TRANSITIONS,
    };
    use crate::deployment_identity::{
        deploy_cache_key, deploy_template_key, extend_deployment_digest,
    };
    use crate::dma::{MockDma, DMA_SWITCH_TIME_STEP, DMA_TRANSACTION_END, DMA_TRANSACTION_START};
    use crate::protocol::{
        encode_message, CmdType, CommonBody, DeployBody, DmaUnit, Message, NodeSyncTarget,
        RustCachedDeployBinding, RustDeployStreamBegin, RustDeployStreamCacheIdentity,
        RustDeployStreamChunk, RustDeployStreamData, RustDeployStreamEntry, RustDeployStreamUnit,
        SpikeBody,
    };

    fn stream_entry(task_id: u32, port: u32) -> (RustDeployStreamEntry, DeployBody) {
        let body = DeployBody {
            task_enable_flits: CommonBody::new(vec![DmaUnit::new(port, vec![0xe000 + task_id])]),
            task_disable_flits: CommonBody::new(vec![DmaUnit::new(port, vec![0xd000 + task_id])]),
            task_deploy_flits: CommonBody::new(vec![DmaUnit::new(
                port,
                (0..8).map(|value| task_id * 100 + value).collect(),
            )]),
            sync_targets: Vec::new(),
        };
        (
            RustDeployStreamEntry {
                request_ids: vec![u64::from(task_id) << 50],
                board_node_id: 0,
                cache_identity: None,
                task_enable_flits: body.task_enable_flits.clone(),
                task_disable_flits: body.task_disable_flits.clone(),
                deploy_units: vec![RustDeployStreamUnit {
                    dma_port: port,
                    flit_count: 8,
                }],
                sync_targets: body.sync_targets.clone(),
            },
            body,
        )
    }

    fn deploy_wire(task_id: u32, port: u32, value: u32) -> (Vec<u8>, Vec<u8>) {
        let body = DeployBody {
            task_enable_flits: CommonBody::new(Vec::new()),
            task_disable_flits: CommonBody::new(Vec::new()),
            task_deploy_flits: CommonBody::new(vec![DmaUnit::new(port, vec![value])]),
            sync_targets: Vec::new(),
        }
        .encode();
        let wire = encode_message(CmdType::Deploy, &[u64::from(task_id) << 50], 0, 0, &body);
        (wire, body)
    }

    #[test]
    fn spike_ticks_match_official_single_dma_framing() {
        let body = SpikeBody::new(vec![
            CommonBody::new(vec![DmaUnit::new(2, vec![0x10, 0x11])]),
            CommonBody::new(vec![DmaUnit::new(2, vec![])]),
        ]);

        assert_eq!(
            transfers_from_spike(&body),
            vec![crate::dma::DmaTransfer {
                port: 2,
                flits: vec![
                    DMA_TRANSACTION_START,
                    DMA_SWITCH_TIME_STEP,
                    0x10,
                    0x11,
                    DMA_SWITCH_TIME_STEP,
                    DMA_TRANSACTION_END,
                ]
                .into(),
            }]
        );
    }

    #[test]
    fn spike_preserves_empty_middle_ticks_on_every_active_port() {
        let body = SpikeBody::new(vec![
            CommonBody::new(vec![DmaUnit::new(0, vec![0x10])]),
            CommonBody::new(vec![DmaUnit::new(3, vec![0x30])]),
            CommonBody::new(vec![DmaUnit::new(0, vec![0x11])]),
        ]);

        assert_eq!(
            transfers_from_spike(&body),
            vec![
                crate::dma::DmaTransfer {
                    port: 0,
                    flits: vec![
                        DMA_TRANSACTION_START,
                        DMA_SWITCH_TIME_STEP,
                        0x10,
                        DMA_SWITCH_TIME_STEP,
                        DMA_SWITCH_TIME_STEP,
                        0x11,
                        DMA_TRANSACTION_END,
                    ]
                    .into(),
                },
                crate::dma::DmaTransfer {
                    port: 3,
                    flits: vec![
                        DMA_TRANSACTION_START,
                        DMA_SWITCH_TIME_STEP,
                        DMA_SWITCH_TIME_STEP,
                        0x30,
                        DMA_SWITCH_TIME_STEP,
                        DMA_TRANSACTION_END,
                    ]
                    .into(),
                },
            ]
        );
    }

    #[test]
    fn ordinary_multi_task_spike_batch_is_serialized_at_global_tick_gate() {
        let (first_wire, _) = deploy_wire(1, 0, 0x1111);
        let (second_wire, _) = deploy_wire(2, 2, 0x2222);
        let mut runtime = NodeRuntime::new(MockDma::default());
        runtime
            .execute(&Message::parse(&first_wire).unwrap())
            .unwrap();
        runtime
            .execute(&Message::parse(&second_wire).unwrap())
            .unwrap();

        let first_body = SpikeBody::new(vec![CommonBody::new(vec![DmaUnit::new(
            0,
            vec![0x10],
        )])])
        .encode();
        let second_body = SpikeBody::new(vec![CommonBody::new(vec![DmaUnit::new(
            2,
            vec![0x20],
        )])])
        .encode();
        let first = encode_message(CmdType::Spk, &[1_u64 << 50], 0, 0, &first_body);
        let second = encode_message(CmdType::Spk, &[2_u64 << 50], 0, 0, &second_body);
        let first = Message::parse(&first).unwrap();
        let second = Message::parse(&second).unwrap();

        let report = runtime.execute_batch(&[first, second]);
        assert!(matches!(
            report.mode,
            BatchExecutionMode::Sequential { ref reason }
                if reason.contains("chip-global tick/phase")
        ));
        assert_eq!(report.reports.len(), 2);
        assert_eq!(runtime.backend().rounds.len(), 4);
    }

    #[test]
    fn streamed_deploy_commits_tasks_only_after_all_chunks_and_preserves_digest() {
        let (mut first, first_body) = stream_entry(1, 0);
        let (second, second_body) = stream_entry(2, 2);
        let first_encoded = first_body.encode();
        first.cache_identity = Some(RustDeployStreamCacheIdentity {
            template_key: deploy_template_key(&first_body),
            legacy_key: deploy_cache_key(1, 0, &first_encoded),
        });
        let cache_capacity = first_body.encode().len() + second_body.encode().len();
        let mut runtime =
            NodeRuntime::with_deploy_cache_capacity(MockDma::default(), cache_capacity);
        runtime
            .begin_deploy_stream(RustDeployStreamBegin {
                stream_id: 91,
                entries: vec![first, second],
            })
            .unwrap();
        assert!(runtime.task(1).is_none());
        assert!(runtime.task(2).is_none());

        for (chunk_index, offset) in [(0, 0), (1, 4)] {
            runtime
                .push_deploy_stream_data(RustDeployStreamData {
                    stream_id: 91,
                    chunk_index,
                    chunks: vec![
                        RustDeployStreamChunk {
                            message_index: 0,
                            unit_index: 0,
                            flit_offset: offset,
                            flits: first_body.task_deploy_flits.units[0].flits
                                [offset as usize..offset as usize + 4]
                                .to_vec(),
                        },
                        RustDeployStreamChunk {
                            message_index: 1,
                            unit_index: 0,
                            flit_offset: offset,
                            flits: second_body.task_deploy_flits.units[0].flits
                                [offset as usize..offset as usize + 4]
                                .to_vec(),
                        },
                    ],
                })
                .unwrap();
            assert!(runtime.task(1).is_none());
        }

        let committed = runtime.commit_deploy_stream(91).unwrap();
        assert_eq!(committed.len(), 2);
        assert_eq!(runtime.backend().rounds.len(), 2);
        assert!(runtime
            .backend()
            .rounds
            .iter()
            .all(|round| round.transfers.len() == 2));
        assert_eq!(
            runtime.task(1).unwrap().deployment_digest,
            Some(extend_deployment_digest(
                None,
                1,
                0,
                1,
                &first_body.encode(),
            ))
        );
        assert_eq!(
            runtime.task(2).unwrap().deployment_digest,
            Some(extend_deployment_digest(
                None,
                2,
                0,
                1,
                &second_body.encode(),
            ))
        );
        let first_body = first_encoded;
        let second_body = second_body.encode();
        let first_key = deploy_cache_key(1, 0, &first_body);
        let second_key = deploy_cache_key(2, 0, &second_body);
        let first_cached = runtime.deploy_cache.legacy_aliases.get(&first_key).unwrap();
        let second_cached = runtime
            .deploy_cache
            .legacy_aliases
            .get(&second_key)
            .unwrap();
        assert_eq!(
            runtime.deploy_cache.templates[&first_cached.template_key].deploy_units[0]
                .flits
                .len(),
            8
        );
        assert_eq!(
            runtime.deploy_cache.templates[&second_cached.template_key].deploy_units[0]
                .flits
                .len(),
            8
        );
        assert!(first_cached
            .transitions
            .contains_key(&DeployDigestTransitionInput {
                previous: None,
                deploy_sequence: 1,
            }));
        assert!(second_cached
            .transitions
            .contains_key(&DeployDigestTransitionInput {
                previous: None,
                deploy_sequence: 1,
            }));
    }

    #[test]
    fn node_reset_preserves_prepared_deploy_cache_contents() {
        let (wire, body) = deploy_wire(1, 0, 0x1234);
        let mut runtime = NodeRuntime::with_deploy_cache_capacity(MockDma::default(), body.len());
        runtime.execute(&Message::parse(&wire).unwrap()).unwrap();
        assert_eq!(runtime.deploy_cache_usage(), (1, body.len(), body.len()));

        let reset = encode_message(CmdType::NodeReset, &[u64::MAX], 0, 0, &[]);
        runtime.execute(&Message::parse(&reset).unwrap()).unwrap();
        assert!(runtime.task(1).is_none());
        let key = deploy_cache_key(1, 0, &body);
        let cached = runtime.deploy_cache.legacy_aliases.get(&key).unwrap();
        assert_eq!(cached.task_id, 1);
        assert_eq!(cached.board_node_id, 0);
        let template = &runtime.deploy_cache.templates[&cached.template_key];
        assert_eq!(template.resident_bytes, body.len());
        assert_eq!(template.deploy_units[0].flits.as_ref(), [0x1234]);
        assert!(cached
            .transitions
            .contains_key(&DeployDigestTransitionInput {
                previous: None,
                deploy_sequence: 1,
            }));
        assert_eq!(runtime.deploy_cache.binding_transitions.len(), 1);
    }

    #[test]
    fn task_binding_transition_cache_reuses_exact_rebinding_digest() {
        let (wire, raw_body) = deploy_wire(1, 0, 0x1234);
        let body = DeployBody::parse(&raw_body).unwrap();
        let template_key = deploy_template_key(&body);
        let binding = RustCachedDeployBinding::from_deploy(&body);
        let transition_input = DeployDigestTransitionInput {
            previous: None,
            deploy_sequence: 1,
        };
        let expected = extend_deployment_digest(None, 1, 0, 1, &raw_body);
        let mut runtime =
            NodeRuntime::with_deploy_cache_capacity(MockDma::default(), raw_body.len());
        runtime.execute(&Message::parse(&wire).unwrap()).unwrap();

        let (_, cached) = runtime
            .deploy_cache
            .get_template_transition(&template_key, 1, 0, &binding, transition_input)
            .unwrap();
        assert_eq!(cached, Some(expected));

        let mut rebound = binding.clone();
        rebound.deploy_dma_ports[0] = 3;
        let (template, cached) = runtime
            .deploy_cache
            .get_template_transition(&template_key, 1, 0, &rebound, transition_input)
            .unwrap();
        assert_eq!(cached, None);
        let rebound_output = template.deployment_digest(&rebound, None, 1, 0, 1).unwrap();
        let rebound_key = DeployBindingTransitionKey {
            template_key,
            task_id: 1,
            board_node_id: 0,
            binding: rebound.clone(),
            transition_input,
        };
        runtime
            .deploy_cache
            .remember_binding_transition(rebound_key, rebound_output);
        let (_, cached) = runtime
            .deploy_cache
            .get_template_transition(&template_key, 1, 0, &rebound, transition_input)
            .unwrap();
        assert_eq!(cached, Some(rebound_output));
    }

    #[test]
    fn task_binding_transition_cache_is_bounded_and_lru() {
        let (wire, raw_body) = deploy_wire(1, 0, 0x1234);
        let body = DeployBody::parse(&raw_body).unwrap();
        let template_key = deploy_template_key(&body);
        let binding = RustCachedDeployBinding::from_deploy(&body);
        let transition_input = DeployDigestTransitionInput {
            previous: None,
            deploy_sequence: 1,
        };
        let mut runtime =
            NodeRuntime::with_deploy_cache_capacity(MockDma::default(), raw_body.len());
        runtime.execute(&Message::parse(&wire).unwrap()).unwrap();
        runtime.deploy_cache.binding_transitions.clear();
        runtime.deploy_cache.binding_transition_lru.clear();

        let key = |task_id| DeployBindingTransitionKey {
            template_key,
            task_id,
            board_node_id: 0,
            binding: binding.clone(),
            transition_input,
        };
        for task_id in 0..DEPLOY_CACHE_MAX_BINDING_TRANSITIONS as u32 {
            runtime
                .deploy_cache
                .remember_binding_transition(key(task_id), [task_id as u8; 32]);
        }
        assert_eq!(
            runtime.deploy_cache.binding_transitions.len(),
            DEPLOY_CACHE_MAX_BINDING_TRANSITIONS
        );

        let (_, transition) = runtime
            .deploy_cache
            .get_template_transition(&template_key, 0, 0, &binding, transition_input)
            .unwrap();
        assert_eq!(transition, Some([0; 32]));
        runtime.deploy_cache.remember_binding_transition(
            key(DEPLOY_CACHE_MAX_BINDING_TRANSITIONS as u32),
            [0xff; 32],
        );

        assert!(runtime
            .deploy_cache
            .binding_transitions
            .contains_key(&key(0)));
        assert!(!runtime
            .deploy_cache
            .binding_transitions
            .contains_key(&key(1)));
        assert_eq!(
            runtime.deploy_cache.binding_transitions.len(),
            DEPLOY_CACHE_MAX_BINDING_TRANSITIONS
        );
        assert_eq!(
            runtime.deploy_cache.binding_transition_lru.len(),
            DEPLOY_CACHE_MAX_BINDING_TRANSITIONS
        );
    }

    #[test]
    fn cached_template_digest_matches_the_exact_rebound_deploy_body() {
        let body = DeployBody {
            task_enable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xaa, 0xbb])]),
            task_disable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xcc])]),
            task_deploy_flits: CommonBody::new(vec![DmaUnit::new(3, vec![1, 2, 3, 4])]),
            sync_targets: vec![NodeSyncTarget {
                sync_ip_addr: 0x0100_007f,
                sync_port: 6000,
                board_id: 1,
                node_id: 2,
                dma_port: [0, 0, 0, 1, 0, 0, 0, 0],
            }],
        };
        let encoded = body.encode();
        let binding = RustCachedDeployBinding::from_deploy(&body);
        let template = DeployCacheTemplate::from_body(encoded.len(), body);
        let previous = [0x5a; 32];

        assert_eq!(template.body_bytes(&binding).unwrap(), encoded.len());
        assert_eq!(
            template
                .deployment_digest(&binding, Some(&previous), 17, 0x0002_0001, 3)
                .unwrap(),
            extend_deployment_digest(Some(&previous), 17, 0x0002_0001, 3, &encoded)
        );
    }

    #[test]
    fn cache_deduplicates_rebound_templates_and_shares_dma_flit_storage() {
        let (first_wire, first_raw) = deploy_wire(1, 0, 0x1234);
        let (second_wire, second_raw) = deploy_wire(2, 3, 0x1234);
        let first_body = DeployBody::parse(&first_raw).unwrap();
        let second_body = DeployBody::parse(&second_raw).unwrap();
        assert_eq!(
            deploy_template_key(&first_body),
            deploy_template_key(&second_body)
        );

        let mut runtime =
            NodeRuntime::with_deploy_cache_capacity(MockDma::default(), first_raw.len());
        runtime
            .execute(&Message::parse(&first_wire).unwrap())
            .unwrap();
        let template_key = deploy_template_key(&first_body);
        let template = &runtime.deploy_cache.templates[&template_key];
        assert!(std::sync::Arc::ptr_eq(
            &template.deploy_units[0].flits,
            &runtime.backend().rounds[0].transfers[0].flits,
        ));

        runtime
            .execute(&Message::parse(&second_wire).unwrap())
            .unwrap();
        assert_eq!(
            runtime.deploy_cache_usage(),
            (1, first_raw.len(), first_raw.len())
        );
        assert_eq!(runtime.deploy_cache.legacy_aliases.len(), 2);
    }

    #[test]
    fn deploy_cache_evicts_the_least_recently_used_prepared_template() {
        let (first_wire, first_body) = deploy_wire(1, 0, 0x11);
        let (second_wire, second_body) = deploy_wire(2, 1, 0x22);
        let (third_wire, third_body) = deploy_wire(3, 2, 0x33);
        assert_eq!(first_body.len(), second_body.len());
        assert_eq!(second_body.len(), third_body.len());
        let mut runtime = NodeRuntime::with_deploy_cache_capacity(
            MockDma::default(),
            first_body.len() + second_body.len(),
        );
        runtime
            .execute(&Message::parse(&first_wire).unwrap())
            .unwrap();
        runtime
            .execute(&Message::parse(&second_wire).unwrap())
            .unwrap();

        let first_key = deploy_cache_key(1, 0, &first_body);
        let second_key = deploy_cache_key(2, 0, &second_body);
        let third_key = deploy_cache_key(3, 0, &third_body);
        assert!(runtime
            .deploy_cache
            .get_legacy(
                &first_key,
                1,
                0,
                DeployDigestTransitionInput {
                    previous: None,
                    deploy_sequence: 1,
                },
            )
            .is_some());
        runtime
            .execute(&Message::parse(&third_wire).unwrap())
            .unwrap();

        assert!(!runtime
            .deploy_cache
            .legacy_aliases
            .contains_key(&second_key));
        assert!(runtime.deploy_cache.legacy_aliases.contains_key(&first_key));
        assert!(runtime.deploy_cache.legacy_aliases.contains_key(&third_key));
    }

    #[test]
    fn abort_after_streamed_dma_requires_node_reset() {
        let (entry, body) = stream_entry(1, 0);
        let mut runtime = NodeRuntime::new(MockDma::default());
        runtime
            .begin_deploy_stream(RustDeployStreamBegin {
                stream_id: 92,
                entries: vec![
                    entry.clone(),
                    RustDeployStreamEntry {
                        request_ids: vec![2_u64 << 50],
                        deploy_units: vec![RustDeployStreamUnit {
                            dma_port: 2,
                            flit_count: 8,
                        }],
                        ..entry
                    },
                ],
            })
            .unwrap();
        runtime
            .push_deploy_stream_data(RustDeployStreamData {
                stream_id: 92,
                chunk_index: 0,
                chunks: vec![RustDeployStreamChunk {
                    message_index: 0,
                    unit_index: 0,
                    flit_offset: 0,
                    flits: body.task_deploy_flits.units[0].flits[..4].to_vec(),
                }],
            })
            .unwrap();

        assert!(runtime.abort_deploy_stream(92).is_err());
        assert!(runtime.recovery_state().is_some());
        let reset = encode_message(CmdType::NodeReset, &[u64::MAX], 0, 0, &[]);
        runtime.execute(&Message::parse(&reset).unwrap()).unwrap();
        assert!(runtime.recovery_state().is_none());
    }
}
