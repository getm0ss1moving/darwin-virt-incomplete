use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use darwin_node::trace::{emit, TraceEvent};
use serde::Serialize;
use serde_json::{json, Value};

use crate::allocation::{
    Allocation, CoreCoordinate, CoreLedger, ModelFootprint, PlacementPolicy, ResourceStats,
    DARWIN3_GRID_HEIGHT, DARWIN3_GRID_WIDTH,
};
use crate::bundle::{
    build_dpk_bundle_with_model_image, Bundle, DpkBuildOptions, InputEdge, BUNDLE_FORMAT_VERSION,
};
use crate::catalog::{RegistryArtifactIdentity, RegistryCatalog};
use crate::deploy::{ModelDeployImage, ModelDeployImageStats, PlacementBinding, RouteSignature};
use crate::digest::sha256_bytes;
use crate::journal::{
    load_task_journal, TaskJournal, TaskJournalPhase, TaskJournalRecord, TickDomainJournalBinding,
};
use crate::lifecycle::node_reset_message;
use crate::recipe::{
    verify_runtime_config_identity, RecipeExecutionAdmission, RecipeRegistry, RegisteredRecipe,
};
use crate::registry::BundleRegistry;
use crate::runtime::{ClusterRuntime, InferenceResult, NodeTransport, PreparedInference};
use crate::time_domain::{
    TickDomainBarrier, TickDomainCoordinator, TickDomainLifecycle, TickDomainManifest,
    TickDomainReleaseOutcome,
};
use crate::{invalid_data, invalid_input, Result};

const MAX_SPK_ID: u32 = u16::MAX as u32;
const DYNAMIC_VARIANTS_DIR: &str = "variants";
const DYNAMIC_VARIANT_DESCRIPTOR: &str = "variant.json";
const DYNAMIC_VARIANT_FORMAT_VERSION: u32 = 1;
// Bump when build_dpk_bundle output semantics change without a bundle format bump.
const DPK_BUILDER_REVISION: u32 = 2;
const DYNAMIC_CACHE_LOCK: &str = ".darwin-cluster-cache.lock";
const DYNAMIC_CACHE_MAINTENANCE_LOCK: &str = ".darwin-cluster-cache-maintenance.lock";
const DYNAMIC_SESSION_LOCK: &str = "active.lock";
const DYNAMIC_USAGE_DIR: &str = "usage";
const DYNAMIC_OBJECTS_DIR: &str = "objects";
const MODEL_OBJECTS_DIR: &str = "objects/model";
const MODEL_IMAGE_COMPILER_ABI: &str = "darwin3-hardware-config-v1";
pub const DEFAULT_TASK_JOURNAL_FILE: &str = "task-journal.json";
const DEFAULT_MAX_INFERENCE_BATCH: usize = 1;
const DEFAULT_INFERENCE_BATCH_WAIT_US: u64 = 200;
const UNVERIFIED_PARALLEL_SPK_ACK: &str = "I_ACCEPT_UNVERIFIED_GLOBAL_TICK_SEMANTICS";
pub const MAX_TASK_CREATE_BATCH: usize = 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ExecutionAdmissionStatus<'a> {
    execution_mode: &'static str,
    compatibility_profile: Option<&'a str>,
    compatibility_reason: &'static str,
}

fn execution_admission_status(
    admission: Option<&RecipeExecutionAdmission>,
) -> ExecutionAdmissionStatus<'_> {
    ExecutionAdmissionStatus {
        execution_mode: admission
            .map(|value| value.effective_mode.as_str())
            .unwrap_or("board_global_serial"),
        compatibility_profile: admission.and_then(|value| value.profile_id.as_deref()),
        compatibility_reason: admission
            .map(|value| value.reason.as_str())
            .unwrap_or("default_serial"),
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum JournalRecoveryPolicy {
    #[default]
    Refuse,
    Reset,
}

impl JournalRecoveryPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Refuse => "refuse",
            Self::Reset => "reset",
        }
    }
}

pub fn default_task_journal_path(cache_root: impl AsRef<Path>) -> PathBuf {
    cache_root.as_ref().join(DEFAULT_TASK_JOURNAL_FILE)
}

#[derive(Clone, Debug)]
pub struct SingleBoardConfig {
    pub model_path: PathBuf,
    pub board_id: i64,
}

impl SingleBoardConfig {
    pub fn new(model_path: impl Into<PathBuf>) -> Self {
        Self {
            model_path: model_path.into(),
            board_id: 0,
        }
    }
}

#[derive(Clone, Debug)]
pub struct TaskCreateSpec {
    /// Owning DarwinOS application, when the request came from an installed DPK.
    pub app_id: Option<u32>,
    pub model_path: String,
    pub offset: [i64; 3],
    pub tick_len_ms: u32,
    /// Original compiled global ID -> RuntimeOS condensed global ID.
    pub global_neuron_id_map: BTreeMap<u64, u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct DynamicPlacementRequest {
    requested_offset: [i64; 3],
    board_id: i64,
    fixed_offset: Option<[u8; 2]>,
    input_edge: InputEdge,
    policy: PlacementPolicy,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DynamicCacheGcStats {
    pub removed_sessions: usize,
    pub active_sessions: usize,
    pub ignored_entries: usize,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DynamicCachePruneStats {
    pub removed_sessions: usize,
    pub removed_variants: usize,
    pub removed_model_objects: usize,
    pub removed_staging_directories: usize,
    pub ignored_entries: usize,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
pub struct DynamicCachePolicy {
    max_bytes: Option<u64>,
    low_watermark_bytes: Option<u64>,
}

impl DynamicCachePolicy {
    pub fn bounded(max_bytes: u64, low_watermark_bytes: Option<u64>) -> Result<Self> {
        let low_watermark_bytes = low_watermark_bytes.unwrap_or(max_bytes);
        if low_watermark_bytes > max_bytes {
            return Err(invalid_input(format!(
                "dynamic cache low watermark {low_watermark_bytes} exceeds max {max_bytes}"
            )));
        }
        Ok(Self {
            max_bytes: Some(max_bytes),
            low_watermark_bytes: Some(low_watermark_bytes),
        })
    }

    pub fn max_bytes(self) -> Option<u64> {
        self.max_bytes
    }

    pub fn low_watermark_bytes(self) -> Option<u64> {
        self.low_watermark_bytes
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct DynamicCacheVariantStatus {
    pub key: String,
    pub logical_bytes: u64,
    pub last_used_unix_ms: u64,
    pub leased: bool,
    pub journal_referenced: bool,
    pub evictable: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct DynamicCacheStatus {
    pub cache_root: PathBuf,
    pub total_logical_bytes: u64,
    pub variant_count: usize,
    pub leased_logical_bytes: u64,
    pub leased_variant_count: usize,
    pub pinned_logical_bytes: u64,
    pub pinned_variant_count: usize,
    pub journal_referenced_variant_count: usize,
    pub unresolved_journal_task_ids: Vec<u32>,
    pub active_sessions: usize,
    pub stale_sessions: usize,
    pub staging_directories: usize,
    pub ignored_variant_entries: usize,
    pub variants: Vec<DynamicCacheVariantStatus>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct DynamicCacheTrimStats {
    pub max_bytes: u64,
    pub target_bytes: u64,
    pub before_logical_bytes: u64,
    pub after_logical_bytes: u64,
    pub leased_logical_bytes: u64,
    pub leased_variant_count: usize,
    pub pinned_logical_bytes: u64,
    pub pinned_variant_count: usize,
    pub evicted_logical_bytes: u64,
    pub evicted_variants: usize,
    pub evicted_keys: Vec<String>,
    pub pressure_bytes: u64,
}

pub fn gc_dynamic_bundle_cache(cache_root: impl AsRef<Path>) -> Result<DynamicCacheGcStats> {
    let cache_root = cache_root.as_ref();
    if !cache_root.exists() {
        return Ok(DynamicCacheGcStats::default());
    }
    let mut stats = DynamicCacheGcStats::default();
    for entry in fs::read_dir(cache_root)? {
        let entry = entry?;
        if entry.file_name() == DYNAMIC_VARIANTS_DIR
            || entry.file_name() == DYNAMIC_USAGE_DIR
            || entry.file_name() == DYNAMIC_OBJECTS_DIR
            || entry.file_name() == DYNAMIC_CACHE_LOCK
            || entry.file_name() == DYNAMIC_CACHE_MAINTENANCE_LOCK
        {
            continue;
        }
        let Some(pid) = managed_session_pid(&entry.file_name()) else {
            stats.ignored_entries += 1;
            continue;
        };
        if !entry.file_type()?.is_dir() {
            stats.ignored_entries += 1;
            continue;
        }
        if managed_session_is_active(&entry.path(), pid)? {
            stats.active_sessions += 1;
            continue;
        }
        fs::remove_dir_all(entry.path())?;
        stats.removed_sessions += 1;
    }
    Ok(stats)
}

pub fn prune_dynamic_bundle_cache(cache_root: impl AsRef<Path>) -> Result<DynamicCachePruneStats> {
    let cache_root = cache_root.as_ref();
    if !cache_root.exists() {
        return Ok(DynamicCachePruneStats::default());
    }
    let cache_lock = open_cache_lock(cache_root)?;
    try_lock_cache_exclusive(&cache_lock)?;
    let maintenance_lock = open_cache_maintenance_lock(cache_root)?;
    maintenance_lock.lock()?;
    let gc = gc_dynamic_bundle_cache(cache_root)?;
    if gc.active_sessions != 0 {
        return Err(invalid_input(format!(
            "refusing to prune dynamic variants while {} Cluster session(s) are active",
            gc.active_sessions
        )));
    }

    let mut stats = DynamicCachePruneStats {
        removed_sessions: gc.removed_sessions,
        ignored_entries: gc.ignored_entries,
        ..DynamicCachePruneStats::default()
    };
    let variants_root = cache_root.join(DYNAMIC_VARIANTS_DIR);
    if variants_root.exists() {
        for entry in fs::read_dir(&variants_root)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                stats.ignored_entries += 1;
                continue;
            };
            if !entry.file_type()?.is_dir() {
                stats.ignored_entries += 1;
                continue;
            }
            if is_variant_key(name) {
                fs::remove_dir_all(entry.path())?;
                remove_dynamic_usage_record(cache_root, name)?;
                stats.removed_variants += 1;
            } else if is_managed_variant_staging_name(name) {
                fs::remove_dir_all(entry.path())?;
                stats.removed_staging_directories += 1;
            } else {
                stats.ignored_entries += 1;
            }
        }
    }
    let model_objects_root = cache_root.join(MODEL_OBJECTS_DIR);
    if model_objects_root.exists() {
        for entry in fs::read_dir(model_objects_root)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                stats.ignored_entries += 1;
                continue;
            };
            if entry.file_type()?.is_file() && is_model_object_name(name) {
                fs::remove_file(entry.path())?;
                stats.removed_model_objects += 1;
            } else {
                stats.ignored_entries += 1;
            }
        }
    }
    Ok(stats)
}

pub fn inspect_dynamic_bundle_cache(cache_root: impl AsRef<Path>) -> Result<DynamicCacheStatus> {
    let cache_root = cache_root.as_ref();
    if !cache_root.exists() {
        return Ok(empty_dynamic_cache_status(cache_root));
    }
    let maintenance_lock = open_cache_maintenance_lock(cache_root)?;
    maintenance_lock.lock_shared()?;
    inspect_dynamic_bundle_cache_locked(cache_root)
}

pub fn trim_dynamic_bundle_cache(
    cache_root: impl AsRef<Path>,
    max_bytes: u64,
    low_watermark_bytes: Option<u64>,
) -> Result<DynamicCacheTrimStats> {
    let policy = DynamicCachePolicy::bounded(max_bytes, low_watermark_bytes)?;
    let cache_root = cache_root.as_ref();
    if !cache_root.exists() {
        return Ok(empty_dynamic_cache_trim_stats(policy));
    }
    let maintenance_lock = open_cache_maintenance_lock(cache_root)?;
    maintenance_lock.lock()?;
    trim_dynamic_bundle_cache_locked(cache_root, policy)
}

fn trim_dynamic_bundle_cache_locked(
    cache_root: &Path,
    policy: DynamicCachePolicy,
) -> Result<DynamicCacheTrimStats> {
    let max_bytes = policy
        .max_bytes()
        .ok_or_else(|| invalid_input("cannot trim with an unbounded dynamic cache policy"))?;
    let target_bytes = policy
        .low_watermark_bytes()
        .expect("a bounded cache policy always has a low watermark");
    let status = inspect_dynamic_bundle_cache_locked(cache_root)?;
    if !status.unresolved_journal_task_ids.is_empty() {
        return Err(invalid_data(format!(
            "refusing to trim dynamic cache while journal tasks {:?} have unresolved variant paths",
            status.unresolved_journal_task_ids
        )));
    }
    let mut stats = DynamicCacheTrimStats {
        max_bytes,
        target_bytes,
        before_logical_bytes: status.total_logical_bytes,
        after_logical_bytes: status.total_logical_bytes,
        leased_logical_bytes: status.leased_logical_bytes,
        leased_variant_count: status.leased_variant_count,
        pinned_logical_bytes: status.pinned_logical_bytes,
        pinned_variant_count: status.pinned_variant_count,
        evicted_logical_bytes: 0,
        evicted_variants: 0,
        evicted_keys: Vec::new(),
        pressure_bytes: status.total_logical_bytes.saturating_sub(max_bytes),
    };
    if status.total_logical_bytes <= max_bytes {
        return Ok(stats);
    }

    let mut candidates = status
        .variants
        .into_iter()
        .filter(|variant| variant.evictable)
        .collect::<Vec<_>>();
    candidates.sort_by(|left, right| {
        (left.last_used_unix_ms, left.key.as_str())
            .cmp(&(right.last_used_unix_ms, right.key.as_str()))
    });
    for variant in candidates {
        if stats.after_logical_bytes <= target_bytes {
            break;
        }
        fs::remove_dir_all(cache_root.join(DYNAMIC_VARIANTS_DIR).join(&variant.key))?;
        remove_dynamic_usage_record(cache_root, &variant.key)?;
        stats.after_logical_bytes = stats
            .after_logical_bytes
            .checked_sub(variant.logical_bytes)
            .ok_or_else(|| invalid_data("dynamic cache byte accounting underflow"))?;
        stats.evicted_logical_bytes = stats
            .evicted_logical_bytes
            .checked_add(variant.logical_bytes)
            .ok_or_else(|| invalid_data("dynamic cache eviction byte count overflows u64"))?;
        stats.evicted_variants += 1;
        stats.evicted_keys.push(variant.key);
    }
    stats.pressure_bytes = stats.after_logical_bytes.saturating_sub(max_bytes);
    Ok(stats)
}

fn inspect_dynamic_bundle_cache_locked(cache_root: &Path) -> Result<DynamicCacheStatus> {
    let sessions = inspect_dynamic_cache_sessions(cache_root)?;
    let journal = inspect_dynamic_cache_journal(cache_root)?;
    let variants_root = cache_root.join(DYNAMIC_VARIANTS_DIR);
    let mut status = DynamicCacheStatus {
        cache_root: cache_root.to_path_buf(),
        total_logical_bytes: 0,
        variant_count: 0,
        leased_logical_bytes: 0,
        leased_variant_count: 0,
        pinned_logical_bytes: 0,
        pinned_variant_count: 0,
        journal_referenced_variant_count: 0,
        unresolved_journal_task_ids: journal.unresolved_task_ids,
        active_sessions: sessions.active_sessions,
        stale_sessions: sessions.stale_sessions,
        staging_directories: 0,
        ignored_variant_entries: 0,
        variants: Vec::new(),
    };
    if !variants_root.exists() {
        return Ok(status);
    }
    for entry in fs::read_dir(&variants_root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            status.ignored_variant_entries += 1;
            continue;
        };
        if !entry.file_type()?.is_dir() {
            status.ignored_variant_entries += 1;
            continue;
        }
        if is_managed_variant_staging_name(name) {
            status.staging_directories += 1;
            continue;
        }
        if !is_variant_key(name) {
            status.ignored_variant_entries += 1;
            continue;
        }
        let logical_bytes = logical_tree_size(&entry.path())?;
        let leased = sessions.leased_keys.contains(name);
        let journal_referenced = journal.variant_keys.contains(name);
        let evictable = !leased && !journal_referenced;
        let variant = DynamicCacheVariantStatus {
            key: name.to_string(),
            logical_bytes,
            last_used_unix_ms: dynamic_variant_last_used(cache_root, name, &entry.path())?,
            leased,
            journal_referenced,
            evictable,
        };
        status.total_logical_bytes = status
            .total_logical_bytes
            .checked_add(logical_bytes)
            .ok_or_else(|| invalid_data("dynamic cache logical byte count overflows u64"))?;
        status.variant_count += 1;
        if leased {
            status.leased_logical_bytes = status
                .leased_logical_bytes
                .checked_add(logical_bytes)
                .ok_or_else(|| invalid_data("dynamic cache leased byte count overflows u64"))?;
            status.leased_variant_count += 1;
        }
        if journal_referenced {
            status.journal_referenced_variant_count += 1;
        }
        if !evictable {
            status.pinned_logical_bytes = status
                .pinned_logical_bytes
                .checked_add(logical_bytes)
                .ok_or_else(|| invalid_data("dynamic cache pinned byte count overflows u64"))?;
            status.pinned_variant_count += 1;
        }
        status.variants.push(variant);
    }
    status
        .variants
        .sort_by(|left, right| left.key.cmp(&right.key));
    Ok(status)
}

#[derive(Default)]
struct DynamicCacheSessionSnapshot {
    active_sessions: usize,
    stale_sessions: usize,
    leased_keys: BTreeSet<String>,
}

#[derive(Default)]
struct DynamicCacheJournalSnapshot {
    variant_keys: BTreeSet<String>,
    unresolved_task_ids: Vec<u32>,
}

fn inspect_dynamic_cache_sessions(cache_root: &Path) -> Result<DynamicCacheSessionSnapshot> {
    let mut snapshot = DynamicCacheSessionSnapshot::default();
    for entry in fs::read_dir(cache_root)? {
        let entry = entry?;
        let Some(pid) = managed_session_pid(&entry.file_name()) else {
            continue;
        };
        if !entry.file_type()?.is_dir() {
            continue;
        }
        if !managed_session_is_active(&entry.path(), pid)? {
            snapshot.stale_sessions += 1;
            continue;
        }
        snapshot.active_sessions += 1;
        for lease in fs::read_dir(entry.path())? {
            let lease = lease?;
            if !lease.file_type()?.is_file() {
                continue;
            }
            if let Some(key) = managed_lease_key(&lease.file_name()) {
                snapshot.leased_keys.insert(key);
            }
        }
    }
    Ok(snapshot)
}

fn inspect_dynamic_cache_journal(cache_root: &Path) -> Result<DynamicCacheJournalSnapshot> {
    let journal_path = default_task_journal_path(cache_root);
    if !journal_path.exists() {
        return Ok(DynamicCacheJournalSnapshot::default());
    }
    let journal = load_task_journal(journal_path)?;
    let mut snapshot = DynamicCacheJournalSnapshot::default();
    for task in journal.tasks {
        match dynamic_variant_key_from_bundle_root(cache_root, &task.bundle_root) {
            Some(key) => {
                snapshot.variant_keys.insert(key);
            }
            None => snapshot.unresolved_task_ids.push(task.task_id),
        }
    }
    Ok(snapshot)
}

fn dynamic_variant_key_from_bundle_root(cache_root: &Path, bundle_root: &Path) -> Option<String> {
    let variants_root = fs::canonicalize(cache_root.join(DYNAMIC_VARIANTS_DIR)).ok()?;
    let bundle_root = fs::canonicalize(bundle_root).ok()?;
    let relative = bundle_root.strip_prefix(variants_root).ok()?;
    let mut components = relative.components();
    let key = components.next()?.as_os_str().to_str()?;
    if components.next().is_some() || !is_variant_key(key) {
        return None;
    }
    Some(key.to_string())
}

fn managed_lease_key(name: &std::ffi::OsStr) -> Option<String> {
    let name = name.to_str()?;
    let (prefix, key) = name.rsplit_once('-')?;
    if !prefix.starts_with("lease-") || !is_variant_key(key) {
        return None;
    }
    Some(key.to_string())
}

fn logical_tree_size(path: &Path) -> Result<u64> {
    let metadata = fs::symlink_metadata(path)?;
    let file_type = metadata.file_type();
    if file_type.is_symlink() {
        return Err(invalid_data(format!(
            "dynamic cache variant contains a symbolic link: {}",
            path.display()
        )));
    }
    if file_type.is_file() {
        return Ok(metadata.len());
    }
    if !file_type.is_dir() {
        return Err(invalid_data(format!(
            "dynamic cache variant contains a special file: {}",
            path.display()
        )));
    }
    let mut bytes = 0_u64;
    for entry in fs::read_dir(path)? {
        bytes = bytes
            .checked_add(logical_tree_size(&entry?.path())?)
            .ok_or_else(|| invalid_data("dynamic cache logical byte count overflows u64"))?;
    }
    Ok(bytes)
}

fn record_dynamic_variant_use(cache_root: &Path, key: &str) -> Result<u64> {
    let timestamp = unix_timestamp_millis()?;
    record_dynamic_variant_use_at(cache_root, key, timestamp)?;
    Ok(timestamp)
}

fn record_dynamic_variant_use_at(cache_root: &Path, key: &str, timestamp: u64) -> Result<()> {
    if !is_variant_key(key) {
        return Err(invalid_input(format!(
            "invalid dynamic cache variant key {key:?}"
        )));
    }
    let usage_root = cache_root.join(DYNAMIC_USAGE_DIR);
    fs::create_dir_all(&usage_root)?;
    fs::write(usage_root.join(key), timestamp.to_string())?;
    Ok(())
}

fn dynamic_variant_last_used(cache_root: &Path, key: &str, variant_root: &Path) -> Result<u64> {
    let usage_path = cache_root.join(DYNAMIC_USAGE_DIR).join(key);
    if let Ok(value) = fs::read_to_string(&usage_path) {
        if let Ok(timestamp) = value.trim().parse::<u64>() {
            return Ok(timestamp);
        }
    }
    let modified = fs::symlink_metadata(variant_root)?.modified()?;
    Ok(system_time_millis(modified))
}

fn remove_dynamic_usage_record(cache_root: &Path, key: &str) -> Result<()> {
    match fs::remove_file(cache_root.join(DYNAMIC_USAGE_DIR).join(key)) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn system_time_millis(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .unwrap_or_default()
}

fn unix_timestamp_millis() -> Result<u64> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| invalid_data(format!("system clock before Unix epoch: {error}")))?
        .as_millis();
    u64::try_from(millis).map_err(|_| invalid_data("Unix timestamp milliseconds overflow u64"))
}

fn empty_dynamic_cache_status(cache_root: &Path) -> DynamicCacheStatus {
    DynamicCacheStatus {
        cache_root: cache_root.to_path_buf(),
        total_logical_bytes: 0,
        variant_count: 0,
        leased_logical_bytes: 0,
        leased_variant_count: 0,
        pinned_logical_bytes: 0,
        pinned_variant_count: 0,
        journal_referenced_variant_count: 0,
        unresolved_journal_task_ids: Vec::new(),
        active_sessions: 0,
        stale_sessions: 0,
        staging_directories: 0,
        ignored_variant_entries: 0,
        variants: Vec::new(),
    }
}

fn empty_dynamic_cache_trim_stats(policy: DynamicCachePolicy) -> DynamicCacheTrimStats {
    DynamicCacheTrimStats {
        max_bytes: policy.max_bytes().unwrap_or_default(),
        target_bytes: policy.low_watermark_bytes().unwrap_or_default(),
        before_logical_bytes: 0,
        after_logical_bytes: 0,
        leased_logical_bytes: 0,
        leased_variant_count: 0,
        pinned_logical_bytes: 0,
        pinned_variant_count: 0,
        evicted_logical_bytes: 0,
        evicted_variants: 0,
        evicted_keys: Vec::new(),
        pressure_bytes: 0,
    }
}

struct WorkerDeployTask {
    task_id: u32,
    bundle: Box<Bundle>,
    tick_len_ms: u32,
}

enum WorkerCommand {
    DeployBatch {
        tasks: Vec<WorkerDeployTask>,
        queued_at: Instant,
        response: Sender<std::result::Result<(), String>>,
    },
    Infer {
        task_id: u32,
        queued_at: Instant,
        spk_id: u32,
        ticks: Vec<Vec<u64>>,
    },
    Reset {
        task_id: u32,
        response: Sender<std::result::Result<(), String>>,
    },
    StateWrite {
        task_id: u32,
        response: Sender<std::result::Result<(), String>>,
    },
    Output {
        task_id: u32,
        spk_id: u32,
        response: Sender<std::result::Result<Vec<Vec<u64>>, String>>,
    },
    SetTickLen {
        task_id: u32,
        tick_len_ms: u32,
        response: Sender<std::result::Result<(), String>>,
    },
    Release {
        task_id: u32,
        response: Sender<std::result::Result<(), String>>,
    },
    ResetBoard {
        board_node_id: u32,
        response: Sender<std::result::Result<(), String>>,
    },
    Shutdown,
}

struct QueuedInference {
    task_id: u32,
    spk_id: u32,
    ticks: Vec<Vec<u64>>,
    queued_at: Instant,
}

type InferenceOutputMap = BTreeMap<(u32, u32), std::result::Result<Vec<Vec<u64>>, String>>;

struct ActiveTask {
    input_ids: BTreeSet<u64>,
    next_spk_id: u32,
    issued_spikes: BTreeSet<u32>,
    original_to_condensed: BTreeMap<u64, u64>,
    condensed_to_original: BTreeMap<u64, u64>,
    registry_identity: Option<RegistryArtifactIdentity>,
    execution_admission: RecipeExecutionAdmission,
    tick_domain: Option<TickDomainJournalBinding>,
    tick_domain_runtime: Option<ActiveTickDomain>,
    _bundle_lease: Option<DynamicBundleLease>,
}

struct ActiveTickDomain {
    manifest: TickDomainManifest,
    member_keys: BTreeMap<String, u32>,
    lifecycle: TickDomainLifecycle,
    coordinator: TickDomainCoordinator,
    inflight_epochs: BTreeMap<u32, TickDomainInflightWindow>,
    output_cache: BTreeMap<u32, TickDomainOutputCache>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TickDomainInflightWindow {
    start_epoch: u64,
    epoch_count: usize,
}

const MAX_TICK_DOMAIN_BULK_EPOCHS: usize = 64;

struct TickDomainOutputCache {
    outputs: BTreeMap<String, Vec<Vec<u64>>>,
    remaining_member_ids: BTreeSet<String>,
}

impl ActiveTickDomain {
    fn new(manifest: TickDomainManifest, owner_task_id: u32) -> Result<Self> {
        let member_keys = manifest
            .members
            .iter()
            .enumerate()
            .map(|(index, member)| Ok((member.member_id.clone(), u32::try_from(index + 1)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        let lifecycle = TickDomainLifecycle::new(&manifest, owner_task_id)?;
        let coordinator = TickDomainCoordinator::new(member_keys.values().copied())?;
        Ok(Self {
            manifest,
            member_keys,
            lifecycle,
            coordinator,
            inflight_epochs: BTreeMap::new(),
            output_cache: BTreeMap::new(),
        })
    }

    fn active_member_ids(&self) -> BTreeSet<String> {
        self.member_keys.keys().cloned().collect()
    }

    fn rebuild_barrier(&mut self) -> Result<()> {
        self.coordinator = TickDomainCoordinator::new(self.member_keys.values().copied())?;
        self.inflight_epochs.clear();
        self.output_cache.clear();
        Ok(())
    }
}

struct PreparedTaskCreate {
    task_id: u32,
    bundle: Bundle,
    tick_len_ms: u32,
    journal_record: TaskJournalRecord,
    active_task: ActiveTask,
}

enum ModelCatalog {
    Static(BundleRegistry),
    Versioned(RegistryCatalog),
    Recipes(RecipeRegistry),
}

#[derive(Default)]
struct RegistryCatalogReferences {
    by_version: BTreeMap<String, BTreeSet<u32>>,
    unresolved_task_ids: BTreeSet<u32>,
}

impl ModelCatalog {
    fn board_id(&self) -> i64 {
        match self {
            Self::Static(registry) => registry.board_id(),
            Self::Versioned(catalog) => catalog.board_id(),
            Self::Recipes(registry) => registry.board_id(),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Static(registry) => registry.len(),
            Self::Versioned(catalog) => catalog.active_model_count(),
            Self::Recipes(registry) => registry.len(),
        }
    }
}

fn validate_recovery_policy(
    journal: &TaskJournal,
    recovery_policy: JournalRecoveryPolicy,
) -> Result<()> {
    if recovery_policy == JournalRecoveryPolicy::Refuse && journal.document().requires_recovery() {
        let tasks = journal
            .document()
            .tasks
            .iter()
            .map(|task| format!("{}:{:?}", task.task_id, task.phase))
            .collect::<Vec<_>>()
            .join(",");
        return Err(invalid_input(format!(
            "task journal {} requires recovery for [{tasks}]; restart with reset policy",
            journal.path().display()
        )));
    }
    Ok(())
}

pub struct SingleBoardTaskService {
    catalog: ModelCatalog,
    primary_task_id: u32,
    commands: Sender<WorkerCommand>,
    worker: Option<JoinHandle<()>>,
    tasks: BTreeMap<u32, ActiveTask>,
    ledger: CoreLedger,
    dynamic_store: Option<DynamicBundleStore>,
    journal: Option<TaskJournal>,
    journal_fenced: bool,
}

impl SingleBoardTaskService {
    pub fn spawn<T, F>(
        bundle: Bundle,
        config: SingleBoardConfig,
        transport_factory: F,
    ) -> Result<Self>
    where
        T: NodeTransport + 'static,
        F: FnOnce() -> Result<T> + Send + 'static,
    {
        let registry = BundleRegistry::single(config.board_id, config.model_path, bundle)?;
        Self::spawn_registry(registry, transport_factory)
    }

    pub fn spawn_registry<T, F>(registry: BundleRegistry, transport_factory: F) -> Result<Self>
    where
        T: NodeTransport + 'static,
        F: FnOnce() -> Result<T> + Send + 'static,
    {
        let primary_task_id = registry
            .task_ids()
            .next()
            .expect("validated registry is non-empty");
        Self::spawn_catalog(
            ModelCatalog::Static(registry),
            primary_task_id,
            None,
            None,
            transport_factory,
        )
    }

    pub fn spawn_registry_managed<T, F>(
        registry: BundleRegistry,
        journal_path: impl AsRef<Path>,
        recovery_policy: JournalRecoveryPolicy,
        transport_factory: F,
    ) -> Result<Self>
    where
        T: NodeTransport + 'static,
        F: FnOnce() -> Result<T> + Send + 'static,
    {
        let primary_task_id = registry
            .task_ids()
            .next()
            .expect("validated registry is non-empty");
        let board_id = registry.board_id();
        let board_node_id = registry.board_node_id();
        let journal = TaskJournal::open(journal_path, board_id)?;
        validate_recovery_policy(&journal, recovery_policy)?;
        let mut service = Self::spawn_catalog(
            ModelCatalog::Static(registry),
            primary_task_id,
            None,
            Some(journal),
            transport_factory,
        )?;
        service.apply_startup_recovery(recovery_policy, board_node_id)?;
        Ok(service)
    }

    pub fn spawn_versioned_registry_managed<T, F>(
        catalog_root: impl AsRef<Path>,
        journal_path: impl AsRef<Path>,
        recovery_policy: JournalRecoveryPolicy,
        transport_factory: F,
    ) -> Result<Self>
    where
        T: NodeTransport + 'static,
        F: FnOnce() -> Result<T> + Send + 'static,
    {
        let catalog = RegistryCatalog::open(catalog_root)?;
        let primary_task_id = catalog
            .active_task_ids()
            .next()
            .expect("validated registry catalog has a non-empty active version");
        let board_id = catalog.board_id();
        let board_node_id = catalog.board_node_id();
        let journal = TaskJournal::open(journal_path, board_id)?;
        validate_recovery_policy(&journal, recovery_policy)?;
        let mut service = Self::spawn_catalog(
            ModelCatalog::Versioned(catalog),
            primary_task_id,
            None,
            Some(journal),
            transport_factory,
        )?;
        service.apply_startup_recovery(recovery_policy, board_node_id)?;
        Ok(service)
    }

    pub fn spawn_recipes<T, F>(
        registry: RecipeRegistry,
        cache_root: impl AsRef<Path>,
        transport_factory: F,
    ) -> Result<Self>
    where
        T: NodeTransport + 'static,
        F: FnOnce() -> Result<T> + Send + 'static,
    {
        Self::spawn_recipes_with_cache_policy(
            registry,
            cache_root,
            DynamicCachePolicy::default(),
            transport_factory,
        )
    }

    pub fn spawn_recipes_with_cache_policy<T, F>(
        registry: RecipeRegistry,
        cache_root: impl AsRef<Path>,
        cache_policy: DynamicCachePolicy,
        transport_factory: F,
    ) -> Result<Self>
    where
        T: NodeTransport + 'static,
        F: FnOnce() -> Result<T> + Send + 'static,
    {
        let store = DynamicBundleStore::new_with_policy(cache_root.as_ref(), cache_policy)?;
        Self::spawn_catalog(
            ModelCatalog::Recipes(registry),
            1,
            Some(store),
            None,
            transport_factory,
        )
    }

    pub fn spawn_recipes_managed<T, F>(
        registry: RecipeRegistry,
        cache_root: impl AsRef<Path>,
        recovery_policy: JournalRecoveryPolicy,
        transport_factory: F,
    ) -> Result<Self>
    where
        T: NodeTransport + 'static,
        F: FnOnce() -> Result<T> + Send + 'static,
    {
        Self::spawn_recipes_managed_with_cache_policy(
            registry,
            cache_root,
            recovery_policy,
            DynamicCachePolicy::default(),
            transport_factory,
        )
    }

    pub fn spawn_recipes_managed_with_cache_policy<T, F>(
        registry: RecipeRegistry,
        cache_root: impl AsRef<Path>,
        recovery_policy: JournalRecoveryPolicy,
        cache_policy: DynamicCachePolicy,
        transport_factory: F,
    ) -> Result<Self>
    where
        T: NodeTransport + 'static,
        F: FnOnce() -> Result<T> + Send + 'static,
    {
        let cache_root = cache_root.as_ref();
        fs::create_dir_all(cache_root)?;
        let cache_root = fs::canonicalize(cache_root)?;
        let cache_root = cache_root.as_path();
        let store = DynamicBundleStore::new_with_policy(cache_root, cache_policy)?;
        let board_id = registry.board_id();
        let board_node_id = registry.board_node_id();
        let journal = TaskJournal::open(default_task_journal_path(cache_root), board_id)?;
        validate_recovery_policy(&journal, recovery_policy)?;
        let mut service = Self::spawn_catalog(
            ModelCatalog::Recipes(registry),
            1,
            Some(store),
            Some(journal),
            transport_factory,
        )?;
        service.apply_startup_recovery(recovery_policy, board_node_id)?;
        service.enforce_dynamic_cache_policy("startup-recovery");
        Ok(service)
    }

    fn spawn_catalog<T, F>(
        catalog: ModelCatalog,
        primary_task_id: u32,
        dynamic_store: Option<DynamicBundleStore>,
        journal: Option<TaskJournal>,
        transport_factory: F,
    ) -> Result<Self>
    where
        T: NodeTransport + 'static,
        F: FnOnce() -> Result<T> + Send + 'static,
    {
        let (commands, receiver) = mpsc::channel();
        let (ready_sender, ready_receiver) = mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name("darwin-single-board-runtime".to_string())
            .spawn(move || match transport_factory() {
                Ok(transport) => {
                    let _ = ready_sender.send(Ok(()));
                    run_worker(transport, receiver);
                }
                Err(error) => {
                    let _ = ready_sender.send(Err(error.to_string()));
                }
            })?;
        match ready_receiver.recv() {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                let _ = worker.join();
                return Err(invalid_input(format!(
                    "initialize single-board Node transport: {error}"
                )));
            }
            Err(error) => {
                let _ = worker.join();
                return Err(invalid_input(format!(
                    "single-board runtime worker exited during initialization: {error}"
                )));
            }
        }

        let journal_fenced = journal
            .as_ref()
            .is_some_and(|journal| journal.document().requires_recovery());
        Ok(Self {
            catalog,
            primary_task_id,
            commands,
            worker: Some(worker),
            tasks: BTreeMap::new(),
            ledger: CoreLedger::darwin3(),
            dynamic_store,
            journal,
            journal_fenced,
        })
    }

    fn apply_startup_recovery(
        &mut self,
        recovery_policy: JournalRecoveryPolicy,
        board_node_id: u32,
    ) -> Result<()> {
        if !self.journal_fenced {
            return Ok(());
        }
        match recovery_policy {
            JournalRecoveryPolicy::Refuse => Err(invalid_input(
                "task journal requires recovery; restart with reset policy",
            )),
            JournalRecoveryPolicy::Reset => {
                self.call_worker(|response| WorkerCommand::ResetBoard {
                    board_node_id,
                    response,
                })?;
                self.journal
                    .as_mut()
                    .expect("managed startup always has a journal")
                    .clear_after_node_reset()?;
                self.journal_fenced = false;
                Ok(())
            }
        }
    }

    pub fn task_id(&self) -> u32 {
        self.primary_task_id
    }

    pub fn registered_model_count(&self) -> usize {
        self.catalog.len()
    }

    pub fn active_task_ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.tasks.keys().copied()
    }

    pub fn resource_stats(&self) -> ResourceStats {
        self.ledger.stats()
    }

    pub fn resource_status(&self, resource_type: u32, board_id: i64) -> Result<Value> {
        if board_id != self.catalog.board_id() {
            return Err(invalid_input(format!(
                "single-board registry owns board {}, requested board {board_id}",
                self.catalog.board_id()
            )));
        }
        match resource_type {
            8 => self.cluster_resource_status(),
            9 => self.board_resource_status(),
            other => Err(invalid_input(format!(
                "single-board service supports resource types 8 and 9, got {other}"
            ))),
        }
    }

    pub fn registry_catalog_status(&self) -> Result<Value> {
        let catalog = self.versioned_catalog()?;
        let references = self.registry_catalog_references(catalog);
        let versions = catalog
            .document()
            .versions
            .iter()
            .map(|version| {
                json!({
                    "version": version.version,
                    "active": version.version == catalog.active_version(),
                    "artifact_sha256": version.artifact_sha256,
                    "installed_at_unix_ms": version.installed_at_unix_ms,
                    "model_paths": version.model_paths,
                    "referenced_task_ids": references
                        .by_version
                        .get(&version.version)
                        .cloned()
                        .unwrap_or_default(),
                })
            })
            .collect::<Vec<_>>();
        let known_versions = catalog
            .document()
            .versions
            .iter()
            .map(|version| version.version.as_str())
            .collect::<BTreeSet<_>>();
        let orphaned_references = references
            .by_version
            .iter()
            .filter(|(version, _)| !known_versions.contains(version.as_str()))
            .map(|(version, task_ids)| json!({"version": version, "task_ids": task_ids}))
            .collect::<Vec<_>>();
        Ok(json!({
            "status": 0,
            "format_version": catalog.document().format_version,
            "board_id": catalog.board_id(),
            "generation": catalog.document().generation,
            "active_version": catalog.active_version(),
            "catalog_root": catalog.root(),
            "versions": versions,
            "orphaned_references": orphaned_references,
            "unresolved_task_ids": references.unresolved_task_ids,
        }))
    }

    pub fn registry_catalog_install(
        &mut self,
        version: &str,
        candidate_root: impl AsRef<Path>,
        activate: bool,
    ) -> Result<Value> {
        self.ensure_board_operational("registry_catalog_install")?;
        let result = match &mut self.catalog {
            ModelCatalog::Versioned(catalog) => {
                catalog.install_from_candidate(version, candidate_root, activate)?
            }
            ModelCatalog::Static(_) | ModelCatalog::Recipes(_) => {
                return Err(invalid_input(
                    "registry catalog management requires a versioned registry service",
                ));
            }
        };
        if activate {
            self.refresh_primary_task_id()?;
        }
        Ok(json!({
            "status": 0,
            "version": result.version,
            "artifact_sha256": result.artifact_sha256,
            "model_count": result.model_count,
            "active_version": result.active_version,
            "generation": result.generation,
        }))
    }

    pub fn registry_catalog_activate(&mut self, version: &str) -> Result<Value> {
        self.ensure_board_operational("registry_catalog_activate")?;
        let generation = match &mut self.catalog {
            ModelCatalog::Versioned(catalog) => {
                catalog.activate(version)?;
                catalog.document().generation
            }
            ModelCatalog::Static(_) | ModelCatalog::Recipes(_) => {
                return Err(invalid_input(
                    "registry catalog management requires a versioned registry service",
                ));
            }
        };
        self.refresh_primary_task_id()?;
        Ok(json!({
            "status": 0,
            "active_version": version,
            "generation": generation,
        }))
    }

    pub fn registry_catalog_uninstall(&mut self, version: &str) -> Result<Value> {
        self.ensure_board_operational("registry_catalog_uninstall")?;
        let references = {
            let catalog = self.versioned_catalog()?;
            self.registry_catalog_references(catalog)
        };
        if !references.unresolved_task_ids.is_empty() {
            return Err(invalid_input(format!(
                "cannot uninstall a registry version while tasks {:?} have unresolved artifact identities",
                references.unresolved_task_ids
            )));
        }
        if let Some(task_ids) = references.by_version.get(version) {
            return Err(invalid_input(format!(
                "cannot uninstall registry version {version:?}; tasks {task_ids:?} still reference it"
            )));
        }
        let referenced_versions = references.by_version.keys().cloned().collect();
        let result = match &mut self.catalog {
            ModelCatalog::Versioned(catalog) => catalog.uninstall(version, &referenced_versions)?,
            ModelCatalog::Static(_) | ModelCatalog::Recipes(_) => {
                unreachable!("versioned catalog was already selected while collecting references")
            }
        };
        Ok(json!({
            "status": 0,
            "version": result.version,
            "generation": result.generation,
            "cleanup_error": result.cleanup_error,
        }))
    }

    fn versioned_catalog(&self) -> Result<&RegistryCatalog> {
        match &self.catalog {
            ModelCatalog::Versioned(catalog) => Ok(catalog),
            ModelCatalog::Static(_) | ModelCatalog::Recipes(_) => Err(invalid_input(
                "registry catalog management requires a versioned registry service",
            )),
        }
    }

    fn registry_catalog_references(&self, catalog: &RegistryCatalog) -> RegistryCatalogReferences {
        let mut references = RegistryCatalogReferences::default();
        for (task_id, task) in &self.tasks {
            match &task.registry_identity {
                Some(identity) => {
                    references
                        .by_version
                        .entry(identity.version.clone())
                        .or_default()
                        .insert(*task_id);
                }
                None => {
                    references.unresolved_task_ids.insert(*task_id);
                }
            }
        }
        if let Some(journal) = &self.journal {
            for task in &journal.document().tasks {
                let version = task
                    .registry_version
                    .as_deref()
                    .or_else(|| catalog.version_for_bundle_root(&task.bundle_root));
                match version {
                    Some(version) => {
                        references
                            .by_version
                            .entry(version.to_string())
                            .or_default()
                            .insert(task.task_id);
                    }
                    None => {
                        references.unresolved_task_ids.insert(task.task_id);
                    }
                }
            }
        }
        references
    }

    fn refresh_primary_task_id(&mut self) -> Result<()> {
        let task_id = {
            let catalog = self.versioned_catalog()?;
            catalog.active_task_ids().next().ok_or_else(|| {
                invalid_data("active registry catalog version has no registered tasks")
            })?
        };
        self.primary_task_id = task_id;
        Ok(())
    }

    pub fn create(&mut self, spec: TaskCreateSpec) -> Result<u32> {
        self.ensure_board_operational("task_create")?;
        match &self.catalog {
            ModelCatalog::Static(_) | ModelCatalog::Versioned(_) => self.create_static(spec),
            ModelCatalog::Recipes(_) => self.create_dynamic(spec),
        }
    }

    pub fn create_many(&mut self, specs: Vec<TaskCreateSpec>) -> Result<Vec<u32>> {
        self.ensure_board_operational("task_create_many")?;
        if !(2..=MAX_TASK_CREATE_BATCH).contains(&specs.len()) {
            return Err(invalid_input(format!(
                "task_create_many requires 2..={MAX_TASK_CREATE_BATCH} tasks, got {}",
                specs.len()
            )));
        }
        if matches!(&self.catalog, ModelCatalog::Recipes(_)) {
            return Err(invalid_input(
                "task_create_many currently requires a static or versioned bundle registry",
            ));
        }

        let mut prepared = Vec::with_capacity(specs.len());
        for spec in specs {
            match self.prepare_static_create(spec) {
                Ok(task) => prepared.push(task),
                Err(error) => {
                    let task_ids = prepared
                        .iter()
                        .map(|task: &PreparedTaskCreate| task.task_id)
                        .collect::<Vec<_>>();
                    return Err(self.error_after_allocation_rollback(error, &task_ids));
                }
            }
        }
        self.commit_prepared_creates(prepared)
    }

    fn create_static(&mut self, spec: TaskCreateSpec) -> Result<u32> {
        let prepared = self.prepare_static_create(spec)?;
        let task_id = prepared.task_id;
        self.commit_prepared_creates(vec![prepared])?;
        Ok(task_id)
    }

    fn prepare_static_create(&mut self, spec: TaskCreateSpec) -> Result<PreparedTaskCreate> {
        let (registration, registry_identity) = match &self.catalog {
            ModelCatalog::Static(registry) => (
                registry
                    .find(Path::new(&spec.model_path))
                    .cloned()
                    .ok_or_else(|| {
                        invalid_input(format!(
                            "model path {:?} is absent from the single-board bundle registry",
                            spec.model_path
                        ))
                    })?,
                None,
            ),
            ModelCatalog::Versioned(catalog) => {
                let registration = catalog
                    .find_active(Path::new(&spec.model_path))
                    .ok_or_else(|| {
                        invalid_input(format!(
                            "model path {:?} is absent from active registry version {:?}",
                            spec.model_path,
                            catalog.active_version()
                        ))
                    })?;
                (registration.registration, Some(registration.identity))
            }
            ModelCatalog::Recipes(_) => unreachable!("catalog was selected by create"),
        };
        let task_id = registration.bundle.manifest.task_id;
        if self.tasks.contains_key(&task_id) {
            return Err(invalid_input(format!("task {task_id} is already active")));
        }
        validate_offset(
            spec.offset,
            self.catalog.board_id(),
            registration.bundle.manifest.offset,
        )?;
        let allocation_offset = [
            u8::try_from(registration.bundle.manifest.offset[0])
                .map_err(|_| invalid_input("bundle X offset is outside the Darwin3 grid"))?,
            u8::try_from(registration.bundle.manifest.offset[1])
                .map_err(|_| invalid_input("bundle Y offset is outside the Darwin3 grid"))?,
        ];
        self.ledger
            .reserve_explicit(task_id, &registration.footprint, allocation_offset)?;
        match self.prepare_task_create(
            spec,
            task_id,
            registration.bundle,
            None,
            registry_identity,
            RecipeExecutionAdmission::default(),
            None,
            None,
        ) {
            Ok(prepared) => Ok(prepared),
            Err(error) => Err(self.error_after_allocation_rollback(error, &[task_id])),
        }
    }

    fn create_dynamic(&mut self, spec: TaskCreateSpec) -> Result<u32> {
        let total_started = Instant::now();
        let recipe = match &self.catalog {
            ModelCatalog::Recipes(registry) => registry
                .find(Path::new(&spec.model_path))
                .cloned()
                .ok_or_else(|| {
                    invalid_input(format!(
                        "model path {:?} is absent from the single-board recipe registry",
                        spec.model_path
                    ))
                })?,
            ModelCatalog::Static(_) | ModelCatalog::Versioned(_) => {
                unreachable!("catalog was selected by create")
            }
        };
        verify_runtime_config_identity(&recipe, Path::new(&spec.model_path))?;
        let model_name = recipe.document.name.clone();
        let execution_mode = recipe.execution_admission.effective_mode.as_str();
        let execution_reason = recipe.execution_admission.reason.as_str();
        let compatibility_profile = recipe
            .execution_admission
            .profile_id
            .as_deref()
            .unwrap_or("none");
        let allocation_started = Instant::now();
        let task_id = select_dynamic_task_id(&self.tasks, recipe.document.preferred_task_id)?;
        let board_id = self.catalog.board_id();
        let policy = match &self.catalog {
            ModelCatalog::Recipes(registry) => registry.placement_policy(&recipe),
            ModelCatalog::Static(_) | ModelCatalog::Versioned(_) => {
                unreachable!("catalog was selected by create")
            }
        };
        let allocation = reserve_dynamic_allocation(
            &mut self.ledger,
            task_id,
            &recipe.footprint,
            DynamicPlacementRequest {
                requested_offset: spec.offset,
                board_id,
                fixed_offset: recipe.document.fixed_offset,
                input_edge: recipe.document.input_edge,
                policy,
            },
        )?;
        let options_result = match &self.catalog {
            ModelCatalog::Recipes(registry) => {
                registry.build_options(&recipe, task_id, &allocation)
            }
            ModelCatalog::Static(_) | ModelCatalog::Versioned(_) => {
                unreachable!("catalog was selected by create")
            }
        };
        let options = match options_result {
            Ok(options) => options,
            Err(error) => {
                self.ledger.release(task_id)?;
                return Err(error);
            }
        };
        let allocation_us = allocation_started.elapsed().as_micros();
        emit(
            TraceEvent::new("cluster", "placement")
                .task_id(Some(task_id))
                .app_id(spec.app_id)
                .duration_us(u64::try_from(allocation_us).unwrap_or(u64::MAX))
                .detail(format!(
                    "model={model_name} offset=({}, {}) execution={execution_mode} compatibility_profile={compatibility_profile} compatibility_reason={execution_reason}",
                    allocation.offset[0], allocation.offset[1],
                )),
        );
        let prepare_started = Instant::now();
        let build_result = match self.dynamic_store.as_mut() {
            Some(store) => store.build(&recipe, options),
            None => Err(invalid_data("recipe service has no dynamic bundle store")),
        };
        let artifact = match build_result {
            Ok(result) => result,
            Err(error) => {
                self.ledger.release(task_id)?;
                emit(
                    TraceEvent::new("cluster", "bundle_prepare")
                        .task_id(Some(task_id))
                        .app_id(spec.app_id)
                        .outcome("error")
                        .duration(prepare_started)
                        .detail(format!("model={model_name}: {error}")),
                );
                eprintln!(
                    "dynamic-create model={model_name} task={task_id} outcome=error stage=prepare allocation_us={allocation_us} prepare_us={} total_us={} error={error}",
                    prepare_started.elapsed().as_micros(),
                    total_started.elapsed().as_micros(),
                );
                self.enforce_dynamic_cache_policy("prepare-error");
                return Err(error);
            }
        };
        let prepare_us = prepare_started.elapsed().as_micros();
        let DynamicBundleArtifact {
            bundle,
            lease,
            key,
            cache_outcome,
            model_image_cache,
            cache_trim,
        } = artifact;
        let model_image_detail = model_image_cache.map_or_else(
            || "model_image=not_needed".to_string(),
            |usage| {
                format!(
                    "model_image={} cores={} block_refs={} unique_blocks={} dedup_payload_bytes={}",
                    usage.outcome.as_str(),
                    usage.stats.core_count,
                    usage.stats.block_references,
                    usage.stats.unique_blocks,
                    usage.stats.deduplicated_payload_bytes(),
                )
            },
        );
        let cache_evicted_variants = cache_trim.as_ref().map_or(0, |trim| trim.evicted_variants);
        let cache_evicted_bytes = cache_trim
            .as_ref()
            .map_or(0, |trim| trim.evicted_logical_bytes);
        let cache_pressure_bytes = cache_trim.as_ref().map_or(0, |trim| trim.pressure_bytes);
        emit(
            TraceEvent::new("cluster", "bundle_prepare")
                .task_id(Some(task_id))
                .app_id(spec.app_id)
                .duration_us(u64::try_from(prepare_us).unwrap_or(u64::MAX))
                .detail(format!(
                    "model={model_name} cache={} key={key} {model_image_detail}",
                    cache_outcome.as_str(),
                )),
        );
        if bundle.manifest.offset
            != [
                i32::from(allocation.offset[0]),
                i32::from(allocation.offset[1]),
            ]
            || bundle.manifest.task_id != task_id
        {
            self.ledger.release(task_id)?;
            drop(lease);
            self.enforce_dynamic_cache_policy("identity-error");
            return Err(invalid_data(
                "dynamic bundle identity differs from its reserved allocation",
            ));
        }
        let deploy_started = Instant::now();
        let tick_domain = recipe.tick_domain.as_ref().map(|manifest| {
            let mut member_ids = manifest
                .members
                .iter()
                .map(|member| member.member_id.clone())
                .collect::<Vec<_>>();
            member_ids.sort();
            TickDomainJournalBinding {
                domain_id: manifest.domain_id.clone(),
                owner_member_id: manifest.owner_member_id.clone(),
                active_member_ids: member_ids.clone(),
                member_ids,
                manifest_sha256: recipe
                    .tick_domain_sha256
                    .clone()
                    .expect("loaded TickDomain manifest has a digest"),
            }
        });
        let tick_domain_runtime = recipe
            .tick_domain
            .clone()
            .map(|manifest| ActiveTickDomain::new(manifest, task_id))
            .transpose()?;
        let result = self.finish_create(
            spec,
            task_id,
            bundle,
            Some(lease),
            None,
            recipe.execution_admission.clone(),
            tick_domain,
            tick_domain_runtime,
        );
        let deploy_us = deploy_started.elapsed().as_micros();
        let total_us = total_started.elapsed().as_micros();
        match &result {
            Ok(_) => eprintln!(
                "dynamic-create model={model_name} task={task_id} offset=({},{}) cache={} key={key} {model_image_detail} cache_evicted_variants={cache_evicted_variants} cache_evicted_bytes={cache_evicted_bytes} cache_pressure_bytes={cache_pressure_bytes} allocation_us={allocation_us} prepare_us={prepare_us} deploy_us={deploy_us} total_us={total_us}",
                allocation.offset[0],
                allocation.offset[1],
                cache_outcome.as_str(),
            ),
            Err(error) => eprintln!(
                "dynamic-create model={model_name} task={task_id} offset=({},{}) cache={} key={key} {model_image_detail} cache_evicted_variants={cache_evicted_variants} cache_evicted_bytes={cache_evicted_bytes} cache_pressure_bytes={cache_pressure_bytes} outcome=error stage=deploy allocation_us={allocation_us} prepare_us={prepare_us} deploy_us={deploy_us} total_us={total_us} error={error}",
                allocation.offset[0],
                allocation.offset[1],
                cache_outcome.as_str(),
            ),
        }
        if result.is_err() {
            self.enforce_dynamic_cache_policy("create-error");
        }
        result
    }

    fn finish_create(
        &mut self,
        spec: TaskCreateSpec,
        task_id: u32,
        bundle: Bundle,
        bundle_lease: Option<DynamicBundleLease>,
        registry_identity: Option<RegistryArtifactIdentity>,
        execution_admission: RecipeExecutionAdmission,
        tick_domain: Option<TickDomainJournalBinding>,
        tick_domain_runtime: Option<ActiveTickDomain>,
    ) -> Result<u32> {
        let prepared = match self.prepare_task_create(
            spec,
            task_id,
            bundle,
            bundle_lease,
            registry_identity,
            execution_admission,
            tick_domain,
            tick_domain_runtime,
        ) {
            Ok(prepared) => prepared,
            Err(error) => return Err(self.error_after_allocation_rollback(error, &[task_id])),
        };
        self.commit_prepared_creates(vec![prepared])?;
        Ok(task_id)
    }

    fn prepare_task_create(
        &self,
        spec: TaskCreateSpec,
        task_id: u32,
        bundle: Bundle,
        bundle_lease: Option<DynamicBundleLease>,
        registry_identity: Option<RegistryArtifactIdentity>,
        execution_admission: RecipeExecutionAdmission,
        tick_domain: Option<TickDomainJournalBinding>,
        tick_domain_runtime: Option<ActiveTickDomain>,
    ) -> Result<PreparedTaskCreate> {
        let input_ids = bundle.input_map.global_ids().collect();
        let output_ids = bundle.output_map.output_ids().collect();
        let (original_to_condensed, condensed_to_original) =
            validate_global_map(&input_ids, &output_ids, spec.global_neuron_id_map)?;
        let deployment_identity = bundle.deployment_identity()?;
        let journal_record = TaskJournalRecord {
            task_id,
            model_path: spec.model_path,
            bundle_root: bundle.root().to_path_buf(),
            registry_version: registry_identity
                .as_ref()
                .map(|identity| identity.version.clone()),
            artifact_sha256: registry_identity
                .as_ref()
                .map(|identity| identity.artifact_sha256.clone()),
            deployment_sha256: Some(deployment_identity.sha256),
            deploy_commands: Some(deployment_identity.deploy_commands),
            offset: bundle.manifest.offset,
            tick_len_ms: spec.tick_len_ms,
            execution_admission: execution_admission.clone(),
            tick_domain: tick_domain.clone(),
            phase: TaskJournalPhase::Deploying,
        };
        let active_task = ActiveTask {
            input_ids,
            next_spk_id: 1,
            issued_spikes: BTreeSet::new(),
            original_to_condensed,
            condensed_to_original,
            registry_identity,
            execution_admission,
            tick_domain,
            tick_domain_runtime,
            _bundle_lease: bundle_lease,
        };
        Ok(PreparedTaskCreate {
            task_id,
            bundle,
            tick_len_ms: spec.tick_len_ms,
            journal_record,
            active_task,
        })
    }

    fn commit_prepared_creates(&mut self, prepared: Vec<PreparedTaskCreate>) -> Result<Vec<u32>> {
        if prepared.is_empty() {
            return Err(invalid_input("prepared task batch cannot be empty"));
        }
        let task_ids = prepared.iter().map(|task| task.task_id).collect::<Vec<_>>();
        if let Some(journal) = self.journal.as_mut() {
            let records = prepared
                .iter()
                .map(|task| task.journal_record.clone())
                .collect();
            if let Err(error) = journal.begin_deploy_many(records) {
                return Err(self.error_after_allocation_rollback(error, &task_ids));
            }
        }

        let worker_tasks = prepared
            .iter()
            .map(|task| WorkerDeployTask {
                task_id: task.task_id,
                bundle: Box::new(task.bundle.clone()),
                tick_len_ms: task.tick_len_ms,
            })
            .collect();
        if let Err(error) = self.call_worker(|response| WorkerCommand::DeployBatch {
            tasks: worker_tasks,
            queued_at: Instant::now(),
            response,
        }) {
            if self.journal.is_some() {
                self.journal_fenced = true;
                return Err(error);
            }
            return Err(self.error_after_allocation_rollback(error, &task_ids));
        }

        if let Some(journal) = self.journal.as_mut() {
            if let Err(error) = journal.mark_active_many(&task_ids) {
                self.journal_fenced = true;
                for task in prepared {
                    self.tasks.insert(task.task_id, task.active_task);
                }
                return Err(invalid_data(format!(
                    "tasks {task_ids:?} deployed but journal commit failed: {error}"
                )));
            }
        }
        for task in prepared {
            self.tasks.insert(task.task_id, task.active_task);
        }
        Ok(task_ids)
    }

    fn error_after_allocation_rollback(
        &mut self,
        error: impl std::fmt::Display,
        task_ids: &[u32],
    ) -> crate::DynError {
        let mut rollback_errors = Vec::new();
        for task_id in task_ids {
            if let Err(rollback_error) = self.ledger.release(*task_id) {
                rollback_errors.push(format!("task {task_id}: {rollback_error}"));
            }
        }
        if rollback_errors.is_empty() {
            invalid_input(error.to_string())
        } else {
            invalid_data(format!(
                "{error}; allocation rollback failed for {}",
                rollback_errors.join(", ")
            ))
        }
    }

    pub fn input_spikes(&mut self, task_id: u32, ticks: Vec<Vec<u64>>) -> Result<u32> {
        self.ensure_board_operational("task_input_spike")?;
        if self.active_task(task_id)?.tick_domain_runtime.is_some() {
            return Err(invalid_input(
                "TickDomain tasks require tick_domain_input_spike so every member crosses the epoch barrier",
            ));
        }
        let ticks = {
            let task = self.active_task_mut(task_id)?;
            let mut ticks = task.normalize_ticks(ticks)?;
            for tick in &mut ticks {
                for global_id in tick {
                    *global_id = task.to_original(*global_id)?;
                }
            }
            ticks
        };
        self.enqueue_original_spikes(task_id, ticks)
    }

    fn enqueue_original_spikes(&mut self, task_id: u32, ticks: Vec<Vec<u64>>) -> Result<u32> {
        let spk_id = {
            let task = self.active_task_mut(task_id)?;
            for tick in &ticks {
                for global_id in tick {
                    if !task.input_ids.contains(global_id) {
                        return Err(invalid_input(format!(
                            "global input ID {global_id} is absent from task {task_id} bundle"
                        )));
                    }
                }
            }
            task.allocate_spk_id()?
        };
        self.commands
            .send(WorkerCommand::Infer {
                task_id,
                spk_id,
                ticks,
                queued_at: Instant::now(),
            })
            .map_err(|error| invalid_input(format!("runtime worker is unavailable: {error}")))?;
        self.active_task_mut(task_id)?.issued_spikes.insert(spk_id);
        Ok(spk_id)
    }

    pub fn tick_domain_input_spikes(
        &mut self,
        task_id: u32,
        member_id: &str,
        epoch: u64,
        input_ids: Vec<u64>,
    ) -> Result<Value> {
        self.ensure_board_operational("tick_domain_input_spike")?;
        let input_ids = {
            let task = self.active_task(task_id)?;
            input_ids
                .into_iter()
                .map(|input_id| task.to_original(input_id))
                .collect::<Result<Vec<_>>>()?
        };
        let ready = {
            let task = self.active_task_mut(task_id)?;
            let domain = task.tick_domain_runtime.as_mut().ok_or_else(|| {
                invalid_input(format!("task {task_id} has no active TickDomain manifest"))
            })?;
            if domain.lifecycle.is_poisoned() {
                return Err(invalid_input(format!(
                    "TickDomain {:?} is poisoned",
                    domain.manifest.domain_id
                )));
            }
            let member_key = *domain.member_keys.get(member_id).ok_or_else(|| {
                invalid_input(format!(
                    "inactive or unknown TickDomain member {member_id:?}"
                ))
            })?;
            let member = domain
                .manifest
                .members
                .iter()
                .find(|member| member.member_id == member_id)
                .ok_or_else(|| invalid_input(format!("unknown TickDomain member {member_id:?}")))?;
            for input_id in &input_ids {
                if !member.input_ids.contains(input_id) {
                    return Err(invalid_input(format!(
                        "input {input_id} is outside TickDomain member {member_id:?} namespace"
                    )));
                }
            }
            match domain.coordinator.submit(member_key, epoch, input_ids)? {
                TickDomainBarrier::Waiting {
                    missing_task_ids, ..
                } => {
                    let missing_member_ids = domain
                        .member_keys
                        .iter()
                        .filter(|(_, key)| missing_task_ids.contains(key))
                        .map(|(member_id, _)| member_id.clone())
                        .collect::<Vec<_>>();
                    return Ok(json!({
                        "status": 0,
                        "ready": false,
                        "epoch": epoch,
                        "missing_member_ids": missing_member_ids,
                    }));
                }
                TickDomainBarrier::Ready { member_ticks, .. } => {
                    let mut merged_tick = Vec::new();
                    for member in domain
                        .manifest
                        .members
                        .iter()
                        .filter(|member| domain.member_keys.contains_key(&member.member_id))
                    {
                        merged_tick.extend_from_slice(
                            &member_ticks[&domain.member_keys[&member.member_id]],
                        );
                    }
                    merged_tick
                }
            }
        };
        let spk_id = match self.enqueue_original_spikes(task_id, vec![ready]) {
            Ok(spk_id) => spk_id,
            Err(error) => {
                if let Some(domain) = self
                    .tasks
                    .get_mut(&task_id)
                    .and_then(|task| task.tick_domain_runtime.as_mut())
                {
                    domain.lifecycle.poison();
                    domain.coordinator.poison();
                }
                return Err(error);
            }
        };
        self.active_task_mut(task_id)?
            .tick_domain_runtime
            .as_mut()
            .expect("TickDomain disappeared after submission")
            .inflight_epochs
            .insert(
                spk_id,
                TickDomainInflightWindow {
                    start_epoch: epoch,
                    epoch_count: 1,
                },
            );
        Ok(json!({"status": 0, "ready": true, "epoch": epoch, "spk_id": spk_id}))
    }

    /// Submits a complete multi-member TickDomain window as one physical SPK.
    /// The request is atomic: every active member must supply the same number
    /// of epochs, so the hardware still observes exactly one tick owner and
    /// one merged ingress stream.
    pub fn tick_domain_input_spikes_bulk(
        &mut self,
        task_id: u32,
        start_epoch: u64,
        member_ticks: BTreeMap<String, Vec<Vec<u64>>>,
    ) -> Result<Value> {
        self.ensure_board_operational("tick_domain_input_spikes_bulk")?;
        let member_ticks = {
            let task = self.active_task(task_id)?;
            member_ticks
                .into_iter()
                .map(|(member_id, ticks)| {
                    let ticks = ticks
                        .into_iter()
                        .map(|tick| {
                            tick.into_iter()
                                .map(|input_id| task.to_original(input_id))
                                .collect::<Result<Vec<_>>>()
                        })
                        .collect::<Result<Vec<_>>>()?;
                    Ok((member_id, ticks))
                })
                .collect::<Result<BTreeMap<_, _>>>()?
        };
        let (merged_ticks, epoch_count) = {
            let task = self.active_task_mut(task_id)?;
            let domain = task.tick_domain_runtime.as_mut().ok_or_else(|| {
                invalid_input(format!("task {task_id} has no active TickDomain manifest"))
            })?;
            if domain.lifecycle.is_poisoned() {
                return Err(invalid_input(format!(
                    "TickDomain {:?} is poisoned",
                    domain.manifest.domain_id
                )));
            }
            let active_member_ids = domain.active_member_ids();
            let supplied_member_ids = member_ticks.keys().cloned().collect::<BTreeSet<_>>();
            if supplied_member_ids != active_member_ids {
                let missing = active_member_ids
                    .difference(&supplied_member_ids)
                    .cloned()
                    .collect::<Vec<_>>();
                let unknown = supplied_member_ids
                    .difference(&active_member_ids)
                    .cloned()
                    .collect::<Vec<_>>();
                return Err(invalid_input(format!(
                    "TickDomain bulk window member mismatch: missing={missing:?} unknown={unknown:?}"
                )));
            }
            let epoch_count = member_ticks
                .values()
                .next()
                .map(Vec::len)
                .unwrap_or_default();
            if epoch_count == 0 || epoch_count > MAX_TICK_DOMAIN_BULK_EPOCHS {
                return Err(invalid_input(format!(
                    "TickDomain bulk window length {epoch_count} is outside 1..={MAX_TICK_DOMAIN_BULK_EPOCHS}"
                )));
            }
            if member_ticks.values().any(|ticks| ticks.len() != epoch_count) {
                return Err(invalid_input(
                    "TickDomain bulk members must supply equal epoch counts",
                ));
            }
            let mut merged_ticks = vec![Vec::new(); epoch_count];
            for member in domain
                .manifest
                .members
                .iter()
                .filter(|member| domain.member_keys.contains_key(&member.member_id))
            {
                let ticks = &member_ticks[&member.member_id];
                for (tick_index, tick) in ticks.iter().enumerate() {
                    for input_id in tick {
                        if !member.input_ids.contains(input_id) {
                            return Err(invalid_input(format!(
                                "input {input_id} is outside TickDomain member {:?} namespace",
                                member.member_id
                            )));
                        }
                    }
                    merged_ticks[tick_index].extend_from_slice(tick);
                }
            }
            domain.coordinator.begin_window(start_epoch, epoch_count)?;
            (merged_ticks, epoch_count)
        };
        let spk_id = match self.enqueue_original_spikes(task_id, merged_ticks) {
            Ok(spk_id) => spk_id,
            Err(error) => {
                self.poison_tick_domain(task_id);
                return Err(error);
            }
        };
        self.active_task_mut(task_id)?
            .tick_domain_runtime
            .as_mut()
            .expect("TickDomain disappeared after bulk submission")
            .inflight_epochs
            .insert(
                spk_id,
                TickDomainInflightWindow {
                    start_epoch,
                    epoch_count,
                },
            );
        Ok(json!({
            "status": 0,
            "ready": true,
            "start_epoch": start_epoch,
            "epoch_count": epoch_count,
            "spk_id": spk_id,
        }))
    }

    pub fn tick_domain_output_spikes(
        &mut self,
        task_id: u32,
        member_id: &str,
        spk_id: u32,
    ) -> Result<Vec<Vec<u64>>> {
        self.ensure_board_operational("tick_domain_output_spike")?;
        if let Some(mut output) = self.take_tick_domain_cached_output(task_id, member_id, spk_id)? {
            let task = self.active_task(task_id)?;
            for tick in &mut output {
                for output_id in tick {
                    *output_id = task.to_condensed(*output_id)?;
                }
            }
            return Ok(output);
        }
        let physical = match self.take_output_spikes_original(task_id, spk_id) {
            Ok(output) => output,
            Err(error) => {
                self.poison_tick_domain(task_id);
                return Err(error);
            }
        };
        let task = self.active_task_mut(task_id)?;
        let domain = task.tick_domain_runtime.as_mut().ok_or_else(|| {
            invalid_input(format!("task {task_id} has no active TickDomain manifest"))
        })?;
        let window = domain.inflight_epochs.remove(&spk_id).ok_or_else(|| {
            invalid_input(format!("spike request {spk_id} is not a TickDomain epoch"))
        })?;
        let demux_started = Instant::now();
        let physical_ticks = physical.len();
        if physical_ticks != window.epoch_count {
            domain.lifecycle.poison();
            domain.coordinator.poison();
            return Err(invalid_data(format!(
                "TickDomain window at epoch {} expected {} output ticks, got {physical_ticks}",
                window.start_epoch, window.epoch_count
            )));
        }
        let physical_events = physical.iter().map(Vec::len).sum::<usize>();
        let mut outputs = domain
            .manifest
            .members
            .iter()
            .map(|member| (member.member_id.clone(), vec![Vec::new(); physical.len()]))
            .collect::<BTreeMap<_, _>>();
        for (tick_index, tick) in physical.into_iter().enumerate() {
            for output_id in tick {
                let owners = domain
                    .manifest
                    .members
                    .iter()
                    .filter(|member| member.output_ids.contains(&output_id))
                    .map(|member| member.member_id.clone())
                    .collect::<Vec<_>>();
                let [owner_member_id] = owners.as_slice() else {
                    domain.lifecycle.poison();
                    domain.coordinator.poison();
                    emit(
                        TraceEvent::new("cluster", "tick_domain_demux")
                            .task_id(Some(task_id))
                            .spk_id(Some(spk_id))
                            .duration(demux_started)
                            .ticks(physical_ticks)
                            .input_events(physical_events)
                            .outcome("error")
                            .detail(format!(
                                "start_epoch={} epoch_count={} output={output_id} logical_owners={}",
                                window.start_epoch,
                                window.epoch_count,
                                owners.len()
                            )),
                    );
                    return Err(invalid_data(format!(
                        "TickDomain output {output_id} has {} logical owners",
                        owners.len()
                    )));
                };
                outputs.get_mut(owner_member_id).expect("owner is admitted")[tick_index]
                    .push(output_id);
            }
        }
        let logical_events = outputs
            .values()
            .flat_map(|ticks| ticks.iter())
            .map(Vec::len)
            .sum::<usize>();
        let member_count = outputs.len();
        domain
            .coordinator
            .commit_window(window.start_epoch, window.epoch_count)?;
        emit(
            TraceEvent::new("cluster", "tick_domain_demux")
                .task_id(Some(task_id))
                .spk_id(Some(spk_id))
                .duration(demux_started)
                .ticks(physical_ticks)
                .input_events(physical_events)
                .output_events(logical_events)
                .detail(format!(
                    "start_epoch={} epoch_count={} members={member_count}",
                    window.start_epoch, window.epoch_count
                )),
        );
        let remaining_member_ids = domain.active_member_ids();
        domain.output_cache.insert(
            spk_id,
            TickDomainOutputCache {
                outputs,
                remaining_member_ids,
            },
        );
        let mut output = self
            .take_tick_domain_cached_output(task_id, member_id, spk_id)?
            .ok_or_else(|| invalid_input(format!("unknown TickDomain member {member_id:?}")))?;
        let task = self.active_task(task_id)?;
        for tick in &mut output {
            for output_id in tick {
                *output_id = task.to_condensed(*output_id)?;
            }
        }
        Ok(output)
    }

    fn take_tick_domain_cached_output(
        &mut self,
        task_id: u32,
        member_id: &str,
        spk_id: u32,
    ) -> Result<Option<Vec<Vec<u64>>>> {
        let Some(domain) = self.active_task_mut(task_id)?.tick_domain_runtime.as_mut() else {
            return Err(invalid_input(format!(
                "task {task_id} has no active TickDomain manifest"
            )));
        };
        let Some(cache) = domain.output_cache.get_mut(&spk_id) else {
            return Ok(None);
        };
        if !cache.remaining_member_ids.remove(member_id) {
            return Err(invalid_input(format!(
                "unknown or already-consumed TickDomain output for member {member_id:?}"
            )));
        }
        let output = cache
            .outputs
            .remove(member_id)
            .expect("active member output is cached");
        if cache.remaining_member_ids.is_empty() {
            domain.output_cache.remove(&spk_id);
        }
        Ok(Some(output))
    }

    fn poison_tick_domain(&mut self, task_id: u32) {
        if let Some(domain) = self
            .tasks
            .get_mut(&task_id)
            .and_then(|task| task.tick_domain_runtime.as_mut())
        {
            domain.lifecycle.poison();
            domain.coordinator.poison();
        }
    }

    pub fn output_spikes(&mut self, task_id: u32, spk_id: u32) -> Result<Vec<Vec<u64>>> {
        self.ensure_board_operational("task_output_spike")?;
        if self.active_task(task_id)?.tick_domain_runtime.is_some() {
            return Err(invalid_input(
                "TickDomain tasks require tick_domain_output_spike for namespace demultiplexing",
            ));
        }
        let mut ticks = self.take_output_spikes_original(task_id, spk_id)?;
        let task = self.active_task(task_id)?;
        for tick in &mut ticks {
            for global_id in tick {
                *global_id = task.to_condensed(*global_id)?;
            }
        }
        Ok(ticks)
    }

    fn take_output_spikes_original(&mut self, task_id: u32, spk_id: u32) -> Result<Vec<Vec<u64>>> {
        if !self.active_task(task_id)?.issued_spikes.contains(&spk_id) {
            return Err(invalid_input(format!(
                "unknown spike request {spk_id} for task {task_id}"
            )));
        }
        let result = self.call_worker(|response| WorkerCommand::Output {
            task_id,
            spk_id,
            response,
        });
        self.active_task_mut(task_id)?.issued_spikes.remove(&spk_id);
        result
    }

    pub fn set_tick_len(&self, task_id: u32, tick_len_ms: u32) -> Result<()> {
        self.ensure_board_operational("task_set_tick_len")?;
        self.active_task(task_id)?;
        self.call_worker(|response| WorkerCommand::SetTickLen {
            task_id,
            tick_len_ms,
            response,
        })
    }

    pub fn core_reset(&self, task_id: u32) -> Result<()> {
        self.ensure_board_operational("core_reset")?;
        let task = self.active_task(task_id)?;
        if task.tick_domain_runtime.is_some() {
            return Err(invalid_input(
                "TickDomain reset must use tick_domain_reset at the physical owner boundary",
            ));
        }
        self.call_worker(|response| WorkerCommand::Reset { task_id, response })
    }

    pub fn tick_domain_reset(&mut self, task_id: u32) -> Result<()> {
        self.ensure_board_operational("tick_domain_reset")?;
        if self.active_task(task_id)?.tick_domain_runtime.is_none() {
            return Err(invalid_input(format!(
                "task {task_id} has no active TickDomain manifest"
            )));
        }
        if let Err(error) = self.call_worker(|response| WorkerCommand::Reset { task_id, response })
        {
            self.poison_tick_domain(task_id);
            return Err(error);
        }
        self.active_task_mut(task_id)?
            .tick_domain_runtime
            .as_mut()
            .expect("TickDomain was validated")
            .rebuild_barrier()?;
        self.active_task_mut(task_id)?
            .tick_domain_runtime
            .as_mut()
            .expect("TickDomain was validated")
            .lifecycle
            .clear_poison();
        Ok(())
    }

    pub fn tick_domain_deadline(&mut self, task_id: u32, epoch: u64) -> Result<Value> {
        self.ensure_board_operational("tick_domain_deadline")?;
        let missing_member_ids = {
            let task = self.active_task_mut(task_id)?;
            let domain = task.tick_domain_runtime.as_mut().ok_or_else(|| {
                invalid_input(format!("task {task_id} has no active TickDomain manifest"))
            })?;
            let missing_keys = domain.coordinator.deadline(epoch)?;
            domain.lifecycle.poison();
            domain
                .member_keys
                .iter()
                .filter(|(_, key)| missing_keys.contains(key))
                .map(|(member_id, _)| member_id.clone())
                .collect::<Vec<_>>()
        };
        Ok(json!({
            "status": 0,
            "poisoned": true,
            "epoch": epoch,
            "missing_member_ids": missing_member_ids,
        }))
    }

    pub fn tick_domain_release_member(&mut self, task_id: u32, member_id: &str) -> Result<Value> {
        self.ensure_board_operational("tick_domain_release_member")?;
        let remaining_before_commit = {
            let task = self.active_task(task_id)?;
            let domain = task.tick_domain_runtime.as_ref().ok_or_else(|| {
                invalid_input(format!("task {task_id} has no active TickDomain manifest"))
            })?;
            if !domain.member_keys.contains_key(member_id) {
                return Err(invalid_input(format!(
                    "member {member_id:?} is not an active TickDomain member"
                )));
            }
            if !domain.coordinator.is_idle()
                || !domain.inflight_epochs.is_empty()
                || !domain.output_cache.is_empty()
            {
                return Err(invalid_input(
                    "TickDomain member release requires an idle epoch barrier with no pending output",
                ));
            }
            domain
                .member_keys
                .keys()
                .filter(|candidate| candidate.as_str() != member_id)
                .cloned()
                .collect::<Vec<_>>()
        };
        if !remaining_before_commit.is_empty() {
            if let Some(journal) = self.journal.as_mut() {
                journal.update_tick_domain_members(task_id, remaining_before_commit)?;
            }
        }
        let outcome = {
            let task = self.active_task_mut(task_id)?;
            let domain = task.tick_domain_runtime.as_mut().ok_or_else(|| {
                invalid_input(format!("task {task_id} has no active TickDomain manifest"))
            })?;
            let outcome = domain.lifecycle.release(member_id)?;
            domain.member_keys.remove(member_id);
            outcome
        };
        match outcome {
            TickDomainReleaseOutcome::OwnerRetained {
                remaining_member_ids,
            } => {
                self.active_task_mut(task_id)?
                    .tick_domain_runtime
                    .as_mut()
                    .expect("TickDomain was validated")
                    .rebuild_barrier()?;
                Ok(json!({
                    "status": 0,
                    "destroyed": false,
                    "remaining_member_ids": remaining_member_ids,
                }))
            }
            TickDomainReleaseOutcome::DestroyPhysicalOwner { owner_task_id } => {
                self.release(owner_task_id)?;
                Ok(json!({"status": 0, "destroyed": true, "remaining_member_ids": []}))
            }
        }
    }

    pub fn core_state_write(&self, task_id: u32) -> Result<()> {
        self.ensure_board_operational("core_state_write")?;
        self.active_task(task_id)?;
        self.call_worker(|response| WorkerCommand::StateWrite { task_id, response })
    }

    pub fn release(&mut self, task_id: u32) -> Result<()> {
        let task = self.active_task(task_id)?;
        if task
            .tick_domain_runtime
            .as_ref()
            .is_some_and(|domain| !domain.member_keys.is_empty())
        {
            return Err(invalid_input(
                "physical TickDomain owner cannot be destroyed before every logical member is released",
            ));
        }
        if let Some(journal) = self.journal.as_mut() {
            journal.mark_releasing(task_id)?;
            self.journal_fenced = true;
        }
        self.call_worker(|response| WorkerCommand::Release { task_id, response })?;
        self.ledger.release(task_id)?;
        self.tasks.remove(&task_id);
        if let Some(journal) = self.journal.as_mut() {
            journal.remove_released(task_id)?;
            self.journal_fenced = journal.document().has_uncertain_transition();
        }
        self.enforce_dynamic_cache_policy("task-release");
        Ok(())
    }

    fn enforce_dynamic_cache_policy(&self, reason: &str) {
        let Some(store) = &self.dynamic_store else {
            return;
        };
        match store.enforce_cache_policy() {
            Ok(Some(trim)) if trim.evicted_variants != 0 || trim.pressure_bytes != 0 => {
                eprintln!(
                    "dynamic-cache reason={reason} evicted_variants={} evicted_bytes={} remaining_bytes={} pressure_bytes={}",
                    trim.evicted_variants,
                    trim.evicted_logical_bytes,
                    trim.after_logical_bytes,
                    trim.pressure_bytes,
                );
            }
            Ok(_) => {}
            Err(error) => {
                eprintln!("dynamic-cache reason={reason} outcome=error error={error}");
            }
        }
    }

    fn ensure_board_operational(&self, operation: &str) -> Result<()> {
        if self.journal_fenced {
            return Err(invalid_input(format!(
                "{operation} is fenced by an uncertain task journal; release known tasks or restart with reset policy"
            )));
        }
        Ok(())
    }

    fn active_task(&self, task_id: u32) -> Result<&ActiveTask> {
        self.tasks
            .get(&task_id)
            .ok_or_else(|| invalid_input(format!("task {task_id} is not active")))
    }

    fn active_task_mut(&mut self, task_id: u32) -> Result<&mut ActiveTask> {
        self.tasks
            .get_mut(&task_id)
            .ok_or_else(|| invalid_input(format!("task {task_id} is not active")))
    }

    fn call_worker<R>(
        &self,
        command: impl FnOnce(Sender<std::result::Result<R, String>>) -> WorkerCommand,
    ) -> Result<R> {
        let (response_sender, response_receiver) = mpsc::channel();
        self.commands
            .send(command(response_sender))
            .map_err(|error| invalid_input(format!("runtime worker is unavailable: {error}")))?;
        match response_receiver.recv() {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(error)) => Err(invalid_input(error)),
            Err(error) => Err(invalid_input(format!(
                "runtime worker dropped its response: {error}"
            ))),
        }
    }

    fn task_resource_list(&self) -> Result<Vec<Value>> {
        let task_ids = self
            .tasks
            .keys()
            .copied()
            .chain(
                self.journal
                    .iter()
                    .flat_map(|journal| journal.document().tasks.iter().map(|task| task.task_id)),
            )
            .collect::<BTreeSet<_>>();
        task_ids
            .into_iter()
            .map(|task_id| {
                let allocation = self.ledger.allocation(task_id).ok_or_else(|| {
                    invalid_data(format!(
                        "active or uncertain task {task_id} has no matching core allocation"
                    ))
                })?;
                let journal_phase = self.journal.as_ref().and_then(|journal| {
                    journal
                        .document()
                        .tasks
                        .iter()
                        .find(|task| task.task_id == task_id)
                        .map(|task| format!("{:?}", task.phase).to_ascii_lowercase())
                });
                let active_identity = self
                    .tasks
                    .get(&task_id)
                    .and_then(|task| task.registry_identity.as_ref());
                let journal_identity = self.journal.as_ref().and_then(|journal| {
                    journal
                        .document()
                        .tasks
                        .iter()
                        .find(|task| task.task_id == task_id)
                });
                let registry_version = active_identity
                    .map(|identity| identity.version.as_str())
                    .or_else(|| journal_identity.and_then(|task| task.registry_version.as_deref()));
                let artifact_sha256 = active_identity
                    .map(|identity| identity.artifact_sha256.as_str())
                    .or_else(|| journal_identity.and_then(|task| task.artifact_sha256.as_deref()));
                let deployment_sha256 =
                    journal_identity.and_then(|task| task.deployment_sha256.as_deref());
                let deploy_commands = journal_identity.and_then(|task| task.deploy_commands);
                let execution_admission = self
                    .tasks
                    .get(&task_id)
                    .map(|task| &task.execution_admission)
                    .or_else(|| journal_identity.map(|task| &task.execution_admission));
                let admission_status = execution_admission_status(execution_admission);
                let tick_domain = self
                    .tasks
                    .get(&task_id)
                    .and_then(|task| task.tick_domain.as_ref())
                    .or_else(|| journal_identity.and_then(|task| task.tick_domain.as_ref()));
                Ok(json!({
                    "task_id": task_id,
                    "task_used_core_num": allocation.cores.len(),
                    "task_belong_board_id": [self.catalog.board_id()],
                    "journal_phase": journal_phase,
                    "registry_version": registry_version,
                    "artifact_sha256": artifact_sha256,
                    "deployment_sha256": deployment_sha256,
                    "deploy_commands": deploy_commands,
                    "execution_mode": admission_status.execution_mode,
                    "compatibility_profile": admission_status.compatibility_profile,
                    "compatibility_reason": admission_status.compatibility_reason,
                    "tick_domain_id": tick_domain.map(|domain| domain.domain_id.as_str()),
                    "tick_domain_owner_member": tick_domain.map(|domain| domain.owner_member_id.as_str()),
                    "tick_domain_members": tick_domain.map(|domain| domain.member_ids.as_slice()),
                    "tick_domain_manifest_sha256": tick_domain.map(|domain| domain.manifest_sha256.as_str()),
                }))
            })
            .collect()
    }

    fn cluster_resource_status(&self) -> Result<Value> {
        let stats = self.ledger.stats();
        let core_usage = stats.used_cores as f64 * 100.0
            / (usize::from(DARWIN3_GRID_WIDTH) * usize::from(DARWIN3_GRID_HEIGHT) - 1) as f64;
        let task_list = self.task_resource_list()?;
        Ok(json!({
            "error_code": 0,
            "error_info": "",
            "ret_ctx": {
                "cluster_num_total": 1,
                "cpu_usage": 0.0,
                "gpu_usage": 0.0,
                "memory_usage": 0.0,
                "cluster_neuron_num_total": 0,
                "cluster_core_num_total": usize::from(DARWIN3_GRID_WIDTH) * usize::from(DARWIN3_GRID_HEIGHT),
                "cluster_core_usage": core_usage,
                "board_all_list": [{
                    "board_sub_num": 1,
                    "board_sub_coordinate_x_max": 0,
                    "board_sub_coordinate_y_max": 0,
                    "board_sub_list": [{
                        "board_id": self.catalog.board_id(),
                        "board_sub_coordinate_x": 0,
                        "board_sub_coordinate_y": 0,
                        "board_neuron_num_total": 0,
                        "board_core_num_total": usize::from(DARWIN3_GRID_WIDTH) * usize::from(DARWIN3_GRID_HEIGHT),
                        "board_core_num_usage": core_usage,
                    }],
                }],
                "task_num_total": task_list.len(),
                "task_list": task_list,
            },
        }))
    }

    fn board_resource_status(&self) -> Result<Value> {
        let core_list = (0..DARWIN3_GRID_HEIGHT)
            .map(|y| {
                (0..DARWIN3_GRID_WIDTH)
                    .map(|x| {
                        let coordinate = CoreCoordinate { x, y };
                        if coordinate == (CoreCoordinate { x: 0, y: 0 }) {
                            7
                        } else if self.ledger.owner_at(coordinate).is_some() {
                            2
                        } else {
                            1
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let task_list = self.task_resource_list()?;
        Ok(json!({
            "error_code": 0,
            "error_info": "",
            "ret_ctx": {
                "node_num_total": 1,
                "node_list": [{
                    "node_id": 0,
                    "node_ip": "0.0.0.0",
                    "node_coordinate_in_board_x": 0,
                    "node_coordinate_in_board_y": 0,
                    "chip_list": [1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1],
                    "core_list": core_list,
                }],
                "task_num_total": task_list.len(),
                "task_list": task_list,
            },
        }))
    }
}

impl ActiveTask {
    fn normalize_ticks(&self, ticks: Vec<Vec<u64>>) -> Result<Vec<Vec<u64>>> {
        if ticks.is_empty() {
            return Err(invalid_input(
                "task_input_spike must contain at least one time step",
            ));
        }
        Ok(ticks)
    }

    fn allocate_spk_id(&mut self) -> Result<u32> {
        for _ in 0..MAX_SPK_ID {
            let candidate = self.next_spk_id;
            self.next_spk_id = if candidate == MAX_SPK_ID {
                1
            } else {
                candidate + 1
            };
            if !self.issued_spikes.contains(&candidate) {
                return Ok(candidate);
            }
        }
        Err(invalid_input(
            "all 65535 spike request IDs are still retained",
        ))
    }

    fn to_original(&self, condensed: u64) -> Result<u64> {
        if self.condensed_to_original.is_empty() {
            return Ok(condensed);
        }
        self.condensed_to_original
            .get(&condensed)
            .copied()
            .ok_or_else(|| {
                invalid_input(format!("unknown RuntimeOS condensed global ID {condensed}"))
            })
    }

    fn to_condensed(&self, original: u64) -> Result<u64> {
        if self.original_to_condensed.is_empty() {
            return Ok(original);
        }
        self.original_to_condensed
            .get(&original)
            .copied()
            .ok_or_else(|| {
                invalid_input(format!(
                    "output global ID {original} has no RuntimeOS mapping"
                ))
            })
    }
}

impl Drop for SingleBoardTaskService {
    fn drop(&mut self) {
        let _ = self.commands.send(WorkerCommand::Shutdown);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[derive(Serialize)]
struct DynamicVariantDescriptor<'a> {
    format_version: u32,
    cluster_package_version: &'static str,
    bundle_format_version: u32,
    dpk_builder_revision: u32,
    config_sha256: &'a str,
    build: DynamicBuildDescriptor<'a>,
}

#[derive(Serialize)]
struct ModelImageKeyDescriptor<'a> {
    format_version: u32,
    deployment_config_sha256: &'a str,
    compiler_abi: &'static str,
    dpk_ir_format_version: u32,
    dpk_builder_revision: u32,
}

fn model_image_key(config_sha256: &str) -> Result<String> {
    let descriptor = ModelImageKeyDescriptor {
        format_version: 1,
        deployment_config_sha256: config_sha256,
        compiler_abi: MODEL_IMAGE_COMPILER_ABI,
        dpk_ir_format_version: crate::deploy::MODEL_DEPLOY_IMAGE_FORMAT_VERSION,
        dpk_builder_revision: DPK_BUILDER_REVISION,
    };
    sha256_bytes(&serde_json::to_vec(&descriptor)?)
}

#[derive(Serialize)]
struct DynamicBuildDescriptor<'a> {
    name: &'a str,
    task_id: u32,
    board_node_id: u32,
    offset: [i32; 2],
    input_edge: InputEdge,
    input_source_coordinate: i32,
    input_dma_port: u32,
    tick_count: usize,
    drain_ticks: usize,
    control_input_id: Option<u64>,
    verification_input_id: u64,
    default_spike_type: u16,
    tick_len_ms: u32,
    sync_ip_addr: u32,
    sync_port: u32,
    sync_board_id: u16,
    sync_node_id: u16,
    sync_dma_ports: &'a [u8; 8],
}

fn dynamic_variant_descriptor(
    config_sha256: &str,
    options: &DpkBuildOptions,
) -> Result<(String, Vec<u8>)> {
    let descriptor = DynamicVariantDescriptor {
        format_version: DYNAMIC_VARIANT_FORMAT_VERSION,
        cluster_package_version: env!("CARGO_PKG_VERSION"),
        bundle_format_version: BUNDLE_FORMAT_VERSION,
        dpk_builder_revision: DPK_BUILDER_REVISION,
        config_sha256,
        build: DynamicBuildDescriptor {
            name: &options.name,
            task_id: options.task_id,
            board_node_id: options.board_node_id,
            offset: options.offset,
            input_edge: options.input_edge,
            input_source_coordinate: options.input_source_coordinate,
            input_dma_port: options.input_dma_port,
            tick_count: options.tick_count,
            drain_ticks: options.drain_ticks,
            control_input_id: options.control_input_id,
            verification_input_id: options.verification_input_id,
            default_spike_type: options.default_spike_type,
            tick_len_ms: options.tick_len_ms,
            sync_ip_addr: options.sync_target.sync_ip_addr,
            sync_port: options.sync_target.sync_port,
            sync_board_id: options.sync_target.board_id,
            sync_node_id: options.sync_target.node_id,
            sync_dma_ports: &options.sync_target.dma_port,
        },
    };
    let bytes = serde_json::to_vec_pretty(&descriptor)?;
    let key = sha256_bytes(&bytes)?;
    Ok((key, bytes))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DynamicCacheOutcome {
    Hit,
    Miss,
    Raced,
}

impl DynamicCacheOutcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Miss => "miss",
            Self::Raced => "raced",
        }
    }
}

struct DynamicBundleArtifact {
    bundle: Bundle,
    lease: DynamicBundleLease,
    key: String,
    cache_outcome: DynamicCacheOutcome,
    model_image_cache: Option<ModelImageCacheUse>,
    cache_trim: Option<DynamicCacheTrimStats>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ModelImageCacheUse {
    outcome: ModelImageCacheOutcome,
    stats: ModelDeployImageStats,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ModelImageCacheOutcome {
    MemoryHit,
    PersistentHit,
    Miss,
}

impl ModelImageCacheOutcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::MemoryHit => "memory_hit",
            Self::PersistentHit => "persistent_hit",
            Self::Miss => "miss",
        }
    }
}

struct DynamicBundleStore {
    cache_root: PathBuf,
    variants_root: PathBuf,
    model_objects_root: PathBuf,
    session_root: PathBuf,
    staging_owner: String,
    cache_policy: DynamicCachePolicy,
    cache_lock: File,
    session_lock: File,
    next_sequence: u64,
    model_images: BTreeMap<String, Arc<ModelDeployImage>>,
}

impl DynamicBundleStore {
    #[cfg(test)]
    fn new(cache_root: &Path) -> Result<Self> {
        Self::new_with_policy(cache_root, DynamicCachePolicy::default())
    }

    fn new_with_policy(cache_root: &Path, cache_policy: DynamicCachePolicy) -> Result<Self> {
        fs::create_dir_all(cache_root)?;
        let cache_root = fs::canonicalize(cache_root)?;
        let cache_root = cache_root.as_path();
        let cache_lock = open_cache_lock(cache_root)?;
        try_lock_cache_shared(&cache_lock)?;
        gc_dynamic_bundle_cache(cache_root)?;
        let variants_root = cache_root.join(DYNAMIC_VARIANTS_DIR);
        let model_objects_root = cache_root.join(MODEL_OBJECTS_DIR);
        fs::create_dir_all(&variants_root)?;
        fs::create_dir_all(&model_objects_root)?;
        fs::create_dir_all(cache_root.join(DYNAMIC_USAGE_DIR))?;
        open_cache_maintenance_lock(cache_root)?;
        let nanos = unix_timestamp_nanos()?;
        for attempt in 0..100_u32 {
            let staging_owner = format!("{}-{nanos}-{attempt}", std::process::id());
            let session_root = cache_root.join(format!(".darwin-cluster-session-{staging_owner}"));
            match fs::create_dir(&session_root) {
                Ok(()) => {
                    let session_lock = match create_session_lock(&session_root) {
                        Ok(lock) => lock,
                        Err(error) => {
                            let _ = fs::remove_dir_all(&session_root);
                            return Err(error);
                        }
                    };
                    let store = Self {
                        cache_root: cache_root.to_path_buf(),
                        variants_root,
                        model_objects_root,
                        session_root,
                        staging_owner,
                        cache_policy,
                        cache_lock,
                        session_lock,
                        next_sequence: 0,
                        model_images: BTreeMap::new(),
                    };
                    let trim = store.enforce_cache_policy()?;
                    if let Some(trim) = trim.filter(|trim| trim.evicted_variants != 0) {
                        eprintln!(
                            "dynamic-cache startup-eviction variants={} bytes={} remaining={} pressure={}",
                            trim.evicted_variants,
                            trim.evicted_logical_bytes,
                            trim.after_logical_bytes,
                            trim.pressure_bytes,
                        );
                    }
                    return Ok(store);
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error.into()),
            }
        }
        Err(invalid_data(
            "could not allocate a dynamic bundle cache session",
        ))
    }

    fn build(
        &mut self,
        recipe: &RegisteredRecipe,
        options: DpkBuildOptions,
    ) -> Result<DynamicBundleArtifact> {
        let maintenance_lock = open_cache_maintenance_lock(&self.cache_root)?;
        maintenance_lock.lock()?;
        let mut artifact = self.build_locked(recipe, options)?;
        record_dynamic_variant_use(&self.cache_root, &artifact.key)?;
        artifact.cache_trim = self
            .cache_policy
            .max_bytes()
            .map(|_| trim_dynamic_bundle_cache_locked(&self.cache_root, self.cache_policy))
            .transpose()?;
        Ok(artifact)
    }

    fn build_locked(
        &mut self,
        recipe: &RegisteredRecipe,
        options: DpkBuildOptions,
    ) -> Result<DynamicBundleArtifact> {
        let (key, descriptor) = dynamic_variant_descriptor(&recipe.config_sha256, &options)?;
        let final_path = self.variants_root.join(&key);
        if final_path.exists() {
            let bundle = load_dynamic_variant(&final_path, &descriptor, &options)?;
            let lease = self.create_lease_locked(&key)?;
            return Ok(DynamicBundleArtifact {
                bundle,
                lease,
                key,
                cache_outcome: DynamicCacheOutcome::Hit,
                model_image_cache: None,
                cache_trim: None,
            });
        }

        let sequence = self.take_sequence()?;
        let staging_path = self
            .variants_root
            .join(format!(".{key}.staging-{}-{sequence}", self.staging_owner));
        let mut guard = ManagedBundlePath::new(staging_path.clone());
        let (model_image, model_image_outcome) = self.load_model_image(recipe)?;
        build_dpk_bundle_with_model_image(
            &recipe.config_path,
            &staging_path,
            options.clone(),
            &model_image,
        )?;
        fs::write(staging_path.join(DYNAMIC_VARIANT_DESCRIPTOR), &descriptor)?;
        load_dynamic_variant(&staging_path, &descriptor, &options)?;

        let cache_outcome = match fs::rename(&staging_path, &final_path) {
            Ok(()) => {
                guard.disarm();
                DynamicCacheOutcome::Miss
            }
            Err(_) if final_path.is_dir() => DynamicCacheOutcome::Raced,
            Err(error) => return Err(error.into()),
        };
        let bundle = load_dynamic_variant(&final_path, &descriptor, &options)?;
        let lease = self.create_lease_locked(&key)?;
        Ok(DynamicBundleArtifact {
            bundle,
            lease,
            key,
            cache_outcome,
            model_image_cache: Some(ModelImageCacheUse {
                outcome: model_image_outcome,
                stats: model_image.stats(),
            }),
            cache_trim: None,
        })
    }

    fn load_model_image(
        &mut self,
        recipe: &RegisteredRecipe,
    ) -> Result<(Arc<ModelDeployImage>, ModelImageCacheOutcome)> {
        self.load_model_image_by_identity(&recipe.config_sha256, &recipe.config_path)
    }

    fn load_model_image_by_identity(
        &mut self,
        config_sha256: &str,
        config_path: &Path,
    ) -> Result<(Arc<ModelDeployImage>, ModelImageCacheOutcome)> {
        let key = model_image_key(config_sha256)?;
        if let Some(image) = self.model_images.get(&key) {
            return Ok((Arc::clone(image), ModelImageCacheOutcome::MemoryHit));
        }

        let path = self.model_objects_root.join(format!("{key}.json"));
        let (image, outcome) = if path.is_file() {
            (
                Arc::new(ModelDeployImage::load_compact(&path)?),
                ModelImageCacheOutcome::PersistentHit,
            )
        } else {
            let image = Arc::new(ModelDeployImage::load(config_path)?);
            let staging_path = self.session_root.join(format!("model-{key}.json.tmp"));
            image.save_compact(&staging_path)?;
            fs::rename(&staging_path, &path)?;
            (image, ModelImageCacheOutcome::Miss)
        };
        self.model_images.insert(key, Arc::clone(&image));
        Ok((image, outcome))
    }

    #[cfg(test)]
    fn create_lease(&mut self, key: &str) -> Result<DynamicBundleLease> {
        let maintenance_lock = open_cache_maintenance_lock(&self.cache_root)?;
        maintenance_lock.lock()?;
        self.create_lease_locked(key)
    }

    fn create_lease_locked(&mut self, key: &str) -> Result<DynamicBundleLease> {
        let sequence = self.take_sequence()?;
        let path = self.session_root.join(format!("lease-{sequence}-{key}"));
        fs::write(&path, key.as_bytes())?;
        Ok(DynamicBundleLease { path })
    }

    fn enforce_cache_policy(&self) -> Result<Option<DynamicCacheTrimStats>> {
        let Some(max_bytes) = self.cache_policy.max_bytes() else {
            return Ok(None);
        };
        trim_dynamic_bundle_cache(
            &self.cache_root,
            max_bytes,
            self.cache_policy.low_watermark_bytes(),
        )
        .map(Some)
    }

    fn take_sequence(&mut self) -> Result<u64> {
        let sequence = self.next_sequence;
        self.next_sequence = self
            .next_sequence
            .checked_add(1)
            .ok_or_else(|| invalid_data("dynamic bundle sequence overflows u64"))?;
        Ok(sequence)
    }
}

fn load_dynamic_variant(
    root: &Path,
    expected_descriptor: &[u8],
    options: &DpkBuildOptions,
) -> Result<Bundle> {
    let actual_descriptor = fs::read(root.join(DYNAMIC_VARIANT_DESCRIPTOR))?;
    if actual_descriptor != expected_descriptor {
        return Err(invalid_data(format!(
            "dynamic variant descriptor mismatch: {}",
            root.display()
        )));
    }
    let bundle = Bundle::load(root)?;
    validate_dynamic_bundle_identity(&bundle, options)?;
    let placement: PlacementBinding =
        serde_json::from_slice(&fs::read(root.join("metadata/placement-binding.json"))?)?;
    let expected_placement =
        PlacementBinding::from_manifest(&bundle.manifest, &options.sync_target);
    if placement != expected_placement {
        return Err(invalid_data(format!(
            "dynamic bundle placement binding does not match variant descriptor: {}",
            root.display()
        )));
    }
    let route_signature: RouteSignature =
        serde_json::from_slice(&fs::read(root.join("metadata/route-signature.json"))?)?;
    route_signature.validate()?;
    bundle.verify_spike_fixture()?;
    Ok(bundle)
}

fn validate_dynamic_bundle_identity(bundle: &Bundle, options: &DpkBuildOptions) -> Result<()> {
    let manifest = &bundle.manifest;
    if manifest.name != options.name
        || manifest.task_id != options.task_id
        || manifest.board_node_id != options.board_node_id
        || manifest.offset != options.offset
        || manifest.input_edge != options.input_edge
        || manifest.input_source_coordinate != options.input_source_coordinate
        || manifest.input_dma_port != options.input_dma_port
        || manifest.tick_count != options.tick_count
        || manifest.drain_ticks != options.drain_ticks
        || manifest.control_input_id != options.control_input_id
        || manifest.default_spike_type != options.default_spike_type
        || manifest.verification.input_id != options.verification_input_id
    {
        return Err(invalid_data(format!(
            "dynamic bundle manifest does not match variant descriptor: {}",
            bundle.root().display()
        )));
    }
    Ok(())
}

fn managed_session_pid(name: &std::ffi::OsStr) -> Option<u32> {
    let name = name.to_str()?;
    name.strip_prefix(".darwin-cluster-session-")?
        .split('-')
        .next()?
        .parse()
        .ok()
}

fn unix_timestamp_nanos() -> Result<u128> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| invalid_data(format!("system clock before Unix epoch: {error}")))?
        .as_nanos())
}

fn is_variant_key(name: &str) -> bool {
    name.len() == 64
        && name
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn is_model_object_name(name: &str) -> bool {
    name.strip_suffix(".json").is_some_and(is_variant_key)
}

fn is_managed_variant_staging_name(name: &str) -> bool {
    let Some(rest) = name.strip_prefix('.') else {
        return false;
    };
    let Some((key, owner)) = rest.split_once(".staging-") else {
        return false;
    };
    let mut owner = owner.split('-');
    is_variant_key(key)
        && owner
            .next()
            .and_then(|pid| pid.parse::<u32>().ok())
            .is_some()
        && owner
            .next()
            .and_then(|nanos| nanos.parse::<u128>().ok())
            .is_some()
        && owner
            .next()
            .and_then(|attempt| attempt.parse::<u32>().ok())
            .is_some()
        && owner
            .next()
            .and_then(|sequence| sequence.parse::<u64>().ok())
            .is_some()
        && owner.next().is_none()
}

fn open_cache_lock(cache_root: &Path) -> Result<File> {
    Ok(OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(cache_root.join(DYNAMIC_CACHE_LOCK))?)
}

fn open_cache_maintenance_lock(cache_root: &Path) -> Result<File> {
    Ok(OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(cache_root.join(DYNAMIC_CACHE_MAINTENANCE_LOCK))?)
}

fn try_lock_cache_shared(lock: &File) -> Result<()> {
    match lock.try_lock_shared() {
        Ok(()) => Ok(()),
        Err(std::fs::TryLockError::WouldBlock) => {
            Err(invalid_input("dynamic variant cache is being pruned"))
        }
        Err(std::fs::TryLockError::Error(error)) => Err(invalid_data(format!(
            "lock dynamic variant cache for service: {error}"
        ))),
    }
}

fn try_lock_cache_exclusive(lock: &File) -> Result<()> {
    match lock.try_lock() {
        Ok(()) => Ok(()),
        Err(std::fs::TryLockError::WouldBlock) => Err(invalid_input(
            "refusing to prune dynamic variants while Cluster sessions are active",
        )),
        Err(std::fs::TryLockError::Error(error)) => Err(invalid_data(format!(
            "lock dynamic variant cache for prune: {error}"
        ))),
    }
}

fn create_session_lock(session_root: &Path) -> Result<File> {
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(session_root.join(DYNAMIC_SESSION_LOCK))?;
    lock.lock()?;
    Ok(lock)
}

fn managed_session_is_active(session_root: &Path, legacy_pid: u32) -> Result<bool> {
    let lock = match OpenOptions::new()
        .read(true)
        .write(true)
        .open(session_root.join(DYNAMIC_SESSION_LOCK))
    {
        Ok(lock) => lock,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(process_is_alive(legacy_pid));
        }
        Err(error) => return Err(error.into()),
    };
    match lock.try_lock() {
        Ok(()) => {
            lock.unlock()?;
            Ok(false)
        }
        Err(std::fs::TryLockError::WouldBlock) => Ok(true),
        Err(std::fs::TryLockError::Error(error)) => Err(error.into()),
    }
}

#[cfg(unix)]
fn process_is_alive(pid: u32) -> bool {
    if pid > i32::MAX as u32 {
        return false;
    }
    std::process::Command::new("/bin/kill")
        .arg("-0")
        .arg(pid.to_string())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|status| status.success())
        // GC is fail-closed when process liveness cannot be inspected.
        .unwrap_or(true)
}

#[cfg(not(unix))]
fn process_is_alive(_pid: u32) -> bool {
    true
}

impl Drop for DynamicBundleStore {
    fn drop(&mut self) {
        let _ = self.session_lock.unlock();
        let _ = fs::remove_dir_all(&self.session_root);
        let _ = self.cache_lock.unlock();
    }
}

struct DynamicBundleLease {
    path: PathBuf,
}

impl Drop for DynamicBundleLease {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

struct ManagedBundlePath {
    path: Option<PathBuf>,
}

impl ManagedBundlePath {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for ManagedBundlePath {
    fn drop(&mut self) {
        if let Some(path) = &self.path {
            let _ = fs::remove_dir_all(path);
        }
    }
}

struct SharedTransport<T> {
    transport: Arc<Mutex<T>>,
}

impl<T> Clone for SharedTransport<T> {
    fn clone(&self) -> Self {
        Self {
            transport: Arc::clone(&self.transport),
        }
    }
}

impl<T: NodeTransport> NodeTransport for SharedTransport<T> {
    fn transact(&mut self, request_wire: &[u8]) -> Result<Option<Vec<u8>>> {
        self.transport
            .lock()
            .map_err(|_| invalid_input("shared Node transport mutex is poisoned"))?
            .transact(request_wire)
    }

    fn transact_many(&mut self, request_wires: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
        self.transport
            .lock()
            .map_err(|_| invalid_input("shared Node transport mutex is poisoned"))?
            .transact_many(request_wires)
    }
}

fn run_worker<T: NodeTransport>(transport: T, commands: Receiver<WorkerCommand>) {
    let shared_transport = SharedTransport {
        transport: Arc::new(Mutex::new(transport)),
    };
    let mut runtimes = BTreeMap::<u32, ClusterRuntime<SharedTransport<T>>>::new();
    let mut outputs = InferenceOutputMap::new();
    let mut node_initialized = false;
    let mut deploy_fault = None::<String>;
    let max_inference_batch = configured_max_inference_batch();
    let inference_batch_wait = configured_inference_batch_wait();
    let mut pending = None::<WorkerCommand>;
    loop {
        let command = match pending.take() {
            Some(command) => command,
            None => match commands.recv() {
                Ok(command) => command,
                Err(_) => break,
            },
        };
        match command {
            WorkerCommand::DeployBatch {
                tasks,
                queued_at,
                response,
            } => {
                let task_ids = tasks.iter().map(|task| task.task_id).collect::<Vec<_>>();
                for task_id in &task_ids {
                    emit(
                        TraceEvent::new("cluster", "deploy_queue")
                            .task_id(Some(*task_id))
                            .duration(queued_at),
                    );
                }
                let deploy_started = Instant::now();
                let result = if let Some(error) = &deploy_fault {
                    Err(format!(
                        "single-board runtime requires recovery after an ambiguous Deploy failure: {error}"
                    ))
                } else if tasks.is_empty() {
                    Err("worker Deploy batch cannot be empty".to_string())
                } else if task_ids.iter().collect::<BTreeSet<_>>().len() != task_ids.len() {
                    Err("worker Deploy batch contains duplicate task IDs".to_string())
                } else if let Some(task_id) = task_ids
                    .iter()
                    .find(|task_id| runtimes.contains_key(task_id))
                {
                    Err(format!("worker task {task_id} is already deployed"))
                } else {
                    let had_resident_tasks = !runtimes.is_empty();
                    let tick_lengths = tasks
                        .iter()
                        .map(|task| task.tick_len_ms)
                        .collect::<Vec<_>>();
                    let mut batch_runtimes = tasks
                        .into_iter()
                        .map(|task| ClusterRuntime::new(*task.bundle, shared_transport.clone()))
                        .collect::<Vec<_>>();
                    let deploy_result = ClusterRuntime::deploy_batch(
                        &mut batch_runtimes,
                        &tick_lengths,
                        !node_initialized,
                    )
                    .map_err(|error| error.to_string());
                    match deploy_result {
                        Ok(()) => {
                            node_initialized = true;
                            for (task_id, runtime) in task_ids.iter().copied().zip(batch_runtimes) {
                                runtimes.insert(task_id, runtime);
                            }
                            Ok(())
                        }
                        Err(error) => {
                            if had_resident_tasks {
                                deploy_fault = Some(error.clone());
                            } else {
                                node_initialized = false;
                            }
                            Err(error)
                        }
                    }
                };
                let mut batch_event =
                    TraceEvent::new("cluster", "deploy_batch").duration(deploy_started);
                if let Err(error) = &result {
                    batch_event = batch_event.outcome("error").detail(error.clone());
                } else {
                    batch_event = batch_event.detail(format!("tasks={task_ids:?}"));
                }
                emit(batch_event);
                for task_id in task_ids {
                    let mut event = TraceEvent::new("cluster", "deploy")
                        .task_id(Some(task_id))
                        .duration(deploy_started);
                    if let Err(error) = &result {
                        event = event.outcome("error").detail(error.clone());
                    }
                    emit(event);
                }
                let _ = response.send(result);
            }
            WorkerCommand::Infer {
                task_id,
                spk_id,
                ticks,
                queued_at,
            } => {
                let mut batch = vec![QueuedInference {
                    task_id,
                    spk_id,
                    ticks,
                    queued_at,
                }];
                let deadline = Instant::now() + inference_batch_wait;
                while batch.len() < max_inference_batch {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    match commands.recv_timeout(remaining) {
                        Ok(WorkerCommand::Infer {
                            task_id,
                            spk_id,
                            ticks,
                            queued_at,
                        }) => batch.push(QueuedInference {
                            task_id,
                            spk_id,
                            ticks,
                            queued_at,
                        }),
                        Ok(command) => {
                            pending = Some(command);
                            break;
                        }
                        Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => break,
                    }
                }
                run_inference_batch(&mut runtimes, &mut outputs, deploy_fault.as_deref(), batch);
            }
            WorkerCommand::Reset { task_id, response } => {
                let result = runtime_command(
                    &mut runtimes,
                    deploy_fault.as_deref(),
                    task_id,
                    ClusterRuntime::reset_cores,
                );
                let _ = response.send(result);
            }
            WorkerCommand::StateWrite { task_id, response } => {
                let result = runtime_command(
                    &mut runtimes,
                    deploy_fault.as_deref(),
                    task_id,
                    ClusterRuntime::write_initial_state,
                );
                let _ = response.send(result);
            }
            WorkerCommand::Output {
                task_id,
                spk_id,
                response,
            } => {
                let result = outputs.remove(&(task_id, spk_id)).unwrap_or_else(|| {
                    Err(format!(
                        "worker has no result for task {task_id} spike request {spk_id}"
                    ))
                });
                let _ = response.send(result);
            }
            WorkerCommand::SetTickLen {
                task_id,
                tick_len_ms,
                response,
            } => {
                let result =
                    runtime_command(&mut runtimes, deploy_fault.as_deref(), task_id, |runtime| {
                        runtime.set_tick_len(tick_len_ms)
                    });
                let _ = response.send(result);
            }
            WorkerCommand::Release { task_id, response } => {
                let result = runtimes
                    .get_mut(&task_id)
                    .ok_or_else(|| format!("worker task {task_id} is not deployed"))
                    .and_then(|runtime| runtime.release().map_err(|error| error.to_string()));
                if result.is_ok() {
                    runtimes.remove(&task_id);
                    outputs.retain(|(output_task_id, _), _| *output_task_id != task_id);
                    if runtimes.is_empty() && deploy_fault.is_some() {
                        deploy_fault = None;
                        node_initialized = false;
                    }
                }
                let _ = response.send(result);
            }
            WorkerCommand::ResetBoard {
                board_node_id,
                response,
            } => {
                let result = if !runtimes.is_empty() {
                    Err("cannot NodeReset while worker runtimes are active".to_string())
                } else {
                    let wire = node_reset_message(board_node_id);
                    match shared_transport.clone().transact(&wire) {
                        Ok(Some(_)) => {
                            outputs.clear();
                            node_initialized = true;
                            deploy_fault = None;
                            Ok(())
                        }
                        Ok(None) => Err("NodeReset returned no reply".to_string()),
                        Err(error) => Err(error.to_string()),
                    }
                };
                let _ = response.send(result);
            }
            WorkerCommand::Shutdown => break,
        }
    }
}

struct PreparedBatchInference {
    index: usize,
    task_id: u32,
    prepared: PreparedInference,
}

struct DecodedBatchInference {
    index: usize,
    task_id: u32,
    prepared: PreparedInference,
    output_ticks: Vec<Vec<u64>>,
    spike_reply: Vec<u8>,
}

fn run_inference_batch<T: NodeTransport>(
    runtimes: &mut BTreeMap<u32, ClusterRuntime<SharedTransport<T>>>,
    outputs: &mut InferenceOutputMap,
    deploy_fault: Option<&str>,
    batch: Vec<QueuedInference>,
) {
    let batch_started = Instant::now();
    for command in &batch {
        emit(
            TraceEvent::new("cluster", "inference_queue")
                .task_id(Some(command.task_id))
                .spk_id(Some(command.spk_id))
                .duration(command.queued_at),
        );
    }
    let mut results = (0..batch.len())
        .map(|_| None)
        .collect::<Vec<Option<std::result::Result<InferenceResult, String>>>>();
    let mut prepared = Vec::new();

    if let Some(error) = deploy_fault {
        let detail =
            format!("single-board runtime is frozen after an ambiguous Deploy failure: {error}");
        for result in &mut results {
            *result = Some(Err(detail.clone()));
        }
    } else {
        for (index, command) in batch.iter().enumerate() {
            let result = runtimes
                .get_mut(&command.task_id)
                .ok_or_else(|| format!("worker task {} is not deployed", command.task_id))
                .and_then(|runtime| {
                    runtime
                        .prepare_inference(&command.ticks)
                        .map_err(|error| error.to_string())
                });
            match result {
                Ok(item) => prepared.push(PreparedBatchInference {
                    index,
                    task_id: command.task_id,
                    prepared: item,
                }),
                Err(error) => results[index] = Some(Err(error)),
            }
        }
    }

    let mut decoded = Vec::new();
    if !prepared.is_empty() {
        let spike_wires = prepared
            .iter()
            .map(|item| item.prepared.spike_wire.clone())
            .collect::<Vec<_>>();
        let transport_task = prepared[0].task_id;
        let spike_replies = runtimes
            .get_mut(&transport_task)
            .expect("prepared inference retains its runtime")
            .send_wires(&spike_wires)
            .map_err(|error| error.to_string());
        match spike_replies {
            Err(error) => {
                for item in prepared {
                    results[item.index] = Some(Err(error.clone()));
                }
            }
            Ok(replies) => {
                for (item, reply) in prepared.into_iter().zip(replies) {
                    let Some(spike_reply) = reply else {
                        results[item.index] =
                            Some(Err("SPK command returned no reply".to_string()));
                        continue;
                    };
                    let decode = runtimes
                        .get(&item.task_id)
                        .expect("prepared inference retains its runtime")
                        .decode_prepared_spike(&item.prepared, &spike_reply)
                        .map_err(|error| error.to_string());
                    match decode {
                        Ok(output_ticks) => decoded.push(DecodedBatchInference {
                            index: item.index,
                            task_id: item.task_id,
                            prepared: item.prepared,
                            output_ticks,
                            spike_reply,
                        }),
                        Err(error) => results[item.index] = Some(Err(error)),
                    }
                }
            }
        }
    }

    let mut pending_reads = Vec::new();
    for item in decoded {
        if item.prepared.read_wire.is_some() {
            pending_reads.push(item);
        } else {
            results[item.index] = Some(Ok(
                ClusterRuntime::<SharedTransport<T>>::complete_prepared_inference(
                    item.prepared,
                    item.output_ticks,
                    item.spike_reply,
                    None,
                ),
            ));
        }
    }
    if !pending_reads.is_empty() {
        let read_wires = pending_reads
            .iter()
            .map(|item| {
                item.prepared
                    .read_wire
                    .clone()
                    .expect("pending read has a wire")
            })
            .collect::<Vec<_>>();
        let transport_task = pending_reads[0].task_id;
        let read_replies = runtimes
            .get_mut(&transport_task)
            .expect("decoded inference retains its runtime")
            .send_wires(&read_wires)
            .map_err(|error| error.to_string());
        match read_replies {
            Err(error) => {
                for item in pending_reads {
                    results[item.index] = Some(Err(error.clone()));
                }
            }
            Ok(replies) => {
                for (item, reply) in pending_reads.into_iter().zip(replies) {
                    let Some(read_reply) = reply else {
                        results[item.index] =
                            Some(Err("READ command returned no reply".to_string()));
                        continue;
                    };
                    results[item.index] = Some(Ok(
                        ClusterRuntime::<SharedTransport<T>>::complete_prepared_inference(
                            item.prepared,
                            item.output_ticks,
                            item.spike_reply,
                            Some(read_reply),
                        ),
                    ));
                }
            }
        }
    }

    emit(
        TraceEvent::new("cluster", "inference_batch")
            .duration(batch_started)
            .detail(format!("requests={} transport=pipelined", batch.len())),
    );
    for (command, result) in batch.into_iter().zip(results) {
        let result = result.unwrap_or_else(|| {
            Err("inference batch ended without a result for this request".to_string())
        });
        let mut event = TraceEvent::new("cluster", "inference")
            .task_id(Some(command.task_id))
            .spk_id(Some(command.spk_id))
            .duration(batch_started)
            .ticks(command.ticks.len())
            .input_events(command.ticks.iter().map(Vec::len).sum());
        let output = match result {
            Ok(result) => {
                event = event
                    .request_id(Some(result.request_id))
                    .output_events(result.output_ticks.iter().map(Vec::len).sum());
                Ok(result.output_ticks)
            }
            Err(error) => {
                event = event.outcome("error").detail(error.clone());
                Err(error)
            }
        };
        emit(event);
        outputs.insert((command.task_id, command.spk_id), output);
    }
}

pub fn configured_max_inference_batch() -> usize {
    let requested = std::env::var("DARWIN_CLUSTER_RS_MAX_INFERENCE_BATCH")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_MAX_INFERENCE_BATCH);
    let acknowledgement = std::env::var("DARWIN_CLUSTER_RS_ALLOW_UNVERIFIED_PARALLEL_SPK").ok();
    admitted_inference_batch(requested, acknowledgement.as_deref())
}

fn admitted_inference_batch(requested: usize, acknowledgement: Option<&str>) -> usize {
    if requested <= 1 {
        return 1;
    }
    // H1 has not produced a valid hardware comparison and the replacement
    // Node cannot currently take DMA ownership without a driver reset.  Keep
    // the official Node as the sole DMA owner and require a second, explicit
    // lab acknowledgement before pipelining SPK requests.
    match acknowledgement {
        Some(value) if value == UNVERIFIED_PARALLEL_SPK_ACK => requested,
        _ => DEFAULT_MAX_INFERENCE_BATCH,
    }
}

fn configured_inference_batch_wait() -> Duration {
    let microseconds = std::env::var("DARWIN_CLUSTER_RS_INFERENCE_BATCH_WAIT_US")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_INFERENCE_BATCH_WAIT_US);
    Duration::from_micros(microseconds)
}

fn runtime_command<T: NodeTransport>(
    runtimes: &mut BTreeMap<u32, ClusterRuntime<T>>,
    deploy_fault: Option<&str>,
    task_id: u32,
    command: impl FnOnce(&mut ClusterRuntime<T>) -> Result<()>,
) -> std::result::Result<(), String> {
    if let Some(error) = deploy_fault {
        return Err(format!(
            "single-board runtime is frozen after an ambiguous Deploy failure: {error}"
        ));
    }
    command(
        runtimes
            .get_mut(&task_id)
            .ok_or_else(|| format!("worker task {task_id} is not deployed"))?,
    )
    .map_err(|error| error.to_string())
}

fn validate_offset(offset: [i64; 3], board_id: i64, bundle_offset: [i32; 2]) -> Result<()> {
    if offset.iter().all(|value| *value < 0) {
        return Ok(());
    }
    let expected = [
        board_id,
        i64::from(bundle_offset[0]),
        i64::from(bundle_offset[1]),
    ];
    if offset != expected {
        return Err(invalid_input(format!(
            "static bundle requires automatic placement or offset {expected:?}, got {offset:?}"
        )));
    }
    Ok(())
}

fn select_dynamic_task_id(
    tasks: &BTreeMap<u32, ActiveTask>,
    preferred_task_id: Option<u32>,
) -> Result<u32> {
    let occupied = tasks.keys().copied().collect::<BTreeSet<_>>();
    select_free_task_id(&occupied, preferred_task_id)
}

fn select_free_task_id(occupied: &BTreeSet<u32>, preferred_task_id: Option<u32>) -> Result<u32> {
    if let Some(preferred) = preferred_task_id {
        if !(1..=0x1fff).contains(&preferred) {
            return Err(invalid_input(format!(
                "preferred task ID {preferred} is outside 1..=8191"
            )));
        }
        if !occupied.contains(&preferred) {
            return Ok(preferred);
        }
    }
    (1..=0x1fff)
        .find(|task_id| !occupied.contains(task_id))
        .ok_or_else(|| invalid_input("all 8191 single-board task IDs are active"))
}

fn reserve_dynamic_allocation(
    ledger: &mut CoreLedger,
    task_id: u32,
    footprint: &ModelFootprint,
    request: DynamicPlacementRequest,
) -> Result<Allocation> {
    let DynamicPlacementRequest {
        requested_offset,
        board_id,
        fixed_offset,
        input_edge,
        policy,
    } = request;
    if requested_offset.iter().all(|value| *value < 0) {
        return match fixed_offset {
            Some(offset) => ledger.reserve_explicit_at_boundary(
                task_id,
                footprint,
                offset,
                input_edge.placement_boundary(),
            ),
            None => ledger.allocate_at_boundary(
                task_id,
                footprint,
                policy,
                input_edge.placement_boundary(),
            ),
        };
    }
    if requested_offset.iter().any(|value| *value < 0) {
        return Err(invalid_input(format!(
            "dynamic offset must be all-negative or [board,x,y], got {requested_offset:?}"
        )));
    }
    if requested_offset[0] != board_id {
        return Err(invalid_input(format!(
            "single-board recipe owns board {board_id}, requested {}",
            requested_offset[0]
        )));
    }
    let offset = [
        u8::try_from(requested_offset[1])
            .map_err(|_| invalid_input("requested X offset is outside 0..=255"))?,
        u8::try_from(requested_offset[2])
            .map_err(|_| invalid_input("requested Y offset is outside 0..=255"))?,
    ];
    if fixed_offset.is_some_and(|fixed| fixed != offset) {
        return Err(invalid_input(format!(
            "recipe is pinned to offset {fixed_offset:?}, requested {offset:?}"
        )));
    }
    ledger.reserve_explicit_at_boundary(task_id, footprint, offset, input_edge.placement_boundary())
}

fn validate_global_map(
    input_ids: &BTreeSet<u64>,
    output_ids: &BTreeSet<u64>,
    original_to_condensed: BTreeMap<u64, u64>,
) -> Result<(BTreeMap<u64, u64>, BTreeMap<u64, u64>)> {
    if original_to_condensed.is_empty() {
        return Ok((BTreeMap::new(), BTreeMap::new()));
    }
    let mut condensed_to_original = BTreeMap::new();
    for (original, condensed) in &original_to_condensed {
        if let Some(previous) = condensed_to_original.insert(*condensed, *original) {
            return Err(invalid_input(format!(
                "condensed global ID {condensed} maps from both {previous} and {original}"
            )));
        }
    }
    for required in input_ids.iter().chain(output_ids) {
        if !original_to_condensed.contains_key(required) {
            return Err(invalid_input(format!(
                "RuntimeOS global neuron map is missing bundle ID {required}"
            )));
        }
    }
    Ok((original_to_condensed, condensed_to_original))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    use darwin_node::protocol::{encode_message, CmdType, CommonBody, DmaUnit, Message, Payload};
    use darwin_node::reply::{command_expects_reply, NODE_REPLY_PORT_END};

    use crate::journal::load_task_journal;
    use crate::output::TICK_MARKER;

    #[test]
    fn execution_admission_status_is_fail_closed_and_exact_when_bound() {
        assert_eq!(
            execution_admission_status(None),
            ExecutionAdmissionStatus {
                execution_mode: "board_global_serial",
                compatibility_profile: None,
                compatibility_reason: "default_serial",
            }
        );
        let admission = RecipeExecutionAdmission {
            requested_mode: crate::recipe::RecipeExecutionMode::TickDomainLockstep,
            effective_mode: crate::recipe::RecipeExecutionMode::TickDomainLockstep,
            profile_id: Some("h1-fanout-v1".to_string()),
            reason: crate::recipe::RecipeAdmissionReason::ExactHashBinding,
        };
        assert_eq!(
            execution_admission_status(Some(&admission)),
            ExecutionAdmissionStatus {
                execution_mode: "tick_domain_lockstep",
                compatibility_profile: Some("h1-fanout-v1"),
                compatibility_reason: "exact_hash_binding",
            }
        );
    }

    #[test]
    fn unverified_parallel_spike_requires_second_explicit_acknowledgement() {
        assert_eq!(admitted_inference_batch(1, None), 1);
        assert_eq!(admitted_inference_batch(4, None), 1);
        assert_eq!(admitted_inference_batch(4, Some("true")), 1);
        assert_eq!(
            admitted_inference_batch(4, Some(UNVERIFIED_PARALLEL_SPK_ACK)),
            4
        );
    }

    struct FakeTransport {
        requests: Arc<Mutex<Vec<Vec<u8>>>>,
        batches: Option<Arc<Mutex<Vec<Vec<CmdType>>>>>,
        spike_delay: Duration,
        fail_command: Option<CmdType>,
        fail_deploy_number: Option<usize>,
        deploy_count: usize,
    }

    impl NodeTransport for FakeTransport {
        fn transact(&mut self, request_wire: &[u8]) -> Result<Option<Vec<u8>>> {
            self.requests.lock().unwrap().push(request_wire.to_vec());
            let request = Message::parse(request_wire)?;
            if request.header.cmd_type == CmdType::Deploy {
                self.deploy_count += 1;
                if self.fail_deploy_number == Some(self.deploy_count) {
                    return Err(invalid_input(format!(
                        "injected Deploy #{} transport failure",
                        self.deploy_count
                    )));
                }
            }
            if self.fail_command == Some(request.header.cmd_type) {
                return Err(invalid_input(format!(
                    "injected {:?} transport failure",
                    request.header.cmd_type
                )));
            }
            if !command_expects_reply(request.header.cmd_type) {
                return Ok(None);
            }
            let mut units = Vec::new();
            if request.header.cmd_type == CmdType::Spk {
                thread::sleep(self.spike_delay);
                let Payload::Spike(spike) = request.payload()? else {
                    return Err(invalid_data("SPK request has a non-spike payload"));
                };
                let mut flits = Vec::new();
                for tick in 0..spike.ticks.len() {
                    flits.push(TICK_MARKER);
                    if tick == 1 {
                        flits.extend_from_slice(&[0xa000_2002, 0x4000_0000]);
                    }
                }
                flits.push(NODE_REPLY_PORT_END);
                units.push(DmaUnit::new(2, flits));
            }
            let reply_type = if request.header.cmd_type == CmdType::NodeReset {
                CmdType::NodeReset
            } else {
                CmdType::NodeReply
            };
            Ok(Some(encode_message(
                reply_type,
                &request.header.request_ids,
                0,
                request.header.board_node_id,
                &CommonBody::new(units).encode(),
            )))
        }

        fn transact_many(&mut self, request_wires: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
            if let Some(batches) = &self.batches {
                let commands = request_wires
                    .iter()
                    .map(|wire| Ok(Message::parse(wire)?.header.cmd_type))
                    .collect::<Result<Vec<_>>>()?;
                batches.lock().unwrap().push(commands);
            }
            request_wires
                .iter()
                .map(|wire| self.transact(wire))
                .collect()
        }
    }

    fn controlled_bundle() -> Bundle {
        crate::test_support::controlled_bundle()
    }

    fn global_map() -> BTreeMap<u64, u64> {
        let mut map = (0..=1024).map(|id| (id, id)).collect::<BTreeMap<_, _>>();
        map.insert(4097, 1025);
        map
    }

    fn create_spec(model_path: &Path) -> TaskCreateSpec {
        create_spec_at(model_path, [0, 4, 1])
    }

    fn create_spec_at(model_path: &Path, offset: [i64; 3]) -> TaskCreateSpec {
        TaskCreateSpec {
            app_id: None,
            model_path: model_path.display().to_string(),
            offset,
            tick_len_ms: 1,
            global_neuron_id_map: global_map(),
        }
    }

    fn task_journal_path(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "darwin-managed-task-{label}-{}-{}.json",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn test_directory(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "darwin-task-service-{label}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn copy_test_tree(source: &Path, destination: &Path) {
        fs::create_dir(destination).unwrap();
        for entry in fs::read_dir(source).unwrap() {
            let entry = entry.unwrap();
            let source_path = entry.path();
            let destination_path = destination.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy_test_tree(&source_path, &destination_path);
            } else {
                fs::copy(source_path, destination_path).unwrap();
            }
        }
    }

    fn create_registry_candidate(root: &Path, model_path: &Path) {
        let bundles_root = root.join("bundles");
        fs::create_dir_all(&bundles_root).unwrap();
        let fixture = controlled_bundle();
        copy_test_tree(fixture.root(), &bundles_root.join("fanout"));
        fs::write(
            root.join("registry.json"),
            serde_json::to_vec_pretty(&json!({
                "format_version": 1,
                "board_id": 0,
                "models": [{
                    "model_path": model_path,
                    "bundle": "bundles/fanout",
                }],
            }))
            .unwrap(),
        )
        .unwrap();
    }

    fn remove_task_journal(path: &Path) {
        for path in [path.to_path_buf(), path.with_extension("lock")] {
            match fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => panic!("remove managed task journal: {error}"),
            }
        }
    }

    fn fake_transport(
        requests: Arc<Mutex<Vec<Vec<u8>>>>,
        fail_command: Option<CmdType>,
    ) -> FakeTransport {
        FakeTransport {
            requests,
            batches: None,
            spike_delay: Duration::ZERO,
            fail_command,
            fail_deploy_number: None,
            deploy_count: 0,
        }
    }

    fn synthetic_relocated_bundle(task_id: u32, offset: [i32; 2]) -> Bundle {
        let source = controlled_bundle();
        let root = test_directory("synthetic-relocated-bundle");
        copy_test_tree(source.root(), &root);
        rewrite_test_command_task_ids(&root.join("commands"), task_id);

        let mut manifest = source.manifest;
        let width = manifest.region_max[0] - manifest.region_min[0];
        let height = manifest.region_max[1] - manifest.region_min[1];
        manifest.task_id = task_id;
        manifest.offset = offset;
        manifest.region_min = offset;
        manifest.region_max = [offset[0] + width, offset[1] + height];
        manifest.input_source_coordinate = offset[1] - 1;
        fs::write(
            root.join("bundle.json"),
            serde_json::to_vec_pretty(&manifest).unwrap(),
        )
        .unwrap();
        Bundle::load(root).unwrap()
    }

    fn rewrite_test_command_task_ids(directory: &Path, task_id: u32) {
        for entry in fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                rewrite_test_command_task_ids(&entry.path(), task_id);
                continue;
            }
            let path = entry.path();
            let wire = fs::read(&path).unwrap();
            let message = Message::parse(&wire).unwrap();
            if message.header.cmd_type == CmdType::NodeReset {
                continue;
            }
            let request_ids = message
                .header
                .request_ids
                .iter()
                .map(|request_id| (request_id & !(0x1fff_u64 << 50)) | (u64::from(task_id) << 50))
                .collect::<Vec<_>>();
            let body = if message.header.cmd_type == CmdType::Destroy {
                task_id.to_le_bytes().to_vec()
            } else {
                message.body.to_vec()
            };
            fs::write(
                path,
                encode_message(
                    message.header.cmd_type,
                    &request_ids,
                    message.header.error_code,
                    message.header.board_node_id,
                    &body,
                ),
            )
            .unwrap();
        }
    }

    fn variant_options() -> DpkBuildOptions {
        let bundle = controlled_bundle();
        let mut dma_port = [0_u8; 8];
        dma_port[usize::try_from(bundle.manifest.input_dma_port).unwrap()] = 1;
        DpkBuildOptions {
            name: bundle.manifest.name,
            task_id: bundle.manifest.task_id,
            board_node_id: bundle.manifest.board_node_id,
            offset: bundle.manifest.offset,
            input_edge: bundle.manifest.input_edge,
            input_source_coordinate: bundle.manifest.input_source_coordinate,
            input_dma_port: bundle.manifest.input_dma_port,
            tick_count: bundle.manifest.tick_count,
            drain_ticks: bundle.manifest.drain_ticks,
            control_input_id: bundle.manifest.control_input_id,
            verification_input_id: bundle.manifest.verification.input_id,
            default_spike_type: bundle.manifest.default_spike_type,
            tick_len_ms: 1,
            sync_target: darwin_node::protocol::NodeSyncTarget {
                sync_ip_addr: 0x0100_007f,
                sync_port: 6000,
                board_id: 0,
                node_id: 0,
                dma_port,
            },
        }
    }

    #[test]
    fn runtimeos_task_lifecycle_is_async_and_translates_global_ids() {
        let bundle = controlled_bundle();
        let model_path =
            PathBuf::from("/tmp/darwin-cluster-dpk-inspect-20260731/config/fanout_f32_local");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let fake_requests = Arc::clone(&requests);
        let mut service =
            SingleBoardTaskService::spawn(bundle, SingleBoardConfig::new(&model_path), move || {
                Ok(FakeTransport {
                    requests: fake_requests,
                    batches: None,
                    spike_delay: Duration::from_millis(200),
                    fail_command: None,
                    fail_deploy_number: None,
                    deploy_count: 0,
                })
            })
            .unwrap();

        assert_eq!(service.resource_stats().used_cores, 0);
        assert_eq!(service.create(create_spec(&model_path)).unwrap(), 1);
        assert_eq!(service.resource_stats().used_cores, 13 * 9);
        service.core_reset(1).unwrap();
        service.core_state_write(1).unwrap();

        let mut ticks = vec![Vec::new(); 10];
        ticks[0] = vec![0, 1024];
        let started = Instant::now();
        let spk_id = service.input_spikes(1, ticks).unwrap();
        assert!(started.elapsed() < Duration::from_millis(100));

        let output = service.output_spikes(1, spk_id).unwrap();
        assert_eq!(output.len(), 10);
        assert_eq!(output[1], [1025]);
        assert!(service.output_spikes(1, spk_id).is_err());
        service.set_tick_len(1, 3).unwrap();
        service.release(1).unwrap();
        assert_eq!(service.resource_stats().used_cores, 0);

        assert_eq!(service.create(create_spec(&model_path)).unwrap(), 1);
        service.release(1).unwrap();
        assert_eq!(service.resource_stats().used_cores, 0);

        let requests = requests.lock().unwrap();
        let tick_flits = requests
            .iter()
            .filter_map(|wire| {
                let message = Message::parse(wire).unwrap();
                if message.header.cmd_type != CmdType::SetTickLen {
                    return None;
                }
                let darwin_node::protocol::Payload::Common(common) = message.payload().unwrap()
                else {
                    panic!("SetTickLen must have common payload");
                };
                Some(common.units[0].flits[0])
            })
            .collect::<Vec<_>>();
        assert_eq!(tick_flits, [0xe000_c34f, 0xe002_49ef, 0xe000_c34f]);
    }

    #[test]
    fn rejects_a_static_offset_or_incomplete_condensed_map() {
        let bundle = controlled_bundle();
        let model_path = PathBuf::from("/models/fanout");
        let mut service =
            SingleBoardTaskService::spawn(bundle, SingleBoardConfig::new(&model_path), || {
                Ok(FakeTransport {
                    requests: Arc::new(Mutex::new(Vec::new())),
                    batches: None,
                    spike_delay: Duration::ZERO,
                    fail_command: None,
                    fail_deploy_number: None,
                    deploy_count: 0,
                })
            })
            .unwrap();

        let mut wrong_offset = create_spec(&model_path);
        wrong_offset.offset = [0, 5, 1];
        assert!(service.create(wrong_offset).is_err());

        let mut incomplete = create_spec(&model_path);
        incomplete.global_neuron_id_map.remove(&4097);
        assert!(service.create(incomplete).is_err());
    }

    #[test]
    fn successive_spike_requests_preserve_state_until_explicit_reset() {
        let bundle = controlled_bundle();
        let model_path = PathBuf::from("/models/fanout-persistent");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let fake_requests = Arc::clone(&requests);
        let mut service =
            SingleBoardTaskService::spawn(bundle, SingleBoardConfig::new(&model_path), move || {
                Ok(FakeTransport {
                    requests: fake_requests,
                    batches: None,
                    spike_delay: Duration::ZERO,
                    fail_command: None,
                    fail_deploy_number: None,
                    deploy_count: 0,
                })
            })
            .unwrap();

        service.create(create_spec(&model_path)).unwrap();
        service.core_reset(1).unwrap();
        service.core_state_write(1).unwrap();
        for tick_count in [1, 10, 6] {
            let spk_id = service.input_spikes(1, vec![vec![0]; tick_count]).unwrap();
            assert_eq!(service.output_spikes(1, spk_id).unwrap().len(), tick_count);
        }
        service.release(1).unwrap();

        let requests = requests.lock().unwrap();
        let command_types = requests
            .iter()
            .map(|wire| Message::parse(wire).unwrap().header.cmd_type)
            .collect::<Vec<_>>();
        let spike_tick_counts = requests
            .iter()
            .filter_map(|wire| {
                let message = Message::parse(wire).unwrap();
                if message.header.cmd_type != CmdType::Spk {
                    return None;
                }
                let Payload::Spike(spike) = message.payload().unwrap() else {
                    panic!("expected spike payload");
                };
                Some(spike.ticks.len())
            })
            .collect::<Vec<_>>();
        assert_eq!(spike_tick_counts, [1, 10, 6]);
        assert_eq!(
            command_types
                .iter()
                .filter(|command| **command == CmdType::Reset)
                .count(),
            1
        );
        assert_eq!(
            command_types
                .iter()
                .filter(|command| **command == CmdType::Spk)
                .count(),
            3
        );
        assert_eq!(
            command_types
                .iter()
                .filter(|command| **command == CmdType::Read)
                .count(),
            3
        );
        assert_eq!(
            command_types
                .iter()
                .filter(|command| **command == CmdType::Write)
                .count(),
            2
        );
    }

    #[test]
    fn two_resident_tasks_share_one_node_reset_and_keep_results_isolated() {
        let model_a = PathBuf::from("/models/fanout-a");
        let model_b = PathBuf::from("/models/fanout-b");
        let relocated = synthetic_relocated_bundle(2, [4, 14]);
        let relocated_root = relocated.root().to_path_buf();
        let registry = BundleRegistry::from_bundles(
            0,
            vec![
                (model_a.clone(), controlled_bundle()),
                (model_b.clone(), relocated),
            ],
        )
        .unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let fake_requests = Arc::clone(&requests);
        let mut service = SingleBoardTaskService::spawn_registry(registry, move || {
            Ok(FakeTransport {
                requests: fake_requests,
                batches: None,
                spike_delay: Duration::ZERO,
                fail_command: None,
                fail_deploy_number: None,
                deploy_count: 0,
            })
        })
        .unwrap();

        assert_eq!(service.registered_model_count(), 2);
        assert_eq!(service.create(create_spec(&model_a)).unwrap(), 1);
        assert_eq!(
            service
                .create(create_spec_at(&model_b, [0, 4, 14]))
                .unwrap(),
            2
        );
        assert_eq!(service.active_task_ids().collect::<Vec<_>>(), [1, 2]);
        assert_eq!(service.resource_stats().task_count, 2);
        assert_eq!(service.resource_stats().used_cores, 2 * 13 * 9);
        let cluster_status = service.resource_status(8, 0).unwrap();
        assert_eq!(cluster_status["ret_ctx"]["task_num_total"], 2);
        assert_eq!(
            cluster_status["ret_ctx"]["task_list"][0]["task_used_core_num"],
            13 * 9
        );
        let board_status = service.resource_status(9, 0).unwrap();
        let core_states = board_status["ret_ctx"]["node_list"][0]["core_list"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|row| row.as_array().unwrap())
            .map(Value::as_u64)
            .collect::<Option<Vec<_>>>()
            .unwrap();
        assert_eq!(core_states.iter().filter(|state| **state == 2).count(), 234);
        assert_eq!(core_states.iter().filter(|state| **state == 7).count(), 1);
        assert!(service.resource_status(7, 0).is_err());
        assert!(service.resource_status(9, 1).is_err());

        for task_id in [1, 2] {
            service.core_reset(task_id).unwrap();
            service.core_state_write(task_id).unwrap();
        }
        let spk_a = service.input_spikes(1, vec![vec![0]; 8]).unwrap();
        let spk_b = service.input_spikes(2, vec![vec![0]; 8]).unwrap();
        assert_eq!((spk_a, spk_b), (1, 1));
        assert_eq!(service.output_spikes(1, spk_a).unwrap()[1], [1025]);
        assert_eq!(service.output_spikes(2, spk_b).unwrap()[1], [1025]);

        service.release(1).unwrap();
        assert_eq!(service.active_task_ids().collect::<Vec<_>>(), [2]);
        let spk_b2 = service.input_spikes(2, vec![vec![1]; 8]).unwrap();
        assert_eq!(service.output_spikes(2, spk_b2).unwrap()[1], [1025]);
        service.release(2).unwrap();
        assert_eq!(service.resource_stats().used_cores, 0);

        let command_types = requests
            .lock()
            .unwrap()
            .iter()
            .map(|wire| Message::parse(wire).unwrap().header.cmd_type)
            .collect::<Vec<_>>();
        assert_eq!(
            command_types
                .iter()
                .filter(|command| **command == CmdType::NodeReset)
                .count(),
            1
        );
        assert_eq!(
            command_types
                .iter()
                .filter(|command| **command == CmdType::Deploy)
                .count(),
            4
        );
        assert_eq!(
            command_types
                .iter()
                .filter(|command| **command == CmdType::Spk)
                .count(),
            3
        );
        assert_eq!(
            command_types
                .iter()
                .filter(|command| **command == CmdType::Destroy)
                .count(),
            2
        );
        drop(service);
        fs::remove_dir_all(relocated_root).unwrap();
    }

    #[test]
    fn task_create_many_deploys_cross_task_part_waves() {
        let model_a = PathBuf::from("/models/batch-a");
        let model_b = PathBuf::from("/models/batch-b");
        let relocated = synthetic_relocated_bundle(2, [4, 14]);
        let relocated_root = relocated.root().to_path_buf();
        let registry = BundleRegistry::from_bundles(
            0,
            vec![
                (model_a.clone(), controlled_bundle()),
                (model_b.clone(), relocated),
            ],
        )
        .unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let batches = Arc::new(Mutex::new(Vec::new()));
        let fake_requests = Arc::clone(&requests);
        let fake_batches = Arc::clone(&batches);
        let mut service = SingleBoardTaskService::spawn_registry(registry, move || {
            Ok(FakeTransport {
                requests: fake_requests,
                batches: Some(fake_batches),
                spike_delay: Duration::ZERO,
                fail_command: None,
                fail_deploy_number: None,
                deploy_count: 0,
            })
        })
        .unwrap();

        assert_eq!(
            service
                .create_many(vec![
                    create_spec(&model_a),
                    create_spec_at(&model_b, [0, 4, 14]),
                ])
                .unwrap(),
            [1, 2]
        );
        assert_eq!(service.active_task_ids().collect::<Vec<_>>(), [1, 2]);
        assert_eq!(
            *batches.lock().unwrap(),
            vec![
                vec![CmdType::Deploy, CmdType::Deploy],
                vec![CmdType::Deploy, CmdType::Deploy],
                vec![CmdType::SetTickLen, CmdType::SetTickLen],
            ]
        );
        let request_types = requests
            .lock()
            .unwrap()
            .iter()
            .map(|wire| Message::parse(wire).unwrap().header.cmd_type)
            .collect::<Vec<_>>();
        assert_eq!(request_types[0], CmdType::NodeReset);
        assert_eq!(
            request_types
                .iter()
                .filter(|command| **command == CmdType::Deploy)
                .count(),
            4
        );

        service.release(1).unwrap();
        service.release(2).unwrap();
        drop(service);
        fs::remove_dir_all(relocated_root).unwrap();
    }

    #[test]
    fn managed_task_create_many_fences_the_whole_batch_after_partial_dma_failure() {
        let model_a = PathBuf::from("/models/batch-failure-a");
        let model_b = PathBuf::from("/models/batch-failure-b");
        let relocated = synthetic_relocated_bundle(2, [4, 14]);
        let relocated_root = relocated.root().to_path_buf();
        let registry = BundleRegistry::from_bundles(
            0,
            vec![
                (model_a.clone(), controlled_bundle()),
                (model_b.clone(), relocated),
            ],
        )
        .unwrap();
        let journal_path = task_journal_path("batch-deploy-failure");
        let mut service = SingleBoardTaskService::spawn_registry_managed(
            registry,
            &journal_path,
            JournalRecoveryPolicy::Refuse,
            || {
                Ok(FakeTransport {
                    requests: Arc::new(Mutex::new(Vec::new())),
                    batches: None,
                    spike_delay: Duration::ZERO,
                    fail_command: None,
                    fail_deploy_number: Some(2),
                    deploy_count: 0,
                })
            },
        )
        .unwrap();

        let error = service
            .create_many(vec![
                create_spec(&model_a),
                create_spec_at(&model_b, [0, 4, 14]),
            ])
            .unwrap_err();
        assert!(error.to_string().contains("injected Deploy #2"));
        assert!(service.active_task_ids().next().is_none());
        assert_eq!(service.resource_stats().task_count, 2);
        assert!(service.create(create_spec(&model_a)).is_err());
        let journal = load_task_journal(&journal_path).unwrap();
        assert_eq!(journal.generation, 1);
        assert_eq!(journal.tasks.len(), 2);
        assert!(journal
            .tasks
            .iter()
            .all(|task| task.phase == TaskJournalPhase::Deploying));

        drop(service);
        remove_task_journal(&journal_path);
        fs::remove_dir_all(relocated_root).unwrap();
    }

    #[test]
    fn unmanaged_task_create_many_rolls_back_allocations_and_resets_before_retry() {
        let model_a = PathBuf::from("/models/batch-retry-a");
        let model_b = PathBuf::from("/models/batch-retry-b");
        let relocated = synthetic_relocated_bundle(2, [4, 14]);
        let relocated_root = relocated.root().to_path_buf();
        let registry = BundleRegistry::from_bundles(
            0,
            vec![
                (model_a.clone(), controlled_bundle()),
                (model_b.clone(), relocated),
            ],
        )
        .unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let fake_requests = Arc::clone(&requests);
        let mut service = SingleBoardTaskService::spawn_registry(registry, move || {
            Ok(FakeTransport {
                requests: fake_requests,
                batches: None,
                spike_delay: Duration::ZERO,
                fail_command: None,
                fail_deploy_number: Some(2),
                deploy_count: 0,
            })
        })
        .unwrap();
        let specs = || vec![create_spec(&model_a), create_spec_at(&model_b, [0, 4, 14])];

        assert!(service.create_many(specs()).is_err());
        assert_eq!(service.resource_stats().task_count, 0);
        assert_eq!(service.resource_stats().used_cores, 0);
        assert_eq!(service.create_many(specs()).unwrap(), [1, 2]);
        assert_eq!(service.active_task_ids().collect::<Vec<_>>(), [1, 2]);
        service.release(1).unwrap();
        service.release(2).unwrap();

        let node_reset_count = requests
            .lock()
            .unwrap()
            .iter()
            .filter(|wire| Message::parse(wire).unwrap().header.cmd_type == CmdType::NodeReset)
            .count();
        assert_eq!(node_reset_count, 2);
        drop(service);
        fs::remove_dir_all(relocated_root).unwrap();
    }

    #[test]
    fn multi_task_inference_pipelines_spike_and_read_batches() {
        let relocated = synthetic_relocated_bundle(2, [4, 14]);
        let relocated_root = relocated.root().to_path_buf();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let batches = Arc::new(Mutex::new(Vec::new()));
        let shared = SharedTransport {
            transport: Arc::new(Mutex::new(FakeTransport {
                requests,
                batches: Some(Arc::clone(&batches)),
                spike_delay: Duration::ZERO,
                fail_command: None,
                fail_deploy_number: None,
                deploy_count: 0,
            })),
        };
        let mut first = ClusterRuntime::new(controlled_bundle(), shared.clone());
        first.deploy_with_tick_len(1).unwrap();
        let mut second = ClusterRuntime::new(relocated, shared);
        second.deploy_on_initialized_node(1).unwrap();
        assert_eq!(
            *batches.lock().unwrap(),
            vec![
                vec![CmdType::Deploy, CmdType::Deploy],
                vec![CmdType::Deploy, CmdType::Deploy],
            ]
        );
        batches.lock().unwrap().clear();

        let mut runtimes = BTreeMap::from([(1, first), (2, second)]);
        let mut outputs = BTreeMap::new();
        let queued_at = Instant::now();
        run_inference_batch(
            &mut runtimes,
            &mut outputs,
            None,
            vec![
                QueuedInference {
                    task_id: 1,
                    spk_id: 1,
                    ticks: vec![vec![0]; 8],
                    queued_at,
                },
                QueuedInference {
                    task_id: 2,
                    spk_id: 1,
                    ticks: vec![vec![0]; 8],
                    queued_at,
                },
            ],
        );

        assert_eq!(outputs[&(1, 1)].as_ref().unwrap()[1], [4097]);
        assert_eq!(outputs[&(2, 1)].as_ref().unwrap()[1], [4097]);
        assert_eq!(
            *batches.lock().unwrap(),
            vec![
                vec![CmdType::Spk, CmdType::Spk],
                vec![CmdType::Read, CmdType::Read],
            ]
        );
        drop(runtimes);
        fs::remove_dir_all(relocated_root).unwrap();
    }

    #[test]
    fn versioned_registry_switch_keeps_old_task_pinned_until_release() {
        let root = test_directory("version-switch");
        let candidate_v1 = root.join("candidate-v1");
        let candidate_v2 = root.join("candidate-v2");
        let catalog_root = root.join("catalog");
        let journal_path = root.join("task-journal.json");
        let model_v1 = PathBuf::from("/models/catalog-v1");
        let model_v2 = PathBuf::from("/models/catalog-v2");
        fs::create_dir_all(&candidate_v1).unwrap();
        fs::create_dir_all(&candidate_v2).unwrap();
        create_registry_candidate(&candidate_v1, &model_v1);
        create_registry_candidate(&candidate_v2, &model_v2);
        drop(RegistryCatalog::create_from_candidate(&catalog_root, "v1", &candidate_v1).unwrap());

        let requests = Arc::new(Mutex::new(Vec::new()));
        let fake_requests = Arc::clone(&requests);
        let mut service = SingleBoardTaskService::spawn_versioned_registry_managed(
            &catalog_root,
            &journal_path,
            JournalRecoveryPolicy::Refuse,
            move || Ok(fake_transport(fake_requests, None)),
        )
        .unwrap();
        assert_eq!(
            service.registry_catalog_status().unwrap()["active_version"],
            "v1"
        );

        assert_eq!(service.create(create_spec(&model_v1)).unwrap(), 1);
        let journal = load_task_journal(&journal_path).unwrap();
        assert_eq!(journal.tasks[0].registry_version.as_deref(), Some("v1"));
        assert_eq!(
            journal.tasks[0].artifact_sha256.as_deref().unwrap().len(),
            64
        );
        let v1_digest = journal.tasks[0].artifact_sha256.clone().unwrap();

        let published = service
            .registry_catalog_install("v2", &candidate_v2, true)
            .unwrap();
        assert_eq!(published["active_version"], "v2");
        assert_eq!(service.task_id(), 1);
        let status = service.registry_catalog_status().unwrap();
        assert_eq!(status["versions"][0]["version"], "v1");
        assert_eq!(status["versions"][0]["referenced_task_ids"], json!([1]));
        assert_eq!(status["versions"][1]["version"], "v2");
        assert_eq!(
            service.resource_status(8, 0).unwrap()["ret_ctx"]["task_list"][0]["registry_version"],
            "v1"
        );
        assert!(service.create(create_spec(&model_v1)).is_err());
        assert!(service.create(create_spec(&model_v2)).is_err());
        let uninstall_error = service.registry_catalog_uninstall("v1").unwrap_err();
        assert!(uninstall_error.to_string().contains("tasks {1}"));

        service.release(1).unwrap();
        let removed = service.registry_catalog_uninstall("v1").unwrap();
        assert_eq!(removed["cleanup_error"], Value::Null);
        assert!(!catalog_root.join("versions/v1").exists());

        assert_eq!(service.create(create_spec(&model_v2)).unwrap(), 1);
        let journal = load_task_journal(&journal_path).unwrap();
        assert_eq!(journal.tasks[0].registry_version.as_deref(), Some("v2"));
        assert_ne!(
            journal.tasks[0].artifact_sha256.as_deref(),
            Some(v1_digest.as_str())
        );
        service.core_reset(1).unwrap();
        service.core_state_write(1).unwrap();
        let spk_id = service.input_spikes(1, vec![vec![0]; 8]).unwrap();
        assert_eq!(service.output_spikes(1, spk_id).unwrap()[1], [1025]);
        service.release(1).unwrap();
        let final_status = service.registry_catalog_status().unwrap();
        assert_eq!(final_status["active_version"], "v2");
        assert_eq!(final_status["versions"].as_array().unwrap().len(), 1);
        assert_eq!(
            final_status["versions"][0]["referenced_task_ids"],
            json!([])
        );
        drop(service);

        let reopened = RegistryCatalog::open(&catalog_root).unwrap();
        assert_eq!(reopened.active_version(), "v2");
        assert_eq!(reopened.document().versions.len(), 1);
        drop(reopened);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn ambiguous_second_deploy_freezes_execution_until_resident_tasks_are_released() {
        let model_a = PathBuf::from("/models/recovery-a");
        let model_b = PathBuf::from("/models/recovery-b");
        let relocated = synthetic_relocated_bundle(2, [4, 14]);
        let relocated_root = relocated.root().to_path_buf();
        let registry = BundleRegistry::from_bundles(
            0,
            vec![
                (model_a.clone(), controlled_bundle()),
                (model_b.clone(), relocated),
            ],
        )
        .unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let fake_requests = Arc::clone(&requests);
        let mut service = SingleBoardTaskService::spawn_registry(registry, move || {
            Ok(FakeTransport {
                requests: fake_requests,
                batches: None,
                spike_delay: Duration::ZERO,
                fail_command: None,
                fail_deploy_number: Some(3),
                deploy_count: 0,
            })
        })
        .unwrap();

        service.create(create_spec(&model_a)).unwrap();
        assert!(service
            .create(create_spec_at(&model_b, [0, 4, 14]))
            .is_err());
        assert_eq!(service.active_task_ids().collect::<Vec<_>>(), [1]);
        assert_eq!(service.resource_stats().task_count, 1);
        assert!(service.core_reset(1).is_err());

        service.release(1).unwrap();
        assert_eq!(service.resource_stats().used_cores, 0);
        assert_eq!(
            service
                .create(create_spec_at(&model_b, [0, 4, 14]))
                .unwrap(),
            2
        );
        service.release(2).unwrap();

        let node_reset_count = requests
            .lock()
            .unwrap()
            .iter()
            .filter(|wire| Message::parse(wire).unwrap().header.cmd_type == CmdType::NodeReset)
            .count();
        assert_eq!(node_reset_count, 2);
        drop(service);
        fs::remove_dir_all(relocated_root).unwrap();
    }

    #[test]
    fn deploy_failure_rolls_back_the_core_ledger() {
        let bundle = controlled_bundle();
        let model_path = PathBuf::from("/models/fanout-failing");
        let mut service =
            SingleBoardTaskService::spawn(bundle, SingleBoardConfig::new(&model_path), || {
                Ok(FakeTransport {
                    requests: Arc::new(Mutex::new(Vec::new())),
                    batches: None,
                    spike_delay: Duration::ZERO,
                    fail_command: Some(CmdType::Deploy),
                    fail_deploy_number: None,
                    deploy_count: 0,
                })
            })
            .unwrap();

        assert!(service.create(create_spec(&model_path)).is_err());
        assert_eq!(service.resource_stats().used_cores, 0);
        assert_eq!(service.resource_stats().task_count, 0);
        assert!(service.create(create_spec(&model_path)).is_err());
        assert_eq!(service.resource_stats().used_cores, 0);
    }

    #[test]
    fn managed_lifecycle_commits_active_then_removes_the_journal_record() {
        let model_path = PathBuf::from("/models/managed-lifecycle");
        let journal_path = task_journal_path("lifecycle");
        let bundle = controlled_bundle();
        let expected_identity = bundle.deployment_identity().unwrap();
        let registry = BundleRegistry::single(0, model_path.clone(), bundle).unwrap();
        let mut service = SingleBoardTaskService::spawn_registry_managed(
            registry,
            &journal_path,
            JournalRecoveryPolicy::Refuse,
            || Ok(fake_transport(Arc::new(Mutex::new(Vec::new())), None)),
        )
        .unwrap();

        assert!(!load_task_journal(&journal_path)
            .unwrap()
            .requires_recovery());
        service.create(create_spec(&model_path)).unwrap();
        let active = load_task_journal(&journal_path).unwrap();
        assert_eq!(active.tasks.len(), 1);
        assert_eq!(active.tasks[0].phase, TaskJournalPhase::Active);
        assert_eq!(
            active.tasks[0].deployment_sha256.as_deref(),
            Some(expected_identity.sha256.as_str())
        );
        assert_eq!(
            active.tasks[0].deploy_commands,
            Some(expected_identity.deploy_commands)
        );
        assert_eq!(
            service.resource_status(8, 0).unwrap()["ret_ctx"]["task_list"][0]["journal_phase"],
            "active"
        );
        assert_eq!(
            service.resource_status(8, 0).unwrap()["ret_ctx"]["task_list"][0]["deployment_sha256"],
            expected_identity.sha256
        );

        service.release(1).unwrap();
        assert!(!load_task_journal(&journal_path)
            .unwrap()
            .requires_recovery());
        drop(service);
        remove_task_journal(&journal_path);
    }

    #[test]
    fn dirty_journal_refuses_restart_until_an_explicit_node_reset() {
        let model_path = PathBuf::from("/models/managed-restart");
        let journal_path = task_journal_path("restart");
        let first_registry =
            BundleRegistry::single(0, model_path.clone(), controlled_bundle()).unwrap();
        let mut first = SingleBoardTaskService::spawn_registry_managed(
            first_registry,
            &journal_path,
            JournalRecoveryPolicy::Refuse,
            || Ok(fake_transport(Arc::new(Mutex::new(Vec::new())), None)),
        )
        .unwrap();
        first.create(create_spec(&model_path)).unwrap();
        drop(first);
        assert_eq!(
            load_task_journal(&journal_path).unwrap().tasks[0].phase,
            TaskJournalPhase::Active
        );

        let factory_calls = Arc::new(Mutex::new(0_usize));
        let observed_calls = Arc::clone(&factory_calls);
        let refused = SingleBoardTaskService::spawn_registry_managed(
            BundleRegistry::single(0, model_path.clone(), controlled_bundle()).unwrap(),
            &journal_path,
            JournalRecoveryPolicy::Refuse,
            move || {
                *observed_calls.lock().unwrap() += 1;
                Ok(fake_transport(Arc::new(Mutex::new(Vec::new())), None))
            },
        );
        assert!(refused.is_err());
        assert_eq!(*factory_calls.lock().unwrap(), 0);

        let requests = Arc::new(Mutex::new(Vec::new()));
        let observed_requests = Arc::clone(&requests);
        let mut recovered = SingleBoardTaskService::spawn_registry_managed(
            BundleRegistry::single(0, model_path.clone(), controlled_bundle()).unwrap(),
            &journal_path,
            JournalRecoveryPolicy::Reset,
            move || Ok(fake_transport(observed_requests, None)),
        )
        .unwrap();
        assert!(!load_task_journal(&journal_path)
            .unwrap()
            .requires_recovery());
        recovered.create(create_spec(&model_path)).unwrap();
        recovered.release(1).unwrap();
        let command_types = requests
            .lock()
            .unwrap()
            .iter()
            .map(|wire| Message::parse(wire).unwrap().header.cmd_type)
            .collect::<Vec<_>>();
        assert_eq!(
            command_types
                .iter()
                .filter(|command| **command == CmdType::NodeReset)
                .count(),
            1
        );
        drop(recovered);
        remove_task_journal(&journal_path);
    }

    #[test]
    fn managed_deploy_failure_retains_allocation_and_fences_the_board() {
        let model_path = PathBuf::from("/models/managed-deploy-failure");
        let journal_path = task_journal_path("deploy-failure");
        let registry = BundleRegistry::single(0, model_path.clone(), controlled_bundle()).unwrap();
        let mut service = SingleBoardTaskService::spawn_registry_managed(
            registry,
            &journal_path,
            JournalRecoveryPolicy::Refuse,
            || {
                Ok(fake_transport(
                    Arc::new(Mutex::new(Vec::new())),
                    Some(CmdType::Deploy),
                ))
            },
        )
        .unwrap();

        assert!(service.create(create_spec(&model_path)).is_err());
        assert_eq!(service.resource_stats().used_cores, 13 * 9);
        assert_eq!(
            load_task_journal(&journal_path).unwrap().tasks[0].phase,
            TaskJournalPhase::Deploying
        );
        let uncertain = load_task_journal(&journal_path).unwrap();
        assert_eq!(
            uncertain.tasks[0]
                .deployment_sha256
                .as_deref()
                .unwrap()
                .len(),
            64
        );
        assert_eq!(uncertain.tasks[0].deploy_commands, Some(2));
        assert_eq!(
            service.resource_status(8, 0).unwrap()["ret_ctx"]["task_list"][0]["journal_phase"],
            "deploying"
        );
        assert!(service.create(create_spec(&model_path)).is_err());
        drop(service);

        let recovered = SingleBoardTaskService::spawn_registry_managed(
            BundleRegistry::single(0, model_path, controlled_bundle()).unwrap(),
            &journal_path,
            JournalRecoveryPolicy::Reset,
            || Ok(fake_transport(Arc::new(Mutex::new(Vec::new())), None)),
        )
        .unwrap();
        assert!(!load_task_journal(&journal_path)
            .unwrap()
            .requires_recovery());
        drop(recovered);
        remove_task_journal(&journal_path);
    }

    #[test]
    fn managed_reset_failure_keeps_the_active_wal_and_allocation_recoverable() {
        let model_path = PathBuf::from("/models/managed-reset-failure");
        let journal_path = task_journal_path("reset-failure");
        let registry = BundleRegistry::single(0, model_path.clone(), controlled_bundle()).unwrap();
        let mut service = SingleBoardTaskService::spawn_registry_managed(
            registry,
            &journal_path,
            JournalRecoveryPolicy::Refuse,
            || {
                Ok(fake_transport(
                    Arc::new(Mutex::new(Vec::new())),
                    Some(CmdType::Reset),
                ))
            },
        )
        .unwrap();

        service.create(create_spec(&model_path)).unwrap();
        let error = service.core_reset(1).unwrap_err();
        assert!(error
            .to_string()
            .contains("injected Reset transport failure"));
        assert_eq!(service.active_task_ids().collect::<Vec<_>>(), [1]);
        assert_eq!(service.resource_stats().used_cores, 13 * 9);
        assert_eq!(
            load_task_journal(&journal_path).unwrap().tasks[0].phase,
            TaskJournalPhase::Active
        );

        service.release(1).unwrap();
        assert_eq!(service.resource_stats().used_cores, 0);
        assert!(load_task_journal(&journal_path).unwrap().tasks.is_empty());
        drop(service);
        remove_task_journal(&journal_path);
    }

    #[test]
    fn managed_release_failure_persists_releasing_and_fences_execution() {
        let model_path = PathBuf::from("/models/managed-release-failure");
        let journal_path = task_journal_path("release-failure");
        let registry = BundleRegistry::single(0, model_path.clone(), controlled_bundle()).unwrap();
        let mut service = SingleBoardTaskService::spawn_registry_managed(
            registry,
            &journal_path,
            JournalRecoveryPolicy::Refuse,
            || {
                Ok(fake_transport(
                    Arc::new(Mutex::new(Vec::new())),
                    Some(CmdType::Destroy),
                ))
            },
        )
        .unwrap();

        service.create(create_spec(&model_path)).unwrap();
        assert!(service.release(1).is_err());
        assert_eq!(service.resource_stats().used_cores, 13 * 9);
        assert_eq!(
            load_task_journal(&journal_path).unwrap().tasks[0].phase,
            TaskJournalPhase::Releasing
        );
        assert!(service.core_reset(1).is_err());
        drop(service);

        let recovered = SingleBoardTaskService::spawn_registry_managed(
            BundleRegistry::single(0, model_path, controlled_bundle()).unwrap(),
            &journal_path,
            JournalRecoveryPolicy::Reset,
            || Ok(fake_transport(Arc::new(Mutex::new(Vec::new())), None)),
        )
        .unwrap();
        assert!(!load_task_journal(&journal_path)
            .unwrap()
            .requires_recovery());
        drop(recovered);
        remove_task_journal(&journal_path);
    }

    #[test]
    fn dynamic_task_ids_prefer_the_recipe_then_fill_the_smallest_gap() {
        let mut occupied = BTreeSet::from([1, 2, 4]);
        assert_eq!(select_free_task_id(&occupied, Some(7)).unwrap(), 7);
        occupied.insert(7);
        assert_eq!(select_free_task_id(&occupied, Some(7)).unwrap(), 3);
        assert!(select_free_task_id(&occupied, Some(0)).is_err());
    }

    #[test]
    fn dynamic_automatic_placement_uses_current_ledger_state() {
        let footprint = ModelFootprint::full_rectangle(4, 2).unwrap();
        let mut ledger = CoreLedger::darwin3();
        let first = reserve_dynamic_allocation(
            &mut ledger,
            1,
            &footprint,
            DynamicPlacementRequest {
                requested_offset: [-1, -1, -1],
                board_id: 0,
                fixed_offset: None,
                input_edge: InputEdge::Top,
                policy: PlacementPolicy::FirstFit,
            },
        )
        .unwrap();
        let second = reserve_dynamic_allocation(
            &mut ledger,
            2,
            &footprint,
            DynamicPlacementRequest {
                requested_offset: [-1, -1, -1],
                board_id: 0,
                fixed_offset: None,
                input_edge: InputEdge::Top,
                policy: PlacementPolicy::FirstFit,
            },
        )
        .unwrap();

        assert_eq!(first.offset, [4, 0]);
        assert_eq!(second.offset, [8, 0]);
        assert!(first.cores.iter().all(|core| !second.cores.contains(core)));
        assert_eq!(ledger.stats().used_cores, 16);
    }

    #[test]
    fn dynamic_offset_rejects_partial_auto_and_moving_a_pinned_recipe() {
        let footprint = ModelFootprint::full_rectangle(4, 2).unwrap();
        let mut ledger = CoreLedger::darwin3();
        assert!(reserve_dynamic_allocation(
            &mut ledger,
            1,
            &footprint,
            DynamicPlacementRequest {
                requested_offset: [0, -1, -1],
                board_id: 0,
                fixed_offset: None,
                input_edge: InputEdge::Top,
                policy: PlacementPolicy::FirstFit,
            },
        )
        .is_err());
        assert!(reserve_dynamic_allocation(
            &mut ledger,
            1,
            &footprint,
            DynamicPlacementRequest {
                requested_offset: [0, 8, 1],
                board_id: 0,
                fixed_offset: Some([12, 1]),
                input_edge: InputEdge::Top,
                policy: PlacementPolicy::FirstFit,
            },
        )
        .is_err());
        assert_eq!(ledger.stats().used_cores, 0);

        let fixed = reserve_dynamic_allocation(
            &mut ledger,
            1,
            &footprint,
            DynamicPlacementRequest {
                requested_offset: [-1, -1, -1],
                board_id: 0,
                fixed_offset: Some([12, 1]),
                input_edge: InputEdge::Top,
                policy: PlacementPolicy::FirstFit,
            },
        )
        .unwrap();
        assert_eq!(fixed.offset, [12, 1]);
    }

    #[test]
    fn dynamic_cache_gc_removes_only_sessions_without_a_live_owner() {
        let root = std::env::temp_dir().join(format!(
            "darwin-cluster-cache-gc-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(root.join(format!(
            ".darwin-cluster-session-{}-1-0",
            std::process::id()
        )))
        .unwrap();
        fs::create_dir(root.join(".darwin-cluster-session-4294967295-1-0")).unwrap();
        fs::create_dir(root.join("unmanaged")).unwrap();

        let stats = gc_dynamic_bundle_cache(&root).unwrap();
        assert_eq!(
            stats,
            DynamicCacheGcStats {
                removed_sessions: 1,
                active_sessions: 1,
                ignored_entries: 1,
            }
        );
        assert!(root
            .join(format!(
                ".darwin-cluster-session-{}-1-0",
                std::process::id()
            ))
            .is_dir());
        assert!(!root.join(".darwin-cluster-session-4294967295-1-0").exists());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn dynamic_variant_key_covers_config_and_placement_inputs() {
        let options = variant_options();
        let (first_key, first_descriptor) =
            dynamic_variant_descriptor(&"a".repeat(64), &options).unwrap();
        let (same_key, same_descriptor) =
            dynamic_variant_descriptor(&"a".repeat(64), &options).unwrap();
        assert_eq!(first_key, same_key);
        assert_eq!(first_descriptor, same_descriptor);

        let mut moved = options.clone();
        moved.offset[0] += 1;
        assert_ne!(
            first_key,
            dynamic_variant_descriptor(&"a".repeat(64), &moved)
                .unwrap()
                .0
        );
        assert_ne!(
            first_key,
            dynamic_variant_descriptor(&"b".repeat(64), &options)
                .unwrap()
                .0
        );
    }

    #[test]
    fn model_image_cache_reuses_memory_and_persistent_compact_objects() {
        let root = cache_test_root("model-image-object");
        let config = root.join("source-config");
        fs::create_dir_all(&config).unwrap();
        fs::write(
            config.join("neuromorphic_grid.json"),
            br#"{"DimensionX":2,"DimensionY":1}"#,
        )
        .unwrap();
        let mut hardware = 2_u32.to_le_bytes().to_vec();
        hardware.push(8);
        hardware.extend_from_slice(&0_i32.to_le_bytes());
        hardware.push(1);
        hardware.extend_from_slice(&0_i32.to_le_bytes());
        hardware.extend_from_slice(&2_i32.to_le_bytes());
        hardware.extend_from_slice(&[0x34, 0x12]);
        hardware.push(0);
        hardware.extend_from_slice(&0_i32.to_le_bytes());
        hardware.push(0);
        hardware.extend_from_slice(&0_i32.to_le_bytes());
        hardware.extend_from_slice(&4_i32.to_le_bytes());
        hardware.extend_from_slice(&[0xf0, 1, 0, 0]);
        fs::write(config.join("hardware-0-0.bin"), &hardware).unwrap();
        fs::write(config.join("hardware-1-0.bin"), &hardware).unwrap();

        let config_sha256 = "a".repeat(64);
        let object_key = model_image_key(&config_sha256).unwrap();
        {
            let mut store = DynamicBundleStore::new(&root).unwrap();
            let (first, first_outcome) = store
                .load_model_image_by_identity(&config_sha256, &config)
                .unwrap();
            assert_eq!(first_outcome, ModelImageCacheOutcome::Miss);
            assert_eq!(first.stats().block_references, 4);
            assert_eq!(first.stats().unique_blocks, 2);

            let (second, second_outcome) = store
                .load_model_image_by_identity(&config_sha256, &config)
                .unwrap();
            assert_eq!(second_outcome, ModelImageCacheOutcome::MemoryHit);
            assert!(Arc::ptr_eq(&first, &second));
            assert!(store
                .model_objects_root
                .join(format!("{object_key}.json"))
                .is_file());
        }

        {
            let mut restarted = DynamicBundleStore::new(&root).unwrap();
            let (restored, outcome) = restarted
                .load_model_image_by_identity(&config_sha256, &config)
                .unwrap();
            assert_eq!(outcome, ModelImageCacheOutcome::PersistentHit);
            assert_eq!(restored.stats().block_references, 4);
            assert_eq!(restored.stats().unique_blocks, 2);
        }
        assert_ne!(
            object_key,
            model_image_key(&"b".repeat(64)).unwrap(),
            "deployment config identity must invalidate ModelImageKey"
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn dynamic_bundle_lease_does_not_remove_persistent_variant() {
        let root = std::env::temp_dir().join(format!(
            "darwin-cluster-cache-lease-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let key = "a".repeat(64);
        let variant = root.join(DYNAMIC_VARIANTS_DIR).join(&key);
        fs::create_dir_all(&variant).unwrap();
        let mut store = DynamicBundleStore::new(&root).unwrap();
        let lease = store.create_lease(&key).unwrap();
        assert!(lease.path.is_file());
        drop(lease);
        assert!(variant.is_dir());
        drop(store);
        assert!(variant.is_dir());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn dynamic_cache_gc_uses_the_session_lock_instead_of_pid_visibility() {
        let root = std::env::temp_dir().join(format!(
            "darwin-cluster-cache-lock-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut store = DynamicBundleStore::new(&root).unwrap();
        let hidden_pid_session = root.join(".darwin-cluster-session-4294967295-1-0");
        fs::rename(&store.session_root, &hidden_pid_session).unwrap();
        store.session_root = hidden_pid_session;

        let stats = gc_dynamic_bundle_cache(&root).unwrap();
        assert_eq!(stats.active_sessions, 1);
        assert_eq!(stats.removed_sessions, 0);
        assert!(store.session_root.is_dir());

        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn dynamic_cache_prune_refuses_active_sessions_then_removes_managed_entries() {
        let root = std::env::temp_dir().join(format!(
            "darwin-cluster-cache-prune-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let key = "b".repeat(64);
        let variants = root.join(DYNAMIC_VARIANTS_DIR);
        fs::create_dir_all(variants.join(&key)).unwrap();
        let staging = variants.join(format!(".{key}.staging-{}-1-0-2", std::process::id()));
        fs::create_dir(&staging).unwrap();
        fs::create_dir(variants.join("unmanaged")).unwrap();

        let store = DynamicBundleStore::new(&root).unwrap();
        let model_object = root.join(MODEL_OBJECTS_DIR).join(format!("{key}.json"));
        fs::write(&model_object, []).unwrap();
        assert!(prune_dynamic_bundle_cache(&root).is_err());
        assert!(variants.join(&key).is_dir());
        drop(store);

        let stats = prune_dynamic_bundle_cache(&root).unwrap();
        assert_eq!(stats.removed_variants, 1);
        assert_eq!(stats.removed_model_objects, 1);
        assert_eq!(stats.removed_staging_directories, 1);
        assert_eq!(stats.ignored_entries, 1);
        assert!(variants.join("unmanaged").is_dir());
        assert!(!model_object.exists());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn dynamic_cache_policy_validates_its_watermarks() {
        assert!(DynamicCachePolicy::bounded(10, Some(11)).is_err());
        let policy = DynamicCachePolicy::bounded(10, None).unwrap();
        assert_eq!(policy.max_bytes(), Some(10));
        assert_eq!(policy.low_watermark_bytes(), Some(10));
        assert_eq!(DynamicCachePolicy::default().max_bytes(), None);
    }

    #[test]
    fn dynamic_cache_online_trim_is_lru_and_protects_active_leases() {
        let root = cache_test_root("online-trim");
        let first = "a".repeat(64);
        let second = "b".repeat(64);
        let third = "c".repeat(64);
        create_cache_test_variant(&root, &first, 10, 100);
        create_cache_test_variant(&root, &second, 10, 200);
        create_cache_test_variant(&root, &third, 10, 300);

        let mut store = DynamicBundleStore::new(&root).unwrap();
        let lease = store.create_lease(&first).unwrap();
        let before = inspect_dynamic_bundle_cache(&root).unwrap();
        assert_eq!(before.total_logical_bytes, 30);
        assert_eq!(before.active_sessions, 1);
        assert_eq!(before.leased_variant_count, 1);
        assert_eq!(before.leased_logical_bytes, 10);

        let trim = trim_dynamic_bundle_cache(&root, 20, Some(10)).unwrap();
        assert_eq!(trim.evicted_keys, vec![second.clone(), third.clone()]);
        assert_eq!(trim.evicted_logical_bytes, 20);
        assert_eq!(trim.after_logical_bytes, 10);
        assert_eq!(trim.pressure_bytes, 0);
        assert!(root.join(DYNAMIC_VARIANTS_DIR).join(&first).is_dir());

        let pressure = trim_dynamic_bundle_cache(&root, 5, Some(0)).unwrap();
        assert_eq!(pressure.evicted_variants, 0);
        assert_eq!(pressure.after_logical_bytes, 10);
        assert_eq!(pressure.pressure_bytes, 5);

        drop(lease);
        let released = trim_dynamic_bundle_cache(&root, 5, Some(0)).unwrap();
        assert_eq!(released.evicted_keys, vec![first]);
        assert_eq!(released.after_logical_bytes, 0);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn dynamic_cache_ignores_stale_session_leases_and_reports_staging() {
        let root = cache_test_root("stale-lease");
        let key = "d".repeat(64);
        create_cache_test_variant(&root, &key, 7, 100);
        let stale = root.join(".darwin-cluster-session-4294967295-1-0");
        fs::create_dir_all(&stale).unwrap();
        fs::write(stale.join(DYNAMIC_SESSION_LOCK), []).unwrap();
        fs::write(stale.join(format!("lease-0-{key}")), key.as_bytes()).unwrap();
        let staging = root
            .join(DYNAMIC_VARIANTS_DIR)
            .join(format!(".{key}.staging-{}-1-0-2", std::process::id()));
        fs::create_dir(&staging).unwrap();
        fs::create_dir(root.join(DYNAMIC_VARIANTS_DIR).join("unmanaged")).unwrap();

        let status = inspect_dynamic_bundle_cache(&root).unwrap();
        assert_eq!(status.active_sessions, 0);
        assert_eq!(status.stale_sessions, 1);
        assert_eq!(status.leased_variant_count, 0);
        assert_eq!(status.staging_directories, 1);
        assert_eq!(status.ignored_variant_entries, 1);
        let trim = trim_dynamic_bundle_cache(&root, 0, Some(0)).unwrap();
        assert_eq!(trim.evicted_keys, vec![key]);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn dynamic_cache_bounded_store_trims_to_low_watermark_on_startup() {
        let root = cache_test_root("startup-watermark");
        let first = "e".repeat(64);
        let second = "f".repeat(64);
        let third = "0".repeat(64);
        create_cache_test_variant(&root, &first, 10, 100);
        create_cache_test_variant(&root, &second, 10, 200);
        create_cache_test_variant(&root, &third, 10, 300);

        let store = DynamicBundleStore::new_with_policy(
            &root,
            DynamicCachePolicy::bounded(20, Some(10)).unwrap(),
        )
        .unwrap();
        let status = inspect_dynamic_bundle_cache(&root).unwrap();
        assert_eq!(status.total_logical_bytes, 10);
        assert_eq!(status.variant_count, 1);
        assert_eq!(status.variants[0].key, third);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn dynamic_cache_wal_reference_survives_session_loss_and_pins_variant() {
        let root = cache_test_root("wal-pin");
        let key = "1".repeat(64);
        let variant = root.join(DYNAMIC_VARIANTS_DIR).join(&key);
        create_cache_test_variant(&root, &key, 13, 100);
        let journal_path = default_task_journal_path(&root);
        let mut journal = TaskJournal::open(&journal_path, 0).unwrap();
        journal
            .begin_deploy(TaskJournalRecord {
                task_id: 1,
                model_path: "model.dpk".to_string(),
                bundle_root: variant,
                registry_version: None,
                artifact_sha256: None,
                deployment_sha256: None,
                deploy_commands: None,
                offset: [0, 0],
                tick_len_ms: 1,
                execution_admission: RecipeExecutionAdmission::default(),
                tick_domain: None,
                phase: TaskJournalPhase::Deploying,
            })
            .unwrap();
        drop(journal);

        let status = inspect_dynamic_bundle_cache(&root).unwrap();
        assert_eq!(status.active_sessions, 0);
        assert_eq!(status.leased_variant_count, 0);
        assert_eq!(status.journal_referenced_variant_count, 1);
        assert_eq!(status.pinned_variant_count, 1);
        assert!(!status.variants[0].evictable);
        let pinned = trim_dynamic_bundle_cache(&root, 0, Some(0)).unwrap();
        assert_eq!(pinned.evicted_variants, 0);
        assert_eq!(pinned.pressure_bytes, 13);

        let mut journal = TaskJournal::open(&journal_path, 0).unwrap();
        journal.clear_after_node_reset().unwrap();
        drop(journal);
        let cleared = trim_dynamic_bundle_cache(&root, 0, Some(0)).unwrap();
        assert_eq!(cleared.evicted_keys, vec![key]);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn dynamic_cache_refuses_trim_for_an_unresolved_wal_bundle() {
        let root = cache_test_root("wal-unresolved");
        let key = "2".repeat(64);
        create_cache_test_variant(&root, &key, 9, 100);
        let journal_path = default_task_journal_path(&root);
        let mut journal = TaskJournal::open(&journal_path, 0).unwrap();
        journal
            .begin_deploy(TaskJournalRecord {
                task_id: 3,
                model_path: "model.dpk".to_string(),
                bundle_root: root.join("missing-variant"),
                registry_version: None,
                artifact_sha256: None,
                deployment_sha256: None,
                deploy_commands: None,
                offset: [0, 0],
                tick_len_ms: 1,
                execution_admission: RecipeExecutionAdmission::default(),
                tick_domain: None,
                phase: TaskJournalPhase::Deploying,
            })
            .unwrap();
        drop(journal);

        let status = inspect_dynamic_bundle_cache(&root).unwrap();
        assert_eq!(status.unresolved_journal_task_ids, vec![3]);
        assert!(trim_dynamic_bundle_cache(&root, 0, Some(0)).is_err());
        assert!(root.join(DYNAMIC_VARIANTS_DIR).join(key).is_dir());
        fs::remove_dir_all(root).unwrap();
    }

    fn cache_test_root(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "darwin-cluster-cache-{label}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn create_cache_test_variant(
        cache_root: &Path,
        key: &str,
        logical_bytes: usize,
        last_used_unix_ms: u64,
    ) {
        let variant = cache_root.join(DYNAMIC_VARIANTS_DIR).join(key);
        fs::create_dir_all(&variant).unwrap();
        fs::write(variant.join("payload.bin"), vec![0x5a; logical_bytes]).unwrap();
        record_dynamic_variant_use_at(cache_root, key, last_used_unix_ms).unwrap();
    }
}
