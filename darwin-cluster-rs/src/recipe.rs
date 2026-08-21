use std::collections::BTreeSet;
use std::fs;
use std::net::Ipv4Addr;
use std::path::{Component, Path, PathBuf};

use darwin_node::protocol::NodeSyncTarget;
use serde::{Deserialize, Serialize};

use crate::allocation::{Allocation, CoreLedger, ModelFootprint, PlacementPolicy};
use crate::bundle::{DpkBuildOptions, InputEdge};
use crate::digest::sha256_file;
use crate::dpk_archive::deployment_config_sha256;
use crate::registry::paths_match;
use crate::time_domain::TickDomainManifest;
use crate::{invalid_data, invalid_input, Result};

pub const RECIPE_REGISTRY_FORMAT_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RecipeExecutionMode {
    #[default]
    BoardGlobalSerial,
    TickDomainLockstep,
}

impl RecipeExecutionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BoardGlobalSerial => "board_global_serial",
            Self::TickDomainLockstep => "tick_domain_lockstep",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RecipeCompatibilityBinding {
    pub profile_id: String,
    pub requested_mode: RecipeExecutionMode,
    pub config_sha256: String,
    pub proof: PathBuf,
    pub proof_sha256: String,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RecipeAdmissionReason {
    #[default]
    DefaultSerial,
    ExplicitSerial,
    ConfigSha256Mismatch,
    ProofUnavailable,
    ProofSha256Mismatch,
    DomainManifestUnavailable,
    ExactHashBinding,
}

impl RecipeAdmissionReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DefaultSerial => "default_serial",
            Self::ExplicitSerial => "explicit_serial",
            Self::ConfigSha256Mismatch => "config_sha256_mismatch",
            Self::ProofUnavailable => "proof_unavailable",
            Self::ProofSha256Mismatch => "proof_sha256_mismatch",
            Self::DomainManifestUnavailable => "domain_manifest_unavailable",
            Self::ExactHashBinding => "exact_hash_binding",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RecipeExecutionAdmission {
    pub requested_mode: RecipeExecutionMode,
    pub effective_mode: RecipeExecutionMode,
    pub profile_id: Option<String>,
    pub reason: RecipeAdmissionReason,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct RecipeExecutionAdmissionReport {
    pub model: String,
    pub requested_mode: RecipeExecutionMode,
    pub effective_mode: RecipeExecutionMode,
    pub profile_id: Option<String>,
    pub reason: RecipeAdmissionReason,
}

impl Default for RecipeExecutionAdmission {
    fn default() -> Self {
        Self {
            requested_mode: RecipeExecutionMode::BoardGlobalSerial,
            effective_mode: RecipeExecutionMode::BoardGlobalSerial,
            profile_id: None,
            reason: RecipeAdmissionReason::DefaultSerial,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RecipePlacementPolicy {
    FirstFit,
    #[default]
    BestFit,
}

impl From<RecipePlacementPolicy> for PlacementPolicy {
    fn from(value: RecipePlacementPolicy) -> Self {
        match value {
            RecipePlacementPolicy::FirstFit => Self::FirstFit,
            RecipePlacementPolicy::BestFit => Self::BestFit,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RecipeSyncTarget {
    pub ip: String,
    pub port: u32,
    pub board_id: u16,
    pub node_id: u16,
}

impl RecipeSyncTarget {
    pub fn for_dma_port(&self, input_dma_port: u32) -> Result<NodeSyncTarget> {
        let ip = self.ip.parse::<Ipv4Addr>().map_err(|error| {
            invalid_input(format!(
                "invalid recipe sync_target.ip {:?}: {error}",
                self.ip
            ))
        })?;
        let mut dma_port = [0_u8; 8];
        let index = usize::try_from(input_dma_port)?;
        *dma_port.get_mut(index).ok_or_else(|| {
            invalid_input(format!("input DMA port {input_dma_port} exceeds 0..7"))
        })? = 1;
        Ok(NodeSyncTarget {
            sync_ip_addr: u32::from_le_bytes(ip.octets()),
            sync_port: self.port,
            board_id: self.board_id,
            node_id: self.node_id,
            dma_port,
        })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RecipeRegistryDocument {
    pub format_version: u32,
    #[serde(default)]
    pub board_id: i64,
    #[serde(default)]
    pub board_node_id: u32,
    #[serde(default = "default_input_dma_port")]
    pub input_dma_port: u32,
    #[serde(default = "default_tick_len_ms")]
    pub tick_len_ms: u32,
    #[serde(default)]
    pub placement_policy: RecipePlacementPolicy,
    pub sync_target: RecipeSyncTarget,
    pub models: Vec<RecipeModelDocument>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RecipeModelDocument {
    pub name: String,
    pub model_path: PathBuf,
    pub config: PathBuf,
    #[serde(default)]
    pub preferred_task_id: Option<u32>,
    #[serde(default)]
    pub fixed_offset: Option<[u8; 2]>,
    #[serde(default)]
    pub placement_policy: Option<RecipePlacementPolicy>,
    #[serde(default = "default_input_edge")]
    pub input_edge: InputEdge,
    #[serde(default)]
    pub input_source_coordinate: Option<i32>,
    #[serde(default)]
    pub input_dma_port: Option<u32>,
    pub tick_count: usize,
    pub drain_ticks: usize,
    #[serde(default)]
    pub control_input_id: Option<u64>,
    pub verification_input_id: u64,
    #[serde(default)]
    pub default_spike_type: u16,
    #[serde(default)]
    pub tick_len_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compatibility: Option<RecipeCompatibilityBinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tick_domain: Option<PathBuf>,
}

#[derive(Clone, Debug)]
pub(crate) struct RegisteredRecipe {
    pub document: RecipeModelDocument,
    pub config_path: PathBuf,
    pub config_sha256: String,
    pub footprint: ModelFootprint,
    pub execution_admission: RecipeExecutionAdmission,
    pub tick_domain: Option<TickDomainManifest>,
    pub tick_domain_sha256: Option<String>,
}

#[derive(Clone, Debug)]
pub struct RecipeRegistry {
    document: RecipeRegistryDocument,
    entries: Vec<RegisteredRecipe>,
}

impl RecipeRegistry {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let document: RecipeRegistryDocument = serde_json::from_slice(&fs::read(path)?)?;
        validate_document(&document)?;
        let base = path.parent().unwrap_or_else(|| Path::new("."));
        let mut entries = Vec::with_capacity(document.models.len());
        let mut names = BTreeSet::new();
        for model in &document.models {
            if !names.insert(model.name.clone()) {
                return Err(invalid_input(format!(
                    "recipe registry repeats model name {:?}",
                    model.name
                )));
            }
            if entries.iter().any(|entry: &RegisteredRecipe| {
                recipe_aliases_overlap(&entry.document.model_path, &model.model_path)
            }) {
                return Err(invalid_input(format!(
                    "recipe registry repeats model alias {}",
                    model.model_path.display()
                )));
            }
            let config_path = resolve_relative(base, &model.config);
            let config_path = fs::canonicalize(&config_path).map_err(|error| {
                invalid_input(format!(
                    "cannot open recipe config {}: {error}",
                    config_path.display()
                ))
            })?;
            if !config_path.is_dir() {
                return Err(invalid_input(format!(
                    "recipe config is not a directory: {}",
                    config_path.display()
                )));
            }
            let footprint = ModelFootprint::load(&config_path.join("neuromorphic_grid.json"))?;
            let config_sha256 = deployment_config_sha256(&config_path)?;
            let mut execution_admission = evaluate_execution_admission(base, model, &config_sha256);
            let (tick_domain, tick_domain_sha256) = if let Some(path) = &model.tick_domain {
                let path = resolve_relative(base, path);
                let manifest: TickDomainManifest =
                    serde_json::from_slice(&fs::read(&path).map_err(|error| {
                        invalid_input(format!(
                            "cannot open TickDomain manifest {}: {error}",
                            path.display()
                        ))
                    })?)?;
                manifest.validate(&execution_admission)?;
                let digest = manifest.digest_sha256()?;
                (Some(manifest), Some(digest))
            } else {
                if execution_admission.effective_mode == RecipeExecutionMode::TickDomainLockstep {
                    execution_admission.effective_mode = RecipeExecutionMode::BoardGlobalSerial;
                    execution_admission.reason = RecipeAdmissionReason::DomainManifestUnavailable;
                }
                (None, None)
            };
            if let Some(offset) = model.fixed_offset {
                CoreLedger::darwin3().reserve_explicit_at_boundary(
                    1,
                    &footprint,
                    offset,
                    model.input_edge.placement_boundary(),
                )?;
            }
            entries.push(RegisteredRecipe {
                document: model.clone(),
                config_path,
                config_sha256,
                footprint,
                execution_admission,
                tick_domain,
                tick_domain_sha256,
            });
        }
        Ok(Self { document, entries })
    }

    pub fn board_id(&self) -> i64 {
        self.document.board_id
    }

    pub fn board_node_id(&self) -> u32 {
        self.document.board_node_id
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn serial_model_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|entry| {
                entry.execution_admission.effective_mode == RecipeExecutionMode::BoardGlobalSerial
            })
            .count()
    }

    pub fn tickdomain_lockstep_model_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|entry| {
                entry.execution_admission.effective_mode == RecipeExecutionMode::TickDomainLockstep
            })
            .count()
    }

    pub fn execution_admission_report(&self) -> Vec<RecipeExecutionAdmissionReport> {
        self.entries
            .iter()
            .map(|entry| RecipeExecutionAdmissionReport {
                model: entry.document.name.clone(),
                requested_mode: entry.execution_admission.requested_mode,
                effective_mode: entry.execution_admission.effective_mode,
                profile_id: entry.execution_admission.profile_id.clone(),
                reason: entry.execution_admission.reason,
            })
            .collect()
    }

    pub(crate) fn find(&self, model_path: &Path) -> Option<&RegisteredRecipe> {
        self.entries
            .iter()
            .find(|entry| recipe_path_matches(model_path, &entry.document.model_path))
    }

    pub(crate) fn placement_policy(&self, recipe: &RegisteredRecipe) -> PlacementPolicy {
        recipe
            .document
            .placement_policy
            .unwrap_or(self.document.placement_policy)
            .into()
    }

    pub(crate) fn input_dma_port(&self, recipe: &RegisteredRecipe) -> u32 {
        recipe
            .document
            .input_dma_port
            .unwrap_or(self.document.input_dma_port)
    }

    pub(crate) fn tick_len_ms(&self, recipe: &RegisteredRecipe) -> u32 {
        recipe
            .document
            .tick_len_ms
            .unwrap_or(self.document.tick_len_ms)
    }

    pub(crate) fn sync_target(&self, input_dma_port: u32) -> Result<NodeSyncTarget> {
        self.document.sync_target.for_dma_port(input_dma_port)
    }

    pub(crate) fn build_options(
        &self,
        recipe: &RegisteredRecipe,
        task_id: u32,
        allocation: &Allocation,
    ) -> Result<DpkBuildOptions> {
        let input_dma_port = self.input_dma_port(recipe);
        let input_source_coordinate = recipe
            .document
            .input_source_coordinate
            .unwrap_or_else(|| derive_input_source_coordinate(recipe, allocation.offset));
        Ok(DpkBuildOptions {
            name: format!(
                "{}-task-{task_id}-{}-{}",
                recipe.document.name, allocation.offset[0], allocation.offset[1]
            ),
            task_id,
            board_node_id: self.board_node_id(),
            offset: [
                i32::from(allocation.offset[0]),
                i32::from(allocation.offset[1]),
            ],
            input_edge: recipe.document.input_edge,
            input_source_coordinate,
            input_dma_port,
            tick_count: recipe.document.tick_count,
            drain_ticks: recipe.document.drain_ticks,
            control_input_id: recipe.document.control_input_id,
            verification_input_id: recipe.document.verification_input_id,
            default_spike_type: recipe.document.default_spike_type,
            tick_len_ms: self.tick_len_ms(recipe),
            sync_target: self.sync_target(input_dma_port)?,
        })
    }
}

pub(crate) fn verify_runtime_config_identity(
    recipe: &RegisteredRecipe,
    runtime_model_path: &Path,
) -> Result<()> {
    if recipe.document.model_path.is_absolute() {
        return Ok(());
    }
    let runtime_model_path = fs::canonicalize(runtime_model_path).map_err(|error| {
        invalid_input(format!(
            "cannot open package-relative runtime model {}: {error}",
            runtime_model_path.display()
        ))
    })?;
    if !runtime_model_path.is_dir() {
        return Err(invalid_input(format!(
            "package-relative runtime model is not a directory: {}",
            runtime_model_path.display()
        )));
    }
    let actual_sha256 = deployment_config_sha256(&runtime_model_path)?;
    if actual_sha256 != recipe.config_sha256 {
        return Err(invalid_input(format!(
            "runtime model {} does not match recipe {:?}: config SHA-256 {}, expected {}",
            runtime_model_path.display(),
            recipe.document.name,
            actual_sha256,
            recipe.config_sha256
        )));
    }
    Ok(())
}

fn recipe_path_matches(actual: &Path, expected: &Path) -> bool {
    if expected.is_absolute() {
        return paths_match(actual, expected);
    }
    let actual = fs::canonicalize(actual).unwrap_or_else(|_| actual.to_path_buf());
    actual.ends_with(expected)
}

fn recipe_aliases_overlap(left: &Path, right: &Path) -> bool {
    if left.is_relative() && right.ends_with(left) {
        return true;
    }
    if right.is_relative() && left.ends_with(right) {
        return true;
    }
    paths_match(left, right)
}

fn derive_input_source_coordinate(recipe: &RegisteredRecipe, offset: [u8; 2]) -> i32 {
    recipe
        .document
        .input_edge
        .adjacent_source_coordinate(offset, &recipe.footprint)
}

fn evaluate_execution_admission(
    registry_base: &Path,
    model: &RecipeModelDocument,
    actual_config_sha256: &str,
) -> RecipeExecutionAdmission {
    let Some(binding) = &model.compatibility else {
        return RecipeExecutionAdmission::default();
    };
    let mut admission = RecipeExecutionAdmission {
        requested_mode: binding.requested_mode,
        effective_mode: RecipeExecutionMode::BoardGlobalSerial,
        profile_id: Some(binding.profile_id.clone()),
        reason: RecipeAdmissionReason::ExplicitSerial,
    };
    if binding.requested_mode == RecipeExecutionMode::BoardGlobalSerial {
        return admission;
    }
    if binding.config_sha256 != actual_config_sha256 {
        admission.reason = RecipeAdmissionReason::ConfigSha256Mismatch;
        return admission;
    }
    let proof_path = resolve_relative(registry_base, &binding.proof);
    let registry_base = match fs::canonicalize(registry_base) {
        Ok(path) => path,
        Err(_) => {
            admission.reason = RecipeAdmissionReason::ProofUnavailable;
            return admission;
        }
    };
    let proof_path = match fs::canonicalize(proof_path) {
        Ok(path) if path.starts_with(&registry_base) => path,
        Ok(_) | Err(_) => {
            admission.reason = RecipeAdmissionReason::ProofUnavailable;
            return admission;
        }
    };
    let actual_proof_sha256 = match sha256_file(&proof_path) {
        Ok(digest) => digest,
        Err(_) => {
            admission.reason = RecipeAdmissionReason::ProofUnavailable;
            return admission;
        }
    };
    if binding.proof_sha256 != actual_proof_sha256 {
        admission.reason = RecipeAdmissionReason::ProofSha256Mismatch;
        return admission;
    }
    admission.effective_mode = RecipeExecutionMode::TickDomainLockstep;
    admission.reason = RecipeAdmissionReason::ExactHashBinding;
    admission
}

fn validate_document(document: &RecipeRegistryDocument) -> Result<()> {
    if document.format_version != RECIPE_REGISTRY_FORMAT_VERSION {
        return Err(invalid_data(format!(
            "unsupported recipe registry format {}, expected {RECIPE_REGISTRY_FORMAT_VERSION}",
            document.format_version
        )));
    }
    if document.models.is_empty() {
        return Err(invalid_input(
            "recipe registry must contain at least one model",
        ));
    }
    if document.input_dma_port >= 8 {
        return Err(invalid_input(
            "recipe registry input_dma_port must be in 0..8",
        ));
    }
    document.sync_target.for_dma_port(document.input_dma_port)?;
    for model in &document.models {
        if model.name.is_empty()
            || matches!(model.name.as_str(), "." | "..")
            || !model
                .name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        {
            return Err(invalid_input(format!(
                "unsafe recipe model name {:?}",
                model.name
            )));
        }
        if model.model_path.as_os_str().is_empty() {
            return Err(invalid_input(format!(
                "recipe model {:?} has an empty model_path",
                model.name
            )));
        }
        if model.model_path.is_relative()
            && !model
                .model_path
                .components()
                .all(|component| matches!(component, Component::Normal(_)))
        {
            return Err(invalid_input(format!(
                "recipe model {:?} has an unsafe package-relative model_path {}",
                model.name,
                model.model_path.display()
            )));
        }
        if model.config.as_os_str().is_empty() {
            return Err(invalid_input(format!(
                "recipe model {:?} has an empty config path",
                model.name
            )));
        }
        if model.drain_ticks >= model.tick_count {
            return Err(invalid_input(format!(
                "recipe model {:?} drain_ticks must be smaller than tick_count",
                model.name
            )));
        }
        if model.input_dma_port.is_some_and(|port| port >= 8) {
            return Err(invalid_input(format!(
                "recipe model {:?} input_dma_port must be in 0..8",
                model.name
            )));
        }
        if let Some(task_id) = model.preferred_task_id {
            if !(1..=0x1fff).contains(&task_id) {
                return Err(invalid_input(format!(
                    "recipe model {:?} preferred task ID {task_id} is outside 1..=8191",
                    model.name
                )));
            }
        }
        if let Some(binding) = &model.compatibility {
            if binding.profile_id.is_empty()
                || !binding
                    .profile_id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
            {
                return Err(invalid_input(format!(
                    "recipe model {:?} has unsafe compatibility profile_id {:?}",
                    model.name, binding.profile_id
                )));
            }
            if !is_lower_sha256(&binding.config_sha256) || !is_lower_sha256(&binding.proof_sha256) {
                return Err(invalid_input(format!(
                    "recipe model {:?} compatibility hashes must be lowercase SHA-256",
                    model.name
                )));
            }
            if binding.proof.is_absolute()
                || binding.proof.as_os_str().is_empty()
                || !binding
                    .proof
                    .components()
                    .all(|component| matches!(component, Component::Normal(_)))
            {
                return Err(invalid_input(format!(
                    "recipe model {:?} compatibility proof must be a safe package-relative path",
                    model.name
                )));
            }
        }
        if let Some(path) = &model.tick_domain {
            if path.is_absolute()
                || path.as_os_str().is_empty()
                || !path
                    .components()
                    .all(|component| matches!(component, Component::Normal(_)))
            {
                return Err(invalid_input(format!(
                    "recipe model {:?} TickDomain manifest must be a safe package-relative path",
                    model.name
                )));
            }
        }
    }
    Ok(())
}

fn is_lower_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

fn resolve_relative(base: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    }
}

fn default_input_dma_port() -> u32 {
    2
}

fn default_tick_len_ms() -> u32 {
    1
}

fn default_input_edge() -> InputEdge {
    InputEdge::Top
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn test_dir(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "darwin-cluster-recipe-{label}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn model_with_binding(binding: Option<RecipeCompatibilityBinding>) -> RecipeModelDocument {
        RecipeModelDocument {
            name: "joint-model".to_string(),
            model_path: PathBuf::from("config/bin/joint-model"),
            config: PathBuf::from("configs/joint-model"),
            preferred_task_id: None,
            fixed_offset: None,
            placement_policy: None,
            input_edge: InputEdge::Left,
            input_source_coordinate: None,
            input_dma_port: None,
            tick_count: 100,
            drain_ticks: 1,
            control_input_id: None,
            verification_input_id: 1,
            default_spike_type: 0,
            tick_len_ms: None,
            compatibility: binding,
            tick_domain: None,
        }
    }

    #[test]
    fn sync_target_enables_only_the_selected_dma_port() {
        let target = RecipeSyncTarget {
            ip: "172.31.111.35".to_string(),
            port: 9217,
            board_id: 0,
            node_id: 32768,
        }
        .for_dma_port(3)
        .unwrap();

        assert_eq!(target.sync_ip_addr, 0x236f_1fac);
        assert_eq!(target.dma_port, [0, 0, 0, 1, 0, 0, 0, 0]);
    }

    #[test]
    fn rejects_invalid_recipe_defaults_before_loading_configs() {
        let document = RecipeRegistryDocument {
            format_version: RECIPE_REGISTRY_FORMAT_VERSION,
            board_id: 0,
            board_node_id: 0,
            input_dma_port: 8,
            tick_len_ms: 1,
            placement_policy: RecipePlacementPolicy::BestFit,
            sync_target: RecipeSyncTarget {
                ip: "127.0.0.1".to_string(),
                port: 9217,
                board_id: 0,
                node_id: 0,
            },
            models: Vec::new(),
        };
        assert!(validate_document(&document).is_err());
    }

    #[test]
    fn package_relative_aliases_match_suffixes_without_ambiguity() {
        let alias = Path::new("config/bin/dvs128gesture");
        assert!(recipe_path_matches(
            Path::new("/srv/apps/work_7/dpk/config/bin/dvs128gesture"),
            alias
        ));
        assert!(!recipe_path_matches(
            Path::new("/srv/apps/work_7/dpk/config/bin/cifar10"),
            alias
        ));
        assert!(recipe_aliases_overlap(
            Path::new("bin/dvs128gesture"),
            alias
        ));
        assert!(!recipe_aliases_overlap(
            Path::new("config/bin/cifar10"),
            alias
        ));
    }

    #[test]
    fn lockstep_requires_exact_config_and_proof_hashes() {
        let root = test_dir("exact-binding");
        fs::create_dir_all(root.join("proofs")).unwrap();
        fs::write(root.join("proofs/h1.json"), b"abc").unwrap();
        let config_sha256 = "11".repeat(32);
        let proof_sha256 = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        let model = model_with_binding(Some(RecipeCompatibilityBinding {
            profile_id: "h1-fanout-v1".to_string(),
            requested_mode: RecipeExecutionMode::TickDomainLockstep,
            config_sha256: config_sha256.clone(),
            proof: PathBuf::from("proofs/h1.json"),
            proof_sha256: proof_sha256.to_string(),
        }));

        let exact = evaluate_execution_admission(&root, &model, &config_sha256);
        assert_eq!(
            exact.effective_mode,
            RecipeExecutionMode::TickDomainLockstep
        );
        assert_eq!(exact.reason, RecipeAdmissionReason::ExactHashBinding);

        let config_mismatch = evaluate_execution_admission(&root, &model, &"22".repeat(32));
        assert_eq!(
            config_mismatch.effective_mode,
            RecipeExecutionMode::BoardGlobalSerial
        );
        assert_eq!(
            config_mismatch.reason,
            RecipeAdmissionReason::ConfigSha256Mismatch
        );

        fs::write(root.join("proofs/h1.json"), b"changed").unwrap();
        let proof_mismatch = evaluate_execution_admission(&root, &model, &config_sha256);
        assert_eq!(
            proof_mismatch.effective_mode,
            RecipeExecutionMode::BoardGlobalSerial
        );
        assert_eq!(
            proof_mismatch.reason,
            RecipeAdmissionReason::ProofSha256Mismatch
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn missing_compatibility_binding_defaults_to_serial() {
        let admission = evaluate_execution_admission(
            Path::new("."),
            &model_with_binding(None),
            &"11".repeat(32),
        );
        assert_eq!(
            admission.effective_mode,
            RecipeExecutionMode::BoardGlobalSerial
        );
        assert_eq!(admission.reason, RecipeAdmissionReason::DefaultSerial);
    }
}
