use std::collections::BTreeSet;
use std::fs;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use darwin_node::protocol::NodeSyncTarget;
use serde::{Deserialize, Serialize};

use crate::allocation::{Allocation, CoreLedger, ModelFootprint, PlacementPolicy};
use crate::bundle::{build_dpk_bundle, Bundle, DpkBuildOptions, InputEdge};
use crate::dpk_archive::{copy_model_config, extract_model_config, ExtractedModelConfig};
use crate::recipe::{
    RecipeModelDocument, RecipePlacementPolicy, RecipeRegistry, RecipeRegistryDocument,
    RecipeSyncTarget, RECIPE_REGISTRY_FORMAT_VERSION,
};
use crate::registry::BundleRegistry;
use crate::{invalid_data, invalid_input, Result};

pub const INSTALL_FORMAT_VERSION: u32 = 1;
pub const INSTALL_REPORT_FORMAT_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum InstallPlacementPolicy {
    FirstFit,
    #[default]
    BestFit,
}

impl From<InstallPlacementPolicy> for PlacementPolicy {
    fn from(value: InstallPlacementPolicy) -> Self {
        match value {
            InstallPlacementPolicy::FirstFit => Self::FirstFit,
            InstallPlacementPolicy::BestFit => Self::BestFit,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct RegistryInstallManifest {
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
    pub placement_policy: InstallPlacementPolicy,
    pub sync_target: InstallSyncTarget,
    pub models: Vec<InstallModel>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct InstallSyncTarget {
    pub ip: String,
    pub port: u32,
    pub board_id: u16,
    pub node_id: u16,
}

#[derive(Clone, Debug, Deserialize)]
pub struct InstallModel {
    pub name: String,
    pub model_path: PathBuf,
    pub source: PathBuf,
    #[serde(default)]
    pub selector: Option<String>,
    #[serde(default)]
    pub task_id: Option<u32>,
    #[serde(default)]
    pub offset: Option<[u8; 2]>,
    #[serde(default)]
    pub placement_policy: Option<InstallPlacementPolicy>,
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
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct InstalledModel {
    pub name: String,
    pub model_path: PathBuf,
    pub source: PathBuf,
    pub selector: Option<String>,
    pub task_id: u32,
    pub offset: [u8; 2],
    pub used_cores: usize,
    pub bundle: PathBuf,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct RegistryInstallReport {
    pub format_version: u32,
    pub board_id: i64,
    pub registry: PathBuf,
    pub recipes: PathBuf,
    pub models: Vec<InstalledModel>,
}

#[derive(Serialize)]
struct GeneratedRegistry<'a> {
    format_version: u32,
    board_id: i64,
    models: Vec<GeneratedRegistryEntry<'a>>,
}

#[derive(Serialize)]
struct GeneratedRegistryEntry<'a> {
    model_path: &'a Path,
    bundle: &'a Path,
}

struct PreparedModel {
    spec: InstallModel,
    source_path: PathBuf,
    config: PreparedConfig,
    footprint: ModelFootprint,
    task_id: u32,
    allocation: Option<Allocation>,
}

enum PreparedConfig {
    Directory(PathBuf),
    Archive(ExtractedModelConfig),
}

impl PreparedConfig {
    fn path(&self) -> &Path {
        match self {
            Self::Directory(path) => path,
            Self::Archive(extracted) => extracted.path(),
        }
    }
}

struct StagingRoot {
    path: PathBuf,
}

impl Drop for StagingRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

pub fn install_registry(
    manifest_path: impl AsRef<Path>,
    output_root: impl AsRef<Path>,
) -> Result<RegistryInstallReport> {
    let manifest_path = manifest_path.as_ref();
    let output_root = output_root.as_ref();
    if output_root.exists() {
        return Err(invalid_input(format!(
            "registry output already exists: {}",
            output_root.display()
        )));
    }
    let manifest: RegistryInstallManifest = serde_json::from_slice(&fs::read(manifest_path)?)?;
    validate_manifest(&manifest)?;
    let sync_ip = manifest
        .sync_target
        .ip
        .parse::<Ipv4Addr>()
        .map_err(|error| {
            invalid_input(format!(
                "invalid sync_target.ip {:?}: {error}",
                manifest.sync_target.ip
            ))
        })?;
    let source_base = manifest_path.parent().unwrap_or_else(|| Path::new("."));
    let task_ids = assign_task_ids(&manifest.models)?;
    let mut prepared = manifest
        .models
        .iter()
        .cloned()
        .zip(task_ids)
        .map(|(spec, task_id)| prepare_model(source_base, spec, task_id))
        .collect::<Result<Vec<_>>>()?;

    allocate_models(&manifest, &mut prepared)?;

    let parent = output_root.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let staging = StagingRoot {
        path: create_staging_dir(parent, output_root.file_name())?,
    };
    let bundles_root = staging.path.join("bundles");
    fs::create_dir(&bundles_root)?;
    let configs_root = staging.path.join("configs");
    fs::create_dir(&configs_root)?;

    let mut installed = Vec::with_capacity(prepared.len());
    for model in &prepared {
        let allocation = model
            .allocation
            .as_ref()
            .expect("allocation pass covers every prepared model");
        let input_dma_port = model.spec.input_dma_port.unwrap_or(manifest.input_dma_port);
        let sync_target = sync_target(&manifest.sync_target, sync_ip, input_dma_port)?;
        let offset = [
            i32::from(allocation.offset[0]),
            i32::from(allocation.offset[1]),
        ];
        let input_source_coordinate = model.spec.input_source_coordinate.unwrap_or_else(|| {
            derive_input_source_coordinate(
                model.spec.input_edge,
                allocation.offset,
                &model.footprint,
            )
        });
        let relative_bundle = PathBuf::from("bundles").join(&model.spec.name);
        let bundle_root = staging.path.join(&relative_bundle);
        let relative_config = PathBuf::from("configs").join(&model.spec.name);
        let config_root = staging.path.join(&relative_config);
        copy_model_config(model.config.path(), &config_root)?;
        let options = DpkBuildOptions {
            name: model.spec.name.clone(),
            task_id: model.task_id,
            board_node_id: manifest.board_node_id,
            offset,
            input_edge: model.spec.input_edge,
            input_source_coordinate,
            input_dma_port,
            tick_count: model.spec.tick_count,
            drain_ticks: model.spec.drain_ticks,
            control_input_id: model.spec.control_input_id,
            verification_input_id: model.spec.verification_input_id,
            default_spike_type: model.spec.default_spike_type,
            tick_len_ms: model.spec.tick_len_ms.unwrap_or(manifest.tick_len_ms),
            sync_target,
        };
        let bundle = build_dpk_bundle(&config_root, &bundle_root, options)?;
        verify_installed_bundle(&bundle, model.task_id, allocation)?;
        installed.push(InstalledModel {
            name: model.spec.name.clone(),
            model_path: model.spec.model_path.clone(),
            source: model.source_path.clone(),
            selector: model.spec.selector.clone(),
            task_id: model.task_id,
            offset: allocation.offset,
            used_cores: allocation.cores.len(),
            bundle: relative_bundle,
        });
    }

    write_registry_files(&staging.path, &manifest, &prepared, &installed)?;
    BundleRegistry::load(staging.path.join("registry.json"))?;
    RecipeRegistry::load(staging.path.join("recipes.json"))?;
    if output_root.exists() {
        return Err(invalid_input(format!(
            "registry output appeared during install: {}",
            output_root.display()
        )));
    }
    fs::rename(&staging.path, output_root)?;

    let registry_path = output_root.join("registry.json");
    let recipes_path = output_root.join("recipes.json");
    BundleRegistry::load(&registry_path)?;
    RecipeRegistry::load(&recipes_path)?;
    Ok(RegistryInstallReport {
        format_version: INSTALL_REPORT_FORMAT_VERSION,
        board_id: manifest.board_id,
        registry: registry_path,
        recipes: recipes_path,
        models: installed,
    })
}

fn validate_manifest(manifest: &RegistryInstallManifest) -> Result<()> {
    if manifest.format_version != INSTALL_FORMAT_VERSION {
        return Err(invalid_data(format!(
            "unsupported registry install format {}, expected {INSTALL_FORMAT_VERSION}",
            manifest.format_version
        )));
    }
    if manifest.models.is_empty() {
        return Err(invalid_input("registry install manifest has no models"));
    }
    if manifest.input_dma_port >= 8 {
        return Err(invalid_input("default input_dma_port must be in 0..8"));
    }
    let mut names = BTreeSet::new();
    let mut aliases = BTreeSet::new();
    for model in &manifest.models {
        validate_model_name(&model.name)?;
        if !names.insert(model.name.clone()) {
            return Err(invalid_input(format!(
                "registry install repeats model name {:?}",
                model.name
            )));
        }
        if model.model_path.as_os_str().is_empty() {
            return Err(invalid_input(format!(
                "model {:?} has an empty model_path",
                model.name
            )));
        }
        let alias = trim_path(&model.model_path);
        if !aliases.insert(alias.clone()) {
            return Err(invalid_input(format!(
                "registry install repeats model_path alias {alias:?}"
            )));
        }
        if model.drain_ticks >= model.tick_count {
            return Err(invalid_input(format!(
                "model {:?} drain_ticks must be smaller than tick_count",
                model.name
            )));
        }
        if model.input_dma_port.is_some_and(|port| port >= 8) {
            return Err(invalid_input(format!(
                "model {:?} input_dma_port must be in 0..8",
                model.name
            )));
        }
    }
    Ok(())
}

fn assign_task_ids(models: &[InstallModel]) -> Result<Vec<u32>> {
    let mut used = BTreeSet::new();
    for model in models {
        if let Some(task_id) = model.task_id {
            validate_task_id(task_id)?;
            if !used.insert(task_id) {
                return Err(invalid_input(format!(
                    "registry install repeats task ID {task_id}"
                )));
            }
        }
    }
    let mut next = 1_u32;
    models
        .iter()
        .map(|model| {
            if let Some(task_id) = model.task_id {
                return Ok(task_id);
            }
            while used.contains(&next) && next <= 0x1fff {
                next += 1;
            }
            validate_task_id(next)?;
            let task_id = next;
            used.insert(task_id);
            next += 1;
            Ok(task_id)
        })
        .collect()
}

fn prepare_model(base: &Path, spec: InstallModel, task_id: u32) -> Result<PreparedModel> {
    let source_path = resolve_relative(base, &spec.source);
    let config = if source_path.is_dir() {
        if spec.selector.is_some() {
            return Err(invalid_input(format!(
                "model {:?} sets selector for directory source {}",
                spec.name,
                source_path.display()
            )));
        }
        PreparedConfig::Directory(fs::canonicalize(&source_path).map_err(|error| {
            invalid_input(format!(
                "cannot open model source {}: {error}",
                source_path.display()
            ))
        })?)
    } else {
        PreparedConfig::Archive(extract_model_config(
            &source_path,
            spec.selector.as_deref(),
        )?)
    };
    let footprint = ModelFootprint::load(&config.path().join("neuromorphic_grid.json"))?;
    Ok(PreparedModel {
        spec,
        source_path,
        config,
        footprint,
        task_id,
        allocation: None,
    })
}

fn allocate_models(manifest: &RegistryInstallManifest, models: &mut [PreparedModel]) -> Result<()> {
    let mut ledger = CoreLedger::darwin3();
    for model in models
        .iter_mut()
        .filter(|model| model.spec.offset.is_some())
    {
        let offset = model.spec.offset.expect("filtered explicit offset");
        model.allocation = Some(ledger.reserve_explicit_at_boundary(
            model.task_id,
            &model.footprint,
            offset,
            model.spec.input_edge.placement_boundary(),
        )?);
    }
    let mut automatic = models
        .iter()
        .enumerate()
        .filter(|(_, model)| model.spec.offset.is_none())
        .map(|(index, model)| {
            (
                index,
                model.footprint.used_core_count(),
                usize::from(model.footprint.width()) * usize::from(model.footprint.height()),
            )
        })
        .collect::<Vec<_>>();
    automatic.sort_by(|left, right| {
        right
            .1
            .cmp(&left.1)
            .then_with(|| right.2.cmp(&left.2))
            .then_with(|| left.0.cmp(&right.0))
    });
    for (index, _, _) in automatic {
        let model = &mut models[index];
        let policy = model
            .spec
            .placement_policy
            .unwrap_or(manifest.placement_policy);
        model.allocation = Some(ledger.allocate_at_boundary(
            model.task_id,
            &model.footprint,
            policy.into(),
            model.spec.input_edge.placement_boundary(),
        )?);
    }
    Ok(())
}

fn sync_target(
    source: &InstallSyncTarget,
    ip: Ipv4Addr,
    input_dma_port: u32,
) -> Result<NodeSyncTarget> {
    let mut dma_port = [0_u8; 8];
    let index = usize::try_from(input_dma_port)?;
    *dma_port
        .get_mut(index)
        .ok_or_else(|| invalid_input(format!("input DMA port {input_dma_port} exceeds 0..7")))? = 1;
    Ok(NodeSyncTarget {
        sync_ip_addr: u32::from_le_bytes(ip.octets()),
        sync_port: source.port,
        board_id: source.board_id,
        node_id: source.node_id,
        dma_port,
    })
}

fn derive_input_source_coordinate(
    edge: InputEdge,
    offset: [u8; 2],
    footprint: &ModelFootprint,
) -> i32 {
    edge.adjacent_source_coordinate(offset, footprint)
}

fn verify_installed_bundle(bundle: &Bundle, task_id: u32, allocation: &Allocation) -> Result<()> {
    if bundle.manifest.task_id != task_id {
        return Err(invalid_data(format!(
            "generated bundle task {} differs from allocation task {task_id}",
            bundle.manifest.task_id
        )));
    }
    let bundle_offset = [
        u8::try_from(bundle.manifest.offset[0])?,
        u8::try_from(bundle.manifest.offset[1])?,
    ];
    if bundle_offset != allocation.offset {
        return Err(invalid_data(format!(
            "generated bundle offset {bundle_offset:?} differs from allocation {:?}",
            allocation.offset
        )));
    }
    Ok(())
}

fn write_registry_files(
    staging_root: &Path,
    manifest: &RegistryInstallManifest,
    prepared: &[PreparedModel],
    installed: &[InstalledModel],
) -> Result<()> {
    let registry = GeneratedRegistry {
        format_version: crate::registry::REGISTRY_FORMAT_VERSION,
        board_id: manifest.board_id,
        models: installed
            .iter()
            .map(|model| GeneratedRegistryEntry {
                model_path: &model.model_path,
                bundle: &model.bundle,
            })
            .collect(),
    };
    fs::write(
        staging_root.join("registry.json"),
        serde_json::to_vec_pretty(&registry)?,
    )?;
    let recipes = RecipeRegistryDocument {
        format_version: RECIPE_REGISTRY_FORMAT_VERSION,
        board_id: manifest.board_id,
        board_node_id: manifest.board_node_id,
        input_dma_port: manifest.input_dma_port,
        tick_len_ms: manifest.tick_len_ms,
        placement_policy: recipe_policy(manifest.placement_policy),
        sync_target: RecipeSyncTarget {
            ip: manifest.sync_target.ip.clone(),
            port: manifest.sync_target.port,
            board_id: manifest.sync_target.board_id,
            node_id: manifest.sync_target.node_id,
        },
        models: prepared
            .iter()
            .map(|model| RecipeModelDocument {
                name: model.spec.name.clone(),
                model_path: model.spec.model_path.clone(),
                config: PathBuf::from("configs").join(&model.spec.name),
                preferred_task_id: Some(model.task_id),
                fixed_offset: model.spec.offset,
                placement_policy: model.spec.placement_policy.map(recipe_policy),
                input_edge: model.spec.input_edge,
                input_source_coordinate: model.spec.input_source_coordinate,
                input_dma_port: model.spec.input_dma_port,
                tick_count: model.spec.tick_count,
                drain_ticks: model.spec.drain_ticks,
                control_input_id: model.spec.control_input_id,
                verification_input_id: model.spec.verification_input_id,
                default_spike_type: model.spec.default_spike_type,
                tick_len_ms: model.spec.tick_len_ms,
                compatibility: None,
                tick_domain: None,
            })
            .collect(),
    };
    fs::write(
        staging_root.join("recipes.json"),
        serde_json::to_vec_pretty(&recipes)?,
    )?;
    let report = RegistryInstallReport {
        format_version: INSTALL_REPORT_FORMAT_VERSION,
        board_id: manifest.board_id,
        registry: PathBuf::from("registry.json"),
        recipes: PathBuf::from("recipes.json"),
        models: installed.to_vec(),
    };
    fs::write(
        staging_root.join("install-report.json"),
        serde_json::to_vec_pretty(&report)?,
    )?;
    Ok(())
}

fn recipe_policy(policy: InstallPlacementPolicy) -> RecipePlacementPolicy {
    match policy {
        InstallPlacementPolicy::FirstFit => RecipePlacementPolicy::FirstFit,
        InstallPlacementPolicy::BestFit => RecipePlacementPolicy::BestFit,
    }
}

fn create_staging_dir(parent: &Path, output_name: Option<&std::ffi::OsStr>) -> Result<PathBuf> {
    let output_name = output_name
        .and_then(|name| name.to_str())
        .unwrap_or("registry");
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| invalid_data(format!("system clock before Unix epoch: {error}")))?
        .as_nanos();
    for attempt in 0..100_u32 {
        let path = parent.join(format!(
            ".{output_name}.staging-{}-{nanos}-{attempt}",
            std::process::id()
        ));
        match fs::create_dir(&path) {
            Ok(()) => return Ok(path),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(invalid_data(
        "could not allocate registry staging directory",
    ))
}

fn validate_model_name(name: &str) -> Result<()> {
    if name.is_empty()
        || matches!(name, "." | "..")
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(invalid_input(format!(
            "unsafe registry model name {name:?}; use ASCII letters, digits, '.', '_' or '-'"
        )));
    }
    Ok(())
}

fn validate_task_id(task_id: u32) -> Result<()> {
    if !(1..=0x1fff).contains(&task_id) {
        return Err(invalid_input(format!(
            "task ID {task_id} is outside 1..=8191"
        )));
    }
    Ok(())
}

fn resolve_relative(base: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    }
}

fn trim_path(path: &Path) -> String {
    let text = path.to_string_lossy();
    let trimmed = text.trim_end_matches('/');
    if trimmed.is_empty() {
        "/".to_string()
    } else {
        trimmed.to_string()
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
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    fn model(name: &str, task_id: Option<u32>, offset: Option<[u8; 2]>) -> InstallModel {
        InstallModel {
            name: name.to_string(),
            model_path: PathBuf::from(format!("/{name}")),
            source: PathBuf::from(format!("/{name}.dpk")),
            selector: None,
            task_id,
            offset,
            placement_policy: None,
            input_edge: InputEdge::Top,
            input_source_coordinate: None,
            input_dma_port: None,
            tick_count: 10,
            drain_ticks: 2,
            control_input_id: None,
            verification_input_id: 0,
            default_spike_type: 0,
            tick_len_ms: None,
        }
    }

    fn test_dir(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "darwin-cluster-installer-{label}-{}-{}",
            std::process::id(),
            TEST_COUNTER.fetch_add(1, Ordering::Relaxed)
        ))
    }

    #[test]
    fn assigns_explicit_ids_before_filling_smallest_gaps() {
        let models = vec![
            model("auto-a", None, None),
            model("explicit", Some(1), None),
            model("auto-b", None, None),
            model("explicit-4", Some(4), None),
        ];
        assert_eq!(assign_task_ids(&models).unwrap(), [2, 1, 3, 4]);
    }

    #[test]
    fn rejects_unsafe_names_duplicate_aliases_and_task_ids() {
        assert!(validate_model_name("../escape").is_err());
        let mut duplicate_alias = model("a", None, None);
        duplicate_alias.model_path = PathBuf::from("/same/");
        let mut duplicate_alias_2 = model("b", None, None);
        duplicate_alias_2.model_path = PathBuf::from("/same");
        let manifest = RegistryInstallManifest {
            format_version: INSTALL_FORMAT_VERSION,
            board_id: 0,
            board_node_id: 0,
            input_dma_port: 2,
            tick_len_ms: 1,
            placement_policy: InstallPlacementPolicy::BestFit,
            sync_target: InstallSyncTarget {
                ip: "127.0.0.1".to_string(),
                port: 9217,
                board_id: 0,
                node_id: 0,
            },
            models: vec![duplicate_alias, duplicate_alias_2],
        };
        assert!(validate_manifest(&manifest).is_err());
        assert!(assign_task_ids(&[model("a", Some(3), None), model("b", Some(3), None)]).is_err());
    }

    #[test]
    fn failed_install_removes_staging_and_never_publishes_output() {
        let root = test_dir("rollback");
        let source = root.join("incomplete-model");
        let output = root.join("installed");
        fs::create_dir_all(&source).unwrap();
        fs::write(
            source.join("neuromorphic_grid.json"),
            br#"{"DimensionX":1,"DimensionY":1,"CoreUsageList":[1]}"#,
        )
        .unwrap();
        let manifest_path = root.join("install.json");
        fs::write(
            &manifest_path,
            format!(
                r#"{{
                    "format_version": 1,
                    "sync_target": {{"ip":"127.0.0.1","port":9217,"board_id":0,"node_id":0}},
                    "models": [{{
                        "name":"broken",
                        "model_path":"/broken",
                        "source":"{}",
                        "offset":[4,1],
                        "tick_count":2,
                        "drain_ticks":1,
                        "verification_input_id":0
                    }}]
                }}"#,
                source.display()
            ),
        )
        .unwrap();

        assert!(install_registry(&manifest_path, &output).is_err());
        assert!(!output.exists());
        let leftovers = fs::read_dir(&root)
            .unwrap()
            .filter_map(std::result::Result::ok)
            .filter(|entry| entry.file_name().to_string_lossy().contains(".staging-"))
            .count();
        assert_eq!(leftovers, 0);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn rejects_archive_selector_for_directory_source() {
        let root = test_dir("directory-selector");
        fs::create_dir_all(&root).unwrap();
        let mut spec = model("directory", None, None);
        spec.source = root.clone();
        spec.selector = Some("nested/config".to_string());

        let error = match prepare_model(Path::new("."), spec, 1) {
            Ok(_) => panic!("directory source with an archive selector must fail"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("selector for directory source"));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn explicit_placements_are_reserved_before_automatic_models() {
        let manifest = RegistryInstallManifest {
            format_version: INSTALL_FORMAT_VERSION,
            board_id: 0,
            board_node_id: 0,
            input_dma_port: 2,
            tick_len_ms: 1,
            placement_policy: InstallPlacementPolicy::FirstFit,
            sync_target: InstallSyncTarget {
                ip: "127.0.0.1".to_string(),
                port: 9217,
                board_id: 0,
                node_id: 0,
            },
            models: Vec::new(),
        };
        let footprint = ModelFootprint::full_rectangle(4, 2).unwrap();
        let mut prepared = vec![
            PreparedModel {
                spec: model("auto", None, None),
                source_path: PathBuf::from("/auto"),
                config: PreparedConfig::Directory(PathBuf::from("/auto")),
                footprint: footprint.clone(),
                task_id: 1,
                allocation: None,
            },
            PreparedModel {
                spec: model("fixed", Some(2), Some([4, 0])),
                source_path: PathBuf::from("/fixed"),
                config: PreparedConfig::Directory(PathBuf::from("/fixed")),
                footprint,
                task_id: 2,
                allocation: None,
            },
        ];

        allocate_models(&manifest, &mut prepared).unwrap();
        assert_eq!(prepared[1].allocation.as_ref().unwrap().offset, [4, 0]);
        assert_ne!(prepared[0].allocation.as_ref().unwrap().offset, [4, 0]);
        assert!(prepared[0]
            .allocation
            .as_ref()
            .unwrap()
            .cores
            .iter()
            .all(|core| !prepared[1]
                .allocation
                .as_ref()
                .unwrap()
                .cores
                .contains(core)));
    }
}
