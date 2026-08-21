use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::digest::sha256_tree;
use crate::registry::{BundleRegistry, RegisteredBundle};
use crate::{invalid_data, invalid_input, Result};

pub const REGISTRY_CATALOG_FORMAT_VERSION: u32 = 1;
pub const REGISTRY_CATALOG_FILE: &str = "catalog.json";
const REGISTRY_CATALOG_LOCK: &str = "catalog.lock";
const REGISTRY_VERSIONS_DIR: &str = "versions";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RegistryCatalogVersion {
    pub version: String,
    pub root: PathBuf,
    pub artifact_sha256: String,
    pub installed_at_unix_ms: u64,
    pub model_paths: Vec<PathBuf>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RegistryCatalogDocument {
    pub format_version: u32,
    pub board_id: i64,
    pub generation: u64,
    pub active_version: String,
    pub versions: Vec<RegistryCatalogVersion>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct RegistryCatalogInstallResult {
    pub version: String,
    pub artifact_sha256: String,
    pub model_count: usize,
    pub active_version: String,
    pub generation: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct RegistryCatalogUninstallResult {
    pub version: String,
    pub generation: u64,
    pub cleanup_error: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RegistryArtifactIdentity {
    pub version: String,
    pub artifact_sha256: String,
}

pub(crate) struct CatalogRegistration {
    pub identity: RegistryArtifactIdentity,
    pub registration: RegisteredBundle,
}

pub struct RegistryCatalog {
    root: PathBuf,
    lock: File,
    document: RegistryCatalogDocument,
    registries: BTreeMap<String, BundleRegistry>,
}

impl RegistryCatalog {
    pub fn create_from_candidate(
        root: impl AsRef<Path>,
        version: &str,
        candidate_root: impl AsRef<Path>,
    ) -> Result<Self> {
        validate_version(version)?;
        let root = root.as_ref();
        if root.exists() {
            return Err(invalid_input(format!(
                "registry catalog root already exists: {}",
                root.display()
            )));
        }
        let parent = root.parent().unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent)?;
        let staging = create_unique_directory(parent, root.file_name(), "catalog")?;
        let mut guard = DirectoryGuard::new(staging.clone());
        let versions_root = staging.join(REGISTRY_VERSIONS_DIR);
        fs::create_dir(&versions_root)?;
        let version_root = versions_root.join(version);
        let (registry, artifact_sha256) =
            copy_and_verify_candidate(candidate_root.as_ref(), &version_root)?;
        let document = RegistryCatalogDocument {
            format_version: REGISTRY_CATALOG_FORMAT_VERSION,
            board_id: registry.board_id(),
            generation: 1,
            active_version: version.to_string(),
            versions: vec![version_record(version, &registry, artifact_sha256)?],
        };
        validate_document(&document)?;
        persist_document(&staging.join(REGISTRY_CATALOG_FILE), &document)?;
        File::open(&versions_root)?.sync_all()?;
        fs::rename(&staging, root)?;
        guard.disarm();
        File::open(parent)?.sync_all()?;
        Self::open(root)
    }

    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root = fs::canonicalize(root.as_ref())?;
        if !root.is_dir() {
            return Err(invalid_input(format!(
                "registry catalog root is not a directory: {}",
                root.display()
            )));
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join(REGISTRY_CATALOG_LOCK))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(invalid_input(format!(
                    "registry catalog is already owned by another Cluster: {}",
                    root.display()
                )))
            }
            Err(std::fs::TryLockError::Error(error)) => return Err(error.into()),
        }
        cleanup_document_staging(&root)?;
        let document = load_registry_catalog(&root)?;
        cleanup_unreferenced_versions(&root, &document)?;
        let registries = load_registries(&root, &document)?;
        Ok(Self {
            root,
            lock,
            document,
            registries,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn document(&self) -> &RegistryCatalogDocument {
        &self.document
    }

    pub fn board_id(&self) -> i64 {
        self.document.board_id
    }

    pub fn board_node_id(&self) -> u32 {
        self.active_registry().board_node_id()
    }

    pub fn active_version(&self) -> &str {
        &self.document.active_version
    }

    pub fn active_model_count(&self) -> usize {
        self.active_registry().len()
    }

    pub fn active_task_ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.active_registry().task_ids()
    }

    pub fn install_from_candidate(
        &mut self,
        version: &str,
        candidate_root: impl AsRef<Path>,
        activate: bool,
    ) -> Result<RegistryCatalogInstallResult> {
        validate_version(version)?;
        if self.registries.contains_key(version) {
            return Err(invalid_input(format!(
                "registry catalog already contains version {version:?}"
            )));
        }
        let versions_root = self.root.join(REGISTRY_VERSIONS_DIR);
        let final_root = versions_root.join(version);
        if final_root.exists() {
            return Err(invalid_input(format!(
                "registry catalog version path already exists: {}",
                final_root.display()
            )));
        }
        let staging = create_unique_directory(
            &versions_root,
            Some(std::ffi::OsStr::new(version)),
            "version",
        )?;
        let mut guard = DirectoryGuard::new(staging.clone());
        let (staged_registry, artifact_sha256) =
            copy_and_verify_candidate(candidate_root.as_ref(), &staging)?;
        self.validate_registry_identity(&staged_registry)?;
        fs::rename(&staging, &final_root)?;
        guard.set_path(final_root.clone());
        File::open(&versions_root)?.sync_all()?;

        let registry = BundleRegistry::load(final_root.join("registry.json"))?;
        registry.validate_owned_by(&final_root)?;
        self.validate_registry_identity(&registry)?;
        if sha256_tree(&final_root)? != artifact_sha256 {
            return Err(invalid_data(
                "registry artifact changed while publishing its version",
            ));
        }
        let mut next = self.document.clone();
        next.versions
            .push(version_record(version, &registry, artifact_sha256.clone())?);
        next.versions
            .sort_by(|left, right| left.version.cmp(&right.version));
        if activate {
            next.active_version = version.to_string();
        }
        bump_generation(&mut next)?;
        persist_document(&self.root.join(REGISTRY_CATALOG_FILE), &next)?;
        self.document = next;
        self.registries.insert(version.to_string(), registry);
        guard.disarm();
        Ok(RegistryCatalogInstallResult {
            version: version.to_string(),
            artifact_sha256,
            model_count: staged_registry.len(),
            active_version: self.document.active_version.clone(),
            generation: self.document.generation,
        })
    }

    pub fn activate(&mut self, version: &str) -> Result<()> {
        if !self.registries.contains_key(version) {
            return Err(invalid_input(format!(
                "registry catalog has no version {version:?}"
            )));
        }
        if self.document.active_version == version {
            return Ok(());
        }
        let mut next = self.document.clone();
        next.active_version = version.to_string();
        bump_generation(&mut next)?;
        persist_document(&self.root.join(REGISTRY_CATALOG_FILE), &next)?;
        self.document = next;
        Ok(())
    }

    pub fn uninstall(
        &mut self,
        version: &str,
        referenced_versions: &BTreeSet<String>,
    ) -> Result<RegistryCatalogUninstallResult> {
        if self.document.active_version == version {
            return Err(invalid_input(format!(
                "cannot uninstall active registry version {version:?}; activate another version first"
            )));
        }
        if referenced_versions.contains(version) {
            return Err(invalid_input(format!(
                "cannot uninstall registry version {version:?}; an active or journaled task still references it"
            )));
        }
        let index = self
            .document
            .versions
            .iter()
            .position(|entry| entry.version == version)
            .ok_or_else(|| invalid_input(format!("registry catalog has no version {version:?}")))?;
        let version_root = self.version_root(version)?;
        let mut next = self.document.clone();
        next.versions.remove(index);
        bump_generation(&mut next)?;
        persist_document(&self.root.join(REGISTRY_CATALOG_FILE), &next)?;
        self.document = next;
        self.registries.remove(version);
        let cleanup_error = fs::remove_dir_all(&version_root)
            .err()
            .map(|error| error.to_string());
        let _ = File::open(self.root.join(REGISTRY_VERSIONS_DIR)).and_then(|dir| dir.sync_all());
        Ok(RegistryCatalogUninstallResult {
            version: version.to_string(),
            generation: self.document.generation,
            cleanup_error,
        })
    }

    pub(crate) fn find_active(&self, model_path: &Path) -> Option<CatalogRegistration> {
        let version = self.active_version();
        let record = self.version_record(version)?;
        let registration = self.active_registry().find(model_path)?.clone();
        Some(CatalogRegistration {
            identity: RegistryArtifactIdentity {
                version: version.to_string(),
                artifact_sha256: record.artifact_sha256.clone(),
            },
            registration,
        })
    }

    pub fn version_for_bundle_root(&self, bundle_root: &Path) -> Option<&str> {
        self.document.versions.iter().find_map(|version| {
            let root = self.root.join(&version.root);
            if bundle_root.starts_with(&root) {
                Some(version.version.as_str())
            } else {
                None
            }
        })
    }

    pub fn version_root(&self, version: &str) -> Result<PathBuf> {
        let record = self
            .version_record(version)
            .ok_or_else(|| invalid_input(format!("registry catalog has no version {version:?}")))?;
        Ok(self.root.join(&record.root))
    }

    fn active_registry(&self) -> &BundleRegistry {
        self.registries
            .get(&self.document.active_version)
            .expect("validated catalog always loads its active registry")
    }

    fn version_record(&self, version: &str) -> Option<&RegistryCatalogVersion> {
        self.document
            .versions
            .iter()
            .find(|entry| entry.version == version)
    }

    fn validate_registry_identity(&self, registry: &BundleRegistry) -> Result<()> {
        if registry.board_id() != self.board_id() {
            return Err(invalid_input(format!(
                "registry version owns board {}, catalog owns board {}",
                registry.board_id(),
                self.board_id()
            )));
        }
        if registry.board_node_id() != self.board_node_id() {
            return Err(invalid_input(format!(
                "registry version targets board_node_id {}, catalog targets {}",
                registry.board_node_id(),
                self.board_node_id()
            )));
        }
        Ok(())
    }
}

impl Drop for RegistryCatalog {
    fn drop(&mut self) {
        let _ = self.lock.unlock();
    }
}

pub fn load_registry_catalog(root: impl AsRef<Path>) -> Result<RegistryCatalogDocument> {
    let path = root.as_ref().join(REGISTRY_CATALOG_FILE);
    let document: RegistryCatalogDocument = serde_json::from_slice(&fs::read(&path)?)?;
    validate_document(&document)?;
    Ok(document)
}

fn load_registries(
    root: &Path,
    document: &RegistryCatalogDocument,
) -> Result<BTreeMap<String, BundleRegistry>> {
    let mut registries = BTreeMap::new();
    let mut board_node_id = None;
    for version in &document.versions {
        let version_root = root.join(&version.root);
        let registry = BundleRegistry::load(version_root.join("registry.json"))?;
        registry.validate_owned_by(&version_root)?;
        if registry.board_id() != document.board_id {
            return Err(invalid_data(format!(
                "registry version {:?} owns board {}, catalog owns {}",
                version.version,
                registry.board_id(),
                document.board_id
            )));
        }
        if board_node_id.is_some_and(|expected| registry.board_node_id() != expected) {
            return Err(invalid_data(format!(
                "registry version {:?} targets a different board_node_id",
                version.version
            )));
        }
        board_node_id = Some(registry.board_node_id());
        let model_paths = registry
            .model_paths()
            .map(Path::to_path_buf)
            .collect::<Vec<_>>();
        if model_paths != version.model_paths {
            return Err(invalid_data(format!(
                "registry version {:?} model aliases differ from catalog metadata",
                version.version
            )));
        }
        let digest = sha256_tree(&version_root)?;
        if digest != version.artifact_sha256 {
            return Err(invalid_data(format!(
                "registry version {:?} digest mismatch: catalog={}, actual={digest}",
                version.version, version.artifact_sha256
            )));
        }
        registries.insert(version.version.clone(), registry);
    }
    Ok(registries)
}

fn copy_and_verify_candidate(
    candidate_root: &Path,
    destination_root: &Path,
) -> Result<(BundleRegistry, String)> {
    if !candidate_root.is_dir() {
        return Err(invalid_input(format!(
            "registry candidate is not a directory: {}",
            candidate_root.display()
        )));
    }
    let candidate_registry = BundleRegistry::load(candidate_root.join("registry.json"))?;
    candidate_registry.validate_owned_by(candidate_root)?;
    let before = sha256_tree(candidate_root)?;
    if destination_root.exists() {
        if fs::read_dir(destination_root)?.next().is_some() {
            return Err(invalid_input(format!(
                "registry catalog staging directory is not empty: {}",
                destination_root.display()
            )));
        }
        copy_tree_entries(candidate_root, destination_root)?;
        File::open(destination_root)?.sync_all()?;
    } else {
        copy_tree(candidate_root, destination_root)?;
    }
    let after = sha256_tree(candidate_root)?;
    let copied = sha256_tree(destination_root)?;
    if before != after || before != copied {
        return Err(invalid_data(
            "registry candidate changed while it was copied into the catalog",
        ));
    }
    let copied_registry = BundleRegistry::load(destination_root.join("registry.json"))?;
    copied_registry.validate_owned_by(destination_root)?;
    Ok((copied_registry, copied))
}

fn copy_tree(source: &Path, destination: &Path) -> Result<()> {
    fs::create_dir(destination)?;
    copy_tree_entries(source, destination)?;
    File::open(destination)?.sync_all()?;
    Ok(())
}

fn copy_tree_entries(source: &Path, destination: &Path) -> Result<()> {
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let source_path = entry.path();
        let destination_path = destination.join(entry.file_name());
        if file_type.is_symlink() {
            return Err(invalid_input(format!(
                "registry candidate contains symbolic link {}",
                source_path.display()
            )));
        }
        if file_type.is_dir() {
            copy_tree(&source_path, &destination_path)?;
        } else if file_type.is_file() {
            fs::copy(&source_path, &destination_path)?;
            File::open(&destination_path)?.sync_all()?;
        } else {
            return Err(invalid_input(format!(
                "registry candidate contains unsupported entry {}",
                source_path.display()
            )));
        }
    }
    Ok(())
}

fn version_record(
    version: &str,
    registry: &BundleRegistry,
    artifact_sha256: String,
) -> Result<RegistryCatalogVersion> {
    Ok(RegistryCatalogVersion {
        version: version.to_string(),
        root: PathBuf::from(REGISTRY_VERSIONS_DIR).join(version),
        artifact_sha256,
        installed_at_unix_ms: unix_time_ms()?,
        model_paths: registry.model_paths().map(Path::to_path_buf).collect(),
    })
}

fn validate_document(document: &RegistryCatalogDocument) -> Result<()> {
    if document.format_version != REGISTRY_CATALOG_FORMAT_VERSION {
        return Err(invalid_data(format!(
            "unsupported registry catalog format {}, expected {REGISTRY_CATALOG_FORMAT_VERSION}",
            document.format_version
        )));
    }
    if document.versions.is_empty() {
        return Err(invalid_data("registry catalog contains no versions"));
    }
    let mut versions = BTreeSet::new();
    let mut previous = None;
    for version in &document.versions {
        validate_version(&version.version)?;
        if !versions.insert(version.version.clone()) {
            return Err(invalid_data(format!(
                "registry catalog repeats version {:?}",
                version.version
            )));
        }
        if previous.is_some_and(|value: &str| version.version.as_str() <= value) {
            return Err(invalid_data("registry catalog versions are not sorted"));
        }
        previous = Some(version.version.as_str());
        if version.root != PathBuf::from(REGISTRY_VERSIONS_DIR).join(&version.version) {
            return Err(invalid_data(format!(
                "registry version {:?} has unsafe root {}",
                version.version,
                version.root.display()
            )));
        }
        if !is_sha256(&version.artifact_sha256) {
            return Err(invalid_data(format!(
                "registry version {:?} has invalid artifact digest",
                version.version
            )));
        }
        if version.model_paths.is_empty()
            || version
                .model_paths
                .iter()
                .any(|path| path.as_os_str().is_empty())
        {
            return Err(invalid_data(format!(
                "registry version {:?} has no valid model aliases",
                version.version
            )));
        }
    }
    if !versions.contains(&document.active_version) {
        return Err(invalid_data(format!(
            "active registry version {:?} is absent from catalog",
            document.active_version
        )));
    }
    Ok(())
}

fn validate_version(version: &str) -> Result<()> {
    if version.is_empty()
        || version.len() > 128
        || !version.as_bytes()[0].is_ascii_alphanumeric()
        || !version
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(invalid_input(format!(
            "unsafe registry version {version:?}; use 1..=128 ASCII letters, digits, '.', '_' or '-' and start with alphanumeric"
        )));
    }
    Ok(())
}

fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn bump_generation(document: &mut RegistryCatalogDocument) -> Result<()> {
    document.generation = document
        .generation
        .checked_add(1)
        .ok_or_else(|| invalid_data("registry catalog generation overflows u64"))?;
    validate_document(document)
}

fn persist_document(path: &Path, document: &RegistryCatalogDocument) -> Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| invalid_input("registry catalog path has no UTF-8 file name"))?;
    let bytes = serde_json::to_vec_pretty(document)?;
    for attempt in 0..100_u32 {
        let staging = parent.join(format!(
            ".{file_name}.staging-{}-{}-{attempt}",
            std::process::id(),
            unix_time_nanos()?
        ));
        let mut file = match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&staging)
        {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        };
        let mut guard = FileGuard::new(staging.clone());
        file.write_all(&bytes)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        drop(file);
        fs::rename(&staging, path)?;
        guard.disarm();
        File::open(parent)?.sync_all()?;
        return Ok(());
    }
    Err(invalid_data(
        "could not allocate registry catalog staging file",
    ))
}

fn cleanup_document_staging(root: &Path) -> Result<()> {
    let prefix = format!(".{REGISTRY_CATALOG_FILE}.staging-");
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        if entry.file_type()?.is_file()
            && entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with(&prefix))
        {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

fn cleanup_unreferenced_versions(root: &Path, document: &RegistryCatalogDocument) -> Result<()> {
    let versions_root = root.join(REGISTRY_VERSIONS_DIR);
    if !versions_root.is_dir() {
        return Err(invalid_data(format!(
            "registry catalog versions directory is missing: {}",
            versions_root.display()
        )));
    }
    let referenced = document
        .versions
        .iter()
        .map(|version| version.version.as_str())
        .collect::<BTreeSet<_>>();
    for entry in fs::read_dir(&versions_root)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or_else(|| invalid_data("registry catalog contains non-UTF-8 version entry"))?;
        if referenced.contains(name) {
            continue;
        }
        if entry.file_type()?.is_dir() && (validate_version(name).is_ok() || name.starts_with('.'))
        {
            fs::remove_dir_all(entry.path())?;
        } else {
            return Err(invalid_data(format!(
                "registry catalog contains unmanaged version entry {name:?}"
            )));
        }
    }
    Ok(())
}

fn create_unique_directory(
    parent: &Path,
    name: Option<&std::ffi::OsStr>,
    kind: &str,
) -> Result<PathBuf> {
    let name = name.and_then(|name| name.to_str()).unwrap_or("registry");
    let nanos = unix_time_nanos()?;
    for attempt in 0..100_u32 {
        let path = parent.join(format!(
            ".{name}.{kind}.staging-{}-{nanos}-{attempt}",
            std::process::id()
        ));
        match fs::create_dir(&path) {
            Ok(()) => return Ok(path),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(invalid_data(format!(
        "could not allocate registry {kind} staging directory"
    )))
}

fn unix_time_ms() -> Result<u64> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| invalid_data(format!("system clock before Unix epoch: {error}")))?
        .as_millis();
    u64::try_from(millis).map_err(Into::into)
}

fn unix_time_nanos() -> Result<u128> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| invalid_data(format!("system clock before Unix epoch: {error}")))?
        .as_nanos())
}

struct DirectoryGuard {
    path: Option<PathBuf>,
}

impl DirectoryGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn set_path(&mut self, path: PathBuf) {
        self.path = Some(path);
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for DirectoryGuard {
    fn drop(&mut self) {
        if let Some(path) = &self.path {
            let _ = fs::remove_dir_all(path);
        }
    }
}

struct FileGuard {
    path: Option<PathBuf>,
}

impl FileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for FileGuard {
    fn drop(&mut self) {
        if let Some(path) = &self.path {
            let _ = fs::remove_file(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    fn test_dir(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "darwin-registry-catalog-{label}-{}-{}",
            std::process::id(),
            TEST_COUNTER.fetch_add(1, Ordering::Relaxed)
        ))
    }

    fn make_candidate(root: &Path, model_path: &str) {
        fs::create_dir_all(root.join("bundles")).unwrap();
        let fixture = crate::test_support::controlled_bundle();
        copy_tree(fixture.root(), &root.join("bundles/fanout")).unwrap();
        fs::write(
            root.join("registry.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "format_version": 1,
                "board_id": 0,
                "models": [{"model_path": model_path, "bundle": "bundles/fanout"}]
            }))
            .unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn creates_switches_and_uninstalls_immutable_versions() {
        let root = test_dir("lifecycle");
        let first = test_dir("candidate-v1");
        let second = test_dir("candidate-v2");
        make_candidate(&first, "/models/fanout-v1");
        make_candidate(&second, "/models/fanout-v2");

        let mut catalog = RegistryCatalog::create_from_candidate(&root, "v1", &first).unwrap();
        assert_eq!(catalog.active_version(), "v1");
        assert!(catalog
            .find_active(Path::new("/models/fanout-v1"))
            .is_some());
        let installed = catalog
            .install_from_candidate("v2", &second, false)
            .unwrap();
        assert_eq!(installed.active_version, "v1");
        assert_eq!(installed.model_count, 1);
        assert!(catalog.uninstall("v1", &BTreeSet::new()).is_err());

        catalog.activate("v2").unwrap();
        assert!(catalog
            .find_active(Path::new("/models/fanout-v2"))
            .is_some());
        let mut references = BTreeSet::from(["v1".to_string()]);
        assert!(catalog.uninstall("v1", &references).is_err());
        references.clear();
        let removed = catalog.uninstall("v1", &references).unwrap();
        assert_eq!(removed.cleanup_error, None);
        assert!(!root.join("versions/v1").exists());
        assert_eq!(catalog.document().versions.len(), 1);

        drop(catalog);
        let reopened = RegistryCatalog::open(&root).unwrap();
        assert_eq!(reopened.active_version(), "v2");
        drop(reopened);
        fs::remove_dir_all(root).unwrap();
        fs::remove_dir_all(first).unwrap();
        fs::remove_dir_all(second).unwrap();
    }

    #[test]
    fn lock_and_digest_prevent_multiple_owners_and_mutation() {
        let root = test_dir("safety");
        let candidate = test_dir("candidate-safety");
        make_candidate(&candidate, "/models/fanout");
        let catalog = RegistryCatalog::create_from_candidate(&root, "v1", &candidate).unwrap();
        assert!(RegistryCatalog::open(&root).is_err());
        drop(catalog);

        fs::write(root.join("versions/v1/tampered.bin"), b"changed").unwrap();
        assert!(RegistryCatalog::open(&root).is_err());
        fs::remove_dir_all(root).unwrap();
        fs::remove_dir_all(candidate).unwrap();
    }

    #[test]
    fn rejects_candidates_whose_bundles_escape_their_root() {
        let root = test_dir("escape-root");
        let candidate = test_dir("escape-candidate");
        fs::create_dir_all(&candidate).unwrap();
        let bundle = Path::new("/outside/candidate/fanout");
        fs::write(
            candidate.join("registry.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "format_version": 1,
                "board_id": 0,
                "models": [{"model_path": "/fanout", "bundle": bundle}]
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(RegistryCatalog::create_from_candidate(&root, "v1", &candidate).is_err());
        assert!(!root.exists());
        fs::remove_dir_all(candidate).unwrap();
    }

    #[test]
    fn restart_removes_uncommitted_versions_and_staging_files() {
        let root = test_dir("crash-cleanup");
        let candidate = test_dir("candidate-crash-cleanup");
        make_candidate(&candidate, "/models/fanout");
        drop(RegistryCatalog::create_from_candidate(&root, "v1", &candidate).unwrap());

        copy_tree(&candidate, &root.join("versions/v2")).unwrap();
        fs::create_dir(root.join("versions/.v3.version.staging-dead")).unwrap();
        fs::write(
            root.join(format!(".{REGISTRY_CATALOG_FILE}.staging-dead")),
            b"partial",
        )
        .unwrap();
        let catalog = RegistryCatalog::open(&root).unwrap();
        assert_eq!(catalog.active_version(), "v1");
        assert_eq!(catalog.document().versions.len(), 1);
        assert!(!root.join("versions/v2").exists());
        assert!(!root.join("versions/.v3.version.staging-dead").exists());
        assert!(!root
            .join(format!(".{REGISTRY_CATALOG_FILE}.staging-dead"))
            .exists());

        drop(catalog);
        fs::remove_dir_all(root).unwrap();
        fs::remove_dir_all(candidate).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn failed_publish_does_not_advance_catalog_or_leave_a_version() {
        use std::os::unix::fs::symlink;

        let root = test_dir("failed-publish");
        let first = test_dir("candidate-publish-v1");
        let invalid = test_dir("candidate-publish-invalid");
        make_candidate(&first, "/models/fanout-v1");
        make_candidate(&invalid, "/models/fanout-v2");
        symlink(
            invalid.join("registry.json"),
            invalid.join("unexpected-link"),
        )
        .unwrap();

        let mut catalog = RegistryCatalog::create_from_candidate(&root, "v1", &first).unwrap();
        let before = catalog.document().clone();
        assert!(catalog
            .install_from_candidate("v2", &invalid, true)
            .is_err());
        assert_eq!(catalog.document(), &before);
        assert!(!root.join("versions/v2").exists());
        assert_eq!(fs::read_dir(root.join("versions")).unwrap().count(), 1);

        drop(catalog);
        fs::remove_dir_all(root).unwrap();
        fs::remove_dir_all(first).unwrap();
        fs::remove_dir_all(invalid).unwrap();
    }
}
