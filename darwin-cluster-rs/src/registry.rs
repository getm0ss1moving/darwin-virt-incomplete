use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::allocation::ModelFootprint;
use crate::bundle::Bundle;
use crate::{invalid_data, invalid_input, Result};

pub const REGISTRY_FORMAT_VERSION: u32 = 1;

#[derive(Debug, Deserialize)]
struct RegistryFile {
    format_version: u32,
    #[serde(default)]
    board_id: i64,
    models: Vec<RegistryFileEntry>,
}

#[derive(Debug, Deserialize)]
struct RegistryFileEntry {
    model_path: PathBuf,
    bundle: PathBuf,
}

#[derive(Clone, Debug)]
pub(crate) struct RegisteredBundle {
    pub model_path: PathBuf,
    pub bundle: Bundle,
    pub footprint: ModelFootprint,
}

#[derive(Clone, Debug)]
pub struct BundleRegistry {
    board_id: i64,
    entries: Vec<RegisteredBundle>,
}

impl BundleRegistry {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let file: RegistryFile = serde_json::from_slice(&fs::read(path)?)?;
        if file.format_version != REGISTRY_FORMAT_VERSION {
            return Err(invalid_data(format!(
                "unsupported bundle registry format {}, expected {REGISTRY_FORMAT_VERSION}",
                file.format_version
            )));
        }
        let base = path.parent().unwrap_or_else(|| Path::new("."));
        let entries = file
            .models
            .into_iter()
            .map(|entry| {
                let bundle_path = resolve_relative(base, entry.bundle);
                Ok((entry.model_path, Bundle::load(bundle_path)?))
            })
            .collect::<Result<Vec<_>>>()?;
        Self::from_bundles(file.board_id, entries)
    }

    pub fn single(board_id: i64, model_path: PathBuf, bundle: Bundle) -> Result<Self> {
        Self::from_bundles(board_id, vec![(model_path, bundle)])
    }

    pub fn from_bundles(board_id: i64, entries: Vec<(PathBuf, Bundle)>) -> Result<Self> {
        if entries.is_empty() {
            return Err(invalid_input(
                "bundle registry must contain at least one model",
            ));
        }
        let mut registered = Vec::with_capacity(entries.len());
        let mut task_ids = BTreeSet::new();
        let mut board_node_id = None;
        for (model_path, bundle) in entries {
            if model_path.as_os_str().is_empty() {
                return Err(invalid_input("bundle registry model_path cannot be empty"));
            }
            if registered
                .iter()
                .any(|entry: &RegisteredBundle| paths_match(&entry.model_path, &model_path))
            {
                return Err(invalid_input(format!(
                    "bundle registry has duplicate model alias {}",
                    model_path.display()
                )));
            }
            if !task_ids.insert(bundle.manifest.task_id) {
                return Err(invalid_input(format!(
                    "bundle registry has duplicate task ID {}",
                    bundle.manifest.task_id
                )));
            }
            if let Some(expected) = board_node_id {
                if bundle.manifest.board_node_id != expected {
                    return Err(invalid_input(format!(
                        "bundle {} targets board_node_id {}, expected {}",
                        bundle.manifest.name, bundle.manifest.board_node_id, expected
                    )));
                }
            } else {
                board_node_id = Some(bundle.manifest.board_node_id);
            }
            let footprint = load_bundle_footprint(&bundle)?;
            registered.push(RegisteredBundle {
                model_path,
                bundle,
                footprint,
            });
        }
        Ok(Self {
            board_id,
            entries: registered,
        })
    }

    pub fn board_id(&self) -> i64 {
        self.board_id
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn task_ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.entries
            .iter()
            .map(|entry| entry.bundle.manifest.task_id)
    }

    pub fn model_paths(&self) -> impl Iterator<Item = &Path> {
        self.entries.iter().map(|entry| entry.model_path.as_path())
    }

    pub fn board_node_id(&self) -> u32 {
        self.entries[0].bundle.manifest.board_node_id
    }

    pub fn validate_owned_by(&self, root: impl AsRef<Path>) -> Result<()> {
        let root = fs::canonicalize(root.as_ref())?;
        for entry in &self.entries {
            let bundle_root = fs::canonicalize(entry.bundle.root())?;
            if !bundle_root.starts_with(&root) {
                return Err(invalid_input(format!(
                    "registry bundle {} escapes owned root {}",
                    bundle_root.display(),
                    root.display()
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn find(&self, model_path: &Path) -> Option<&RegisteredBundle> {
        self.entries
            .iter()
            .find(|entry| paths_match(model_path, &entry.model_path))
    }
}

fn load_bundle_footprint(bundle: &Bundle) -> Result<ModelFootprint> {
    if let Some(relative_path) = &bundle.manifest.core_footprint {
        return ModelFootprint::load(&bundle.root().join(relative_path));
    }
    let width = bundle.manifest.region_max[0]
        .checked_sub(bundle.manifest.region_min[0])
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| invalid_input("bundle region has invalid X bounds"))?;
    let height = bundle.manifest.region_max[1]
        .checked_sub(bundle.manifest.region_min[1])
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| invalid_input("bundle region has invalid Y bounds"))?;
    ModelFootprint::full_rectangle(
        u8::try_from(width).map_err(|_| invalid_input("bundle region width exceeds 255"))?,
        u8::try_from(height).map_err(|_| invalid_input("bundle region height exceeds 255"))?,
    )
}

pub(crate) fn paths_match(actual: &Path, expected: &Path) -> bool {
    if let (Ok(actual), Ok(expected)) = (fs::canonicalize(actual), fs::canonicalize(expected)) {
        return actual == expected;
    }
    trim_trailing_separator(actual) == trim_trailing_separator(expected)
}

fn trim_trailing_separator(path: &Path) -> String {
    let text = path.to_string_lossy();
    let trimmed = text.trim_end_matches('/');
    if trimmed.is_empty() {
        "/".to_string()
    } else {
        trimmed.to_string()
    }
}

fn resolve_relative(base: &Path, path: PathBuf) -> PathBuf {
    if path.is_absolute() {
        path
    } else {
        base.join(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn controlled_bundle() -> Bundle {
        crate::test_support::controlled_bundle()
    }

    #[test]
    fn single_registry_loads_legacy_rectangle_footprint() {
        let registry =
            BundleRegistry::single(0, PathBuf::from("/models/fanout"), controlled_bundle())
                .unwrap();

        assert_eq!(registry.board_id(), 0);
        assert_eq!(registry.task_ids().collect::<Vec<_>>(), [1]);
        assert_eq!(registry.entries[0].footprint.used_core_count(), 13 * 9);
        assert!(registry.find(Path::new("/models/fanout/")).is_some());
    }

    #[test]
    fn rejects_duplicate_aliases_and_task_ids() {
        let bundle = controlled_bundle();
        let duplicate_alias = BundleRegistry::from_bundles(
            0,
            vec![
                (PathBuf::from("/models/fanout"), bundle.clone()),
                (PathBuf::from("/models/fanout/"), bundle.clone()),
            ],
        );
        assert!(duplicate_alias.is_err());

        let duplicate_task = BundleRegistry::from_bundles(
            0,
            vec![
                (PathBuf::from("/models/a"), bundle.clone()),
                (PathBuf::from("/models/b"), bundle),
            ],
        );
        assert!(duplicate_task.is_err());
    }
}
