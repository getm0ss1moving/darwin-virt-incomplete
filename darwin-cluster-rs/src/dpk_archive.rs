use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::bundle::{build_dpk_bundle, Bundle, DpkBuildOptions};
use crate::digest::sha256_directory_filtered;
use crate::{invalid_data, invalid_input, Result};

const REQUIRED_CONFIG_FILES: [&str; 4] = [
    "neuromorphic_grid.json",
    "input_neuron.json",
    "output_axon_terminal.json",
    "reset_config.json",
];

pub fn build_dpk_archive_bundle(
    archive: &Path,
    model_selector: Option<&str>,
    output_root: &Path,
    options: DpkBuildOptions,
) -> Result<Bundle> {
    let extracted = extract_model_config(archive, model_selector)?;
    build_dpk_bundle(extracted.path(), output_root, options)
}

pub fn discover_model_configs(archive: &Path) -> Result<Vec<String>> {
    discover_candidates(&list_archive_entries(archive)?)
}

pub(crate) struct ExtractedModelConfig {
    root: PathBuf,
}

impl ExtractedModelConfig {
    pub(crate) fn path(&self) -> &Path {
        &self.root
    }
}

impl Drop for ExtractedModelConfig {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

pub(crate) fn extract_model_config(
    archive: &Path,
    model_selector: Option<&str>,
) -> Result<ExtractedModelConfig> {
    let archive = fs::canonicalize(archive).map_err(|error| {
        invalid_input(format!(
            "cannot open DPK archive {}: {error}",
            archive.display()
        ))
    })?;
    let entries = list_archive_entries(&archive)?;
    let candidates = discover_candidates(&entries)?;
    let selected = select_candidate(&candidates, model_selector)?;
    let prefix = format!("{selected}/");
    let selected_entries = entries
        .iter()
        .filter_map(|entry| {
            let relative = entry.strip_prefix(&prefix)?;
            if relative.is_empty() || relative.contains('/') {
                return None;
            }
            is_deployment_config_file(relative).then_some((entry.as_str(), relative))
        })
        .collect::<Vec<_>>();
    let root = create_private_temp_dir()?;
    let extracted = ExtractedModelConfig { root };
    for (entry, relative) in selected_entries {
        let output = Command::new("unzip")
            .arg("-p")
            .arg(&archive)
            .arg(entry)
            .output()
            .map_err(|error| invalid_input(format!("execute unzip: {error}")))?;
        if !output.status.success() {
            return Err(invalid_data(format!(
                "extract DPK entry {entry:?}: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }
        fs::write(extracted.root.join(relative), output.stdout)?;
    }
    Ok(extracted)
}

pub(crate) fn copy_model_config(source: &Path, destination: &Path) -> Result<()> {
    if destination.exists() {
        return Err(invalid_input(format!(
            "model config destination already exists: {}",
            destination.display()
        )));
    }
    fs::create_dir(destination)?;
    let mut copied = BTreeSet::new();
    let mut hardware_count = 0_usize;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| invalid_data("model config contains a non-UTF-8 file name"))?;
        if !is_deployment_config_file(&name) {
            continue;
        }
        if !entry.file_type()?.is_file() {
            return Err(invalid_input(format!(
                "model config entry {name:?} is not a regular file"
            )));
        }
        fs::copy(entry.path(), destination.join(&name))?;
        if is_hardware_config_file(&name) {
            hardware_count += 1;
        }
        copied.insert(name);
    }
    for required in REQUIRED_CONFIG_FILES {
        if !copied.contains(required) {
            return Err(invalid_data(format!(
                "model config is missing required file {required}"
            )));
        }
    }
    if hardware_count == 0 {
        return Err(invalid_data("model config has no hardware-*.bin files"));
    }
    Ok(())
}

pub fn deployment_config_sha256(source: &Path) -> Result<String> {
    validate_deployment_config_files(source)?;
    sha256_directory_filtered(source, is_deployment_config_file)
}

fn validate_deployment_config_files(source: &Path) -> Result<()> {
    if !source.is_dir() {
        return Err(invalid_input(format!(
            "model config is not a directory: {}",
            source.display()
        )));
    }
    let mut selected = BTreeSet::new();
    let mut hardware_count = 0_usize;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| invalid_data("model config contains a non-UTF-8 file name"))?;
        if !is_deployment_config_file(&name) {
            continue;
        }
        if !entry.file_type()?.is_file() {
            return Err(invalid_input(format!(
                "model config entry {name:?} is not a regular file"
            )));
        }
        if is_hardware_config_file(&name) {
            hardware_count += 1;
        }
        selected.insert(name);
    }
    for required in REQUIRED_CONFIG_FILES {
        if !selected.contains(required) {
            return Err(invalid_data(format!(
                "model config is missing required file {required}"
            )));
        }
    }
    if hardware_count == 0 {
        return Err(invalid_data("model config has no hardware-*.bin files"));
    }
    Ok(())
}

fn is_deployment_config_file(name: &str) -> bool {
    is_hardware_config_file(name)
        || REQUIRED_CONFIG_FILES.contains(&name)
        || name == "model_metadata.json"
}

fn is_hardware_config_file(name: &str) -> bool {
    name.starts_with("hardware-") && name.ends_with(".bin")
}

fn list_archive_entries(archive: &Path) -> Result<Vec<String>> {
    let output = Command::new("unzip")
        .arg("-Z1")
        .arg(archive)
        .output()
        .map_err(|error| invalid_input(format!("execute unzip: {error}")))?;
    if !output.status.success() {
        return Err(invalid_data(format!(
            "list DPK archive {}: {}",
            archive.display(),
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    let listing = String::from_utf8(output.stdout)
        .map_err(|_| invalid_data("DPK archive contains non-UTF-8 entry names"))?;
    let mut seen = BTreeSet::new();
    let mut entries = Vec::new();
    for raw in listing.lines() {
        let entry = normalize_entry(raw)?;
        if entry.is_empty() || entry.ends_with('/') {
            continue;
        }
        if !seen.insert(entry.clone()) {
            return Err(invalid_data(format!("DPK archive repeats entry {entry:?}")));
        }
        entries.push(entry);
    }
    Ok(entries)
}

fn normalize_entry(raw: &str) -> Result<String> {
    if raw.contains('\\') || raw.contains('\0') {
        return Err(invalid_data(format!("unsafe DPK entry name {raw:?}")));
    }
    let path = Path::new(raw);
    let mut fields = Vec::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::Normal(value) => fields.push(value.to_string_lossy().into_owned()),
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(invalid_data(format!("unsafe DPK entry name {raw:?}")))
            }
        }
    }
    Ok(fields.join("/"))
}

fn discover_candidates(entries: &[String]) -> Result<Vec<String>> {
    let entry_set = entries.iter().map(String::as_str).collect::<BTreeSet<_>>();
    let mut hardware_counts = BTreeMap::<String, usize>::new();
    for entry in entries {
        let Some((parent, name)) = entry.rsplit_once('/') else {
            continue;
        };
        if name.starts_with("hardware-") && name.ends_with(".bin") {
            *hardware_counts.entry(parent.to_string()).or_default() += 1;
        }
    }
    let mut candidates = hardware_counts
        .into_iter()
        .filter_map(|(parent, hardware_count)| {
            let complete = hardware_count > 0
                && REQUIRED_CONFIG_FILES
                    .iter()
                    .all(|name| entry_set.contains(format!("{parent}/{name}").as_str()));
            complete.then_some(parent)
        })
        .collect::<Vec<_>>();
    candidates.sort();
    if candidates.is_empty() {
        return Err(invalid_data(
            "DPK archive has no deployable model config directory",
        ));
    }
    Ok(candidates)
}

fn select_candidate(candidates: &[String], selector: Option<&str>) -> Result<String> {
    let Some(selector) = selector.filter(|selector| !selector.is_empty() && *selector != "auto")
    else {
        return if candidates.len() == 1 {
            Ok(candidates[0].clone())
        } else {
            Err(invalid_input(format!(
                "DPK archive has multiple model configs; select one of: {}",
                candidates.join(", ")
            )))
        };
    };
    let selector = normalize_entry(selector)?.trim_end_matches('/').to_string();
    let matches = candidates
        .iter()
        .filter(|candidate| {
            candidate.as_str() == selector
                || candidate.ends_with(&format!("/{selector}"))
                || candidate.rsplit('/').next() == Some(selector.as_str())
        })
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [candidate] => Ok((*candidate).clone()),
        [] => Err(invalid_input(format!(
            "DPK model selector {selector:?} matches none of: {}",
            candidates.join(", ")
        ))),
        _ => Err(invalid_input(format!(
            "DPK model selector {selector:?} is ambiguous across: {}",
            matches
                .iter()
                .map(|candidate| candidate.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ))),
    }
}

fn create_private_temp_dir() -> Result<PathBuf> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| invalid_data(format!("system clock before Unix epoch: {error}")))?
        .as_nanos();
    for attempt in 0..100_u32 {
        let path = std::env::temp_dir().join(format!(
            "darwin-cluster-dpk-{}-{nanos}-{attempt}",
            std::process::id()
        ));
        match fs::create_dir(&path) {
            Ok(()) => return Ok(path),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(invalid_data("could not allocate a temporary DPK directory"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entries() -> Vec<String> {
        [
            "config/app/model/neuromorphic_grid.json",
            "config/app/model/input_neuron.json",
            "config/app/model/output_axon_terminal.json",
            "config/app/model/reset_config.json",
            "config/app/model/hardware-0-0.bin",
            "config/app/model/simulator-0-0.json",
            "main.py",
        ]
        .into_iter()
        .map(str::to_string)
        .collect()
    }

    #[test]
    fn discovers_only_complete_compiler_configs() {
        assert_eq!(
            discover_candidates(&entries()).unwrap(),
            ["config/app/model"]
        );
    }

    #[test]
    fn selects_by_full_path_suffix_or_leaf() {
        let candidates = vec!["config/a/foo".to_string(), "config/b/bar".to_string()];
        assert_eq!(
            select_candidate(&candidates, Some("config/a/foo")).unwrap(),
            "config/a/foo"
        );
        assert_eq!(
            select_candidate(&candidates, Some("bar")).unwrap(),
            "config/b/bar"
        );
        assert!(select_candidate(&candidates, None).is_err());
    }

    #[test]
    fn rejects_archive_traversal_paths() {
        assert!(normalize_entry("../../etc/passwd").is_err());
        assert!(normalize_entry("/absolute/path").is_err());
        assert!(normalize_entry("config\\evil").is_err());
        assert_eq!(normalize_entry("./config/model").unwrap(), "config/model");
    }

    #[test]
    fn deployment_digest_ignores_host_only_compiler_artifacts() {
        let registered = create_private_temp_dir().unwrap();
        let runtime = create_private_temp_dir().unwrap();
        for root in [&registered, &runtime] {
            for required in REQUIRED_CONFIG_FILES {
                fs::write(root.join(required), format!("{required}\n")).unwrap();
            }
            fs::write(root.join("hardware-0-0.bin"), b"hardware").unwrap();
            fs::write(root.join("model_metadata.json"), b"metadata").unwrap();
        }
        fs::write(runtime.join("network.pkl"), b"host runtime graph").unwrap();
        fs::write(runtime.join("simulator-0-0.json"), b"simulator").unwrap();

        assert_eq!(
            deployment_config_sha256(&registered).unwrap(),
            deployment_config_sha256(&runtime).unwrap()
        );
        fs::write(runtime.join("hardware-0-0.bin"), b"different hardware").unwrap();
        assert_ne!(
            deployment_config_sha256(&registered).unwrap(),
            deployment_config_sha256(&runtime).unwrap()
        );

        fs::remove_dir_all(registered).unwrap();
        fs::remove_dir_all(runtime).unwrap();
    }
}
