use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::digest::{sha256_bytes, sha256_file};
use crate::rpc::{AppInstallReply, AppInstallSlice, TaskApi};
use crate::task_service::TaskCreateSpec;
use crate::{invalid_data, invalid_input, Result};

const APP_CATALOG_FORMAT_VERSION: u32 = 1;
const APP_CATALOG_FILE: &str = "apps.json";
const APP_LOCK_FILE: &str = "apps.lock";
const MAX_ARCHIVE_ENTRIES: usize = 1_000_000;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AppServiceConfig {
    pub state_root: PathBuf,
    #[serde(default)]
    pub board_id: i64,
    pub api_ip: String,
    pub api_port: u16,
    pub public_ip: String,
    pub port_start: u16,
    pub port_end: u16,
    pub python_executable: PathBuf,
    #[serde(default = "default_max_upload_bytes")]
    pub max_upload_bytes: u64,
    #[serde(default = "default_max_extracted_bytes")]
    pub max_extracted_bytes: u64,
    #[serde(default = "default_startup_grace_ms")]
    pub startup_grace_ms: u64,
    #[serde(default = "default_shutdown_grace_ms")]
    pub shutdown_grace_ms: u64,
}

impl AppServiceConfig {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let config: Self = serde_json::from_slice(&fs::read(path)?)?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if self.state_root.as_os_str().is_empty() {
            return Err(invalid_input("app state_root cannot be empty"));
        }
        if self.api_ip.is_empty() || self.public_ip.is_empty() {
            return Err(invalid_input(
                "app API and public IP values cannot be empty",
            ));
        }
        if self.api_port == 0 || self.port_start == 0 || self.port_end < self.port_start {
            return Err(invalid_input("invalid app API or service port range"));
        }
        if self.python_executable.as_os_str().is_empty() {
            return Err(invalid_input("app python_executable cannot be empty"));
        }
        if self.max_upload_bytes == 0 || self.max_extracted_bytes == 0 {
            return Err(invalid_input(
                "app upload and extraction limits must be positive",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum AppPhase {
    Uploading,
    Starting,
    Running,
    Exited,
    Stopping,
    Failed,
    Uninstalled,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct AppRecord {
    app_id: u32,
    board_id: i64,
    phase: AppPhase,
    dpk_identity: String,
    raw_file_name: String,
    slice_count: u32,
    next_slice_id: u32,
    received_bytes: u64,
    work_dir: PathBuf,
    #[serde(default)]
    dpk_sha256: Option<String>,
    #[serde(default)]
    entry: Option<PathBuf>,
    #[serde(default)]
    ports: Vec<u16>,
    #[serde(default)]
    pid: Option<u32>,
    #[serde(default)]
    exit_code: Option<i32>,
    #[serde(default)]
    task_ids: BTreeSet<u32>,
    #[serde(default)]
    error_info: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct AppCatalogDocument {
    format_version: u32,
    generation: u64,
    next_app_id: u32,
    apps: Vec<AppRecord>,
}

impl AppCatalogDocument {
    fn empty() -> Self {
        Self {
            format_version: APP_CATALOG_FORMAT_VERSION,
            generation: 0,
            next_app_id: 1,
            apps: Vec::new(),
        }
    }
}

pub struct AppManager {
    config: AppServiceConfig,
    catalog_path: PathBuf,
    catalog: AppCatalogDocument,
    children: BTreeMap<u32, Child>,
    _lock: File,
}

impl AppManager {
    pub fn open(config: AppServiceConfig) -> Result<Self> {
        config.validate()?;
        fs::create_dir_all(&config.state_root)?;
        cleanup_catalog_staging(&config.state_root)?;
        let lock_path = config.state_root.join(APP_LOCK_FILE);
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(invalid_input(format!(
                    "app state is already owned: {}",
                    config.state_root.display()
                )))
            }
            Err(std::fs::TryLockError::Error(error)) => return Err(error.into()),
        }

        let catalog_path = config.state_root.join(APP_CATALOG_FILE);
        let catalog = if catalog_path.exists() {
            let catalog: AppCatalogDocument = serde_json::from_slice(&fs::read(&catalog_path)?)?;
            validate_catalog(&catalog, &config)?;
            catalog
        } else {
            let catalog = AppCatalogDocument::empty();
            persist_catalog(&catalog_path, &catalog)?;
            catalog
        };
        for app in &catalog.apps {
            match app.phase {
                AppPhase::Running | AppPhase::Starting | AppPhase::Stopping => {
                    return Err(invalid_input(format!(
                        "app {} has uncertain {:?} process state; explicit recovery is required",
                        app.app_id, app.phase
                    )))
                }
                AppPhase::Uploading => recover_upload(&config, app)?,
                AppPhase::Exited | AppPhase::Failed | AppPhase::Uninstalled => {}
            }
        }
        Ok(Self {
            config,
            catalog_path,
            catalog,
            children: BTreeMap::new(),
            _lock: lock,
        })
    }

    pub fn install_slice(&mut self, request: AppInstallSlice) -> Result<AppInstallReply> {
        self.reap_children()?;
        validate_install_request(&request, &self.config)?;
        let app_id = if request.slice_id == 1 {
            self.begin_upload(&request)?
        } else {
            request.app_id
        };
        self.append_slice(app_id, &request)?;
        if request.slice_id < request.slice_count {
            let app = self.record(app_id)?;
            return Ok(AppInstallReply {
                app_id,
                dpk_identity: app.dpk_identity.clone(),
                dpk_sha256: None,
                entry: None,
                app_url: None,
                error_info: String::new(),
                ports: Vec::new(),
            });
        }

        if let Err(error) = self.finalize_upload(app_id) {
            let message = error.to_string();
            let _ = self.mark_failed(app_id, &message);
            return Err(invalid_data(message));
        }
        let app = self.record(app_id)?;
        Ok(AppInstallReply {
            app_id,
            dpk_identity: app.dpk_identity.clone(),
            dpk_sha256: app.dpk_sha256.clone(),
            entry: app
                .entry
                .as_ref()
                .map(|entry| entry.to_string_lossy().into_owned()),
            app_url: Some(format!("http://{}:{}", self.config.public_ip, app.ports[0])),
            error_info: String::new(),
            ports: app.ports.clone(),
        })
    }

    pub fn map_ports(&mut self, app_id: u32) -> Result<Vec<u16>> {
        self.reap_children()?;
        let app = self.record(app_id)?;
        if matches!(app.phase, AppPhase::Uninstalled | AppPhase::Uploading) || app.ports.is_empty()
        {
            return Err(invalid_input(format!(
                "app {app_id} has no active service port mapping"
            )));
        }
        Ok(app.ports.clone())
    }

    pub fn status(&mut self) -> Result<Value> {
        self.reap_children()?;
        Ok(json!({
            "status": 0,
            "format_version": self.catalog.format_version,
            "generation": self.catalog.generation,
            "next_app_id": self.catalog.next_app_id,
            "apps": self.catalog.apps,
        }))
    }

    fn ensure_task_owner(&mut self, app_id: u32) -> Result<()> {
        self.reap_children()?;
        let app = self.record(app_id)?;
        if app.phase != AppPhase::Running {
            return Err(invalid_input(format!(
                "app {app_id} cannot create a task while in {:?} phase",
                app.phase
            )));
        }
        Ok(())
    }

    fn resolve_model_path(&mut self, app_id: u32, model_path: &str) -> Result<PathBuf> {
        self.ensure_task_owner(app_id)?;
        let app = self.record(app_id)?;
        let dpk_root = fs::canonicalize(self.config.state_root.join(&app.work_dir).join("dpk"))?;
        let direct = fs::canonicalize(model_path).ok();
        let model_path = match direct.filter(|path| path.starts_with(&dpk_root)) {
            Some(path) => path,
            None => {
                let virtual_path = model_path.strip_prefix('/').unwrap_or(model_path);
                let relative = normalize_relative_path(virtual_path)?;
                if relative.as_os_str().is_empty() {
                    return Err(invalid_input(format!(
                        "app {app_id} model path cannot resolve to the DPK root"
                    )));
                }
                fs::canonicalize(dpk_root.join(relative)).map_err(|error| {
                    invalid_input(format!(
                        "cannot resolve app {app_id} virtual model path {model_path:?}: {error}"
                    ))
                })?
            }
        };
        if !model_path.starts_with(&dpk_root) || !model_path.is_dir() {
            return Err(invalid_input(format!(
                "app {app_id} model path {} is not a directory inside {}",
                model_path.display(),
                dpk_root.display()
            )));
        }
        Ok(model_path)
    }

    fn attach_task(&mut self, app_id: u32, task_id: u32) -> Result<()> {
        self.update(|catalog| {
            let app = find_app_mut(catalog, app_id)?;
            if app.phase != AppPhase::Running {
                return Err(invalid_input(format!(
                    "app {app_id} is not running while attaching task {task_id}"
                )));
            }
            if !app.task_ids.insert(task_id) {
                return Err(invalid_input(format!(
                    "app {app_id} already owns task {task_id}"
                )));
            }
            Ok(())
        })
    }

    fn detach_task(&mut self, task_id: u32) -> Result<()> {
        if !self
            .catalog
            .apps
            .iter()
            .any(|app| app.task_ids.contains(&task_id))
        {
            return Ok(());
        }
        self.update(|catalog| {
            for app in &mut catalog.apps {
                app.task_ids.remove(&task_id);
            }
            Ok(())
        })
    }

    fn begin_uninstall(&mut self, app_id: u32) -> Result<Vec<u32>> {
        self.reap_children()?;
        let app = self.record(app_id)?;
        if app.phase == AppPhase::Uninstalled {
            return Err(invalid_input(format!(
                "app {app_id} is already uninstalled"
            )));
        }
        let task_ids = app.task_ids.iter().copied().collect::<Vec<_>>();
        self.update(|catalog| {
            let app = find_app_mut(catalog, app_id)?;
            app.phase = AppPhase::Stopping;
            app.error_info.clear();
            Ok(())
        })?;
        if let Some(mut child) = self.children.remove(&app_id) {
            terminate_child(&mut child, self.config.shutdown_grace_ms)?;
        }
        self.update(|catalog| {
            find_app_mut(catalog, app_id)?.pid = None;
            Ok(())
        })?;
        Ok(task_ids)
    }

    fn finish_uninstall(&mut self, app_id: u32) -> Result<()> {
        self.update(|catalog| {
            let app = find_app_mut(catalog, app_id)?;
            if !app.task_ids.is_empty() {
                return Err(invalid_input(format!(
                    "app {app_id} still owns tasks {:?}",
                    app.task_ids
                )));
            }
            app.phase = AppPhase::Uninstalled;
            app.ports.clear();
            app.pid = None;
            app.error_info.clear();
            Ok(())
        })
    }

    fn begin_upload(&mut self, request: &AppInstallSlice) -> Result<u32> {
        if request.app_id != 0 || !request.dpk_identity.is_empty() {
            return Err(invalid_input(
                "the first DPK slice must use app_id=0 and an empty dpk_identity",
            ));
        }
        let app_id = self.catalog.next_app_id;
        if app_id == 0 {
            return Err(invalid_data("app ID allocator overflowed"));
        }
        let work_dir = PathBuf::from(format!("work_{app_id}"));
        let work_root = self.config.state_root.join(&work_dir);
        fs::create_dir(&work_root)?;
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(work_root.join("dpk_file.dpk.part"))?
            .sync_all()?;
        let identity = new_upload_identity(app_id, self.catalog.generation)?;
        let board_id = if request.board_id < 0 {
            self.config.board_id
        } else {
            request.board_id
        };
        let update_result = self.update(|catalog| {
            catalog.next_app_id = catalog
                .next_app_id
                .checked_add(1)
                .ok_or_else(|| invalid_data("app ID allocator overflowed"))?;
            catalog.apps.push(AppRecord {
                app_id,
                board_id,
                phase: AppPhase::Uploading,
                dpk_identity: identity,
                raw_file_name: request.raw_file_name.clone(),
                slice_count: request.slice_count,
                next_slice_id: 1,
                received_bytes: 0,
                work_dir,
                dpk_sha256: None,
                entry: None,
                ports: Vec::new(),
                pid: None,
                exit_code: None,
                task_ids: BTreeSet::new(),
                error_info: String::new(),
            });
            catalog.apps.sort_by_key(|app| app.app_id);
            Ok(())
        });
        if let Err(error) = update_result {
            let _ = fs::remove_dir_all(&work_root);
            return Err(error);
        }
        Ok(app_id)
    }

    fn append_slice(&mut self, app_id: u32, request: &AppInstallSlice) -> Result<()> {
        let app = self.record(app_id)?.clone();
        if app.phase != AppPhase::Uploading
            || app.slice_count != request.slice_count
            || app.next_slice_id != request.slice_id
            || app.raw_file_name != request.raw_file_name
        {
            return Err(invalid_input(format!(
                "DPK slice identity/order mismatch for app {app_id}: expected {}/{}, got {}/{}",
                app.next_slice_id, app.slice_count, request.slice_id, request.slice_count
            )));
        }
        if request.slice_id > 1 && app.dpk_identity != request.dpk_identity {
            return Err(invalid_input(format!(
                "DPK slice identity mismatch for app {app_id}"
            )));
        }
        let next_size = app
            .received_bytes
            .checked_add(u64::try_from(request.body.len())?)
            .ok_or_else(|| invalid_input("DPK upload size overflow"))?;
        if next_size > self.config.max_upload_bytes {
            return Err(invalid_input(format!(
                "DPK upload for app {app_id} exceeds {} bytes",
                self.config.max_upload_bytes
            )));
        }
        let upload = self
            .config
            .state_root
            .join(&app.work_dir)
            .join("dpk_file.dpk.part");
        let mut file = OpenOptions::new().read(true).write(true).open(&upload)?;
        let actual = file.metadata()?.len();
        if actual != app.received_bytes {
            return Err(invalid_data(format!(
                "DPK upload length for app {app_id} is {actual}, catalog records {}",
                app.received_bytes
            )));
        }
        file.seek(SeekFrom::End(0))?;
        file.write_all(&request.body)?;
        file.sync_all()?;
        self.update(|catalog| {
            let app = find_app_mut(catalog, app_id)?;
            app.received_bytes = next_size;
            app.next_slice_id = app
                .next_slice_id
                .checked_add(1)
                .ok_or_else(|| invalid_data("DPK slice counter overflowed"))?;
            Ok(())
        })
    }

    fn finalize_upload(&mut self, app_id: u32) -> Result<()> {
        let app = self.record(app_id)?.clone();
        let completed_slice_id = app
            .slice_count
            .checked_add(1)
            .ok_or_else(|| invalid_data("DPK slice counter overflowed"))?;
        if app.next_slice_id != completed_slice_id {
            return Err(invalid_input(format!("app {app_id} upload is incomplete")));
        }
        let work_root = self.config.state_root.join(&app.work_dir);
        let partial = work_root.join("dpk_file.dpk.part");
        let archive = work_root.join("dpk_file.dpk");
        fs::rename(&partial, &archive)?;
        File::open(&work_root)?.sync_all()?;
        self.update(|catalog| {
            find_app_mut(catalog, app_id)?.phase = AppPhase::Starting;
            Ok(())
        })?;

        let digest = sha256_file(&archive)?;
        let dpk_root = fs::canonicalize(extract_dpk(
            &archive,
            &work_root,
            self.config.max_extracted_bytes,
        )?)?;
        let entry = resolve_entry(&dpk_root)?;
        let port = self.allocate_port()?;
        write_runtime_config(&entry, app_id, port, &self.config)?;
        let relative_entry = entry
            .strip_prefix(&dpk_root)
            .map_err(|_| invalid_data("DPK entry escaped extracted root"))?
            .to_path_buf();
        let mut child = spawn_app(&entry, app_id, port, &self.config)?;
        let pid = child.id();
        thread::sleep(Duration::from_millis(self.config.startup_grace_ms));
        let exited = child.try_wait()?;
        let update_result = self.update(|catalog| {
            let app = find_app_mut(catalog, app_id)?;
            app.dpk_sha256 = Some(digest);
            app.entry = Some(relative_entry);
            app.ports = vec![port];
            app.pid = exited.is_none().then_some(pid);
            app.exit_code = exited.as_ref().and_then(ExitStatus::code);
            app.phase = if exited.is_some() {
                AppPhase::Exited
            } else {
                AppPhase::Running
            };
            Ok(())
        });
        if let Err(error) = update_result {
            let _ = terminate_child(&mut child, self.config.shutdown_grace_ms);
            return Err(error);
        }
        if exited.is_none() {
            self.children.insert(app_id, child);
        }
        Ok(())
    }

    fn allocate_port(&self) -> Result<u16> {
        let used = self
            .catalog
            .apps
            .iter()
            .filter(|app| app.phase != AppPhase::Uninstalled)
            .flat_map(|app| app.ports.iter().copied())
            .collect::<BTreeSet<_>>();
        (self.config.port_start..=self.config.port_end)
            .find(|port| !used.contains(port))
            .ok_or_else(|| invalid_input("no free DPK application service port"))
    }

    fn mark_failed(&mut self, app_id: u32, error_info: &str) -> Result<()> {
        self.update(|catalog| {
            let app = find_app_mut(catalog, app_id)?;
            app.phase = AppPhase::Failed;
            app.pid = None;
            app.ports.clear();
            app.error_info = error_info.to_string();
            Ok(())
        })
    }

    fn reap_children(&mut self) -> Result<()> {
        let mut exited = Vec::new();
        for (app_id, child) in &mut self.children {
            if let Some(status) = child.try_wait()? {
                exited.push((*app_id, status.code()));
            }
        }
        if exited.is_empty() {
            return Ok(());
        }
        for (app_id, _) in &exited {
            self.children.remove(app_id);
        }
        self.update(|catalog| {
            for (app_id, code) in &exited {
                let app = find_app_mut(catalog, *app_id)?;
                app.phase = AppPhase::Exited;
                app.pid = None;
                app.exit_code = *code;
            }
            Ok(())
        })
    }

    fn record(&self, app_id: u32) -> Result<&AppRecord> {
        self.catalog
            .apps
            .iter()
            .find(|app| app.app_id == app_id)
            .ok_or_else(|| invalid_input(format!("unknown app ID {app_id}")))
    }

    fn update(&mut self, mutate: impl FnOnce(&mut AppCatalogDocument) -> Result<()>) -> Result<()> {
        let mut next = self.catalog.clone();
        mutate(&mut next)?;
        next.generation = next
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid_data("app catalog generation overflowed"))?;
        validate_catalog(&next, &self.config)?;
        persist_catalog(&self.catalog_path, &next)?;
        self.catalog = next;
        Ok(())
    }
}

impl Drop for AppManager {
    fn drop(&mut self) {
        let app_ids = self.children.keys().copied().collect::<Vec<_>>();
        for app_id in &app_ids {
            if let Some(mut child) = self.children.remove(app_id) {
                let _ = terminate_child(&mut child, self.config.shutdown_grace_ms);
            }
        }
        if !app_ids.is_empty() {
            let _ = self.update(|catalog| {
                for app_id in &app_ids {
                    if let Ok(app) = find_app_mut(catalog, *app_id) {
                        app.phase = AppPhase::Exited;
                        app.pid = None;
                    }
                }
                Ok(())
            });
        }
        let _ = self._lock.unlock();
    }
}

pub struct AppControlService<T> {
    tasks: T,
    apps: AppManager,
}

impl<T> AppControlService<T> {
    pub fn new(tasks: T, apps: AppManager) -> Self {
        Self { tasks, apps }
    }
}

impl<T: TaskApi> TaskApi for AppControlService<T> {
    fn task_create(&mut self, mut spec: TaskCreateSpec) -> Result<u32> {
        if let Some(app_id) = spec.app_id {
            let model_path = self.apps.resolve_model_path(app_id, &spec.model_path)?;
            spec.model_path = model_path
                .to_str()
                .ok_or_else(|| invalid_data("resolved app model path is not UTF-8"))?
                .to_string();
        }
        let app_id = spec.app_id;
        let task_id = self.tasks.task_create(spec)?;
        if let Some(app_id) = app_id {
            if let Err(error) = self.apps.attach_task(app_id, task_id) {
                let rollback = self.tasks.task_release(task_id);
                return Err(invalid_data(format!(
                    "task {task_id} deployed but app ownership commit failed: {error}; rollback={rollback:?}"
                )));
            }
        }
        Ok(task_id)
    }

    fn task_release(&mut self, task_id: u32) -> Result<()> {
        self.tasks.task_release(task_id)?;
        self.apps.detach_task(task_id)
    }

    fn task_input_spike(&mut self, task_id: u32, ticks: Vec<Vec<u64>>) -> Result<u32> {
        self.tasks.task_input_spike(task_id, ticks)
    }

    fn task_output_spike(&mut self, task_id: u32, spk_id: u32) -> Result<Vec<Vec<u64>>> {
        self.tasks.task_output_spike(task_id, spk_id)
    }

    fn tick_domain_input_spike(
        &mut self,
        task_id: u32,
        member_id: &str,
        epoch: u64,
        input_ids: Vec<u64>,
    ) -> Result<Value> {
        self.tasks
            .tick_domain_input_spike(task_id, member_id, epoch, input_ids)
    }

    fn tick_domain_input_spikes_bulk(
        &mut self,
        task_id: u32,
        start_epoch: u64,
        member_ticks: BTreeMap<String, Vec<Vec<u64>>>,
    ) -> Result<Value> {
        self.tasks
            .tick_domain_input_spikes_bulk(task_id, start_epoch, member_ticks)
    }

    fn tick_domain_output_spike(
        &mut self,
        task_id: u32,
        member_id: &str,
        spk_id: u32,
    ) -> Result<Vec<Vec<u64>>> {
        self.tasks
            .tick_domain_output_spike(task_id, member_id, spk_id)
    }

    fn tick_domain_reset(&mut self, task_id: u32) -> Result<()> {
        self.tasks.tick_domain_reset(task_id)
    }

    fn tick_domain_deadline(&mut self, task_id: u32, epoch: u64) -> Result<Value> {
        self.tasks.tick_domain_deadline(task_id, epoch)
    }

    fn tick_domain_release_member(&mut self, task_id: u32, member_id: &str) -> Result<Value> {
        let outcome = self.tasks.tick_domain_release_member(task_id, member_id)?;
        if outcome
            .get("destroyed")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            self.apps.detach_task(task_id)?;
        }
        Ok(outcome)
    }

    fn task_set_tick_len(&mut self, task_id: u32, tick_len_ms: u32) -> Result<()> {
        self.tasks.task_set_tick_len(task_id, tick_len_ms)
    }

    fn core_reset(&mut self, task_id: u32) -> Result<()> {
        self.tasks.core_reset(task_id)
    }

    fn core_state_write(&mut self, task_id: u32) -> Result<()> {
        self.tasks.core_state_write(task_id)
    }

    fn resource_status(&self, resource_type: u32, board_id: i64) -> Result<Value> {
        self.tasks.resource_status(resource_type, board_id)
    }

    fn registry_catalog_status(&mut self) -> Result<Value> {
        self.tasks.registry_catalog_status()
    }

    fn registry_catalog_install(
        &mut self,
        version: &str,
        candidate_root: &str,
        activate: bool,
    ) -> Result<Value> {
        self.tasks
            .registry_catalog_install(version, candidate_root, activate)
    }

    fn registry_catalog_activate(&mut self, version: &str) -> Result<Value> {
        self.tasks.registry_catalog_activate(version)
    }

    fn registry_catalog_uninstall(&mut self, version: &str) -> Result<Value> {
        self.tasks.registry_catalog_uninstall(version)
    }

    fn install_app(&mut self, request: AppInstallSlice) -> Result<AppInstallReply> {
        self.apps.install_slice(request)
    }

    fn uninstall_app(&mut self, app_id: u32) -> Result<()> {
        let task_ids = self.apps.begin_uninstall(app_id)?;
        for task_id in task_ids {
            self.tasks.task_release(task_id)?;
            self.apps.detach_task(task_id)?;
        }
        self.apps.finish_uninstall(app_id)
    }

    fn app_map_port(&mut self, app_id: u32) -> Result<Vec<u16>> {
        self.apps.map_ports(app_id)
    }

    fn app_catalog_status(&mut self) -> Result<Value> {
        self.apps.status()
    }
}

#[derive(Default)]
pub struct UnsupportedTaskService;

impl TaskApi for UnsupportedTaskService {
    fn task_create(&mut self, _spec: TaskCreateSpec) -> Result<u32> {
        Err(invalid_input(
            "app-only service does not implement task_create",
        ))
    }

    fn task_release(&mut self, _task_id: u32) -> Result<()> {
        Err(invalid_input(
            "app-only service does not implement task_release",
        ))
    }

    fn task_input_spike(&mut self, _task_id: u32, _ticks: Vec<Vec<u64>>) -> Result<u32> {
        Err(invalid_input(
            "app-only service does not implement task_input_spike",
        ))
    }

    fn task_output_spike(&mut self, _task_id: u32, _spk_id: u32) -> Result<Vec<Vec<u64>>> {
        Err(invalid_input(
            "app-only service does not implement task_output_spike",
        ))
    }

    fn task_set_tick_len(&mut self, _task_id: u32, _tick_len_ms: u32) -> Result<()> {
        Err(invalid_input(
            "app-only service does not implement task_set_tick_len",
        ))
    }

    fn core_reset(&mut self, _task_id: u32) -> Result<()> {
        Err(invalid_input(
            "app-only service does not implement core_reset",
        ))
    }

    fn core_state_write(&mut self, _task_id: u32) -> Result<()> {
        Err(invalid_input(
            "app-only service does not implement core_state_write",
        ))
    }

    fn resource_status(&self, _resource_type: u32, board_id: i64) -> Result<Value> {
        Ok(json!({
            "error_code": 0,
            "error_info": "",
            "ret_ctx": {"board_id": board_id, "task_list": []},
        }))
    }
}

fn validate_install_request(request: &AppInstallSlice, config: &AppServiceConfig) -> Result<()> {
    if request.slice_count == 0 || request.slice_id == 0 || request.slice_id > request.slice_count {
        return Err(invalid_input("invalid DPK slice index/count"));
    }
    if request.body.is_empty() {
        return Err(invalid_input("DPK slice body cannot be empty"));
    }
    if request.raw_file_name.is_empty()
        || request.raw_file_name.len() > 4096
        || request.raw_file_name.contains('\0')
    {
        return Err(invalid_input("invalid raw DPK file name"));
    }
    if request.board_id >= 0 && request.board_id != config.board_id {
        return Err(invalid_input(format!(
            "single-board app service owns board {}, requested {}",
            config.board_id, request.board_id
        )));
    }
    Ok(())
}

fn new_upload_identity(app_id: u32, generation: u64) -> Result<String> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| invalid_data(format!("system clock before Unix epoch: {error}")))?
        .as_nanos();
    sha256_bytes(
        format!("darwin-cluster-app-upload-v1\0{app_id}\0{generation}\0{nanos}").as_bytes(),
    )
}

fn recover_upload(config: &AppServiceConfig, app: &AppRecord) -> Result<()> {
    let upload = config
        .state_root
        .join(&app.work_dir)
        .join("dpk_file.dpk.part");
    let file = OpenOptions::new().read(true).write(true).open(&upload)?;
    let actual = file.metadata()?.len();
    if actual < app.received_bytes {
        return Err(invalid_data(format!(
            "app {} upload is shorter than its catalog: {actual} < {}",
            app.app_id, app.received_bytes
        )));
    }
    if actual > app.received_bytes {
        file.set_len(app.received_bytes)?;
        file.sync_all()?;
    }
    Ok(())
}

fn extract_dpk(archive: &Path, work_root: &Path, max_extracted_bytes: u64) -> Result<PathBuf> {
    inspect_archive(archive, max_extracted_bytes)?;
    let staging = work_root.join(".dpk.extracting");
    let final_root = work_root.join("dpk");
    if staging.exists() || final_root.exists() {
        return Err(invalid_input(format!(
            "DPK extraction destination already exists in {}",
            work_root.display()
        )));
    }
    fs::create_dir(&staging)?;
    let mut guard = DirectoryGuard::new(staging.clone());
    let output = Command::new("unzip")
        .arg("-qq")
        .arg("-o")
        .arg(archive)
        .arg("-d")
        .arg(&staging)
        .stdin(Stdio::null())
        .output()
        .map_err(|error| invalid_input(format!("execute unzip: {error}")))?;
    if !output.status.success() {
        return Err(invalid_data(format!(
            "extract DPK failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    let mut extracted_bytes = 0_u64;
    validate_extracted_tree(&staging, &mut extracted_bytes, max_extracted_bytes)?;
    fs::rename(&staging, &final_root)?;
    guard.disarm();
    File::open(work_root)?.sync_all()?;
    Ok(final_root)
}

fn inspect_archive(archive: &Path, max_extracted_bytes: u64) -> Result<()> {
    let listing = Command::new("unzip")
        .arg("-Z1")
        .arg(archive)
        .output()
        .map_err(|error| invalid_input(format!("execute unzip listing: {error}")))?;
    if !listing.status.success() {
        return Err(invalid_data(format!(
            "list DPK failed: {}",
            String::from_utf8_lossy(&listing.stderr).trim()
        )));
    }
    let listing = String::from_utf8(listing.stdout)
        .map_err(|_| invalid_data("DPK archive contains non-UTF-8 entry names"))?;
    let mut entries = BTreeSet::new();
    for raw in listing.lines() {
        let normalized = normalize_relative_path(raw)?;
        if normalized.as_os_str().is_empty() {
            continue;
        }
        if entries.len() >= MAX_ARCHIVE_ENTRIES {
            return Err(invalid_input("DPK archive contains too many entries"));
        }
        let name = normalized.to_string_lossy().replace('\\', "/");
        if !entries.insert(name.clone()) {
            return Err(invalid_data(format!("DPK archive repeats entry {name:?}")));
        }
    }
    if !entries.contains("META-INF/configure.json") {
        return Err(invalid_data(
            "DPK archive is missing META-INF/configure.json",
        ));
    }

    let details = Command::new("unzip")
        .arg("-Z")
        .arg("-l")
        .arg(archive)
        .output()
        .map_err(|error| invalid_input(format!("execute zipinfo listing: {error}")))?;
    if !details.status.success() {
        return Err(invalid_data(format!(
            "inspect DPK failed: {}",
            String::from_utf8_lossy(&details.stderr).trim()
        )));
    }
    let details = String::from_utf8(details.stdout)
        .map_err(|_| invalid_data("DPK attribute listing is not UTF-8"))?;
    let mut total = 0_u64;
    for line in details.lines() {
        let mode = line.as_bytes().first().copied();
        if !matches!(mode, Some(b'-' | b'd' | b'l')) {
            continue;
        }
        if mode == Some(b'l') {
            return Err(invalid_input("DPK archive contains a symbolic link"));
        }
        let fields = line.split_whitespace().collect::<Vec<_>>();
        let size = fields
            .get(3)
            .ok_or_else(|| invalid_data("cannot parse DPK entry size"))?
            .parse::<u64>()?;
        total = total
            .checked_add(size)
            .ok_or_else(|| invalid_input("DPK extracted size overflow"))?;
        if total > max_extracted_bytes {
            return Err(invalid_input(format!(
                "DPK extracted size exceeds {max_extracted_bytes} bytes"
            )));
        }
    }
    Ok(())
}

fn normalize_relative_path(raw: &str) -> Result<PathBuf> {
    if raw.contains('\\') || raw.contains('\0') {
        return Err(invalid_input(format!("unsafe DPK path {raw:?}")));
    }
    let mut result = PathBuf::new();
    for component in Path::new(raw).components() {
        match component {
            Component::CurDir => {}
            Component::Normal(value) => result.push(value),
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(invalid_input(format!("unsafe DPK path {raw:?}")))
            }
        }
    }
    Ok(result)
}

fn validate_extracted_tree(
    directory: &Path,
    total: &mut u64,
    max_extracted_bytes: u64,
) -> Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        if file_type.is_symlink() {
            return Err(invalid_input(format!(
                "extracted DPK contains symbolic link {}",
                entry.path().display()
            )));
        }
        if file_type.is_dir() {
            validate_extracted_tree(&entry.path(), total, max_extracted_bytes)?;
        } else if file_type.is_file() {
            *total = total
                .checked_add(entry.metadata()?.len())
                .ok_or_else(|| invalid_input("DPK extracted size overflow"))?;
            if *total > max_extracted_bytes {
                return Err(invalid_input(format!(
                    "DPK extracted size exceeds {max_extracted_bytes} bytes"
                )));
            }
        } else {
            return Err(invalid_input(format!(
                "extracted DPK contains a special file {}",
                entry.path().display()
            )));
        }
    }
    Ok(())
}

fn resolve_entry(dpk_root: &Path) -> Result<PathBuf> {
    let configure_path = dpk_root.join("META-INF/configure.json");
    let configure: Value = serde_json::from_slice(&fs::read(&configure_path)?)?;
    let entry = configure
        .get("entry")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_data("DPK configure.json has no string entry"))?;
    let relative = normalize_relative_path(entry)?;
    if relative.as_os_str().is_empty() {
        return Err(invalid_data("DPK entry is empty"));
    }
    let entry = fs::canonicalize(dpk_root.join(relative))?;
    let root = fs::canonicalize(dpk_root)?;
    if !entry.starts_with(&root) || !entry.is_file() {
        return Err(invalid_input(format!(
            "DPK entry is not a regular file below its root: {}",
            entry.display()
        )));
    }
    Ok(entry)
}

fn write_runtime_config(
    entry: &Path,
    app_id: u32,
    port: u16,
    config: &AppServiceConfig,
) -> Result<()> {
    let directory = entry
        .parent()
        .ok_or_else(|| invalid_data("DPK entry has no parent directory"))?;
    let value = json!({
        "executor": "DarwinOS",
        "ip": config.api_ip,
        "port": config.api_port,
        "app_id": app_id,
        "app_ports": [port],
        "task_server_ip": config.api_ip,
        "task_server_port": config.api_port,
        "app_server_ip": config.api_ip,
        "app_server_port": config.api_port,
        "target_id": app_id,
        "self_id": app_id,
    });
    atomic_write(
        &directory.join("config_os.json"),
        &serde_json::to_vec_pretty(&value)?,
    )
}

fn spawn_app(entry: &Path, app_id: u32, port: u16, config: &AppServiceConfig) -> Result<Child> {
    let directory = entry
        .parent()
        .ok_or_else(|| invalid_data("DPK entry has no parent directory"))?;
    let stdout = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(directory.join("app.log"))?;
    let stderr = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(directory.join("error.log"))?;
    let mut command = if cfg!(target_os = "linux") {
        let mut command = Command::new("setsid");
        command.arg(&config.python_executable);
        command
    } else {
        Command::new(&config.python_executable)
    };
    command
        .arg(entry)
        .current_dir(directory)
        .env("PYTHONUNBUFFERED", "1")
        .env("DARWIN_APP_ID", app_id.to_string())
        .env("DARWIN_APP_PORT", port.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .spawn()
        .map_err(|error| invalid_input(format!("start DPK entry {}: {error}", entry.display())))
}

fn terminate_child(child: &mut Child, grace_ms: u64) -> Result<()> {
    if child.try_wait()?.is_some() {
        return Ok(());
    }
    let pid = child.id();
    let signal_target = if cfg!(target_os = "linux") {
        format!("-{pid}")
    } else {
        pid.to_string()
    };
    let _ = Command::new("kill")
        .arg("-TERM")
        .arg("--")
        .arg(&signal_target)
        .status();
    let deadline = std::time::Instant::now() + Duration::from_millis(grace_ms);
    while std::time::Instant::now() < deadline {
        if child.try_wait()?.is_some() {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(10));
    }
    let _ = Command::new("kill")
        .arg("-KILL")
        .arg("--")
        .arg(&signal_target)
        .status();
    let _ = child.kill();
    let _ = child.wait()?;
    Ok(())
}

fn find_app_mut(catalog: &mut AppCatalogDocument, app_id: u32) -> Result<&mut AppRecord> {
    catalog
        .apps
        .iter_mut()
        .find(|app| app.app_id == app_id)
        .ok_or_else(|| invalid_input(format!("unknown app ID {app_id}")))
}

fn validate_catalog(catalog: &AppCatalogDocument, config: &AppServiceConfig) -> Result<()> {
    if catalog.format_version != APP_CATALOG_FORMAT_VERSION || catalog.next_app_id == 0 {
        return Err(invalid_data("invalid app catalog header"));
    }
    let mut app_ids = BTreeSet::new();
    let mut ports = BTreeSet::new();
    let mut tasks = BTreeSet::new();
    let mut previous = None;
    for app in &catalog.apps {
        if app.app_id == 0 || !app_ids.insert(app.app_id) {
            return Err(invalid_data("app catalog repeats or uses app ID zero"));
        }
        if previous.is_some_and(|value| app.app_id <= value) {
            return Err(invalid_data("app catalog is not app-ID sorted"));
        }
        previous = Some(app.app_id);
        if app.app_id >= catalog.next_app_id {
            return Err(invalid_data(
                "app catalog next_app_id does not exceed all records",
            ));
        }
        if app.board_id != config.board_id
            || app.slice_count == 0
            || app.next_slice_id == 0
            || app.next_slice_id > app.slice_count.saturating_add(1)
            || app.dpk_identity.len() != 64
            || !app
                .dpk_identity
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(invalid_data(format!(
                "invalid catalog record for app {}",
                app.app_id
            )));
        }
        for port in &app.ports {
            if !(config.port_start..=config.port_end).contains(port) || !ports.insert(*port) {
                return Err(invalid_data(format!(
                    "invalid or duplicate service port {port}"
                )));
            }
        }
        for task_id in &app.task_ids {
            if !tasks.insert(*task_id) {
                return Err(invalid_data(format!(
                    "task {task_id} belongs to multiple apps"
                )));
            }
        }
    }
    Ok(())
}

fn persist_catalog(path: &Path, catalog: &AppCatalogDocument) -> Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| invalid_data(format!("system clock before Unix epoch: {error}")))?
        .as_nanos();
    let bytes = serde_json::to_vec_pretty(catalog)?;
    for attempt in 0..100_u32 {
        let staging = parent.join(format!(
            ".{APP_CATALOG_FILE}.staging-{}-{nanos}-{attempt}",
            std::process::id()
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
    Err(invalid_data("could not allocate app catalog staging file"))
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let staging = parent.join(format!(".config_os.json.staging-{}", std::process::id()));
    let mut guard = FileGuard::new(staging.clone());
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&staging)?;
    file.write_all(bytes)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    drop(file);
    fs::rename(&staging, path)?;
    guard.disarm();
    File::open(parent)?.sync_all()?;
    Ok(())
}

fn cleanup_catalog_staging(root: &Path) -> Result<()> {
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        if entry.file_type()?.is_file()
            && entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with(&format!(".{APP_CATALOG_FILE}.staging-")))
        {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

struct DirectoryGuard(Option<PathBuf>);

impl DirectoryGuard {
    fn new(path: PathBuf) -> Self {
        Self(Some(path))
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for DirectoryGuard {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = fs::remove_dir_all(path);
        }
    }
}

struct FileGuard(Option<PathBuf>);

impl FileGuard {
    fn new(path: PathBuf) -> Self {
        Self(Some(path))
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for FileGuard {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = fs::remove_file(path);
        }
    }
}

fn default_max_upload_bytes() -> u64 {
    2 * 1024 * 1024 * 1024
}

fn default_max_extracted_bytes() -> u64 {
    8 * 1024 * 1024 * 1024
}

fn default_startup_grace_ms() -> u64 {
    25
}

fn default_shutdown_grace_ms() -> u64 {
    1_000
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct TickDomainProbe {
        calls: Vec<String>,
    }

    impl TaskApi for TickDomainProbe {
        fn task_create(&mut self, _spec: TaskCreateSpec) -> Result<u32> {
            Ok(1)
        }

        fn task_release(&mut self, _task_id: u32) -> Result<()> {
            Ok(())
        }

        fn task_input_spike(&mut self, _task_id: u32, _ticks: Vec<Vec<u64>>) -> Result<u32> {
            Ok(1)
        }

        fn task_output_spike(&mut self, _task_id: u32, _spk_id: u32) -> Result<Vec<Vec<u64>>> {
            Ok(Vec::new())
        }

        fn tick_domain_input_spike(
            &mut self,
            task_id: u32,
            member_id: &str,
            epoch: u64,
            _input_ids: Vec<u64>,
        ) -> Result<Value> {
            self.calls
                .push(format!("input:{task_id}:{member_id}:{epoch}"));
            Ok(json!({"status": 0, "ready": false}))
        }

        fn tick_domain_input_spikes_bulk(
            &mut self,
            task_id: u32,
            start_epoch: u64,
            member_ticks: BTreeMap<String, Vec<Vec<u64>>>,
        ) -> Result<Value> {
            self.calls.push(format!(
                "input_bulk:{task_id}:{start_epoch}:{}",
                member_ticks.values().next().map(Vec::len).unwrap_or_default()
            ));
            Ok(json!({"status": 0, "ready": true, "epoch_count": 2, "spk_id": 10}))
        }

        fn tick_domain_output_spike(
            &mut self,
            task_id: u32,
            member_id: &str,
            spk_id: u32,
        ) -> Result<Vec<Vec<u64>>> {
            self.calls
                .push(format!("output:{task_id}:{member_id}:{spk_id}"));
            Ok(vec![vec![4097]])
        }

        fn tick_domain_reset(&mut self, task_id: u32) -> Result<()> {
            self.calls.push(format!("reset:{task_id}"));
            Ok(())
        }

        fn tick_domain_deadline(&mut self, task_id: u32, epoch: u64) -> Result<Value> {
            self.calls.push(format!("deadline:{task_id}:{epoch}"));
            Ok(json!({"status": 0, "poisoned": true}))
        }

        fn tick_domain_release_member(&mut self, task_id: u32, member_id: &str) -> Result<Value> {
            self.calls.push(format!("release:{task_id}:{member_id}"));
            Ok(json!({"status": 0, "destroyed": false}))
        }

        fn task_set_tick_len(&mut self, _task_id: u32, _tick_len_ms: u32) -> Result<()> {
            Ok(())
        }

        fn core_reset(&mut self, _task_id: u32) -> Result<()> {
            Ok(())
        }

        fn core_state_write(&mut self, _task_id: u32) -> Result<()> {
            Ok(())
        }
    }

    fn test_root(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "darwin-app-service-{label}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn config(root: &Path, port_start: u16) -> AppServiceConfig {
        AppServiceConfig {
            state_root: root.to_path_buf(),
            board_id: 0,
            api_ip: "127.0.0.1".to_string(),
            api_port: 18089,
            public_ip: "127.0.0.1".to_string(),
            port_start,
            port_end: port_start + 2,
            python_executable: PathBuf::from("/usr/bin/python3"),
            max_upload_bytes: 16 * 1024 * 1024,
            max_extracted_bytes: 32 * 1024 * 1024,
            startup_grace_ms: 50,
            shutdown_grace_ms: 500,
        }
    }

    #[test]
    fn app_control_delegates_tick_domain_lifecycle() {
        let root = test_root("tick-domain-delegation");
        let apps = AppManager::open(config(&root, 20_500)).unwrap();
        let mut service = AppControlService::new(TickDomainProbe::default(), apps);

        assert_eq!(
            service
                .tick_domain_input_spike(7, "fanout-a", 3, vec![1, 2])
                .unwrap()["ready"],
            false
        );
        assert_eq!(
            service
                .tick_domain_input_spikes_bulk(
                    7,
                    4,
                    BTreeMap::from([
                        ("fanout-a".to_string(), vec![vec![1], vec![]]),
                        ("fanout-b".to_string(), vec![vec![], vec![2]]),
                    ]),
                )
                .unwrap()["epoch_count"],
            2
        );
        assert_eq!(
            service.tick_domain_output_spike(7, "fanout-a", 9).unwrap(),
            vec![vec![4097]]
        );
        service.tick_domain_reset(7).unwrap();
        assert_eq!(
            service.tick_domain_deadline(7, 4).unwrap()["poisoned"],
            true
        );
        assert_eq!(
            service.tick_domain_release_member(7, "fanout-a").unwrap()["destroyed"],
            false
        );
        assert_eq!(
            service.tasks.calls,
            [
                "input:7:fanout-a:3",
                "input_bulk:7:4:2",
                "output:7:fanout-a:9",
                "reset:7",
                "deadline:7:4",
                "release:7:fanout-a",
            ]
        );
        drop(service);
        fs::remove_dir_all(root).unwrap();
    }

    fn make_dpk(root: &Path) -> Vec<u8> {
        let source = root.join("source");
        fs::create_dir_all(source.join("META-INF")).unwrap();
        fs::create_dir_all(source.join("script")).unwrap();
        fs::create_dir_all(source.join("config/model")).unwrap();
        fs::write(
            source.join("META-INF/configure.json"),
            br#"{"entry":"./script/main.py"}"#,
        )
        .unwrap();
        fs::write(
            source.join("script/main.py"),
            b"import json,time\nfrom pathlib import Path\nc=json.loads(Path('config_os.json').read_text())\nPath('started.json').write_text(json.dumps(c))\ntime.sleep(30)\n",
        )
        .unwrap();
        fs::write(source.join("config/model/marker.bin"), b"model").unwrap();
        let archive = root.join("fixture.dpk");
        let output = Command::new("zip")
            .arg("-qr")
            .arg(&archive)
            .arg("META-INF")
            .arg("script")
            .arg("config")
            .current_dir(&source)
            .output()
            .unwrap();
        assert!(output.status.success());
        fs::read(archive).unwrap()
    }

    fn slice(
        app_id: u32,
        identity: &str,
        slice_count: u32,
        slice_id: u32,
        body: Vec<u8>,
    ) -> AppInstallSlice {
        AppInstallSlice {
            app_id,
            board_id: 0,
            raw_file_name: "/client/fixture.dpk".to_string(),
            dpk_identity: identity.to_string(),
            slice_count,
            slice_id,
            body,
        }
    }

    #[test]
    fn receives_slices_launches_and_uninstalls_a_dpk() {
        let root = test_root("lifecycle");
        fs::create_dir(&root).unwrap();
        let wire = make_dpk(&root);
        let split = wire.len() / 2;
        let mut manager = AppManager::open(config(&root.join("state"), 23022)).unwrap();
        let first = manager
            .install_slice(slice(0, "", 2, 1, wire[..split].to_vec()))
            .unwrap();
        assert_eq!(first.app_id, 1);
        assert!(first.app_url.is_none());
        let final_reply = manager
            .install_slice(slice(
                first.app_id,
                &first.dpk_identity,
                2,
                2,
                wire[split..].to_vec(),
            ))
            .unwrap();
        assert_eq!(final_reply.ports, vec![23022]);
        let started = root.join("state/work_1/dpk/script/started.json");
        for _ in 0..100 {
            if started.exists() {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        let runtime: Value = serde_json::from_slice(&fs::read(started).unwrap()).unwrap();
        assert_eq!(runtime["app_id"], 1);
        assert_eq!(runtime["app_ports"], json!([23022]));
        assert_eq!(manager.map_ports(1).unwrap(), vec![23022]);
        assert!(manager
            .resolve_model_path(
                1,
                &root.join("state/work_1/dpk/script").display().to_string()
            )
            .is_ok());
        assert_eq!(
            manager.resolve_model_path(1, "/config/model").unwrap(),
            fs::canonicalize(root.join("state/work_1/dpk/config/model")).unwrap()
        );
        assert_eq!(
            manager.resolve_model_path(1, "config/model").unwrap(),
            fs::canonicalize(root.join("state/work_1/dpk/config/model")).unwrap()
        );
        assert!(manager.resolve_model_path(1, "/../tmp").is_err());
        assert!(manager.resolve_model_path(1, "/tmp").is_err());
        assert!(manager.begin_uninstall(1).unwrap().is_empty());
        manager.finish_uninstall(1).unwrap();
        assert!(manager.map_ports(1).is_err());
        drop(manager);
        let reopened = AppManager::open(config(&root.join("state"), 23022)).unwrap();
        drop(reopened);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn rejects_out_of_order_and_unsafe_archive_paths() {
        let root = test_root("validation");
        fs::create_dir(&root).unwrap();
        let wire = make_dpk(&root);
        let mut manager = AppManager::open(config(&root.join("state"), 23122)).unwrap();
        let first = manager
            .install_slice(slice(0, "", 2, 1, wire[..100].to_vec()))
            .unwrap();
        assert!(manager
            .install_slice(slice(
                first.app_id,
                &first.dpk_identity,
                2,
                1,
                wire[100..].to_vec(),
            ))
            .is_err());
        assert!(normalize_relative_path("../../escape").is_err());
        assert!(normalize_relative_path("/absolute").is_err());
        drop(manager);
        fs::remove_dir_all(root).unwrap();
    }
}
