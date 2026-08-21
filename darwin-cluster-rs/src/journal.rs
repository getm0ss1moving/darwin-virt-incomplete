use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::recipe::{RecipeAdmissionReason, RecipeExecutionAdmission, RecipeExecutionMode};
use crate::{invalid_data, invalid_input, Result};

pub const TASK_JOURNAL_FORMAT_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskJournalPhase {
    Deploying,
    Active,
    Releasing,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TickDomainJournalBinding {
    pub domain_id: String,
    pub owner_member_id: String,
    pub member_ids: Vec<String>,
    pub active_member_ids: Vec<String>,
    pub manifest_sha256: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TaskJournalRecord {
    pub task_id: u32,
    pub model_path: String,
    pub bundle_root: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployment_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deploy_commands: Option<u32>,
    pub offset: [i32; 2],
    pub tick_len_ms: u32,
    #[serde(default)]
    pub execution_admission: RecipeExecutionAdmission,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tick_domain: Option<TickDomainJournalBinding>,
    pub phase: TaskJournalPhase,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TaskJournalDocument {
    pub format_version: u32,
    pub board_id: i64,
    pub generation: u64,
    pub tasks: Vec<TaskJournalRecord>,
}

impl TaskJournalDocument {
    fn empty(board_id: i64) -> Self {
        Self {
            format_version: TASK_JOURNAL_FORMAT_VERSION,
            board_id,
            generation: 0,
            tasks: Vec::new(),
        }
    }

    pub fn requires_recovery(&self) -> bool {
        !self.tasks.is_empty()
    }

    pub fn has_uncertain_transition(&self) -> bool {
        self.tasks
            .iter()
            .any(|task| task.phase != TaskJournalPhase::Active)
    }
}

pub struct TaskJournal {
    path: PathBuf,
    lock: File,
    document: TaskJournalDocument,
}

impl TaskJournal {
    pub fn open(path: impl AsRef<Path>, board_id: i64) -> Result<Self> {
        let path = path.as_ref();
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path(path))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(invalid_input(format!(
                    "task journal is already owned by another Cluster: {}",
                    path.display()
                )))
            }
            Err(std::fs::TryLockError::Error(error)) => return Err(error.into()),
        }
        cleanup_staging(path)?;
        let document = if path.exists() {
            load_task_journal(path)?
        } else {
            let document = TaskJournalDocument::empty(board_id);
            persist_document(path, &document)?;
            document
        };
        if document.board_id != board_id {
            return Err(invalid_input(format!(
                "task journal owns board {}, requested board {board_id}",
                document.board_id
            )));
        }
        Ok(Self {
            path: path.to_path_buf(),
            lock,
            document,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn document(&self) -> &TaskJournalDocument {
        &self.document
    }

    pub fn begin_deploy(&mut self, mut record: TaskJournalRecord) -> Result<()> {
        record.phase = TaskJournalPhase::Deploying;
        self.begin_deploy_many(vec![record])
    }

    pub fn begin_deploy_many(&mut self, mut records: Vec<TaskJournalRecord>) -> Result<()> {
        if records.is_empty() {
            return Err(invalid_input("task journal deploy batch cannot be empty"));
        }
        let mut task_ids = BTreeSet::new();
        for record in &mut records {
            if !task_ids.insert(record.task_id) {
                return Err(invalid_input(format!(
                    "task journal deploy batch repeats task {}",
                    record.task_id
                )));
            }
            if self
                .document
                .tasks
                .iter()
                .any(|task| task.task_id == record.task_id)
            {
                return Err(invalid_input(format!(
                    "task journal already contains task {}",
                    record.task_id
                )));
            }
            record.phase = TaskJournalPhase::Deploying;
        }
        self.update(move |document| {
            document.tasks.extend(records);
            document.tasks.sort_by_key(|task| task.task_id);
            Ok(())
        })
    }

    pub fn mark_active(&mut self, task_id: u32) -> Result<()> {
        self.mark_active_many(&[task_id])
    }

    pub fn mark_active_many(&mut self, task_ids: &[u32]) -> Result<()> {
        if task_ids.is_empty() {
            return Err(invalid_input("task journal active batch cannot be empty"));
        }
        let unique = task_ids.iter().copied().collect::<BTreeSet<_>>();
        if unique.len() != task_ids.len() {
            return Err(invalid_input("task journal active batch repeats a task"));
        }
        self.update(|document| {
            for task_id in task_ids {
                let task = find_task_mut(document, *task_id)?;
                if task.phase != TaskJournalPhase::Deploying {
                    return Err(invalid_input(format!(
                        "task {task_id} journal phase is {:?}, expected {:?}",
                        task.phase,
                        TaskJournalPhase::Deploying
                    )));
                }
            }
            for task_id in task_ids {
                find_task_mut(document, *task_id)?.phase = TaskJournalPhase::Active;
            }
            Ok(())
        })
    }

    pub fn mark_releasing(&mut self, task_id: u32) -> Result<()> {
        self.update(|document| {
            let task = find_task_mut(document, task_id)?;
            match task.phase {
                TaskJournalPhase::Active | TaskJournalPhase::Releasing => {
                    task.phase = TaskJournalPhase::Releasing;
                    Ok(())
                }
                TaskJournalPhase::Deploying => Err(invalid_input(format!(
                    "task {task_id} cannot release while deployment is uncertain"
                ))),
            }
        })
    }

    pub fn remove_released(&mut self, task_id: u32) -> Result<()> {
        self.update(|document| {
            let index = document
                .tasks
                .iter()
                .position(|task| task.task_id == task_id)
                .ok_or_else(|| invalid_input(format!("task journal has no task {task_id}")))?;
            if document.tasks[index].phase != TaskJournalPhase::Releasing {
                return Err(invalid_input(format!(
                    "task {task_id} is not in releasing phase"
                )));
            }
            document.tasks.remove(index);
            Ok(())
        })
    }

    pub fn update_tick_domain_members(
        &mut self,
        task_id: u32,
        mut member_ids: Vec<String>,
    ) -> Result<()> {
        member_ids.sort();
        self.update(|document| {
            let task = find_task_mut(document, task_id)?;
            let domain = task.tick_domain.as_mut().ok_or_else(|| {
                invalid_input(format!("task {task_id} has no TickDomain journal binding"))
            })?;
            domain.active_member_ids = member_ids;
            Ok(())
        })
    }

    pub fn clear_after_node_reset(&mut self) -> Result<()> {
        self.update(|document| {
            document.tasks.clear();
            Ok(())
        })
    }

    fn update(
        &mut self,
        mutate: impl FnOnce(&mut TaskJournalDocument) -> Result<()>,
    ) -> Result<()> {
        let mut next = self.document.clone();
        mutate(&mut next)?;
        next.generation = next
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid_data("task journal generation overflows u64"))?;
        validate_document(&next)?;
        persist_document(&self.path, &next)?;
        self.document = next;
        Ok(())
    }
}

impl Drop for TaskJournal {
    fn drop(&mut self) {
        let _ = self.lock.unlock();
    }
}

pub fn load_task_journal(path: impl AsRef<Path>) -> Result<TaskJournalDocument> {
    let path = path.as_ref();
    let document: TaskJournalDocument = serde_json::from_slice(&fs::read(path)?)?;
    validate_document(&document)?;
    Ok(document)
}

fn find_task_mut(
    document: &mut TaskJournalDocument,
    task_id: u32,
) -> Result<&mut TaskJournalRecord> {
    document
        .tasks
        .iter_mut()
        .find(|task| task.task_id == task_id)
        .ok_or_else(|| invalid_input(format!("task journal has no task {task_id}")))
}

fn validate_document(document: &TaskJournalDocument) -> Result<()> {
    if document.format_version != TASK_JOURNAL_FORMAT_VERSION {
        return Err(invalid_data(format!(
            "unsupported task journal format {}, expected {TASK_JOURNAL_FORMAT_VERSION}",
            document.format_version
        )));
    }
    let mut task_ids = BTreeSet::new();
    let mut previous = None;
    for task in &document.tasks {
        if !(1..=0x1fff).contains(&task.task_id) {
            return Err(invalid_data(format!(
                "task journal ID {} is outside 1..=8191",
                task.task_id
            )));
        }
        if !task_ids.insert(task.task_id) {
            return Err(invalid_data(format!(
                "task journal repeats task ID {}",
                task.task_id
            )));
        }
        if previous.is_some_and(|value| task.task_id <= value) {
            return Err(invalid_data("task journal records are not task-ID sorted"));
        }
        previous = Some(task.task_id);
        if task.model_path.is_empty() || task.bundle_root.as_os_str().is_empty() {
            return Err(invalid_data(format!(
                "task {} journal identity has an empty path",
                task.task_id
            )));
        }
        if task.registry_version.is_some() != task.artifact_sha256.is_some() {
            return Err(invalid_data(format!(
                "task {} journal registry version and artifact digest must appear together",
                task.task_id
            )));
        }
        if task.deployment_sha256.is_some() != task.deploy_commands.is_some() {
            return Err(invalid_data(format!(
                "task {} journal deployment digest and command count must appear together",
                task.task_id
            )));
        }
        if task.registry_version.as_ref().is_some_and(|version| {
            version.is_empty()
                || version.len() > 128
                || !version.as_bytes()[0].is_ascii_alphanumeric()
                || !version
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        }) {
            return Err(invalid_data(format!(
                "task {} journal has an invalid registry version",
                task.task_id
            )));
        }
        if task.artifact_sha256.as_ref().is_some_and(|digest| {
            digest.len() != 64
                || !digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        }) {
            return Err(invalid_data(format!(
                "task {} journal has an invalid artifact digest",
                task.task_id
            )));
        }
        if task.deployment_sha256.as_ref().is_some_and(|digest| {
            digest.len() != 64
                || !digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        }) {
            return Err(invalid_data(format!(
                "task {} journal has an invalid deployment digest",
                task.task_id
            )));
        }
        if task.deploy_commands == Some(0) {
            return Err(invalid_data(format!(
                "task {} journal has zero Deploy commands",
                task.task_id
            )));
        }
        if task.offset.iter().any(|coordinate| *coordinate < 0) {
            return Err(invalid_data(format!(
                "task {} journal offset is negative: {:?}",
                task.task_id, task.offset
            )));
        }
        let admission = &task.execution_admission;
        if admission.profile_id.as_ref().is_some_and(|profile| {
            profile.is_empty()
                || !profile
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        }) {
            return Err(invalid_data(format!(
                "task {} journal has an unsafe compatibility profile",
                task.task_id
            )));
        }
        if admission.effective_mode == RecipeExecutionMode::TickDomainLockstep
            && (admission.requested_mode != RecipeExecutionMode::TickDomainLockstep
                || admission.reason != RecipeAdmissionReason::ExactHashBinding
                || admission.profile_id.is_none())
        {
            return Err(invalid_data(format!(
                "task {} journal enables lockstep without an exact compatibility binding",
                task.task_id
            )));
        }
        if let Some(domain) = &task.tick_domain {
            if admission.effective_mode != RecipeExecutionMode::TickDomainLockstep
                || admission.reason != RecipeAdmissionReason::ExactHashBinding
            {
                return Err(invalid_data(format!(
                    "task {} journal binds a TickDomain without exact lockstep admission",
                    task.task_id
                )));
            }
            validate_domain_identifier(task.task_id, "domain_id", &domain.domain_id)?;
            validate_domain_identifier(task.task_id, "owner_member_id", &domain.owner_member_id)?;
            if domain.member_ids.len() < 2 {
                return Err(invalid_data(format!(
                    "task {} journal TickDomain has fewer than two members",
                    task.task_id
                )));
            }
            if domain.active_member_ids.is_empty() {
                return Err(invalid_data(format!(
                    "task {} journal TickDomain has no active members",
                    task.task_id
                )));
            }
            let mut previous_member = None;
            for member_id in &domain.member_ids {
                validate_domain_identifier(task.task_id, "member_id", member_id)?;
                if previous_member.is_some_and(|previous: &str| member_id.as_str() <= previous) {
                    return Err(invalid_data(format!(
                        "task {} journal TickDomain members are repeated or unsorted",
                        task.task_id
                    )));
                }
                previous_member = Some(member_id);
            }
            if !domain
                .member_ids
                .iter()
                .any(|member| member == &domain.owner_member_id)
            {
                return Err(invalid_data(format!(
                    "task {} journal TickDomain owner is not a member",
                    task.task_id
                )));
            }
            let active_members = domain.active_member_ids.iter().collect::<BTreeSet<_>>();
            if active_members.len() != domain.active_member_ids.len()
                || domain
                    .active_member_ids
                    .iter()
                    .any(|member| !domain.member_ids.contains(member))
            {
                return Err(invalid_data(format!(
                    "task {} journal TickDomain active members are invalid",
                    task.task_id
                )));
            }
            if domain.manifest_sha256.len() != 64
                || !domain
                    .manifest_sha256
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            {
                return Err(invalid_data(format!(
                    "task {} journal has an invalid TickDomain manifest digest",
                    task.task_id
                )));
            }
        } else if admission.effective_mode == RecipeExecutionMode::TickDomainLockstep {
            return Err(invalid_data(format!(
                "task {} journal enables lockstep without a TickDomain binding",
                task.task_id
            )));
        }
    }
    Ok(())
}

fn validate_domain_identifier(task_id: u32, field: &str, value: &str) -> Result<()> {
    if value.is_empty()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(invalid_data(format!(
            "task {task_id} journal TickDomain {field} is unsafe"
        )));
    }
    Ok(())
}

fn persist_document(path: &Path, document: &TaskJournalDocument) -> Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| invalid_input("task journal path has no UTF-8 file name"))?;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| invalid_data(format!("system clock before Unix epoch: {error}")))?
        .as_nanos();
    let bytes = serde_json::to_vec_pretty(document)?;
    for attempt in 0..100_u32 {
        let staging = parent.join(format!(
            ".{file_name}.staging-{}-{nanos}-{attempt}",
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
        let mut guard = StagingGuard::new(staging.clone());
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
        "could not allocate a task journal staging file",
    ))
}

fn cleanup_staging(path: &Path) -> Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| invalid_input("task journal path has no UTF-8 file name"))?;
    let prefix = format!(".{file_name}.staging-");
    for entry in fs::read_dir(parent)? {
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

fn lock_path(path: &Path) -> PathBuf {
    path.with_extension("lock")
}

struct StagingGuard {
    path: Option<PathBuf>,
}

impl StagingGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for StagingGuard {
    fn drop(&mut self) {
        if let Some(path) = &self.path {
            let _ = fs::remove_file(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_path(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "darwin-task-journal-{label}-{}-{}.json",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn record(task_id: u32) -> TaskJournalRecord {
        TaskJournalRecord {
            task_id,
            model_path: format!("/models/{task_id}"),
            bundle_root: PathBuf::from(format!("/bundles/{task_id}")),
            registry_version: None,
            artifact_sha256: None,
            deployment_sha256: Some("11".repeat(32)),
            deploy_commands: Some(2),
            offset: [4, 1],
            tick_len_ms: 1,
            execution_admission: RecipeExecutionAdmission::default(),
            tick_domain: None,
            phase: TaskJournalPhase::Active,
        }
    }

    #[test]
    fn persists_the_validated_task_lifecycle() {
        let path = test_path("lifecycle");
        let mut journal = TaskJournal::open(&path, 0).unwrap();
        assert_eq!(journal.document().generation, 0);
        journal.begin_deploy(record(2)).unwrap();
        assert_eq!(
            journal.document().tasks[0].phase,
            TaskJournalPhase::Deploying
        );
        journal.mark_active(2).unwrap();
        journal.mark_releasing(2).unwrap();
        journal.remove_released(2).unwrap();
        assert_eq!(journal.document().generation, 4);
        assert!(!journal.document().requires_recovery());
        drop(journal);
        assert_eq!(load_task_journal(&path).unwrap().generation, 4);
        fs::remove_file(lock_path(&path)).unwrap();
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn batch_deploy_transitions_share_one_generation_per_phase() {
        let path = test_path("batch-lifecycle");
        let mut journal = TaskJournal::open(&path, 0).unwrap();

        journal
            .begin_deploy_many(vec![record(2), record(1)])
            .unwrap();
        assert_eq!(journal.document().generation, 1);
        assert_eq!(
            journal
                .document()
                .tasks
                .iter()
                .map(|task| (task.task_id, task.phase))
                .collect::<Vec<_>>(),
            [
                (1, TaskJournalPhase::Deploying),
                (2, TaskJournalPhase::Deploying),
            ]
        );

        journal.mark_active_many(&[2, 1]).unwrap();
        assert_eq!(journal.document().generation, 2);
        assert!(journal
            .document()
            .tasks
            .iter()
            .all(|task| task.phase == TaskJournalPhase::Active));
        drop(journal);

        assert_eq!(load_task_journal(&path).unwrap().generation, 2);
        fs::remove_file(lock_path(&path)).unwrap();
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn legacy_journal_defaults_execution_admission_to_serial() {
        let path = test_path("legacy-admission");
        fs::write(
            &path,
            br#"{
              "format_version": 1,
              "board_id": 0,
              "generation": 1,
              "tasks": [{
                "task_id": 1,
                "model_path": "/models/legacy",
                "bundle_root": "/bundles/legacy",
                "offset": [4, 1],
                "tick_len_ms": 1,
                "phase": "active"
              }]
            }"#,
        )
        .unwrap();
        let loaded = load_task_journal(&path).unwrap();
        assert_eq!(
            loaded.tasks[0].execution_admission,
            RecipeExecutionAdmission::default()
        );
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn journal_rejects_lockstep_without_exact_binding() {
        let path = test_path("invalid-admission");
        let mut task = record(1);
        task.execution_admission = RecipeExecutionAdmission {
            requested_mode: RecipeExecutionMode::TickDomainLockstep,
            effective_mode: RecipeExecutionMode::TickDomainLockstep,
            profile_id: Some("h1-fanout-v1".to_string()),
            reason: RecipeAdmissionReason::ProofSha256Mismatch,
        };
        task.tick_domain = Some(TickDomainJournalBinding {
            domain_id: "fanout-domain".to_string(),
            owner_member_id: "member-a".to_string(),
            member_ids: vec!["member-a".to_string(), "member-b".to_string()],
            active_member_ids: vec!["member-a".to_string(), "member-b".to_string()],
            manifest_sha256: "22".repeat(32),
        });
        let document = TaskJournalDocument {
            format_version: TASK_JOURNAL_FORMAT_VERSION,
            board_id: 0,
            generation: 1,
            tasks: vec![task],
        };
        fs::write(&path, serde_json::to_vec_pretty(&document).unwrap()).unwrap();
        assert!(load_task_journal(&path).is_err());
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn exact_execution_admission_survives_wal_roundtrip() {
        let path = test_path("exact-admission");
        let mut task = record(1);
        task.execution_admission = RecipeExecutionAdmission {
            requested_mode: RecipeExecutionMode::TickDomainLockstep,
            effective_mode: RecipeExecutionMode::TickDomainLockstep,
            profile_id: Some("h1-fanout-v1".to_string()),
            reason: RecipeAdmissionReason::ExactHashBinding,
        };
        task.tick_domain = Some(TickDomainJournalBinding {
            domain_id: "fanout-domain".to_string(),
            owner_member_id: "member-a".to_string(),
            member_ids: vec!["member-a".to_string(), "member-b".to_string()],
            active_member_ids: vec!["member-a".to_string(), "member-b".to_string()],
            manifest_sha256: "22".repeat(32),
        });
        let mut journal = TaskJournal::open(&path, 0).unwrap();
        journal.begin_deploy(task).unwrap();
        drop(journal);

        let loaded = load_task_journal(&path).unwrap();
        assert_eq!(
            loaded.tasks[0].execution_admission,
            RecipeExecutionAdmission {
                requested_mode: RecipeExecutionMode::TickDomainLockstep,
                effective_mode: RecipeExecutionMode::TickDomainLockstep,
                profile_id: Some("h1-fanout-v1".to_string()),
                reason: RecipeAdmissionReason::ExactHashBinding,
            }
        );
        assert_eq!(
            loaded.tasks[0]
                .tick_domain
                .as_ref()
                .unwrap()
                .manifest_sha256,
            "22".repeat(32)
        );
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn exclusive_lock_rejects_a_second_cluster_owner() {
        let path = test_path("lock");
        let journal = TaskJournal::open(&path, 0).unwrap();
        assert!(TaskJournal::open(&path, 0).is_err());
        drop(journal);
        assert!(TaskJournal::open(&path, 0).is_ok());
        fs::remove_file(lock_path(&path)).unwrap();
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn reopen_preserves_an_uncertain_deploy_and_cleans_staging() {
        let path = test_path("reopen");
        let mut journal = TaskJournal::open(&path, 0).unwrap();
        journal.begin_deploy(record(1)).unwrap();
        drop(journal);
        let staging = path.parent().unwrap().join(format!(
            ".{}.staging-dead",
            path.file_name().unwrap().to_string_lossy()
        ));
        fs::write(&staging, b"partial").unwrap();
        let journal = TaskJournal::open(&path, 0).unwrap();
        assert!(journal.document().requires_recovery());
        assert!(journal.document().has_uncertain_transition());
        assert!(!staging.exists());
        drop(journal);
        fs::remove_file(lock_path(&path)).unwrap();
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn rejects_invalid_phase_transitions_and_board_identity() {
        let path = test_path("invalid");
        let mut journal = TaskJournal::open(&path, 3).unwrap();
        journal.begin_deploy(record(1)).unwrap();
        assert!(journal.mark_releasing(1).is_err());
        assert!(journal.remove_released(1).is_err());
        drop(journal);
        assert!(TaskJournal::open(&path, 4).is_err());
        fs::remove_file(lock_path(&path)).unwrap();
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn loads_format_v1_records_written_before_registry_identity_fields() {
        let document: TaskJournalDocument = serde_json::from_value(serde_json::json!({
            "format_version": 1,
            "board_id": 0,
            "generation": 3,
            "tasks": [{
                "task_id": 1,
                "model_path": "/models/legacy",
                "bundle_root": "/bundles/legacy",
                "offset": [4, 1],
                "tick_len_ms": 1,
                "phase": "active"
            }]
        }))
        .unwrap();
        validate_document(&document).unwrap();
        assert_eq!(document.tasks[0].registry_version, None);
        assert_eq!(document.tasks[0].artifact_sha256, None);
        assert_eq!(document.tasks[0].deployment_sha256, None);
        assert_eq!(document.tasks[0].deploy_commands, None);
    }
}
