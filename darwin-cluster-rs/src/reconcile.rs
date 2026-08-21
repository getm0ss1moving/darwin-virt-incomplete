use std::collections::{BTreeMap, BTreeSet};

use darwin_node::deployment_identity::deployment_digest_hex;
use darwin_node::protocol::{RustNodeStatusBody, RustNodeTaskStatus};
use serde::Serialize;

use crate::journal::{TaskJournalDocument, TaskJournalPhase, TaskJournalRecord};
use crate::{invalid_data, Result};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileTaskState {
    ExactIdentity,
    IdentityMismatch,
    MissingOnNode,
    UntrackedOnNode,
    Unverifiable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileVerdict {
    Clean,
    ExactActiveResidency,
    ExactUncertainResidency,
    Unverifiable,
    Divergent,
    NodeRecoveryRequired,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct TaskReconciliation {
    pub task_id: u32,
    pub state: ReconcileTaskState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub journal_phase: Option<TaskJournalPhase>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_deploy_commands: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_deploy_commands: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_deployment_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_deployment_sha256: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct NodeJournalReconciliation {
    pub extension: &'static str,
    pub verdict: ReconcileVerdict,
    pub adoptable: bool,
    pub safe_to_clear_journal_without_reset: bool,
    pub recommended_action: &'static str,
    pub journal_board_id: i64,
    pub journal_generation: u64,
    pub journal_task_count: usize,
    pub node_status_format_version: u32,
    pub node_runtime_epoch: u64,
    pub node_recovery_required: bool,
    pub node_task_count: usize,
    pub tasks: Vec<TaskReconciliation>,
}

pub fn reconcile_node_with_journal(
    journal: &TaskJournalDocument,
    status: &RustNodeStatusBody,
) -> Result<NodeJournalReconciliation> {
    let journal_tasks = journal
        .tasks
        .iter()
        .map(|task| (task.task_id, task))
        .collect::<BTreeMap<_, _>>();
    if journal_tasks.len() != journal.tasks.len() {
        return Err(invalid_data("task journal contains duplicate task IDs"));
    }
    let mut node_tasks = BTreeMap::new();
    for task in &status.tasks {
        if node_tasks.insert(task.task_id, task).is_some() {
            return Err(invalid_data("Rust Node status contains duplicate task IDs"));
        }
    }

    let task_ids = journal_tasks
        .keys()
        .chain(node_tasks.keys())
        .copied()
        .collect::<BTreeSet<_>>();
    let tasks = task_ids
        .into_iter()
        .map(|task_id| {
            reconcile_task(
                task_id,
                journal_tasks.get(&task_id).copied(),
                node_tasks.get(&task_id).copied(),
            )
        })
        .collect::<Vec<_>>();

    let verdict = if status.recovery_required() {
        ReconcileVerdict::NodeRecoveryRequired
    } else if tasks.is_empty() {
        ReconcileVerdict::Clean
    } else if tasks.iter().any(|task| {
        matches!(
            task.state,
            ReconcileTaskState::IdentityMismatch
                | ReconcileTaskState::MissingOnNode
                | ReconcileTaskState::UntrackedOnNode
        )
    }) {
        ReconcileVerdict::Divergent
    } else if tasks
        .iter()
        .any(|task| task.state == ReconcileTaskState::Unverifiable)
    {
        ReconcileVerdict::Unverifiable
    } else if tasks
        .iter()
        .all(|task| task.journal_phase == Some(TaskJournalPhase::Active))
    {
        ReconcileVerdict::ExactActiveResidency
    } else {
        ReconcileVerdict::ExactUncertainResidency
    };
    let (safe_to_clear_journal_without_reset, recommended_action) = match verdict {
        ReconcileVerdict::Clean => (true, "none"),
        ReconcileVerdict::ExactActiveResidency => (
            false,
            "refuse or explicitly reset; deployment identity matches but RuntimeOS session and pending state are unavailable",
        ),
        ReconcileVerdict::ExactUncertainResidency => (
            false,
            "explicitly reset; deployment identity matches but the WAL transition is uncertain",
        ),
        ReconcileVerdict::Unverifiable => (
            false,
            "upgrade the Rust Node or redeploy after an explicit reset; identity is unavailable",
        ),
        ReconcileVerdict::Divergent => (
            false,
            "explicitly reset; journal and Node residency diverge and must not be adopted",
        ),
        ReconcileVerdict::NodeRecoveryRequired => (
            false,
            "explicitly reset; the Rust Node reports a hardware recovery fence",
        ),
    };

    Ok(NodeJournalReconciliation {
        extension: "rust-node-journal-reconcile-v1",
        verdict,
        adoptable: false,
        safe_to_clear_journal_without_reset,
        recommended_action,
        journal_board_id: journal.board_id,
        journal_generation: journal.generation,
        journal_task_count: journal.tasks.len(),
        node_status_format_version: status.format_version,
        node_runtime_epoch: status.runtime_epoch,
        node_recovery_required: status.recovery_required(),
        node_task_count: status.tasks.len(),
        tasks,
    })
}

fn reconcile_task(
    task_id: u32,
    journal: Option<&TaskJournalRecord>,
    node: Option<&RustNodeTaskStatus>,
) -> TaskReconciliation {
    let expected_deploy_commands = journal.and_then(|task| task.deploy_commands);
    let observed_deploy_commands = node.map(|task| task.deploy_commands);
    let expected_deployment_sha256 = journal.and_then(|task| task.deployment_sha256.clone());
    let observed_deployment_sha256 = node
        .and_then(|task| task.deployment_digest.as_ref())
        .map(deployment_digest_hex);
    let state = match (journal, node) {
        (Some(_), None) => ReconcileTaskState::MissingOnNode,
        (None, Some(_)) => ReconcileTaskState::UntrackedOnNode,
        (Some(_), Some(_)) => {
            let count_mismatch = expected_deploy_commands
                .is_some_and(|expected| Some(expected) != observed_deploy_commands);
            let digest_mismatch = expected_deployment_sha256
                .as_ref()
                .zip(observed_deployment_sha256.as_ref())
                .is_some_and(|(expected, observed)| expected != observed);
            if count_mismatch || digest_mismatch {
                ReconcileTaskState::IdentityMismatch
            } else if expected_deploy_commands.is_some()
                && expected_deployment_sha256.is_some()
                && observed_deployment_sha256.is_some()
            {
                ReconcileTaskState::ExactIdentity
            } else {
                ReconcileTaskState::Unverifiable
            }
        }
        (None, None) => unreachable!("task ID came from at least one task map"),
    };
    TaskReconciliation {
        task_id,
        state,
        journal_phase: journal.map(|task| task.phase),
        expected_deploy_commands,
        observed_deploy_commands,
        expected_deployment_sha256,
        observed_deployment_sha256,
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use darwin_node::protocol::{
        RustNodeTaskStatus, RUST_NODE_STATUS_FORMAT_VERSION, RUST_NODE_STATUS_RECOVERY_REQUIRED,
    };

    use super::*;

    fn journal_task(task_id: u32, phase: TaskJournalPhase) -> TaskJournalRecord {
        TaskJournalRecord {
            task_id,
            model_path: format!("/models/{task_id}"),
            bundle_root: PathBuf::from(format!("/bundles/{task_id}")),
            registry_version: None,
            artifact_sha256: None,
            deployment_sha256: Some("ab".repeat(32)),
            deploy_commands: Some(2),
            offset: [0, 0],
            tick_len_ms: 1,
            execution_admission: crate::recipe::RecipeExecutionAdmission::default(),
            tick_domain: None,
            phase,
        }
    }

    fn journal(tasks: Vec<TaskJournalRecord>) -> TaskJournalDocument {
        TaskJournalDocument {
            format_version: 1,
            board_id: 0,
            generation: 7,
            tasks,
        }
    }

    fn node_task(task_id: u32) -> RustNodeTaskStatus {
        RustNodeTaskStatus {
            task_id,
            deploy_commands: 2,
            time_parity: 0,
            sync_target_count: 1,
            deployment_digest: Some([0xab; 32]),
            tick_length_flits: vec![(2, 0xe000_03e7)],
        }
    }

    fn status(tasks: Vec<RustNodeTaskStatus>) -> RustNodeStatusBody {
        RustNodeStatusBody {
            format_version: RUST_NODE_STATUS_FORMAT_VERSION,
            flags: 0,
            runtime_epoch: 99,
            current_time_parity: 0,
            tasks,
        }
    }

    #[test]
    fn empty_journal_and_node_are_clean() {
        let result = reconcile_node_with_journal(&journal(vec![]), &status(vec![])).unwrap();
        assert_eq!(result.verdict, ReconcileVerdict::Clean);
        assert!(result.safe_to_clear_journal_without_reset);
        assert!(!result.adoptable);
    }

    #[test]
    fn exact_identity_distinguishes_active_and_uncertain_wal() {
        let active = reconcile_node_with_journal(
            &journal(vec![journal_task(1, TaskJournalPhase::Active)]),
            &status(vec![node_task(1)]),
        )
        .unwrap();
        assert_eq!(active.verdict, ReconcileVerdict::ExactActiveResidency);
        assert_eq!(active.tasks[0].state, ReconcileTaskState::ExactIdentity);
        assert!(!active.adoptable);

        let deploying = reconcile_node_with_journal(
            &journal(vec![journal_task(1, TaskJournalPhase::Deploying)]),
            &status(vec![node_task(1)]),
        )
        .unwrap();
        assert_eq!(deploying.verdict, ReconcileVerdict::ExactUncertainResidency);
    }

    #[test]
    fn digest_count_and_task_set_divergence_are_not_adoptable() {
        let mut wrong_digest = node_task(1);
        wrong_digest.deployment_digest = Some([0xcd; 32]);
        let mismatch = reconcile_node_with_journal(
            &journal(vec![journal_task(1, TaskJournalPhase::Active)]),
            &status(vec![wrong_digest]),
        )
        .unwrap();
        assert_eq!(mismatch.verdict, ReconcileVerdict::Divergent);
        assert_eq!(
            mismatch.tasks[0].state,
            ReconcileTaskState::IdentityMismatch
        );

        let task_set = reconcile_node_with_journal(
            &journal(vec![journal_task(1, TaskJournalPhase::Active)]),
            &status(vec![node_task(2)]),
        )
        .unwrap();
        assert_eq!(task_set.verdict, ReconcileVerdict::Divergent);
        assert_eq!(task_set.tasks[0].state, ReconcileTaskState::MissingOnNode);
        assert_eq!(task_set.tasks[1].state, ReconcileTaskState::UntrackedOnNode);
    }

    #[test]
    fn legacy_identity_and_node_recovery_remain_conservative() {
        let mut legacy = journal_task(1, TaskJournalPhase::Active);
        legacy.deployment_sha256 = None;
        legacy.deploy_commands = None;
        let unverifiable =
            reconcile_node_with_journal(&journal(vec![legacy]), &status(vec![node_task(1)]))
                .unwrap();
        assert_eq!(unverifiable.verdict, ReconcileVerdict::Unverifiable);

        let mut recovering = status(vec![node_task(1)]);
        recovering.flags = RUST_NODE_STATUS_RECOVERY_REQUIRED;
        let recovery = reconcile_node_with_journal(
            &journal(vec![journal_task(1, TaskJournalPhase::Active)]),
            &recovering,
        )
        .unwrap();
        assert_eq!(recovery.verdict, ReconcileVerdict::NodeRecoveryRequired);
    }
}
