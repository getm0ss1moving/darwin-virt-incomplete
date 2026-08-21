use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};

use darwin_node::protocol::{task_id_from_request_id, CmdType, Message, Payload};
use darwin_node::reply::{command_expects_reply, NODE_REPLY_PORT_END};
use serde::Serialize;

use crate::{invalid_data, Result};

pub const WIRE_DIFF_FORMAT_VERSION: u32 = 1;
pub const READ_REPLY_RECORD_FLITS: usize = 4;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WireDiffRequirements {
    pub deploy_requests: usize,
    pub spike_requests: usize,
    pub read_replies: usize,
}

impl Default for WireDiffRequirements {
    fn default() -> Self {
        Self {
            deploy_requests: 1,
            spike_requests: 1,
            read_replies: 1,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct TaskIdMapping {
    pub baseline: u32,
    pub candidate: u32,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct RequestDiffSummary {
    pub baseline_total: usize,
    pub candidate_total: usize,
    pub aligned: usize,
    pub identity_pairs: usize,
    pub payload_exact_after_identity_normalization: usize,
    pub deploy_exact_after_identity_normalization: usize,
    pub spike_exact_after_identity_normalization: usize,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct ReplyDiffSummary {
    pub baseline_total: usize,
    pub candidate_total: usize,
    pub aligned: usize,
    pub deterministic_exact_after_identity_normalization: usize,
    pub spike_exact_after_identity_normalization: usize,
    pub read_semantic_equal: usize,
    pub read_raw_body_exact: usize,
    pub read_state_records: usize,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct WireDifference {
    pub phase: String,
    pub command: Option<u32>,
    pub baseline: Option<String>,
    pub candidate: Option<String>,
    pub detail: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct WireDiffReport {
    pub format_version: u32,
    pub comparator: String,
    pub baseline_capture: String,
    pub candidate_records: String,
    pub status: String,
    pub identity_normalization: String,
    pub read_normalization: String,
    pub baseline_prefix_node_resets_skipped: usize,
    pub candidate_prefix_node_resets_skipped: usize,
    pub task_id_mappings: Vec<TaskIdMapping>,
    pub requests: RequestDiffSummary,
    pub replies: ReplyDiffSummary,
    pub differences: Vec<WireDifference>,
}

impl WireDiffReport {
    pub fn passed(&self) -> bool {
        self.status == "pass"
    }
}

#[derive(Clone, Debug)]
struct CapturedMessage {
    path: PathBuf,
    wire: Vec<u8>,
}

impl CapturedMessage {
    fn load(path: PathBuf) -> Result<Self> {
        let wire = fs::read(&path)?;
        Message::parse(&wire).map_err(|error| {
            invalid_data(format!("invalid DrwMessage {}: {error}", path.display()))
        })?;
        Ok(Self { path, wire })
    }

    fn message(&self) -> Message<'_> {
        Message::parse(&self.wire).expect("CapturedMessage was validated at construction")
    }

    fn display_path(&self) -> String {
        self.path.display().to_string()
    }
}

#[derive(Default)]
struct IdentityMap {
    requests: BTreeMap<u64, u64>,
    reverse_requests: BTreeMap<u64, u64>,
    tasks: BTreeMap<u32, u32>,
    reverse_tasks: BTreeMap<u32, u32>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct ReadStateKey {
    dma_port: u32,
    route: u32,
    address: u32,
}

type ReadState = BTreeMap<ReadStateKey, (u32, u32)>;
type ReplyQueues = BTreeMap<Vec<u64>, VecDeque<CapturedMessage>>;

pub fn compare_wire_captures(
    baseline_capture: &Path,
    candidate_records: &Path,
    requirements: WireDiffRequirements,
) -> Result<WireDiffReport> {
    let mut baseline_requests = load_matching(&baseline_capture.join("commands"), |name| {
        name.ends_with(".bin")
    })?;
    let mut candidate_requests =
        load_matching(candidate_records, |name| name.ends_with("-request.bin"))?;
    let baseline_replies = load_matching(&baseline_capture.join("data-replies"), |name| {
        name.ends_with(".bin")
    })?;
    let candidate_replies = load_matching(candidate_records, |name| name.ends_with("-reply.bin"))?;

    let baseline_total = baseline_requests.len();
    let candidate_total = candidate_requests.len();
    let baseline_reply_total = baseline_replies.len();
    let candidate_reply_total = candidate_replies.len();
    let baseline_skipped = drain_prefix_node_resets(&mut baseline_requests);
    let candidate_skipped = drain_prefix_node_resets(&mut candidate_requests);
    let baseline_skipped_ids = request_id_sets(&baseline_skipped);
    let candidate_skipped_ids = request_id_sets(&candidate_skipped);

    let mut report = WireDiffReport {
        format_version: WIRE_DIFF_FORMAT_VERSION,
        comparator: "official-cluster-vs-rust-cluster".to_string(),
        baseline_capture: baseline_capture.display().to_string(),
        candidate_records: candidate_records.display().to_string(),
        status: "fail".to_string(),
        identity_normalization: "one-to-one aligned request IDs and their derived task IDs; explicit Destroy task_id follows the same mapping".to_string(),
        read_normalization: "per-port map keyed by each four-flit (route,address,value_hi,value_lo) reply record; trailing 0xffffffff removed; record arrival order ignored".to_string(),
        baseline_prefix_node_resets_skipped: baseline_skipped.len(),
        candidate_prefix_node_resets_skipped: candidate_skipped.len(),
        task_id_mappings: vec![],
        requests: RequestDiffSummary {
            baseline_total,
            candidate_total,
            ..RequestDiffSummary::default()
        },
        replies: ReplyDiffSummary {
            baseline_total: baseline_reply_total,
            candidate_total: candidate_reply_total,
            ..ReplyDiffSummary::default()
        },
        differences: vec![],
    };

    if baseline_requests.len() != candidate_requests.len() {
        report.differences.push(WireDifference {
            phase: "request-sequence".to_string(),
            command: None,
            baseline: None,
            candidate: None,
            detail: format!(
                "task command counts differ after prefix NodeReset removal: baseline={}, candidate={}",
                baseline_requests.len(),
                candidate_requests.len()
            ),
        });
    }

    let mut identities = IdentityMap::default();
    let mut aligned = Vec::new();
    for (baseline, candidate) in baseline_requests.iter().zip(&candidate_requests) {
        report.requests.aligned += 1;
        let baseline_message = baseline.message();
        let candidate_message = candidate.message();
        let command = baseline_message.header.cmd_type as u32;

        if baseline_message.header.cmd_type != candidate_message.header.cmd_type {
            push_difference(
                &mut report,
                "request-sequence",
                Some(command),
                Some(baseline),
                Some(candidate),
                format!(
                    "command types differ: baseline={:?}, candidate={:?}",
                    baseline_message.header.cmd_type, candidate_message.header.cmd_type
                ),
            );
            continue;
        }

        let identity_ok = map_request_identities(
            &mut identities,
            &baseline_message.header.request_ids,
            &candidate_message.header.request_ids,
            &mut report,
            baseline,
            candidate,
        );
        let header_ok = compare_headers(
            &baseline_message,
            &candidate_message,
            &mut report,
            "request",
            baseline,
            candidate,
        );
        let payload_ok = compare_request_payload(
            &baseline_message,
            &candidate_message,
            &identities,
            &mut report,
            baseline,
            candidate,
        )?;
        if identity_ok && header_ok && payload_ok {
            report.requests.payload_exact_after_identity_normalization += 1;
            match baseline_message.header.cmd_type {
                CmdType::Deploy => report.requests.deploy_exact_after_identity_normalization += 1,
                CmdType::Spk => report.requests.spike_exact_after_identity_normalization += 1,
                _ => {}
            }
        }
        aligned.push((baseline, candidate));
    }
    report.requests.identity_pairs = identities.requests.len();
    report.task_id_mappings = identities
        .tasks
        .iter()
        .map(|(baseline, candidate)| TaskIdMapping {
            baseline: *baseline,
            candidate: *candidate,
        })
        .collect();

    compare_replies(
        &aligned,
        baseline_replies,
        candidate_replies,
        &baseline_skipped_ids,
        &candidate_skipped_ids,
        &identities,
        &mut report,
    )?;

    let deploy_exact = report.requests.deploy_exact_after_identity_normalization;
    let spike_exact = report.requests.spike_exact_after_identity_normalization;
    let read_semantic_equal = report.replies.read_semantic_equal;
    require_count(
        &mut report,
        "Deploy requests",
        deploy_exact,
        requirements.deploy_requests,
    );
    require_count(
        &mut report,
        "SPK requests",
        spike_exact,
        requirements.spike_requests,
    );
    require_count(
        &mut report,
        "READ semantic replies",
        read_semantic_equal,
        requirements.read_replies,
    );

    if report.differences.is_empty() {
        report.status = "pass".to_string();
    }
    Ok(report)
}

pub fn write_wire_diff_report(report: &WireDiffReport, path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    fs::write(path, serde_json::to_vec_pretty(report)?)?;
    Ok(())
}

fn load_matching<F>(directory: &Path, predicate: F) -> Result<Vec<CapturedMessage>>
where
    F: Fn(&str) -> bool,
{
    let mut paths = fs::read_dir(directory)
        .map_err(|error| {
            invalid_data(format!(
                "cannot read capture directory {}: {error}",
                directory.display()
            ))
        })?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(&predicate)
        })
        .collect::<Vec<_>>();
    paths.sort();
    paths.into_iter().map(CapturedMessage::load).collect()
}

fn drain_prefix_node_resets(messages: &mut Vec<CapturedMessage>) -> Vec<CapturedMessage> {
    let count = messages
        .iter()
        .take_while(|message| message.message().header.cmd_type == CmdType::NodeReset)
        .count();
    messages.drain(..count).collect()
}

fn request_id_sets(messages: &[CapturedMessage]) -> BTreeSet<Vec<u64>> {
    messages
        .iter()
        .map(|message| message.message().header.request_ids)
        .collect()
}

fn map_request_identities(
    identities: &mut IdentityMap,
    baseline_ids: &[u64],
    candidate_ids: &[u64],
    report: &mut WireDiffReport,
    baseline: &CapturedMessage,
    candidate: &CapturedMessage,
) -> bool {
    if baseline_ids.len() != candidate_ids.len() {
        push_difference(
            report,
            "request-identity",
            Some(baseline.message().header.cmd_type as u32),
            Some(baseline),
            Some(candidate),
            format!(
                "request ID counts differ: baseline={}, candidate={}",
                baseline_ids.len(),
                candidate_ids.len()
            ),
        );
        return false;
    }

    let mut valid = true;
    for (&baseline_id, &candidate_id) in baseline_ids.iter().zip(candidate_ids) {
        valid &= insert_bijection(
            &mut identities.requests,
            &mut identities.reverse_requests,
            baseline_id,
            candidate_id,
            "request ID",
            report,
            baseline,
            candidate,
        );
        valid &= insert_bijection(
            &mut identities.tasks,
            &mut identities.reverse_tasks,
            task_id_from_request_id(baseline_id),
            task_id_from_request_id(candidate_id),
            "task ID",
            report,
            baseline,
            candidate,
        );
    }
    valid
}

#[allow(clippy::too_many_arguments)]
fn insert_bijection<K>(
    forward: &mut BTreeMap<K, K>,
    reverse: &mut BTreeMap<K, K>,
    baseline_value: K,
    candidate_value: K,
    label: &str,
    report: &mut WireDiffReport,
    baseline: &CapturedMessage,
    candidate: &CapturedMessage,
) -> bool
where
    K: Copy + std::fmt::Display + Ord,
{
    let forward_conflict = forward
        .get(&baseline_value)
        .is_some_and(|mapped| *mapped != candidate_value);
    let reverse_conflict = reverse
        .get(&candidate_value)
        .is_some_and(|mapped| *mapped != baseline_value);
    if forward_conflict || reverse_conflict {
        push_difference(
            report,
            "request-identity",
            Some(baseline.message().header.cmd_type as u32),
            Some(baseline),
            Some(candidate),
            format!(
                "{label} mapping is not one-to-one: baseline={baseline_value}, candidate={candidate_value}"
            ),
        );
        return false;
    }
    forward.insert(baseline_value, candidate_value);
    reverse.insert(candidate_value, baseline_value);
    true
}

fn compare_headers(
    baseline: &Message<'_>,
    candidate: &Message<'_>,
    report: &mut WireDiffReport,
    phase: &str,
    baseline_capture: &CapturedMessage,
    candidate_capture: &CapturedMessage,
) -> bool {
    let mut valid = true;
    for (field, baseline_value, candidate_value) in [
        (
            "command",
            baseline.header.cmd_type as u64,
            candidate.header.cmd_type as u64,
        ),
        (
            "error_code",
            u64::from(baseline.header.error_code),
            u64::from(candidate.header.error_code),
        ),
        (
            "board_node_id",
            u64::from(baseline.header.board_node_id),
            u64::from(candidate.header.board_node_id),
        ),
    ] {
        if baseline_value != candidate_value {
            valid = false;
            push_difference(
                report,
                phase,
                Some(baseline.header.cmd_type as u32),
                Some(baseline_capture),
                Some(candidate_capture),
                format!(
                    "header {field} differs: baseline={baseline_value}, candidate={candidate_value}"
                ),
            );
        }
    }
    valid
}

fn compare_request_payload(
    baseline: &Message<'_>,
    candidate: &Message<'_>,
    identities: &IdentityMap,
    report: &mut WireDiffReport,
    baseline_capture: &CapturedMessage,
    candidate_capture: &CapturedMessage,
) -> Result<bool> {
    // Parsing both sides prevents an equal but malformed payload from passing the Gate.
    let baseline_payload = baseline.payload().map_err(|error| {
        invalid_data(format!(
            "invalid request payload {}: {error}",
            baseline_capture.path.display()
        ))
    })?;
    let candidate_payload = candidate.payload().map_err(|error| {
        invalid_data(format!(
            "invalid request payload {}: {error}",
            candidate_capture.path.display()
        ))
    })?;

    let equal = match (&baseline_payload, &candidate_payload) {
        (
            Payload::Destroy {
                task_id: baseline_task,
            },
            Payload::Destroy {
                task_id: candidate_task,
            },
        ) => identities.tasks.get(baseline_task) == Some(candidate_task),
        _ => baseline.body == candidate.body,
    };
    if !equal {
        push_difference(
            report,
            "request-payload",
            Some(baseline.header.cmd_type as u32),
            Some(baseline_capture),
            Some(candidate_capture),
            "payload differs after request/task identity normalization".to_string(),
        );
    }
    Ok(equal)
}

#[allow(clippy::too_many_arguments)]
fn compare_replies(
    aligned: &[(&CapturedMessage, &CapturedMessage)],
    baseline_replies: Vec<CapturedMessage>,
    candidate_replies: Vec<CapturedMessage>,
    baseline_skipped_ids: &BTreeSet<Vec<u64>>,
    candidate_skipped_ids: &BTreeSet<Vec<u64>>,
    identities: &IdentityMap,
    report: &mut WireDiffReport,
) -> Result<()> {
    let mut baseline_queues = reply_queues(baseline_replies);
    let mut candidate_queues = reply_queues(candidate_replies);
    discard_replies(&mut baseline_queues, baseline_skipped_ids);
    discard_replies(&mut candidate_queues, candidate_skipped_ids);

    for (baseline_request, candidate_request) in aligned {
        let baseline_message = baseline_request.message();
        if !command_expects_reply(baseline_message.header.cmd_type) {
            continue;
        }
        let candidate_message = candidate_request.message();
        let baseline_reply = pop_reply(
            &mut baseline_queues,
            &baseline_message.header.request_ids,
            "baseline",
            baseline_request,
        )?;
        let candidate_reply = pop_reply(
            &mut candidate_queues,
            &candidate_message.header.request_ids,
            "candidate",
            candidate_request,
        )?;
        report.replies.aligned += 1;

        let baseline_reply_message = baseline_reply.message();
        let candidate_reply_message = candidate_reply.message();
        let header_ok = compare_headers(
            &baseline_reply_message,
            &candidate_reply_message,
            report,
            "reply-header",
            &baseline_reply,
            &candidate_reply,
        );
        let identity_ok = reply_identities_match(
            &baseline_reply_message,
            &candidate_reply_message,
            identities,
            report,
            &baseline_reply,
            &candidate_reply,
        );

        if baseline_message.header.cmd_type == CmdType::Read {
            let baseline_state = canonical_read_state(&baseline_reply)?;
            let candidate_state = canonical_read_state(&candidate_reply)?;
            if header_ok && identity_ok && baseline_state == candidate_state {
                report.replies.read_semantic_equal += 1;
                report.replies.read_state_records += baseline_state.len();
                if baseline_reply_message.body == candidate_reply_message.body {
                    report.replies.read_raw_body_exact += 1;
                }
            } else if baseline_state != candidate_state {
                push_difference(
                    report,
                    "read-reply",
                    Some(CmdType::Read as u32),
                    Some(&baseline_reply),
                    Some(&candidate_reply),
                    describe_read_difference(&baseline_state, &candidate_state),
                );
            }
            continue;
        }

        if header_ok && identity_ok && baseline_reply_message.body == candidate_reply_message.body {
            report
                .replies
                .deterministic_exact_after_identity_normalization += 1;
            if baseline_message.header.cmd_type == CmdType::Spk {
                report.replies.spike_exact_after_identity_normalization += 1;
            }
        } else if baseline_reply_message.body != candidate_reply_message.body {
            push_difference(
                report,
                "deterministic-reply",
                Some(baseline_message.header.cmd_type as u32),
                Some(&baseline_reply),
                Some(&candidate_reply),
                "reply payload differs after request identity normalization".to_string(),
            );
        }
    }

    report_unmatched_replies("baseline", &baseline_queues, report);
    report_unmatched_replies("candidate", &candidate_queues, report);
    Ok(())
}

fn reply_queues(replies: Vec<CapturedMessage>) -> ReplyQueues {
    let mut queues = BTreeMap::<Vec<u64>, VecDeque<CapturedMessage>>::new();
    for reply in replies {
        queues
            .entry(reply.message().header.request_ids)
            .or_default()
            .push_back(reply);
    }
    queues
}

fn discard_replies(queues: &mut ReplyQueues, request_ids: &BTreeSet<Vec<u64>>) {
    for request_ids in request_ids {
        queues.remove(request_ids);
    }
}

fn pop_reply(
    queues: &mut ReplyQueues,
    request_ids: &[u64],
    side: &str,
    request: &CapturedMessage,
) -> Result<CapturedMessage> {
    let key = request_ids.to_vec();
    let queue = queues.get_mut(&key).ok_or_else(|| {
        invalid_data(format!(
            "{side} capture has no reply for {} request IDs {:?}",
            request.path.display(),
            request_ids
        ))
    })?;
    let reply = queue.pop_front().expect("reply queue is non-empty");
    if queue.is_empty() {
        queues.remove(&key);
    }
    Ok(reply)
}

fn reply_identities_match(
    baseline: &Message<'_>,
    candidate: &Message<'_>,
    identities: &IdentityMap,
    report: &mut WireDiffReport,
    baseline_capture: &CapturedMessage,
    candidate_capture: &CapturedMessage,
) -> bool {
    if baseline.header.request_ids.len() != candidate.header.request_ids.len() {
        push_difference(
            report,
            "reply-identity",
            Some(baseline.header.cmd_type as u32),
            Some(baseline_capture),
            Some(candidate_capture),
            "reply request ID counts differ".to_string(),
        );
        return false;
    }
    let equal = baseline
        .header
        .request_ids
        .iter()
        .zip(&candidate.header.request_ids)
        .all(|(baseline_id, candidate_id)| {
            identities.requests.get(baseline_id) == Some(candidate_id)
        });
    if !equal {
        push_difference(
            report,
            "reply-identity",
            Some(baseline.header.cmd_type as u32),
            Some(baseline_capture),
            Some(candidate_capture),
            "reply request IDs do not follow the aligned request mapping".to_string(),
        );
    }
    equal
}

fn canonical_read_state(reply: &CapturedMessage) -> Result<ReadState> {
    let message = reply.message();
    let Payload::Common(common) = message.payload().map_err(|error| {
        invalid_data(format!(
            "invalid READ reply payload {}: {error}",
            reply.path.display()
        ))
    })?
    else {
        return Err(invalid_data(format!(
            "READ reply {} is not a CommonBody",
            reply.path.display()
        )));
    };

    let mut state = BTreeMap::new();
    for unit in common.units {
        let Some((&terminator, records)) = unit.flits.split_last() else {
            return Err(invalid_data(format!(
                "READ reply {} DMA port {} has no terminator",
                reply.path.display(),
                unit.dma_port
            )));
        };
        if terminator != NODE_REPLY_PORT_END {
            return Err(invalid_data(format!(
                "READ reply {} DMA port {} does not end in 0xffffffff",
                reply.path.display(),
                unit.dma_port
            )));
        }
        if records.len() % READ_REPLY_RECORD_FLITS != 0 {
            return Err(invalid_data(format!(
                "READ reply {} DMA port {} has {} data flits, not a multiple of {}",
                reply.path.display(),
                unit.dma_port,
                records.len(),
                READ_REPLY_RECORD_FLITS
            )));
        }
        for record in records.chunks_exact(READ_REPLY_RECORD_FLITS) {
            let key = ReadStateKey {
                dma_port: unit.dma_port,
                route: record[0],
                address: record[1],
            };
            if state.insert(key, (record[2], record[3])).is_some() {
                return Err(invalid_data(format!(
                    "READ reply {} repeats port {} route 0x{:08x} address 0x{:08x}",
                    reply.path.display(),
                    key.dma_port,
                    key.route,
                    key.address
                )));
            }
        }
    }
    Ok(state)
}

fn describe_read_difference(baseline: &ReadState, candidate: &ReadState) -> String {
    let missing = baseline
        .keys()
        .filter(|key| !candidate.contains_key(key))
        .count();
    let extra = candidate
        .keys()
        .filter(|key| !baseline.contains_key(key))
        .count();
    let changed = baseline
        .iter()
        .filter(|(key, value)| candidate.get(key) != Some(value))
        .count()
        .saturating_sub(missing);
    format!(
        "READ state differs after asynchronous record-order normalization: baseline_records={}, candidate_records={}, missing={}, extra={}, changed_values={}",
        baseline.len(),
        candidate.len(),
        missing,
        extra,
        changed
    )
}

fn report_unmatched_replies(side: &str, queues: &ReplyQueues, report: &mut WireDiffReport) {
    for queue in queues.values() {
        for reply in queue {
            push_difference(
                report,
                "reply-sequence",
                Some(reply.message().header.cmd_type as u32),
                if side == "baseline" {
                    Some(reply)
                } else {
                    None
                },
                if side == "candidate" {
                    Some(reply)
                } else {
                    None
                },
                format!("unmatched {side} reply"),
            );
        }
    }
}

fn require_count(report: &mut WireDiffReport, label: &str, actual: usize, required: usize) {
    if actual < required {
        report.differences.push(WireDifference {
            phase: "coverage".to_string(),
            command: None,
            baseline: None,
            candidate: None,
            detail: format!("{label}: required at least {required}, observed {actual}"),
        });
    }
}

fn push_difference(
    report: &mut WireDiffReport,
    phase: &str,
    command: Option<u32>,
    baseline: Option<&CapturedMessage>,
    candidate: Option<&CapturedMessage>,
    detail: String,
) {
    report.differences.push(WireDifference {
        phase: phase.to_string(),
        command,
        baseline: baseline.map(CapturedMessage::display_path),
        candidate: candidate.map(CapturedMessage::display_path),
        detail,
    });
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use darwin_node::protocol::{encode_message, CommonBody, DeployBody, DmaUnit, SpikeBody};

    use super::*;

    struct Fixture {
        root: PathBuf,
        baseline: PathBuf,
        candidate: PathBuf,
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    fn fixture(candidate_read_value: u32) -> Fixture {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("darwin-wire-diff-{}-{nonce}", std::process::id()));
        let baseline = root.join("official");
        let candidate = root.join("rust");
        fs::create_dir_all(baseline.join("commands")).unwrap();
        fs::create_dir_all(baseline.join("data-replies")).unwrap();
        fs::create_dir_all(&candidate).unwrap();

        let baseline_ids = [
            0x0004_0200_0000_0000,
            0x0004_0000_0000_0001,
            0x0004_0000_0000_0002,
            0x0004_0000_0000_0003,
        ];
        let candidate_ids = [
            0x0008_0200_0000_0025,
            0x0008_0000_0000_0026,
            0x0008_0000_0000_0027,
            0x0008_0000_0000_0028,
        ];
        let empty = CommonBody::new(vec![]).encode();
        let deploy = DeployBody {
            task_enable_flits: CommonBody::new(vec![]),
            task_disable_flits: CommonBody::new(vec![]),
            task_deploy_flits: CommonBody::new(vec![]),
            sync_targets: vec![],
        }
        .encode();
        let spike = SpikeBody::new(vec![CommonBody::new(vec![DmaUnit::new(
            2,
            vec![0xd800_0000],
        )])])
        .encode();
        let read = CommonBody::new(vec![DmaUnit::new(2, vec![0x90a0_0204, 0x4001_0000])]).encode();
        let spike_reply = CommonBody::new(vec![DmaUnit::new(
            2,
            vec![0xd800_0000, 0x1111, 0x2222, NODE_REPLY_PORT_END],
        )])
        .encode();
        let baseline_read = CommonBody::new(vec![DmaUnit::new(
            2,
            vec![
                0x9040_2005,
                0x0011_0000,
                0,
                0x4000_0040,
                0x9040_2005,
                0x0011_0008,
                0,
                0x4000_0000,
                NODE_REPLY_PORT_END,
            ],
        )])
        .encode();
        let candidate_read = CommonBody::new(vec![DmaUnit::new(
            2,
            vec![
                0x9040_2005,
                0x0011_0008,
                0,
                candidate_read_value,
                0x9040_2005,
                0x0011_0000,
                0,
                0x4000_0040,
                NODE_REPLY_PORT_END,
            ],
        )])
        .encode();

        write(
            baseline.join("commands/000000-reset.bin"),
            encode_message(CmdType::NodeReset, &[1_u64 << 63], 0, 0, &[]),
        );
        write(
            baseline.join("data-replies/000000-reset.bin"),
            encode_message(CmdType::NodeReset, &[1_u64 << 63], 0, 0, &empty),
        );
        for (index, (cmd, body)) in [
            (CmdType::Deploy, deploy.as_slice()),
            (CmdType::Spk, spike.as_slice()),
            (CmdType::Read, read.as_slice()),
        ]
        .into_iter()
        .enumerate()
        {
            write(
                baseline
                    .join("commands")
                    .join(format!("{:06}-command.bin", index + 1)),
                encode_message(cmd, &[baseline_ids[index]], 0, 0, body),
            );
            write(
                candidate.join(format!("{index:06}-request.bin")),
                encode_message(cmd, &[candidate_ids[index]], 0, 0, body),
            );
            let (baseline_body, candidate_body) = match cmd {
                CmdType::Spk => (spike_reply.as_slice(), spike_reply.as_slice()),
                CmdType::Read => (baseline_read.as_slice(), candidate_read.as_slice()),
                _ => (empty.as_slice(), empty.as_slice()),
            };
            write(
                baseline
                    .join("data-replies")
                    .join(format!("{:06}-reply.bin", index + 1)),
                encode_message(
                    CmdType::NodeReply,
                    &[baseline_ids[index]],
                    0,
                    0,
                    baseline_body,
                ),
            );
            write(
                candidate.join(format!("{index:06}-reply.bin")),
                encode_message(
                    CmdType::NodeReply,
                    &[candidate_ids[index]],
                    0,
                    0,
                    candidate_body,
                ),
            );
        }
        write(
            baseline.join("commands/000004-destroy.bin"),
            encode_message(
                CmdType::Destroy,
                &[baseline_ids[3]],
                0,
                0,
                &1_u32.to_le_bytes(),
            ),
        );
        write(
            candidate.join("000003-request.bin"),
            encode_message(
                CmdType::Destroy,
                &[candidate_ids[3]],
                0,
                0,
                &2_u32.to_le_bytes(),
            ),
        );

        Fixture {
            root,
            baseline,
            candidate,
        }
    }

    fn write(path: PathBuf, wire: Vec<u8>) {
        fs::write(path, wire).unwrap();
    }

    #[test]
    fn normalizes_request_task_identity_and_read_record_order() {
        let fixture = fixture(0x4000_0000);
        let report = compare_wire_captures(
            &fixture.baseline,
            &fixture.candidate,
            WireDiffRequirements::default(),
        )
        .unwrap();

        assert!(report.passed(), "{:?}", report.differences);
        assert_eq!(report.baseline_prefix_node_resets_skipped, 1);
        assert_eq!(report.candidate_prefix_node_resets_skipped, 0);
        assert_eq!(
            report.task_id_mappings,
            vec![TaskIdMapping {
                baseline: 1,
                candidate: 2
            }]
        );
        assert_eq!(report.requests.aligned, 4);
        assert_eq!(report.requests.deploy_exact_after_identity_normalization, 1);
        assert_eq!(report.requests.spike_exact_after_identity_normalization, 1);
        assert_eq!(report.replies.spike_exact_after_identity_normalization, 1);
        assert_eq!(report.replies.read_semantic_equal, 1);
        assert_eq!(report.replies.read_raw_body_exact, 0);
        assert_eq!(report.replies.read_state_records, 2);
    }

    #[test]
    fn detects_changed_read_state_value() {
        let fixture = fixture(0x4000_0001);
        let report = compare_wire_captures(
            &fixture.baseline,
            &fixture.candidate,
            WireDiffRequirements::default(),
        )
        .unwrap();

        assert!(!report.passed());
        assert!(report
            .differences
            .iter()
            .any(|difference| difference.phase == "read-reply"
                && difference.detail.contains("changed_values=1")));
    }

    #[test]
    fn detects_changed_spike_payload_after_identity_normalization() {
        let fixture = fixture(0x4000_0000);
        let spike_path = fixture.candidate.join("000001-request.bin");
        let mut wire = fs::read(&spike_path).unwrap();
        *wire.last_mut().unwrap() ^= 1;
        fs::write(spike_path, wire).unwrap();

        let report = compare_wire_captures(
            &fixture.baseline,
            &fixture.candidate,
            WireDiffRequirements::default(),
        )
        .unwrap();

        assert!(!report.passed());
        assert_eq!(report.requests.spike_exact_after_identity_normalization, 0);
        assert!(report
            .differences
            .iter()
            .any(|difference| difference.phase == "request-payload"
                && difference.command == Some(CmdType::Spk as u32)));
    }
}
