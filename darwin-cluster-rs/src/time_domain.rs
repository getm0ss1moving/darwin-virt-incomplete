use std::collections::{BTreeMap, BTreeSet};

use darwin_node::protocol::{
    encode_message, task_id_from_request_id, CmdType, CommonBody, DmaUnit, Message, Payload,
    SpikeBody,
};
use serde::{Deserialize, Serialize};

use crate::bundle::Bundle;
use crate::digest::sha256_bytes;
use crate::output::parse_raw_spike_reply;
use crate::recipe::{RecipeAdmissionReason, RecipeExecutionAdmission, RecipeExecutionMode};
use crate::runtime::rewrite_tick_len;
use crate::{invalid_data, invalid_input, Result};

pub const TICK_DOMAIN_MANIFEST_FORMAT_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TickDomainDeadlineAction {
    PoisonDomain,
}

/// Every member must submit each epoch, including an explicit empty input.
/// `deadline_ms = None` waits indefinitely; a configured deadline is enforced
/// by the service and always poisons the whole domain rather than guessing an
/// absent member's input.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TickDomainEpochPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<u32>,
    pub deadline_action: TickDomainDeadlineAction,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TickDomainMemberManifest {
    pub member_id: String,
    pub input_ids: BTreeSet<u64>,
    pub output_ids: BTreeSet<u64>,
    pub board_node_id: u32,
    pub input_dma_port: u32,
    pub tick_len_ms: u32,
    pub initial_time_parity: u32,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TickDomainManifest {
    pub format_version: u32,
    pub domain_id: String,
    pub owner_member_id: String,
    pub compatibility_profile: String,
    pub epoch_policy: TickDomainEpochPolicy,
    pub members: Vec<TickDomainMemberManifest>,
}

impl TickDomainManifest {
    pub fn validate(&self, admission: &RecipeExecutionAdmission) -> Result<()> {
        if self.format_version != TICK_DOMAIN_MANIFEST_FORMAT_VERSION {
            return Err(invalid_input(format!(
                "unsupported TickDomain manifest format {}, expected {}",
                self.format_version, TICK_DOMAIN_MANIFEST_FORMAT_VERSION
            )));
        }
        validate_identifier("domain_id", &self.domain_id)?;
        validate_identifier("owner_member_id", &self.owner_member_id)?;
        validate_identifier("compatibility_profile", &self.compatibility_profile)?;
        if self.epoch_policy.deadline_ms == Some(0) {
            return Err(invalid_input(
                "TickDomain epoch deadline must be non-zero when configured",
            ));
        }
        if self.members.len() < 2 {
            return Err(invalid_input(
                "TickDomain manifest requires at least two logical members",
            ));
        }
        if admission.requested_mode != RecipeExecutionMode::TickDomainLockstep
            || admission.effective_mode != RecipeExecutionMode::TickDomainLockstep
            || admission.reason != RecipeAdmissionReason::ExactHashBinding
            || admission.profile_id.as_deref() != Some(self.compatibility_profile.as_str())
        {
            return Err(invalid_input(
                "TickDomain manifest requires an exact, profile-matched lockstep admission",
            ));
        }

        let first = &self.members[0];
        if first.tick_len_ms == 0 {
            return Err(invalid_input(
                "TickDomain members require a non-zero physical tick length",
            ));
        }
        if first.input_dma_port >= 8 {
            return Err(invalid_input("TickDomain input DMA port must be in 0..8"));
        }
        if first.initial_time_parity > 1 {
            return Err(invalid_input(
                "TickDomain initial time parity must be 0 or 1",
            ));
        }
        let mut member_ids = BTreeSet::new();
        let mut input_owners = BTreeMap::<u64, &str>::new();
        let mut output_owners = BTreeMap::<u64, &str>::new();
        for member in &self.members {
            validate_identifier("member_id", &member.member_id)?;
            if !member_ids.insert(member.member_id.as_str()) {
                return Err(invalid_input(format!(
                    "TickDomain repeats member_id {:?}",
                    member.member_id
                )));
            }
            if member.board_node_id != first.board_node_id
                || member.input_dma_port != first.input_dma_port
            {
                return Err(invalid_input(
                    "TickDomain members must share one board and ingress DMA port",
                ));
            }
            if member.tick_len_ms != first.tick_len_ms
                || member.initial_time_parity != first.initial_time_parity
            {
                return Err(invalid_input(
                    "TickDomain members must share tick length and initial time parity",
                ));
            }
            for input_id in &member.input_ids {
                if let Some(previous) = input_owners.insert(*input_id, &member.member_id) {
                    return Err(invalid_input(format!(
                        "TickDomain input {input_id} is owned by both {previous:?} and {:?}",
                        member.member_id
                    )));
                }
            }
            for output_id in &member.output_ids {
                if let Some(previous) = output_owners.insert(*output_id, &member.member_id) {
                    return Err(invalid_input(format!(
                        "TickDomain output {output_id} is owned by both {previous:?} and {:?}",
                        member.member_id
                    )));
                }
            }
        }
        if !member_ids.contains(self.owner_member_id.as_str()) {
            return Err(invalid_input(format!(
                "TickDomain owner member {:?} is not a logical member",
                self.owner_member_id
            )));
        }
        Ok(())
    }

    pub fn digest_sha256(&self) -> Result<String> {
        sha256_bytes(&serde_json::to_vec(self)?)
    }
}

fn validate_identifier(field: &str, value: &str) -> Result<()> {
    if value.is_empty()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(invalid_input(format!(
            "TickDomain {field} contains an unsafe identifier {value:?}"
        )));
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TickDomainReleaseOutcome {
    OwnerRetained { remaining_member_ids: Vec<String> },
    DestroyPhysicalOwner { owner_task_id: u32 },
}

/// Tracks logical release while keeping one physical owner alive until the
/// final member leaves.  A poisoned domain still permits release/cleanup.
#[derive(Clone, Debug)]
pub struct TickDomainLifecycle {
    owner_task_id: u32,
    active_member_ids: BTreeSet<String>,
    poisoned: bool,
}

impl TickDomainLifecycle {
    pub fn new(manifest: &TickDomainManifest, owner_task_id: u32) -> Result<Self> {
        if !(1..=0x1fff).contains(&owner_task_id) {
            return Err(invalid_input(format!(
                "physical TickDomain owner task {owner_task_id} is outside 1..=8191"
            )));
        }
        Ok(Self {
            owner_task_id,
            active_member_ids: manifest
                .members
                .iter()
                .map(|member| member.member_id.clone())
                .collect(),
            poisoned: false,
        })
    }

    pub fn poison(&mut self) {
        self.poisoned = true;
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    pub fn clear_poison(&mut self) {
        self.poisoned = false;
    }

    pub fn release(&mut self, member_id: &str) -> Result<TickDomainReleaseOutcome> {
        if !self.active_member_ids.remove(member_id) {
            return Err(invalid_input(format!(
                "member {member_id:?} is not an active TickDomain member"
            )));
        }
        if self.active_member_ids.is_empty() {
            return Ok(TickDomainReleaseOutcome::DestroyPhysicalOwner {
                owner_task_id: self.owner_task_id,
            });
        }
        Ok(TickDomainReleaseOutcome::OwnerRetained {
            remaining_member_ids: self.active_member_ids.iter().cloned().collect(),
        })
    }
}

/// One logical task participating in a board-global physical TickDomain.
///
/// `ticks` must contain an explicit entry for every physical epoch.  An empty
/// vector is an explicit no-event epoch, not a request to pause that task.
pub struct TickDomainMemberInput<'a> {
    pub task_id: u32,
    pub bundle: &'a Bundle,
    pub ticks: &'a [Vec<u64>],
    pub tick_len_ms: u32,
    pub time_parity: u32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MergedSpikePlan {
    pub owner_task_id: u32,
    pub request_id: u64,
    pub board_node_id: u32,
    pub input_dma_port: u32,
    pub tick_len_ms: u32,
    pub initial_time_parity: u32,
    pub tick_count: usize,
    pub member_task_ids: Vec<u32>,
    pub wire: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompositeDeployPlan {
    pub owner_task_id: u32,
    pub board_node_id: u32,
    pub member_task_ids: Vec<u32>,
    pub wires: Vec<Vec<u8>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompositeLifecyclePlan {
    pub deploy: CompositeDeployPlan,
    pub set_tick_len: Vec<u8>,
    pub reset: Vec<u8>,
    pub state_write: Vec<u8>,
    pub release_write: Vec<u8>,
    pub destroy: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TickDomainBarrier {
    Waiting {
        epoch: u64,
        missing_task_ids: Vec<u32>,
    },
    Ready {
        epoch: u64,
        member_ticks: BTreeMap<u32, Vec<u64>>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TickDomainPhase {
    Collecting,
    InFlight,
    Poisoned,
}

/// Pure coordinator for the physical-epoch barrier.  It never advances the
/// logical epoch on submission: only a fully validated hardware reply may call
/// `commit`.  Empty vectors are first-class submissions and therefore do not
/// mean pause.
#[derive(Clone, Debug)]
pub struct TickDomainCoordinator {
    member_task_ids: BTreeSet<u32>,
    epoch: u64,
    phase: TickDomainPhase,
    pending: BTreeMap<u32, Vec<u64>>,
}

impl TickDomainCoordinator {
    pub fn new(member_task_ids: impl IntoIterator<Item = u32>) -> Result<Self> {
        let ids = member_task_ids.into_iter().collect::<Vec<_>>();
        let member_task_ids = ids.iter().copied().collect::<BTreeSet<_>>();
        if member_task_ids.is_empty() {
            return Err(invalid_input("TickDomain coordinator requires members"));
        }
        if member_task_ids.len() != ids.len() {
            return Err(invalid_input(
                "TickDomain coordinator repeats a member task",
            ));
        }
        Ok(Self {
            member_task_ids,
            epoch: 0,
            phase: TickDomainPhase::Collecting,
            pending: BTreeMap::new(),
        })
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn submit(
        &mut self,
        task_id: u32,
        epoch: u64,
        input_ids: Vec<u64>,
    ) -> Result<TickDomainBarrier> {
        if self.phase != TickDomainPhase::Collecting {
            return Err(invalid_input(format!(
                "TickDomain epoch {} is {:?}; submissions are closed",
                self.epoch, self.phase
            )));
        }
        if epoch != self.epoch {
            return Err(invalid_input(format!(
                "TickDomain submission epoch {epoch} differs from current {}",
                self.epoch
            )));
        }
        if !self.member_task_ids.contains(&task_id) {
            return Err(invalid_input(format!(
                "task {task_id} is not a TickDomain member"
            )));
        }
        if self.pending.contains_key(&task_id) {
            return Err(invalid_input(format!(
                "task {task_id} submitted TickDomain epoch {epoch} twice"
            )));
        }
        self.pending.insert(task_id, input_ids);
        let missing_task_ids = self
            .member_task_ids
            .iter()
            .filter(|member| !self.pending.contains_key(member))
            .copied()
            .collect::<Vec<_>>();
        if !missing_task_ids.is_empty() {
            return Ok(TickDomainBarrier::Waiting {
                epoch,
                missing_task_ids,
            });
        }
        self.phase = TickDomainPhase::InFlight;
        Ok(TickDomainBarrier::Ready {
            epoch,
            member_ticks: self.pending.clone(),
        })
    }

    pub fn commit(&mut self, epoch: u64) -> Result<()> {
        self.commit_window(epoch, 1)
    }

    /// Atomically reserves a contiguous physical-epoch window.  The caller
    /// must have validated and supplied every active member before entering
    /// this path; unlike `submit`, no partial window is retained.
    pub fn begin_window(&mut self, start_epoch: u64, epoch_count: usize) -> Result<()> {
        if epoch_count == 0 {
            return Err(invalid_input(
                "TickDomain bulk window must contain at least one epoch",
            ));
        }
        if self.phase != TickDomainPhase::Collecting || !self.pending.is_empty() {
            return Err(invalid_input(format!(
                "cannot begin TickDomain window at epoch {start_epoch} while current epoch {} is {:?}",
                self.epoch, self.phase
            )));
        }
        if start_epoch != self.epoch {
            return Err(invalid_input(format!(
                "TickDomain window start {start_epoch} differs from current {}",
                self.epoch
            )));
        }
        let epoch_count = u64::try_from(epoch_count)
            .map_err(|_| invalid_input("TickDomain bulk window length exceeds u64"))?;
        self.epoch
            .checked_add(epoch_count)
            .ok_or_else(|| invalid_input("TickDomain epoch window overflows u64"))?;
        self.phase = TickDomainPhase::InFlight;
        Ok(())
    }

    pub fn commit_window(&mut self, start_epoch: u64, epoch_count: usize) -> Result<()> {
        if epoch_count == 0 {
            return Err(invalid_input(
                "TickDomain committed window must contain at least one epoch",
            ));
        }
        if self.phase != TickDomainPhase::InFlight || start_epoch != self.epoch {
            return Err(invalid_input(format!(
                "cannot commit TickDomain window at epoch {start_epoch} while current epoch {} is {:?}",
                self.epoch, self.phase
            )));
        }
        let epoch_count = u64::try_from(epoch_count)
            .map_err(|_| invalid_input("TickDomain bulk window length exceeds u64"))?;
        self.epoch = self
            .epoch
            .checked_add(epoch_count)
            .ok_or_else(|| invalid_input("TickDomain epoch overflows u64"))?;
        self.pending.clear();
        self.phase = TickDomainPhase::Collecting;
        Ok(())
    }

    pub fn poison(&mut self) {
        self.phase = TickDomainPhase::Poisoned;
    }

    pub fn is_idle(&self) -> bool {
        self.phase == TickDomainPhase::Collecting && self.pending.is_empty()
    }

    /// Deadline handling is fail-stop: report the missing members and poison
    /// the entire domain.  The scheduler must never synthesize an empty input
    /// on behalf of a member that did not explicitly submit one.
    pub fn deadline(&mut self, epoch: u64) -> Result<Vec<u32>> {
        if self.phase != TickDomainPhase::Collecting || epoch != self.epoch {
            return Err(invalid_input(format!(
                "cannot expire TickDomain epoch {epoch} while current epoch {} is {:?}",
                self.epoch, self.phase
            )));
        }
        let missing = self
            .member_task_ids
            .iter()
            .filter(|member| !self.pending.contains_key(member))
            .copied()
            .collect::<Vec<_>>();
        if missing.is_empty() {
            return Err(invalid_input(format!(
                "TickDomain epoch {epoch} is complete and cannot expire"
            )));
        }
        self.phase = TickDomainPhase::Poisoned;
        Ok(missing)
    }
}

#[derive(Clone, Copy)]
enum CompositeCommonCommand {
    Reset,
    StateWrite,
    ReleaseWrite,
}

impl CompositeCommonCommand {
    fn command(self) -> CmdType {
        match self {
            Self::Reset => CmdType::Reset,
            Self::StateWrite | Self::ReleaseWrite => CmdType::Write,
        }
    }

    fn path<'a>(self, bundle: &'a Bundle) -> &'a str {
        match self {
            Self::Reset => &bundle.manifest.commands.inference_reset,
            Self::StateWrite => &bundle.manifest.commands.inference_write,
            Self::ReleaseWrite => &bundle.manifest.commands.release_write,
        }
    }
}

/// Builds one physical SPK stream for a set of compatible logical tasks.
///
/// The important invariant is structural: every physical epoch is represented
/// by one `SpikeBody` tick on one ingress port.  The Node therefore inserts one
/// `0xd8000000` marker per epoch, regardless of the number of logical members.
/// This function does not deploy the required composite physical task; callers
/// must only submit the wire after all member cores are enabled under the owner
/// task identity.
pub fn build_merged_spike_plan(
    owner_task_id: u32,
    request_id: u64,
    members: &[TickDomainMemberInput<'_>],
) -> Result<MergedSpikePlan> {
    let first = members
        .first()
        .ok_or_else(|| invalid_input("TickDomain must contain at least one member"))?;
    if first.ticks.is_empty() {
        return Err(invalid_input(
            "TickDomain request must contain at least one physical epoch",
        ));
    }
    if first.tick_len_ms == 0 {
        return Err(invalid_input(
            "merged TickDomain requires one explicit non-zero physical tick length",
        ));
    }
    if first.time_parity > 1 {
        return Err(invalid_input("TickDomain time parity must be 0 or 1"));
    }
    if task_id_from_request_id(request_id) != owner_task_id {
        return Err(invalid_input(format!(
            "merged SPK request belongs to task {}, expected owner task {owner_task_id}",
            task_id_from_request_id(request_id)
        )));
    }

    let board_node_id = first.bundle.manifest.board_node_id;
    let input_dma_port = first.bundle.manifest.input_dma_port;
    let tick_len_ms = first.tick_len_ms;
    let initial_time_parity = first.time_parity;
    let tick_count = first.ticks.len();
    let mut ordered_members = members.iter().collect::<Vec<_>>();
    ordered_members.sort_by_key(|member| member.task_id);
    let mut task_ids = BTreeSet::new();
    let mut owner_present = false;
    let mut output_packets = BTreeMap::<(u32, u32), u32>::new();
    for member in &ordered_members {
        if member.task_id != member.bundle.manifest.task_id {
            return Err(invalid_input(format!(
                "TickDomain member task {} does not match bundle task {}",
                member.task_id, member.bundle.manifest.task_id
            )));
        }
        if !task_ids.insert(member.task_id) {
            return Err(invalid_input(format!(
                "TickDomain repeats task {}",
                member.task_id
            )));
        }
        owner_present |= member.task_id == owner_task_id;
        if member.bundle.manifest.board_node_id != board_node_id {
            return Err(invalid_input("TickDomain cannot span board_node_id values"));
        }
        if member.bundle.manifest.input_dma_port != input_dma_port {
            return Err(invalid_input(
                "merged TickDomain currently requires one common ingress DMA port",
            ));
        }
        if member.tick_len_ms != tick_len_ms {
            return Err(invalid_input(
                "TickDomain members must use the same physical tick length",
            ));
        }
        if member.time_parity != initial_time_parity {
            return Err(invalid_input(
                "TickDomain members must start at the same hardware time parity",
            ));
        }
        if member.ticks.len() != tick_count {
            return Err(invalid_input(
                "TickDomain members must submit the same number of explicit epochs",
            ));
        }
        for (packet, _) in member.bundle.output_map.packet_entries() {
            if let Some(previous) = output_packets.insert(packet, member.task_id) {
                return Err(invalid_input(format!(
                    "TickDomain output packet 0x{:08x}:0x{:08x} is shared by tasks {previous} and {}",
                    packet.0, packet.1, member.task_id
                )));
            }
        }
    }
    if !owner_present {
        return Err(invalid_input(format!(
            "TickDomain owner task {owner_task_id} is not a member"
        )));
    }

    let mut physical_ticks = Vec::with_capacity(tick_count);
    for tick_index in 0..tick_count {
        let mut flits = Vec::new();
        for member in &ordered_members {
            flits.extend(
                member
                    .bundle
                    .encode_input_tick_flits(&member.ticks[tick_index], tick_index == 0)?,
            );
        }
        physical_ticks.push(CommonBody::new(vec![DmaUnit::new(input_dma_port, flits)]));
    }
    let body = SpikeBody::new(physical_ticks).encode();
    let wire = encode_message(CmdType::Spk, &[request_id], 0, board_node_id, &body);
    let plan = MergedSpikePlan {
        owner_task_id,
        request_id,
        board_node_id,
        input_dma_port,
        tick_len_ms,
        initial_time_parity,
        tick_count,
        member_task_ids: task_ids.into_iter().collect(),
        wire,
    };
    validate_merged_spike_shape(&plan)?;
    Ok(plan)
}

/// Re-checks the wire-level invariant that makes one physical time advance
/// possible without changing the official Node: one unit on one ingress port
/// in every epoch.  This is intentionally callable by offline/HIL runners.
pub fn validate_merged_spike_shape(plan: &MergedSpikePlan) -> Result<()> {
    let message = Message::parse(&plan.wire)?;
    if message.header.cmd_type != CmdType::Spk
        || message.header.board_node_id != plan.board_node_id
        || message.request_id() != Some(plan.request_id)
    {
        return Err(invalid_data(
            "merged TickDomain wire header differs from its admitted plan",
        ));
    }
    let Payload::Spike(spike) = message.payload()? else {
        return Err(invalid_data("merged TickDomain wire has no SPK body"));
    };
    if spike.ticks.len() != plan.tick_count {
        return Err(invalid_data(format!(
            "merged TickDomain wire has {} epochs, expected {}",
            spike.ticks.len(),
            plan.tick_count
        )));
    }
    for (tick_index, tick) in spike.ticks.iter().enumerate() {
        let [unit] = tick.units.as_slice() else {
            return Err(invalid_data(format!(
                "merged TickDomain epoch {tick_index} has {} ingress units, expected exactly one",
                tick.units.len()
            )));
        };
        if unit.dma_port != plan.input_dma_port {
            return Err(invalid_data(format!(
                "merged TickDomain epoch {tick_index} uses ingress {}, expected {}",
                unit.dma_port, plan.input_dma_port
            )));
        }
    }
    Ok(())
}

/// Rewrites all member Deploy commands to one physical owner identity.
///
/// Deploy payloads are unchanged: model memory writes, core task-control flits,
/// placements and routes remain those generated for each logical model.  Only
/// the Node-side request identity is replaced, causing the official Node to
/// accumulate every member's enable/disable flits in one physical TaskState.
/// Consequently this plan has atomic lifecycle semantics: the owner may be
/// destroyed only after every logical member has been released.
pub fn build_composite_deploy_plan(
    owner_task_id: u32,
    bundles: &[&Bundle],
) -> Result<CompositeDeployPlan> {
    if !(1..=0x1fff).contains(&owner_task_id) {
        return Err(invalid_input(format!(
            "physical TickDomain owner task {owner_task_id} is outside 1..=8191"
        )));
    }
    let first = bundles
        .first()
        .ok_or_else(|| invalid_input("composite Deploy requires at least one bundle"))?;
    let board_node_id = first.manifest.board_node_id;
    let mut ordered = bundles.to_vec();
    ordered.sort_by_key(|bundle| bundle.manifest.task_id);
    let mut member_ids = BTreeSet::new();
    let mut physical_cores = BTreeMap::<(i32, i32), u32>::new();
    let mut owner_present = false;
    let mut wires = Vec::new();
    for bundle in ordered {
        if !member_ids.insert(bundle.manifest.task_id) {
            return Err(invalid_input(format!(
                "composite Deploy repeats task {}",
                bundle.manifest.task_id
            )));
        }
        owner_present |= bundle.manifest.task_id == owner_task_id;
        if bundle.manifest.board_node_id != board_node_id {
            return Err(invalid_input(
                "composite Deploy cannot span board_node_id values",
            ));
        }
        if bundle.manifest.input_dma_port != first.manifest.input_dma_port {
            return Err(invalid_input(
                "composite Deploy currently requires one common ingress DMA port",
            ));
        }
        for core in bundle.physical_core_coordinates()? {
            if let Some(previous) = physical_cores.insert(core, bundle.manifest.task_id) {
                return Err(invalid_input(format!(
                    "composite Deploy core ({},{}) is shared by tasks {previous} and {}",
                    core.0, core.1, bundle.manifest.task_id
                )));
            }
        }
        for command_path in &bundle.manifest.commands.deploy {
            let wire = bundle.read_command(command_path)?;
            let sequence = wires
                .len()
                .checked_add(2)
                .filter(|value| *value <= 0xff)
                .ok_or_else(|| {
                    invalid_input("composite Deploy exceeds the 254-part request sequence space")
                })?;
            wires.push(rewrite_deploy_owner_sequence(
                &wire,
                owner_task_id,
                u8::try_from(sequence)?,
            )?);
        }
    }
    if !owner_present {
        return Err(invalid_input(format!(
            "composite Deploy owner task {owner_task_id} is not a member"
        )));
    }
    Ok(CompositeDeployPlan {
        owner_task_id,
        board_node_id,
        member_task_ids: member_ids.into_iter().collect(),
        wires,
    })
}

/// Builds the complete atomic lifecycle for one physical TickDomain owner.
/// READ is intentionally excluded because it does not advance physical time and
/// remains safely serializable per logical member.
pub fn build_composite_lifecycle_plan(
    owner_task_id: u32,
    tick_len_ms: u32,
    bundles: &[&Bundle],
) -> Result<CompositeLifecyclePlan> {
    if tick_len_ms == 0 {
        return Err(invalid_input(
            "composite TickDomain requires an explicit non-zero tick length",
        ));
    }
    let deploy = build_composite_deploy_plan(owner_task_id, bundles)?;
    let owner = bundles
        .iter()
        .copied()
        .find(|bundle| bundle.manifest.task_id == owner_task_id)
        .expect("composite Deploy validated owner membership");
    let tick_template = owner.read_command(&owner.manifest.commands.set_tick_len)?;
    let set_tick_len = rewrite_tick_len(&tick_template, tick_len_ms, None)?;
    let reset = merge_common_commands(owner_task_id, bundles, CompositeCommonCommand::Reset)?;
    let state_write =
        merge_common_commands(owner_task_id, bundles, CompositeCommonCommand::StateWrite)?;
    let release_write =
        merge_common_commands(owner_task_id, bundles, CompositeCommonCommand::ReleaseWrite)?;
    let destroy_request = (u64::from(owner_task_id) << 50) | 0x21;
    let destroy = encode_message(
        CmdType::Destroy,
        &[destroy_request],
        0,
        deploy.board_node_id,
        &owner_task_id.to_le_bytes(),
    );
    Ok(CompositeLifecyclePlan {
        deploy,
        set_tick_len,
        reset,
        state_write,
        release_write,
        destroy,
    })
}

fn merge_common_commands(
    owner_task_id: u32,
    bundles: &[&Bundle],
    operation: CompositeCommonCommand,
) -> Result<Vec<u8>> {
    let mut ordered = bundles.to_vec();
    ordered.sort_by_key(|bundle| bundle.manifest.task_id);
    let first = ordered
        .first()
        .ok_or_else(|| invalid_input("composite common command requires members"))?;
    let board_node_id = first.manifest.board_node_id;
    let mut port_flits = BTreeMap::<u32, Vec<u32>>::new();
    let mut owner_request_id = None;
    for bundle in ordered {
        if bundle.manifest.board_node_id != board_node_id {
            return Err(invalid_input(
                "composite common command cannot span board_node_id values",
            ));
        }
        let wire = bundle.read_command(operation.path(bundle))?;
        let message = Message::parse(&wire)?;
        if message.header.cmd_type != operation.command() {
            return Err(invalid_data(format!(
                "composite lifecycle command is {:?}, expected {:?}",
                message.header.cmd_type,
                operation.command()
            )));
        }
        let member_request_id = message
            .request_id()
            .ok_or_else(|| invalid_data("composite lifecycle command has no request identity"))?;
        if bundle.manifest.task_id == owner_task_id {
            owner_request_id = Some(member_request_id);
        }
        let Payload::Common(common) = message.payload()? else {
            return Err(invalid_data(
                "composite lifecycle command does not contain a common body",
            ));
        };
        for unit in common.units {
            port_flits
                .entry(unit.dma_port)
                .or_default()
                .extend(unit.flits);
        }
    }
    let original_request = owner_request_id.ok_or_else(|| {
        invalid_input(format!(
            "physical TickDomain owner task {owner_task_id} is not a lifecycle member"
        ))
    })?;
    let task_mask = 0x1fff_u64 << 50;
    let owner_request = (original_request & !task_mask) | (u64::from(owner_task_id) << 50);
    let common = CommonBody::new(
        port_flits
            .into_iter()
            .map(|(port, flits)| DmaUnit::new(port, flits))
            .collect(),
    );
    Ok(encode_message(
        operation.command(),
        &[owner_request],
        0,
        board_node_id,
        &common.encode(),
    ))
}

fn rewrite_deploy_owner_sequence(wire: &[u8], owner_task_id: u32, sequence: u8) -> Result<Vec<u8>> {
    let rewritten = rewrite_wire_owner(wire, owner_task_id, CmdType::Deploy)?;
    let message = Message::parse(&rewritten)?;
    let sequence_mask = 0xff_u64 << 40;
    let request_ids = message
        .header
        .request_ids
        .iter()
        .map(|request_id| (request_id & !sequence_mask) | (u64::from(sequence) << 40))
        .collect::<Vec<_>>();
    Ok(encode_message(
        message.header.cmd_type,
        &request_ids,
        message.header.error_code,
        message.header.board_node_id,
        message.body,
    ))
}

pub fn rewrite_wire_owner(
    wire: &[u8],
    owner_task_id: u32,
    expected_command: CmdType,
) -> Result<Vec<u8>> {
    if !(1..=0x1fff).contains(&owner_task_id) {
        return Err(invalid_input(format!(
            "physical TickDomain owner task {owner_task_id} is outside 1..=8191"
        )));
    }
    let message = Message::parse(wire)?;
    if message.header.cmd_type != expected_command {
        return Err(invalid_input(format!(
            "TickDomain command is {:?}, expected {expected_command:?}",
            message.header.cmd_type
        )));
    }
    if message.header.request_ids.is_empty() {
        return Err(invalid_data("TickDomain command has no request identity"));
    }
    let task_mask = 0x1fff_u64 << 50;
    let request_ids = message
        .header
        .request_ids
        .iter()
        .map(|request_id| (request_id & !task_mask) | (u64::from(owner_task_id) << 50))
        .collect::<Vec<_>>();
    Ok(encode_message(
        message.header.cmd_type,
        &request_ids,
        message.header.error_code,
        message.header.board_node_id,
        message.body,
    ))
}

/// Splits one physical reply back into logical task outputs using immutable
/// per-bundle output lookup tables.  Unknown or multiply-owned packets fail the
/// whole epoch so physical time cannot be committed with ambiguous ownership.
pub fn demux_merged_spike_reply(
    plan: &MergedSpikePlan,
    members: &[TickDomainMemberInput<'_>],
    reply_wire: &[u8],
) -> Result<BTreeMap<u32, Vec<Vec<u64>>>> {
    let reply = Message::parse(reply_wire)?;
    if reply.request_id() != Some(plan.request_id) {
        return Err(invalid_data(format!(
            "merged SPK reply request {:?} differs from 0x{:016x}",
            reply.request_id(),
            plan.request_id
        )));
    }
    let member_ids = members
        .iter()
        .map(|member| member.task_id)
        .collect::<BTreeSet<_>>();
    if member_ids.iter().copied().collect::<Vec<_>>() != plan.member_task_ids {
        return Err(invalid_input(
            "merged SPK demux members differ from the admitted plan",
        ));
    }
    let mut outputs = members
        .iter()
        .map(|member| (member.task_id, vec![Vec::new(); plan.tick_count]))
        .collect::<BTreeMap<_, _>>();
    for packet in parse_raw_spike_reply(reply_wire, plan.tick_count)? {
        let owners = members
            .iter()
            .filter_map(|member| {
                member
                    .bundle
                    .output_map
                    .get(packet.header, packet.body)
                    .map(|output_id| (member.task_id, output_id))
            })
            .collect::<Vec<_>>();
        let [(task_id, output_id)] = owners.as_slice() else {
            return Err(invalid_data(format!(
                "physical output p{} tick{} 0x{:08x}:0x{:08x} has {} logical owners",
                packet.dma_port,
                packet.tick,
                packet.header,
                packet.body,
                owners.len()
            )));
        };
        outputs
            .get_mut(task_id)
            .expect("demux owner is an admitted member")[packet.tick]
            .push(*output_id);
    }
    Ok(outputs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use darwin_node::protocol::{Payload, SpikeBody};
    use darwin_node::reply::NODE_REPLY_PORT_END;

    use crate::lifecycle::task_request_id;
    use crate::test_support::controlled_bundle_with_identity;

    fn exact_admission() -> RecipeExecutionAdmission {
        RecipeExecutionAdmission {
            requested_mode: RecipeExecutionMode::TickDomainLockstep,
            effective_mode: RecipeExecutionMode::TickDomainLockstep,
            profile_id: Some("h1-fanout-v1".to_string()),
            reason: RecipeAdmissionReason::ExactHashBinding,
        }
    }

    fn manifest() -> TickDomainManifest {
        TickDomainManifest {
            format_version: TICK_DOMAIN_MANIFEST_FORMAT_VERSION,
            domain_id: "fanout-domain".to_string(),
            owner_member_id: "member-a".to_string(),
            compatibility_profile: "h1-fanout-v1".to_string(),
            epoch_policy: TickDomainEpochPolicy {
                deadline_ms: Some(100),
                deadline_action: TickDomainDeadlineAction::PoisonDomain,
            },
            members: vec![
                TickDomainMemberManifest {
                    member_id: "member-a".to_string(),
                    input_ids: BTreeSet::from([1, 2]),
                    output_ids: BTreeSet::from([101]),
                    board_node_id: 0,
                    input_dma_port: 2,
                    tick_len_ms: 1,
                    initial_time_parity: 0,
                },
                TickDomainMemberManifest {
                    member_id: "member-b".to_string(),
                    input_ids: BTreeSet::from([3, 4]),
                    output_ids: BTreeSet::from([102]),
                    board_node_id: 0,
                    input_dma_port: 2,
                    tick_len_ms: 1,
                    initial_time_parity: 0,
                },
            ],
        }
    }

    #[test]
    fn manifest_requires_exact_capability_and_unique_namespaces() {
        let document = manifest();
        document.validate(&exact_admission()).unwrap();
        assert_eq!(document.digest_sha256().unwrap().len(), 64);
        assert_eq!(
            document.digest_sha256().unwrap(),
            document.digest_sha256().unwrap()
        );

        assert!(document
            .validate(&RecipeExecutionAdmission::default())
            .is_err());
        let mut duplicate = document.clone();
        duplicate.members[1].input_ids.insert(1);
        assert!(duplicate.validate(&exact_admission()).is_err());
        let mut wrong_tick = document.clone();
        wrong_tick.members[1].tick_len_ms = 2;
        assert!(wrong_tick.validate(&exact_admission()).is_err());
        let mut wrong_ingress = document.clone();
        wrong_ingress.members[1].input_dma_port = 3;
        assert!(wrong_ingress.validate(&exact_admission()).is_err());
    }

    #[test]
    fn member_release_keeps_owner_until_the_domain_is_empty() {
        let document = manifest();
        let mut lifecycle = TickDomainLifecycle::new(&document, 7).unwrap();
        lifecycle.poison();
        assert!(lifecycle.is_poisoned());
        assert_eq!(
            lifecycle.release("member-a").unwrap(),
            TickDomainReleaseOutcome::OwnerRetained {
                remaining_member_ids: vec!["member-b".to_string()],
            }
        );
        assert_eq!(
            lifecycle.release("member-b").unwrap(),
            TickDomainReleaseOutcome::DestroyPhysicalOwner { owner_task_id: 7 }
        );
        assert!(lifecycle.release("member-b").is_err());
    }

    #[test]
    fn request_owner_identity_is_checked_before_hardware_submission() {
        assert_eq!(task_id_from_request_id(7_u64 << 50), 7);
        assert_ne!(task_id_from_request_id(8_u64 << 50), 7);
    }

    #[test]
    fn owner_rewrite_preserves_payload_and_low_request_bits() {
        let original_id = (7_u64 << 50) | (3_u64 << 40) | 0x1234;
        let wire = encode_message(CmdType::Deploy, &[original_id], 0, 9, &[1, 2, 3, 4]);
        let rewritten = rewrite_wire_owner(&wire, 11, CmdType::Deploy).unwrap();
        let message = Message::parse(&rewritten).unwrap();
        assert_eq!(message.task_id(), Some(11));
        assert_eq!(
            message.request_id().unwrap() & !(0x1fff_u64 << 50),
            original_id & !(0x1fff_u64 << 50)
        );
        assert_eq!(message.header.board_node_id, 9);
        assert_eq!(message.body, &[1, 2, 3, 4]);
    }

    #[test]
    fn composite_deploy_rewrite_assigns_one_owner_and_unique_sequence() {
        let first = encode_message(CmdType::Deploy, &[7_u64 << 50], 0, 0, &[1, 2, 3, 4]);
        let second = encode_message(CmdType::Deploy, &[8_u64 << 50], 0, 0, &[5, 6, 7, 8]);
        let first = rewrite_deploy_owner_sequence(&first, 7, 2).unwrap();
        let second = rewrite_deploy_owner_sequence(&second, 7, 3).unwrap();
        let first = Message::parse(&first).unwrap();
        let second = Message::parse(&second).unwrap();
        assert_eq!(first.task_id(), Some(7));
        assert_eq!(second.task_id(), Some(7));
        assert_eq!((first.request_id().unwrap() >> 40) & 0xff, 2);
        assert_eq!((second.request_id().unwrap() >> 40) & 0xff, 3);
        assert_ne!(first.request_id(), second.request_id());
    }

    #[test]
    fn one_physical_tick_contains_all_member_events_in_one_unit() {
        let body = SpikeBody::new(vec![CommonBody::new(vec![DmaUnit::new(
            2,
            vec![0x10, 0x11, 0x20, 0x21],
        )])]);
        let wire = encode_message(CmdType::Spk, &[5_u64 << 50], 0, 0, &body.encode());
        let message = Message::parse(&wire).unwrap();
        let Payload::Spike(parsed) = message.payload().unwrap() else {
            panic!("expected SPK payload");
        };
        assert_eq!(parsed.ticks.len(), 1);
        assert_eq!(parsed.ticks[0].units.len(), 1);
        assert_eq!(parsed.ticks[0].units[0].dma_port, 2);
        assert_eq!(parsed.ticks[0].units[0].flits, [0x10, 0x11, 0x20, 0x21]);

        let plan = MergedSpikePlan {
            owner_task_id: 5,
            request_id: 5_u64 << 50,
            board_node_id: 0,
            input_dma_port: 2,
            tick_len_ms: 1,
            initial_time_parity: 0,
            tick_count: 1,
            member_task_ids: vec![5, 6],
            wire,
        };
        validate_merged_spike_shape(&plan).unwrap();
    }

    #[test]
    fn barrier_requires_explicit_empty_member_and_commit() {
        let mut coordinator = TickDomainCoordinator::new([8, 7]).unwrap();
        assert_eq!(
            coordinator.submit(7, 0, vec![11]).unwrap(),
            TickDomainBarrier::Waiting {
                epoch: 0,
                missing_task_ids: vec![8]
            }
        );
        let TickDomainBarrier::Ready { member_ticks, .. } =
            coordinator.submit(8, 0, vec![]).unwrap()
        else {
            panic!("second explicit submission must close the epoch barrier");
        };
        assert_eq!(member_ticks[&7], [11]);
        assert!(member_ticks[&8].is_empty());
        assert_eq!(coordinator.epoch(), 0);
        assert!(coordinator.submit(7, 1, vec![]).is_err());
        coordinator.commit(0).unwrap();
        assert_eq!(coordinator.epoch(), 1);
    }

    #[test]
    fn bulk_window_advances_once_and_rejects_partial_barrier_state() {
        let mut coordinator = TickDomainCoordinator::new([7, 8]).unwrap();
        coordinator.begin_window(0, 16).unwrap();
        assert_eq!(coordinator.epoch(), 0);
        assert!(coordinator.begin_window(0, 1).is_err());
        assert!(coordinator.commit_window(0, 0).is_err());
        coordinator.commit_window(0, 16).unwrap();
        assert_eq!(coordinator.epoch(), 16);
        assert!(coordinator.begin_window(15, 1).is_err());

        coordinator.submit(7, 16, vec![11]).unwrap();
        assert!(coordinator.begin_window(16, 2).is_err());
    }

    #[test]
    fn bulk_window_rejects_empty_and_overflow() {
        let mut coordinator = TickDomainCoordinator::new([7, 8]).unwrap();
        assert!(coordinator.begin_window(0, 0).is_err());
        coordinator.epoch = u64::MAX;
        assert!(coordinator.begin_window(u64::MAX, 2).is_err());
    }

    #[test]
    fn missing_member_deadline_poisons_without_synthesizing_empty_input() {
        let mut coordinator = TickDomainCoordinator::new([7, 8]).unwrap();
        coordinator.submit(7, 0, vec![11]).unwrap();
        assert_eq!(coordinator.deadline(0).unwrap(), vec![8]);
        assert!(coordinator.submit(8, 0, vec![]).is_err());
        assert!(coordinator.commit(0).is_err());
    }

    #[test]
    fn bulk_epoch_windows_are_wire_stable_and_demux_bit_exact() {
        const FIRST_HEADER: u32 = 2_684_362_754;
        const SECOND_HEADER: u32 = 2_684_362_755;
        const OUTPUT_BODY: u32 = 1_073_741_824;
        const FIRST_OUTPUT: u64 = 4097;
        const SECOND_OUTPUT: u64 = 8193;

        let first = controlled_bundle_with_identity(1, 0, FIRST_HEADER, FIRST_OUTPUT);
        let second = controlled_bundle_with_identity(2, 10_000, SECOND_HEADER, SECOND_OUTPUT);
        let request_id = task_request_id(1, 0, 3).unwrap();

        for window in [1_usize, 2, 4, 8, 16] {
            let first_ticks = (0..window)
                .map(|tick| if tick % 2 == 0 { vec![0] } else { Vec::new() })
                .collect::<Vec<_>>();
            let second_ticks = (0..window)
                .map(|tick| {
                    if tick % 3 == 0 {
                        vec![10_000]
                    } else {
                        Vec::new()
                    }
                })
                .collect::<Vec<_>>();
            let members = [
                TickDomainMemberInput {
                    task_id: 1,
                    bundle: &first,
                    ticks: &first_ticks,
                    tick_len_ms: 1,
                    time_parity: 0,
                },
                TickDomainMemberInput {
                    task_id: 2,
                    bundle: &second,
                    ticks: &second_ticks,
                    tick_len_ms: 1,
                    time_parity: 0,
                },
            ];
            let plan = build_merged_spike_plan(1, request_id, &members).unwrap();
            assert_eq!(plan.tick_count, window);
            validate_merged_spike_shape(&plan).unwrap();

            let reversed_members = [
                TickDomainMemberInput {
                    task_id: 2,
                    bundle: &second,
                    ticks: &second_ticks,
                    tick_len_ms: 1,
                    time_parity: 0,
                },
                TickDomainMemberInput {
                    task_id: 1,
                    bundle: &first,
                    ticks: &first_ticks,
                    tick_len_ms: 1,
                    time_parity: 0,
                },
            ];
            let reversed = build_merged_spike_plan(1, request_id, &reversed_members).unwrap();
            assert_eq!(plan.wire, reversed.wire);

            let mut reply_flits = Vec::new();
            for tick in 0..window {
                reply_flits.push(crate::output::TICK_MARKER);
                if tick % 2 == 0 {
                    reply_flits.extend([SECOND_HEADER, OUTPUT_BODY]);
                    reply_flits.extend([FIRST_HEADER, OUTPUT_BODY]);
                } else {
                    reply_flits.extend([FIRST_HEADER, OUTPUT_BODY]);
                    reply_flits.extend([SECOND_HEADER, OUTPUT_BODY]);
                }
            }
            reply_flits.push(NODE_REPLY_PORT_END);
            let reply = encode_message(
                CmdType::NodeReply,
                &[request_id],
                0,
                0,
                &CommonBody::new(vec![DmaUnit::new(2, reply_flits)]).encode(),
            );
            let demuxed = demux_merged_spike_reply(&plan, &members, &reply).unwrap();
            assert_eq!(demuxed[&1], vec![vec![FIRST_OUTPUT]; window]);
            assert_eq!(demuxed[&2], vec![vec![SECOND_OUTPUT]; window]);
        }

        std::fs::remove_dir_all(first.root()).unwrap();
        std::fs::remove_dir_all(second.root()).unwrap();
    }

    #[test]
    fn partial_or_unknown_reply_is_rejected_before_domain_commit() {
        const FIRST_HEADER: u32 = 2_684_362_754;
        const SECOND_HEADER: u32 = 2_684_362_755;
        const OUTPUT_BODY: u32 = 1_073_741_824;

        let first = controlled_bundle_with_identity(1, 0, FIRST_HEADER, 4097);
        let second = controlled_bundle_with_identity(2, 10_000, SECOND_HEADER, 8193);
        let first_ticks = vec![vec![0]];
        let second_ticks = vec![vec![10_000]];
        let members = [
            TickDomainMemberInput {
                task_id: 1,
                bundle: &first,
                ticks: &first_ticks,
                tick_len_ms: 1,
                time_parity: 0,
            },
            TickDomainMemberInput {
                task_id: 2,
                bundle: &second,
                ticks: &second_ticks,
                tick_len_ms: 1,
                time_parity: 0,
            },
        ];
        let request_id = task_request_id(1, 0, 3).unwrap();
        let plan = build_merged_spike_plan(1, request_id, &members).unwrap();

        let make_reply = |flits| {
            encode_message(
                CmdType::NodeReply,
                &[request_id],
                0,
                0,
                &CommonBody::new(vec![DmaUnit::new(2, flits)]).encode(),
            )
        };
        let partial = make_reply(vec![
            crate::output::TICK_MARKER,
            FIRST_HEADER,
            NODE_REPLY_PORT_END,
        ]);
        let unknown = make_reply(vec![
            crate::output::TICK_MARKER,
            0xdead_beef,
            OUTPUT_BODY,
            NODE_REPLY_PORT_END,
        ]);
        assert!(demux_merged_spike_reply(&plan, &members, &partial)
            .unwrap_err()
            .to_string()
            .contains("has no body"));
        assert!(demux_merged_spike_reply(&plan, &members, &unknown)
            .unwrap_err()
            .to_string()
            .contains("0 logical owners"));

        let mut coordinator = TickDomainCoordinator::new([1, 2]).unwrap();
        coordinator.submit(1, 0, vec![0]).unwrap();
        assert!(matches!(
            coordinator.submit(2, 0, vec![10_000]).unwrap(),
            TickDomainBarrier::Ready { .. }
        ));
        let mut lifecycle = TickDomainLifecycle::new(&manifest(), 1).unwrap();
        coordinator.poison();
        lifecycle.poison();
        assert!(coordinator.commit(0).is_err());
        assert!(coordinator.submit(1, 0, vec![]).is_err());
        assert!(lifecycle.is_poisoned());

        std::fs::remove_dir_all(first.root()).unwrap();
        std::fs::remove_dir_all(second.root()).unwrap();
    }
}
