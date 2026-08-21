use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use darwin_node::deployment_identity::{deployment_digest_hex, extend_deployment_digest};
use darwin_node::flit::{gen_spike_input_flits, Coordinate};
use darwin_node::protocol::{
    encode_message, CmdType, CommonBody, DmaUnit, Message, NodeSyncTarget, Payload, SpikeBody,
};
use serde::{Deserialize, Serialize};

use crate::allocation::{CoreLedger, ModelFootprint, PlacementBoundary};
use crate::deploy::{
    build_deploy_messages, generate_model_deploy_from_image, ModelDeployImage, PlacementBinding,
};
use crate::lifecycle::{generate_lifecycle_messages, task_request_id};
use crate::output::{
    build_model_output_lookup, build_observed_output_lookup, load_output_terminals, OutputMap,
};
use crate::{invalid_data, invalid_input, Result};

pub const BUNDLE_FORMAT_VERSION: u32 = 2;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InputEdge {
    Top,
    Right,
    Bottom,
    Left,
}

impl InputEdge {
    pub fn placement_boundary(self) -> PlacementBoundary {
        match self {
            Self::Top => PlacementBoundary::Top,
            Self::Right => PlacementBoundary::Right,
            Self::Bottom => PlacementBoundary::Bottom,
            Self::Left => PlacementBoundary::Left,
        }
    }

    pub fn adjacent_source_coordinate(self, offset: [u8; 2], footprint: &ModelFootprint) -> i32 {
        match self {
            Self::Top => i32::from(offset[1]) - 1,
            Self::Left => i32::from(offset[0]) - 1,
            Self::Bottom => i32::from(offset[1]) + i32::from(footprint.height()),
            Self::Right => i32::from(offset[0]) + i32::from(footprint.width()),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct VerificationSample {
    pub input_id: u64,
    pub data_ticks: usize,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BundleCommands {
    pub node_reset: String,
    pub deploy: Vec<String>,
    pub set_tick_len: String,
    pub inference_reset: String,
    pub inference_write: String,
    pub spike_template: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inference_read: Option<String>,
    pub release_write: String,
    pub destroy: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BundleManifest {
    pub format_version: u32,
    pub name: String,
    pub task_id: u32,
    pub board_node_id: u32,
    pub offset: [i32; 2],
    pub region_min: [i32; 2],
    pub region_max: [i32; 2],
    pub input_edge: InputEdge,
    pub input_source_coordinate: i32,
    pub input_dma_port: u32,
    pub tick_count: usize,
    pub drain_ticks: usize,
    pub control_input_id: Option<u64>,
    pub default_spike_type: u16,
    pub input_map: String,
    pub output_lookup: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub core_footprint: Option<String>,
    pub verification: VerificationSample,
    pub commands: BundleCommands,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InputTarget {
    pub logical_x: i32,
    pub logical_y: i32,
    pub axon_index: u16,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct InputMap {
    entries: BTreeMap<u64, InputEntry>,
}

#[derive(Deserialize)]
struct RawInputEntry(u32, u32, Vec<[i32; 3]>);

#[derive(Clone, Debug, Eq, PartialEq)]
struct InputEntry {
    spike_type: u16,
    targets: Vec<InputTarget>,
}

impl InputMap {
    pub fn load(path: &Path) -> Result<Self> {
        let raw: BTreeMap<String, RawInputEntry> = serde_json::from_slice(&fs::read(path)?)?;
        let mut entries = BTreeMap::new();
        for (global_id, raw_entry) in raw {
            let global_id = global_id.parse::<u64>().map_err(|error| {
                invalid_data(format!("invalid global input ID {global_id:?}: {error}"))
            })?;
            let _source_group = raw_entry.0;
            let spike_type = u16::try_from(raw_entry.1).map_err(|_| {
                invalid_data(format!(
                    "input {global_id} has invalid 12-bit spike type {}",
                    raw_entry.1
                ))
            })?;
            if spike_type > 0x0fff {
                return Err(invalid_data(format!(
                    "input {global_id} has invalid 12-bit spike type {spike_type}"
                )));
            }
            let targets = raw_entry
                .2
                .into_iter()
                .map(|target| {
                    let axon_index = u16::try_from(target[2]).map_err(|_| {
                        invalid_data(format!(
                            "input {global_id} has invalid axon index {}",
                            target[2]
                        ))
                    })?;
                    Ok(InputTarget {
                        logical_x: target[0],
                        logical_y: target[1],
                        axon_index,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            if targets.is_empty() {
                return Err(invalid_data(format!(
                    "global input ID {global_id} has no targets"
                )));
            }
            entries.insert(
                global_id,
                InputEntry {
                    spike_type,
                    targets,
                },
            );
        }
        if entries.is_empty() {
            return Err(invalid_data("input neuron map is empty"));
        }
        Ok(Self { entries })
    }

    pub fn first_id(&self) -> Option<u64> {
        self.entries.keys().next().copied()
    }

    pub fn get(&self, global_id: u64) -> Option<&[InputTarget]> {
        self.entries
            .get(&global_id)
            .map(|entry| entry.targets.as_slice())
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn max_global_id(&self) -> Option<u64> {
        self.entries
            .last_key_value()
            .map(|(global_id, _)| *global_id)
    }

    pub fn global_ids(&self) -> impl Iterator<Item = u64> + '_ {
        self.entries.keys().copied()
    }
}

#[derive(Clone, Debug)]
pub struct Bundle {
    root: PathBuf,
    pub manifest: BundleManifest,
    pub input_map: InputMap,
    pub output_map: OutputMap,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeploymentIdentity {
    pub deploy_commands: u32,
    pub sha256: String,
}

impl Bundle {
    pub fn load(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        let manifest: BundleManifest =
            serde_json::from_slice(&fs::read(root.join("bundle.json"))?)?;
        if manifest.format_version != BUNDLE_FORMAT_VERSION {
            return Err(invalid_data(format!(
                "unsupported bundle format {}, expected {BUNDLE_FORMAT_VERSION}",
                manifest.format_version
            )));
        }
        validate_manifest(&manifest)?;
        let input_map = InputMap::load(&root.join(&manifest.input_map))?;
        let output_map = OutputMap::load(&root.join(&manifest.output_lookup))?;
        let bundle = Self {
            root,
            manifest,
            input_map,
            output_map,
        };
        bundle.validate_command_files()?;
        Ok(bundle)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn read_command(&self, relative_path: &str) -> Result<Vec<u8>> {
        let path = self.root.join(relative_path);
        let wire = fs::read(&path)?;
        Message::parse(&wire).map_err(|error| {
            invalid_data(format!("invalid command {}: {error}", path.display()))
        })?;
        Ok(wire)
    }

    /// Returns the exact physical cores owned by this bundle.  TickDomain
    /// admission uses this before composing lifecycles so two logical members
    /// can never be hidden behind one Node owner while writing the same core.
    pub fn physical_core_coordinates(&self) -> Result<BTreeSet<(i32, i32)>> {
        if let Some(relative) = &self.manifest.core_footprint {
            let footprint = ModelFootprint::load(&self.root.join(relative))?;
            return footprint
                .used_cores()
                .map(|core| {
                    let x = self.manifest.offset[0]
                        .checked_add(i32::from(core.x))
                        .ok_or_else(|| invalid_data("physical core X overflows i32"))?;
                    let y = self.manifest.offset[1]
                        .checked_add(i32::from(core.y))
                        .ok_or_else(|| invalid_data("physical core Y overflows i32"))?;
                    Ok((x, y))
                })
                .collect();
        }
        let mut cores = BTreeSet::new();
        for x in self.manifest.region_min[0]..=self.manifest.region_max[0] {
            for y in self.manifest.region_min[1]..=self.manifest.region_max[1] {
                cores.insert((x, y));
            }
        }
        if cores.is_empty() {
            return Err(invalid_data("bundle physical core set is empty"));
        }
        Ok(cores)
    }

    pub fn deployment_identity(&self) -> Result<DeploymentIdentity> {
        let mut digest = None;
        for (index, relative_path) in self.manifest.commands.deploy.iter().enumerate() {
            let wire = self.read_command(relative_path)?;
            let message = Message::parse(&wire)?;
            if message.header.cmd_type != CmdType::Deploy {
                return Err(invalid_data(format!(
                    "bundle deploy command {relative_path} is not Type 3"
                )));
            }
            if message.task_id() != Some(self.manifest.task_id) {
                return Err(invalid_data(format!(
                    "bundle deploy command {relative_path} task {:?} differs from manifest task {}",
                    message.task_id(),
                    self.manifest.task_id
                )));
            }
            if message.header.board_node_id != self.manifest.board_node_id {
                return Err(invalid_data(format!(
                    "bundle deploy command {relative_path} board {} differs from manifest board {}",
                    message.header.board_node_id, self.manifest.board_node_id
                )));
            }
            let deploy_sequence = u32::try_from(index + 1)
                .map_err(|_| invalid_data("bundle Deploy command count exceeds u32"))?;
            digest = Some(extend_deployment_digest(
                digest.as_ref(),
                self.manifest.task_id,
                self.manifest.board_node_id,
                deploy_sequence,
                message.body,
            ));
        }
        let digest = digest.ok_or_else(|| invalid_data("bundle has no Deploy commands"))?;
        Ok(DeploymentIdentity {
            deploy_commands: u32::try_from(self.manifest.commands.deploy.len())
                .map_err(|_| invalid_data("bundle Deploy command count exceeds u32"))?,
            sha256: deployment_digest_hex(&digest),
        })
    }

    pub fn generate_spike_message(
        &self,
        data_ticks: &[Vec<u64>],
        request_id: u64,
    ) -> Result<Vec<u8>> {
        let expected_data_ticks = self
            .manifest
            .tick_count
            .checked_sub(self.manifest.drain_ticks)
            .ok_or_else(|| invalid_data("drain tick count exceeds total tick count"))?;
        if data_ticks.len() != expected_data_ticks {
            return Err(invalid_input(format!(
                "bundle expects {expected_data_ticks} data ticks, got {}",
                data_ticks.len()
            )));
        }

        let mut ticks = data_ticks.to_vec();
        ticks.resize(self.manifest.tick_count, Vec::new());
        self.generate_spike_message_exact(&ticks, request_id)
    }

    pub fn generate_spike_message_exact(
        &self,
        input_ticks: &[Vec<u64>],
        request_id: u64,
    ) -> Result<Vec<u8>> {
        if input_ticks.is_empty() {
            return Err(invalid_input("SPK request must contain at least one tick"));
        }
        if input_ticks.len() > u32::MAX as usize {
            return Err(invalid_input(format!(
                "SPK request has too many ticks: {}",
                input_ticks.len()
            )));
        }

        let mut ticks = Vec::with_capacity(input_ticks.len());
        for (tick_index, input_ids) in input_ticks.iter().enumerate() {
            let flits = self.encode_input_tick_flits(input_ids, tick_index == 0)?;
            ticks.push(CommonBody::new(vec![DmaUnit::new(
                self.manifest.input_dma_port,
                flits,
            )]));
        }

        let body = SpikeBody::new(ticks).encode();
        Ok(encode_message(
            CmdType::Spk,
            &[request_id],
            0,
            self.manifest.board_node_id,
            &body,
        ))
    }

    /// Encodes one member's events without adding a physical tick marker.
    ///
    /// A TickDomain coordinator can concatenate the returned flits from several
    /// compatible logical tasks and then wrap them in one `SpikeBody` tick.  The
    /// Node remains the only component that emits `0xd8000000`, exactly once for
    /// the shared ingress stream and physical epoch.
    pub(crate) fn encode_input_tick_flits(
        &self,
        input_ids: &[u64],
        include_control: bool,
    ) -> Result<Vec<u32>> {
        let mut flits = Vec::new();
        for global_id in input_ids {
            self.append_input_flits(*global_id, &mut flits)?;
        }
        if include_control {
            if let Some(control_id) = self.manifest.control_input_id {
                if !input_ids.contains(&control_id) {
                    self.append_input_flits(control_id, &mut flits)?;
                }
            }
        }
        Ok(flits)
    }

    pub fn verify_spike_fixture(&self) -> Result<()> {
        let fixture = self.read_command(&self.manifest.commands.spike_template)?;
        let message = Message::parse(&fixture)?;
        if message.header.cmd_type != CmdType::Spk {
            return Err(invalid_data("spike template is not a Type 0 message"));
        }
        let request_id = message
            .request_id()
            .ok_or_else(|| invalid_data("spike template has no request ID"))?;
        let ticks =
            vec![vec![self.manifest.verification.input_id]; self.manifest.verification.data_ticks];
        let generated = self.generate_spike_message(&ticks, request_id)?;
        if generated != fixture {
            return Err(invalid_data(format!(
                "generated verification SPK differs from captured template: generated={} captured={}",
                generated.len(),
                fixture.len()
            )));
        }
        Ok(())
    }

    /// Encodes every declared global input independently.  This catches edge
    /// selections or composite placements whose four-bit route fields only
    /// fail for inputs outside the single verification fixture.
    pub fn verify_all_input_encodings(&self) -> Result<usize> {
        for global_id in self.input_map.entries.keys().copied() {
            let mut flits = Vec::new();
            self.append_input_flits(global_id, &mut flits)?;
            if flits.is_empty() {
                return Err(invalid_data(format!(
                    "global input ID {global_id} encoded no flits"
                )));
            }
        }
        Ok(self.input_map.entries.len())
    }

    fn append_input_flits(&self, global_id: u64, output: &mut Vec<u32>) -> Result<()> {
        let entry = self
            .input_map
            .entries
            .get(&global_id)
            .ok_or_else(|| invalid_input(format!("unknown global input ID {global_id}")))?;
        let region_min = Coordinate::new(self.manifest.region_min[0], self.manifest.region_min[1]);
        let region_max = Coordinate::new(self.manifest.region_max[0], self.manifest.region_max[1]);
        let mut packages = Vec::with_capacity(entry.targets.len());
        for input_target in &entry.targets {
            let target = Coordinate::new(
                self.manifest.offset[0] + input_target.logical_x,
                self.manifest.offset[1] + input_target.logical_y,
            );
            let source = source_coordinate(
                self.manifest.input_edge,
                self.manifest.input_source_coordinate,
                target,
            );
            packages.push(gen_spike_input_flits(
                source,
                target,
                region_min,
                region_max,
                input_target.axon_index,
                entry.spike_type,
            )?);
        }
        packages.sort_unstable_by(|left, right| right.cmp(left));
        output.extend(packages.into_iter().flatten());
        Ok(())
    }

    fn validate_command_files(&self) -> Result<()> {
        let commands = &self.manifest.commands;
        let expected = [
            (&commands.node_reset, CmdType::NodeReset),
            (&commands.set_tick_len, CmdType::SetTickLen),
            (&commands.inference_reset, CmdType::Reset),
            (&commands.inference_write, CmdType::Write),
            (&commands.spike_template, CmdType::Spk),
            (&commands.release_write, CmdType::Write),
            (&commands.destroy, CmdType::Destroy),
        ];
        for (path, command_type) in expected {
            let wire = self.read_command(path)?;
            let message = Message::parse(&wire)?;
            if message.header.cmd_type != command_type {
                return Err(invalid_data(format!(
                    "bundle command {path} is {:?}, expected {command_type:?}",
                    message.header.cmd_type
                )));
            }
        }
        if let Some(path) = &commands.inference_read {
            let wire = self.read_command(path)?;
            if Message::parse(&wire)?.header.cmd_type != CmdType::Read {
                return Err(invalid_data(format!(
                    "bundle command {path} is not Type 1 Read"
                )));
            }
        }
        if commands.deploy.is_empty() {
            return Err(invalid_data("bundle has no Deploy commands"));
        }
        for path in &commands.deploy {
            let wire = self.read_command(path)?;
            if Message::parse(&wire)?.header.cmd_type != CmdType::Deploy {
                return Err(invalid_data(format!(
                    "bundle deploy command {path} is not Type 3"
                )));
            }
        }
        Ok(())
    }
}

fn source_coordinate(edge: InputEdge, boundary: i32, target: Coordinate) -> Coordinate {
    match edge {
        InputEdge::Top | InputEdge::Bottom => Coordinate::new(target.x, boundary),
        InputEdge::Left | InputEdge::Right => Coordinate::new(boundary, target.y),
    }
}

fn validate_manifest(manifest: &BundleManifest) -> Result<()> {
    if manifest.task_id == 0 {
        return Err(invalid_data("bundle task_id must be non-zero"));
    }
    if manifest.tick_count == 0 {
        return Err(invalid_data("bundle tick_count must be non-zero"));
    }
    if manifest.drain_ticks >= manifest.tick_count {
        return Err(invalid_data(
            "bundle drain_ticks must be smaller than tick_count",
        ));
    }
    if manifest.verification.data_ticks != manifest.tick_count - manifest.drain_ticks {
        return Err(invalid_data(
            "verification data tick count does not match bundle tick layout",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub struct ImportOptions {
    pub name: String,
    pub offset: [i32; 2],
    pub input_edge: InputEdge,
    pub input_source_coordinate: i32,
    pub input_dma_port: Option<u32>,
    pub control_input_id: Option<u64>,
    pub verification_input_id: u64,
    pub default_spike_type: u16,
}

#[derive(Clone, Debug)]
pub struct DpkBuildOptions {
    pub name: String,
    pub task_id: u32,
    pub board_node_id: u32,
    pub offset: [i32; 2],
    pub input_edge: InputEdge,
    pub input_source_coordinate: i32,
    pub input_dma_port: u32,
    pub tick_count: usize,
    pub drain_ticks: usize,
    pub control_input_id: Option<u64>,
    pub verification_input_id: u64,
    pub default_spike_type: u16,
    pub tick_len_ms: u32,
    pub sync_target: NodeSyncTarget,
}

#[derive(Deserialize)]
#[allow(non_snake_case)]
struct NeuromorphicGrid {
    DimensionX: i32,
    DimensionY: i32,
}

/// Build a complete single-board runtime bundle from compiler artifacts.
///
/// Unlike [`import_capture_bundle`], this path does not consume official
/// Cluster request or reply captures. Placement, DMA routing and the Node sync
/// endpoint are explicit inputs; every command and lookup is regenerated from
/// the DPK model configuration.
pub fn build_dpk_bundle(
    model_config_dir: &Path,
    output_root: &Path,
    options: DpkBuildOptions,
) -> Result<Bundle> {
    let image = ModelDeployImage::load(model_config_dir)?;
    build_dpk_bundle_with_model_image(model_config_dir, output_root, options, &image)
}

pub fn build_dpk_bundle_with_model_image(
    model_config_dir: &Path,
    output_root: &Path,
    options: DpkBuildOptions,
    image: &ModelDeployImage,
) -> Result<Bundle> {
    if output_root.exists() {
        return Err(invalid_input(format!(
            "bundle output already exists: {}",
            output_root.display()
        )));
    }
    if options.drain_ticks >= options.tick_count {
        return Err(invalid_input(
            "bundle drain_ticks must be smaller than tick_count",
        ));
    }
    let [dimension_x, dimension_y] = image.dimensions();
    let footprint = ModelFootprint::load(&model_config_dir.join("neuromorphic_grid.json"))?;
    let allocation_offset = [
        u8::try_from(options.offset[0])
            .map_err(|_| invalid_input("bundle X offset is outside the Darwin3 grid"))?,
        u8::try_from(options.offset[1])
            .map_err(|_| invalid_input("bundle Y offset is outside the Darwin3 grid"))?,
    ];
    CoreLedger::darwin3().reserve_explicit(options.task_id, &footprint, allocation_offset)?;
    let region_max = [
        options.offset[0]
            .checked_add(dimension_x - 1)
            .ok_or_else(|| invalid_data("region X coordinate overflows"))?,
        options.offset[1]
            .checked_add(dimension_y - 1)
            .ok_or_else(|| invalid_data("region Y coordinate overflows"))?,
    ];
    let input_dma_index = usize::try_from(options.input_dma_port)?;
    if options.sync_target.dma_port.get(input_dma_index).copied() != Some(1) {
        return Err(invalid_input(format!(
            "sync target does not enable input DMA port {}",
            options.input_dma_port
        )));
    }

    let output_terminal_path = model_config_dir.join("output_axon_terminal.json");
    let terminals = load_output_terminals(&output_terminal_path)?;
    let mut manifest = BundleManifest {
        format_version: BUNDLE_FORMAT_VERSION,
        name: options.name,
        task_id: options.task_id,
        board_node_id: options.board_node_id,
        offset: options.offset,
        region_min: options.offset,
        region_max,
        input_edge: options.input_edge,
        input_source_coordinate: options.input_source_coordinate,
        input_dma_port: options.input_dma_port,
        tick_count: options.tick_count,
        drain_ticks: options.drain_ticks,
        control_input_id: options.control_input_id,
        default_spike_type: options.default_spike_type,
        input_map: "metadata/input-neuron.json".to_string(),
        output_lookup: "metadata/output-lookup.json".to_string(),
        core_footprint: Some("metadata/neuromorphic-grid.json".to_string()),
        verification: VerificationSample {
            input_id: options.verification_input_id,
            data_ticks: options.tick_count - options.drain_ticks,
        },
        commands: BundleCommands {
            node_reset: "commands/node-reset.bin".to_string(),
            deploy: Vec::new(),
            set_tick_len: "commands/set-tick-len.bin".to_string(),
            inference_reset: "commands/inference-reset.bin".to_string(),
            inference_write: "commands/inference-write.bin".to_string(),
            spike_template: "commands/spike-template.bin".to_string(),
            inference_read: None,
            release_write: "commands/release-write.bin".to_string(),
            destroy: "commands/destroy.bin".to_string(),
        },
    };
    validate_manifest(&manifest)?;

    let generated_deploy = generate_model_deploy_from_image(image, &manifest, &terminals)?;
    let configured_cores = generated_deploy
        .parts
        .iter()
        .flat_map(|part| part.logical_cores.iter().copied())
        .map(|coordinate| {
            Ok(crate::allocation::CoreCoordinate {
                x: u8::try_from(coordinate[0])?,
                y: u8::try_from(coordinate[1])?,
            })
        })
        .collect::<Result<std::collections::BTreeSet<_>>>()?;
    let declared_cores = footprint
        .used_cores()
        .collect::<std::collections::BTreeSet<_>>();
    if configured_cores != declared_cores {
        return Err(invalid_data(format!(
            "CoreUsageList describes {} active cores but hardware configs describe {}",
            declared_cores.len(),
            configured_cores.len()
        )));
    }
    let deploy_parts = generated_deploy.parts;
    manifest.commands.deploy = (0..deploy_parts.len())
        .map(|index| format!("commands/deploy/{index:03}.bin"))
        .collect();
    let deploy_messages = build_deploy_messages(&deploy_parts, &manifest, &options.sync_target)?;
    let lifecycle = generate_lifecycle_messages(
        model_config_dir,
        &manifest,
        &deploy_parts,
        options.tick_len_ms,
    )?;
    manifest.commands.inference_read = lifecycle
        .inference_read
        .as_ref()
        .map(|_| "commands/inference-read.bin".to_string());
    if terminals.is_empty() && manifest.commands.inference_read.is_none() {
        return Err(invalid_data(
            "model exposes neither output spike terminals nor readable state metadata",
        ));
    }
    let output_lookup = build_model_output_lookup(
        &generated_deploy.output_routes,
        manifest.region_min,
        manifest.region_max,
    )?;
    let input_neuron_path = model_config_dir.join("input_neuron.json");
    let input_map = InputMap::load(&input_neuron_path)?;
    if input_map.get(manifest.verification.input_id).is_none() {
        return Err(invalid_input(format!(
            "verification input ID {} is absent from input_neuron.json",
            manifest.verification.input_id
        )));
    }
    if let Some(control_id) = manifest.control_input_id {
        if input_map.get(control_id).is_none() {
            return Err(invalid_input(format!(
                "control input ID {control_id} is absent from input_neuron.json"
            )));
        }
    }
    let generation_bundle = Bundle {
        root: output_root.to_path_buf(),
        manifest: manifest.clone(),
        input_map,
        output_map: OutputMap::empty(),
    };
    let verification_ticks =
        vec![vec![manifest.verification.input_id]; manifest.verification.data_ticks];
    let spike_template = generation_bundle.generate_spike_message(
        &verification_ticks,
        task_request_id(manifest.task_id, 0, 3)?,
    )?;

    fs::create_dir_all(output_root.join("commands/deploy"))?;
    fs::create_dir_all(output_root.join("metadata"))?;
    for (wire, relative_path) in deploy_messages.iter().zip(&manifest.commands.deploy) {
        fs::write(output_root.join(relative_path), wire)?;
    }
    for (relative_path, wire) in [
        (&manifest.commands.node_reset, &lifecycle.node_reset),
        (&manifest.commands.set_tick_len, &lifecycle.set_tick_len),
        (
            &manifest.commands.inference_reset,
            &lifecycle.inference_reset,
        ),
        (
            &manifest.commands.inference_write,
            &lifecycle.inference_write,
        ),
        (&manifest.commands.spike_template, &spike_template),
        (&manifest.commands.release_write, &lifecycle.release_write),
        (&manifest.commands.destroy, &lifecycle.destroy),
    ] {
        fs::write(output_root.join(relative_path), wire)?;
    }
    if let (Some(relative_path), Some(wire)) =
        (&manifest.commands.inference_read, &lifecycle.inference_read)
    {
        fs::write(output_root.join(relative_path), wire)?;
    }
    copy_file(
        &input_neuron_path,
        &output_root.join("metadata/input-neuron.json"),
    )?;
    copy_file(
        &output_terminal_path,
        &output_root.join("metadata/output-axon-terminal.json"),
    )?;
    copy_file(
        &model_config_dir.join("neuromorphic_grid.json"),
        &output_root.join("metadata/neuromorphic-grid.json"),
    )?;
    fs::write(
        output_root.join("metadata/output-lookup.json"),
        serde_json::to_vec_pretty(&output_lookup)?,
    )?;
    fs::write(
        output_root.join("metadata/placement-binding.json"),
        serde_json::to_vec_pretty(&PlacementBinding::from_manifest(
            &manifest,
            &options.sync_target,
        ))?,
    )?;
    fs::write(
        output_root.join("metadata/route-signature.json"),
        serde_json::to_vec_pretty(&generated_deploy.route_signature)?,
    )?;
    fs::write(
        output_root.join("bundle.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;

    let bundle = Bundle::load(output_root)?;
    bundle.verify_spike_fixture()?;
    Ok(bundle)
}

pub fn import_capture_bundle(
    capture_root: &Path,
    model_config_dir: &Path,
    output_root: &Path,
    options: ImportOptions,
) -> Result<Bundle> {
    if output_root.exists() {
        return Err(invalid_input(format!(
            "bundle output already exists: {}",
            output_root.display()
        )));
    }
    let command_dir = if capture_root.join("commands").is_dir() {
        capture_root.join("commands")
    } else {
        capture_root.to_path_buf()
    };
    let mut command_files = fs::read_dir(&command_dir)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    command_files.retain(|path| path.extension().is_some_and(|extension| extension == "bin"));
    command_files.sort();
    if command_files.is_empty() {
        return Err(invalid_input(format!(
            "capture has no command files: {}",
            command_dir.display()
        )));
    }

    let mut by_type = BTreeMap::<u32, Vec<PathBuf>>::new();
    for path in command_files {
        let wire = fs::read(&path)?;
        let message = Message::parse(&wire).map_err(|error| {
            invalid_data(format!("invalid capture {}: {error}", path.display()))
        })?;
        by_type
            .entry(message.header.cmd_type as u32)
            .or_default()
            .push(path);
    }

    let node_reset = exactly_one(&by_type, CmdType::NodeReset)?;
    let deploy = at_least_one(&by_type, CmdType::Deploy)?;
    let set_tick_len = exactly_one(&by_type, CmdType::SetTickLen)?;
    let inference_reset = first(&by_type, CmdType::Reset)?;
    let writes = at_least_one(&by_type, CmdType::Write)?;
    let inference_write = writes.first().expect("non-empty");
    let release_write = writes.last().expect("non-empty");
    let spike_template = first(&by_type, CmdType::Spk)?;
    let inference_read = first(&by_type, CmdType::Read)?;
    let destroy = exactly_one(&by_type, CmdType::Destroy)?;

    let deploy_wire = fs::read(&deploy[0])?;
    let deploy_message = Message::parse(&deploy_wire)?;
    let task_id = deploy_message
        .task_id()
        .ok_or_else(|| invalid_data("Deploy command has no task ID"))?;
    let board_node_id = deploy_message.header.board_node_id;
    let spike_wire = fs::read(spike_template)?;
    let spike_message = Message::parse(&spike_wire)?;
    let Payload::Spike(spike_body) = spike_message.payload()? else {
        return Err(invalid_data("captured Type 0 body did not parse as spike"));
    };
    let input_dma_port = infer_input_dma_port(&spike_body, options.input_dma_port)?;
    let drain_ticks = spike_body
        .ticks
        .iter()
        .rev()
        .take_while(|tick| tick.units.iter().all(|unit| unit.flits.is_empty()))
        .count();
    if drain_ticks == 0 || drain_ticks >= spike_body.ticks.len() {
        return Err(invalid_data(format!(
            "captured SPK has invalid trailing drain tick count {drain_ticks}"
        )));
    }
    let spike_request_id = spike_message
        .request_id()
        .ok_or_else(|| invalid_data("captured SPK has no request ID"))?;
    let spike_reply = find_reply(capture_root, spike_request_id)?;

    let grid: NeuromorphicGrid =
        serde_json::from_slice(&fs::read(model_config_dir.join("neuromorphic_grid.json"))?)?;
    if grid.DimensionX <= 0 || grid.DimensionY <= 0 {
        return Err(invalid_data(
            "neuromorphic grid dimensions must be positive",
        ));
    }

    fs::create_dir_all(output_root.join("commands/deploy"))?;
    fs::create_dir_all(output_root.join("metadata"))?;
    copy_file(node_reset, &output_root.join("commands/node-reset.bin"))?;
    let mut deploy_paths = Vec::new();
    for (index, source) in deploy.iter().enumerate() {
        let relative = format!("commands/deploy/{index:03}.bin");
        copy_file(source, &output_root.join(&relative))?;
        deploy_paths.push(relative);
    }
    copy_file(set_tick_len, &output_root.join("commands/set-tick-len.bin"))?;
    copy_file(
        inference_reset,
        &output_root.join("commands/inference-reset.bin"),
    )?;
    copy_file(
        inference_write,
        &output_root.join("commands/inference-write.bin"),
    )?;
    copy_file(
        spike_template,
        &output_root.join("commands/spike-template.bin"),
    )?;
    copy_file(
        inference_read,
        &output_root.join("commands/inference-read.bin"),
    )?;
    copy_file(
        release_write,
        &output_root.join("commands/release-write.bin"),
    )?;
    copy_file(destroy, &output_root.join("commands/destroy.bin"))?;
    copy_file(
        &model_config_dir.join("input_neuron.json"),
        &output_root.join("metadata/input-neuron.json"),
    )?;
    let output_terminal_path = model_config_dir.join("output_axon_terminal.json");
    copy_file(
        &output_terminal_path,
        &output_root.join("metadata/output-axon-terminal.json"),
    )?;
    copy_file(
        &model_config_dir.join("neuromorphic_grid.json"),
        &output_root.join("metadata/neuromorphic-grid.json"),
    )?;
    let terminals = load_output_terminals(&output_terminal_path)?;
    let output_lookup =
        build_observed_output_lookup(&terminals, &fs::read(spike_reply)?, spike_body.ticks.len())?;
    fs::write(
        output_root.join("metadata/output-lookup.json"),
        serde_json::to_vec_pretty(&output_lookup)?,
    )?;

    let manifest = BundleManifest {
        format_version: BUNDLE_FORMAT_VERSION,
        name: options.name,
        task_id,
        board_node_id,
        offset: options.offset,
        region_min: options.offset,
        region_max: [
            options.offset[0] + grid.DimensionX - 1,
            options.offset[1] + grid.DimensionY - 1,
        ],
        input_edge: options.input_edge,
        input_source_coordinate: options.input_source_coordinate,
        input_dma_port,
        tick_count: spike_body.ticks.len(),
        drain_ticks,
        control_input_id: options.control_input_id,
        default_spike_type: options.default_spike_type,
        input_map: "metadata/input-neuron.json".to_string(),
        output_lookup: "metadata/output-lookup.json".to_string(),
        core_footprint: Some("metadata/neuromorphic-grid.json".to_string()),
        verification: VerificationSample {
            input_id: options.verification_input_id,
            data_ticks: spike_body.ticks.len() - drain_ticks,
        },
        commands: BundleCommands {
            node_reset: "commands/node-reset.bin".to_string(),
            deploy: deploy_paths,
            set_tick_len: "commands/set-tick-len.bin".to_string(),
            inference_reset: "commands/inference-reset.bin".to_string(),
            inference_write: "commands/inference-write.bin".to_string(),
            spike_template: "commands/spike-template.bin".to_string(),
            inference_read: Some("commands/inference-read.bin".to_string()),
            release_write: "commands/release-write.bin".to_string(),
            destroy: "commands/destroy.bin".to_string(),
        },
    };
    fs::write(
        output_root.join("bundle.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    let bundle = Bundle::load(output_root)?;
    bundle.verify_spike_fixture()?;
    Ok(bundle)
}

fn find_reply(capture_root: &Path, request_id: u64) -> Result<PathBuf> {
    let candidates = [
        capture_root.join("data-replies"),
        capture_root.join("data"),
        capture_root.to_path_buf(),
    ];
    for directory in candidates {
        if !directory.is_dir() {
            continue;
        }
        let mut matches = Vec::new();
        for entry in fs::read_dir(&directory)? {
            let path = entry?.path();
            if path.extension().is_none_or(|extension| extension != "bin") {
                continue;
            }
            let wire = fs::read(&path)?;
            let Ok(message) = Message::parse(&wire) else {
                continue;
            };
            if message.header.cmd_type == CmdType::NodeReply
                && message.request_id() == Some(request_id)
            {
                matches.push(path);
            }
        }
        if matches.len() == 1 {
            return Ok(matches.remove(0));
        }
        if matches.len() > 1 {
            return Err(invalid_data(format!(
                "capture has multiple replies for request 0x{request_id:016x}"
            )));
        }
    }
    Err(invalid_data(format!(
        "capture has no NodeReply for SPK request 0x{request_id:016x}"
    )))
}

fn infer_input_dma_port(spike_body: &SpikeBody, requested: Option<u32>) -> Result<u32> {
    let mut ports = spike_body
        .ticks
        .iter()
        .flat_map(|tick| tick.units.iter().map(|unit| unit.dma_port))
        .collect::<Vec<_>>();
    ports.sort_unstable();
    ports.dedup();
    if let Some(requested) = requested {
        if !ports.contains(&requested) {
            return Err(invalid_data(format!(
                "requested input DMA port {requested} is absent from captured SPK ports {ports:?}"
            )));
        }
        return Ok(requested);
    }
    if ports.len() != 1 {
        return Err(invalid_data(format!(
            "cannot infer one input DMA port from {ports:?}"
        )));
    }
    Ok(ports[0])
}

fn copy_file(source: &Path, destination: &Path) -> Result<()> {
    fs::copy(source, destination)?;
    Ok(())
}

fn exactly_one(by_type: &BTreeMap<u32, Vec<PathBuf>>, cmd_type: CmdType) -> Result<&Path> {
    let values = by_type
        .get(&(cmd_type as u32))
        .map(Vec::as_slice)
        .unwrap_or_default();
    if values.len() != 1 {
        return Err(invalid_data(format!(
            "capture requires exactly one {cmd_type:?}, found {}",
            values.len()
        )));
    }
    Ok(&values[0])
}

fn at_least_one(by_type: &BTreeMap<u32, Vec<PathBuf>>, cmd_type: CmdType) -> Result<&[PathBuf]> {
    let values = by_type
        .get(&(cmd_type as u32))
        .map(Vec::as_slice)
        .unwrap_or_default();
    if values.is_empty() {
        return Err(invalid_data(format!(
            "capture has no {cmd_type:?} commands"
        )));
    }
    Ok(values)
}

fn first(by_type: &BTreeMap<u32, Vec<PathBuf>>, cmd_type: CmdType) -> Result<&Path> {
    at_least_one(by_type, cmd_type).map(|values| values[0].as_path())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::model_core_input_header;
    use darwin_node::flit::InputFlitPackageType;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn test_root(name: &str) -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "darwin-cluster-{name}-{}-{nonce}",
            std::process::id()
        ))
    }

    #[test]
    fn generates_the_official_controlled_spike_layout() {
        let root = test_root("spike");
        fs::create_dir_all(root.join("metadata")).unwrap();
        fs::write(
            root.join("metadata/input-neuron.json"),
            r#"{"0":[0,0,[[0,1,1]]],"1024":[0,0,[[12,0,1]]]}"#,
        )
        .unwrap();
        let input_map = InputMap::load(&root.join("metadata/input-neuron.json")).unwrap();
        let manifest = BundleManifest {
            format_version: BUNDLE_FORMAT_VERSION,
            name: "fixture".to_string(),
            task_id: 1,
            board_node_id: 0,
            offset: [4, 1],
            region_min: [4, 1],
            region_max: [16, 9],
            input_edge: InputEdge::Top,
            input_source_coordinate: 0,
            input_dma_port: 2,
            tick_count: 10,
            drain_ticks: 2,
            control_input_id: Some(1024),
            default_spike_type: 0,
            input_map: "metadata/input-neuron.json".to_string(),
            output_lookup: "metadata/output-lookup.json".to_string(),
            core_footprint: None,
            verification: VerificationSample {
                input_id: 0,
                data_ticks: 8,
            },
            commands: BundleCommands {
                node_reset: String::new(),
                deploy: vec![],
                set_tick_len: String::new(),
                inference_reset: String::new(),
                inference_write: String::new(),
                spike_template: String::new(),
                inference_read: None,
                release_write: String::new(),
                destroy: String::new(),
            },
        };
        let bundle = Bundle {
            root: root.clone(),
            manifest,
            input_map,
            output_map: OutputMap::empty(),
        };
        let wire = bundle
            .generate_spike_message(&vec![vec![0]; 8], 0x0004_0000_0000_0003)
            .unwrap();
        let message = Message::parse(&wire).unwrap();
        let Payload::Spike(spike) = message.payload().unwrap() else {
            panic!("expected spike payload");
        };

        assert_eq!(wire.len(), 356);
        assert_eq!(spike.ticks.len(), 10);
        assert_eq!(
            spike.ticks[0].units[0].flits,
            [0x8820_0204, 0x4000_8000, 0xa000_0002, 0x4000_8000]
        );
        assert_eq!(spike.ticks[1].units[0].flits, [0x8820_0204, 0x4000_8000]);
        assert!(spike.ticks[8].units[0].flits.is_empty());
        assert!(spike.ticks[9].units[0].flits.is_empty());

        let exact_wire = bundle
            .generate_spike_message_exact(&[vec![0], Vec::new(), vec![0]], 0x0004_0000_0000_0004)
            .unwrap();
        let exact_message = Message::parse(&exact_wire).unwrap();
        let Payload::Spike(exact_spike) = exact_message.payload().unwrap() else {
            panic!("expected spike payload");
        };
        assert_eq!(exact_spike.ticks.len(), 3);
        assert_eq!(
            exact_spike.ticks[0].units[0].flits,
            [0x8820_0204, 0x4000_8000, 0xa000_0002, 0x4000_8000]
        );
        assert!(exact_spike.ticks[1].units[0].flits.is_empty());
        assert_eq!(
            exact_spike.ticks[2].units[0].flits,
            [0x8820_0204, 0x4000_8000]
        );
        assert!(bundle
            .generate_spike_message_exact(&[], 0x0004_0000_0000_0005)
            .is_err());

        fs::write(
            root.join("metadata/dvs-input.json"),
            r#"{"53":[0,53,[[5,2,7],[3,2,7],[4,2,7],[2,2,7],[7,2,7],[9,2,7],[8,2,7],[6,2,7]]]}"#,
        )
        .unwrap();
        let mut bottom_manifest = bundle.manifest.clone();
        bottom_manifest.offset = [0, 11];
        bottom_manifest.region_min = [0, 11];
        bottom_manifest.region_max = [13, 23];
        bottom_manifest.input_edge = InputEdge::Bottom;
        bottom_manifest.input_source_coordinate = 24;
        bottom_manifest.input_dma_port = 3;
        bottom_manifest.control_input_id = None;
        let bottom_bundle = Bundle {
            root: root.clone(),
            manifest: bottom_manifest,
            input_map: InputMap::load(&root.join("metadata/dvs-input.json")).unwrap(),
            output_map: OutputMap::empty(),
        };
        let bottom_wire = bottom_bundle
            .generate_spike_message_exact(&[vec![53]], 0x0008_0000_0000_0003)
            .unwrap();
        let Payload::Spike(bottom_spike) = Message::parse(&bottom_wire).unwrap().payload().unwrap()
        else {
            panic!("expected spike payload");
        };
        assert_eq!(
            bottom_spike.ticks[0].units[0].flits,
            [
                0x9210_3416,
                0x4003_81a8,
                0x9010_3416,
                0x4003_81a8,
                0x8e10_3416,
                0x4003_81a8,
                0x8c10_3416,
                0x4003_81a8,
                0x8a10_3416,
                0x4003_81a8,
                0x8810_3416,
                0x4003_81a8,
                0x8610_3416,
                0x4003_81a8,
                0x8410_3416,
                0x4003_81a8,
            ]
        );

        let mut relay_unknown = bottom_bundle.manifest.clone();
        relay_unknown.offset = [4, 1];
        relay_unknown.region_min = [4, 1];
        relay_unknown.region_max = [23, 9];
        relay_unknown.input_edge = InputEdge::Left;
        relay_unknown.input_source_coordinate = 3;
        assert!(model_core_input_header(
            &relay_unknown,
            Coordinate::new(14, 0),
            InputFlitPackageType::Spike,
        )
        .is_ok());
        let relay_error = model_core_input_header(
            &relay_unknown,
            Coordinate::new(19, 0),
            InputFlitPackageType::Spike,
        )
        .unwrap_err();
        assert!(relay_error.to_string().contains("source_distance_x"));
        assert!(relay_error.to_string().contains("exceeds 15"));
        fs::remove_dir_all(root).unwrap();
    }
}
