use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use darwin_node::deployment_identity::{content_digest, ContentDigestBuilder};
use darwin_node::dpk_config::{
    expand_config_block, parse_hardware_config, ConfigBlock, HardwareConfig, MemoryWrite,
};
use darwin_node::flit::{
    gen_input_flit_header, gen_write_input_flits, Coordinate, InputFlitPackageType,
};
use darwin_node::protocol::{
    encode_message, CmdType, CommonBody, DeployBody, DmaUnit, NodeSyncTarget,
};
use serde::{Deserialize, Serialize};

use crate::allocation::{DARWIN3_GRID_HEIGHT, DARWIN3_GRID_WIDTH};
use crate::bundle::{BundleManifest, InputEdge};
use crate::output::{OutputRoute, OutputTerminal};
use crate::{invalid_data, Result};

const WRITE_PACKAGE_FLITS: usize = 4;
const WRITE_TRAILER_BIT: u32 = 1 << 30;
const DEPLOY_STORAGE_AREA_ORDER: [u8; 10] = [0, 8, 7, 1, 2, 3, 4, 5, 6, 11];
const AREA_2_UPPER_CLEAR_START: u32 = 20_480;
const AREA_2_UPPER_CLEAR_ITEMS: usize = 4_096;
const CORES_PER_DEPLOY_PART: usize = 64;
const CORE_TASK_ENABLE_ADDRESS: u32 = 21;
const AXON_DENDRITE_MASK: u32 = 0x7fff;
const AXON_COORD_MASK: u32 = 0x1f;
const AXON_Y_SHIFT: u32 = 15;
const AXON_X_SHIFT: u32 = 20;
pub const MODEL_DEPLOY_IMAGE_FORMAT_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecodedWrite {
    pub header: u32,
    pub address: u32,
    pub value: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WriteRun {
    pub header: u32,
    pub package_offset: usize,
    pub package_count: usize,
    pub first_address: u32,
    pub last_address: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AddressSegment {
    pub package_offset: usize,
    pub package_count: usize,
    pub first_address: u32,
    pub last_address: u32,
    pub first_value: u64,
    pub last_value: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConfigWriteSpan {
    pub storage_area: u8,
    pub block_id: i32,
    pub write_offset: usize,
    pub write_count: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExpandedCoreConfig {
    pub writes: Vec<MemoryWrite>,
    pub spans: Vec<ConfigWriteSpan>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GeneratedDeployPart {
    pub logical_cores: Vec<[i32; 2]>,
    pub enable_flits: Vec<u32>,
    pub disable_flits: Vec<u32>,
    pub flits: Vec<u32>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GeneratedModelDeploy {
    pub parts: Vec<GeneratedDeployPart>,
    pub output_routes: Vec<OutputRoute>,
    pub route_signature: RouteSignature,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PlacementBinding {
    pub offset: [i32; 2],
    pub region_min: [i32; 2],
    pub region_max: [i32; 2],
    pub input_edge: InputEdge,
    pub input_source_coordinate: i32,
    pub input_dma_port: u32,
    pub sync_ip_addr: u32,
    pub sync_port: u32,
    pub sync_board_id: u16,
    pub sync_node_id: u16,
    pub sync_dma_ports: [u8; 8],
}

impl PlacementBinding {
    pub fn from_manifest(manifest: &BundleManifest, sync_target: &NodeSyncTarget) -> Self {
        Self {
            offset: manifest.offset,
            region_min: manifest.region_min,
            region_max: manifest.region_max,
            input_edge: manifest.input_edge,
            input_source_coordinate: manifest.input_source_coordinate,
            input_dma_port: manifest.input_dma_port,
            sync_ip_addr: sync_target.sync_ip_addr,
            sync_port: sync_target.sync_port,
            sync_board_id: sync_target.board_id,
            sync_node_id: sync_target.node_id,
            sync_dma_ports: sync_target.dma_port,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RouteSignature {
    pub hot_flit_digest: String,
    pub header_digest: String,
    pub payload_digest: String,
    pub output_patch_digest: String,
    pub part_boundary_digest: String,
    pub write_packages: usize,
}

impl RouteSignature {
    pub fn validate(&self) -> Result<()> {
        for (name, digest) in [
            ("hot_flit_digest", &self.hot_flit_digest),
            ("header_digest", &self.header_digest),
            ("payload_digest", &self.payload_digest),
            ("output_patch_digest", &self.output_patch_digest),
            ("part_boundary_digest", &self.part_boundary_digest),
        ] {
            if digest.len() != 64
                || !digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            {
                return Err(invalid_data(format!(
                    "route signature {name} is not a lowercase SHA-256 digest"
                )));
            }
        }
        if self.write_packages == 0 {
            return Err(invalid_data("route signature contains no write packages"));
        }
        Ok(())
    }

    pub fn shares_hot_flits_with(&self, other: &Self) -> bool {
        self.hot_flit_digest == other.hot_flit_digest
            && self.part_boundary_digest == other.part_boundary_digest
    }

    pub fn shares_write_payload_with(&self, other: &Self) -> bool {
        self.payload_digest == other.payload_digest
            && self.output_patch_digest == other.output_patch_digest
            && self.part_boundary_digest == other.part_boundary_digest
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ModelDeployImageStats {
    pub core_count: usize,
    pub block_references: usize,
    pub unique_blocks: usize,
    pub referenced_payload_bytes: usize,
    pub unique_payload_bytes: usize,
}

impl ModelDeployImageStats {
    pub fn deduplicated_payload_bytes(self) -> usize {
        self.referenced_payload_bytes
            .saturating_sub(self.unique_payload_bytes)
    }
}

#[derive(Clone, Debug)]
struct InternedHardwareConfig {
    blocks: Vec<Arc<ConfigBlock>>,
}

/// Placement-independent, parsed DPK model data. Config blocks with identical
/// structure and payload share one allocation across every logical core.
#[derive(Clone, Debug)]
pub struct ModelDeployImage {
    dimensions: [i32; 2],
    configs: BTreeMap<(i32, i32), InternedHardwareConfig>,
    stats: ModelDeployImageStats,
}

#[derive(Debug, Deserialize, Serialize)]
struct StoredModelDeployImage {
    format_version: u32,
    dimensions: [i32; 2],
    blocks: BTreeMap<String, ConfigBlock>,
    cores: Vec<StoredCoreImage>,
}

#[derive(Debug, Deserialize, Serialize)]
struct StoredCoreImage {
    coordinate: [i32; 2],
    block_keys: Vec<String>,
}

impl ModelDeployImage {
    pub fn load(model_config_dir: &Path) -> Result<Self> {
        let grid: NeuromorphicGrid =
            serde_json::from_slice(&fs::read(model_config_dir.join("neuromorphic_grid.json"))?)?;
        if grid.DimensionX <= 0 || grid.DimensionY <= 0 {
            return Err(invalid_data(
                "neuromorphic grid dimensions must be positive",
            ));
        }

        let mut configs = BTreeMap::new();
        let mut block_store = BTreeMap::<[u8; 32], Arc<ConfigBlock>>::new();
        let mut block_references = 0_usize;
        let mut referenced_payload_bytes = 0_usize;
        for entry in fs::read_dir(model_config_dir)? {
            let path = entry?.path();
            let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let Some(coordinate) = parse_hardware_file_coordinate(file_name)? else {
                continue;
            };
            if coordinate.x < 0
                || coordinate.y < 0
                || coordinate.x >= grid.DimensionX
                || coordinate.y >= grid.DimensionY
            {
                return Err(invalid_data(format!(
                    "hardware config {file_name} lies outside {}x{} grid",
                    grid.DimensionX, grid.DimensionY
                )));
            }
            let config = parse_hardware_config(&fs::read(&path)?)?;
            block_references = block_references
                .checked_add(config.blocks.len())
                .ok_or_else(|| invalid_data("model block reference count overflows usize"))?;
            referenced_payload_bytes = referenced_payload_bytes
                .checked_add(config.stored_payload_bytes())
                .ok_or_else(|| invalid_data("model block payload bytes overflow usize"))?;
            let blocks = config
                .blocks
                .into_iter()
                .map(|block| {
                    let key = config_block_key(&block);
                    Arc::clone(block_store.entry(key).or_insert_with(|| Arc::new(block)))
                })
                .collect();
            if configs
                .insert(
                    (coordinate.x, coordinate.y),
                    InternedHardwareConfig { blocks },
                )
                .is_some()
            {
                return Err(invalid_data(format!(
                    "duplicate hardware config coordinate {},{}",
                    coordinate.x, coordinate.y
                )));
            }
        }
        if configs.is_empty() {
            return Err(invalid_data("model has no hardware-*.bin files"));
        }
        let unique_payload_bytes = block_store.values().try_fold(0_usize, |total, block| {
            total
                .checked_add(block.data.len())
                .ok_or_else(|| invalid_data("unique model block payload bytes overflow usize"))
        })?;
        Ok(Self {
            dimensions: [grid.DimensionX, grid.DimensionY],
            stats: ModelDeployImageStats {
                core_count: configs.len(),
                block_references,
                unique_blocks: block_store.len(),
                referenced_payload_bytes,
                unique_payload_bytes,
            },
            configs,
        })
    }

    pub fn dimensions(&self) -> [i32; 2] {
        self.dimensions
    }

    pub fn stats(&self) -> ModelDeployImageStats {
        self.stats
    }

    pub fn load_compact(path: &Path) -> Result<Self> {
        let stored: StoredModelDeployImage = serde_json::from_slice(&fs::read(path)?)?;
        if stored.format_version != MODEL_DEPLOY_IMAGE_FORMAT_VERSION {
            return Err(invalid_data(format!(
                "unsupported model image format {}, expected {MODEL_DEPLOY_IMAGE_FORMAT_VERSION}",
                stored.format_version
            )));
        }
        if stored.dimensions[0] <= 0 || stored.dimensions[1] <= 0 {
            return Err(invalid_data(
                "stored model image dimensions must be positive",
            ));
        }

        let mut block_store = BTreeMap::<String, Arc<ConfigBlock>>::new();
        for (key, block) in stored.blocks {
            let expected = digest_hex(&config_block_key(&block));
            if key != expected {
                return Err(invalid_data(format!(
                    "stored core block key {key} does not match content key {expected}"
                )));
            }
            if block_store.insert(key.clone(), Arc::new(block)).is_some() {
                return Err(invalid_data(format!(
                    "stored model image repeats core block key {key}"
                )));
            }
        }

        let mut configs = BTreeMap::new();
        let mut block_references = 0_usize;
        let mut referenced_payload_bytes = 0_usize;
        for core in stored.cores {
            let [x, y] = core.coordinate;
            if x < 0 || y < 0 || x >= stored.dimensions[0] || y >= stored.dimensions[1] {
                return Err(invalid_data(format!(
                    "stored core {x},{y} lies outside {}x{} model image",
                    stored.dimensions[0], stored.dimensions[1]
                )));
            }
            let blocks = core
                .block_keys
                .iter()
                .map(|key| {
                    block_store.get(key).map(Arc::clone).ok_or_else(|| {
                        invalid_data(format!(
                            "stored core {x},{y} references missing block {key}"
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            block_references = block_references
                .checked_add(blocks.len())
                .ok_or_else(|| invalid_data("stored block reference count overflows usize"))?;
            referenced_payload_bytes = referenced_payload_bytes
                .checked_add(blocks.iter().map(|block| block.data.len()).sum::<usize>())
                .ok_or_else(|| invalid_data("stored block payload bytes overflow usize"))?;
            if configs
                .insert((x, y), InternedHardwareConfig { blocks })
                .is_some()
            {
                return Err(invalid_data(format!(
                    "stored model image repeats core coordinate {x},{y}"
                )));
            }
        }
        if configs.is_empty() {
            return Err(invalid_data("stored model image has no cores"));
        }
        let unique_payload_bytes = block_store.values().try_fold(0_usize, |total, block| {
            total
                .checked_add(block.data.len())
                .ok_or_else(|| invalid_data("stored unique block bytes overflow usize"))
        })?;
        Ok(Self {
            dimensions: stored.dimensions,
            stats: ModelDeployImageStats {
                core_count: configs.len(),
                block_references,
                unique_blocks: block_store.len(),
                referenced_payload_bytes,
                unique_payload_bytes,
            },
            configs,
        })
    }

    pub fn save_compact(&self, path: &Path) -> Result<()> {
        let mut blocks = BTreeMap::new();
        let mut cores = Vec::with_capacity(self.configs.len());
        for ((x, y), config) in &self.configs {
            let block_keys = config
                .blocks
                .iter()
                .map(|block| {
                    let key = digest_hex(&config_block_key(block));
                    blocks
                        .entry(key.clone())
                        .or_insert_with(|| block.as_ref().clone());
                    key
                })
                .collect();
            cores.push(StoredCoreImage {
                coordinate: [*x, *y],
                block_keys,
            });
        }
        let stored = StoredModelDeployImage {
            format_version: MODEL_DEPLOY_IMAGE_FORMAT_VERSION,
            dimensions: self.dimensions,
            blocks,
            cores,
        };
        fs::write(path, serde_json::to_vec(&stored)?)?;
        Ok(())
    }
}

fn config_block_key(block: &ConfigBlock) -> [u8; 32] {
    let mut bytes = Vec::with_capacity(22 + block.data.len());
    bytes.push(block.storage_area);
    bytes.extend_from_slice(&block.block_id.to_le_bytes());
    bytes.push(block.word_equal);
    bytes.extend_from_slice(&block.address.to_le_bytes());
    bytes.extend_from_slice(&block.config_length.to_le_bytes());
    bytes.extend_from_slice(&(block.data.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&block.data);
    content_digest(b"darwin-core-config-block-v1", &bytes)
}

fn digest_hex(digest: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(64);
    for byte in digest {
        output.push(HEX[usize::from(byte >> 4)] as char);
        output.push(HEX[usize::from(byte & 0x0f)] as char);
    }
    output
}

#[derive(Deserialize)]
#[allow(non_snake_case)]
struct NeuromorphicGrid {
    DimensionX: i32,
    DimensionY: i32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct OutputEgress {
    axon_target: Coordinate,
    emission_source: Coordinate,
    off_chip: Coordinate,
}

pub fn decode_write_packages(flits: &[u32]) -> Result<Vec<DecodedWrite>> {
    if !flits.len().is_multiple_of(WRITE_PACKAGE_FLITS) {
        return Err(invalid_data(format!(
            "deploy flit count {} is not divisible by {WRITE_PACKAGE_FLITS}",
            flits.len()
        )));
    }

    flits
        .chunks_exact(WRITE_PACKAGE_FLITS)
        .enumerate()
        .map(|(index, package)| {
            if package[1] & 0x7 != 0 || package[2] & 0x7 != 0 || package[3] & 0x7 != 0 {
                return Err(invalid_data(format!(
                    "deploy write package {index} has non-zero alignment bits"
                )));
            }
            if package[3] & WRITE_TRAILER_BIT == 0 {
                return Err(invalid_data(format!(
                    "deploy write package {index} has no final-flit marker"
                )));
            }
            let address = package[1] >> 3;
            if address > 0x1ffff {
                return Err(invalid_data(format!(
                    "deploy write package {index} address {address} exceeds 17 bits"
                )));
            }
            let value_high = u64::from(package[2] >> 3);
            let value_low = u64::from((package[3] >> 3) & 0x00ff_ffff);
            Ok(DecodedWrite {
                header: package[0],
                address,
                value: (value_high << 24) | value_low,
            })
        })
        .collect()
}

pub fn summarize_write_runs(writes: &[DecodedWrite]) -> Vec<WriteRun> {
    let mut runs = Vec::new();
    let Some(first) = writes.first() else {
        return runs;
    };
    let mut run = WriteRun {
        header: first.header,
        package_offset: 0,
        package_count: 0,
        first_address: first.address,
        last_address: first.address,
    };

    for (index, write) in writes.iter().enumerate() {
        if write.header != run.header {
            runs.push(run);
            run = WriteRun {
                header: write.header,
                package_offset: index,
                package_count: 0,
                first_address: write.address,
                last_address: write.address,
            };
        }
        run.package_count += 1;
        run.last_address = write.address;
    }
    runs.push(run);
    runs
}

pub fn summarize_address_segments(writes: &[DecodedWrite]) -> Vec<AddressSegment> {
    let mut segments = Vec::new();
    let Some(first) = writes.first() else {
        return segments;
    };
    let mut segment = AddressSegment {
        package_offset: 0,
        package_count: 1,
        first_address: first.address,
        last_address: first.address,
        first_value: first.value,
        last_value: first.value,
    };
    let mut direction = None;

    for (index, pair) in writes.windows(2).enumerate() {
        let step = i64::from(pair[1].address) - i64::from(pair[0].address);
        let continues = matches!(step, -1 | 1) && direction.is_none_or(|value| value == step);
        if continues {
            direction = Some(step);
            segment.package_count += 1;
            segment.last_address = pair[1].address;
            segment.last_value = pair[1].value;
        } else {
            segments.push(segment);
            segment = AddressSegment {
                package_offset: index + 1,
                package_count: 1,
                first_address: pair[1].address,
                last_address: pair[1].address,
                first_value: pair[1].value,
                last_value: pair[1].value,
            };
            direction = None;
        }
    }
    segments.push(segment);
    segments
}

/// Reproduce the storage-area order used by the official Cluster writer.
///
/// `append_area_2_upper_clear` models the 4096 zero writes observed after all
/// DPK blocks in the controlled single-board capture.
pub fn expand_core_config(
    config: &HardwareConfig,
    append_area_2_upper_clear: bool,
) -> Result<ExpandedCoreConfig> {
    expand_core_blocks(config.blocks.iter(), append_area_2_upper_clear)
}

fn expand_core_blocks<'a>(
    blocks: impl IntoIterator<Item = &'a ConfigBlock>,
    append_area_2_upper_clear: bool,
) -> Result<ExpandedCoreConfig> {
    let blocks = blocks.into_iter().collect::<Vec<_>>();
    let mut writes = Vec::new();
    let mut spans = Vec::new();
    for storage_area in DEPLOY_STORAGE_AREA_ORDER {
        for block in blocks
            .iter()
            .copied()
            .filter(|block| block.storage_area == storage_area)
        {
            let expanded = expand_config_block(block)?;
            spans.push(ConfigWriteSpan {
                storage_area,
                block_id: block.block_id,
                write_offset: writes.len(),
                write_count: expanded.len(),
            });
            writes.extend(expanded);
        }
    }

    if append_area_2_upper_clear {
        spans.push(ConfigWriteSpan {
            storage_area: 2,
            block_id: 1,
            write_offset: writes.len(),
            write_count: AREA_2_UPPER_CLEAR_ITEMS,
        });
        writes.extend((0..AREA_2_UPPER_CLEAR_ITEMS).map(|index| MemoryWrite {
            address: AREA_2_UPPER_CLEAR_START + index as u32,
            value: 0,
        }));
    }

    let supported_blocks = blocks
        .iter()
        .filter(|block| DEPLOY_STORAGE_AREA_ORDER.contains(&block.storage_area))
        .count();
    if supported_blocks != blocks.len() {
        return Err(invalid_data(
            "hardware config contains an unordered storage area",
        ));
    }
    Ok(ExpandedCoreConfig { writes, spans })
}

pub fn relocate_axon_item(
    value: u32,
    relative_x: i32,
    relative_y: i32,
    dendrite_index: u16,
) -> Result<u32> {
    if dendrite_index > AXON_DENDRITE_MASK as u16 {
        return Err(invalid_data(format!(
            "output dendrite index {dendrite_index} exceeds 15 bits"
        )));
    }
    let encoded_x = encode_relative_coordinate(relative_x)?;
    let encoded_y = encode_relative_coordinate(relative_y)?;
    let field_mask =
        AXON_DENDRITE_MASK | (AXON_COORD_MASK << AXON_Y_SHIFT) | (AXON_COORD_MASK << AXON_X_SHIFT);
    Ok((value & !field_mask)
        | u32::from(dendrite_index)
        | (encoded_y << AXON_Y_SHIFT)
        | (encoded_x << AXON_X_SHIFT))
}

fn encode_relative_coordinate(value: i32) -> Result<u32> {
    let magnitude = value.unsigned_abs();
    if magnitude > 15 {
        return Err(invalid_data(format!(
            "relative axon coordinate {value} exceeds sign-magnitude range -15..=15"
        )));
    }
    Ok(magnitude | (u32::from(value < 0) << 4))
}

pub fn generate_model_deploy_parts(
    model_config_dir: &Path,
    manifest: &BundleManifest,
    output_terminals: &[OutputTerminal],
) -> Result<Vec<GeneratedDeployPart>> {
    Ok(generate_model_deploy(model_config_dir, manifest, output_terminals)?.parts)
}

pub fn generate_model_deploy(
    model_config_dir: &Path,
    manifest: &BundleManifest,
    output_terminals: &[OutputTerminal],
) -> Result<GeneratedModelDeploy> {
    let image = ModelDeployImage::load(model_config_dir)?;
    generate_model_deploy_from_image(&image, manifest, output_terminals)
}

pub fn generate_model_deploy_from_image(
    image: &ModelDeployImage,
    manifest: &BundleManifest,
    output_terminals: &[OutputTerminal],
) -> Result<GeneratedModelDeploy> {
    let mut terminals_by_core = BTreeMap::<(i32, i32), Vec<&OutputTerminal>>::new();
    for terminal in output_terminals {
        terminals_by_core
            .entry((terminal.logical_x, terminal.logical_y))
            .or_default()
            .push(terminal);
    }
    for coordinate in terminals_by_core.keys() {
        if !image.configs.contains_key(coordinate) {
            return Err(invalid_data(format!(
                "output terminal references missing core {},{}",
                coordinate.0, coordinate.1
            )));
        }
    }

    let region_min = Coordinate::new(manifest.region_min[0], manifest.region_min[1]);
    let region_max = Coordinate::new(manifest.region_max[0], manifest.region_max[1]);
    let mut generated_cores = Vec::with_capacity(image.configs.len());
    let mut output_routes = Vec::with_capacity(output_terminals.len());
    let mut next_output_dendrite = BTreeMap::<i32, u16>::new();
    for ((logical_x, logical_y), config) in &image.configs {
        let mut expanded = expand_core_blocks(config.blocks.iter().map(Arc::as_ref), true)?;
        let logical = Coordinate::new(*logical_x, *logical_y);
        let physical = physical_core_coordinate(manifest, logical)?;
        if let Some(terminals) = terminals_by_core.get(&(*logical_x, *logical_y)) {
            for terminal in terminals {
                let lane = output_lane(manifest.input_edge, physical);
                let dendrite_index = next_output_dendrite.entry(lane).or_default();
                let assigned_dendrite = *dendrite_index;
                *dendrite_index = dendrite_index.checked_add(1).ok_or_else(|| {
                    invalid_data(format!("output DMA lane {lane} has too many terminals"))
                })?;
                output_routes.push(relocate_output_terminal(
                    &mut expanded.writes,
                    terminal,
                    physical,
                    region_min,
                    region_max,
                    manifest.input_edge,
                    assigned_dendrite,
                )?);
            }
        }

        let prefix = u64::from(model_core_input_header(
            manifest,
            logical,
            InputFlitPackageType::Write,
        )?);
        let mut flits = Vec::with_capacity(expanded.writes.len() * WRITE_PACKAGE_FLITS);
        for write in expanded.writes {
            flits.extend_from_slice(&gen_write_input_flits(prefix, write.address, write.value)?);
        }
        generated_cores.push((
            [*logical_x, *logical_y],
            gen_write_input_flits(prefix, CORE_TASK_ENABLE_ADDRESS, 1)?.to_vec(),
            gen_write_input_flits(prefix, CORE_TASK_ENABLE_ADDRESS, 0)?.to_vec(),
            flits,
        ));
    }

    let parts = generated_cores
        .chunks(CORES_PER_DEPLOY_PART)
        .map(|cores| GeneratedDeployPart {
            logical_cores: cores
                .iter()
                .map(|(coordinate, _, _, _)| *coordinate)
                .collect(),
            enable_flits: cores
                .iter()
                .flat_map(|(_, flits, _, _)| flits.iter().copied())
                .collect(),
            disable_flits: cores
                .iter()
                .flat_map(|(_, _, flits, _)| flits.iter().copied())
                .collect(),
            flits: cores
                .iter()
                .flat_map(|(_, _, _, flits)| flits.iter().copied())
                .collect(),
        })
        .collect::<Vec<_>>();
    let route_signature = build_route_signature(&parts, &output_routes)?;
    Ok(GeneratedModelDeploy {
        parts,
        output_routes,
        route_signature,
    })
}

pub fn build_route_signature(
    parts: &[GeneratedDeployPart],
    output_routes: &[OutputRoute],
) -> Result<RouteSignature> {
    const FRAME_BYTES: usize = 13;
    let mut total_flits = 0_usize;
    let mut total_packages = 0_usize;
    for part in parts {
        for (_, flits) in deploy_part_phases(part) {
            if !flits.len().is_multiple_of(WRITE_PACKAGE_FLITS) {
                return Err(invalid_data(format!(
                    "route signature input has {} flits, not complete write packages",
                    flits.len()
                )));
            }
            total_flits = total_flits
                .checked_add(flits.len())
                .ok_or_else(|| invalid_data("route signature flit count overflows usize"))?;
            total_packages = total_packages
                .checked_add(flits.len() / WRITE_PACKAGE_FLITS)
                .ok_or_else(|| invalid_data("route signature package count overflows usize"))?;
        }
    }
    let frame_count = parts
        .len()
        .checked_mul(3)
        .ok_or_else(|| invalid_data("route signature frame count overflows usize"))?;
    let framed_bytes = frame_count
        .checked_mul(FRAME_BYTES)
        .ok_or_else(|| invalid_data("route signature framing overflows usize"))?;
    let hot_bytes = total_flits
        .checked_mul(4)
        .and_then(|bytes| bytes.checked_add(framed_bytes))
        .ok_or_else(|| invalid_data("route signature hot bytes overflow usize"))?;
    let header_bytes = total_packages
        .checked_mul(4)
        .and_then(|bytes| bytes.checked_add(framed_bytes))
        .ok_or_else(|| invalid_data("route signature header bytes overflow usize"))?;
    let payload_bytes = total_packages
        .checked_mul(12)
        .and_then(|bytes| bytes.checked_add(framed_bytes))
        .ok_or_else(|| invalid_data("route signature payload bytes overflow usize"))?;
    let mut hot = ContentDigestBuilder::new(b"darwin-route-hot-flits-v1", hot_bytes as u64);
    let mut headers =
        ContentDigestBuilder::new(b"darwin-route-write-headers-v1", header_bytes as u64);
    let mut payloads =
        ContentDigestBuilder::new(b"darwin-route-write-payload-v1", payload_bytes as u64);
    for (part_index, part) in parts.iter().enumerate() {
        for (phase, flits) in deploy_part_phases(part) {
            let part_index = u32::try_from(part_index)
                .map_err(|_| invalid_data("route signature part index exceeds u32"))?;
            for builder in [&mut hot, &mut headers, &mut payloads] {
                builder.update(&[phase]);
                builder.update(&part_index.to_le_bytes());
                builder.update(&(flits.len() as u64).to_le_bytes());
            }
            for package in flits.chunks_exact(WRITE_PACKAGE_FLITS) {
                for flit in package {
                    hot.update(&flit.to_le_bytes());
                }
                headers.update(&package[0].to_le_bytes());
                for flit in &package[1..] {
                    payloads.update(&flit.to_le_bytes());
                }
            }
        }
    }

    let boundary_bytes = parts.iter().try_fold(0_usize, |total, part| {
        part.logical_cores
            .len()
            .checked_mul(8)
            .and_then(|bytes| bytes.checked_add(8))
            .and_then(|bytes| total.checked_add(bytes))
            .ok_or_else(|| invalid_data("route part boundary bytes overflow usize"))
    })?;
    let mut boundaries =
        ContentDigestBuilder::new(b"darwin-route-part-boundaries-v1", boundary_bytes as u64);
    for (part_index, part) in parts.iter().enumerate() {
        let part_index = u32::try_from(part_index)
            .map_err(|_| invalid_data("route signature part index exceeds u32"))?;
        let core_count = u32::try_from(part.logical_cores.len())
            .map_err(|_| invalid_data("route signature core count exceeds u32"))?;
        boundaries.update(&part_index.to_le_bytes());
        boundaries.update(&core_count.to_le_bytes());
        for [x, y] in &part.logical_cores {
            boundaries.update(&x.to_le_bytes());
            boundaries.update(&y.to_le_bytes());
        }
    }

    const OUTPUT_ROUTE_BYTES: usize = 46;
    let output_bytes = output_routes
        .len()
        .checked_mul(OUTPUT_ROUTE_BYTES)
        .and_then(|bytes| bytes.checked_add(4))
        .ok_or_else(|| invalid_data("output route signature bytes overflow usize"))?;
    let mut outputs =
        ContentDigestBuilder::new(b"darwin-output-route-patches-v1", output_bytes as u64);
    outputs.update(&(output_routes.len() as u32).to_le_bytes());
    for route in output_routes {
        for coordinate in [route.terminal.logical_x, route.terminal.logical_y] {
            outputs.update(&coordinate.to_le_bytes());
        }
        outputs.update(&route.terminal.output_id.to_le_bytes());
        outputs.update(&route.terminal.axon_address.to_le_bytes());
        outputs.update(&route.terminal.neuron_index.to_le_bytes());
        outputs.update(&route.terminal.dendrite_index.to_le_bytes());
        outputs.update(&route.terminal.spike_type.to_le_bytes());
        for coordinate in [
            route.packet_source.x,
            route.packet_source.y,
            route.packet_target.x,
            route.packet_target.y,
        ] {
            outputs.update(&coordinate.to_le_bytes());
        }
    }

    Ok(RouteSignature {
        hot_flit_digest: digest_hex(&hot.finalize()),
        header_digest: digest_hex(&headers.finalize()),
        payload_digest: digest_hex(&payloads.finalize()),
        output_patch_digest: digest_hex(&outputs.finalize()),
        part_boundary_digest: digest_hex(&boundaries.finalize()),
        write_packages: total_packages,
    })
}

fn deploy_part_phases(part: &GeneratedDeployPart) -> [(u8, &[u32]); 3] {
    [
        (1, &part.enable_flits),
        (2, &part.disable_flits),
        (3, &part.flits),
    ]
}

pub fn build_deploy_messages(
    parts: &[GeneratedDeployPart],
    manifest: &BundleManifest,
    sync_target: &NodeSyncTarget,
) -> Result<Vec<Vec<u8>>> {
    parts
        .iter()
        .enumerate()
        .map(|(index, part)| {
            let body = DeployBody {
                task_enable_flits: CommonBody::new(vec![DmaUnit::new(
                    manifest.input_dma_port,
                    part.enable_flits.clone(),
                )]),
                task_disable_flits: CommonBody::new(vec![DmaUnit::new(
                    manifest.input_dma_port,
                    part.disable_flits.clone(),
                )]),
                task_deploy_flits: CommonBody::new(vec![DmaUnit::new(
                    manifest.input_dma_port,
                    part.flits.clone(),
                )]),
                sync_targets: vec![sync_target.clone()],
            };
            Ok(encode_message(
                CmdType::Deploy,
                &[deploy_request_id(manifest.task_id, index)?],
                0,
                manifest.board_node_id,
                &body.encode(),
            ))
        })
        .collect()
}

pub fn deploy_request_id(task_id: u32, part_index: usize) -> Result<u64> {
    if task_id == 0 || task_id > 0x1fff {
        return Err(invalid_data(format!(
            "task ID {task_id} is outside 1..=8191"
        )));
    }
    let sequence = part_index
        .checked_add(2)
        .filter(|value| *value <= 0xff)
        .ok_or_else(|| invalid_data(format!("Deploy part index {part_index} exceeds 253")))?;
    Ok((u64::from(task_id) << 50) | ((sequence as u64) << 40))
}

fn parse_hardware_file_coordinate(file_name: &str) -> Result<Option<Coordinate>> {
    let Some(stem) = file_name
        .strip_prefix("hardware-")
        .and_then(|name| name.strip_suffix(".bin"))
    else {
        return Ok(None);
    };
    let mut fields = stem.split('-');
    let x = fields
        .next()
        .ok_or_else(|| invalid_data(format!("invalid hardware file name {file_name}")))?
        .parse::<i32>()?;
    let y = fields
        .next()
        .ok_or_else(|| invalid_data(format!("invalid hardware file name {file_name}")))?
        .parse::<i32>()?;
    if fields.next().is_some() {
        return Err(invalid_data(format!(
            "invalid hardware file name {file_name}"
        )));
    }
    Ok(Some(Coordinate::new(x, y)))
}

pub fn physical_core_coordinate(
    manifest: &BundleManifest,
    logical: Coordinate,
) -> Result<Coordinate> {
    let physical = Coordinate::new(
        manifest.offset[0] + logical.x,
        manifest.offset[1] + logical.y,
    );
    let region_min = Coordinate::new(manifest.region_min[0], manifest.region_min[1]);
    let region_max = Coordinate::new(manifest.region_max[0], manifest.region_max[1]);
    if physical.x < region_min.x
        || physical.y < region_min.y
        || physical.x > region_max.x
        || physical.y > region_max.y
    {
        return Err(invalid_data(format!(
            "physical core {},{} lies outside allocated region ({},{})->({},{})",
            physical.x, physical.y, region_min.x, region_min.y, region_max.x, region_max.y
        )));
    }
    Ok(physical)
}

pub fn model_core_input_header(
    manifest: &BundleManifest,
    logical: Coordinate,
    package_type: InputFlitPackageType,
) -> Result<u32> {
    let physical = physical_core_coordinate(manifest, logical)?;
    let source = dma_source_coordinate(
        manifest.input_edge,
        manifest.input_source_coordinate,
        physical,
    );
    Ok(gen_input_flit_header(
        package_type,
        source,
        physical,
        Coordinate::new(manifest.region_min[0], manifest.region_min[1]),
        Coordinate::new(manifest.region_max[0], manifest.region_max[1]),
    )?)
}

fn relocate_output_terminal(
    writes: &mut [MemoryWrite],
    terminal: &OutputTerminal,
    physical: Coordinate,
    region_min: Coordinate,
    region_max: Coordinate,
    output_edge: InputEdge,
    dendrite_index: u16,
) -> Result<OutputRoute> {
    let address = 32_768_u64
        .checked_add(terminal.axon_address)
        .ok_or_else(|| invalid_data("output axon address overflows"))?;
    let write = writes
        .iter_mut()
        .find(|write| u64::from(write.address) == address)
        .ok_or_else(|| {
            invalid_data(format!(
                "output axon address {} is absent from core {},{}",
                terminal.axon_address, terminal.logical_x, terminal.logical_y
            ))
        })?;
    let value = u32::try_from(write.value)
        .map_err(|_| invalid_data("area 5 output axon item exceeds 32 bits"))?;
    let egress = select_output_egress(physical, region_min, region_max, output_edge);
    write.value = u64::from(relocate_axon_item(
        value,
        egress.axon_target.x - physical.x,
        egress.axon_target.y - physical.y,
        dendrite_index,
    )?);
    let mut terminal = *terminal;
    terminal.dendrite_index = dendrite_index;
    Ok(OutputRoute {
        terminal,
        packet_source: physical,
        packet_target: egress.axon_target,
    })
}

fn output_lane(edge: InputEdge, physical: Coordinate) -> i32 {
    match edge {
        InputEdge::Top | InputEdge::Bottom => physical.x,
        InputEdge::Left | InputEdge::Right => physical.y,
    }
}

fn select_output_egress(
    physical: Coordinate,
    region_min: Coordinate,
    region_max: Coordinate,
    output_edge: InputEdge,
) -> OutputEgress {
    let direction = match output_edge {
        InputEdge::Top => Coordinate::new(0, -1),
        InputEdge::Right => Coordinate::new(1, 0),
        InputEdge::Bottom => Coordinate::new(0, 1),
        InputEdge::Left => Coordinate::new(-1, 0),
    };
    let axon_target = match (direction.x, direction.y) {
        (-1, 0) => Coordinate::new(region_min.x - 1, physical.y),
        (1, 0) => Coordinate::new(region_max.x + 1, physical.y),
        (0, -1) => Coordinate::new(physical.x, region_min.y - 1),
        (0, 1) => Coordinate::new(physical.x, region_max.y + 1),
        _ => unreachable!("output edge directions are cardinal"),
    };
    let grid_max_x = i32::from(DARWIN3_GRID_WIDTH) - 1;
    let grid_max_y = i32::from(DARWIN3_GRID_HEIGHT) - 1;
    let target_is_off_chip = axon_target.x < 0
        || axon_target.y < 0
        || axon_target.x > grid_max_x
        || axon_target.y > grid_max_y;
    let edge_router = if target_is_off_chip {
        Coordinate::new(
            axon_target.x.clamp(0, grid_max_x),
            axon_target.y.clamp(0, grid_max_y),
        )
    } else {
        axon_target
    };
    let off_chip = if target_is_off_chip {
        axon_target
    } else {
        Coordinate::new(edge_router.x + direction.x, edge_router.y + direction.y)
    };
    let emission_source = if target_is_off_chip {
        physical
    } else {
        edge_router
    };
    OutputEgress {
        axon_target,
        emission_source,
        off_chip,
    }
}

fn dma_source_coordinate(edge: InputEdge, boundary: i32, target: Coordinate) -> Coordinate {
    match edge {
        InputEdge::Top | InputEdge::Bottom => Coordinate::new(target.x, boundary),
        InputEdge::Left | InputEdge::Right => Coordinate::new(boundary, target.y),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use darwin_node::dpk_config::ConfigBlock;
    use darwin_node::flit::gen_write_input_flits;

    fn model_image_fixture() -> std::path::PathBuf {
        let suffix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "darwin-model-image-{}-{suffix}",
            std::process::id()
        ));
        std::fs::create_dir(&root).unwrap();
        std::fs::write(
            root.join("neuromorphic_grid.json"),
            br#"{"DimensionX":2,"DimensionY":1}"#,
        )
        .unwrap();
        let mut hardware = 2_u32.to_le_bytes().to_vec();
        hardware.push(8);
        hardware.extend_from_slice(&0_i32.to_le_bytes());
        hardware.push(1);
        hardware.extend_from_slice(&0_i32.to_le_bytes());
        hardware.extend_from_slice(&2_i32.to_le_bytes());
        hardware.extend_from_slice(&[0x34, 0x12]);
        hardware.push(0);
        hardware.extend_from_slice(&0_i32.to_le_bytes());
        hardware.push(0);
        hardware.extend_from_slice(&0_i32.to_le_bytes());
        hardware.extend_from_slice(&4_i32.to_le_bytes());
        hardware.extend_from_slice(&[0xf0, 1, 0, 0]);
        std::fs::write(root.join("hardware-0-0.bin"), &hardware).unwrap();
        std::fs::write(root.join("hardware-1-0.bin"), &hardware).unwrap();
        root
    }

    #[test]
    fn decodes_and_groups_write_packages() {
        let first = gen_write_input_flits(0x8860_0204, 0, 0x1f0).unwrap();
        let second = gen_write_input_flits(0x8860_0204, 1, 0x20_0000).unwrap();
        let third = gen_write_input_flits(0x88e0_0204, 2048, 0x1234).unwrap();
        let flits = [first, second, third].concat();

        let writes = decode_write_packages(&flits).unwrap();
        assert_eq!(
            writes[1],
            DecodedWrite {
                header: 0x8860_0204,
                address: 1,
                value: 0x20_0000,
            }
        );
        assert_eq!(
            summarize_write_runs(&writes),
            [
                WriteRun {
                    header: 0x8860_0204,
                    package_offset: 0,
                    package_count: 2,
                    first_address: 0,
                    last_address: 1,
                },
                WriteRun {
                    header: 0x88e0_0204,
                    package_offset: 2,
                    package_count: 1,
                    first_address: 2048,
                    last_address: 2048,
                },
            ]
        );
        assert_eq!(summarize_address_segments(&writes).len(), 2);
    }

    #[test]
    fn expands_blocks_in_cluster_order_and_appends_upper_area_2_clear() {
        let config = HardwareConfig {
            blocks: vec![
                ConfigBlock {
                    storage_area: 8,
                    block_id: 0,
                    word_equal: 1,
                    address: 0,
                    config_length: 1,
                    data: vec![0x34, 0x12],
                },
                ConfigBlock {
                    storage_area: 0,
                    block_id: 0,
                    word_equal: 0,
                    address: 0,
                    config_length: 4,
                    data: vec![0xf0, 1, 0, 0],
                },
            ],
        };

        let expanded = expand_core_config(&config, true).unwrap();

        assert_eq!(expanded.writes.len(), 4_098);
        assert_eq!(expanded.writes[0].address, 0);
        assert_eq!(expanded.writes[1].address, 2_048);
        assert_eq!(expanded.writes[2].address, 20_480);
        assert_eq!(expanded.writes.last().unwrap().address, 24_575);
    }

    #[test]
    fn model_image_interns_blocks_and_round_trips_compact_object_store() {
        let root = model_image_fixture();
        let image = ModelDeployImage::load(&root).unwrap();
        assert_eq!(
            image.stats(),
            ModelDeployImageStats {
                core_count: 2,
                block_references: 4,
                unique_blocks: 2,
                referenced_payload_bytes: 12,
                unique_payload_bytes: 6,
            }
        );
        assert!(Arc::ptr_eq(
            &image.configs[&(0, 0)].blocks[0],
            &image.configs[&(1, 0)].blocks[0],
        ));

        let compact = root.join("model-image.json");
        image.save_compact(&compact).unwrap();
        let stored: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&compact).unwrap()).unwrap();
        assert_eq!(stored["blocks"].as_object().unwrap().len(), 2);
        assert_eq!(stored["cores"].as_array().unwrap().len(), 2);

        let restored = ModelDeployImage::load_compact(&compact).unwrap();
        assert_eq!(restored.stats(), image.stats());
        for coordinate in [(0, 0), (1, 0)] {
            let original = expand_core_blocks(
                image.configs[&coordinate].blocks.iter().map(Arc::as_ref),
                true,
            )
            .unwrap();
            let cached = expand_core_blocks(
                restored.configs[&coordinate].blocks.iter().map(Arc::as_ref),
                true,
            )
            .unwrap();
            assert_eq!(cached, original);
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    fn route_test_part(header: u32, value: u64, logical_core: [i32; 2]) -> GeneratedDeployPart {
        GeneratedDeployPart {
            logical_cores: vec![logical_core],
            enable_flits: Vec::new(),
            disable_flits: Vec::new(),
            flits: gen_write_input_flits(u64::from(header), 17, value)
                .unwrap()
                .to_vec(),
        }
    }

    #[test]
    fn route_signature_distinguishes_exact_and_payload_only_reuse() {
        let first_part = route_test_part(0x8860_0204, 0x1234, [1, 2]);
        let moved_part = route_test_part(0x88e0_0204, 0x1234, [1, 2]);
        assert_eq!(first_part.flits[1..], moved_part.flits[1..]);

        let first = build_route_signature(&[first_part], &[]).unwrap();
        let moved = build_route_signature(&[moved_part], &[]).unwrap();
        first.validate().unwrap();
        moved.validate().unwrap();
        assert_ne!(first.hot_flit_digest, moved.hot_flit_digest);
        assert_ne!(first.header_digest, moved.header_digest);
        assert_eq!(first.payload_digest, moved.payload_digest);
        assert!(!first.shares_hot_flits_with(&moved));
        assert!(first.shares_write_payload_with(&moved));
    }

    #[test]
    fn route_signature_rejects_payload_or_part_boundary_changes() {
        let baseline_part = route_test_part(0x8860_0204, 0x1234, [1, 2]);
        let payload_part = route_test_part(0x8860_0204, 0x5678, [1, 2]);
        let moved_core_part = route_test_part(0x8860_0204, 0x1234, [2, 2]);

        let baseline = build_route_signature(&[baseline_part], &[]).unwrap();
        let changed_payload = build_route_signature(&[payload_part], &[]).unwrap();
        let changed_boundary = build_route_signature(&[moved_core_part], &[]).unwrap();

        assert_ne!(baseline.payload_digest, changed_payload.payload_digest);
        assert!(!baseline.shares_write_payload_with(&changed_payload));
        assert_eq!(baseline.hot_flit_digest, changed_boundary.hot_flit_digest);
        assert_ne!(
            baseline.part_boundary_digest,
            changed_boundary.part_boundary_digest
        );
        assert!(!baseline.shares_hot_flits_with(&changed_boundary));
        assert!(!baseline.shares_write_payload_with(&changed_boundary));
    }

    #[test]
    fn route_signature_validation_rejects_malformed_metadata() {
        let mut signature =
            build_route_signature(&[route_test_part(0x8860_0204, 0x1234, [1, 2])], &[]).unwrap();
        signature.payload_digest = "not-a-digest".to_string();
        assert!(signature.validate().is_err());
    }

    #[test]
    fn relocates_official_output_axon_fixture() {
        assert_eq!(
            relocate_axon_item(0x02c0_0000, 0, -1, 0).unwrap(),
            0x0208_8000
        );
        assert!(relocate_axon_item(0, 16, 0, 0).is_err());
        assert!(relocate_axon_item(0, 0, 0, 0x8000).is_err());
    }

    #[test]
    fn routes_internal_outputs_to_the_selected_io_edge() {
        assert_eq!(
            select_output_egress(
                Coordinate::new(9, 8),
                Coordinate::new(1, 1),
                Coordinate::new(14, 13),
                InputEdge::Left,
            ),
            OutputEgress {
                axon_target: Coordinate::new(0, 8),
                emission_source: Coordinate::new(0, 8),
                off_chip: Coordinate::new(-1, 8),
            }
        );
        assert_eq!(
            select_output_egress(
                Coordinate::new(13, 8),
                Coordinate::new(1, 1),
                Coordinate::new(14, 13),
                InputEdge::Right,
            ),
            OutputEgress {
                axon_target: Coordinate::new(15, 8),
                emission_source: Coordinate::new(15, 8),
                off_chip: Coordinate::new(16, 8),
            }
        );
    }

    #[test]
    fn matches_official_dvs_bottom_output_fixture() {
        let egress = select_output_egress(
            Coordinate::new(8, 18),
            Coordinate::new(0, 11),
            Coordinate::new(13, 23),
            InputEdge::Bottom,
        );
        assert_eq!(
            egress,
            OutputEgress {
                axon_target: Coordinate::new(8, 24),
                emission_source: Coordinate::new(8, 18),
                off_chip: Coordinate::new(8, 24),
            }
        );
        assert_eq!(
            relocate_axon_item(
                0x03a0_0000,
                egress.axon_target.x - 8,
                egress.axon_target.y - 18,
                0,
            )
            .unwrap(),
            0x0203_0000
        );
        assert_eq!(
            relocate_axon_item(
                0x03a0_0000,
                egress.axon_target.x - 8,
                egress.axon_target.y - 18,
                4,
            )
            .unwrap(),
            0x0203_0004
        );
    }

    #[test]
    fn outputs_on_physical_chip_edges_use_last_in_chip_router() {
        let cases = [
            (
                Coordinate::new(12, 0),
                Coordinate::new(12, 0),
                Coordinate::new(0, 0),
                Coordinate::new(12, 8),
                InputEdge::Top,
                Coordinate::new(12, -1),
            ),
            (
                Coordinate::new(6, 8),
                Coordinate::new(6, 23),
                Coordinate::new(0, 15),
                Coordinate::new(12, 23),
                InputEdge::Bottom,
                Coordinate::new(6, 24),
            ),
            (
                Coordinate::new(0, 4),
                Coordinate::new(0, 4),
                Coordinate::new(0, 0),
                Coordinate::new(12, 8),
                InputEdge::Left,
                Coordinate::new(-1, 4),
            ),
            (
                Coordinate::new(12, 4),
                Coordinate::new(23, 4),
                Coordinate::new(11, 0),
                Coordinate::new(23, 8),
                InputEdge::Right,
                Coordinate::new(24, 4),
            ),
        ];
        for (_logical, physical, region_min, region_max, edge, off_chip) in cases {
            assert_eq!(
                select_output_egress(physical, region_min, region_max, edge),
                OutputEgress {
                    axon_target: off_chip,
                    emission_source: physical,
                    off_chip,
                }
            );
        }
    }
}
