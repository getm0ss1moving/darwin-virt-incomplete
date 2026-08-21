use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use darwin_node::flit::{
    gen_read_input_flits, gen_write_input_flits, Coordinate, InputFlitPackageType,
};
use darwin_node::protocol::{encode_message, CmdType, CommonBody, DmaUnit};
use serde::Deserialize;

use crate::bundle::BundleManifest;
use crate::deploy::{model_core_input_header, GeneratedDeployPart};
use crate::runtime::tick_length_flit;
use crate::{invalid_data, Result};

const REQUEST_TASK_SHIFT: u32 = 50;
const REQUEST_SEQUENCE_SHIFT: u32 = 40;
const NODE_RESET_REQUEST_ID: u64 = 1_u64 << 63;
const RESET_ADDRESS: u32 = 4;
const GENERAL_DATA_BASE_ADDRESS: u32 = 65_536;
const TASK_CONTROL_ADDRESS: u32 = 0;
const TASK_ID_MASK_ADDRESS: u32 = 2;
const TASK_ID_MASK: u64 = 0xffff_ffff;
const NEURON_STATE_BASE_ADDRESS: u32 = 8_192;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LifecycleMessages {
    pub node_reset: Vec<u8>,
    pub set_tick_len: Vec<u8>,
    pub inference_reset: Vec<u8>,
    pub inference_write: Vec<u8>,
    pub inference_read: Option<Vec<u8>>,
    pub release_write: Vec<u8>,
    pub destroy: Vec<u8>,
}

#[derive(Debug, Deserialize)]
struct ModelMetadata {
    #[serde(default)]
    neurons_per_core: Option<usize>,
    #[serde(default)]
    sink_positions: Option<Vec<[i32; 2]>>,
    #[serde(default)]
    sink_cores: Option<usize>,
    #[serde(default)]
    sink_neurons: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct CoreResetConfig {
    stack_bottom_general_data: BTreeMap<String, u64>,
}

pub fn generate_lifecycle_messages(
    model_config_dir: &Path,
    manifest: &BundleManifest,
    deploy_parts: &[GeneratedDeployPart],
    tick_len_ms: u32,
) -> Result<LifecycleMessages> {
    let logical_cores = ordered_model_cores(deploy_parts)?;
    let reset_flits = generate_write_sequence(manifest, &logical_cores, &[(RESET_ADDRESS, 1)])?;
    let reset_config = load_reset_config(&model_config_dir.join("reset_config.json"))?;
    let inference_write_flits =
        generate_inference_write_sequence(manifest, &logical_cores, &reset_config)?;
    let release_flits = generate_write_sequence(
        manifest,
        &logical_cores,
        &[
            (TASK_CONTROL_ADDRESS, 0),
            (TASK_ID_MASK_ADDRESS, TASK_ID_MASK),
        ],
    )?;
    let read_flits = load_read_flits(model_config_dir, manifest, &logical_cores)?;
    let inference_read = if let Some(flits) = read_flits {
        Some(common_message(
            CmdType::Read,
            task_request_id(manifest.task_id, 0, 4)?,
            manifest,
            flits,
        ))
    } else {
        None
    };

    Ok(LifecycleMessages {
        node_reset: node_reset_message(manifest.board_node_id),
        set_tick_len: common_message(
            CmdType::SetTickLen,
            task_request_id(manifest.task_id, 0, 0)?,
            manifest,
            vec![tick_length_flit(tick_len_ms)?],
        ),
        inference_reset: common_message(
            CmdType::Reset,
            task_request_id(manifest.task_id, 1, 1)?,
            manifest,
            reset_flits,
        ),
        inference_write: common_message(
            CmdType::Write,
            task_request_id(manifest.task_id, 1, 2)?,
            manifest,
            inference_write_flits,
        ),
        inference_read,
        release_write: common_message(
            CmdType::Write,
            task_request_id(manifest.task_id, 0, 0x21)?,
            manifest,
            release_flits,
        ),
        destroy: encode_message(
            CmdType::Destroy,
            &[task_request_id(manifest.task_id, 0, 0x21)?],
            0,
            manifest.board_node_id,
            &manifest.task_id.to_le_bytes(),
        ),
    })
}

pub fn node_reset_message(board_node_id: u32) -> Vec<u8> {
    encode_message(
        CmdType::NodeReset,
        &[NODE_RESET_REQUEST_ID],
        0,
        board_node_id,
        &[],
    )
}

pub fn task_request_id(task_id: u32, sequence: u8, counter: u32) -> Result<u64> {
    if task_id == 0 || task_id > 0x1fff {
        return Err(invalid_data(format!(
            "task ID {task_id} is outside 1..=8191"
        )));
    }
    Ok((u64::from(task_id) << REQUEST_TASK_SHIFT)
        | (u64::from(sequence) << REQUEST_SEQUENCE_SHIFT)
        | u64::from(counter))
}

fn ordered_model_cores(parts: &[GeneratedDeployPart]) -> Result<Vec<Coordinate>> {
    let mut seen = BTreeSet::new();
    let mut cores = Vec::new();
    for coordinate in parts
        .iter()
        .flat_map(|part| part.logical_cores.iter().copied())
    {
        if !seen.insert(coordinate) {
            return Err(invalid_data(format!(
                "Deploy parts contain duplicate logical core {},{}",
                coordinate[0], coordinate[1]
            )));
        }
        cores.push(Coordinate::new(coordinate[0], coordinate[1]));
    }
    if cores.is_empty() {
        return Err(invalid_data("Deploy parts contain no model cores"));
    }
    Ok(cores)
}

fn generate_write_sequence(
    manifest: &BundleManifest,
    logical_cores: &[Coordinate],
    writes: &[(u32, u64)],
) -> Result<Vec<u32>> {
    let mut flits = Vec::with_capacity(logical_cores.len() * writes.len() * 4);
    for logical in logical_cores {
        let prefix = u64::from(model_core_input_header(
            manifest,
            *logical,
            InputFlitPackageType::Write,
        )?);
        for (address, value) in writes {
            flits.extend_from_slice(&gen_write_input_flits(prefix, *address, *value)?);
        }
    }
    Ok(flits)
}

fn load_reset_config(path: &Path) -> Result<BTreeMap<Coordinate, Vec<(u32, u64)>>> {
    let raw: BTreeMap<String, CoreResetConfig> = serde_json::from_slice(&fs::read(path)?)?;
    let mut configs = BTreeMap::new();
    for (coordinate, config) in raw {
        let coordinate = parse_reset_coordinate(&coordinate)?;
        let mut stack_bottom = Vec::with_capacity(config.stack_bottom_general_data.len());
        for (relative_address, value) in config.stack_bottom_general_data {
            let relative_address = relative_address.parse::<u32>().map_err(|error| {
                invalid_data(format!(
                    "invalid stack-bottom address {relative_address:?} for core {},{}: {error}",
                    coordinate.x, coordinate.y
                ))
            })?;
            let address = GENERAL_DATA_BASE_ADDRESS
                .checked_add(relative_address)
                .ok_or_else(|| invalid_data("stack-bottom address overflows"))?;
            stack_bottom.push((address, value));
        }
        stack_bottom.sort_unstable_by_key(|(address, _)| *address);
        if configs.insert(coordinate, stack_bottom).is_some() {
            return Err(invalid_data(format!(
                "reset config repeats core {},{}",
                coordinate.x, coordinate.y
            )));
        }
    }
    Ok(configs)
}

fn parse_reset_coordinate(value: &str) -> Result<Coordinate> {
    let inner = value
        .strip_prefix('(')
        .and_then(|value| value.strip_suffix(')'))
        .ok_or_else(|| invalid_data(format!("invalid reset core coordinate {value:?}")))?;
    let mut fields = inner.split(',').map(str::trim);
    let x = fields
        .next()
        .ok_or_else(|| invalid_data(format!("invalid reset core coordinate {value:?}")))?
        .parse::<i32>()?;
    let y = fields
        .next()
        .ok_or_else(|| invalid_data(format!("invalid reset core coordinate {value:?}")))?
        .parse::<i32>()?;
    if fields.next().is_some() {
        return Err(invalid_data(format!(
            "invalid reset core coordinate {value:?}"
        )));
    }
    Ok(Coordinate::new(x, y))
}

fn generate_inference_write_sequence(
    manifest: &BundleManifest,
    logical_cores: &[Coordinate],
    reset_config: &BTreeMap<Coordinate, Vec<(u32, u64)>>,
) -> Result<Vec<u32>> {
    let stack_write_count = logical_cores
        .iter()
        .map(|coordinate| {
            reset_config.get(coordinate).map(Vec::len).ok_or_else(|| {
                invalid_data(format!(
                    "reset_config.json is missing core {},{}",
                    coordinate.x, coordinate.y
                ))
            })
        })
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .sum::<usize>();
    let mut flits = Vec::with_capacity((logical_cores.len() + stack_write_count) * 4);
    for logical in logical_cores {
        let prefix = u64::from(model_core_input_header(
            manifest,
            *logical,
            InputFlitPackageType::Write,
        )?);
        flits.extend_from_slice(&gen_write_input_flits(prefix, RESET_ADDRESS, 1)?);
        for (address, value) in &reset_config[logical] {
            flits.extend_from_slice(&gen_write_input_flits(prefix, *address, *value)?);
        }
    }
    Ok(flits)
}

fn load_read_flits(
    model_config_dir: &Path,
    manifest: &BundleManifest,
    logical_cores: &[Coordinate],
) -> Result<Option<Vec<u32>>> {
    let path = model_config_dir.join("model_metadata.json");
    if !path.exists() {
        return Ok(None);
    }
    let metadata: ModelMetadata = serde_json::from_slice(&fs::read(path)?)?;
    match (&metadata.neurons_per_core, &metadata.sink_positions) {
        (None, None) => Ok(None),
        (Some(_), Some(_)) => generate_read_flits(manifest, logical_cores, &metadata).map(Some),
        _ => Err(invalid_data(
            "model metadata must provide both neurons_per_core and sink_positions for readback",
        )),
    }
}

fn generate_read_flits(
    manifest: &BundleManifest,
    logical_cores: &[Coordinate],
    metadata: &ModelMetadata,
) -> Result<Vec<u32>> {
    let neurons_per_core = metadata
        .neurons_per_core
        .expect("readback metadata was validated");
    let sink_positions = metadata
        .sink_positions
        .as_ref()
        .expect("readback metadata was validated");
    if neurons_per_core == 0 {
        return Err(invalid_data("model metadata has zero neurons_per_core"));
    }
    let model_cores = logical_cores.iter().copied().collect::<BTreeSet<_>>();
    let mut sinks = BTreeSet::new();
    for position in sink_positions {
        let coordinate = Coordinate::new(position[0], position[1]);
        if !model_cores.contains(&coordinate) {
            return Err(invalid_data(format!(
                "sink core {},{} is absent from Deploy parts",
                coordinate.x, coordinate.y
            )));
        }
        if !sinks.insert(coordinate) {
            return Err(invalid_data(format!(
                "model metadata repeats sink core {},{}",
                coordinate.x, coordinate.y
            )));
        }
    }
    if sinks.is_empty() {
        return Err(invalid_data("model metadata has no sink positions"));
    }
    if metadata
        .sink_cores
        .is_some_and(|count| count != sinks.len())
    {
        return Err(invalid_data(format!(
            "model metadata declares {:?} sink cores but lists {}",
            metadata.sink_cores,
            sinks.len()
        )));
    }
    let read_count = sinks
        .len()
        .checked_mul(neurons_per_core)
        .ok_or_else(|| invalid_data("readback size overflows usize"))?;
    if metadata
        .sink_neurons
        .is_some_and(|count| count != read_count)
    {
        return Err(invalid_data(format!(
            "model metadata declares {:?} sink neurons but describes {read_count}",
            metadata.sink_neurons
        )));
    }

    let mut flits = Vec::with_capacity(read_count * 2);
    for logical in sinks {
        let header = model_core_input_header(manifest, logical, InputFlitPackageType::Read)?;
        for neuron_index in 0..neurons_per_core {
            let neuron_index = u32::try_from(neuron_index)
                .map_err(|_| invalid_data("neuron index exceeds u32"))?;
            let address = NEURON_STATE_BASE_ADDRESS
                .checked_add(neuron_index)
                .ok_or_else(|| invalid_data("neuron read address overflows"))?;
            flits.extend_from_slice(&gen_read_input_flits(header, address)?);
        }
    }
    Ok(flits)
}

fn common_message(
    command: CmdType,
    request_id: u64,
    manifest: &BundleManifest,
    flits: Vec<u32>,
) -> Vec<u8> {
    let body = CommonBody::new(vec![DmaUnit::new(manifest.input_dma_port, flits)]);
    encode_message(
        command,
        &[request_id],
        0,
        manifest.board_node_id,
        &body.encode(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bundle::{BundleCommands, InputEdge, VerificationSample, BUNDLE_FORMAT_VERSION};

    fn manifest() -> BundleManifest {
        BundleManifest {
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
            input_map: String::new(),
            output_lookup: String::new(),
            core_footprint: None,
            verification: VerificationSample {
                input_id: 0,
                data_ticks: 8,
            },
            commands: BundleCommands {
                node_reset: String::new(),
                deploy: Vec::new(),
                set_tick_len: String::new(),
                inference_reset: String::new(),
                inference_write: String::new(),
                spike_template: String::new(),
                inference_read: None,
                release_write: String::new(),
                destroy: String::new(),
            },
        }
    }

    #[test]
    fn matches_official_lifecycle_request_ids() {
        assert_eq!(task_request_id(1, 0, 0).unwrap(), 0x0004_0000_0000_0000);
        assert_eq!(task_request_id(1, 1, 1).unwrap(), 0x0004_0100_0000_0001);
        assert_eq!(task_request_id(1, 1, 2).unwrap(), 0x0004_0100_0000_0002);
        assert_eq!(task_request_id(1, 0, 4).unwrap(), 0x0004_0000_0000_0004);
        assert_eq!(task_request_id(1, 0, 0x21).unwrap(), 0x0004_0000_0000_0021);
    }

    #[test]
    fn matches_official_first_core_control_writes() {
        let flits = generate_write_sequence(
            &manifest(),
            &[Coordinate::new(0, 1)],
            &[(RESET_ADDRESS, 1), (131_070, 0)],
        )
        .unwrap();

        assert_eq!(
            flits,
            [
                0x8860_0204,
                0x0000_0020,
                0x0000_0000,
                0x4000_0008,
                0x8860_0204,
                0x000f_fff0,
                0x0000_0000,
                0x4000_0000,
            ]
        );
    }

    #[test]
    fn inference_write_uses_per_core_stack_bottom_address() {
        let cores = [Coordinate::new(0, 1), Coordinate::new(2, 1)];
        let reset_config = BTreeMap::from([
            (Coordinate::new(0, 1), vec![(131_070, 0)]),
            (Coordinate::new(2, 1), vec![(73_726, 0)]),
        ]);

        let flits = generate_inference_write_sequence(&manifest(), &cores, &reset_config).unwrap();

        assert_eq!(flits[5], 131_070 << 3);
        assert_eq!(flits[13], 73_726 << 3);
    }

    #[test]
    fn reset_config_accepts_cores_without_stack_bottom_writes() {
        let path = std::env::temp_dir().join(format!(
            "darwin-empty-stack-reset-{}.json",
            std::process::id()
        ));
        fs::write(
            &path,
            r#"{
                "(0, 1)": {
                    "soft_reset": {"(0, 256)": {}},
                    "hard_reset": [true, false],
                    "stack_bottom_general_data": {}
                }
            }"#,
        )
        .unwrap();

        let reset = load_reset_config(&path).unwrap();
        assert_eq!(reset[&Coordinate::new(0, 1)], Vec::new());
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn readback_uses_x_major_sink_order() {
        let metadata = ModelMetadata {
            neurons_per_core: Some(1),
            sink_positions: Some(vec![[5, 1], [4, 2], [4, 1]]),
            sink_cores: Some(3),
            sink_neurons: Some(3),
        };
        let cores = [
            Coordinate::new(4, 1),
            Coordinate::new(4, 2),
            Coordinate::new(5, 1),
        ];

        let flits = generate_read_flits(&manifest(), &cores, &metadata).unwrap();

        assert_eq!(flits[0], 0x90a0_0204);
        assert_eq!(flits[2], 0x90a0_0406);
        assert_eq!(flits[4], 0x92a0_0204);
        assert!(flits.chunks_exact(2).all(|pair| pair[1] == 0x4001_0000));
    }
}
