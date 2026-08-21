use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use darwin_node::flit::{gen_spike_output_flits, Coordinate};
use darwin_node::protocol::{CmdType, Message, Payload};
use darwin_node::reply::NODE_REPLY_PORT_END;
use serde::{Deserialize, Serialize};

use crate::{invalid_data, Result};

pub const OUTPUT_LOOKUP_FORMAT_VERSION: u32 = 1;
pub const TICK_MARKER: u32 = 0xd800_0000;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct OutputLookupEntry {
    pub header: u32,
    pub body: u32,
    pub output_id: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct OutputLookupFile {
    pub format_version: u32,
    pub complete: bool,
    pub declared_output_ids: usize,
    pub entries: Vec<OutputLookupEntry>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OutputMap {
    entries: BTreeMap<(u32, u32), u64>,
    pub complete: bool,
    pub declared_output_ids: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RawSpikePacket {
    pub dma_port: u32,
    pub tick: usize,
    pub header: u32,
    pub body: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OutputTerminal {
    pub logical_x: i32,
    pub logical_y: i32,
    pub output_id: u64,
    pub axon_address: u64,
    pub neuron_index: u16,
    pub dendrite_index: u16,
    pub spike_type: u16,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OutputRoute {
    pub terminal: OutputTerminal,
    pub packet_source: Coordinate,
    pub packet_target: Coordinate,
}

impl OutputMap {
    pub fn empty() -> Self {
        Self {
            entries: BTreeMap::new(),
            complete: true,
            declared_output_ids: 0,
        }
    }

    pub fn load(path: &Path) -> Result<Self> {
        let file: OutputLookupFile = serde_json::from_slice(&fs::read(path)?)?;
        if file.format_version != OUTPUT_LOOKUP_FORMAT_VERSION {
            return Err(invalid_data(format!(
                "unsupported output lookup format {}, expected {OUTPUT_LOOKUP_FORMAT_VERSION}",
                file.format_version
            )));
        }
        let mut entries = BTreeMap::new();
        for entry in file.entries {
            if entries
                .insert((entry.header, entry.body), entry.output_id)
                .is_some()
            {
                return Err(invalid_data(format!(
                    "duplicate output flit pair 0x{:08x}:0x{:08x}",
                    entry.header, entry.body
                )));
            }
        }
        if file.complete && entries.len() != file.declared_output_ids {
            return Err(invalid_data(format!(
                "complete output lookup declares {} IDs but has {} entries",
                file.declared_output_ids,
                entries.len()
            )));
        }
        Ok(Self {
            entries,
            complete: file.complete,
            declared_output_ids: file.declared_output_ids,
        })
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn get(&self, header: u32, body: u32) -> Option<u64> {
        self.entries.get(&(header, body)).copied()
    }

    pub fn output_ids(&self) -> impl Iterator<Item = u64> + '_ {
        self.entries.values().copied()
    }

    pub(crate) fn packet_entries(&self) -> impl Iterator<Item = ((u32, u32), u64)> + '_ {
        self.entries
            .iter()
            .map(|(packet, output_id)| (*packet, *output_id))
    }
}

pub fn parse_raw_spike_reply(wire: &[u8], expected_ticks: usize) -> Result<Vec<RawSpikePacket>> {
    let message = Message::parse(wire)?;
    if message.header.cmd_type != CmdType::NodeReply {
        return Err(invalid_data(format!(
            "spike reply has command {:?}, expected NodeReply",
            message.header.cmd_type
        )));
    }
    if message.header.error_code != 0 {
        return Err(invalid_data(format!(
            "spike reply reports Node error {}",
            message.header.error_code
        )));
    }
    let Payload::Common(common) = message.payload()? else {
        return Err(invalid_data("spike reply does not contain a common body"));
    };

    let mut packets = Vec::new();
    for unit in common.units {
        let mut current_tick = None;
        let mut index = 0;
        let mut saw_end = false;
        while index < unit.flits.len() {
            let header = unit.flits[index];
            if header == NODE_REPLY_PORT_END {
                if index + 1 != unit.flits.len() {
                    return Err(invalid_data(format!(
                        "DMA port {} has data after stream terminator",
                        unit.dma_port
                    )));
                }
                saw_end = true;
                break;
            }
            if header == TICK_MARKER {
                let tick = current_tick.map_or(0, |tick| tick + 1);
                if tick >= expected_ticks {
                    return Err(invalid_data(format!(
                        "DMA port {} emitted more than {expected_ticks} tick markers",
                        unit.dma_port
                    )));
                }
                current_tick = Some(tick);
                index += 1;
                continue;
            }
            let tick = current_tick.ok_or_else(|| {
                invalid_data(format!(
                    "DMA port {} emitted spike before its first tick marker",
                    unit.dma_port
                ))
            })?;
            let body = *unit.flits.get(index + 1).ok_or_else(|| {
                invalid_data(format!(
                    "DMA port {} ended in a partial output spike",
                    unit.dma_port
                ))
            })?;
            if body == TICK_MARKER || body == NODE_REPLY_PORT_END {
                return Err(invalid_data(format!(
                    "DMA port {} output spike 0x{header:08x} has no body",
                    unit.dma_port
                )));
            }
            packets.push(RawSpikePacket {
                dma_port: unit.dma_port,
                tick,
                header,
                body,
            });
            index += 2;
        }
        if !saw_end {
            return Err(invalid_data(format!(
                "DMA port {} has no stream terminator",
                unit.dma_port
            )));
        }
        let marker_count = current_tick.map_or(0, |tick| tick + 1);
        if marker_count != expected_ticks {
            return Err(invalid_data(format!(
                "DMA port {} emitted {marker_count} tick markers, expected {expected_ticks}",
                unit.dma_port
            )));
        }
    }
    Ok(packets)
}

pub fn decode_spike_reply(
    wire: &[u8],
    output_map: &OutputMap,
    expected_ticks: usize,
) -> Result<Vec<Vec<u64>>> {
    let mut ticks = vec![Vec::new(); expected_ticks];
    for packet in parse_raw_spike_reply(wire, expected_ticks)? {
        let output_id = output_map.get(packet.header, packet.body).ok_or_else(|| {
            invalid_data(format!(
                "unknown output flit on DMA port {} tick {}: 0x{:08x}:0x{:08x}",
                packet.dma_port, packet.tick, packet.header, packet.body
            ))
        })?;
        ticks[packet.tick].push(output_id);
    }
    Ok(ticks)
}

pub fn load_output_terminals(path: &Path) -> Result<Vec<OutputTerminal>> {
    let raw: BTreeMap<String, Vec<[u64; 4]>> = serde_json::from_slice(&fs::read(path)?)?;
    let mut terminals = Vec::new();
    let mut output_ids = BTreeSet::new();
    for (coordinate, entries) in raw {
        let mut fields = coordinate.split_whitespace();
        let logical_x = fields
            .next()
            .ok_or_else(|| invalid_data(format!("invalid output coordinate {coordinate:?}")))?
            .parse::<i32>()
            .map_err(|error| {
                invalid_data(format!("invalid output coordinate {coordinate:?}: {error}"))
            })?;
        let logical_y = fields
            .next()
            .ok_or_else(|| invalid_data(format!("invalid output coordinate {coordinate:?}")))?
            .parse::<i32>()
            .map_err(|error| {
                invalid_data(format!("invalid output coordinate {coordinate:?}: {error}"))
            })?;
        if fields.next().is_some() {
            return Err(invalid_data(format!(
                "invalid output coordinate {coordinate:?}"
            )));
        }
        if entries.is_empty() {
            return Err(invalid_data(format!(
                "output coordinate {coordinate:?} has no terminals"
            )));
        }
        for entry in entries {
            let neuron_index = u16::try_from(entry[2]).map_err(|_| {
                invalid_data(format!(
                    "output {} has invalid neuron index {}",
                    entry[0], entry[2]
                ))
            })?;
            let dendrite_index = u16::try_from(entry[3]).map_err(|_| {
                invalid_data(format!(
                    "output {} has invalid dendrite index {}",
                    entry[0], entry[3]
                ))
            })?;
            if dendrite_index > 0x0fff {
                return Err(invalid_data(format!(
                    "output {} has invalid spike type {dendrite_index}",
                    entry[0]
                )));
            }
            if !output_ids.insert(entry[0]) {
                return Err(invalid_data(format!(
                    "output ID {} appears more than once",
                    entry[0]
                )));
            }
            terminals.push(OutputTerminal {
                logical_x,
                logical_y,
                output_id: entry[0],
                axon_address: entry[1],
                neuron_index,
                dendrite_index,
                spike_type: dendrite_index,
            });
        }
    }
    Ok(terminals)
}

pub fn build_observed_output_lookup(
    terminals: &[OutputTerminal],
    reply_wire: &[u8],
    expected_ticks: usize,
) -> Result<OutputLookupFile> {
    let mut terminals_by_body = BTreeMap::<u32, Vec<u64>>::new();
    for terminal in terminals {
        let body = output_spike_body(terminal.dendrite_index, terminal.neuron_index)?;
        terminals_by_body
            .entry(body)
            .or_default()
            .push(terminal.output_id);
    }

    let mut entries = BTreeMap::<(u32, u32), u64>::new();
    for packet in parse_raw_spike_reply(reply_wire, expected_ticks)? {
        let candidates = terminals_by_body.get(&packet.body).ok_or_else(|| {
            invalid_data(format!(
                "captured output body 0x{:08x} is absent from output_axon_terminal.json",
                packet.body
            ))
        })?;
        if candidates.len() != 1 {
            return Err(invalid_data(format!(
                "captured output body 0x{:08x} is ambiguous across IDs {:?}",
                packet.body, candidates
            )));
        }
        let key = (packet.header, packet.body);
        if let Some(previous) = entries.insert(key, candidates[0]) {
            if previous != candidates[0] {
                return Err(invalid_data(format!(
                    "captured output flit pair maps to both {previous} and {}",
                    candidates[0]
                )));
            }
        }
    }

    let observed_ids = entries.values().copied().collect::<BTreeSet<_>>();
    let complete = observed_ids.len() == terminals.len();
    Ok(OutputLookupFile {
        format_version: OUTPUT_LOOKUP_FORMAT_VERSION,
        complete,
        declared_output_ids: terminals.len(),
        entries: entries
            .into_iter()
            .map(|((header, body), output_id)| OutputLookupEntry {
                header,
                body,
                output_id,
            })
            .collect(),
    })
}

/// Build the output lookup directly from compiler terminal metadata and a
/// fixed single-board placement.
///
/// The emitted header preserves the configured model-core source and its first
/// egress target. That target can be an in-chip edge router or a coordinate
/// immediately outside the physical array.
pub fn build_model_output_lookup(
    routes: &[OutputRoute],
    region_min: [i32; 2],
    region_max: [i32; 2],
) -> Result<OutputLookupFile> {
    let region_min = Coordinate::new(region_min[0], region_min[1]);
    let region_max = Coordinate::new(region_max[0], region_max[1]);
    let mut entries = BTreeMap::new();
    for route in routes {
        let terminal = route.terminal;
        let [header, body] = gen_spike_output_flits(
            route.packet_source,
            route.packet_target,
            region_min,
            region_max,
            terminal.dendrite_index,
            terminal.spike_type,
        )?;
        if entries.insert((header, body), terminal.output_id).is_some() {
            return Err(invalid_data(format!(
                "multiple outputs generate flit pair 0x{header:08x}:0x{body:08x}"
            )));
        }
    }
    Ok(OutputLookupFile {
        format_version: OUTPUT_LOOKUP_FORMAT_VERSION,
        complete: true,
        declared_output_ids: routes.len(),
        entries: entries
            .into_iter()
            .map(|((header, body), output_id)| OutputLookupEntry {
                header,
                body,
                output_id,
            })
            .collect(),
    })
}

fn output_spike_body(dendrite_index: u16, neuron_index: u16) -> Result<u32> {
    if dendrite_index > 0x7fff {
        return Err(invalid_data(format!(
            "output dendrite index {dendrite_index} exceeds 32767"
        )));
    }
    if neuron_index > 0x0fff {
        return Err(invalid_data(format!(
            "output neuron index {neuron_index} exceeds 4095"
        )));
    }
    Ok(((((1_u32 << 15) | u32::from(dendrite_index)) << 12) | u32::from(neuron_index)) << 3)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_official_tick_markers_and_spike_pair() {
        let fixture = include_bytes!("../../darwin-node-rs/fixtures/node-reply-spike.bin");
        let lookup = OutputMap {
            entries: BTreeMap::from([((0xa000_2002, 0x4000_0000), 4097)]),
            complete: true,
            declared_output_ids: 1,
        };
        let ticks = decode_spike_reply(fixture, &lookup, 12).unwrap();

        assert_eq!(ticks.len(), 12);
        assert_eq!(ticks[1], [4097]);
        assert_eq!(ticks.iter().map(Vec::len).sum::<usize>(), 1);
    }

    #[test]
    fn derives_controlled_lookup_from_terminal_metadata() {
        let fixture = include_bytes!("../../darwin-node-rs/fixtures/node-reply-spike.bin");
        let lookup = build_observed_output_lookup(
            &[OutputTerminal {
                logical_x: 12,
                logical_y: 0,
                output_id: 4097,
                axon_address: 1,
                neuron_index: 0,
                dendrite_index: 0,
                spike_type: 0,
            }],
            fixture,
            12,
        )
        .unwrap();

        assert!(lookup.complete);
        assert_eq!(lookup.entries.len(), 1);
        assert_eq!(lookup.entries[0].header, 0xa000_2002);
        assert_eq!(lookup.entries[0].body, 0x4000_0000);
        assert_eq!(lookup.entries[0].output_id, 4097);
    }

    #[test]
    fn generates_controlled_lookup_without_an_observed_reply() {
        let lookup = build_model_output_lookup(
            &[OutputRoute {
                terminal: OutputTerminal {
                    logical_x: 12,
                    logical_y: 0,
                    output_id: 4097,
                    axon_address: 1,
                    neuron_index: 0,
                    dendrite_index: 0,
                    spike_type: 0,
                },
                packet_source: Coordinate::new(16, 0),
                packet_target: Coordinate::new(16, -1),
            }],
            [4, 1],
            [16, 9],
        )
        .unwrap();

        assert!(lookup.complete);
        assert_eq!(lookup.entries.len(), 1);
        assert_eq!(lookup.entries[0].header, 0xa000_2002);
        assert_eq!(lookup.entries[0].body, 0x4000_0000);
        assert_eq!(lookup.entries[0].output_id, 4097);
    }

    #[test]
    fn generates_official_dvs_bottom_lookup_without_a_capture() {
        let lookup = build_model_output_lookup(
            &[OutputRoute {
                terminal: OutputTerminal {
                    logical_x: 9,
                    logical_y: 11,
                    output_id: 68676,
                    axon_address: 4,
                    neuron_index: 4,
                    dendrite_index: 16,
                    spike_type: 0,
                },
                packet_source: Coordinate::new(9, 22),
                packet_target: Coordinate::new(9, 24),
            }],
            [0, 11],
            [13, 23],
        )
        .unwrap();

        assert_eq!(lookup.entries.len(), 1);
        assert_eq!(lookup.entries[0].header, 0x9200_0004);
        assert_eq!(lookup.entries[0].body, 0x4008_0000);
        assert_eq!(lookup.entries[0].output_id, 68676);
    }

    #[test]
    fn bottom_edge_router_preserves_model_source_distance_in_output_headers() {
        let lookup = build_model_output_lookup(
            &[OutputRoute {
                terminal: OutputTerminal {
                    logical_x: 12,
                    logical_y: 0,
                    output_id: 4097,
                    axon_address: 1,
                    neuron_index: 0,
                    dendrite_index: 0,
                    spike_type: 0,
                },
                packet_source: Coordinate::new(12, 14),
                packet_target: Coordinate::new(12, 23),
            }],
            [0, 14],
            [12, 22],
        )
        .unwrap();

        assert_eq!(lookup.entries.len(), 1);
        assert_eq!(lookup.entries[0].header, 0x9800_0012);
        assert_eq!(lookup.entries[0].body, 0x4000_0000);
        assert_eq!(lookup.entries[0].output_id, 4097);
    }
}
