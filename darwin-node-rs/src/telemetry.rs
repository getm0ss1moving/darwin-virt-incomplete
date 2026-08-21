use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::protocol::{
    encode_message, CmdType, FiredSpikeBody, FiredSpikeGroup, Message, SpikeBody, TaskScheduleBody,
};

pub const INPUT_SPIKE_TYPE: u8 = 0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeIdentity {
    pub cluster_id: u32,
    pub board_id: u16,
    pub node_id: u16,
}

impl NodeIdentity {
    pub fn board_node_id(self) -> u32 {
        (u32::from(self.node_id) << 16) | u32::from(self.board_id)
    }

    fn task_schedule_request_id(self) -> u64 {
        u64::from(self.cluster_id) | (u64::from(self.board_node_id()) << 32)
    }

    fn fired_spike_request_id(self, spike_type: u8) -> Result<u64, TelemetryError> {
        let node_id = u8::try_from(self.node_id)
            .map_err(|_| TelemetryError::FiredSpikeNodeIdTooWide(self.node_id))?;
        let packed =
            u32::from(self.board_id) | (u32::from(node_id) << 16) | (u32::from(spike_type) << 24);
        Ok(u64::from(self.cluster_id) | (u64::from(packed) << 32))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TelemetryError {
    WrongCommand {
        expected: CmdType,
        actual: CmdType,
    },
    RequestIdCount(usize),
    IdentityMismatch {
        request_board_node: u32,
        header_board_node: u32,
    },
    FiredSpikeNodeIdTooWide(u16),
    TooManyTaskIds(usize),
    TooManySpikeGroups(usize),
}

impl fmt::Display for TelemetryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongCommand { expected, actual } => {
                write!(f, "expected {expected:?} telemetry, found {actual:?}")
            }
            Self::RequestIdCount(count) => {
                write!(f, "telemetry requires exactly one request ID, found {count}")
            }
            Self::IdentityMismatch {
                request_board_node,
                header_board_node,
            } => write!(
                f,
                "telemetry request identity 0x{request_board_node:08x} does not match header 0x{header_board_node:08x}"
            ),
            Self::FiredSpikeNodeIdTooWide(node_id) => write!(
                f,
                "Type 16 packs spike_type over the high byte of node_id; node {node_id} exceeds 8 bits"
            ),
            Self::TooManyTaskIds(count) => {
                write!(f, "Type 15 task count {count} exceeds u32")
            }
            Self::TooManySpikeGroups(count) => {
                write!(f, "Type 16 group count {count} exceeds u32")
            }
        }
    }
}

impl std::error::Error for TelemetryError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FiredSpikeIdentity {
    pub node: NodeIdentity,
    pub spike_type: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatisticsExporter {
    identity: NodeIdentity,
}

impl StatisticsExporter {
    pub fn new(identity: NodeIdentity) -> Self {
        Self { identity }
    }

    pub fn identity(&self) -> NodeIdentity {
        self.identity
    }

    /// Reproduces `DaemonDataExporter::packTaskScheduleData`. Task zero is an
    /// internal scheduler entry and is filtered by the official implementation.
    pub fn export_task_schedule(
        &self,
        scheduled_time: u64,
        task_ids: &[u32],
    ) -> Result<Option<Vec<u8>>, TelemetryError> {
        let task_ids = task_ids
            .iter()
            .copied()
            .filter(|task_id| *task_id != 0)
            .collect::<Vec<_>>();
        if task_ids.is_empty() {
            return Ok(None);
        }
        u32::try_from(task_ids.len())
            .map_err(|_| TelemetryError::TooManyTaskIds(task_ids.len()))?;
        let body = TaskScheduleBody {
            scheduled_time,
            task_ids,
        };
        Ok(Some(encode_message(
            CmdType::ExportScheduledTask,
            &[self.identity.task_schedule_request_id()],
            0,
            self.identity.board_node_id(),
            &body.encode(),
        )))
    }

    /// Reproduces `DaemonDataExporter::packSpikeData` for the official manage
    /// plane. The current Node calls it with `spike_type == 0` for SPK input.
    pub fn export_fired_spikes(
        &self,
        spike_type: u8,
        groups: &[FiredSpikeGroup],
    ) -> Result<Option<Vec<u8>>, TelemetryError> {
        if groups.is_empty() {
            return Ok(None);
        }
        u32::try_from(groups.len())
            .map_err(|_| TelemetryError::TooManySpikeGroups(groups.len()))?;
        let request_id = self.identity.fired_spike_request_id(spike_type)?;
        let body = FiredSpikeBody {
            groups: groups.to_vec(),
        };
        Ok(Some(encode_message(
            CmdType::ExportFiredSpike,
            &[request_id],
            0,
            self.identity.board_node_id(),
            &body.encode(),
        )))
    }
}

pub fn decode_task_schedule_identity(
    message: &Message<'_>,
) -> Result<NodeIdentity, TelemetryError> {
    expect_command(message, CmdType::ExportScheduledTask)?;
    let request_id = single_request_id(message)?;
    let request_board_node = (request_id >> 32) as u32;
    if request_board_node != message.header.board_node_id {
        return Err(TelemetryError::IdentityMismatch {
            request_board_node,
            header_board_node: message.header.board_node_id,
        });
    }
    Ok(NodeIdentity {
        cluster_id: request_id as u32,
        board_id: request_board_node as u16,
        node_id: (request_board_node >> 16) as u16,
    })
}

pub fn decode_fired_spike_identity(
    message: &Message<'_>,
) -> Result<FiredSpikeIdentity, TelemetryError> {
    expect_command(message, CmdType::ExportFiredSpike)?;
    let request_id = single_request_id(message)?;
    let packed = (request_id >> 32) as u32;
    let request_board_node = packed & 0x00ff_ffff;
    if request_board_node != (message.header.board_node_id & 0x00ff_ffff)
        || message.header.board_node_id > 0x00ff_ffff
    {
        return Err(TelemetryError::IdentityMismatch {
            request_board_node,
            header_board_node: message.header.board_node_id,
        });
    }
    Ok(FiredSpikeIdentity {
        node: NodeIdentity {
            cluster_id: request_id as u32,
            board_id: packed as u16,
            node_id: ((packed >> 16) & 0xff) as u16,
        },
        spike_type: (packed >> 24) as u8,
    })
}

/// Builds the Type 16 groups produced by the official serial executor. Each
/// input event occupies two 32-bit DMA flits, and odd trailing flits are ignored
/// independently per DMA unit by the official `length >> 1` calculation.
pub fn input_spike_groups(
    task_id: u32,
    fired_time: u64,
    tick_length: u32,
    scheduled_tick_count: u32,
    body: &SpikeBody,
) -> Vec<FiredSpikeGroup> {
    body.ticks
        .iter()
        .enumerate()
        .map(|(index, tick)| FiredSpikeGroup {
            task_id,
            fired_time,
            tick_length,
            tick: scheduled_tick_count
                .wrapping_add(index as u32)
                .wrapping_add(1),
            spike_count: tick.units.iter().fold(0_u32, |count, unit| {
                count.wrapping_add((unit.dma_flits_length >> 1) as u32)
            }),
        })
        .collect()
}

pub fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}

fn expect_command(message: &Message<'_>, expected: CmdType) -> Result<(), TelemetryError> {
    if message.header.cmd_type != expected {
        return Err(TelemetryError::WrongCommand {
            expected,
            actual: message.header.cmd_type,
        });
    }
    Ok(())
}

fn single_request_id(message: &Message<'_>) -> Result<u64, TelemetryError> {
    match message.header.request_ids.as_slice() {
        [request_id] => Ok(*request_id),
        request_ids => Err(TelemetryError::RequestIdCount(request_ids.len())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{CommonBody, DmaUnit, Payload};

    fn words_to_bytes(words: &[u32]) -> Vec<u8> {
        words.iter().flat_map(|word| word.to_le_bytes()).collect()
    }

    #[test]
    fn type_15_wire_matches_official_packer_layout() {
        let exporter = StatisticsExporter::new(NodeIdentity {
            cluster_id: 4,
            board_id: 2,
            node_id: 1,
        });
        let wire = exporter
            .export_task_schedule(0x1122_3344_5566_7788, &[0, 7, 9])
            .unwrap()
            .unwrap();
        let expected = words_to_bytes(&[
            44,
            0,
            1,
            15,
            0,
            0x0001_0002,
            4,
            0x0001_0002,
            0x5566_7788,
            0x1122_3344,
            2,
            7,
            9,
        ]);
        assert_eq!(wire, expected);

        let message = Message::parse(&wire).unwrap();
        assert_eq!(
            decode_task_schedule_identity(&message).unwrap(),
            exporter.identity()
        );
        assert_eq!(
            message.payload().unwrap(),
            Payload::TaskSchedule(TaskScheduleBody {
                scheduled_time: 0x1122_3344_5566_7788,
                task_ids: vec![7, 9],
            })
        );
    }

    #[test]
    fn type_16_wire_matches_official_packer_layout() {
        let exporter = StatisticsExporter::new(NodeIdentity {
            cluster_id: 4,
            board_id: 2,
            node_id: 1,
        });
        let groups = vec![FiredSpikeGroup {
            task_id: 7,
            fired_time: 0x1122_3344_5566_7788,
            tick_length: 1_000,
            tick: 5,
            spike_count: 17,
        }];
        let wire = exporter.export_fired_spikes(3, &groups).unwrap().unwrap();
        let expected = words_to_bytes(&[
            52,
            0,
            1,
            16,
            0,
            0x0001_0002,
            4,
            0x0301_0002,
            1,
            7,
            0x5566_7788,
            0x1122_3344,
            1_000,
            5,
            17,
        ]);
        assert_eq!(wire, expected);

        let message = Message::parse(&wire).unwrap();
        assert_eq!(
            decode_fired_spike_identity(&message).unwrap(),
            FiredSpikeIdentity {
                node: exporter.identity(),
                spike_type: 3,
            }
        );
        assert_eq!(
            message.payload().unwrap(),
            Payload::FiredSpike(FiredSpikeBody { groups })
        );
    }

    #[test]
    fn empty_exports_are_suppressed_and_type_16_node_id_is_bounded() {
        let exporter = StatisticsExporter::new(NodeIdentity {
            cluster_id: 1,
            board_id: 2,
            node_id: 256,
        });
        assert!(exporter.export_task_schedule(1, &[0]).unwrap().is_none());
        assert!(exporter.export_fired_spikes(0, &[]).unwrap().is_none());
        assert_eq!(
            exporter
                .export_fired_spikes(
                    0,
                    &[FiredSpikeGroup {
                        task_id: 1,
                        fired_time: 1,
                        tick_length: 1,
                        tick: 1,
                        spike_count: 1,
                    }]
                )
                .unwrap_err(),
            TelemetryError::FiredSpikeNodeIdTooWide(256)
        );
    }

    #[test]
    fn input_spike_statistics_follow_the_official_per_unit_shift() {
        let body = SpikeBody::new(vec![
            CommonBody::new(vec![
                DmaUnit::new(0, vec![1, 2, 3]),
                DmaUnit::new(1, vec![4, 5, 6]),
            ]),
            CommonBody::new(vec![]),
        ]);
        assert_eq!(
            input_spike_groups(7, 99, 3, 10, &body),
            vec![
                FiredSpikeGroup {
                    task_id: 7,
                    fired_time: 99,
                    tick_length: 3,
                    tick: 11,
                    spike_count: 2,
                },
                FiredSpikeGroup {
                    task_id: 7,
                    fired_time: 99,
                    tick_length: 3,
                    tick: 12,
                    spike_count: 0,
                },
            ]
        );
    }
}
