use std::fmt;

pub const MESSAGE_FIXED_HEADER_BYTES: usize = 24;
pub const COMMON_BODY_HEADER_BYTES: usize = 12;
pub const COMMON_UNIT_HEADER_BYTES: usize = 12;
pub const NODE_SYNC_TARGET_BYTES: usize = 20;
pub const HEARTBEAT_BODY_BYTES: usize = 56;
pub const TENSOR_GRAPH_TARGET_BYTES: usize = 12;
pub const FIRED_SPIKE_GROUP_BYTES: usize = 24;
pub const RUST_NODE_STATUS_FORMAT_VERSION: u32 = 2;
pub const RUST_NODE_STATUS_RECOVERY_REQUIRED: u32 = 1;
pub const RUST_NODE_TASK_STATUS_DEPLOYMENT_DIGEST_PRESENT: u32 = 1;
pub const RUST_DEPLOY_BATCH_FORMAT_VERSION: u32 = 1;
pub const RUST_DEPLOY_BATCH_MAX_MESSAGES: usize = 8;
pub const RUST_DEPLOY_STREAM_FORMAT_VERSION: u32 = 2;
pub const RUST_DEPLOY_STREAM_LEGACY_FORMAT_VERSION: u32 = 1;
pub const RUST_DEPLOY_STREAM_MAX_MESSAGES: usize = 8;
pub const RUST_DEPLOY_STREAM_MAX_UNITS: usize = 8;
pub const RUST_DEPLOY_STREAM_MAX_CHUNKS: usize = 8;
pub const RUST_DEPLOY_STREAM_MAX_DATA_BYTES: usize = 16 * 1024 * 1024;
pub const RUST_CACHED_DEPLOY_FORMAT_VERSION: u32 = 2;
pub const RUST_CACHED_DEPLOY_LEGACY_FORMAT_VERSION: u32 = 1;
pub const RUST_CACHED_DEPLOY_MAX_MESSAGES: usize = 8;
const RUST_NODE_STATUS_HEADER_BYTES: usize = 24;
const RUST_NODE_TASK_STATUS_HEADER_BYTES_V1: usize = 20;
const RUST_NODE_TASK_STATUS_HEADER_BYTES_V2: usize = 56;
const RUST_DEPLOY_BATCH_HEADER_BYTES: usize = 8;
const RUST_DEPLOY_BATCH_ENTRY_BYTES: usize = 8;
const RUST_DEPLOY_STREAM_HEADER_BYTES: usize = 24;
const RUST_DEPLOY_STREAM_BEGIN_ENTRY_V1_BYTES: usize = 48;
const RUST_DEPLOY_STREAM_BEGIN_ENTRY_BYTES: usize = 120;
const RUST_DEPLOY_STREAM_CACHE_IDENTITY_PRESENT: u32 = 1 << 0;
const RUST_DEPLOY_STREAM_UNIT_BYTES: usize = 16;
const RUST_DEPLOY_STREAM_DATA_CHUNK_BYTES: usize = 24;
const RUST_DEPLOY_STREAM_REPLY_ENTRY_BYTES: usize = 8;
const RUST_CACHED_DEPLOY_HEADER_BYTES: usize = 8;
const RUST_CACHED_DEPLOY_ENTRY_BYTES_V1: usize = 40;
const RUST_CACHED_DEPLOY_ENTRY_BYTES_V2: usize = 56;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum CmdType {
    Spk = 0,
    Read = 1,
    Write = 2,
    Deploy = 3,
    Reset = 4,
    SetTickLen = 5,
    Heartbeat = 6,
    Destroy = 7,
    NodeReply = 8,
    NodeReset = 9,
    NodeReboot = 10,
    NodeShutdown = 11,
    TensorComputationGraphDeploy = 12,
    Tensor = 13,
    NodeConfig = 14,
    ExportScheduledTask = 15,
    ExportFiredSpike = 16,
    /// Rust-to-Rust read-only extension; not part of the official 0-16 protocol.
    RustNodeStatus = 0x8000_0001,
    /// Rust-to-Rust explicit Deploy wave; not part of the official 0-16 protocol.
    RustDeployBatch = 0x8000_0002,
    /// Rust-to-Rust bounded Deploy stream; not part of the official 0-16 protocol.
    RustDeployStream = 0x8000_0003,
    /// Rust-to-Rust exact Deploy cache lookup; not part of the official 0-16 protocol.
    RustCachedDeploy = 0x8000_0004,
    Invalid = 0xffff_ffff,
}

impl TryFrom<u32> for CmdType {
    type Error = ProtocolError;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Spk),
            1 => Ok(Self::Read),
            2 => Ok(Self::Write),
            3 => Ok(Self::Deploy),
            4 => Ok(Self::Reset),
            5 => Ok(Self::SetTickLen),
            6 => Ok(Self::Heartbeat),
            7 => Ok(Self::Destroy),
            8 => Ok(Self::NodeReply),
            9 => Ok(Self::NodeReset),
            10 => Ok(Self::NodeReboot),
            11 => Ok(Self::NodeShutdown),
            12 => Ok(Self::TensorComputationGraphDeploy),
            13 => Ok(Self::Tensor),
            14 => Ok(Self::NodeConfig),
            15 => Ok(Self::ExportScheduledTask),
            16 => Ok(Self::ExportFiredSpike),
            0x8000_0001 => Ok(Self::RustNodeStatus),
            0x8000_0002 => Ok(Self::RustDeployBatch),
            0x8000_0003 => Ok(Self::RustDeployStream),
            0x8000_0004 => Ok(Self::RustCachedDeploy),
            0xffff_ffff => Ok(Self::Invalid),
            other => Err(ProtocolError::UnknownCommand(other)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum ErrorCode {
    Success = 0,
    InvalidArgument = 1,
    GeneralError = 2,
    FileNotFound = 3,
    PermissionDenied = 4,
    NetworkError = 5,
    StepError = 6,
    Timeout = 7,
    RescheduleNeeded = 8,
    RescheduleError = 9,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtocolError {
    TooShort {
        context: &'static str,
        need: usize,
        have: usize,
    },
    LengthMismatch {
        context: &'static str,
        declared: usize,
        actual: usize,
    },
    LengthOverflow(&'static str),
    InvalidLength {
        context: &'static str,
        value: u64,
    },
    InvalidValue {
        context: &'static str,
        value: u64,
    },
    UnknownCommand(u32),
    TrailingBytes {
        context: &'static str,
        count: usize,
    },
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooShort {
                context,
                need,
                have,
            } => {
                write!(f, "{context} is too short: need {need} bytes, have {have}")
            }
            Self::LengthMismatch {
                context,
                declared,
                actual,
            } => {
                write!(
                    f,
                    "{context} length mismatch: declared {declared}, actual {actual}"
                )
            }
            Self::LengthOverflow(context) => write!(f, "{context} length overflows usize"),
            Self::InvalidLength { context, value } => {
                write!(f, "{context} has invalid length {value}")
            }
            Self::InvalidValue { context, value } => {
                write!(f, "{context} has invalid value {value}")
            }
            Self::UnknownCommand(value) => write!(f, "unknown command type {value}"),
            Self::TrailingBytes { context, count } => {
                write!(f, "{context} has {count} trailing bytes")
            }
        }
    }
}

impl std::error::Error for ProtocolError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageHeader {
    /// Number of bytes after this field. Wire bytes are `total_length + 8`.
    pub total_length: u64,
    pub request_ids: Vec<u64>,
    pub cmd_type: CmdType,
    pub error_code: u32,
    pub board_node_id: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message<'a> {
    pub header: MessageHeader,
    pub body: &'a [u8],
}

impl<'a> Message<'a> {
    pub fn parse(bytes: &'a [u8]) -> Result<Self, ProtocolError> {
        require(bytes, MESSAGE_FIXED_HEADER_BYTES, "DrwMessage")?;
        let total_length = read_u64(bytes, 0, "DrwMessage.total_length")?;
        let actual_after_length = bytes.len() - 8;
        let declared = usize::try_from(total_length)
            .map_err(|_| ProtocolError::LengthOverflow("DrwMessage.total_length"))?;
        if declared != actual_after_length {
            return Err(ProtocolError::LengthMismatch {
                context: "DrwMessage.total_length (excluding its own 8 bytes)",
                declared,
                actual: actual_after_length,
            });
        }

        let request_id_num = read_u32(bytes, 8, "DrwMessage.request_id_num")? as usize;
        let request_bytes = request_id_num
            .checked_mul(8)
            .ok_or(ProtocolError::LengthOverflow("DrwMessage.request_id[]"))?;
        let body_offset = MESSAGE_FIXED_HEADER_BYTES
            .checked_add(request_bytes)
            .ok_or(ProtocolError::LengthOverflow("DrwMessage header"))?;
        require(bytes, body_offset, "DrwMessage request IDs")?;

        let mut request_ids = Vec::with_capacity(request_id_num);
        for index in 0..request_id_num {
            request_ids.push(read_u64(
                bytes,
                MESSAGE_FIXED_HEADER_BYTES + index * 8,
                "DrwMessage.request_id",
            )?);
        }

        Ok(Self {
            header: MessageHeader {
                total_length,
                request_ids,
                cmd_type: CmdType::try_from(read_u32(bytes, 12, "DrwMessage.cmdtype")?)?,
                error_code: read_u32(bytes, 16, "DrwMessage.error_code")?,
                board_node_id: read_u32(bytes, 20, "DrwMessage.board_node_id")?,
            },
            body: &bytes[body_offset..],
        })
    }

    pub fn request_id(&self) -> Option<u64> {
        self.header.request_ids.first().copied()
    }

    /// Matches `Command::init()` in the official ARM Node binary.
    pub fn task_id(&self) -> Option<u32> {
        self.request_id().map(task_id_from_request_id)
    }

    pub fn payload(&self) -> Result<Payload, ProtocolError> {
        match self.header.cmd_type {
            CmdType::Spk => Ok(Payload::Spike(SpikeBody::parse(self.body)?)),
            CmdType::Deploy => Ok(Payload::Deploy(DeployBody::parse(self.body)?)),
            CmdType::Heartbeat => Ok(Payload::Heartbeat(HeartbeatBody::parse(self.body)?)),
            CmdType::TensorComputationGraphDeploy => Ok(Payload::TensorComputationGraphDeploy(
                TensorComputationGraphBody::parse(self.body)?,
            )),
            CmdType::Tensor => Ok(Payload::Tensor(TensorBody::parse(self.body)?)),
            CmdType::NodeConfig => Ok(Payload::NodeConfig(NodeConfigBody::parse(self.body)?)),
            CmdType::ExportScheduledTask => {
                Ok(Payload::TaskSchedule(TaskScheduleBody::parse(self.body)?))
            }
            CmdType::ExportFiredSpike => Ok(Payload::FiredSpike(FiredSpikeBody::parse(self.body)?)),
            CmdType::RustNodeStatus if self.body.is_empty() => Ok(Payload::RustNodeStatusRequest),
            CmdType::RustNodeStatus => Ok(Payload::RustNodeStatus(RustNodeStatusBody::parse(
                self.body,
            )?)),
            CmdType::RustDeployStream => Ok(Payload::RustDeployStream(
                RustDeployStreamBody::parse(self.body)?,
            )),
            CmdType::RustCachedDeploy => Ok(Payload::RustCachedDeploy(
                RustCachedDeployBatch::parse(self.body)?,
            )),
            CmdType::NodeReset => {
                require_exact(self.body, 0, "node reset body")?;
                Ok(Payload::NodeReset)
            }
            CmdType::Destroy => {
                require(self.body, 4, "destroy body")?;
                if self.body.len() != 4 {
                    return Err(ProtocolError::TrailingBytes {
                        context: "destroy body",
                        count: self.body.len() - 4,
                    });
                }
                Ok(Payload::Destroy {
                    task_id: read_u32(self.body, 0, "destroy task_id")?,
                })
            }
            CmdType::Read
            | CmdType::Write
            | CmdType::Reset
            | CmdType::SetTickLen
            | CmdType::NodeReply => Ok(Payload::Common(CommonBody::parse(self.body)?)),
            _ => Ok(Payload::Raw(self.body.to_vec())),
        }
    }
}

pub fn task_id_from_request_id(request_id: u64) -> u32 {
    ((request_id >> 50) & 0x1fff) as u32
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustDeployBatch<'a> {
    pub messages: Vec<&'a [u8]>,
}

impl<'a> RustDeployBatch<'a> {
    pub fn parse(bytes: &'a [u8]) -> Result<Self, ProtocolError> {
        require(bytes, RUST_DEPLOY_BATCH_HEADER_BYTES, "RustDeployBatch")?;
        let format_version = read_u32(bytes, 0, "RustDeployBatch.format_version")?;
        if format_version != RUST_DEPLOY_BATCH_FORMAT_VERSION {
            return Err(ProtocolError::InvalidValue {
                context: "RustDeployBatch.format_version",
                value: u64::from(format_version),
            });
        }
        let message_count = read_u32(bytes, 4, "RustDeployBatch.message_count")? as usize;
        if !(1..=RUST_DEPLOY_BATCH_MAX_MESSAGES).contains(&message_count) {
            return Err(ProtocolError::InvalidValue {
                context: "RustDeployBatch.message_count",
                value: message_count as u64,
            });
        }

        let mut offset = RUST_DEPLOY_BATCH_HEADER_BYTES;
        let mut messages = Vec::with_capacity(message_count);
        for _ in 0..message_count {
            let length_offset = offset;
            offset = offset
                .checked_add(RUST_DEPLOY_BATCH_ENTRY_BYTES)
                .ok_or(ProtocolError::LengthOverflow("RustDeployBatch entry"))?;
            require(bytes, offset, "RustDeployBatch entry length")?;
            let message_length = usize::try_from(read_u64(
                bytes,
                length_offset,
                "RustDeployBatch.message_length",
            )?)
            .map_err(|_| ProtocolError::LengthOverflow("RustDeployBatch.message_length"))?;
            let message_end = offset
                .checked_add(message_length)
                .ok_or(ProtocolError::LengthOverflow("RustDeployBatch message"))?;
            require(bytes, message_end, "RustDeployBatch message")?;
            let message = &bytes[offset..message_end];
            Message::parse(message)?;
            messages.push(message);
            offset = message_end;
        }
        if offset != bytes.len() {
            return Err(ProtocolError::TrailingBytes {
                context: "RustDeployBatch",
                count: bytes.len() - offset,
            });
        }
        Ok(Self { messages })
    }
}

fn rust_deploy_batch_body_bytes<T: AsRef<[u8]>>(messages: &[T]) -> Result<usize, ProtocolError> {
    if !(1..=RUST_DEPLOY_BATCH_MAX_MESSAGES).contains(&messages.len()) {
        return Err(ProtocolError::InvalidValue {
            context: "RustDeployBatch.message_count",
            value: messages.len() as u64,
        });
    }
    messages
        .iter()
        .try_fold(RUST_DEPLOY_BATCH_HEADER_BYTES, |total, message| {
            let message = message.as_ref();
            Message::parse(message)?;
            total
                .checked_add(RUST_DEPLOY_BATCH_ENTRY_BYTES)
                .and_then(|value| value.checked_add(message.len()))
                .ok_or(ProtocolError::LengthOverflow("RustDeployBatch"))
        })
}

fn append_rust_deploy_batch<T: AsRef<[u8]>>(output: &mut Vec<u8>, messages: &[T]) {
    push_u32(output, RUST_DEPLOY_BATCH_FORMAT_VERSION);
    push_u32(output, messages.len() as u32);
    for message in messages {
        let message = message.as_ref();
        push_u64(output, message.len() as u64);
        output.extend_from_slice(message);
    }
}

pub fn encode_rust_deploy_batch<T: AsRef<[u8]>>(messages: &[T]) -> Result<Vec<u8>, ProtocolError> {
    let total_bytes = rust_deploy_batch_body_bytes(messages)?;
    let mut output = Vec::with_capacity(total_bytes);
    append_rust_deploy_batch(&mut output, messages);
    Ok(output)
}

pub fn encode_rust_deploy_batch_message<T: AsRef<[u8]>>(
    request_ids: &[u64],
    error_code: u32,
    board_node_id: u32,
    messages: &[T],
) -> Result<Vec<u8>, ProtocolError> {
    let body_bytes = rust_deploy_batch_body_bytes(messages)?;
    let total_bytes = request_ids
        .len()
        .checked_mul(8)
        .and_then(|request_bytes| MESSAGE_FIXED_HEADER_BYTES.checked_add(request_bytes))
        .and_then(|header_bytes| header_bytes.checked_add(body_bytes))
        .ok_or(ProtocolError::LengthOverflow("RustDeployBatch DrwMessage"))?;
    let mut output = Vec::with_capacity(total_bytes);
    push_u64(&mut output, (total_bytes - 8) as u64);
    push_u32(&mut output, request_ids.len() as u32);
    push_u32(&mut output, CmdType::RustDeployBatch as u32);
    push_u32(&mut output, error_code);
    push_u32(&mut output, board_node_id);
    for request_id in request_ids {
        push_u64(&mut output, *request_id);
    }
    append_rust_deploy_batch(&mut output, messages);
    Ok(output)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustCachedDeployEntry {
    pub request_ids: Vec<u64>,
    pub board_node_id: u32,
    pub cache_key: [u8; 32],
    /// Present for task-independent v2 template lookups. Legacy v1 entries use
    /// the exact task/body key and recover their original binding from Node.
    pub binding: Option<RustCachedDeployBinding>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct RustCachedDeployBinding {
    pub enable_dma_ports: Vec<u32>,
    pub disable_dma_ports: Vec<u32>,
    pub deploy_dma_ports: Vec<u32>,
    pub sync_targets: Vec<NodeSyncTarget>,
}

impl RustCachedDeployBinding {
    pub fn from_deploy(body: &DeployBody) -> Self {
        Self {
            enable_dma_ports: body
                .task_enable_flits
                .units
                .iter()
                .map(|unit| unit.dma_port)
                .collect(),
            disable_dma_ports: body
                .task_disable_flits
                .units
                .iter()
                .map(|unit| unit.dma_port)
                .collect(),
            deploy_dma_ports: body
                .task_deploy_flits
                .units
                .iter()
                .map(|unit| unit.dma_port)
                .collect(),
            sync_targets: body.sync_targets.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustCachedDeployBatch {
    pub entries: Vec<RustCachedDeployEntry>,
}

impl RustCachedDeployBatch {
    pub fn parse(bytes: &[u8]) -> Result<Self, ProtocolError> {
        require(bytes, RUST_CACHED_DEPLOY_HEADER_BYTES, "RustCachedDeploy")?;
        let version = read_u32(bytes, 0, "RustCachedDeploy.format_version")?;
        if version != RUST_CACHED_DEPLOY_LEGACY_FORMAT_VERSION
            && version != RUST_CACHED_DEPLOY_FORMAT_VERSION
        {
            return Err(ProtocolError::InvalidValue {
                context: "RustCachedDeploy.format_version",
                value: u64::from(version),
            });
        }
        let entry_count = read_u32(bytes, 4, "RustCachedDeploy.entry_count")? as usize;
        let minimum_entries = if version == RUST_CACHED_DEPLOY_LEGACY_FORMAT_VERSION {
            2
        } else {
            1
        };
        if !(minimum_entries..=RUST_CACHED_DEPLOY_MAX_MESSAGES).contains(&entry_count) {
            return Err(ProtocolError::InvalidValue {
                context: "RustCachedDeploy.entry_count",
                value: entry_count as u64,
            });
        }
        let mut offset = RUST_CACHED_DEPLOY_HEADER_BYTES;
        let mut entries = Vec::with_capacity(entry_count);
        for _ in 0..entry_count {
            let entry_bytes = if version == RUST_CACHED_DEPLOY_LEGACY_FORMAT_VERSION {
                RUST_CACHED_DEPLOY_ENTRY_BYTES_V1
            } else {
                RUST_CACHED_DEPLOY_ENTRY_BYTES_V2
            };
            let header_end = offset
                .checked_add(entry_bytes)
                .ok_or(ProtocolError::LengthOverflow("RustCachedDeploy entry"))?;
            require(bytes, header_end, "RustCachedDeploy entry")?;
            let board_node_id = read_u32(bytes, offset, "RustCachedDeploy.board_node_id")?;
            let request_id_count =
                read_u32(bytes, offset + 4, "RustCachedDeploy.request_id_count")? as usize;
            if request_id_count == 0 || request_id_count > RUST_CACHED_DEPLOY_MAX_MESSAGES {
                return Err(ProtocolError::InvalidValue {
                    context: "RustCachedDeploy.request_id_count",
                    value: request_id_count as u64,
                });
            }
            let mut cache_key = [0_u8; 32];
            cache_key.copy_from_slice(&bytes[offset + 8..offset + 40]);
            let binding = if version == RUST_CACHED_DEPLOY_FORMAT_VERSION {
                let enable_count =
                    read_u32(bytes, offset + 40, "RustCachedDeploy.enable_count")? as usize;
                let disable_count =
                    read_u32(bytes, offset + 44, "RustCachedDeploy.disable_count")? as usize;
                let deploy_count =
                    read_u32(bytes, offset + 48, "RustCachedDeploy.deploy_count")? as usize;
                let sync_count =
                    read_u32(bytes, offset + 52, "RustCachedDeploy.sync_count")? as usize;
                for (context, count) in [
                    ("RustCachedDeploy.enable_count", enable_count),
                    ("RustCachedDeploy.disable_count", disable_count),
                    ("RustCachedDeploy.deploy_count", deploy_count),
                ] {
                    if count > RUST_DEPLOY_STREAM_MAX_UNITS {
                        return Err(ProtocolError::InvalidValue {
                            context,
                            value: count as u64,
                        });
                    }
                }
                if sync_count > RUST_CACHED_DEPLOY_MAX_MESSAGES {
                    return Err(ProtocolError::InvalidValue {
                        context: "RustCachedDeploy.sync_count",
                        value: sync_count as u64,
                    });
                }
                Some((enable_count, disable_count, deploy_count, sync_count))
            } else {
                None
            };
            offset = header_end;
            let binding =
                if let Some((enable_count, disable_count, deploy_count, sync_count)) = binding {
                    let read_ports = |bytes: &[u8], offset: &mut usize, count: usize| {
                        let port_bytes = count
                            .checked_mul(4)
                            .ok_or(ProtocolError::LengthOverflow("RustCachedDeploy DMA ports"))?;
                        let end = offset
                            .checked_add(port_bytes)
                            .ok_or(ProtocolError::LengthOverflow("RustCachedDeploy DMA ports"))?;
                        require(bytes, end, "RustCachedDeploy DMA ports")?;
                        let ports = (0..count)
                            .map(|index| {
                                read_u32(bytes, *offset + index * 4, "RustCachedDeploy DMA port")
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        *offset = end;
                        Ok::<_, ProtocolError>(ports)
                    };
                    let enable_dma_ports = read_ports(bytes, &mut offset, enable_count)?;
                    let disable_dma_ports = read_ports(bytes, &mut offset, disable_count)?;
                    let deploy_dma_ports = read_ports(bytes, &mut offset, deploy_count)?;
                    let targets_bytes = sync_count.checked_mul(NODE_SYNC_TARGET_BYTES).ok_or(
                        ProtocolError::LengthOverflow("RustCachedDeploy sync targets"),
                    )?;
                    let targets_end =
                        offset
                            .checked_add(targets_bytes)
                            .ok_or(ProtocolError::LengthOverflow(
                                "RustCachedDeploy sync targets",
                            ))?;
                    require(bytes, targets_end, "RustCachedDeploy sync targets")?;
                    let mut sync_targets = Vec::with_capacity(sync_count);
                    for index in 0..sync_count {
                        let target_offset = offset + index * NODE_SYNC_TARGET_BYTES;
                        let mut dma_port = [0_u8; 8];
                        dma_port.copy_from_slice(&bytes[target_offset + 12..target_offset + 20]);
                        sync_targets.push(NodeSyncTarget {
                            sync_ip_addr: read_u32(
                                bytes,
                                target_offset,
                                "RustCachedDeploy.sync_ip_addr",
                            )?,
                            sync_port: read_u32(
                                bytes,
                                target_offset + 4,
                                "RustCachedDeploy.sync_port",
                            )?,
                            board_id: read_u16(
                                bytes,
                                target_offset + 8,
                                "RustCachedDeploy.sync_board_id",
                            )?,
                            node_id: read_u16(
                                bytes,
                                target_offset + 10,
                                "RustCachedDeploy.sync_node_id",
                            )?,
                            dma_port,
                        });
                    }
                    offset = targets_end;
                    Some(RustCachedDeployBinding {
                        enable_dma_ports,
                        disable_dma_ports,
                        deploy_dma_ports,
                        sync_targets,
                    })
                } else {
                    None
                };
            let ids_end = offset
                .checked_add(request_id_count.checked_mul(8).ok_or(
                    ProtocolError::LengthOverflow("RustCachedDeploy request IDs"),
                )?)
                .ok_or(ProtocolError::LengthOverflow(
                    "RustCachedDeploy request IDs",
                ))?;
            require(bytes, ids_end, "RustCachedDeploy request IDs")?;
            let mut request_ids = Vec::with_capacity(request_id_count);
            for index in 0..request_id_count {
                request_ids.push(read_u64(
                    bytes,
                    offset + index * 8,
                    "RustCachedDeploy.request_id",
                )?);
            }
            offset = ids_end;
            entries.push(RustCachedDeployEntry {
                request_ids,
                board_node_id,
                cache_key,
                binding,
            });
        }
        if offset != bytes.len() {
            return Err(ProtocolError::TrailingBytes {
                context: "RustCachedDeploy",
                count: bytes.len() - offset,
            });
        }
        Ok(Self { entries })
    }

    pub fn encode(&self) -> Result<Vec<u8>, ProtocolError> {
        let is_v2 = self.entries.iter().all(|entry| entry.binding.is_some());
        let is_v1 = self.entries.iter().all(|entry| entry.binding.is_none());
        if !is_v1 && !is_v2 {
            return Err(ProtocolError::InvalidValue {
                context: "RustCachedDeploy.mixed_format",
                value: self.entries.len() as u64,
            });
        }
        let minimum_entries = if is_v2 { 1 } else { 2 };
        if !(minimum_entries..=RUST_CACHED_DEPLOY_MAX_MESSAGES).contains(&self.entries.len()) {
            return Err(ProtocolError::InvalidValue {
                context: "RustCachedDeploy.entry_count",
                value: self.entries.len() as u64,
            });
        }
        let mut output = Vec::new();
        push_u32(
            &mut output,
            if is_v2 {
                RUST_CACHED_DEPLOY_FORMAT_VERSION
            } else {
                RUST_CACHED_DEPLOY_LEGACY_FORMAT_VERSION
            },
        );
        push_u32(&mut output, self.entries.len() as u32);
        for entry in &self.entries {
            if entry.request_ids.is_empty()
                || entry.request_ids.len() > RUST_CACHED_DEPLOY_MAX_MESSAGES
            {
                return Err(ProtocolError::InvalidValue {
                    context: "RustCachedDeploy.request_id_count",
                    value: entry.request_ids.len() as u64,
                });
            }
            push_u32(&mut output, entry.board_node_id);
            push_u32(&mut output, entry.request_ids.len() as u32);
            output.extend_from_slice(&entry.cache_key);
            if let Some(binding) = &entry.binding {
                for (context, count) in [
                    (
                        "RustCachedDeploy.enable_count",
                        binding.enable_dma_ports.len(),
                    ),
                    (
                        "RustCachedDeploy.disable_count",
                        binding.disable_dma_ports.len(),
                    ),
                    (
                        "RustCachedDeploy.deploy_count",
                        binding.deploy_dma_ports.len(),
                    ),
                ] {
                    if count > RUST_DEPLOY_STREAM_MAX_UNITS {
                        return Err(ProtocolError::InvalidValue {
                            context,
                            value: count as u64,
                        });
                    }
                }
                if binding.sync_targets.len() > RUST_CACHED_DEPLOY_MAX_MESSAGES {
                    return Err(ProtocolError::InvalidValue {
                        context: "RustCachedDeploy.sync_count",
                        value: binding.sync_targets.len() as u64,
                    });
                }
                push_u32(&mut output, binding.enable_dma_ports.len() as u32);
                push_u32(&mut output, binding.disable_dma_ports.len() as u32);
                push_u32(&mut output, binding.deploy_dma_ports.len() as u32);
                push_u32(&mut output, binding.sync_targets.len() as u32);
                for port in binding
                    .enable_dma_ports
                    .iter()
                    .chain(&binding.disable_dma_ports)
                    .chain(&binding.deploy_dma_ports)
                {
                    push_u32(&mut output, *port);
                }
                for target in &binding.sync_targets {
                    push_u32(&mut output, target.sync_ip_addr);
                    push_u32(&mut output, target.sync_port);
                    push_u16(&mut output, target.board_id);
                    push_u16(&mut output, target.node_id);
                    output.extend_from_slice(&target.dma_port);
                }
            }
            for request_id in &entry.request_ids {
                push_u64(&mut output, *request_id);
            }
        }
        Ok(output)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum RustDeployStreamOperation {
    Begin = 1,
    Data = 2,
    Commit = 3,
    Abort = 4,
}

impl TryFrom<u32> for RustDeployStreamOperation {
    type Error = ProtocolError;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Begin),
            2 => Ok(Self::Data),
            3 => Ok(Self::Commit),
            4 => Ok(Self::Abort),
            other => Err(ProtocolError::InvalidValue {
                context: "RustDeployStream.operation",
                value: u64::from(other),
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustDeployStreamUnit {
    pub dma_port: u32,
    pub flit_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustDeployStreamCacheIdentity {
    pub template_key: [u8; 32],
    pub legacy_key: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustDeployStreamEntry {
    pub request_ids: Vec<u64>,
    pub board_node_id: u32,
    pub cache_identity: Option<RustDeployStreamCacheIdentity>,
    pub task_enable_flits: CommonBody,
    pub task_disable_flits: CommonBody,
    pub deploy_units: Vec<RustDeployStreamUnit>,
    pub sync_targets: Vec<NodeSyncTarget>,
}

impl RustDeployStreamEntry {
    pub fn raw_body_bytes(&self) -> Result<u64, ProtocolError> {
        let enable_bytes = self.task_enable_flits.encode().len();
        let disable_bytes = self.task_disable_flits.encode().len();
        let deploy_bytes =
            self.deploy_units
                .iter()
                .try_fold(COMMON_BODY_HEADER_BYTES, |total, unit| {
                    let flit_count = usize::try_from(unit.flit_count)
                        .map_err(|_| ProtocolError::LengthOverflow("Deploy stream flit count"))?;
                    total
                        .checked_add(COMMON_UNIT_HEADER_BYTES)
                        .and_then(|value| {
                            flit_count
                                .checked_mul(4)
                                .and_then(|bytes| value.checked_add(bytes))
                        })
                        .ok_or(ProtocolError::LengthOverflow("Deploy stream body"))
                })?;
        let sync_bytes = self
            .sync_targets
            .len()
            .checked_mul(NODE_SYNC_TARGET_BYTES)
            .and_then(|value| value.checked_add(4))
            .ok_or(ProtocolError::LengthOverflow("Deploy stream sync targets"))?;
        let total = enable_bytes
            .checked_add(disable_bytes)
            .and_then(|value| value.checked_add(deploy_bytes))
            .and_then(|value| value.checked_add(sync_bytes))
            .ok_or(ProtocolError::LengthOverflow("Deploy stream body"))?;
        u64::try_from(total).map_err(|_| ProtocolError::LengthOverflow("Deploy stream body"))
    }

    fn validate(&self) -> Result<(), ProtocolError> {
        if self.request_ids.is_empty() || self.request_ids.len() > RUST_DEPLOY_STREAM_MAX_MESSAGES {
            return Err(ProtocolError::InvalidValue {
                context: "RustDeployStream.request_id_count",
                value: self.request_ids.len() as u64,
            });
        }
        if self.deploy_units.is_empty() || self.deploy_units.len() > RUST_DEPLOY_STREAM_MAX_UNITS {
            return Err(ProtocolError::InvalidValue {
                context: "RustDeployStream.deploy_unit_count",
                value: self.deploy_units.len() as u64,
            });
        }
        let mut ports = std::collections::BTreeSet::new();
        for unit in &self.deploy_units {
            if unit.flit_count == 0 || !ports.insert(unit.dma_port) {
                return Err(ProtocolError::InvalidValue {
                    context: "RustDeployStream.deploy_unit",
                    value: unit.flit_count,
                });
            }
        }
        self.raw_body_bytes()?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustDeployStreamBegin {
    pub stream_id: u64,
    pub entries: Vec<RustDeployStreamEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustDeployStreamChunk {
    pub message_index: u32,
    pub unit_index: u32,
    pub flit_offset: u64,
    pub flits: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustDeployStreamData {
    pub stream_id: u64,
    pub chunk_index: u32,
    pub chunks: Vec<RustDeployStreamChunk>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RustDeployStreamBody {
    Begin(RustDeployStreamBegin),
    Data(RustDeployStreamData),
    Commit { stream_id: u64 },
    Abort { stream_id: u64 },
}

impl RustDeployStreamBody {
    pub fn operation(&self) -> RustDeployStreamOperation {
        match self {
            Self::Begin(_) => RustDeployStreamOperation::Begin,
            Self::Data(_) => RustDeployStreamOperation::Data,
            Self::Commit { .. } => RustDeployStreamOperation::Commit,
            Self::Abort { .. } => RustDeployStreamOperation::Abort,
        }
    }

    pub fn stream_id(&self) -> u64 {
        match self {
            Self::Begin(begin) => begin.stream_id,
            Self::Data(data) => data.stream_id,
            Self::Commit { stream_id } | Self::Abort { stream_id } => *stream_id,
        }
    }

    pub fn parse(bytes: &[u8]) -> Result<Self, ProtocolError> {
        require(bytes, RUST_DEPLOY_STREAM_HEADER_BYTES, "RustDeployStream")?;
        let version = read_u32(bytes, 0, "RustDeployStream.format_version")?;
        if version != RUST_DEPLOY_STREAM_FORMAT_VERSION
            && version != RUST_DEPLOY_STREAM_LEGACY_FORMAT_VERSION
        {
            return Err(ProtocolError::InvalidValue {
                context: "RustDeployStream.format_version",
                value: u64::from(version),
            });
        }
        let operation =
            RustDeployStreamOperation::try_from(read_u32(bytes, 4, "RustDeployStream.operation")?)?;
        let stream_id = read_u64(bytes, 8, "RustDeployStream.stream_id")?;
        match operation {
            RustDeployStreamOperation::Begin => {
                parse_rust_deploy_stream_begin(bytes, stream_id, version)
            }
            RustDeployStreamOperation::Data => parse_rust_deploy_stream_data(bytes, stream_id),
            RustDeployStreamOperation::Commit | RustDeployStreamOperation::Abort => {
                require_exact(
                    bytes,
                    RUST_DEPLOY_STREAM_HEADER_BYTES,
                    "RustDeployStream control",
                )?;
                if read_u64(bytes, 16, "RustDeployStream.control_reserved")? != 0 {
                    return Err(ProtocolError::InvalidValue {
                        context: "RustDeployStream.control_reserved",
                        value: read_u64(bytes, 16, "RustDeployStream.control_reserved")?,
                    });
                }
                Ok(if operation == RustDeployStreamOperation::Commit {
                    Self::Commit { stream_id }
                } else {
                    Self::Abort { stream_id }
                })
            }
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>, ProtocolError> {
        match self {
            Self::Begin(begin) => encode_rust_deploy_stream_begin(begin),
            Self::Data(data) => encode_rust_deploy_stream_data(data),
            Self::Commit { stream_id } | Self::Abort { stream_id } => {
                let mut output = Vec::with_capacity(RUST_DEPLOY_STREAM_HEADER_BYTES);
                append_rust_deploy_stream_header(&mut output, self.operation(), *stream_id);
                push_u64(&mut output, 0);
                Ok(output)
            }
        }
    }
}

fn append_rust_deploy_stream_header(
    output: &mut Vec<u8>,
    operation: RustDeployStreamOperation,
    stream_id: u64,
) {
    push_u32(output, RUST_DEPLOY_STREAM_FORMAT_VERSION);
    push_u32(output, operation as u32);
    push_u64(output, stream_id);
}

fn parse_rust_deploy_stream_begin(
    bytes: &[u8],
    stream_id: u64,
    version: u32,
) -> Result<RustDeployStreamBody, ProtocolError> {
    let entry_count = read_u32(bytes, 16, "RustDeployStream.entry_count")? as usize;
    if !(2..=RUST_DEPLOY_STREAM_MAX_MESSAGES).contains(&entry_count) {
        return Err(ProtocolError::InvalidValue {
            context: "RustDeployStream.entry_count",
            value: entry_count as u64,
        });
    }
    if read_u32(bytes, 20, "RustDeployStream.begin_reserved")? != 0 {
        return Err(ProtocolError::InvalidValue {
            context: "RustDeployStream.begin_reserved",
            value: u64::from(read_u32(bytes, 20, "RustDeployStream.begin_reserved")?),
        });
    }

    let mut offset = RUST_DEPLOY_STREAM_HEADER_BYTES;
    let mut entries = Vec::with_capacity(entry_count);
    for _ in 0..entry_count {
        let entry_header_bytes = if version == RUST_DEPLOY_STREAM_LEGACY_FORMAT_VERSION {
            RUST_DEPLOY_STREAM_BEGIN_ENTRY_V1_BYTES
        } else {
            RUST_DEPLOY_STREAM_BEGIN_ENTRY_BYTES
        };
        let header_end =
            offset
                .checked_add(entry_header_bytes)
                .ok_or(ProtocolError::LengthOverflow(
                    "RustDeployStream begin entry",
                ))?;
        require(bytes, header_end, "RustDeployStream begin entry")?;
        let request_id_count =
            read_u32(bytes, offset, "RustDeployStream.request_id_count")? as usize;
        let unit_count =
            read_u32(bytes, offset + 4, "RustDeployStream.deploy_unit_count")? as usize;
        let board_node_id = read_u32(bytes, offset + 8, "RustDeployStream.board_node_id")?;
        let reserved = read_u32(bytes, offset + 12, "RustDeployStream.entry_reserved")?;
        if reserved != 0 {
            return Err(ProtocolError::InvalidValue {
                context: "RustDeployStream.entry_reserved",
                value: u64::from(reserved),
            });
        }
        let declared_raw_body = read_u64(bytes, offset + 16, "RustDeployStream.raw_body_bytes")?;
        let enable_bytes = usize::try_from(read_u64(
            bytes,
            offset + 24,
            "RustDeployStream.enable_body_bytes",
        )?)
        .map_err(|_| ProtocolError::LengthOverflow("RustDeployStream enable body"))?;
        let disable_bytes = usize::try_from(read_u64(
            bytes,
            offset + 32,
            "RustDeployStream.disable_body_bytes",
        )?)
        .map_err(|_| ProtocolError::LengthOverflow("RustDeployStream disable body"))?;
        let sync_target_count =
            read_u32(bytes, offset + 40, "RustDeployStream.sync_target_count")? as usize;
        if read_u32(bytes, offset + 44, "RustDeployStream.entry_reserved")? != 0 {
            return Err(ProtocolError::InvalidValue {
                context: "RustDeployStream.entry_reserved",
                value: u64::from(read_u32(
                    bytes,
                    offset + 44,
                    "RustDeployStream.entry_reserved",
                )?),
            });
        }
        let cache_identity = if version == RUST_DEPLOY_STREAM_FORMAT_VERSION {
            let flags = read_u32(bytes, offset + 48, "RustDeployStream.cache_identity_flags")?;
            let reserved = read_u32(
                bytes,
                offset + 52,
                "RustDeployStream.cache_identity_reserved",
            )?;
            if flags & !RUST_DEPLOY_STREAM_CACHE_IDENTITY_PRESENT != 0 || reserved != 0 {
                return Err(ProtocolError::InvalidValue {
                    context: "RustDeployStream.cache_identity_flags",
                    value: u64::from(flags | reserved),
                });
            }
            let mut template_key = [0_u8; 32];
            template_key.copy_from_slice(&bytes[offset + 56..offset + 88]);
            let mut legacy_key = [0_u8; 32];
            legacy_key.copy_from_slice(&bytes[offset + 88..offset + 120]);
            if flags & RUST_DEPLOY_STREAM_CACHE_IDENTITY_PRESENT != 0 {
                Some(RustDeployStreamCacheIdentity {
                    template_key,
                    legacy_key,
                })
            } else {
                if template_key != [0; 32] || legacy_key != [0; 32] {
                    return Err(ProtocolError::InvalidValue {
                        context: "RustDeployStream.absent_cache_identity",
                        value: 1,
                    });
                }
                None
            }
        } else {
            None
        };
        if request_id_count == 0
            || request_id_count > RUST_DEPLOY_STREAM_MAX_MESSAGES
            || unit_count == 0
            || unit_count > RUST_DEPLOY_STREAM_MAX_UNITS
        {
            return Err(ProtocolError::InvalidValue {
                context: "RustDeployStream begin entry counts",
                value: request_id_count.max(unit_count) as u64,
            });
        }
        offset = header_end;

        let request_bytes =
            request_id_count
                .checked_mul(8)
                .ok_or(ProtocolError::LengthOverflow(
                    "RustDeployStream request IDs",
                ))?;
        let request_end =
            offset
                .checked_add(request_bytes)
                .ok_or(ProtocolError::LengthOverflow(
                    "RustDeployStream request IDs",
                ))?;
        require(bytes, request_end, "RustDeployStream request IDs")?;
        let mut request_ids = Vec::with_capacity(request_id_count);
        for index in 0..request_id_count {
            request_ids.push(read_u64(
                bytes,
                offset + index * 8,
                "RustDeployStream.request_id",
            )?);
        }
        offset = request_end;

        let enable_end = offset
            .checked_add(enable_bytes)
            .ok_or(ProtocolError::LengthOverflow(
                "RustDeployStream enable body",
            ))?;
        require(bytes, enable_end, "RustDeployStream enable body")?;
        let task_enable_flits = CommonBody::parse(&bytes[offset..enable_end])?;
        offset = enable_end;
        let disable_end =
            offset
                .checked_add(disable_bytes)
                .ok_or(ProtocolError::LengthOverflow(
                    "RustDeployStream disable body",
                ))?;
        require(bytes, disable_end, "RustDeployStream disable body")?;
        let task_disable_flits = CommonBody::parse(&bytes[offset..disable_end])?;
        offset = disable_end;

        let mut deploy_units = Vec::with_capacity(unit_count);
        for _ in 0..unit_count {
            let unit_end = offset
                .checked_add(RUST_DEPLOY_STREAM_UNIT_BYTES)
                .ok_or(ProtocolError::LengthOverflow("RustDeployStream unit"))?;
            require(bytes, unit_end, "RustDeployStream unit")?;
            let dma_port = read_u32(bytes, offset, "RustDeployStream.dma_port")?;
            if read_u32(bytes, offset + 4, "RustDeployStream.unit_reserved")? != 0 {
                return Err(ProtocolError::InvalidValue {
                    context: "RustDeployStream.unit_reserved",
                    value: u64::from(read_u32(
                        bytes,
                        offset + 4,
                        "RustDeployStream.unit_reserved",
                    )?),
                });
            }
            deploy_units.push(RustDeployStreamUnit {
                dma_port,
                flit_count: read_u64(bytes, offset + 8, "RustDeployStream.flit_count")?,
            });
            offset = unit_end;
        }

        let target_bytes = sync_target_count
            .checked_mul(NODE_SYNC_TARGET_BYTES)
            .ok_or(ProtocolError::LengthOverflow(
                "RustDeployStream sync targets",
            ))?;
        let target_end = offset
            .checked_add(target_bytes)
            .ok_or(ProtocolError::LengthOverflow(
                "RustDeployStream sync targets",
            ))?;
        require(bytes, target_end, "RustDeployStream sync targets")?;
        let mut sync_targets = Vec::with_capacity(sync_target_count);
        for index in 0..sync_target_count {
            let target_offset = offset + index * NODE_SYNC_TARGET_BYTES;
            let mut dma_port = [0_u8; 8];
            dma_port.copy_from_slice(&bytes[target_offset + 12..target_offset + 20]);
            sync_targets.push(NodeSyncTarget {
                sync_ip_addr: read_u32(bytes, target_offset, "RustDeployStream.sync_ip_addr")?,
                sync_port: read_u32(bytes, target_offset + 4, "RustDeployStream.sync_port")?,
                board_id: read_u16(bytes, target_offset + 8, "RustDeployStream.board_id")?,
                node_id: read_u16(bytes, target_offset + 10, "RustDeployStream.node_id")?,
                dma_port,
            });
        }
        offset = target_end;

        let entry = RustDeployStreamEntry {
            request_ids,
            board_node_id,
            cache_identity,
            task_enable_flits,
            task_disable_flits,
            deploy_units,
            sync_targets,
        };
        entry.validate()?;
        if entry.raw_body_bytes()? != declared_raw_body {
            return Err(ProtocolError::LengthMismatch {
                context: "RustDeployStream raw Deploy body",
                declared: usize::try_from(declared_raw_body)
                    .map_err(|_| ProtocolError::LengthOverflow("RustDeployStream body"))?,
                actual: usize::try_from(entry.raw_body_bytes()?)
                    .map_err(|_| ProtocolError::LengthOverflow("RustDeployStream body"))?,
            });
        }
        entries.push(entry);
    }
    if offset != bytes.len() {
        return Err(ProtocolError::TrailingBytes {
            context: "RustDeployStream begin",
            count: bytes.len() - offset,
        });
    }
    Ok(RustDeployStreamBody::Begin(RustDeployStreamBegin {
        stream_id,
        entries,
    }))
}

fn parse_rust_deploy_stream_data(
    bytes: &[u8],
    stream_id: u64,
) -> Result<RustDeployStreamBody, ProtocolError> {
    if bytes.len() > RUST_DEPLOY_STREAM_MAX_DATA_BYTES {
        return Err(ProtocolError::InvalidLength {
            context: "RustDeployStream data body",
            value: bytes.len() as u64,
        });
    }
    let chunk_index = read_u32(bytes, 16, "RustDeployStream.chunk_index")?;
    let chunk_count = read_u32(bytes, 20, "RustDeployStream.chunk_count")? as usize;
    if !(1..=RUST_DEPLOY_STREAM_MAX_CHUNKS).contains(&chunk_count) {
        return Err(ProtocolError::InvalidValue {
            context: "RustDeployStream.chunk_count",
            value: chunk_count as u64,
        });
    }
    let mut offset = RUST_DEPLOY_STREAM_HEADER_BYTES;
    let mut chunks = Vec::with_capacity(chunk_count);
    for _ in 0..chunk_count {
        let header_end = offset
            .checked_add(RUST_DEPLOY_STREAM_DATA_CHUNK_BYTES)
            .ok_or(ProtocolError::LengthOverflow("RustDeployStream data chunk"))?;
        require(bytes, header_end, "RustDeployStream data chunk")?;
        let message_index = read_u32(bytes, offset, "RustDeployStream.message_index")?;
        let unit_index = read_u32(bytes, offset + 4, "RustDeployStream.unit_index")?;
        let flit_offset = read_u64(bytes, offset + 8, "RustDeployStream.flit_offset")?;
        let flit_count = usize::try_from(read_u64(
            bytes,
            offset + 16,
            "RustDeployStream.chunk_flit_count",
        )?)
        .map_err(|_| ProtocolError::LengthOverflow("RustDeployStream data flits"))?;
        if flit_count == 0 {
            return Err(ProtocolError::InvalidValue {
                context: "RustDeployStream.chunk_flit_count",
                value: 0,
            });
        }
        let data_end = header_end
            .checked_add(
                flit_count
                    .checked_mul(4)
                    .ok_or(ProtocolError::LengthOverflow("RustDeployStream data flits"))?,
            )
            .ok_or(ProtocolError::LengthOverflow("RustDeployStream data chunk"))?;
        require(bytes, data_end, "RustDeployStream data flits")?;
        let mut flits = Vec::with_capacity(flit_count);
        for index in 0..flit_count {
            flits.push(read_u32(
                bytes,
                header_end + index * 4,
                "RustDeployStream data flit",
            )?);
        }
        chunks.push(RustDeployStreamChunk {
            message_index,
            unit_index,
            flit_offset,
            flits,
        });
        offset = data_end;
    }
    if offset != bytes.len() {
        return Err(ProtocolError::TrailingBytes {
            context: "RustDeployStream data",
            count: bytes.len() - offset,
        });
    }
    Ok(RustDeployStreamBody::Data(RustDeployStreamData {
        stream_id,
        chunk_index,
        chunks,
    }))
}

fn encode_rust_deploy_stream_begin(
    begin: &RustDeployStreamBegin,
) -> Result<Vec<u8>, ProtocolError> {
    if !(2..=RUST_DEPLOY_STREAM_MAX_MESSAGES).contains(&begin.entries.len()) {
        return Err(ProtocolError::InvalidValue {
            context: "RustDeployStream.entry_count",
            value: begin.entries.len() as u64,
        });
    }
    let mut output = Vec::new();
    append_rust_deploy_stream_header(
        &mut output,
        RustDeployStreamOperation::Begin,
        begin.stream_id,
    );
    push_u32(&mut output, begin.entries.len() as u32);
    push_u32(&mut output, 0);
    for entry in &begin.entries {
        entry.validate()?;
        let enable = entry.task_enable_flits.encode();
        let disable = entry.task_disable_flits.encode();
        push_u32(&mut output, entry.request_ids.len() as u32);
        push_u32(&mut output, entry.deploy_units.len() as u32);
        push_u32(&mut output, entry.board_node_id);
        push_u32(&mut output, 0);
        push_u64(&mut output, entry.raw_body_bytes()?);
        push_u64(&mut output, enable.len() as u64);
        push_u64(&mut output, disable.len() as u64);
        push_u32(&mut output, entry.sync_targets.len() as u32);
        push_u32(&mut output, 0);
        if let Some(identity) = &entry.cache_identity {
            push_u32(&mut output, RUST_DEPLOY_STREAM_CACHE_IDENTITY_PRESENT);
            push_u32(&mut output, 0);
            output.extend_from_slice(&identity.template_key);
            output.extend_from_slice(&identity.legacy_key);
        } else {
            push_u32(&mut output, 0);
            push_u32(&mut output, 0);
            output.extend_from_slice(&[0; 64]);
        }
        for request_id in &entry.request_ids {
            push_u64(&mut output, *request_id);
        }
        output.extend_from_slice(&enable);
        output.extend_from_slice(&disable);
        for unit in &entry.deploy_units {
            push_u32(&mut output, unit.dma_port);
            push_u32(&mut output, 0);
            push_u64(&mut output, unit.flit_count);
        }
        append_sync_targets(&mut output, &entry.sync_targets);
    }
    Ok(output)
}

fn encode_rust_deploy_stream_data(data: &RustDeployStreamData) -> Result<Vec<u8>, ProtocolError> {
    if !(1..=RUST_DEPLOY_STREAM_MAX_CHUNKS).contains(&data.chunks.len()) {
        return Err(ProtocolError::InvalidValue {
            context: "RustDeployStream.chunk_count",
            value: data.chunks.len() as u64,
        });
    }
    let total_bytes =
        data.chunks
            .iter()
            .try_fold(RUST_DEPLOY_STREAM_HEADER_BYTES, |total, chunk| {
                if chunk.flits.is_empty() {
                    return Err(ProtocolError::InvalidValue {
                        context: "RustDeployStream.chunk_flit_count",
                        value: 0,
                    });
                }
                total
                    .checked_add(RUST_DEPLOY_STREAM_DATA_CHUNK_BYTES)
                    .and_then(|value| {
                        chunk
                            .flits
                            .len()
                            .checked_mul(4)
                            .and_then(|bytes| value.checked_add(bytes))
                    })
                    .ok_or(ProtocolError::LengthOverflow("RustDeployStream data"))
            })?;
    if total_bytes > RUST_DEPLOY_STREAM_MAX_DATA_BYTES {
        return Err(ProtocolError::InvalidLength {
            context: "RustDeployStream data body",
            value: total_bytes as u64,
        });
    }
    let mut output = Vec::with_capacity(total_bytes);
    append_rust_deploy_stream_header(&mut output, RustDeployStreamOperation::Data, data.stream_id);
    push_u32(&mut output, data.chunk_index);
    push_u32(&mut output, data.chunks.len() as u32);
    for chunk in &data.chunks {
        push_u32(&mut output, chunk.message_index);
        push_u32(&mut output, chunk.unit_index);
        push_u64(&mut output, chunk.flit_offset);
        push_u64(&mut output, chunk.flits.len() as u64);
        for flit in &chunk.flits {
            push_u32(&mut output, *flit);
        }
    }
    Ok(output)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustDeployStreamReply<'a> {
    pub operation: RustDeployStreamOperation,
    pub stream_id: u64,
    pub messages: Vec<&'a [u8]>,
}

impl<'a> RustDeployStreamReply<'a> {
    pub fn parse(bytes: &'a [u8]) -> Result<Self, ProtocolError> {
        require(
            bytes,
            RUST_DEPLOY_STREAM_HEADER_BYTES,
            "RustDeployStream reply",
        )?;
        let version = read_u32(bytes, 0, "RustDeployStream reply version")?;
        if version != RUST_DEPLOY_STREAM_FORMAT_VERSION
            && version != RUST_DEPLOY_STREAM_LEGACY_FORMAT_VERSION
        {
            return Err(ProtocolError::InvalidValue {
                context: "RustDeployStream reply version",
                value: u64::from(version),
            });
        }
        let operation = RustDeployStreamOperation::try_from(read_u32(
            bytes,
            4,
            "RustDeployStream reply operation",
        )?)?;
        let stream_id = read_u64(bytes, 8, "RustDeployStream reply stream_id")?;
        let message_count = read_u32(bytes, 16, "RustDeployStream reply message_count")? as usize;
        if read_u32(bytes, 20, "RustDeployStream reply reserved")? != 0 {
            return Err(ProtocolError::InvalidValue {
                context: "RustDeployStream reply reserved",
                value: u64::from(read_u32(bytes, 20, "RustDeployStream reply reserved")?),
            });
        }
        if operation == RustDeployStreamOperation::Commit {
            if !(2..=RUST_DEPLOY_STREAM_MAX_MESSAGES).contains(&message_count) {
                return Err(ProtocolError::InvalidValue {
                    context: "RustDeployStream reply message_count",
                    value: message_count as u64,
                });
            }
        } else if message_count != 0 {
            return Err(ProtocolError::InvalidValue {
                context: "RustDeployStream ack message_count",
                value: message_count as u64,
            });
        }
        let mut offset = RUST_DEPLOY_STREAM_HEADER_BYTES;
        let mut messages = Vec::with_capacity(message_count);
        for _ in 0..message_count {
            let length_end = offset
                .checked_add(RUST_DEPLOY_STREAM_REPLY_ENTRY_BYTES)
                .ok_or(ProtocolError::LengthOverflow(
                    "RustDeployStream reply entry",
                ))?;
            require(bytes, length_end, "RustDeployStream reply entry")?;
            let message_bytes = usize::try_from(read_u64(
                bytes,
                offset,
                "RustDeployStream reply message length",
            )?)
            .map_err(|_| ProtocolError::LengthOverflow("RustDeployStream reply message"))?;
            let message_end =
                length_end
                    .checked_add(message_bytes)
                    .ok_or(ProtocolError::LengthOverflow(
                        "RustDeployStream reply message",
                    ))?;
            require(bytes, message_end, "RustDeployStream reply message")?;
            Message::parse(&bytes[length_end..message_end])?;
            messages.push(&bytes[length_end..message_end]);
            offset = message_end;
        }
        if offset != bytes.len() {
            return Err(ProtocolError::TrailingBytes {
                context: "RustDeployStream reply",
                count: bytes.len() - offset,
            });
        }
        Ok(Self {
            operation,
            stream_id,
            messages,
        })
    }
}

pub fn encode_rust_deploy_stream_reply<T: AsRef<[u8]>>(
    operation: RustDeployStreamOperation,
    stream_id: u64,
    messages: &[T],
) -> Result<Vec<u8>, ProtocolError> {
    if operation == RustDeployStreamOperation::Commit {
        if !(2..=RUST_DEPLOY_STREAM_MAX_MESSAGES).contains(&messages.len()) {
            return Err(ProtocolError::InvalidValue {
                context: "RustDeployStream reply message_count",
                value: messages.len() as u64,
            });
        }
    } else if !messages.is_empty() {
        return Err(ProtocolError::InvalidValue {
            context: "RustDeployStream ack message_count",
            value: messages.len() as u64,
        });
    }
    let mut output = Vec::new();
    push_u32(&mut output, RUST_DEPLOY_STREAM_LEGACY_FORMAT_VERSION);
    push_u32(&mut output, operation as u32);
    push_u64(&mut output, stream_id);
    push_u32(&mut output, messages.len() as u32);
    push_u32(&mut output, 0);
    for message in messages {
        let message = message.as_ref();
        Message::parse(message)?;
        push_u64(&mut output, message.len() as u64);
        output.extend_from_slice(message);
    }
    Ok(output)
}

fn append_sync_targets(output: &mut Vec<u8>, sync_targets: &[NodeSyncTarget]) {
    for target in sync_targets {
        push_u32(output, target.sync_ip_addr);
        push_u32(output, target.sync_port);
        push_u16(output, target.board_id);
        push_u16(output, target.node_id);
        output.extend_from_slice(&target.dma_port);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Payload {
    Spike(SpikeBody),
    Deploy(DeployBody),
    Common(CommonBody),
    Heartbeat(HeartbeatBody),
    TensorComputationGraphDeploy(TensorComputationGraphBody),
    Tensor(TensorBody),
    NodeConfig(NodeConfigBody),
    TaskSchedule(TaskScheduleBody),
    FiredSpike(FiredSpikeBody),
    RustNodeStatusRequest,
    RustNodeStatus(RustNodeStatusBody),
    RustDeployStream(RustDeployStreamBody),
    RustCachedDeploy(RustCachedDeployBatch),
    NodeReset,
    Destroy { task_id: u32 },
    Raw(Vec<u8>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustNodeTaskStatus {
    pub task_id: u32,
    pub deploy_commands: u32,
    pub time_parity: u32,
    pub sync_target_count: u32,
    pub deployment_digest: Option<[u8; 32]>,
    pub tick_length_flits: Vec<(u32, u32)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustNodeStatusBody {
    pub format_version: u32,
    pub flags: u32,
    pub runtime_epoch: u64,
    pub current_time_parity: u32,
    pub tasks: Vec<RustNodeTaskStatus>,
}

impl RustNodeStatusBody {
    pub fn parse(bytes: &[u8]) -> Result<Self, ProtocolError> {
        require(
            bytes,
            RUST_NODE_STATUS_HEADER_BYTES,
            "Rust Node status body",
        )?;
        let format_version = read_u32(bytes, 0, "Rust Node status format version")?;
        if !matches!(format_version, 1 | RUST_NODE_STATUS_FORMAT_VERSION) {
            return Err(ProtocolError::InvalidValue {
                context: "Rust Node status format version",
                value: u64::from(format_version),
            });
        }
        let task_count = read_u32(bytes, 20, "Rust Node status task count")? as usize;
        let task_header_bytes = match format_version {
            1 => RUST_NODE_TASK_STATUS_HEADER_BYTES_V1,
            RUST_NODE_STATUS_FORMAT_VERSION => RUST_NODE_TASK_STATUS_HEADER_BYTES_V2,
            _ => unreachable!("format version was validated"),
        };
        let mut offset = RUST_NODE_STATUS_HEADER_BYTES;
        let mut tasks = Vec::with_capacity(task_count);
        for _ in 0..task_count {
            require(
                bytes,
                offset
                    .checked_add(task_header_bytes)
                    .ok_or(ProtocolError::LengthOverflow("Rust Node task status"))?,
                "Rust Node task status",
            )?;
            let tick_count =
                read_u32(bytes, offset + 16, "Rust Node task tick-length count")? as usize;
            let tick_bytes = tick_count
                .checked_mul(8)
                .ok_or(ProtocolError::LengthOverflow(
                    "Rust Node task tick-length entries",
                ))?;
            let record_end = offset
                .checked_add(task_header_bytes)
                .and_then(|value| value.checked_add(tick_bytes))
                .ok_or(ProtocolError::LengthOverflow("Rust Node task status"))?;
            require(bytes, record_end, "Rust Node task status")?;
            let mut tick_length_flits = Vec::with_capacity(tick_count);
            for index in 0..tick_count {
                let tick_offset = offset + task_header_bytes + index * 8;
                tick_length_flits.push((
                    read_u32(bytes, tick_offset, "Rust Node task tick-length port")?,
                    read_u32(bytes, tick_offset + 4, "Rust Node task tick-length flit")?,
                ));
            }
            let deployment_digest = if format_version == RUST_NODE_STATUS_FORMAT_VERSION {
                let identity_flags = read_u32(
                    bytes,
                    offset + RUST_NODE_TASK_STATUS_HEADER_BYTES_V1,
                    "Rust Node task identity flags",
                )?;
                if identity_flags & !RUST_NODE_TASK_STATUS_DEPLOYMENT_DIGEST_PRESENT != 0 {
                    return Err(ProtocolError::InvalidValue {
                        context: "Rust Node task identity flags",
                        value: u64::from(identity_flags),
                    });
                }
                if identity_flags & RUST_NODE_TASK_STATUS_DEPLOYMENT_DIGEST_PRESENT != 0 {
                    Some(
                        bytes[offset + 24..offset + RUST_NODE_TASK_STATUS_HEADER_BYTES_V2]
                            .try_into()
                            .expect("v2 task status digest is 32 bytes"),
                    )
                } else {
                    None
                }
            } else {
                None
            };
            tasks.push(RustNodeTaskStatus {
                task_id: read_u32(bytes, offset, "Rust Node status task ID")?,
                deploy_commands: read_u32(bytes, offset + 4, "Rust Node deploy count")?,
                time_parity: read_u32(bytes, offset + 8, "Rust Node task time parity")?,
                sync_target_count: read_u32(bytes, offset + 12, "Rust Node sync target count")?,
                deployment_digest,
                tick_length_flits,
            });
            offset = record_end;
        }
        if offset != bytes.len() {
            return Err(ProtocolError::TrailingBytes {
                context: "Rust Node status body",
                count: bytes.len() - offset,
            });
        }
        Ok(Self {
            format_version,
            flags: read_u32(bytes, 4, "Rust Node status flags")?,
            runtime_epoch: read_u64(bytes, 8, "Rust Node runtime epoch")?,
            current_time_parity: read_u32(bytes, 16, "Rust Node current time parity")?,
            tasks,
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut tasks = self.tasks.clone();
        tasks.sort_by_key(|task| task.task_id);
        let tick_count = tasks
            .iter()
            .map(|task| task.tick_length_flits.len())
            .sum::<usize>();
        let mut output = Vec::with_capacity(
            RUST_NODE_STATUS_HEADER_BYTES
                + tasks.len() * RUST_NODE_TASK_STATUS_HEADER_BYTES_V2
                + tick_count * 8,
        );
        push_u32(&mut output, RUST_NODE_STATUS_FORMAT_VERSION);
        push_u32(&mut output, self.flags);
        push_u64(&mut output, self.runtime_epoch);
        push_u32(&mut output, self.current_time_parity);
        push_u32(&mut output, tasks.len() as u32);
        for task in tasks {
            let mut tick_length_flits = task.tick_length_flits;
            tick_length_flits.sort_by_key(|(port, _)| *port);
            push_u32(&mut output, task.task_id);
            push_u32(&mut output, task.deploy_commands);
            push_u32(&mut output, task.time_parity);
            push_u32(&mut output, task.sync_target_count);
            push_u32(&mut output, tick_length_flits.len() as u32);
            push_u32(
                &mut output,
                if task.deployment_digest.is_some() {
                    RUST_NODE_TASK_STATUS_DEPLOYMENT_DIGEST_PRESENT
                } else {
                    0
                },
            );
            output.extend_from_slice(&task.deployment_digest.unwrap_or([0; 32]));
            for (port, flit) in tick_length_flits {
                push_u32(&mut output, port);
                push_u32(&mut output, flit);
            }
        }
        output
    }

    pub fn recovery_required(&self) -> bool {
        self.flags & RUST_NODE_STATUS_RECOVERY_REQUIRED != 0
    }
}

/// Bytes following the heartbeat request ID. In the packed C structure the
/// request ID is the first eight bytes and overlaps `DrwMessage.request_id[0]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeartbeatBody {
    pub total_cores: u32,
    pub remaining_cores: u32,
    pub board_id: u16,
    pub node_id: u16,
    pub control_ip: [u8; 4],
    pub control_mac: [u8; 8],
    pub high_speed_ip: [u8; 4],
    pub high_speed_mac: [u8; 8],
    pub receiver_port: u16,
    pub node_x: u8,
    pub node_y: u8,
    pub chip_x: u8,
    pub chip_y: u8,
    pub core_x: u8,
    pub core_y: u8,
    pub io_channels: [u8; 8],
    pub io_channel_count: u8,
    pub reserved: [u8; 3],
}

impl HeartbeatBody {
    pub fn parse(bytes: &[u8]) -> Result<Self, ProtocolError> {
        require_exact(bytes, HEARTBEAT_BODY_BYTES, "heartbeat body")?;
        let mut control_ip = [0_u8; 4];
        control_ip.copy_from_slice(&bytes[12..16]);
        let mut control_mac = [0_u8; 8];
        control_mac.copy_from_slice(&bytes[16..24]);
        let mut high_speed_ip = [0_u8; 4];
        high_speed_ip.copy_from_slice(&bytes[24..28]);
        let mut high_speed_mac = [0_u8; 8];
        high_speed_mac.copy_from_slice(&bytes[28..36]);
        let mut io_channels = [0_u8; 8];
        io_channels.copy_from_slice(&bytes[44..52]);
        let mut reserved = [0_u8; 3];
        reserved.copy_from_slice(&bytes[53..56]);

        Ok(Self {
            total_cores: read_u32(bytes, 0, "heartbeat total cores")?,
            remaining_cores: read_u32(bytes, 4, "heartbeat remaining cores")?,
            board_id: read_u16(bytes, 8, "heartbeat board_id")?,
            node_id: read_u16(bytes, 10, "heartbeat node_id")?,
            control_ip,
            control_mac,
            high_speed_ip,
            high_speed_mac,
            receiver_port: read_u16(bytes, 36, "heartbeat receiver port")?,
            node_x: bytes[38],
            node_y: bytes[39],
            chip_x: bytes[40],
            chip_y: bytes[41],
            core_x: bytes[42],
            core_y: bytes[43],
            io_channels,
            io_channel_count: bytes[52],
            reserved,
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut output = Vec::with_capacity(HEARTBEAT_BODY_BYTES);
        push_u32(&mut output, self.total_cores);
        push_u32(&mut output, self.remaining_cores);
        push_u16(&mut output, self.board_id);
        push_u16(&mut output, self.node_id);
        output.extend_from_slice(&self.control_ip);
        output.extend_from_slice(&self.control_mac);
        output.extend_from_slice(&self.high_speed_ip);
        output.extend_from_slice(&self.high_speed_mac);
        push_u16(&mut output, self.receiver_port);
        output.extend_from_slice(&[
            self.node_x,
            self.node_y,
            self.chip_x,
            self.chip_y,
            self.core_x,
            self.core_y,
        ]);
        output.extend_from_slice(&self.io_channels);
        output.push(self.io_channel_count);
        output.extend_from_slice(&self.reserved);
        output
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TensorComputationGraphTarget {
    pub ip: u32,
    pub port: u32,
    pub board_id: u16,
    pub node_id: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TensorComputationGraphBody {
    pub input_channel: u32,
    pub output_channel: u32,
    pub targets: Vec<TensorComputationGraphTarget>,
}

impl TensorComputationGraphBody {
    pub fn parse(bytes: &[u8]) -> Result<Self, ProtocolError> {
        require(bytes, 12, "tensor computation graph body")?;
        let target_count = read_u32(bytes, 8, "tensor graph target count")? as usize;
        let expected = 12_usize
            .checked_add(
                target_count
                    .checked_mul(TENSOR_GRAPH_TARGET_BYTES)
                    .ok_or(ProtocolError::LengthOverflow("tensor graph targets"))?,
            )
            .ok_or(ProtocolError::LengthOverflow("tensor graph body"))?;
        require_exact(bytes, expected, "tensor computation graph body")?;

        let mut targets = Vec::with_capacity(target_count);
        for index in 0..target_count {
            let offset = 12 + index * TENSOR_GRAPH_TARGET_BYTES;
            targets.push(TensorComputationGraphTarget {
                ip: read_u32(bytes, offset, "tensor graph target ip")?,
                port: read_u32(bytes, offset + 4, "tensor graph target port")?,
                board_id: read_u16(bytes, offset + 8, "tensor graph target board_id")?,
                node_id: read_u16(bytes, offset + 10, "tensor graph target node_id")?,
            });
        }
        Ok(Self {
            input_channel: read_u32(bytes, 0, "tensor graph input channel")?,
            output_channel: read_u32(bytes, 4, "tensor graph output channel")?,
            targets,
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut output = Vec::with_capacity(12 + self.targets.len() * TENSOR_GRAPH_TARGET_BYTES);
        push_u32(&mut output, self.input_channel);
        push_u32(&mut output, self.output_channel);
        push_u32(&mut output, self.targets.len() as u32);
        for target in &self.targets {
            push_u32(&mut output, target.ip);
            push_u32(&mut output, target.port);
            push_u16(&mut output, target.board_id);
            push_u16(&mut output, target.node_id);
        }
        output
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TensorBody {
    /// Number of following `u32` words, matching `ExportTensorMsgBody` in the
    /// official Cluster binary.
    pub data_length: u32,
    pub data: Vec<u32>,
}

impl TensorBody {
    pub fn new(data: Vec<u32>) -> Self {
        Self {
            data_length: data.len() as u32,
            data,
        }
    }

    pub fn parse(bytes: &[u8]) -> Result<Self, ProtocolError> {
        require(bytes, 4, "tensor body")?;
        if !(bytes.len() - 4).is_multiple_of(4) {
            return Err(ProtocolError::InvalidLength {
                context: "tensor data bytes",
                value: (bytes.len() - 4) as u64,
            });
        }
        let word_count = (bytes.len() - 4) / 4;
        let declared = read_u32(bytes, 0, "tensor data length")? as usize;
        if declared != word_count {
            return Err(ProtocolError::LengthMismatch {
                context: "tensor data words",
                declared,
                actual: word_count,
            });
        }
        let mut data = Vec::with_capacity(word_count);
        for index in 0..word_count {
            data.push(read_u32(bytes, 4 + index * 4, "tensor data")?);
        }
        Ok(Self {
            data_length: declared as u32,
            data,
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut output = Vec::with_capacity(4 + self.data.len() * 4);
        push_u32(&mut output, self.data.len() as u32);
        for word in &self.data {
            push_u32(&mut output, *word);
        }
        output
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeConfigBody {
    pub config_type: u32,
    pub port: u32,
    pub ip: u32,
    pub cluster_id: u32,
}

impl NodeConfigBody {
    pub fn parse(bytes: &[u8]) -> Result<Self, ProtocolError> {
        require_exact(bytes, 16, "node config body")?;
        Ok(Self {
            config_type: read_u32(bytes, 0, "node config type")?,
            port: read_u32(bytes, 4, "node config port")?,
            ip: read_u32(bytes, 8, "node config ip")?,
            cluster_id: read_u32(bytes, 12, "node config cluster_id")?,
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut output = Vec::with_capacity(16);
        push_u32(&mut output, self.config_type);
        push_u32(&mut output, self.port);
        push_u32(&mut output, self.ip);
        push_u32(&mut output, self.cluster_id);
        output
    }
}

/// Type 15 body after the single request ID. The official packer stores
/// cluster/board/node identity in that request ID, not in this body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskScheduleBody {
    pub scheduled_time: u64,
    pub task_ids: Vec<u32>,
}

impl TaskScheduleBody {
    pub fn parse(bytes: &[u8]) -> Result<Self, ProtocolError> {
        require(bytes, 12, "task schedule body")?;
        let task_count = read_u32(bytes, 8, "task schedule count")? as usize;
        let expected = 12_usize
            .checked_add(
                task_count
                    .checked_mul(4)
                    .ok_or(ProtocolError::LengthOverflow("scheduled task IDs"))?,
            )
            .ok_or(ProtocolError::LengthOverflow("task schedule body"))?;
        require_exact(bytes, expected, "task schedule body")?;
        let mut task_ids = Vec::with_capacity(task_count);
        for index in 0..task_count {
            task_ids.push(read_u32(bytes, 12 + index * 4, "scheduled task ID")?);
        }
        Ok(Self {
            scheduled_time: read_u64(bytes, 0, "task schedule time")?,
            task_ids,
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut output = Vec::with_capacity(12 + self.task_ids.len() * 4);
        push_u64(&mut output, self.scheduled_time);
        push_u32(&mut output, self.task_ids.len() as u32);
        for task_id in &self.task_ids {
            push_u32(&mut output, *task_id);
        }
        output
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FiredSpikeGroup {
    pub task_id: u32,
    pub fired_time: u64,
    pub tick_length: u32,
    pub tick: u32,
    pub spike_count: u32,
}

/// Type 16 body after the single request ID. The request ID carries the Node
/// identity and spike type used by the official exporter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FiredSpikeBody {
    pub groups: Vec<FiredSpikeGroup>,
}

impl FiredSpikeBody {
    pub fn parse(bytes: &[u8]) -> Result<Self, ProtocolError> {
        require(bytes, 4, "fired spike body")?;
        let group_count = read_u32(bytes, 0, "fired spike group count")? as usize;
        let expected = 4_usize
            .checked_add(
                group_count
                    .checked_mul(FIRED_SPIKE_GROUP_BYTES)
                    .ok_or(ProtocolError::LengthOverflow("fired spike groups"))?,
            )
            .ok_or(ProtocolError::LengthOverflow("fired spike body"))?;
        require_exact(bytes, expected, "fired spike body")?;

        let mut groups = Vec::with_capacity(group_count);
        for index in 0..group_count {
            let offset = 4 + index * FIRED_SPIKE_GROUP_BYTES;
            groups.push(FiredSpikeGroup {
                task_id: read_u32(bytes, offset, "fired spike task_id")?,
                fired_time: read_u64(bytes, offset + 4, "fired spike time")?,
                tick_length: read_u32(bytes, offset + 12, "fired spike tick length")?,
                tick: read_u32(bytes, offset + 16, "fired spike tick")?,
                spike_count: read_u32(bytes, offset + 20, "fired spike count")?,
            });
        }
        Ok(Self { groups })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut output = Vec::with_capacity(4 + self.groups.len() * FIRED_SPIKE_GROUP_BYTES);
        push_u32(&mut output, self.groups.len() as u32);
        for group in &self.groups {
            push_u32(&mut output, group.task_id);
            push_u64(&mut output, group.fired_time);
            push_u32(&mut output, group.tick_length);
            push_u32(&mut output, group.tick);
            push_u32(&mut output, group.spike_count);
        }
        output
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DmaUnit {
    /// Count of 32-bit flits on the wire.
    pub dma_flits_length: u64,
    pub dma_port: u32,
    pub flits: Vec<u32>,
}

impl DmaUnit {
    pub fn new(dma_port: u32, flits: Vec<u32>) -> Self {
        Self {
            dma_flits_length: flits.len() as u64,
            dma_port,
            flits,
        }
    }

    fn encode_into(&self, output: &mut Vec<u8>) {
        push_u64(output, self.flits.len() as u64);
        push_u32(output, self.dma_port);
        for flit in &self.flits {
            push_u32(output, *flit);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CommonBody {
    /// Total bytes occupied by this common body, including this field.
    pub common_body_bytes_length: u64,
    pub units: Vec<DmaUnit>,
}

impl CommonBody {
    pub fn new(units: Vec<DmaUnit>) -> Self {
        let length = COMMON_BODY_HEADER_BYTES
            + units
                .iter()
                .map(|unit| COMMON_UNIT_HEADER_BYTES + unit.flits.len() * 4)
                .sum::<usize>();
        Self {
            common_body_bytes_length: length as u64,
            units,
        }
    }

    pub fn parse(bytes: &[u8]) -> Result<Self, ProtocolError> {
        let (body, used) = Self::parse_prefix(bytes)?;
        if used != bytes.len() {
            return Err(ProtocolError::TrailingBytes {
                context: "DrwMsgCommonBody",
                count: bytes.len() - used,
            });
        }
        Ok(body)
    }

    pub fn parse_prefix(bytes: &[u8]) -> Result<(Self, usize), ProtocolError> {
        require(bytes, COMMON_BODY_HEADER_BYTES, "DrwMsgCommonBody")?;
        let declared_u64 = read_u64(bytes, 0, "common_body_bytes_length")?;
        let declared = usize::try_from(declared_u64)
            .map_err(|_| ProtocolError::LengthOverflow("common_body_bytes_length"))?;
        if declared < COMMON_BODY_HEADER_BYTES {
            return Err(ProtocolError::InvalidLength {
                context: "common_body_bytes_length",
                value: declared_u64,
            });
        }
        require(bytes, declared, "DrwMsgCommonBody contents")?;
        let dma_port_num = read_u32(bytes, 8, "dma_port_num")? as usize;
        let mut offset = COMMON_BODY_HEADER_BYTES;
        let mut units = Vec::with_capacity(dma_port_num);

        for _ in 0..dma_port_num {
            if offset + COMMON_UNIT_HEADER_BYTES > declared {
                return Err(ProtocolError::TooShort {
                    context: "DrwMsgCommonBodyUnit header",
                    need: offset + COMMON_UNIT_HEADER_BYTES,
                    have: declared,
                });
            }
            let flit_count_u64 = read_u64(bytes, offset, "dma_flits_length")?;
            let flit_count = usize::try_from(flit_count_u64)
                .map_err(|_| ProtocolError::LengthOverflow("dma_flits_length"))?;
            let flit_bytes = flit_count
                .checked_mul(4)
                .ok_or(ProtocolError::LengthOverflow("DMA flits"))?;
            let unit_end = offset
                .checked_add(COMMON_UNIT_HEADER_BYTES)
                .and_then(|value| value.checked_add(flit_bytes))
                .ok_or(ProtocolError::LengthOverflow("DrwMsgCommonBodyUnit"))?;
            if unit_end > declared {
                return Err(ProtocolError::TooShort {
                    context: "DrwMsgCommonBodyUnit flits",
                    need: unit_end,
                    have: declared,
                });
            }
            let dma_port = read_u32(bytes, offset + 8, "dma_port")?;
            let mut flits = Vec::with_capacity(flit_count);
            for index in 0..flit_count {
                flits.push(read_u32(
                    bytes,
                    offset + COMMON_UNIT_HEADER_BYTES + index * 4,
                    "flit",
                )?);
            }
            units.push(DmaUnit {
                dma_flits_length: flit_count_u64,
                dma_port,
                flits,
            });
            offset = unit_end;
        }

        if offset != declared {
            return Err(ProtocolError::TrailingBytes {
                context: "DrwMsgCommonBody units",
                count: declared - offset,
            });
        }
        Ok((
            Self {
                common_body_bytes_length: declared_u64,
                units,
            },
            declared,
        ))
    }

    pub fn encode(&self) -> Vec<u8> {
        let actual = Self::new(self.units.clone());
        let mut output = Vec::with_capacity(actual.common_body_bytes_length as usize);
        push_u64(&mut output, actual.common_body_bytes_length);
        push_u32(&mut output, actual.units.len() as u32);
        for unit in &actual.units {
            unit.encode_into(&mut output);
        }
        output
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpikeBody {
    pub spk_tot_length: u64,
    pub ticks: Vec<CommonBody>,
}

impl SpikeBody {
    pub fn new(ticks: Vec<CommonBody>) -> Self {
        let length = 12 + ticks.iter().map(|tick| tick.encode().len()).sum::<usize>();
        Self {
            spk_tot_length: length as u64,
            ticks,
        }
    }

    pub fn parse(bytes: &[u8]) -> Result<Self, ProtocolError> {
        require(bytes, 12, "spike body")?;
        let declared_u64 = read_u64(bytes, 0, "spk_tot_length")?;
        let declared = usize::try_from(declared_u64)
            .map_err(|_| ProtocolError::LengthOverflow("spk_tot_length"))?;
        if declared != bytes.len() {
            return Err(ProtocolError::LengthMismatch {
                context: "spk_tot_length",
                declared,
                actual: bytes.len(),
            });
        }
        let tick_num = read_u32(bytes, 8, "spk_tick_num")? as usize;
        let mut offset = 12;
        let mut ticks = Vec::with_capacity(tick_num);
        for _ in 0..tick_num {
            let (tick, used) = CommonBody::parse_prefix(&bytes[offset..])?;
            offset = offset
                .checked_add(used)
                .ok_or(ProtocolError::LengthOverflow("spike tick bodies"))?;
            ticks.push(tick);
        }
        if offset != bytes.len() {
            return Err(ProtocolError::TrailingBytes {
                context: "spike ticks",
                count: bytes.len() - offset,
            });
        }
        Ok(Self {
            spk_tot_length: declared_u64,
            ticks,
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let actual = Self::new(self.ticks.clone());
        let mut output = Vec::with_capacity(actual.spk_tot_length as usize);
        push_u64(&mut output, actual.spk_tot_length);
        push_u32(&mut output, actual.ticks.len() as u32);
        for tick in &actual.ticks {
            output.extend_from_slice(&tick.encode());
        }
        output
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NodeSyncTarget {
    pub sync_ip_addr: u32,
    pub sync_port: u32,
    pub board_id: u16,
    pub node_id: u16,
    pub dma_port: [u8; 8],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeployBody {
    pub task_enable_flits: CommonBody,
    pub task_disable_flits: CommonBody,
    pub task_deploy_flits: CommonBody,
    pub sync_targets: Vec<NodeSyncTarget>,
}

impl DeployBody {
    pub fn parse(bytes: &[u8]) -> Result<Self, ProtocolError> {
        let (task_enable_flits, enable_len) = CommonBody::parse_prefix(bytes)?;
        let (task_disable_flits, disable_len) = CommonBody::parse_prefix(&bytes[enable_len..])?;
        let deploy_offset = enable_len
            .checked_add(disable_len)
            .ok_or(ProtocolError::LengthOverflow("deploy body"))?;
        let (task_deploy_flits, deploy_len) = CommonBody::parse_prefix(&bytes[deploy_offset..])?;
        let sync_offset = deploy_offset
            .checked_add(deploy_len)
            .ok_or(ProtocolError::LengthOverflow("deploy sync info"))?;
        require(&bytes[sync_offset..], 4, "DrwSyncInfo")?;
        let target_count = read_u32(bytes, sync_offset, "sync_target_num")? as usize;
        let targets_bytes = target_count
            .checked_mul(NODE_SYNC_TARGET_BYTES)
            .ok_or(ProtocolError::LengthOverflow("sync targets"))?;
        let expected_end = sync_offset
            .checked_add(4)
            .and_then(|value| value.checked_add(targets_bytes))
            .ok_or(ProtocolError::LengthOverflow("deploy body"))?;
        require(bytes, expected_end, "sync targets")?;
        if expected_end != bytes.len() {
            return Err(ProtocolError::TrailingBytes {
                context: "deploy body",
                count: bytes.len() - expected_end,
            });
        }

        let mut sync_targets = Vec::with_capacity(target_count);
        for index in 0..target_count {
            let offset = sync_offset + 4 + index * NODE_SYNC_TARGET_BYTES;
            let mut dma_port = [0_u8; 8];
            dma_port.copy_from_slice(&bytes[offset + 12..offset + 20]);
            sync_targets.push(NodeSyncTarget {
                sync_ip_addr: read_u32(bytes, offset, "sync_ip_addr")?,
                sync_port: read_u32(bytes, offset + 4, "sync_port")?,
                board_id: read_u16(bytes, offset + 8, "board_id")?,
                node_id: read_u16(bytes, offset + 10, "node_id")?,
                dma_port,
            });
        }

        Ok(Self {
            task_enable_flits,
            task_disable_flits,
            task_deploy_flits,
            sync_targets,
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut output = Vec::new();
        output.extend_from_slice(&self.task_enable_flits.encode());
        output.extend_from_slice(&self.task_disable_flits.encode());
        output.extend_from_slice(&self.task_deploy_flits.encode());
        push_u32(&mut output, self.sync_targets.len() as u32);
        for target in &self.sync_targets {
            push_u32(&mut output, target.sync_ip_addr);
            push_u32(&mut output, target.sync_port);
            push_u16(&mut output, target.board_id);
            push_u16(&mut output, target.node_id);
            output.extend_from_slice(&target.dma_port);
        }
        output
    }
}

pub fn encode_message(
    cmd_type: CmdType,
    request_ids: &[u64],
    error_code: u32,
    board_node_id: u32,
    body: &[u8],
) -> Vec<u8> {
    let total_bytes = MESSAGE_FIXED_HEADER_BYTES + request_ids.len() * 8 + body.len();
    let mut output = Vec::with_capacity(total_bytes);
    push_u64(&mut output, (total_bytes - 8) as u64);
    push_u32(&mut output, request_ids.len() as u32);
    push_u32(&mut output, cmd_type as u32);
    push_u32(&mut output, error_code);
    push_u32(&mut output, board_node_id);
    for request_id in request_ids {
        push_u64(&mut output, *request_id);
    }
    output.extend_from_slice(body);
    output
}

fn require(bytes: &[u8], need: usize, context: &'static str) -> Result<(), ProtocolError> {
    if bytes.len() < need {
        return Err(ProtocolError::TooShort {
            context,
            need,
            have: bytes.len(),
        });
    }
    Ok(())
}

fn require_exact(
    bytes: &[u8],
    expected: usize,
    context: &'static str,
) -> Result<(), ProtocolError> {
    if bytes.len() != expected {
        return Err(ProtocolError::LengthMismatch {
            context,
            declared: expected,
            actual: bytes.len(),
        });
    }
    Ok(())
}

fn read_u16(bytes: &[u8], offset: usize, context: &'static str) -> Result<u16, ProtocolError> {
    require(bytes, offset + 2, context)?;
    Ok(u16::from_le_bytes([bytes[offset], bytes[offset + 1]]))
}

fn read_u32(bytes: &[u8], offset: usize, context: &'static str) -> Result<u32, ProtocolError> {
    require(bytes, offset + 4, context)?;
    Ok(u32::from_le_bytes(
        bytes[offset..offset + 4]
            .try_into()
            .expect("length checked"),
    ))
}

fn read_u64(bytes: &[u8], offset: usize, context: &'static str) -> Result<u64, ProtocolError> {
    require(bytes, offset + 8, context)?;
    Ok(u64::from_le_bytes(
        bytes[offset..offset + 8]
            .try_into()
            .expect("length checked"),
    ))
}

fn push_u16(output: &mut Vec<u8>, value: u16) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn push_u32(output: &mut Vec<u8>, value: u32) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn push_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_le_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn official_sixty_byte_set_tick_shape_round_trips() {
        let request_id = 0x0068_0000_0000_0000;
        let body = CommonBody::new(vec![DmaUnit::new(2, vec![0xe000_03e7])]);
        let bytes = encode_message(CmdType::SetTickLen, &[request_id], 0, 0, &body.encode());

        assert_eq!(bytes.len(), 60);
        assert_eq!(u64::from_le_bytes(bytes[0..8].try_into().unwrap()), 52);
        let message = Message::parse(&bytes).unwrap();
        assert_eq!(message.task_id(), Some(26));
        assert_eq!(message.payload().unwrap(), Payload::Common(body));
    }

    #[test]
    fn common_body_lengths_are_bytes_but_unit_lengths_are_flits() {
        let body = CommonBody::new(vec![DmaUnit::new(0, vec![1, 2]), DmaUnit::new(3, vec![3])]);
        assert_eq!(body.common_body_bytes_length, 48);
        assert_eq!(body.units[0].dma_flits_length, 2);
        assert_eq!(CommonBody::parse(&body.encode()).unwrap(), body);
    }

    #[test]
    fn rejects_message_total_length_that_includes_itself() {
        let mut bytes = encode_message(CmdType::Heartbeat, &[1], 0, 0, &[]);
        let incorrect_length = bytes.len() as u64;
        bytes[0..8].copy_from_slice(&incorrect_length.to_le_bytes());
        assert!(matches!(
            Message::parse(&bytes),
            Err(ProtocolError::LengthMismatch { .. })
        ));
    }

    #[test]
    fn node_reset_requires_an_empty_body() {
        let wire = encode_message(CmdType::NodeReset, &[1], 0, 0, &[]);
        assert_eq!(
            Message::parse(&wire).unwrap().payload().unwrap(),
            Payload::NodeReset
        );

        let wire = encode_message(CmdType::NodeReset, &[1], 0, 0, &[0]);
        assert!(matches!(
            Message::parse(&wire).unwrap().payload(),
            Err(ProtocolError::LengthMismatch {
                context: "node reset body",
                declared: 0,
                actual: 1,
            })
        ));
    }

    #[test]
    fn rust_deploy_batch_round_trips_nested_messages_without_copying_on_parse() {
        let first = encode_message(CmdType::Deploy, &[1_u64 << 50], 0, 0, &[1, 2, 3, 4]);
        let second = encode_message(CmdType::Deploy, &[2_u64 << 50], 0, 0, &[5, 6, 7, 8]);
        let body = encode_rust_deploy_batch(&[first.as_slice(), second.as_slice()]).unwrap();
        let decoded = RustDeployBatch::parse(&body).unwrap();

        assert_eq!(decoded.messages, [first.as_slice(), second.as_slice()]);
        assert!(std::ptr::eq(
            decoded.messages[0].as_ptr(),
            body[RUST_DEPLOY_BATCH_HEADER_BYTES + RUST_DEPLOY_BATCH_ENTRY_BYTES..].as_ptr(),
        ));
        assert_eq!(
            RustDeployBatch::parse(&encode_rust_deploy_batch(&[first.as_slice()]).unwrap())
                .unwrap()
                .messages,
            [first.as_slice()]
        );

        let direct = encode_rust_deploy_batch_message(
            &[u64::MAX],
            0,
            3,
            &[first.as_slice(), second.as_slice()],
        )
        .unwrap();
        let two_stage = encode_message(CmdType::RustDeployBatch, &[u64::MAX], 0, 3, &body);
        assert_eq!(direct, two_stage);
    }

    #[test]
    fn rust_deploy_stream_round_trips_begin_data_commit_and_reply() {
        let entry = RustDeployStreamEntry {
            request_ids: vec![1_u64 << 50],
            board_node_id: 3,
            cache_identity: Some(RustDeployStreamCacheIdentity {
                template_key: [0x11; 32],
                legacy_key: [0x22; 32],
            }),
            task_enable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![11])]),
            task_disable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![12])]),
            deploy_units: vec![RustDeployStreamUnit {
                dma_port: 2,
                flit_count: 8,
            }],
            sync_targets: vec![NodeSyncTarget {
                sync_ip_addr: 0x0100_007f,
                sync_port: 6000,
                board_id: 0,
                node_id: 0,
                dma_port: [0, 0, 1, 0, 0, 0, 0, 0],
            }],
        };
        let begin = RustDeployStreamBody::Begin(RustDeployStreamBegin {
            stream_id: 17,
            entries: vec![
                entry.clone(),
                RustDeployStreamEntry {
                    request_ids: vec![2_u64 << 50],
                    ..entry
                },
            ],
        });
        let begin_bytes = begin.encode().unwrap();
        assert_eq!(RustDeployStreamBody::parse(&begin_bytes).unwrap(), begin);

        let data = RustDeployStreamBody::Data(RustDeployStreamData {
            stream_id: 17,
            chunk_index: 0,
            chunks: vec![
                RustDeployStreamChunk {
                    message_index: 0,
                    unit_index: 0,
                    flit_offset: 0,
                    flits: vec![1, 2, 3, 4],
                },
                RustDeployStreamChunk {
                    message_index: 1,
                    unit_index: 0,
                    flit_offset: 0,
                    flits: vec![5, 6, 7, 8],
                },
            ],
        });
        let data_bytes = data.encode().unwrap();
        assert_eq!(RustDeployStreamBody::parse(&data_bytes).unwrap(), data);

        let commit = RustDeployStreamBody::Commit { stream_id: 17 };
        assert_eq!(
            RustDeployStreamBody::parse(&commit.encode().unwrap()).unwrap(),
            commit
        );

        let first = encode_message(CmdType::NodeReply, &[1_u64 << 50], 0, 3, &[]);
        let second = encode_message(CmdType::NodeReply, &[2_u64 << 50], 0, 3, &[]);
        let reply = encode_rust_deploy_stream_reply(
            RustDeployStreamOperation::Commit,
            17,
            &[first.as_slice(), second.as_slice()],
        )
        .unwrap();
        let reply = RustDeployStreamReply::parse(&reply).unwrap();
        assert_eq!(reply.operation, RustDeployStreamOperation::Commit);
        assert_eq!(reply.stream_id, 17);
        assert_eq!(reply.messages, [first.as_slice(), second.as_slice()]);
    }

    #[test]
    fn rust_cached_deploy_round_trips_exact_keys_and_request_identities() {
        let batch = RustCachedDeployBatch {
            entries: vec![
                RustCachedDeployEntry {
                    request_ids: vec![1_u64 << 50, (1_u64 << 50) | 7],
                    board_node_id: 3,
                    cache_key: [0x11; 32],
                    binding: None,
                },
                RustCachedDeployEntry {
                    request_ids: vec![2_u64 << 50],
                    board_node_id: 3,
                    cache_key: [0x22; 32],
                    binding: None,
                },
            ],
        };
        let body = batch.encode().unwrap();
        assert_eq!(RustCachedDeployBatch::parse(&body).unwrap(), batch);

        let wire = encode_message(CmdType::RustCachedDeploy, &[u64::MAX], 0, 3, &body);
        assert_eq!(
            Message::parse(&wire).unwrap().payload().unwrap(),
            Payload::RustCachedDeploy(batch)
        );
    }

    #[test]
    fn rust_cached_deploy_v2_round_trips_template_bindings() {
        let binding = RustCachedDeployBinding {
            enable_dma_ports: vec![2],
            disable_dma_ports: vec![2],
            deploy_dma_ports: vec![3],
            sync_targets: vec![NodeSyncTarget {
                sync_ip_addr: 0x0100_007f,
                sync_port: 6000,
                board_id: 1,
                node_id: 2,
                dma_port: [0, 0, 0, 1, 0, 0, 0, 0],
            }],
        };
        let batch = RustCachedDeployBatch {
            entries: vec![RustCachedDeployEntry {
                request_ids: vec![7_u64 << 50],
                board_node_id: 0x0002_0001,
                cache_key: [0x44; 32],
                binding: Some(binding),
            }],
        };

        let encoded = batch.encode().unwrap();
        assert_eq!(u32::from_le_bytes(encoded[0..4].try_into().unwrap()), 2);
        assert_eq!(RustCachedDeployBatch::parse(&encoded).unwrap(), batch);
    }

    #[test]
    fn rust_node_status_request_and_response_round_trip() {
        let request = encode_message(CmdType::RustNodeStatus, &[7], 0, 3, &[]);
        assert_eq!(
            Message::parse(&request).unwrap().payload().unwrap(),
            Payload::RustNodeStatusRequest
        );

        let status = RustNodeStatusBody {
            format_version: RUST_NODE_STATUS_FORMAT_VERSION,
            flags: RUST_NODE_STATUS_RECOVERY_REQUIRED,
            runtime_epoch: 0x1122_3344_5566_7788,
            current_time_parity: 1,
            tasks: vec![
                RustNodeTaskStatus {
                    task_id: 9,
                    deploy_commands: 2,
                    time_parity: 1,
                    sync_target_count: 1,
                    deployment_digest: Some([0x91; 32]),
                    tick_length_flits: vec![(3, 0xe000_07cf), (0, 0xe000_03e7)],
                },
                RustNodeTaskStatus {
                    task_id: 4,
                    deploy_commands: 1,
                    time_parity: 0,
                    sync_target_count: 0,
                    deployment_digest: None,
                    tick_length_flits: vec![],
                },
            ],
        };
        let response = encode_message(CmdType::RustNodeStatus, &[7], 0, 3, &status.encode());
        let Payload::RustNodeStatus(decoded) =
            Message::parse(&response).unwrap().payload().unwrap()
        else {
            panic!("status response was not decoded");
        };

        assert!(decoded.recovery_required());
        assert_eq!(decoded.format_version, RUST_NODE_STATUS_FORMAT_VERSION);
        assert_eq!(decoded.runtime_epoch, status.runtime_epoch);
        assert_eq!(decoded.current_time_parity, 1);
        assert_eq!(
            decoded
                .tasks
                .iter()
                .map(|task| task.task_id)
                .collect::<Vec<_>>(),
            vec![4, 9]
        );
        assert_eq!(
            decoded.tasks[1].tick_length_flits,
            vec![(0, 0xe000_03e7), (3, 0xe000_07cf)]
        );
        assert_eq!(decoded.tasks[1].deployment_digest, Some([0x91; 32]));
    }

    #[test]
    fn rust_node_status_parses_v1_without_deployment_identity() {
        let mut legacy = Vec::new();
        push_u32(&mut legacy, 1);
        push_u32(&mut legacy, 0);
        push_u64(&mut legacy, 99);
        push_u32(&mut legacy, 1);
        push_u32(&mut legacy, 1);
        push_u32(&mut legacy, 7);
        push_u32(&mut legacy, 2);
        push_u32(&mut legacy, 1);
        push_u32(&mut legacy, 1);
        push_u32(&mut legacy, 1);
        push_u32(&mut legacy, 3);
        push_u32(&mut legacy, 0xe000_03e7);

        let decoded = RustNodeStatusBody::parse(&legacy).unwrap();
        assert_eq!(decoded.format_version, 1);
        assert_eq!(decoded.runtime_epoch, 99);
        assert_eq!(decoded.tasks[0].deployment_digest, None);
        assert_eq!(decoded.tasks[0].tick_length_flits, vec![(3, 0xe000_03e7)]);
    }

    #[test]
    fn rust_node_status_rejects_unknown_versions_and_trailing_bytes() {
        let status = RustNodeStatusBody {
            format_version: RUST_NODE_STATUS_FORMAT_VERSION,
            flags: 0,
            runtime_epoch: 1,
            current_time_parity: 0,
            tasks: vec![],
        };
        let mut unknown_version = status.encode();
        unknown_version[0..4].copy_from_slice(&3_u32.to_le_bytes());
        assert!(matches!(
            RustNodeStatusBody::parse(&unknown_version),
            Err(ProtocolError::InvalidValue {
                context: "Rust Node status format version",
                value: 3,
            })
        ));

        let mut trailing = status.encode();
        trailing.push(0);
        assert!(matches!(
            RustNodeStatusBody::parse(&trailing),
            Err(ProtocolError::TrailingBytes {
                context: "Rust Node status body",
                count: 1,
            })
        ));
    }

    #[test]
    fn heartbeat_fixture_is_fully_decoded_and_rebuilt() {
        let fixture = include_bytes!("../fixtures/heartbeat-isolated-19217.bin");
        let message = Message::parse(fixture).unwrap();
        let Payload::Heartbeat(heartbeat) = message.payload().unwrap() else {
            panic!("fixture is not a heartbeat");
        };

        assert_eq!(message.request_id(), Some(0));
        assert_eq!(heartbeat.receiver_port, 19_217);
        assert_eq!(heartbeat.core_x, 24);
        assert_eq!(heartbeat.core_y, 24);
        assert_eq!(heartbeat.io_channels, [0, 1, 2, 3, 4, 4, 4, 4]);
        assert_eq!(heartbeat.io_channel_count, 4);
        assert_eq!(
            encode_message(
                CmdType::Heartbeat,
                &message.header.request_ids,
                message.header.error_code,
                message.header.board_node_id,
                &heartbeat.encode(),
            ),
            fixture
        );
    }

    #[test]
    fn extended_command_bodies_round_trip() {
        let graph = TensorComputationGraphBody {
            input_channel: 3,
            output_channel: 7,
            targets: vec![TensorComputationGraphTarget {
                ip: 0xac1f_6f23,
                port: 9_219,
                board_id: 2,
                node_id: 1,
            }],
        };
        assert_eq!(
            TensorComputationGraphBody::parse(&graph.encode()).unwrap(),
            graph
        );

        let tensor = TensorBody {
            data_length: 2,
            data: vec![0x1122_3344, 0xaabb_ccdd],
        };
        assert_eq!(TensorBody::parse(&tensor.encode()).unwrap(), tensor);

        let config = NodeConfigBody {
            config_type: 1,
            port: 9_219,
            ip: 0xac1f_6f23,
            cluster_id: 4,
        };
        assert_eq!(NodeConfigBody::parse(&config.encode()).unwrap(), config);

        let schedule = TaskScheduleBody {
            scheduled_time: 123_456,
            task_ids: vec![7, 9],
        };
        assert_eq!(
            TaskScheduleBody::parse(&schedule.encode()).unwrap(),
            schedule
        );

        let fired = FiredSpikeBody {
            groups: vec![FiredSpikeGroup {
                task_id: 7,
                fired_time: 123_456,
                tick_length: 1_000,
                tick: 5,
                spike_count: 17,
            }],
        };
        assert_eq!(FiredSpikeBody::parse(&fired.encode()).unwrap(), fired);
    }

    #[test]
    fn tensor_length_is_a_strict_u32_word_count() {
        let tensor = TensorBody::new(vec![0x1122_3344, 0xaabb_ccdd]);
        assert_eq!(tensor.data_length, 2);
        assert_eq!(TensorBody::parse(&tensor.encode()).unwrap(), tensor);

        let mut wrong = tensor.encode();
        wrong[0..4].copy_from_slice(&3_u32.to_le_bytes());
        assert!(matches!(
            TensorBody::parse(&wrong),
            Err(ProtocolError::LengthMismatch {
                context: "tensor data words",
                declared: 3,
                actual: 2,
            })
        ));
    }
}
