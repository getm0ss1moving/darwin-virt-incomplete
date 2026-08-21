use std::collections::BTreeSet;
use std::env;
use std::thread;
use std::time::{Duration, Instant};

use darwin_node::deployment_identity::{deploy_cache_key, deploy_template_key};
use darwin_node::protocol::{
    encode_message, encode_rust_deploy_batch_message, CmdType, ErrorCode, Message, Payload,
    RustCachedDeployBatch, RustCachedDeployBinding, RustCachedDeployEntry, RustDeployBatch,
    RustDeployStreamBegin, RustDeployStreamBody, RustDeployStreamCacheIdentity,
    RustDeployStreamChunk, RustDeployStreamData, RustDeployStreamEntry, RustDeployStreamReply,
    RustDeployStreamUnit, RUST_CACHED_DEPLOY_MAX_MESSAGES, RUST_DEPLOY_BATCH_MAX_MESSAGES,
    RUST_DEPLOY_STREAM_MAX_CHUNKS, RUST_DEPLOY_STREAM_MAX_DATA_BYTES,
};
use darwin_node::reply::command_expects_reply;
use darwin_node::trace::{emit, TraceEvent};
use darwin_node::zmq::{Context, Socket, ZMQ_PULL, ZMQ_PUSH};

use crate::runtime::NodeTransport;
use crate::{invalid_data, Result};

pub struct NodeClient {
    commands: Socket,
    replies: Socket,
    explicit_deploy_batch: bool,
    deploy_stream_chunk_bytes: Option<usize>,
    deploy_cache_references: bool,
    next_batch_request_id: u64,
    _manage: Option<Socket>,
    _context: Context,
}

#[derive(Debug)]
struct PendingRequest {
    request_ids: Vec<u64>,
    request_id: Option<u64>,
    task_id: Option<u32>,
    board_node_id: u32,
    command: CmdType,
    expects_reply: bool,
}

struct DeployStreamSourceUnit {
    dma_port: u32,
    flits: Vec<u32>,
}

struct DeployStreamSource {
    entry: RustDeployStreamEntry,
    units: Vec<DeployStreamSourceUnit>,
    unit_index: usize,
    flit_offset: usize,
}

fn prepare_deploy_stream_source(wire: &[u8]) -> Result<DeployStreamSource> {
    let message = Message::parse(wire)?;
    let task_id = message
        .task_id()
        .ok_or_else(|| invalid_data("streamed Deploy candidate has no task identity"))?;
    let Payload::Deploy(body) = message.payload()? else {
        return Err(invalid_data(
            "streamed Deploy candidate has a non-Deploy body",
        ));
    };
    let cache_identity = RustDeployStreamCacheIdentity {
        template_key: deploy_template_key(&body),
        legacy_key: deploy_cache_key(task_id, message.header.board_node_id, message.body),
    };
    let units = body
        .task_deploy_flits
        .units
        .iter()
        .map(|unit| {
            if unit.flits.is_empty() || unit.flits.len() % 4 != 0 {
                return Err(invalid_data(format!(
                    "streamed Deploy DMA port {} is not a sequence of four-flit write packages",
                    unit.dma_port
                )));
            }
            Ok(DeployStreamSourceUnit {
                dma_port: unit.dma_port,
                flits: unit.flits.clone(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(DeployStreamSource {
        entry: RustDeployStreamEntry {
            request_ids: message.header.request_ids.clone(),
            board_node_id: message.header.board_node_id,
            cache_identity: Some(cache_identity),
            task_enable_flits: body.task_enable_flits,
            task_disable_flits: body.task_disable_flits,
            deploy_units: units
                .iter()
                .map(|unit| RustDeployStreamUnit {
                    dma_port: unit.dma_port,
                    flit_count: unit.flits.len() as u64,
                })
                .collect(),
            sync_targets: body.sync_targets,
        },
        units,
        unit_index: 0,
        flit_offset: 0,
    })
}

impl NodeClient {
    pub fn connect(
        node_endpoint: &str,
        reply_bind_endpoint: &str,
        manage_bind_endpoint: Option<&str>,
        timeout_ms: i32,
    ) -> Result<Self> {
        let context = Context::new()?;
        let replies = context.socket(ZMQ_PULL)?;
        replies.set_receive_timeout_ms(timeout_ms)?;
        replies.bind(reply_bind_endpoint)?;
        let manage = match manage_bind_endpoint {
            Some(endpoint) => {
                let socket = context.socket(ZMQ_PULL)?;
                socket.set_receive_timeout_ms(100)?;
                socket.bind(endpoint)?;
                Some(socket)
            }
            None => None,
        };
        let commands = context.socket(ZMQ_PUSH)?;
        commands.connect(node_endpoint)?;
        thread::sleep(Duration::from_millis(250));
        Ok(Self {
            commands,
            replies,
            explicit_deploy_batch: configured_explicit_deploy_batch(),
            deploy_stream_chunk_bytes: configured_deploy_stream_chunk_bytes(),
            deploy_cache_references: configured_deploy_cache_references(),
            next_batch_request_id: 1,
            _manage: manage,
            _context: context,
        })
    }

    pub fn set_explicit_deploy_batch(&mut self, enabled: bool) {
        self.explicit_deploy_batch = enabled;
    }

    pub fn explicit_deploy_batch(&self) -> bool {
        self.explicit_deploy_batch
    }

    pub fn set_deploy_stream_chunk_bytes(&mut self, chunk_bytes: Option<usize>) {
        self.deploy_stream_chunk_bytes = chunk_bytes.and_then(normalize_deploy_stream_chunk_bytes);
    }

    pub fn deploy_stream_chunk_bytes(&self) -> Option<usize> {
        self.deploy_stream_chunk_bytes
    }

    pub fn set_deploy_cache_references(&mut self, enabled: bool) {
        self.deploy_cache_references = enabled;
    }

    pub fn deploy_cache_references(&self) -> bool {
        self.deploy_cache_references
    }

    fn take_private_request_id(&mut self) -> u64 {
        let request_id = 0x8000_0000_0000_0000 | self.next_batch_request_id;
        self.next_batch_request_id = self.next_batch_request_id.wrapping_add(1).max(1);
        request_id
    }

    fn transact_explicit_deploy_batch(
        &mut self,
        request_wires: &[Vec<u8>],
        requests: &[PendingRequest],
    ) -> Result<Vec<Option<Vec<u8>>>> {
        let batch_request_id = self.take_private_request_id();
        let board_node_id = requests[0].board_node_id;
        let wire =
            encode_rust_deploy_batch_message(&[batch_request_id], 0, board_node_id, request_wires)?;

        let send_started = Instant::now();
        if let Err(error) = self.commands.send(&wire) {
            emit(
                TraceEvent::new("cluster", "node_send")
                    .request_id(Some(batch_request_id))
                    .command("RustDeployBatch")
                    .outcome("error")
                    .duration(send_started)
                    .input_bytes(wire.len())
                    .detail(error.to_string()),
            );
            return Err(error.into());
        }
        emit(
            TraceEvent::new("cluster", "node_send")
                .request_id(Some(batch_request_id))
                .command("RustDeployBatch")
                .duration(send_started)
                .input_bytes(wire.len())
                .detail(format!("requests={}", requests.len())),
        );

        let receive_started = Instant::now();
        let reply_wire = self.replies.recv()?;
        let reply = Message::parse(&reply_wire)?;
        if reply.header.cmd_type != CmdType::RustDeployBatch
            || reply.header.request_ids != [batch_request_id]
            || reply.header.board_node_id != board_node_id
        {
            return Err(invalid_data(
                "RustDeployBatch reply identity or command type does not match its request",
            ));
        }
        if reply.header.error_code != 0 {
            return Err(invalid_data(format!(
                "Rust Node rejected explicit Deploy batch with error code {}",
                reply.header.error_code
            )));
        }
        let nested = RustDeployBatch::parse(reply.body)?;
        if nested.messages.len() != requests.len() {
            return Err(invalid_data(format!(
                "RustDeployBatch returned {} child replies for {} requests",
                nested.messages.len(),
                requests.len()
            )));
        }
        emit(
            TraceEvent::new("cluster", "node_receive")
                .request_id(Some(batch_request_id))
                .command("RustDeployBatch")
                .duration(receive_started)
                .output_bytes(reply_wire.len())
                .detail(format!("replies={}", nested.messages.len())),
        );
        let received = nested
            .messages
            .into_iter()
            .map(|wire| (receive_started, wire.to_vec()))
            .collect();
        validate_received_replies(requests, received)
    }

    fn transact_cached_deploy_batch(
        &mut self,
        request_wires: &[Vec<u8>],
        requests: &[PendingRequest],
    ) -> Result<Option<Vec<Option<Vec<u8>>>>> {
        let request_id = self.take_private_request_id();
        let board_node_id = requests[0].board_node_id;
        let entries = request_wires
            .iter()
            .map(|wire| {
                let message = Message::parse(wire)?;
                message
                    .task_id()
                    .ok_or_else(|| invalid_data("cached Deploy candidate has no task identity"))?;
                let Payload::Deploy(body) = message.payload()? else {
                    return Err(invalid_data(
                        "cached Deploy candidate is not a Deploy message",
                    ));
                };
                Ok(RustCachedDeployEntry {
                    request_ids: message.header.request_ids.clone(),
                    board_node_id: message.header.board_node_id,
                    cache_key: deploy_template_key(&body),
                    binding: Some(RustCachedDeployBinding::from_deploy(&body)),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let body = RustCachedDeployBatch { entries }.encode()?;
        let wire = encode_message(
            CmdType::RustCachedDeploy,
            &[request_id],
            0,
            board_node_id,
            &body,
        );

        let send_started = Instant::now();
        self.commands.send(&wire)?;
        emit(
            TraceEvent::new("cluster", "node_send")
                .request_id(Some(request_id))
                .command("RustCachedDeploy")
                .duration(send_started)
                .input_bytes(wire.len())
                .detail(format!("requests={} format=v2", requests.len())),
        );

        let receive_started = Instant::now();
        let reply_wire = self.replies.recv()?;
        let reply = Message::parse(&reply_wire)?;
        if reply.header.cmd_type != CmdType::RustCachedDeploy
            || reply.header.request_ids != [request_id]
            || reply.header.board_node_id != board_node_id
        {
            return Err(invalid_data(
                "RustCachedDeploy reply identity or command type does not match its request",
            ));
        }
        if reply.header.error_code == ErrorCode::FileNotFound as u32 {
            emit(
                TraceEvent::new("cluster", "node_receive")
                    .request_id(Some(request_id))
                    .command("RustCachedDeploy")
                    .outcome("cache_miss")
                    .duration(receive_started)
                    .output_bytes(reply_wire.len()),
            );
            return Ok(None);
        }
        if reply.header.error_code != ErrorCode::Success as u32 {
            return Err(invalid_data(format!(
                "Rust Node rejected cached Deploy batch with error code {}",
                reply.header.error_code
            )));
        }
        let nested = RustDeployBatch::parse(reply.body)?;
        if nested.messages.len() != requests.len() {
            return Err(invalid_data(format!(
                "RustCachedDeploy returned {} child replies for {} requests",
                nested.messages.len(),
                requests.len()
            )));
        }
        emit(
            TraceEvent::new("cluster", "node_receive")
                .request_id(Some(request_id))
                .command("RustCachedDeploy")
                .outcome("cache_hit")
                .duration(receive_started)
                .output_bytes(reply_wire.len())
                .detail(format!("replies={}", nested.messages.len())),
        );
        let received = nested
            .messages
            .into_iter()
            .map(|wire| (receive_started, wire.to_vec()))
            .collect();
        validate_received_replies(requests, received).map(Some)
    }

    fn transact_streamed_deploy_batch(
        &mut self,
        request_wires: &[Vec<u8>],
        requests: &[PendingRequest],
        chunk_bytes: usize,
    ) -> Result<Vec<Option<Vec<u8>>>> {
        let stream_id = self.take_private_request_id();
        let board_node_id = requests[0].board_node_id;
        let mut sources = request_wires
            .iter()
            .map(|wire| prepare_deploy_stream_source(wire))
            .collect::<Result<Vec<_>>>()?;
        let begin = RustDeployStreamBody::Begin(RustDeployStreamBegin {
            stream_id,
            entries: sources.iter().map(|source| source.entry.clone()).collect(),
        });
        self.transact_deploy_stream_command(board_node_id, &begin)?;
        let mut began = true;

        let result = (|| {
            let chunk_flits = chunk_bytes / 4;
            let mut chunk_index = 0_u32;
            while sources
                .iter()
                .any(|source| source.unit_index < source.units.len())
            {
                let mut used_ports = BTreeSet::new();
                let mut chunks = Vec::new();
                for (message_index, source) in sources.iter_mut().enumerate() {
                    if source.unit_index >= source.units.len() {
                        continue;
                    }
                    let unit = &source.units[source.unit_index];
                    if !used_ports.insert(unit.dma_port) {
                        continue;
                    }
                    let remaining = unit.flits.len() - source.flit_offset;
                    let take = remaining.min(chunk_flits);
                    let start = source.flit_offset;
                    let end = start + take;
                    chunks.push(RustDeployStreamChunk {
                        message_index: message_index as u32,
                        unit_index: source.unit_index as u32,
                        flit_offset: start as u64,
                        flits: unit.flits[start..end].to_vec(),
                    });
                    source.flit_offset = end;
                    if source.flit_offset == unit.flits.len() {
                        source.unit_index += 1;
                        source.flit_offset = 0;
                    }
                }
                if chunks.is_empty() {
                    return Err(invalid_data("streamed Deploy scheduler made no progress"));
                }
                let data = RustDeployStreamBody::Data(RustDeployStreamData {
                    stream_id,
                    chunk_index,
                    chunks,
                });
                self.transact_deploy_stream_command(board_node_id, &data)?;
                chunk_index = chunk_index
                    .checked_add(1)
                    .ok_or_else(|| invalid_data("streamed Deploy chunk index overflows u32"))?;
            }

            let commit = RustDeployStreamBody::Commit { stream_id };
            let (receive_started, replies) =
                self.transact_deploy_stream_command(board_node_id, &commit)?;
            began = false;
            let received = replies
                .into_iter()
                .map(|wire| (receive_started, wire))
                .collect();
            validate_received_replies(requests, received)
        })();
        if result.is_err() && began {
            let _ = self.transact_deploy_stream_command(
                board_node_id,
                &RustDeployStreamBody::Abort { stream_id },
            );
        }
        result
    }

    fn transact_deploy_stream_command(
        &mut self,
        board_node_id: u32,
        body: &RustDeployStreamBody,
    ) -> Result<(Instant, Vec<Vec<u8>>)> {
        let operation = body.operation();
        let stream_id = body.stream_id();
        let request_id = self.take_private_request_id();
        let body_bytes = body.encode()?;
        let wire = encode_message(
            CmdType::RustDeployStream,
            &[request_id],
            0,
            board_node_id,
            &body_bytes,
        );
        let send_started = Instant::now();
        self.commands.send(&wire)?;
        emit(
            TraceEvent::new("cluster", "node_send")
                .request_id(Some(request_id))
                .command("RustDeployStream")
                .duration(send_started)
                .input_bytes(wire.len())
                .detail(format!("operation={operation:?} stream={stream_id}")),
        );

        let receive_started = Instant::now();
        let reply_wire = self.replies.recv()?;
        let reply = Message::parse(&reply_wire)?;
        if reply.header.cmd_type != CmdType::RustDeployStream
            || reply.header.request_ids != [request_id]
            || reply.header.board_node_id != board_node_id
        {
            return Err(invalid_data(
                "RustDeployStream reply identity or command type does not match its request",
            ));
        }
        if reply.header.error_code != 0 {
            return Err(invalid_data(format!(
                "Rust Node rejected {operation:?} for Deploy stream {stream_id} with error code {}",
                reply.header.error_code
            )));
        }
        let stream_reply = RustDeployStreamReply::parse(reply.body)?;
        if stream_reply.operation != operation || stream_reply.stream_id != stream_id {
            return Err(invalid_data(
                "RustDeployStream reply operation or stream ID does not match its request",
            ));
        }
        emit(
            TraceEvent::new("cluster", "node_receive")
                .request_id(Some(request_id))
                .command("RustDeployStream")
                .duration(receive_started)
                .output_bytes(reply_wire.len())
                .detail(format!(
                    "operation={operation:?} stream={stream_id} replies={}",
                    stream_reply.messages.len()
                )),
        );
        Ok((
            receive_started,
            stream_reply
                .messages
                .into_iter()
                .map(ToOwned::to_owned)
                .collect(),
        ))
    }
}

impl NodeTransport for NodeClient {
    fn transact(&mut self, request_wire: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut replies = self.transact_many(&[request_wire.to_vec()])?;
        Ok(replies.remove(0))
    }

    fn transact_many(&mut self, request_wires: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
        let requests = request_wires
            .iter()
            .map(|wire| {
                let request = Message::parse(wire)?;
                Ok(PendingRequest {
                    request_ids: request.header.request_ids.clone(),
                    request_id: request.request_id(),
                    task_id: request.task_id(),
                    board_node_id: request.header.board_node_id,
                    command: request.header.cmd_type,
                    expects_reply: command_expects_reply(request.header.cmd_type),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        for (index, request) in requests.iter().enumerate() {
            if request.expects_reply
                && requests[..index].iter().any(|previous| {
                    previous.expects_reply
                        && previous.request_ids == request.request_ids
                        && previous.board_node_id == request.board_node_id
                })
            {
                return Err(invalid_data(format!(
                    "batch contains duplicate reply identity at request {index}"
                )));
            }
        }
        let deploy_batch_candidate = is_explicit_deploy_batch_candidate(&requests);
        if self.deploy_cache_references && is_cached_deploy_candidate(&requests) {
            if let Some(replies) = self.transact_cached_deploy_batch(request_wires, &requests)? {
                return Ok(replies);
            }
        }
        if let Some(chunk_bytes) = self.deploy_stream_chunk_bytes {
            if deploy_batch_candidate {
                return self.transact_streamed_deploy_batch(request_wires, &requests, chunk_bytes);
            }
        }
        if self.explicit_deploy_batch && deploy_batch_candidate {
            return self.transact_explicit_deploy_batch(request_wires, &requests);
        }

        for (wire, request) in request_wires.iter().zip(&requests) {
            let send_started = Instant::now();
            if let Err(error) = self.commands.send(wire) {
                emit(
                    TraceEvent::new("cluster", "node_send")
                        .request_id(request.request_id)
                        .task_id(request.task_id)
                        .command(format!("{:?}", request.command))
                        .outcome("error")
                        .duration(send_started)
                        .input_bytes(wire.len())
                        .detail(error.to_string()),
                );
                return Err(error.into());
            }
            emit(
                TraceEvent::new("cluster", "node_send")
                    .request_id(request.request_id)
                    .task_id(request.task_id)
                    .command(format!("{:?}", request.command))
                    .duration(send_started)
                    .input_bytes(wire.len()),
            );
        }

        let expected_replies = requests
            .iter()
            .filter(|request| request.expects_reply)
            .count();
        let mut received = Vec::with_capacity(expected_replies);
        for _ in 0..expected_replies {
            let receive_started = Instant::now();
            match self.replies.recv() {
                Ok(wire) => received.push((receive_started, wire)),
                Err(error) => {
                    emit(
                        TraceEvent::new("cluster", "node_receive")
                            .outcome("error")
                            .duration(receive_started)
                            .detail(error.to_string()),
                    );
                    return Err(error.into());
                }
            }
        }

        validate_received_replies(&requests, received)
    }
}

fn is_explicit_deploy_batch_candidate(requests: &[PendingRequest]) -> bool {
    if !(2..=RUST_DEPLOY_BATCH_MAX_MESSAGES).contains(&requests.len())
        || !requests
            .iter()
            .all(|request| request.command == CmdType::Deploy && request.expects_reply)
        || !requests
            .iter()
            .all(|request| request.board_node_id == requests[0].board_node_id)
        || requests.iter().any(|request| request.task_id.is_none())
    {
        return false;
    }

    requests
        .iter()
        .filter_map(|request| request.task_id)
        .collect::<BTreeSet<_>>()
        .len()
        >= 2
}

fn is_cached_deploy_candidate(requests: &[PendingRequest]) -> bool {
    if !(1..=RUST_CACHED_DEPLOY_MAX_MESSAGES).contains(&requests.len())
        || !requests
            .iter()
            .all(|request| request.command == CmdType::Deploy && request.expects_reply)
        || !requests
            .iter()
            .all(|request| request.board_node_id == requests[0].board_node_id)
        || requests.iter().any(|request| request.task_id.is_none())
    {
        return false;
    }
    requests.len() == 1 || is_explicit_deploy_batch_candidate(requests)
}

fn validate_reply(request: &PendingRequest, reply: &Message<'_>) -> Result<()> {
    let expected_type = expected_reply_type(request.command);
    if reply.header.cmd_type != expected_type {
        return Err(invalid_data(format!(
            "Node replied with {:?}, expected {expected_type:?}",
            reply.header.cmd_type
        )));
    }
    if reply.header.error_code != 0 {
        return Err(invalid_data(format!(
            "Node returned error code {} for {:?}",
            reply.header.error_code, request.command
        )));
    }
    Ok(())
}

fn validate_received_replies(
    requests: &[PendingRequest],
    received: Vec<(Instant, Vec<u8>)>,
) -> Result<Vec<Option<Vec<u8>>>> {
    let mut replies = vec![None; requests.len()];
    let mut validation_error = None::<String>;
    for (receive_started, reply_wire) in received {
        let validation_started = Instant::now();
        let reply = match Message::parse(&reply_wire) {
            Ok(reply) => reply,
            Err(error) => {
                validation_error.get_or_insert_with(|| error.to_string());
                emit(
                    TraceEvent::new("cluster", "node_receive")
                        .outcome("error")
                        .duration(receive_started)
                        .output_bytes(reply_wire.len())
                        .detail(error.to_string()),
                );
                continue;
            }
        };
        let matches = requests
            .iter()
            .enumerate()
            .filter(|(index, request)| {
                request.expects_reply
                    && replies[*index].is_none()
                    && request.request_ids == reply.header.request_ids
                    && request.board_node_id == reply.header.board_node_id
            })
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        if matches.len() != 1 {
            let detail = format!(
                "Node batch reply matches {} pending requests",
                matches.len()
            );
            validation_error.get_or_insert_with(|| detail.clone());
            emit(
                TraceEvent::new("cluster", "node_receive")
                    .outcome("error")
                    .duration(receive_started)
                    .output_bytes(reply_wire.len())
                    .detail(detail),
            );
            continue;
        }
        let index = matches[0];
        let request = &requests[index];
        let validation = validate_reply(request, &reply);
        let mut event = TraceEvent::new("cluster", "node_receive")
            .request_id(request.request_id)
            .task_id(request.task_id)
            .command(format!("{:?}", request.command))
            .duration(receive_started)
            .output_bytes(reply_wire.len());
        if let Err(error) = &validation {
            validation_error.get_or_insert_with(|| error.to_string());
            event = event
                .outcome("error")
                .duration(validation_started)
                .detail(error.to_string());
        }
        emit(event);
        replies[index] = Some(reply_wire);
    }
    if let Some(error) = validation_error {
        return Err(invalid_data(error));
    }
    Ok(replies)
}

fn configured_explicit_deploy_batch() -> bool {
    env::var("DARWIN_CLUSTER_RS_EXPLICIT_DEPLOY_BATCH")
        .ok()
        .is_some_and(|value| {
            matches!(
                value.to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
}

fn configured_deploy_stream_chunk_bytes() -> Option<usize> {
    env::var("DARWIN_CLUSTER_RS_DEPLOY_STREAM_CHUNK_BYTES")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .and_then(normalize_deploy_stream_chunk_bytes)
}

fn configured_deploy_cache_references() -> bool {
    env::var("DARWIN_CLUSTER_RS_DEPLOY_CACHE_REFERENCES")
        .ok()
        .is_some_and(|value| {
            matches!(
                value.to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
}

fn normalize_deploy_stream_chunk_bytes(value: usize) -> Option<usize> {
    const WRITE_PACKAGE_BYTES: usize = 16;
    const ENVELOPE_RESERVE_BYTES: usize = 4 * 1024;
    let max_per_chunk = (RUST_DEPLOY_STREAM_MAX_DATA_BYTES - ENVELOPE_RESERVE_BYTES)
        / RUST_DEPLOY_STREAM_MAX_CHUNKS;
    let normalized = value.min(max_per_chunk) / WRITE_PACKAGE_BYTES * WRITE_PACKAGE_BYTES;
    (normalized >= WRITE_PACKAGE_BYTES).then_some(normalized)
}

fn expected_reply_type(request_type: CmdType) -> CmdType {
    match request_type {
        CmdType::NodeReset => CmdType::NodeReset,
        CmdType::RustNodeStatus => CmdType::RustNodeStatus,
        CmdType::RustDeployBatch => CmdType::RustDeployBatch,
        CmdType::RustDeployStream => CmdType::RustDeployStream,
        CmdType::RustCachedDeploy => CmdType::RustCachedDeploy,
        _ => CmdType::NodeReply,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        expected_reply_type, is_cached_deploy_candidate, is_explicit_deploy_batch_candidate,
        prepare_deploy_stream_source, NodeClient, PendingRequest,
    };
    use crate::runtime::NodeTransport;
    use darwin_node::deployment_identity::{deploy_cache_key, deploy_template_key};
    use darwin_node::protocol::{
        encode_message, encode_rust_deploy_batch, encode_rust_deploy_batch_message, CmdType,
        CommonBody, DeployBody, DmaUnit, ErrorCode, Message, RustCachedDeployBatch,
        RustDeployBatch,
    };
    use darwin_node::zmq::{Context, ZMQ_PULL, ZMQ_PUSH};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::thread;
    use std::time::Duration;

    static ENDPOINT_SEQUENCE: AtomicU64 = AtomicU64::new(1);

    fn deploy(task_id: u32) -> PendingRequest {
        PendingRequest {
            request_ids: vec![u64::from(task_id)],
            request_id: Some(u64::from(task_id)),
            task_id: Some(task_id),
            board_node_id: 0,
            command: CmdType::Deploy,
            expects_reply: true,
        }
    }

    #[test]
    fn private_status_and_official_reset_echo_their_request_types() {
        assert_eq!(
            expected_reply_type(CmdType::RustNodeStatus),
            CmdType::RustNodeStatus
        );
        assert_eq!(
            expected_reply_type(CmdType::RustDeployBatch),
            CmdType::RustDeployBatch
        );
        assert_eq!(
            expected_reply_type(CmdType::RustCachedDeploy),
            CmdType::RustCachedDeploy
        );
        assert_eq!(expected_reply_type(CmdType::NodeReset), CmdType::NodeReset);
        assert_eq!(expected_reply_type(CmdType::Deploy), CmdType::NodeReply);
    }

    #[test]
    fn explicit_deploy_batch_requires_multiple_tasks() {
        assert!(!is_explicit_deploy_batch_candidate(
            &[deploy(1), deploy(1),]
        ));
        assert!(is_explicit_deploy_batch_candidate(&[
            deploy(1),
            deploy(1),
            deploy(2),
            deploy(2),
        ]));
    }

    #[test]
    fn cached_deploy_accepts_one_request_or_multiple_independent_tasks() {
        assert!(is_cached_deploy_candidate(&[deploy(1)]));
        assert!(!is_cached_deploy_candidate(&[deploy(1), deploy(1)]));
        assert!(is_cached_deploy_candidate(&[deploy(1), deploy(2)]));
    }

    #[test]
    fn streamed_deploy_source_carries_host_precomputed_cache_identity() {
        let body = DeployBody {
            task_enable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0x11])]),
            task_disable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0x12])]),
            task_deploy_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0x20, 0x21, 0x22, 0x23])]),
            sync_targets: Vec::new(),
        };
        let encoded_body = body.encode();
        let wire = encode_message(CmdType::Deploy, &[7_u64 << 50], 0, 3, &encoded_body);

        let source = prepare_deploy_stream_source(&wire).unwrap();
        let identity = source.entry.cache_identity.unwrap();
        assert_eq!(identity.template_key, deploy_template_key(&body));
        assert_eq!(identity.legacy_key, deploy_cache_key(7, 3, &encoded_body));
        assert_eq!(source.entry.deploy_units[0].flit_count, 4);
        assert_eq!(source.units[0].flits, [0x20, 0x21, 0x22, 0x23]);
    }

    #[test]
    #[ignore = "requires local ZeroMQ IPC socket bind"]
    fn node_client_falls_back_once_then_replays_a_warm_cache_reference() {
        if Context::new().is_err() {
            eprintln!("libzmq is not installed; skipping NodeClient cache test");
            return;
        }
        let suffix = format!(
            "{}-{}",
            std::process::id(),
            ENDPOINT_SEQUENCE.fetch_add(1, Ordering::Relaxed)
        );
        let command_endpoint = format!("ipc:///tmp/darwin-cluster-cache-command-{suffix}.sock");
        let reply_endpoint = format!("ipc:///tmp/darwin-cluster-cache-reply-{suffix}.sock");
        let server_command_endpoint = command_endpoint.clone();
        let server_reply_endpoint = reply_endpoint.clone();
        let server = thread::spawn(move || {
            let context = Context::new().unwrap();
            let commands = context.socket(ZMQ_PULL).unwrap();
            commands.set_receive_timeout_ms(2_000).unwrap();
            commands.bind(&server_command_endpoint).unwrap();
            let replies = context.socket(ZMQ_PUSH).unwrap();
            replies.connect(&server_reply_endpoint).unwrap();

            let cache_lookup = commands.recv().unwrap();
            let cache_lookup = Message::parse(&cache_lookup).unwrap();
            assert_eq!(cache_lookup.header.cmd_type, CmdType::RustCachedDeploy);
            replies
                .send(&encode_message(
                    CmdType::RustCachedDeploy,
                    &cache_lookup.header.request_ids,
                    ErrorCode::FileNotFound as u32,
                    cache_lookup.header.board_node_id,
                    &[],
                ))
                .unwrap();

            let cold = commands.recv().unwrap();
            let cold = Message::parse(&cold).unwrap();
            assert_eq!(cold.header.cmd_type, CmdType::RustDeployBatch);
            let cold_children = RustDeployBatch::parse(cold.body)
                .unwrap()
                .messages
                .into_iter()
                .map(ToOwned::to_owned)
                .collect::<Vec<_>>();
            let child_replies = cold_children
                .iter()
                .map(|wire| {
                    let child = Message::parse(wire).unwrap();
                    encode_message(
                        CmdType::NodeReply,
                        &child.header.request_ids,
                        0,
                        child.header.board_node_id,
                        &CommonBody::new(Vec::new()).encode(),
                    )
                })
                .collect::<Vec<_>>();
            replies
                .send(
                    &encode_rust_deploy_batch_message(
                        &cold.header.request_ids,
                        0,
                        cold.header.board_node_id,
                        &child_replies,
                    )
                    .unwrap(),
                )
                .unwrap();

            let reset = commands.recv().unwrap();
            let reset = Message::parse(&reset).unwrap();
            assert_eq!(reset.header.cmd_type, CmdType::NodeReset);
            replies
                .send(&encode_message(
                    CmdType::NodeReset,
                    &reset.header.request_ids,
                    0,
                    reset.header.board_node_id,
                    &CommonBody::new(Vec::new()).encode(),
                ))
                .unwrap();

            let warm = commands.recv().unwrap();
            let warm = Message::parse(&warm).unwrap();
            assert_eq!(warm.header.cmd_type, CmdType::RustCachedDeploy);
            let cached = RustCachedDeployBatch::parse(warm.body).unwrap();
            assert_eq!(cached.entries.len(), 2);
            assert!(cached.entries.iter().all(|entry| entry.binding.is_some()));
            replies
                .send(&encode_message(
                    CmdType::RustCachedDeploy,
                    &warm.header.request_ids,
                    0,
                    warm.header.board_node_id,
                    &encode_rust_deploy_batch(&child_replies).unwrap(),
                ))
                .unwrap();
        });

        let mut client = NodeClient::connect(&command_endpoint, &reply_endpoint, None, 2_000)
            .expect("connect NodeClient to the local protocol server");
        client.set_deploy_cache_references(true);
        client.set_explicit_deploy_batch(true);
        let deploy = |task_id: u64, port: u32| {
            let body = DeployBody {
                task_enable_flits: CommonBody::new(Vec::new()),
                task_disable_flits: CommonBody::new(Vec::new()),
                task_deploy_flits: CommonBody::new(vec![DmaUnit::new(port, vec![port])]),
                sync_targets: Vec::new(),
            };
            encode_message(CmdType::Deploy, &[task_id << 50], 0, 0, &body.encode())
        };
        let deploys = vec![deploy(1, 0), deploy(2, 2)];
        assert!(client
            .transact_many(&deploys)
            .unwrap()
            .into_iter()
            .all(|reply| reply.is_some()));
        let reset = encode_message(CmdType::NodeReset, &[u64::MAX], 0, 0, &[]);
        assert!(client.transact(&reset).unwrap().is_some());
        assert!(client
            .transact_many(&deploys)
            .unwrap()
            .into_iter()
            .all(|reply| reply.is_some()));

        server.join().unwrap();
        drop(client);
        thread::sleep(Duration::from_millis(10));
        let _ = std::fs::remove_file(command_endpoint.trim_start_matches("ipc://"));
        let _ = std::fs::remove_file(reply_endpoint.trim_start_matches("ipc://"));
    }
}
