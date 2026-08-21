use std::collections::BTreeSet;
use std::env;
use std::error::Error;
use std::fs;
use std::io::{self, Write};
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use crate::dma::{ChipSyncPhase, DmaBackend, DmaError, DmaOutput, DmaPhase, DmaTransfer};
#[cfg(all(target_os = "linux", feature = "linux-dma"))]
use crate::linux_dma::{DevicePaths, ExclusiveAccess, LinuxDma};
use crate::protocol::{
    encode_message, encode_rust_deploy_batch, encode_rust_deploy_batch_message,
    encode_rust_deploy_stream_reply, task_id_from_request_id, CmdType, CommonBody, DmaUnit,
    ErrorCode, Message, Payload, RustCachedDeployBatch, RustDeployBatch, RustDeployStreamBody,
};
use crate::reply::{encode_error_reply, encode_success_reply};
use crate::runtime::{CachedDeployRequest, NodeRuntime};
use crate::trace::{emit, TraceEvent};
use crate::zmq::{Context, Socket, ZmqError, ZMQ_PULL, ZMQ_PUSH};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(3);
const HEARTBEAT_RECONNECT_DELAY: Duration = Duration::from_secs(1);
const SERVICE_RECONNECT_DELAY: Duration = Duration::from_secs(1);
const HEARTBEAT_TEMPLATE: &[u8] = include_bytes!("../fixtures/heartbeat-isolated-19217.bin");
const DEFAULT_MAX_PARALLEL_BATCH: usize = 1;
const DEFAULT_PARALLEL_BATCH_WAIT_US: u64 = 200;
const DEFAULT_DEPLOY_CACHE_BYTES: usize = 0;

#[derive(Debug, Clone)]
pub struct ServiceConfig {
    pub listen_endpoint: String,
    pub data_endpoint: String,
    pub manage_endpoint: String,
    pub receiver_port: u16,
    pub record_dir: Option<PathBuf>,
    pub max_parallel_batch: usize,
    pub parallel_batch_wait: Duration,
    pub deploy_cache_bytes: usize,
}

impl ServiceConfig {
    pub fn darwin_defaults(record_dir: Option<PathBuf>) -> Self {
        Self {
            listen_endpoint: "tcp://172.31.111.35:9217".to_string(),
            data_endpoint: "tcp://172.31.111.37:49227".to_string(),
            manage_endpoint: "tcp://172.31.111.37:49228".to_string(),
            receiver_port: 9_217,
            record_dir,
            max_parallel_batch: configured_max_parallel_batch(),
            parallel_batch_wait: configured_parallel_batch_wait(),
            deploy_cache_bytes: configured_deploy_cache_bytes(),
        }
    }
}

#[derive(Debug)]
struct QueuedWire {
    sequence: u64,
    wire: Vec<u8>,
}

#[cfg(all(target_os = "linux", feature = "linux-dma"))]
pub fn run_node_service(config: ServiceConfig) -> Result<(), Box<dyn Error>> {
    let paths = DevicePaths::darwin_defaults();
    let exclusive = ExclusiveAccess::acquire_from_env(&paths)?;
    let backend = LinuxDma::open_exclusive(&paths, exclusive)?;
    run_node_service_with_backend(config, backend, "linux-dma")
}

pub fn run_mock_node_service(config: ServiceConfig) -> Result<(), Box<dyn Error>> {
    run_node_service_with_backend(config, TickEchoDma, "mock-tick-echo")
}

fn run_node_service_with_backend<B: DmaBackend>(
    config: ServiceConfig,
    backend: B,
    backend_name: &str,
) -> Result<(), Box<dyn Error>> {
    if let Some(record_dir) = &config.record_dir {
        fs::create_dir_all(record_dir)?;
    }

    let mut runtime = NodeRuntime::with_deploy_cache_capacity(backend, config.deploy_cache_bytes);

    let context = Context::new()?;
    let mut inbound = bind_inbound_with_retry(&context, &config.listen_endpoint);
    let mut data = connect_data_with_retry(&context, &config.data_endpoint);

    let heartbeat = heartbeat_for_receiver_port(config.receiver_port)?;
    spawn_heartbeat(config.manage_endpoint.clone(), heartbeat);

    println!(
        "rust-node ready: listen={} data={} manage={} dma={} dma_ports=4 max_parallel_batch={} batch_wait_us={} deploy_cache_bytes={}",
        config.listen_endpoint,
        config.data_endpoint,
        config.manage_endpoint,
        backend_name,
        config.max_parallel_batch.max(1),
        config.parallel_batch_wait.as_micros(),
        config.deploy_cache_bytes
    );
    io::stdout().flush()?;

    let max_parallel_batch = config.max_parallel_batch.max(1);
    let mut next_sequence = 0_u64;
    let mut pending = None::<QueuedWire>;
    loop {
        let first = match pending.take() {
            Some(command) => command,
            None => {
                let wire = match inbound.recv() {
                    Ok(wire) => wire,
                    Err(error) => {
                        eprintln!(
                            "command socket {} failed: {error}; rebinding",
                            config.listen_endpoint
                        );
                        drop(inbound);
                        thread::sleep(SERVICE_RECONNECT_DELAY);
                        inbound = bind_inbound_with_retry(&context, &config.listen_endpoint);
                        continue;
                    }
                };
                let command = QueuedWire {
                    sequence: next_sequence,
                    wire,
                };
                next_sequence = next_sequence.wrapping_add(1);
                command
            }
        };

        let first_command = match Message::parse(&first.wire) {
            Ok(request) => request.header.cmd_type,
            Err(error) => {
                record_invalid_request(config.record_dir.as_ref(), &first, &error);
                continue;
            }
        };
        if first_command == CmdType::RustDeployBatch {
            if let Err(error) = record_wire(
                config.record_dir.as_ref(),
                "request",
                first.sequence,
                &first.wire,
            ) {
                eprintln!("request={} could not be recorded: {error}", first.sequence);
            }
            let request = Message::parse(&first.wire)
                .expect("the explicit Deploy batch header was already validated");
            let execute_started = Instant::now();
            let (reply, outcome, detail) =
                match execute_explicit_deploy_batch(&mut runtime, &request) {
                    Ok(reply) => (reply, "ok", None),
                    Err(detail) => (
                        encode_message(
                            CmdType::RustDeployBatch,
                            &request.header.request_ids,
                            ErrorCode::InvalidArgument as u32,
                            request.header.board_node_id,
                            &[],
                        ),
                        "error_reply",
                        Some(detail),
                    ),
                };
            let mut event = TraceEvent::new("node", "service_batch")
                .request_id(request.request_id())
                .command("RustDeployBatch")
                .duration(execute_started)
                .input_bytes(first.wire.len());
            if let Some(detail) = detail {
                eprintln!(
                    "request={} explicit Deploy batch rejected: {detail}",
                    first.sequence
                );
                event = event.outcome("error").detail(detail);
            }
            emit(event);
            send_service_reply(
                &context,
                &mut data,
                &config,
                first.sequence,
                &request,
                &reply,
                outcome,
            );
            continue;
        }
        if first_command == CmdType::RustDeployStream {
            if let Err(error) = record_wire(
                config.record_dir.as_ref(),
                "request",
                first.sequence,
                &first.wire,
            ) {
                eprintln!("request={} could not be recorded: {error}", first.sequence);
            }
            let request = Message::parse(&first.wire)
                .expect("the streamed Deploy header was already validated");
            let execute_started = Instant::now();
            let (reply, outcome, detail) = match execute_deploy_stream(&mut runtime, &request) {
                Ok(reply) => (reply, "ok", None),
                Err((code, detail)) => (
                    encode_message(
                        CmdType::RustDeployStream,
                        &request.header.request_ids,
                        code as u32,
                        request.header.board_node_id,
                        &[],
                    ),
                    "error_reply",
                    Some(detail),
                ),
            };
            let mut event = TraceEvent::new("node", "deploy_stream")
                .request_id(request.request_id())
                .command("RustDeployStream")
                .duration(execute_started)
                .input_bytes(first.wire.len());
            if let Some(detail) = detail {
                eprintln!(
                    "request={} streamed Deploy rejected: {detail}",
                    first.sequence
                );
                event = event.outcome("error").detail(detail);
            }
            emit(event);
            send_service_reply(
                &context,
                &mut data,
                &config,
                first.sequence,
                &request,
                &reply,
                outcome,
            );
            continue;
        }
        if first_command == CmdType::RustCachedDeploy {
            if let Err(error) = record_wire(
                config.record_dir.as_ref(),
                "request",
                first.sequence,
                &first.wire,
            ) {
                eprintln!("request={} could not be recorded: {error}", first.sequence);
            }
            let request = Message::parse(&first.wire)
                .expect("the cached Deploy header was already validated");
            let execute_started = Instant::now();
            let (reply, outcome, detail) = match execute_cached_deploy(&mut runtime, &request) {
                Ok(reply) => (reply, "ok", None),
                Err((code, detail)) => (
                    encode_message(
                        CmdType::RustCachedDeploy,
                        &request.header.request_ids,
                        code as u32,
                        request.header.board_node_id,
                        &[],
                    ),
                    "error_reply",
                    Some(detail),
                ),
            };
            let mut event = TraceEvent::new("node", "cached_deploy")
                .request_id(request.request_id())
                .command("RustCachedDeploy")
                .duration(execute_started)
                .input_bytes(first.wire.len());
            if let Some(detail) = detail {
                if reply_error_code(&reply) != ErrorCode::FileNotFound as u32 {
                    eprintln!(
                        "request={} cached Deploy rejected: {detail}",
                        first.sequence
                    );
                }
                event = event.outcome("error").detail(detail);
            }
            emit(event);
            send_service_reply(
                &context,
                &mut data,
                &config,
                first.sequence,
                &request,
                &reply,
                outcome,
            );
            continue;
        }
        let mut batch = vec![first];
        if max_parallel_batch > 1 && matches!(first_command, CmdType::Deploy | CmdType::Spk) {
            let deadline = Instant::now() + config.parallel_batch_wait;
            while batch.len() < max_parallel_batch {
                let wire = match inbound.try_recv() {
                    Ok(Some(wire)) => wire,
                    Ok(None) if batch.len() == 1 && Instant::now() < deadline => {
                        thread::sleep(Duration::from_micros(10));
                        continue;
                    }
                    Ok(None) => break,
                    Err(error) => {
                        eprintln!("command socket batch drain failed: {error}");
                        break;
                    }
                };
                let next = QueuedWire {
                    sequence: next_sequence,
                    wire,
                };
                next_sequence = next_sequence.wrapping_add(1);
                match Message::parse(&next.wire) {
                    Ok(request) if request.header.cmd_type == first_command => batch.push(next),
                    _ => {
                        pending = Some(next);
                        break;
                    }
                }
            }
        }

        for command in &batch {
            if let Err(error) = record_wire(
                config.record_dir.as_ref(),
                "request",
                command.sequence,
                &command.wire,
            ) {
                eprintln!(
                    "request={} could not be recorded: {error}",
                    command.sequence
                );
            }
        }
        let requests = batch
            .iter()
            .map(|command| {
                let parse_started = Instant::now();
                let request = Message::parse(&command.wire)
                    .expect("batch collection validates every queued wire message");
                emit(
                    TraceEvent::new("node", "command_decode")
                        .request_id(request.request_id())
                        .task_id(request.task_id())
                        .command(format!("{:?}", request.header.cmd_type))
                        .duration(parse_started)
                        .input_bytes(command.wire.len()),
                );
                request
            })
            .collect::<Vec<_>>();
        let execute_started = Instant::now();
        let reports = if requests.len() == 1 {
            vec![runtime.execute(&requests[0])]
        } else {
            let result = runtime.execute_batch(&requests);
            emit(
                TraceEvent::new("node", "service_batch")
                    .command(format!("{first_command:?}"))
                    .duration(execute_started)
                    .detail(format!(
                        "requests={} mode={:?}",
                        requests.len(),
                        result.mode
                    )),
            );
            result.reports
        };

        for ((command, request), report) in batch.iter().zip(&requests).zip(reports) {
            match report {
                Ok(report) => {
                    let output_flits = report
                        .outputs
                        .iter()
                        .map(|item| item.flits.len())
                        .sum::<usize>();
                    emit(
                        TraceEvent::new("node", "execute")
                            .request_id(request.request_id())
                            .task_id(request.task_id())
                            .command(format!("{:?}", request.header.cmd_type))
                            .duration(execute_started)
                            .input_bytes(command.wire.len())
                            .output_flits(output_flits),
                    );
                    println!(
                        "request={} cmd={:?} task={:?} bytes={} output_flits={}",
                        command.sequence,
                        request.header.cmd_type,
                        request.task_id(),
                        command.wire.len(),
                        output_flits
                    );
                    if let Some(reply) = encode_success_reply(request, &report) {
                        send_service_reply(
                            &context,
                            &mut data,
                            &config,
                            command.sequence,
                            request,
                            &reply,
                            "ok",
                        );
                    }
                }
                Err(error) => {
                    let code = error.error_code();
                    emit(
                        TraceEvent::new("node", "execute")
                            .request_id(request.request_id())
                            .task_id(request.task_id())
                            .command(format!("{:?}", request.header.cmd_type))
                            .outcome("error")
                            .duration(execute_started)
                            .input_bytes(command.wire.len())
                            .detail(format!("error_code={}: {error}", code as u32)),
                    );
                    eprintln!(
                        "request={} cmd={:?} task={:?} failed error_code={}: {error}",
                        command.sequence,
                        request.header.cmd_type,
                        request.task_id(),
                        code as u32,
                    );
                    if let Some(reply) = encode_error_reply(request, code) {
                        send_service_reply(
                            &context,
                            &mut data,
                            &config,
                            command.sequence,
                            request,
                            &reply,
                            "error_reply",
                        );
                    }
                }
            }
        }
    }
}

fn configured_max_parallel_batch() -> usize {
    env::var("DARWIN_NODE_RS_MAX_PARALLEL_BATCH")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_MAX_PARALLEL_BATCH)
}

fn configured_parallel_batch_wait() -> Duration {
    let microseconds = env::var("DARWIN_NODE_RS_PARALLEL_BATCH_WAIT_US")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(DEFAULT_PARALLEL_BATCH_WAIT_US);
    Duration::from_micros(microseconds)
}

fn configured_deploy_cache_bytes() -> usize {
    env::var("DARWIN_NODE_RS_DEPLOY_CACHE_BYTES")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(DEFAULT_DEPLOY_CACHE_BYTES)
}

fn reply_error_code(reply: &[u8]) -> u32 {
    Message::parse(reply)
        .map(|message| message.header.error_code)
        .unwrap_or(ErrorCode::GeneralError as u32)
}

fn execute_explicit_deploy_batch<B: DmaBackend>(
    runtime: &mut NodeRuntime<B>,
    request: &Message<'_>,
) -> Result<Vec<u8>, String> {
    let batch = RustDeployBatch::parse(request.body).map_err(|error| error.to_string())?;
    let messages = batch
        .messages
        .iter()
        .map(|wire| Message::parse(wire).map_err(|error| error.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    if messages
        .iter()
        .any(|message| message.header.cmd_type != CmdType::Deploy)
    {
        return Err("RustDeployBatch accepts only Deploy child messages".to_string());
    }
    if messages
        .iter()
        .any(|message| message.header.board_node_id != request.header.board_node_id)
    {
        return Err("RustDeployBatch child board_node_id differs from its envelope".to_string());
    }
    let mut identities = BTreeSet::new();
    for message in &messages {
        let identity = (
            message.header.board_node_id,
            message.header.request_ids.clone(),
        );
        if !identities.insert(identity) {
            return Err("RustDeployBatch contains duplicate child reply identities".to_string());
        }
    }

    let result = runtime.execute_batch(&messages);
    let mut replies = Vec::with_capacity(messages.len());
    for (message, report) in messages.iter().zip(result.reports) {
        let reply = match report {
            Ok(report) => encode_success_reply(message, &report),
            Err(error) => encode_error_reply(message, error.error_code()),
        }
        .ok_or_else(|| "Deploy child unexpectedly has no reply".to_string())?;
        replies.push(reply);
    }
    encode_rust_deploy_batch_message(
        &request.header.request_ids,
        0,
        request.header.board_node_id,
        &replies,
    )
    .map_err(|error| error.to_string())
}

fn execute_cached_deploy<B: DmaBackend>(
    runtime: &mut NodeRuntime<B>,
    request: &Message<'_>,
) -> Result<Vec<u8>, (ErrorCode, String)> {
    let batch = RustCachedDeployBatch::parse(request.body)
        .map_err(|error| (ErrorCode::InvalidArgument, error.to_string()))?;
    let mut identities = BTreeSet::new();
    let mut cached_requests = Vec::with_capacity(batch.entries.len());
    for entry in batch.entries {
        if entry.board_node_id != request.header.board_node_id {
            return Err((
                ErrorCode::InvalidArgument,
                "RustCachedDeploy entry board_node_id differs from its envelope".to_string(),
            ));
        }
        let task_id = task_id_from_request_id(entry.request_ids[0]);
        if !entry
            .request_ids
            .iter()
            .all(|request_id| task_id_from_request_id(*request_id) == task_id)
        {
            return Err((
                ErrorCode::InvalidArgument,
                format!("RustCachedDeploy entry for task {task_id} mixes task IDs"),
            ));
        }
        if !identities.insert((entry.board_node_id, entry.request_ids.clone())) {
            return Err((
                ErrorCode::InvalidArgument,
                "RustCachedDeploy contains duplicate child reply identities".to_string(),
            ));
        }
        cached_requests.push(CachedDeployRequest {
            request_ids: entry.request_ids,
            board_node_id: entry.board_node_id,
            cache_key: entry.cache_key,
            binding: entry.binding,
        });
    }

    let committed = runtime
        .execute_cached_deploy_batch(cached_requests)
        .map_err(|error| (error.error_code(), error.to_string()))?
        .ok_or_else(|| {
            (
                ErrorCode::FileNotFound,
                "Deploy cache miss for the requested task state".to_string(),
            )
        })?;
    let replies = committed
        .into_iter()
        .map(|entry| {
            let units = entry
                .report
                .outputs
                .into_iter()
                .map(|output| DmaUnit::new(output.port, output.flits))
                .collect();
            encode_message(
                CmdType::NodeReply,
                &entry.request_ids,
                ErrorCode::Success as u32,
                entry.board_node_id,
                &CommonBody::new(units).encode(),
            )
        })
        .collect::<Vec<_>>();
    let reply_body = encode_rust_deploy_batch(&replies)
        .map_err(|error| (ErrorCode::GeneralError, error.to_string()))?;
    Ok(encode_message(
        CmdType::RustCachedDeploy,
        &request.header.request_ids,
        ErrorCode::Success as u32,
        request.header.board_node_id,
        &reply_body,
    ))
}

fn execute_deploy_stream<B: DmaBackend>(
    runtime: &mut NodeRuntime<B>,
    request: &Message<'_>,
) -> Result<Vec<u8>, (ErrorCode, String)> {
    let body = RustDeployStreamBody::parse(request.body)
        .map_err(|error| (ErrorCode::InvalidArgument, error.to_string()))?;
    let operation = body.operation();
    let stream_id = body.stream_id();
    let child_replies = match body {
        RustDeployStreamBody::Begin(begin) => {
            if begin
                .entries
                .iter()
                .any(|entry| entry.board_node_id != request.header.board_node_id)
            {
                return Err((
                    ErrorCode::InvalidArgument,
                    "Deploy stream entry board_node_id differs from its envelope".to_string(),
                ));
            }
            runtime
                .begin_deploy_stream(begin)
                .map_err(|error| (error.error_code(), error.to_string()))?;
            Vec::new()
        }
        RustDeployStreamBody::Data(data) => {
            runtime
                .push_deploy_stream_data(data)
                .map_err(|error| (error.error_code(), error.to_string()))?;
            Vec::new()
        }
        RustDeployStreamBody::Commit { stream_id } => runtime
            .commit_deploy_stream(stream_id)
            .map_err(|error| (error.error_code(), error.to_string()))?
            .into_iter()
            .map(|entry| {
                let units = entry
                    .report
                    .outputs
                    .into_iter()
                    .map(|output| DmaUnit::new(output.port, output.flits))
                    .collect();
                encode_message(
                    CmdType::NodeReply,
                    &entry.request_ids,
                    ErrorCode::Success as u32,
                    entry.board_node_id,
                    &CommonBody::new(units).encode(),
                )
            })
            .collect(),
        RustDeployStreamBody::Abort { stream_id } => {
            runtime
                .abort_deploy_stream(stream_id)
                .map_err(|error| (error.error_code(), error.to_string()))?;
            Vec::new()
        }
    };
    let reply_body = encode_rust_deploy_stream_reply(operation, stream_id, &child_replies)
        .map_err(|error| (ErrorCode::GeneralError, error.to_string()))?;
    Ok(encode_message(
        CmdType::RustDeployStream,
        &request.header.request_ids,
        ErrorCode::Success as u32,
        request.header.board_node_id,
        &reply_body,
    ))
}

fn record_invalid_request(record_dir: Option<&PathBuf>, command: &QueuedWire, error: &dyn Error) {
    if let Err(record_error) = record_wire(record_dir, "request", command.sequence, &command.wire) {
        eprintln!(
            "request={} could not be recorded: {record_error}",
            command.sequence
        );
    }
    emit(
        TraceEvent::new("node", "command_decode")
            .outcome("error")
            .input_bytes(command.wire.len())
            .detail(error.to_string()),
    );
    eprintln!("request={} invalid wire message: {error}", command.sequence);
}

fn send_service_reply(
    context: &Context,
    data: &mut Socket,
    config: &ServiceConfig,
    sequence: u64,
    request: &Message<'_>,
    reply: &[u8],
    outcome: &str,
) {
    let send_started = Instant::now();
    send_with_reconnect(context, data, &config.data_endpoint, reply, request);
    let mut event = TraceEvent::new("node", "reply_send")
        .request_id(request.request_id())
        .task_id(request.task_id())
        .command(format!("{:?}", request.header.cmd_type))
        .duration(send_started)
        .output_bytes(reply.len());
    if outcome != "ok" {
        event = event.outcome(outcome);
    }
    emit(event);
    if let Err(error) = record_wire(config.record_dir.as_ref(), "reply", sequence, reply) {
        eprintln!("reply={sequence} could not be recorded: {error}");
    }
}

struct TickEchoDma;

impl DmaBackend for TickEchoDma {
    fn transact(
        &mut self,
        phase: DmaPhase,
        transfers: &[DmaTransfer],
    ) -> Result<Vec<DmaOutput>, DmaError> {
        let DmaPhase::Spike { ticks } = phase else {
            return Ok(Vec::new());
        };
        Ok(transfers
            .iter()
            .map(|transfer| DmaOutput {
                port: transfer.port,
                flits: vec![crate::dma::DMA_SWITCH_TIME_STEP; ticks],
            })
            .collect())
    }

    fn synchronize(&mut self, _phase: ChipSyncPhase) -> Result<(), DmaError> {
        Ok(())
    }

    fn align_time_parity(&mut self) -> Result<(), DmaError> {
        Ok(())
    }

    fn reset(&mut self) -> Result<(), DmaError> {
        Ok(())
    }
}

fn bind_inbound_with_retry(context: &Context, endpoint: &str) -> Socket {
    loop {
        let result: Result<Socket, ZmqError> = (|| {
            let socket = context.socket(ZMQ_PULL)?;
            socket.bind(endpoint)?;
            Ok(socket)
        })();
        match result {
            Ok(socket) => return socket,
            Err(error) => {
                eprintln!("command socket {endpoint} could not bind: {error}; retrying");
                thread::sleep(SERVICE_RECONNECT_DELAY);
            }
        }
    }
}

fn connect_data_with_retry(context: &Context, endpoint: &str) -> Socket {
    loop {
        let result: Result<Socket, ZmqError> = (|| {
            let socket = context.socket(ZMQ_PUSH)?;
            socket.set_immediate(true)?;
            socket.connect(endpoint)?;
            Ok(socket)
        })();
        match result {
            Ok(socket) => return socket,
            Err(error) => {
                eprintln!("data socket {endpoint} could not connect: {error}; retrying");
                thread::sleep(SERVICE_RECONNECT_DELAY);
            }
        }
    }
}

fn send_with_reconnect(
    context: &Context,
    socket: &mut Socket,
    endpoint: &str,
    wire: &[u8],
    request: &Message<'_>,
) {
    let recovery_started = Instant::now();
    let mut retries = 0_u32;
    loop {
        let attempt_started = Instant::now();
        match socket.send(wire) {
            Ok(()) => {
                if retries > 0 {
                    emit(
                        TraceEvent::new("node", "reply_transport")
                            .request_id(request.request_id())
                            .task_id(request.task_id())
                            .command(format!("{:?}", request.header.cmd_type))
                            .outcome("recovered")
                            .duration(recovery_started)
                            .output_bytes(wire.len())
                            .detail(format!("retries={retries}")),
                    );
                }
                return;
            }
            Err(error) => {
                retries = retries.saturating_add(1);
                emit(
                    TraceEvent::new("node", "reply_transport")
                        .request_id(request.request_id())
                        .task_id(request.task_id())
                        .command(format!("{:?}", request.header.cmd_type))
                        .outcome("retry")
                        .duration(attempt_started)
                        .output_bytes(wire.len())
                        .detail(format!("error_code=5 retry={retries}: {error}")),
                );
                eprintln!("data socket {endpoint} failed: {error}; reconnecting before retry");
                thread::sleep(SERVICE_RECONNECT_DELAY);
                *socket = connect_data_with_retry(context, endpoint);
            }
        }
    }
}

fn heartbeat_for_receiver_port(receiver_port: u16) -> Result<Vec<u8>, Box<dyn Error>> {
    let parsed = Message::parse(HEARTBEAT_TEMPLATE)?;
    if parsed.header.cmd_type != CmdType::Heartbeat {
        return Err("embedded heartbeat fixture is not CmdType::Heartbeat".into());
    }
    let Payload::Heartbeat(mut heartbeat) = parsed.payload()? else {
        return Err("embedded heartbeat fixture has the wrong body type".into());
    };
    heartbeat.receiver_port = receiver_port;
    Ok(encode_message(
        CmdType::Heartbeat,
        &parsed.header.request_ids,
        parsed.header.error_code,
        parsed.header.board_node_id,
        &heartbeat.encode(),
    ))
}

fn spawn_heartbeat(endpoint: String, heartbeat: Vec<u8>) {
    thread::spawn(move || loop {
        let result = (|| -> Result<(), Box<dyn Error>> {
            let context = Context::new()?;
            let socket = context.socket(ZMQ_PUSH)?;
            socket.connect(&endpoint)?;
            thread::sleep(Duration::from_millis(200));
            loop {
                socket.send(&heartbeat)?;
                thread::sleep(HEARTBEAT_INTERVAL);
            }
        })();
        if let Err(error) = result {
            eprintln!("heartbeat connection to {endpoint} failed: {error}; reconnecting");
            thread::sleep(HEARTBEAT_RECONNECT_DELAY);
        }
    });
}

fn record_wire(
    record_dir: Option<&PathBuf>,
    direction: &str,
    sequence: u64,
    wire: &[u8],
) -> io::Result<()> {
    let Some(record_dir) = record_dir else {
        return Ok(());
    };
    fs::write(
        record_dir.join(format!("{sequence:06}-{direction}.bin")),
        wire,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deployment_identity::{
        deploy_cache_key, deploy_template_key, extend_deployment_digest,
    };
    use crate::dma::MockDma;
    use crate::protocol::{
        CommonBody, DeployBody, DmaUnit, NodeSyncTarget, RustCachedDeployBatch,
        RustCachedDeployBinding, RustCachedDeployEntry, RustDeployStreamBegin,
        RustDeployStreamChunk, RustDeployStreamData, RustDeployStreamEntry, RustDeployStreamReply,
        RustDeployStreamUnit,
    };

    #[test]
    fn heartbeat_is_structured_and_preserves_the_official_fixture() {
        assert_eq!(
            heartbeat_for_receiver_port(19_217).unwrap(),
            HEARTBEAT_TEMPLATE
        );

        let patched = heartbeat_for_receiver_port(9_217).unwrap();
        let parsed = Message::parse(&patched).unwrap();
        let Payload::Heartbeat(heartbeat) = parsed.payload().unwrap() else {
            panic!("patched message is not a heartbeat");
        };
        assert_eq!(heartbeat.receiver_port, 9_217);
    }

    #[test]
    fn mock_service_backend_preserves_tick_markers_per_active_port() {
        let mut backend = TickEchoDma;
        let output = backend
            .transact(
                DmaPhase::Spike { ticks: 3 },
                &[
                    DmaTransfer {
                        port: 1,
                        flits: vec![1].into(),
                    },
                    DmaTransfer {
                        port: 3,
                        flits: vec![2].into(),
                    },
                ],
            )
            .unwrap();

        assert_eq!(output.len(), 2);
        assert_eq!(output[0].port, 1);
        assert_eq!(output[0].flits, [crate::dma::DMA_SWITCH_TIME_STEP; 3]);
        assert_eq!(output[1].port, 3);
        assert_eq!(output[1].flits, [crate::dma::DMA_SWITCH_TIME_STEP; 3]);
    }

    #[test]
    fn explicit_deploy_batch_executes_one_multi_port_dma_round() {
        fn deploy(task_id: u64, port: u32) -> Vec<u8> {
            let body = DeployBody {
                task_enable_flits: CommonBody::new(vec![]),
                task_disable_flits: CommonBody::new(vec![]),
                task_deploy_flits: CommonBody::new(vec![DmaUnit::new(port, vec![task_id as u32])]),
                sync_targets: vec![],
            };
            encode_message(CmdType::Deploy, &[task_id << 50], 0, 0, &body.encode())
        }

        let children = [deploy(1, 2), deploy(2, 3)];
        let envelope = encode_rust_deploy_batch_message(&[u64::MAX], 0, 0, &children).unwrap();
        let request = Message::parse(&envelope).unwrap();
        let mut runtime = NodeRuntime::new(MockDma::default());

        let reply = execute_explicit_deploy_batch(&mut runtime, &request).unwrap();
        let reply = Message::parse(&reply).unwrap();
        assert_eq!(reply.header.cmd_type, CmdType::RustDeployBatch);
        assert_eq!(reply.header.error_code, 0);
        let replies = RustDeployBatch::parse(reply.body).unwrap();
        assert_eq!(replies.messages.len(), 2);
        assert!(replies.messages.iter().all(|wire| {
            let message = Message::parse(wire).unwrap();
            message.header.cmd_type == CmdType::NodeReply && message.header.error_code == 0
        }));
        assert_eq!(runtime.backend().rounds.len(), 1);
        assert_eq!(
            runtime.backend().rounds[0]
                .transfers
                .iter()
                .map(|transfer| transfer.port)
                .collect::<Vec<_>>(),
            vec![2, 3]
        );
        assert_eq!(
            runtime
                .status()
                .tasks
                .iter()
                .map(|task| task.task_id)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
    }

    #[test]
    fn cached_deploy_replays_a_warm_batch_and_misses_before_dma() {
        fn deploy(task_id: u64, port: u32) -> Vec<u8> {
            let body = DeployBody {
                task_enable_flits: CommonBody::new(vec![]),
                task_disable_flits: CommonBody::new(vec![]),
                task_deploy_flits: CommonBody::new(vec![DmaUnit::new(port, vec![task_id as u32])]),
                sync_targets: vec![],
            };
            encode_message(CmdType::Deploy, &[task_id << 50], 0, 0, &body.encode())
        }

        let children = [deploy(1, 2), deploy(2, 3)];
        let cache_bytes = children
            .iter()
            .map(|wire| Message::parse(wire).unwrap().body.len())
            .sum();
        let mut runtime = NodeRuntime::with_deploy_cache_capacity(MockDma::default(), cache_bytes);
        let cold = encode_rust_deploy_batch_message(&[u64::MAX], 0, 0, &children).unwrap();
        execute_explicit_deploy_batch(&mut runtime, &Message::parse(&cold).unwrap()).unwrap();
        assert_eq!(runtime.backend().rounds.len(), 1);

        let reset = encode_message(CmdType::NodeReset, &[u64::MAX], 0, 0, &[]);
        runtime.execute(&Message::parse(&reset).unwrap()).unwrap();
        let entries = children
            .iter()
            .map(|wire| {
                let message = Message::parse(wire).unwrap();
                RustCachedDeployEntry {
                    request_ids: message.header.request_ids.clone(),
                    board_node_id: message.header.board_node_id,
                    cache_key: deploy_cache_key(
                        message.task_id().unwrap(),
                        message.header.board_node_id,
                        message.body,
                    ),
                    binding: None,
                }
            })
            .collect::<Vec<_>>();
        let cached = RustCachedDeployBatch {
            entries: entries.clone(),
        };
        let cached_wire = encode_message(
            CmdType::RustCachedDeploy,
            &[u64::MAX - 1],
            0,
            0,
            &cached.encode().unwrap(),
        );
        let reply =
            execute_cached_deploy(&mut runtime, &Message::parse(&cached_wire).unwrap()).unwrap();
        let reply = Message::parse(&reply).unwrap();
        assert_eq!(reply.header.cmd_type, CmdType::RustCachedDeploy);
        assert_eq!(reply.header.error_code, 0);
        assert_eq!(
            RustDeployBatch::parse(reply.body).unwrap().messages.len(),
            2
        );
        assert_eq!(runtime.backend().rounds.len(), 2);
        assert_eq!(runtime.backend().rounds[1].transfers.len(), 2);

        let rounds_before_state_miss = runtime.backend().rounds.len();
        let state_error =
            execute_cached_deploy(&mut runtime, &Message::parse(&cached_wire).unwrap())
                .unwrap_err();
        assert_eq!(state_error.0, ErrorCode::FileNotFound);
        assert_eq!(runtime.backend().rounds.len(), rounds_before_state_miss);
        assert_eq!(runtime.tasks().count(), 2);

        runtime.execute(&Message::parse(&reset).unwrap()).unwrap();
        let rounds_before_miss = runtime.backend().rounds.len();
        let mut missing = entries;
        missing[1].cache_key = [0xff; 32];
        let missing_wire = encode_message(
            CmdType::RustCachedDeploy,
            &[u64::MAX - 2],
            0,
            0,
            &RustCachedDeployBatch { entries: missing }.encode().unwrap(),
        );
        let error = execute_cached_deploy(&mut runtime, &Message::parse(&missing_wire).unwrap())
            .unwrap_err();
        assert_eq!(error.0, ErrorCode::FileNotFound);
        assert_eq!(runtime.backend().rounds.len(), rounds_before_miss);
        assert!(runtime.tasks().next().is_none());
    }

    #[test]
    fn cached_deploy_v2_rebinds_one_template_across_tasks_ports_and_sync_targets() {
        let deploy = |port: u32, sync_port: u32| DeployBody {
            task_enable_flits: CommonBody::new(vec![DmaUnit::new(port, vec![0xe1])]),
            task_disable_flits: CommonBody::new(vec![DmaUnit::new(port, vec![0xd1])]),
            task_deploy_flits: CommonBody::new(vec![DmaUnit::new(port, vec![1, 2, 3, 4])]),
            sync_targets: vec![NodeSyncTarget {
                sync_ip_addr: 0x0100_007f,
                sync_port,
                board_id: 0,
                node_id: 0,
                dma_port: [port as u8; 8],
            }],
        };
        let warm_body = deploy(0, 6000);
        let warm_raw = warm_body.encode();
        let warm_wire = encode_message(CmdType::Deploy, &[1_u64 << 50], 0, 0, &warm_raw);
        let mut runtime =
            NodeRuntime::with_deploy_cache_capacity(MockDma::default(), warm_raw.len());
        runtime
            .execute(&Message::parse(&warm_wire).unwrap())
            .unwrap();
        runtime
            .execute(
                &Message::parse(&encode_message(CmdType::NodeReset, &[u64::MAX], 0, 0, &[]))
                    .unwrap(),
            )
            .unwrap();

        let first = deploy(2, 7000);
        let second = deploy(3, 8000);
        let template_key = deploy_template_key(&warm_body);
        let cached = RustCachedDeployBatch {
            entries: vec![
                RustCachedDeployEntry {
                    request_ids: vec![9_u64 << 50],
                    board_node_id: 0,
                    cache_key: template_key,
                    binding: Some(RustCachedDeployBinding::from_deploy(&first)),
                },
                RustCachedDeployEntry {
                    request_ids: vec![10_u64 << 50],
                    board_node_id: 0,
                    cache_key: template_key,
                    binding: Some(RustCachedDeployBinding::from_deploy(&second)),
                },
            ],
        };
        let wire = encode_message(
            CmdType::RustCachedDeploy,
            &[u64::MAX - 3],
            0,
            0,
            &cached.encode().unwrap(),
        );
        execute_cached_deploy(&mut runtime, &Message::parse(&wire).unwrap()).unwrap();

        assert_eq!(runtime.deploy_cache_usage().0, 1);
        assert_eq!(
            runtime
                .backend()
                .rounds
                .last()
                .unwrap()
                .transfers
                .iter()
                .map(|item| item.port)
                .collect::<Vec<_>>(),
            vec![2, 3]
        );
        assert_eq!(
            runtime.task(9).unwrap().deployment_digest,
            Some(extend_deployment_digest(None, 9, 0, 1, &first.encode()))
        );
        assert_eq!(
            runtime.task(10).unwrap().deployment_digest,
            Some(extend_deployment_digest(None, 10, 0, 1, &second.encode()))
        );
        assert!(runtime.task(9).unwrap().enable_flits.contains_key(&2));
        assert!(runtime.task(10).unwrap().enable_flits.contains_key(&3));
    }

    #[test]
    fn streamed_deploy_service_acks_chunks_and_returns_official_child_replies() {
        let entry = |task_id: u64, port| RustDeployStreamEntry {
            request_ids: vec![task_id << 50],
            board_node_id: 0,
            cache_identity: None,
            task_enable_flits: CommonBody::new(Vec::new()),
            task_disable_flits: CommonBody::new(Vec::new()),
            deploy_units: vec![RustDeployStreamUnit {
                dma_port: port,
                flit_count: 8,
            }],
            sync_targets: Vec::new(),
        };
        let mut runtime = NodeRuntime::new(MockDma::default());
        let execute = |runtime: &mut NodeRuntime<MockDma>, body: RustDeployStreamBody| {
            let wire = encode_message(
                CmdType::RustDeployStream,
                &[u64::MAX],
                0,
                0,
                &body.encode().unwrap(),
            );
            execute_deploy_stream(runtime, &Message::parse(&wire).unwrap()).unwrap()
        };

        let begin_reply = execute(
            &mut runtime,
            RustDeployStreamBody::Begin(RustDeployStreamBegin {
                stream_id: 31,
                entries: vec![entry(1, 2), entry(2, 3)],
            }),
        );
        let begin_reply = Message::parse(&begin_reply).unwrap();
        assert_eq!(begin_reply.header.cmd_type, CmdType::RustDeployStream);
        assert!(RustDeployStreamReply::parse(begin_reply.body)
            .unwrap()
            .messages
            .is_empty());

        for (chunk_index, offset) in [(0, 0), (1, 4)] {
            execute(
                &mut runtime,
                RustDeployStreamBody::Data(RustDeployStreamData {
                    stream_id: 31,
                    chunk_index,
                    chunks: vec![
                        RustDeployStreamChunk {
                            message_index: 0,
                            unit_index: 0,
                            flit_offset: offset,
                            flits: vec![1, 2, 3, 4],
                        },
                        RustDeployStreamChunk {
                            message_index: 1,
                            unit_index: 0,
                            flit_offset: offset,
                            flits: vec![5, 6, 7, 8],
                        },
                    ],
                }),
            );
        }
        assert!(runtime.task(1).is_none());

        let commit_reply = execute(&mut runtime, RustDeployStreamBody::Commit { stream_id: 31 });
        let commit_reply = Message::parse(&commit_reply).unwrap();
        let nested = RustDeployStreamReply::parse(commit_reply.body).unwrap();
        assert_eq!(nested.messages.len(), 2);
        assert!(nested.messages.iter().all(|wire| {
            let message = Message::parse(wire).unwrap();
            message.header.cmd_type == CmdType::NodeReply && message.header.error_code == 0
        }));
        assert_eq!(runtime.backend().rounds.len(), 2);
        assert!(runtime.task(1).is_some());
        assert!(runtime.task(2).is_some());
    }
}
