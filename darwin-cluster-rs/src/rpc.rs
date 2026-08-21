use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use darwin_node::trace::{emit, TraceEvent};
use darwin_node::zmq::{Context, ZMQ_REP};
use serde_json::{json, Map, Value};

use crate::task_service::{SingleBoardTaskService, TaskCreateSpec, MAX_TASK_CREATE_BATCH};
use crate::{invalid_data, invalid_input, Result};

const RPC_PREFIX_BYTES: usize = 8;
const MAX_RPC_HEADER_BYTES: usize = 64 * 1024 * 1024;
const MAX_SPIKE_TICKS: usize = 1_000_000;
const MAX_SPIKE_IDS: usize = 64 * 1024 * 1024;
const MAX_GLOBAL_MAP_BYTES: u64 = 8 * 1024 * 1024 * 1024;
const MAX_PENDING_GLOBAL_MAPS: usize = 32;

#[derive(Clone, Debug, PartialEq)]
pub struct RpcFrame {
    pub header: Value,
    pub body: Vec<u8>,
}

impl RpcFrame {
    pub fn decode(wire: &[u8]) -> Result<Self> {
        if wire.len() < RPC_PREFIX_BYTES {
            return Err(invalid_data(format!(
                "RuntimeOS RPC frame is shorter than {RPC_PREFIX_BYTES} bytes"
            )));
        }
        let header_len = u64::from_le_bytes(wire[..8].try_into().expect("length checked"));
        let header_len = usize::try_from(header_len)
            .map_err(|_| invalid_data("RuntimeOS RPC header length overflows usize"))?;
        if header_len > MAX_RPC_HEADER_BYTES {
            return Err(invalid_data(format!(
                "RuntimeOS RPC header is too large: {header_len} bytes"
            )));
        }
        let body_offset = RPC_PREFIX_BYTES
            .checked_add(header_len)
            .ok_or_else(|| invalid_data("RuntimeOS RPC header offset overflows"))?;
        if body_offset > wire.len() {
            return Err(invalid_data(format!(
                "RuntimeOS RPC declares {header_len} header bytes but frame has only {} bytes",
                wire.len()
            )));
        }
        let header: Value = serde_json::from_slice(&wire[8..body_offset])?;
        if !header.is_object() {
            return Err(invalid_data("RuntimeOS RPC header must be a JSON object"));
        }
        let body = wire[body_offset..].to_vec();
        if let Some(declared) = header
            .get("bytes_info")
            .and_then(|value| value.get("total_len"))
            .and_then(Value::as_u64)
        {
            if declared != body.len() as u64 {
                return Err(invalid_data(format!(
                    "RuntimeOS RPC body length mismatch: declared {declared}, actual {}",
                    body.len()
                )));
            }
        }
        Ok(Self { header, body })
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let header = serde_json::to_vec(&self.header)?;
        let mut wire = Vec::with_capacity(RPC_PREFIX_BYTES + header.len() + self.body.len());
        wire.extend_from_slice(&(header.len() as u64).to_le_bytes());
        wire.extend_from_slice(&header);
        wire.extend_from_slice(&self.body);
        Ok(wire)
    }

    fn response(&self, args: Value, body: Vec<u8>) -> Self {
        let mut header = self.header.clone();
        let object = header
            .as_object_mut()
            .expect("decoded RPC header is always an object");
        object.insert("args".to_string(), args);
        object.insert("is_return".to_string(), Value::from(1));
        object.insert(
            "bytes_info".to_string(),
            json!({"total_len": body.len(), "description": "", "reserve": 0}),
        );
        object.insert(
            "bytes_lens".to_string(),
            if body.is_empty() {
                Value::Array(vec![])
            } else {
                json!([body.len()])
            },
        );
        Self { header, body }
    }
}

pub trait TaskApi {
    fn task_create(&mut self, spec: TaskCreateSpec) -> Result<u32>;
    fn task_create_many(&mut self, specs: Vec<TaskCreateSpec>) -> Result<Vec<u32>> {
        if specs.len() == 1 {
            return self
                .task_create(specs.into_iter().next().expect("length was checked"))
                .map(|task_id| vec![task_id]);
        }
        Err(invalid_input(
            "this task service does not implement atomic task_create_many",
        ))
    }
    fn task_release(&mut self, task_id: u32) -> Result<()>;
    fn task_input_spike(&mut self, task_id: u32, ticks: Vec<Vec<u64>>) -> Result<u32>;
    fn task_output_spike(&mut self, task_id: u32, spk_id: u32) -> Result<Vec<Vec<u64>>>;
    fn tick_domain_input_spike(
        &mut self,
        _task_id: u32,
        _member_id: &str,
        _epoch: u64,
        _input_ids: Vec<u64>,
    ) -> Result<Value> {
        Err(invalid_input(
            "TickDomain input is not implemented by this service",
        ))
    }
    fn tick_domain_input_spikes_bulk(
        &mut self,
        _task_id: u32,
        _start_epoch: u64,
        _member_ticks: BTreeMap<String, Vec<Vec<u64>>>,
    ) -> Result<Value> {
        Err(invalid_input(
            "TickDomain bulk input is not implemented by this service",
        ))
    }
    fn tick_domain_output_spike(
        &mut self,
        _task_id: u32,
        _member_id: &str,
        _spk_id: u32,
    ) -> Result<Vec<Vec<u64>>> {
        Err(invalid_input(
            "TickDomain output is not implemented by this service",
        ))
    }
    fn tick_domain_reset(&mut self, _task_id: u32) -> Result<()> {
        Err(invalid_input(
            "TickDomain reset is not implemented by this service",
        ))
    }
    fn tick_domain_deadline(&mut self, _task_id: u32, _epoch: u64) -> Result<Value> {
        Err(invalid_input(
            "TickDomain deadline is not implemented by this service",
        ))
    }
    fn tick_domain_release_member(&mut self, _task_id: u32, _member_id: &str) -> Result<Value> {
        Err(invalid_input(
            "TickDomain release is not implemented by this service",
        ))
    }
    fn task_set_tick_len(&mut self, task_id: u32, tick_len_ms: u32) -> Result<()>;
    fn core_reset(&mut self, task_id: u32) -> Result<()>;
    fn core_state_write(&mut self, task_id: u32) -> Result<()>;
    fn resource_status(&self, resource_type: u32, board_id: i64) -> Result<Value> {
        Err(invalid_input(format!(
            "resource query type {resource_type} for board {board_id} is not implemented"
        )))
    }
    fn registry_catalog_status(&mut self) -> Result<Value> {
        Err(invalid_input(
            "registry catalog management is not implemented by this task service",
        ))
    }
    fn registry_catalog_install(
        &mut self,
        _version: &str,
        _candidate_root: &str,
        _activate: bool,
    ) -> Result<Value> {
        Err(invalid_input(
            "registry catalog management is not implemented by this task service",
        ))
    }
    fn registry_catalog_activate(&mut self, _version: &str) -> Result<Value> {
        Err(invalid_input(
            "registry catalog management is not implemented by this task service",
        ))
    }
    fn registry_catalog_uninstall(&mut self, _version: &str) -> Result<Value> {
        Err(invalid_input(
            "registry catalog management is not implemented by this task service",
        ))
    }
    fn install_app(&mut self, _request: AppInstallSlice) -> Result<AppInstallReply> {
        Err(invalid_input(
            "DPK application installation is not implemented by this service",
        ))
    }
    fn uninstall_app(&mut self, _app_id: u32) -> Result<()> {
        Err(invalid_input(
            "DPK application uninstall is not implemented by this service",
        ))
    }
    fn app_map_port(&mut self, _app_id: u32) -> Result<Vec<u16>> {
        Err(invalid_input(
            "DPK application port mapping is not implemented by this service",
        ))
    }
    fn app_catalog_status(&mut self) -> Result<Value> {
        Err(invalid_input(
            "DPK application catalog is not implemented by this service",
        ))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AppInstallSlice {
    pub app_id: u32,
    pub board_id: i64,
    pub raw_file_name: String,
    pub dpk_identity: String,
    pub slice_count: u32,
    pub slice_id: u32,
    pub body: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AppInstallReply {
    pub app_id: u32,
    pub dpk_identity: String,
    pub dpk_sha256: Option<String>,
    pub entry: Option<String>,
    pub app_url: Option<String>,
    pub error_info: String,
    pub ports: Vec<u16>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct TaskCreateIdentity {
    app_id: Option<u32>,
    model_path: String,
    offset: [i64; 3],
    tick_len_ms: u32,
}

struct PendingGlobalMap {
    identity: TaskCreateIdentity,
    slice_count: u32,
    next_slice_id: u32,
    received_bytes: u64,
    path: PathBuf,
    file: File,
}

enum GlobalMapResolution {
    Pending,
    Ready(BTreeMap<u64, u64>),
}

#[derive(Default)]
pub struct RpcSession {
    pending_global_maps: BTreeMap<String, PendingGlobalMap>,
    next_upload_id: u64,
}

impl Drop for RpcSession {
    fn drop(&mut self) {
        for upload in self.pending_global_maps.values() {
            let _ = fs::remove_file(&upload.path);
        }
    }
}

impl TaskApi for SingleBoardTaskService {
    fn task_create(&mut self, spec: TaskCreateSpec) -> Result<u32> {
        self.create(spec)
    }

    fn task_create_many(&mut self, specs: Vec<TaskCreateSpec>) -> Result<Vec<u32>> {
        self.create_many(specs)
    }

    fn task_release(&mut self, task_id: u32) -> Result<()> {
        self.release(task_id)
    }

    fn task_input_spike(&mut self, task_id: u32, ticks: Vec<Vec<u64>>) -> Result<u32> {
        self.input_spikes(task_id, ticks)
    }

    fn task_output_spike(&mut self, task_id: u32, spk_id: u32) -> Result<Vec<Vec<u64>>> {
        self.output_spikes(task_id, spk_id)
    }

    fn tick_domain_input_spike(
        &mut self,
        task_id: u32,
        member_id: &str,
        epoch: u64,
        input_ids: Vec<u64>,
    ) -> Result<Value> {
        self.tick_domain_input_spikes(task_id, member_id, epoch, input_ids)
    }

    fn tick_domain_input_spikes_bulk(
        &mut self,
        task_id: u32,
        start_epoch: u64,
        member_ticks: BTreeMap<String, Vec<Vec<u64>>>,
    ) -> Result<Value> {
        SingleBoardTaskService::tick_domain_input_spikes_bulk(
            self,
            task_id,
            start_epoch,
            member_ticks,
        )
    }

    fn tick_domain_output_spike(
        &mut self,
        task_id: u32,
        member_id: &str,
        spk_id: u32,
    ) -> Result<Vec<Vec<u64>>> {
        self.tick_domain_output_spikes(task_id, member_id, spk_id)
    }

    fn tick_domain_reset(&mut self, task_id: u32) -> Result<()> {
        SingleBoardTaskService::tick_domain_reset(self, task_id)
    }

    fn tick_domain_deadline(&mut self, task_id: u32, epoch: u64) -> Result<Value> {
        SingleBoardTaskService::tick_domain_deadline(self, task_id, epoch)
    }

    fn tick_domain_release_member(&mut self, task_id: u32, member_id: &str) -> Result<Value> {
        SingleBoardTaskService::tick_domain_release_member(self, task_id, member_id)
    }

    fn task_set_tick_len(&mut self, task_id: u32, tick_len_ms: u32) -> Result<()> {
        self.set_tick_len(task_id, tick_len_ms)
    }

    fn core_reset(&mut self, task_id: u32) -> Result<()> {
        SingleBoardTaskService::core_reset(self, task_id)
    }

    fn core_state_write(&mut self, task_id: u32) -> Result<()> {
        SingleBoardTaskService::core_state_write(self, task_id)
    }

    fn resource_status(&self, resource_type: u32, board_id: i64) -> Result<Value> {
        SingleBoardTaskService::resource_status(self, resource_type, board_id)
    }

    fn registry_catalog_status(&mut self) -> Result<Value> {
        SingleBoardTaskService::registry_catalog_status(self)
    }

    fn registry_catalog_install(
        &mut self,
        version: &str,
        candidate_root: &str,
        activate: bool,
    ) -> Result<Value> {
        SingleBoardTaskService::registry_catalog_install(self, version, candidate_root, activate)
    }

    fn registry_catalog_activate(&mut self, version: &str) -> Result<Value> {
        SingleBoardTaskService::registry_catalog_activate(self, version)
    }

    fn registry_catalog_uninstall(&mut self, version: &str) -> Result<Value> {
        SingleBoardTaskService::registry_catalog_uninstall(self, version)
    }
}

pub fn handle_wire<A: TaskApi>(api: &mut A, wire: &[u8]) -> Vec<u8> {
    RpcSession::default().handle_wire(api, wire)
}

impl RpcSession {
    pub fn handle_wire<A: TaskApi>(&mut self, api: &mut A, wire: &[u8]) -> Vec<u8> {
        let started = Instant::now();
        let request = match RpcFrame::decode(wire) {
            Ok(request) => request,
            Err(error) => {
                let response = fallback_error_frame(error.to_string())
                    .encode()
                    .expect("fallback RPC frame is serializable");
                emit(
                    TraceEvent::new("app_rpc", "dispatch")
                        .outcome("error")
                        .duration(started)
                        .input_bytes(wire.len())
                        .output_bytes(response.len())
                        .detail(error.to_string()),
                );
                return response;
            }
        };
        let response = dispatch(self, api, &request);
        let response_wire = response
            .encode()
            .expect("RuntimeOS RPC response is serializable");
        emit_rpc_trace(
            &request,
            &response,
            wire.len(),
            response_wire.len(),
            started,
        );
        response_wire
    }
}

fn emit_rpc_trace(
    request: &RpcFrame,
    response: &RpcFrame,
    input_bytes: usize,
    output_bytes: usize,
    started: Instant,
) {
    let api_name = request
        .header
        .get("api_name")
        .and_then(Value::as_str)
        .unwrap_or("<missing>");
    let request_args = request.header.get("args").and_then(Value::as_object);
    let response_args = response.header.get("args").and_then(Value::as_object);
    let task_id = request_args
        .and_then(|args| args.get("task_id"))
        .or_else(|| response_args.and_then(|args| args.get("task_id")))
        .and_then(value_u32);
    let spk_id = response_args
        .and_then(|args| args.get("spk_id"))
        .or_else(|| request_args.and_then(|args| args.get("data_id")))
        .and_then(value_u32);
    let app_id = request_args
        .and_then(|args| args.get("app_id"))
        .and_then(value_u32)
        .filter(|value| *value > 0);
    let failed = response_args.is_some_and(|args| {
        args.get("status").and_then(Value::as_i64).unwrap_or(0) != 0
            || args.get("error_code").and_then(Value::as_i64).unwrap_or(0) != 0
    });
    let mut event = TraceEvent::new("app_rpc", "dispatch")
        .rpc_api(api_name)
        .task_id(task_id)
        .spk_id(spk_id)
        .app_id(app_id)
        .duration(started)
        .input_bytes(input_bytes)
        .output_bytes(output_bytes);
    if let Some(call_id) = request.header.get("call_id").and_then(json_id_string) {
        event = event.rpc_call_id(call_id);
    }
    if failed {
        let detail = response_args
            .and_then(|args| args.get("error_info"))
            .and_then(Value::as_str)
            .unwrap_or("RPC returned a non-zero status");
        event = event.outcome("error").detail(detail);
    }
    emit(event);
}

fn value_u32(value: &Value) -> Option<u32> {
    value.as_u64().and_then(|value| u32::try_from(value).ok())
}

fn json_id_string(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(str::to_string)
        .or_else(|| value.as_u64().map(|value| value.to_string()))
        .or_else(|| value.as_i64().map(|value| value.to_string()))
}

pub fn serve(api: &mut impl TaskApi, bind_endpoint: &str) -> Result<()> {
    let context = Context::new()?;
    let socket = context.socket(ZMQ_REP)?;
    socket.bind(bind_endpoint)?;
    let mut session = RpcSession::default();
    loop {
        let request = socket.recv()?;
        socket.send(&session.handle_wire(api, &request))?;
    }
}

fn dispatch(session: &mut RpcSession, api: &mut impl TaskApi, request: &RpcFrame) -> RpcFrame {
    match dispatch_inner(session, api, request) {
        Ok((args, body)) => request.response(args, body),
        Err(error) => {
            let api_name = request
                .header
                .get("api_name")
                .and_then(Value::as_str)
                .unwrap_or("<missing>");
            eprintln!("RuntimeOS RPC {api_name} failed: {error}");
            request.response(
                json!({"status": 1, "error_info": error.to_string()}),
                Vec::new(),
            )
        }
    }
}

fn dispatch_inner(
    session: &mut RpcSession,
    api: &mut impl TaskApi,
    request: &RpcFrame,
) -> Result<(Value, Vec<u8>)> {
    let api_name = request
        .header
        .get("api_name")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_input("RuntimeOS RPC is missing string api_name"))?;
    let args = request
        .header
        .get("args")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid_input("RuntimeOS RPC is missing object args"))?;
    match api_name {
        "task_create" => {
            let app_id = optional_positive_u32_arg(args, "app_id")?;
            let model_path = string_arg(args, "model_path")?.to_string();
            let offset = offset_arg(args, "offset")?;
            let tick_len_ms = optional_u32_arg(args, "tick_len", 0)?;
            let identity = TaskCreateIdentity {
                app_id,
                model_path: model_path.clone(),
                offset,
                tick_len_ms,
            };
            let global_neuron_id_map =
                match session.resolve_global_map(args, &request.body, &identity)? {
                    GlobalMapResolution::Pending => return Ok((json!({"status": 0}), Vec::new())),
                    GlobalMapResolution::Ready(global_map) => global_map,
                };
            let task_id = api.task_create(TaskCreateSpec {
                app_id,
                model_path,
                offset,
                tick_len_ms,
                global_neuron_id_map,
            })?;
            Ok((json!({"status": 0, "task_id": task_id}), Vec::new()))
        }
        "task_create_many" => {
            if !request.body.is_empty() {
                return Err(invalid_input(
                    "task_create_many accepts inline or file maps, not a binary body",
                ));
            }
            let tasks = args
                .get("tasks")
                .and_then(Value::as_array)
                .ok_or_else(|| invalid_input("RPC argument \"tasks\" must be an array"))?;
            if !(2..=MAX_TASK_CREATE_BATCH).contains(&tasks.len()) {
                return Err(invalid_input(format!(
                    "task_create_many requires 2..={MAX_TASK_CREATE_BATCH} tasks, got {}",
                    tasks.len()
                )));
            }
            let specs = tasks
                .iter()
                .enumerate()
                .map(|(index, value)| {
                    let task_args = value.as_object().ok_or_else(|| {
                        invalid_input(format!("task_create_many tasks[{index}] must be an object"))
                    })?;
                    parse_batch_task_create_spec(task_args)
                })
                .collect::<Result<Vec<_>>>()?;
            let task_ids = api.task_create_many(specs)?;
            Ok((json!({"status": 0, "task_ids": task_ids}), Vec::new()))
        }
        "install_app" => {
            let reply = api.install_app(AppInstallSlice {
                app_id: optional_u32_arg(args, "app_id", 0)?,
                board_id: optional_i64_arg(args, "board_id", -1)?,
                raw_file_name: string_arg(args, "rawFileName")?.to_string(),
                dpk_identity: optional_string_arg(args, "dpk_identity", "")?.to_string(),
                slice_count: u32_arg(args, "slice_count")?,
                slice_id: u32_arg(args, "slice_id")?,
                body: request.body.clone(),
            })?;
            let mut response = json!({
                "status": 0,
                "app_id": reply.app_id,
                "dpk_identity": reply.dpk_identity,
                "error_info": reply.error_info,
                "ports": reply.ports,
            });
            if let Some(dpk_sha256) = reply.dpk_sha256 {
                response["dpk_sha256"] = Value::String(dpk_sha256);
            }
            if let Some(entry) = reply.entry {
                response["entry"] = Value::String(entry);
            }
            if let Some(app_url) = reply.app_url {
                response["app_url"] = Value::String(app_url);
            }
            Ok((response, Vec::new()))
        }
        "uninstall_app" => {
            api.uninstall_app(u32_arg(args, "app_id")?)?;
            Ok((
                json!({"status": 0, "msg": "uninstall dpk successfully!"}),
                Vec::new(),
            ))
        }
        "app_map_port" => {
            let ports = api.app_map_port(u32_arg(args, "app_id")?)?;
            Ok((json!({"status": 0, "ports": ports}), Vec::new()))
        }
        "app_catalog_status" => Ok((api.app_catalog_status()?, Vec::new())),
        "task_release" => {
            api.task_release(u32_arg(args, "task_id")?)?;
            Ok((json!({"status": 0}), Vec::new()))
        }
        "task_input_spike" => {
            let task_id = u32_arg(args, "task_id")?;
            let ticks = parse_spike_body(&request.body)?;
            let spk_id = api.task_input_spike(task_id, ticks)?;
            Ok((json!({"status": 0, "spk_id": spk_id}), Vec::new()))
        }
        "task_output_spike" => {
            let ticks =
                api.task_output_spike(u32_arg(args, "task_id")?, u32_arg(args, "data_id")?)?;
            Ok((
                json!({"status": 0}),
                serde_json::to_vec(&ticks).expect("spike IDs are serializable"),
            ))
        }
        "tick_domain_input_spike" => {
            let body: Value = serde_json::from_slice(&request.body)?;
            let input_ids = body
                .as_array()
                .ok_or_else(|| invalid_input("tick_domain_input_spike body must be a JSON array"))?
                .iter()
                .map(|value| {
                    value
                        .as_u64()
                        .ok_or_else(|| invalid_input("TickDomain input IDs must be u64"))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok((
                api.tick_domain_input_spike(
                    u32_arg(args, "task_id")?,
                    string_arg(args, "member_id")?,
                    u64_arg(args, "epoch")?,
                    input_ids,
                )?,
                Vec::new(),
            ))
        }
        "tick_domain_input_spikes_bulk" => {
            let member_ticks = serde_json::from_slice::<BTreeMap<String, Vec<Vec<u64>>>>(
                &request.body,
            )
            .map_err(|error| {
                invalid_input(format!(
                    "tick_domain_input_spikes_bulk body must map member IDs to tick arrays: {error}"
                ))
            })?;
            Ok((
                api.tick_domain_input_spikes_bulk(
                    u32_arg(args, "task_id")?,
                    u64_arg(args, "start_epoch")?,
                    member_ticks,
                )?,
                Vec::new(),
            ))
        }
        "tick_domain_output_spike" => {
            let ticks = api.tick_domain_output_spike(
                u32_arg(args, "task_id")?,
                string_arg(args, "member_id")?,
                u32_arg(args, "data_id")?,
            )?;
            Ok((json!({"status": 0}), serde_json::to_vec(&ticks)?))
        }
        "tick_domain_reset" => {
            api.tick_domain_reset(u32_arg(args, "task_id")?)?;
            Ok((json!({"status": 0}), Vec::new()))
        }
        "tick_domain_deadline" => Ok((
            api.tick_domain_deadline(u32_arg(args, "task_id")?, u64_arg(args, "epoch")?)?,
            Vec::new(),
        )),
        "tick_domain_release_member" => Ok((
            api.tick_domain_release_member(
                u32_arg(args, "task_id")?,
                string_arg(args, "member_id")?,
            )?,
            Vec::new(),
        )),
        "task_set_tick_len" => {
            api.task_set_tick_len(
                u32_arg(args, "task_id")?,
                optional_u32_arg(args, "tick_len", 0)?,
            )?;
            Ok((json!({"status": 0}), Vec::new()))
        }
        "core_reset" => {
            api.core_reset(u32_arg(args, "task_id")?)?;
            Ok((json!({"status": 0}), Vec::new()))
        }
        "core_state_write" => {
            let body: Value = serde_json::from_slice(&request.body)?;
            if !body.is_array() {
                return Err(invalid_input("core_state_write body must be a JSON array"));
            }
            api.core_state_write(u32_arg(args, "task_id")?)?;
            Ok((json!({"status": 0}), Vec::new()))
        }
        "registry_catalog_status" => Ok((api.registry_catalog_status()?, Vec::new())),
        "registry_catalog_install" => Ok((
            api.registry_catalog_install(
                string_arg(args, "version")?,
                string_arg(args, "candidate_root")?,
                optional_bool_arg(args, "activate", false)?,
            )?,
            Vec::new(),
        )),
        "registry_catalog_activate" => Ok((
            api.registry_catalog_activate(string_arg(args, "version")?)?,
            Vec::new(),
        )),
        "registry_catalog_uninstall" => Ok((
            api.registry_catalog_uninstall(string_arg(args, "version")?)?,
            Vec::new(),
        )),
        "clst_hal" => {
            let parameters = args
                .get("get_resource_para")
                .and_then(Value::as_object)
                .ok_or_else(|| {
                    invalid_input("RPC argument \"get_resource_para\" must be an object")
                })?;
            let resource_type = u32_arg(parameters, "get_resource_type")?;
            let board_id = parameters
                .get("board_id")
                .and_then(Value::as_i64)
                .ok_or_else(|| {
                    invalid_input("RPC resource argument \"board_id\" must be a signed int")
                })?;
            Ok((api.resource_status(resource_type, board_id)?, Vec::new()))
        }
        other => Err(invalid_input(format!(
            "single-board task service does not implement API {other:?}"
        ))),
    }
}

pub fn parse_spike_body(body: &[u8]) -> Result<Vec<Vec<u64>>> {
    let first = body.iter().position(|byte| !byte.is_ascii_whitespace());
    if first.is_some_and(|index| body[index] == b'[') {
        let ticks: Vec<Vec<u64>> = serde_json::from_slice(body)?;
        validate_spike_shape(&ticks)?;
        return Ok(ticks);
    }
    if body.len() < 8 {
        return Err(invalid_data("binary spike body has no tick count"));
    }
    let tick_count = read_u64(body, 0, "spike tick count")?;
    let tick_count = usize::try_from(tick_count)
        .map_err(|_| invalid_data("spike tick count overflows usize"))?;
    if tick_count > MAX_SPIKE_TICKS {
        return Err(invalid_data(format!(
            "spike body has too many ticks: {tick_count}"
        )));
    }
    let mut ticks = Vec::with_capacity(tick_count);
    let mut offset = 8;
    let mut total_ids = 0_usize;
    for tick in 0..tick_count {
        let tick_bytes = read_u64(body, offset, "spike tick byte length")?;
        let tick_bytes = usize::try_from(tick_bytes)
            .map_err(|_| invalid_data("spike tick byte length overflows usize"))?;
        if tick_bytes < 8 || (tick_bytes - 8) % 8 != 0 {
            return Err(invalid_data(format!(
                "spike tick {tick} has invalid byte length {tick_bytes}"
            )));
        }
        let end = offset
            .checked_add(tick_bytes)
            .ok_or_else(|| invalid_data("spike tick offset overflows"))?;
        if end > body.len() {
            return Err(invalid_data(format!(
                "spike tick {tick} ends at byte {end}, body has {} bytes",
                body.len()
            )));
        }
        let id_count = (tick_bytes - 8) / 8;
        total_ids = total_ids
            .checked_add(id_count)
            .ok_or_else(|| invalid_data("spike ID count overflows"))?;
        if total_ids > MAX_SPIKE_IDS {
            return Err(invalid_data(format!(
                "spike body has too many IDs: {total_ids}"
            )));
        }
        let mut ids = Vec::with_capacity(id_count);
        let mut id_offset = offset + 8;
        while id_offset < end {
            ids.push(read_u64(body, id_offset, "spike global ID")?);
            id_offset += 8;
        }
        ticks.push(ids);
        offset = end;
    }
    if offset != body.len() {
        return Err(invalid_data(format!(
            "binary spike body has {} trailing bytes",
            body.len() - offset
        )));
    }
    Ok(ticks)
}

fn validate_spike_shape(ticks: &[Vec<u64>]) -> Result<()> {
    if ticks.len() > MAX_SPIKE_TICKS {
        return Err(invalid_data(format!(
            "spike body has too many ticks: {}",
            ticks.len()
        )));
    }
    let id_count = ticks.iter().try_fold(0_usize, |count, tick| {
        count
            .checked_add(tick.len())
            .ok_or_else(|| invalid_data("spike ID count overflows"))
    })?;
    if id_count > MAX_SPIKE_IDS {
        return Err(invalid_data(format!(
            "spike body has too many IDs: {id_count}"
        )));
    }
    Ok(())
}

fn string_arg<'a>(args: &'a Map<String, Value>, name: &str) -> Result<&'a str> {
    args.get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_input(format!("RPC argument {name:?} must be a string")))
}

fn u32_arg(args: &Map<String, Value>, name: &str) -> Result<u32> {
    let value = args
        .get(name)
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_input(format!("RPC argument {name:?} must be an unsigned int")))?;
    u32::try_from(value).map_err(|_| invalid_input(format!("RPC argument {name:?} exceeds u32")))
}

fn u64_arg(args: &Map<String, Value>, name: &str) -> Result<u64> {
    args.get(name)
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_input(format!("RPC argument {name:?} must be an unsigned int")))
}

fn optional_u32_arg(args: &Map<String, Value>, name: &str, default: u32) -> Result<u32> {
    if args.get(name).is_none() {
        return Ok(default);
    }
    u32_arg(args, name)
}

fn optional_positive_u32_arg(args: &Map<String, Value>, name: &str) -> Result<Option<u32>> {
    let Some(value) = args.get(name) else {
        return Ok(None);
    };
    let value = value
        .as_u64()
        .ok_or_else(|| invalid_input(format!("RPC argument {name:?} must be an unsigned int")))?;
    if value == 0 {
        return Ok(None);
    }
    Ok(Some(u32::try_from(value).map_err(|_| {
        invalid_input(format!("RPC argument {name:?} exceeds u32"))
    })?))
}

fn optional_i64_arg(args: &Map<String, Value>, name: &str, default: i64) -> Result<i64> {
    match args.get(name) {
        None => Ok(default),
        Some(value) => value
            .as_i64()
            .ok_or_else(|| invalid_input(format!("RPC argument {name:?} must be a signed int"))),
    }
}

fn optional_string_arg<'a>(
    args: &'a Map<String, Value>,
    name: &str,
    default: &'a str,
) -> Result<&'a str> {
    match args.get(name) {
        None => Ok(default),
        Some(value) => value
            .as_str()
            .ok_or_else(|| invalid_input(format!("RPC argument {name:?} must be a string"))),
    }
}

fn optional_bool_arg(args: &Map<String, Value>, name: &str, default: bool) -> Result<bool> {
    match args.get(name) {
        None => Ok(default),
        Some(value) => value
            .as_bool()
            .ok_or_else(|| invalid_input(format!("RPC argument {name:?} must be a bool"))),
    }
}

fn offset_arg(args: &Map<String, Value>, name: &str) -> Result<[i64; 3]> {
    let mut values = args
        .get(name)
        .and_then(Value::as_array)
        .ok_or_else(|| invalid_input(format!("RPC argument {name:?} must be an array")))?;
    if values.len() == 1 {
        if let Some(nested) = values[0].as_array() {
            values = nested;
        }
    }
    if values.len() != 3 {
        return Err(invalid_input(format!(
            "RPC offset must contain [board, x, y], got {} values",
            values.len()
        )));
    }
    let parsed = values
        .iter()
        .map(|value| {
            value
                .as_i64()
                .ok_or_else(|| invalid_input("RPC offset values must be signed integers"))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok([parsed[0], parsed[1], parsed[2]])
}

fn parse_batch_task_create_spec(args: &Map<String, Value>) -> Result<TaskCreateSpec> {
    let global_neuron_id_map = match args.get("global_neuron_id_map") {
        None => BTreeMap::new(),
        Some(Value::Object(object)) => parse_global_map_object(object)?,
        Some(Value::String(filename)) => {
            validate_global_map_filename(filename)?;
            load_global_neuron_id_map_file(Path::new(filename))?
        }
        Some(_) => {
            return Err(invalid_input(
                "task_create_many global_neuron_id_map must be an object or JSON filename",
            ))
        }
    };
    Ok(TaskCreateSpec {
        app_id: optional_positive_u32_arg(args, "app_id")?,
        model_path: string_arg(args, "model_path")?.to_string(),
        offset: offset_arg(args, "offset")?,
        tick_len_ms: optional_u32_arg(args, "tick_len", 0)?,
        global_neuron_id_map,
    })
}

impl RpcSession {
    fn resolve_global_map(
        &mut self,
        args: &Map<String, Value>,
        body: &[u8],
        identity: &TaskCreateIdentity,
    ) -> Result<GlobalMapResolution> {
        let slice_count_present = args.contains_key("slice_count");
        let slice_id_present = args.contains_key("slice_id");
        if slice_count_present != slice_id_present {
            return Err(invalid_input(
                "task_create must provide both slice_count and slice_id",
            ));
        }
        let Some(value) = args.get("global_neuron_id_map") else {
            if slice_count_present || !body.is_empty() {
                return Err(invalid_input(
                    "task_create map slices require a global_neuron_id_map filename",
                ));
            }
            return Ok(GlobalMapResolution::Ready(BTreeMap::new()));
        };

        if let Some(object) = value.as_object() {
            if slice_count_present || !body.is_empty() {
                return Err(invalid_input(
                    "inline global_neuron_id_map cannot carry slices or a body",
                ));
            }
            return Ok(GlobalMapResolution::Ready(parse_global_map_object(object)?));
        }

        let filename = value.as_str().ok_or_else(|| {
            invalid_input("global_neuron_id_map must be an object or JSON filename")
        })?;
        validate_global_map_filename(filename)?;
        if slice_count_present {
            return self.accept_global_map_slice(
                filename,
                u32_arg(args, "slice_count")?,
                u32_arg(args, "slice_id")?,
                body,
                identity,
            );
        }
        if !body.is_empty() {
            return Err(invalid_input(
                "file global_neuron_id_map without slice metadata cannot carry a body",
            ));
        }
        Ok(GlobalMapResolution::Ready(load_global_neuron_id_map_file(
            Path::new(filename),
        )?))
    }

    fn accept_global_map_slice(
        &mut self,
        filename: &str,
        slice_count: u32,
        slice_id: u32,
        body: &[u8],
        identity: &TaskCreateIdentity,
    ) -> Result<GlobalMapResolution> {
        if slice_count == 0 || slice_id == 0 || slice_id > slice_count {
            return Err(invalid_input("invalid global neuron map slice index/count"));
        }
        if body.is_empty() {
            return Err(invalid_input(
                "global neuron map slice body cannot be empty",
            ));
        }
        if slice_id == 1 {
            if self.pending_global_maps.contains_key(filename) {
                return Err(invalid_input(format!(
                    "global neuron map upload {filename:?} is already pending"
                )));
            }
            if self.pending_global_maps.len() >= MAX_PENDING_GLOBAL_MAPS {
                return Err(invalid_input(format!(
                    "too many pending global neuron map uploads; limit is {MAX_PENDING_GLOBAL_MAPS}"
                )));
            }
            let (path, file) = self.create_global_map_upload()?;
            self.pending_global_maps.insert(
                filename.to_string(),
                PendingGlobalMap {
                    identity: identity.clone(),
                    slice_count,
                    next_slice_id: 1,
                    received_bytes: 0,
                    path,
                    file,
                },
            );
        }

        let validation_error = match self.pending_global_maps.get(filename) {
            None => Some(format!(
                "global neuron map slice {slice_id}/{slice_count} has no pending first slice"
            )),
            Some(upload) if upload.identity != *identity => Some(format!(
                "global neuron map upload {filename:?} changed task_create identity"
            )),
            Some(upload) if upload.slice_count != slice_count => Some(format!(
                "global neuron map upload {filename:?} changed slice_count from {} to {slice_count}",
                upload.slice_count
            )),
            Some(upload) if upload.next_slice_id != slice_id => Some(format!(
                "global neuron map upload {filename:?} expected slice {}, got {slice_id}",
                upload.next_slice_id
            )),
            Some(_) => None,
        };
        if let Some(error) = validation_error {
            return Err(invalid_input(error));
        }

        let body_bytes = u64::try_from(body.len())?;
        let next_size = self.pending_global_maps[filename]
            .received_bytes
            .checked_add(body_bytes)
            .ok_or_else(|| invalid_input("global neuron map upload size overflows u64"))?;
        if next_size > MAX_GLOBAL_MAP_BYTES {
            self.abort_global_map_upload(filename);
            return Err(invalid_input(format!(
                "global neuron map upload exceeds {MAX_GLOBAL_MAP_BYTES} bytes"
            )));
        }
        let append_result = self
            .pending_global_maps
            .get_mut(filename)
            .expect("validated upload exists")
            .file
            .write_all(body);
        if let Err(error) = append_result {
            self.abort_global_map_upload(filename);
            return Err(error.into());
        }
        let upload = self
            .pending_global_maps
            .get_mut(filename)
            .expect("validated upload exists");
        upload.received_bytes = next_size;
        upload.next_slice_id = upload
            .next_slice_id
            .checked_add(1)
            .ok_or_else(|| invalid_data("global neuron map slice counter overflowed"))?;
        if slice_id < slice_count {
            return Ok(GlobalMapResolution::Pending);
        }

        let mut upload = self
            .pending_global_maps
            .remove(filename)
            .expect("completed upload exists");
        let parse_result = (|| {
            upload.file.flush()?;
            drop(upload.file);
            load_global_neuron_id_map_file(&upload.path)
        })();
        let cleanup_result = fs::remove_file(&upload.path);
        let map = parse_result?;
        cleanup_result?;
        Ok(GlobalMapResolution::Ready(map))
    }

    fn create_global_map_upload(&mut self) -> Result<(PathBuf, File)> {
        for _ in 0..1_024 {
            self.next_upload_id = self
                .next_upload_id
                .checked_add(1)
                .ok_or_else(|| invalid_data("global neuron map upload ID overflowed"))?;
            let path = std::env::temp_dir().join(format!(
                "darwin-global-map-{}-{}.json.part",
                std::process::id(),
                self.next_upload_id
            ));
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(file) => return Ok((path, file)),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error.into()),
            }
        }
        Err(invalid_data(
            "cannot allocate a unique global neuron map upload file",
        ))
    }

    fn abort_global_map_upload(&mut self, filename: &str) {
        if let Some(upload) = self.pending_global_maps.remove(filename) {
            let _ = fs::remove_file(upload.path);
        }
    }
}

fn parse_global_map_object(object: &Map<String, Value>) -> Result<BTreeMap<u64, u64>> {
    let mut result = BTreeMap::new();
    for (original, condensed) in object {
        let original = original.parse::<u64>().map_err(|error| {
            invalid_input(format!(
                "invalid global neuron ID key {original:?}: {error}"
            ))
        })?;
        let condensed = condensed.as_u64().ok_or_else(|| {
            invalid_input(format!(
                "condensed global neuron ID for {original} must be unsigned"
            ))
        })?;
        result.insert(original, condensed);
    }
    Ok(result)
}

pub fn load_global_neuron_id_map_file(path: &Path) -> Result<BTreeMap<u64, u64>> {
    let file = File::open(path).map_err(|error| {
        invalid_input(format!(
            "cannot open global neuron map file {}: {error}",
            path.display()
        ))
    })?;
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(invalid_input(format!(
            "global neuron map path {} is not a regular file",
            path.display()
        )));
    }
    if metadata.len() == 0 || metadata.len() > MAX_GLOBAL_MAP_BYTES {
        return Err(invalid_input(format!(
            "global neuron map file {} has invalid size {}",
            path.display(),
            metadata.len()
        )));
    }
    let entries: BTreeMap<String, u64> = serde_json::from_reader(BufReader::new(file))?;
    let mut result = BTreeMap::new();
    for (original, condensed) in entries {
        let original = original.parse::<u64>().map_err(|error| {
            invalid_input(format!(
                "invalid global neuron ID key {original:?} in {}: {error}",
                path.display()
            ))
        })?;
        result.insert(original, condensed);
    }
    Ok(result)
}

fn validate_global_map_filename(filename: &str) -> Result<()> {
    if filename.is_empty() || filename.len() > 4_096 || filename.contains('\0') {
        return Err(invalid_input("invalid global neuron map filename"));
    }
    Ok(())
}

fn read_u64(bytes: &[u8], offset: usize, context: &str) -> Result<u64> {
    let end = offset
        .checked_add(8)
        .ok_or_else(|| invalid_data(format!("{context} offset overflows")))?;
    let value = bytes
        .get(offset..end)
        .ok_or_else(|| invalid_data(format!("{context} is truncated at byte {offset}")))?;
    Ok(u64::from_le_bytes(
        value.try_into().expect("slice is 8 bytes"),
    ))
}

fn fallback_error_frame(error: String) -> RpcFrame {
    RpcFrame {
        header: json!({
            "api_name": "",
            "args": {"status": 1, "error_info": error},
            "is_return": 1,
            "point_body": 0,
            "message_id": 0,
            "call_id": 0,
            "bytes_info": {"total_len": 0, "description": "", "reserve": 0},
            "bytes_lens": []
        }),
        body: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct FakeApi {
        created: Option<TaskCreateSpec>,
        created_many: Vec<TaskCreateSpec>,
        input: Option<Vec<Vec<u64>>>,
        catalog_calls: Vec<Value>,
        app_install_calls: Vec<AppInstallSlice>,
        app_uninstall_calls: Vec<u32>,
        app_port_calls: Vec<u32>,
        tick_domain_calls: Vec<Value>,
    }

    impl TaskApi for FakeApi {
        fn task_create(&mut self, spec: TaskCreateSpec) -> Result<u32> {
            self.created = Some(spec);
            Ok(7)
        }

        fn task_create_many(&mut self, specs: Vec<TaskCreateSpec>) -> Result<Vec<u32>> {
            self.created_many = specs;
            Ok(vec![7, 8])
        }

        fn task_release(&mut self, _task_id: u32) -> Result<()> {
            Ok(())
        }

        fn task_input_spike(&mut self, _task_id: u32, ticks: Vec<Vec<u64>>) -> Result<u32> {
            self.input = Some(ticks);
            Ok(9)
        }

        fn task_output_spike(&mut self, _task_id: u32, _spk_id: u32) -> Result<Vec<Vec<u64>>> {
            Ok(vec![vec![], vec![1025]])
        }

        fn tick_domain_input_spike(
            &mut self,
            task_id: u32,
            member_id: &str,
            epoch: u64,
            input_ids: Vec<u64>,
        ) -> Result<Value> {
            self.tick_domain_calls.push(json!({
                "operation": "input",
                "task_id": task_id,
                "member_id": member_id,
                "epoch": epoch,
                "input_ids": input_ids,
            }));
            Ok(json!({"status": 0, "ready": true, "epoch": epoch, "spk_id": 9}))
        }

        fn tick_domain_input_spikes_bulk(
            &mut self,
            task_id: u32,
            start_epoch: u64,
            member_ticks: BTreeMap<String, Vec<Vec<u64>>>,
        ) -> Result<Value> {
            let epoch_count = member_ticks.values().next().map(Vec::len).unwrap_or_default();
            self.tick_domain_calls.push(json!({
                "operation": "input_bulk",
                "task_id": task_id,
                "start_epoch": start_epoch,
                "member_ticks": member_ticks,
            }));
            Ok(json!({
                "status": 0,
                "ready": true,
                "start_epoch": start_epoch,
                "epoch_count": epoch_count,
                "spk_id": 10,
            }))
        }

        fn tick_domain_output_spike(
            &mut self,
            task_id: u32,
            member_id: &str,
            spk_id: u32,
        ) -> Result<Vec<Vec<u64>>> {
            self.tick_domain_calls.push(json!({
                "operation": "output",
                "task_id": task_id,
                "member_id": member_id,
                "spk_id": spk_id,
            }));
            Ok(vec![vec![4097]])
        }

        fn tick_domain_reset(&mut self, task_id: u32) -> Result<()> {
            self.tick_domain_calls
                .push(json!({"operation": "reset", "task_id": task_id}));
            Ok(())
        }

        fn tick_domain_deadline(&mut self, task_id: u32, epoch: u64) -> Result<Value> {
            self.tick_domain_calls
                .push(json!({"operation": "deadline", "task_id": task_id, "epoch": epoch}));
            Ok(json!({"status": 0, "poisoned": true, "epoch": epoch}))
        }

        fn tick_domain_release_member(&mut self, task_id: u32, member_id: &str) -> Result<Value> {
            self.tick_domain_calls.push(json!({
                "operation": "release",
                "task_id": task_id,
                "member_id": member_id,
            }));
            Ok(json!({"status": 0, "destroyed": false}))
        }

        fn task_set_tick_len(&mut self, _task_id: u32, _tick_len_ms: u32) -> Result<()> {
            Ok(())
        }

        fn core_reset(&mut self, _task_id: u32) -> Result<()> {
            Ok(())
        }

        fn core_state_write(&mut self, _task_id: u32) -> Result<()> {
            Ok(())
        }

        fn resource_status(&self, resource_type: u32, board_id: i64) -> Result<Value> {
            Ok(json!({
                "error_code": 0,
                "error_info": "",
                "ret_ctx": {"resource_type": resource_type, "board_id": board_id},
            }))
        }

        fn registry_catalog_status(&mut self) -> Result<Value> {
            self.catalog_calls.push(json!({"operation": "status"}));
            Ok(json!({"status": 0, "active_version": "v1"}))
        }

        fn registry_catalog_install(
            &mut self,
            version: &str,
            candidate_root: &str,
            activate: bool,
        ) -> Result<Value> {
            self.catalog_calls.push(json!({
                "operation": "install",
                "version": version,
                "candidate_root": candidate_root,
                "activate": activate,
            }));
            Ok(json!({"status": 0, "version": version}))
        }

        fn registry_catalog_activate(&mut self, version: &str) -> Result<Value> {
            self.catalog_calls
                .push(json!({"operation": "activate", "version": version}));
            Ok(json!({"status": 0, "active_version": version}))
        }

        fn registry_catalog_uninstall(&mut self, version: &str) -> Result<Value> {
            self.catalog_calls
                .push(json!({"operation": "uninstall", "version": version}));
            Ok(json!({"status": 0, "version": version}))
        }

        fn install_app(&mut self, request: AppInstallSlice) -> Result<AppInstallReply> {
            let final_slice = request.slice_id == request.slice_count;
            self.app_install_calls.push(request);
            Ok(AppInstallReply {
                app_id: 17,
                dpk_identity: "a".repeat(64),
                dpk_sha256: final_slice.then(|| "b".repeat(64)),
                entry: final_slice.then(|| "app/main.py".to_string()),
                app_url: final_slice.then(|| "http://127.0.0.1:2038".to_string()),
                error_info: String::new(),
                ports: final_slice.then_some(vec![2038]).unwrap_or_default(),
            })
        }

        fn uninstall_app(&mut self, app_id: u32) -> Result<()> {
            self.app_uninstall_calls.push(app_id);
            Ok(())
        }

        fn app_map_port(&mut self, app_id: u32) -> Result<Vec<u16>> {
            self.app_port_calls.push(app_id);
            Ok(vec![2038])
        }
    }

    #[test]
    fn dispatches_tick_domain_member_lifecycle_shapes() {
        let mut api = FakeApi::default();
        let mut session = RpcSession::default();
        let input = request(
            "tick_domain_input_spike",
            json!({"task_id": 7, "member_id": "fanout-a", "epoch": 3}),
            serde_json::to_vec(&vec![1_u64, 2]).unwrap(),
        );
        let input = dispatch(&mut session, &mut api, &input);
        assert_eq!(input.header["args"]["ready"], true);

        let bulk = request(
            "tick_domain_input_spikes_bulk",
            json!({"task_id": 7, "start_epoch": 4}),
            serde_json::to_vec(&json!({
                "fanout-a": [[1], []],
                "fanout-b": [[], [2]],
            }))
            .unwrap(),
        );
        let bulk = dispatch(&mut session, &mut api, &bulk);
        assert_eq!(bulk.header["args"]["ready"], true);
        assert_eq!(bulk.header["args"]["epoch_count"], 2);
        assert_eq!(bulk.header["args"]["spk_id"], 10);

        let output = request(
            "tick_domain_output_spike",
            json!({"task_id": 7, "member_id": "fanout-a", "data_id": 9}),
            Vec::new(),
        );
        let output = dispatch(&mut session, &mut api, &output);
        assert_eq!(
            serde_json::from_slice::<Value>(&output.body).unwrap(),
            json!([[4097]])
        );

        for (name, args) in [
            ("tick_domain_reset", json!({"task_id": 7})),
            ("tick_domain_deadline", json!({"task_id": 7, "epoch": 4})),
            (
                "tick_domain_release_member",
                json!({"task_id": 7, "member_id": "fanout-a"}),
            ),
        ] {
            let response = dispatch(&mut session, &mut api, &request(name, args, Vec::new()));
            assert_eq!(response.header["args"]["status"], 0);
        }
        assert_eq!(api.tick_domain_calls.len(), 6);
        assert_eq!(api.tick_domain_calls[1]["operation"], "input_bulk");
    }

    fn request(api_name: &str, args: Value, body: Vec<u8>) -> RpcFrame {
        RpcFrame {
            header: json!({
                "api_name": api_name,
                "args": args,
                "is_return": 0,
                "point_body": 0,
                "message_id": 0,
                "call_id": 0,
                "bytes_info": {"total_len": body.len(), "description": "", "reserve": 0},
                "bytes_lens": if body.is_empty() { vec![] } else { vec![body.len()] }
            }),
            body,
        }
    }

    #[test]
    fn frame_matches_python_length_json_body_wire() {
        let frame = request("task_release", json!({"task_id": 1}), Vec::new());
        let wire = frame.encode().unwrap();
        let decoded = RpcFrame::decode(&wire).unwrap();

        assert_eq!(decoded, frame);
        assert_eq!(
            u64::from_le_bytes(wire[..8].try_into().unwrap()) as usize,
            serde_json::to_vec(&frame.header).unwrap().len()
        );
    }

    #[test]
    fn parses_numpy_binary_spike_body() {
        let mut body = Vec::new();
        body.extend_from_slice(&3_u64.to_le_bytes());
        for ids in [&[1_u64, 2][..], &[][..], &[9][..]] {
            body.extend_from_slice(&((ids.len() as u64 + 1) * 8).to_le_bytes());
            for id in ids {
                body.extend_from_slice(&id.to_le_bytes());
            }
        }

        assert_eq!(
            parse_spike_body(&body).unwrap(),
            vec![vec![1, 2], vec![], vec![9]]
        );
    }

    #[test]
    fn dispatches_sdk_create_and_output_shapes() {
        let mut api = FakeApi::default();
        let create = request(
            "task_create",
            json!({
                "app_id": 1,
                "model_path": "/models/fanout",
                "offset": [0, 4, 1],
                "tick_len": 1,
                "tick_len_unit": "ms",
                "global_neuron_id_map": {"4097": 1025}
            }),
            Vec::new(),
        );
        let create_reply =
            RpcFrame::decode(&handle_wire(&mut api, &create.encode().unwrap())).unwrap();
        assert_eq!(
            create_reply.header["args"],
            json!({"status": 0, "task_id": 7})
        );
        let spec = api.created.as_ref().unwrap();
        assert_eq!(spec.app_id, Some(1));
        assert_eq!(spec.offset, [0, 4, 1]);
        assert_eq!(spec.global_neuron_id_map[&4097], 1025);

        let output = request(
            "task_output_spike",
            json!({"task_id": 7, "data_id": 9}),
            Vec::new(),
        );
        let output_reply =
            RpcFrame::decode(&handle_wire(&mut api, &output.encode().unwrap())).unwrap();
        assert_eq!(output_reply.header["args"], json!({"status": 0}));
        assert_eq!(
            serde_json::from_slice::<Value>(&output_reply.body).unwrap(),
            json!([[], [1025]])
        );
    }

    #[test]
    fn dispatches_atomic_task_create_many_with_inline_maps() {
        let mut api = FakeApi::default();
        let create = request(
            "task_create_many",
            json!({
                "tasks": [
                    {
                        "model_path": "/models/a",
                        "offset": [0, 4, 1],
                        "tick_len": 1,
                        "global_neuron_id_map": {"4097": 1025}
                    },
                    {
                        "app_id": 2,
                        "model_path": "/models/b",
                        "offset": [[0, 4, 14]],
                        "tick_len": 2,
                        "global_neuron_id_map": {"8193": 2049}
                    }
                ]
            }),
            Vec::new(),
        );

        let reply = RpcFrame::decode(&handle_wire(&mut api, &create.encode().unwrap())).unwrap();
        assert_eq!(
            reply.header["args"],
            json!({"status": 0, "task_ids": [7, 8]})
        );
        assert_eq!(api.created_many.len(), 2);
        assert_eq!(api.created_many[0].offset, [0, 4, 1]);
        assert_eq!(api.created_many[1].app_id, Some(2));
        assert_eq!(api.created_many[1].tick_len_ms, 2);
        assert_eq!(api.created_many[1].global_neuron_id_map[&8193], 2049);
    }

    #[test]
    fn task_create_reads_global_map_from_a_json_file() {
        let path = std::env::temp_dir().join(format!(
            "darwin-rpc-global-map-file-{}.json",
            std::process::id()
        ));
        fs::write(&path, r#"{"4097":1025,"8193":2049}"#).unwrap();
        let mut api = FakeApi::default();
        let create = request(
            "task_create",
            json!({
                "app_id": 1,
                "model_path": "/models/fanout",
                "offset": [0, 4, 1],
                "tick_len": 1,
                "global_neuron_id_map": path.to_str().unwrap(),
            }),
            Vec::new(),
        );

        let reply = RpcFrame::decode(&handle_wire(&mut api, &create.encode().unwrap())).unwrap();
        assert_eq!(reply.header["args"], json!({"status": 0, "task_id": 7}));
        assert_eq!(api.created.unwrap().global_neuron_id_map[&8193], 2049);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn task_create_assembles_ordered_global_map_slices_before_create() {
        let map = br#"{"4097":1025,"8193":2049}"#;
        let split = 12;
        let mut api = FakeApi::default();
        let mut session = RpcSession::default();
        let slice_args = |slice_id| {
            json!({
                "app_id": 1,
                "model_path": "/models/fanout",
                "offset": [0, 4, 1],
                "tick_len": 1,
                "global_neuron_id_map": "global_neuron_id_map_fixture.json",
                "slice_count": 2,
                "slice_id": slice_id,
            })
        };
        let first = request("task_create", slice_args(1), map[..split].to_vec());
        let first_reply =
            RpcFrame::decode(&session.handle_wire(&mut api, &first.encode().unwrap())).unwrap();
        assert_eq!(first_reply.header["args"], json!({"status": 0}));
        assert!(api.created.is_none());
        assert_eq!(session.pending_global_maps.len(), 1);

        let second = request("task_create", slice_args(2), map[split..].to_vec());
        let second_reply =
            RpcFrame::decode(&session.handle_wire(&mut api, &second.encode().unwrap())).unwrap();
        assert_eq!(
            second_reply.header["args"],
            json!({"status": 0, "task_id": 7})
        );
        assert_eq!(api.created.unwrap().global_neuron_id_map[&8193], 2049);
        assert!(session.pending_global_maps.is_empty());
    }

    #[test]
    fn task_create_rejects_out_of_order_global_map_slices() {
        let mut api = FakeApi::default();
        let mut session = RpcSession::default();
        let second = request(
            "task_create",
            json!({
                "app_id": 1,
                "model_path": "/models/fanout",
                "offset": [0, 4, 1],
                "tick_len": 1,
                "global_neuron_id_map": "global_neuron_id_map_fixture.json",
                "slice_count": 2,
                "slice_id": 2,
            }),
            b"{}".to_vec(),
        );

        let reply =
            RpcFrame::decode(&session.handle_wire(&mut api, &second.encode().unwrap())).unwrap();
        assert_eq!(reply.header["args"]["status"], 1);
        assert!(reply.header["args"]["error_info"]
            .as_str()
            .unwrap()
            .contains("no pending first slice"));
        assert!(api.created.is_none());
        assert!(session.pending_global_maps.is_empty());
    }

    #[test]
    fn dispatches_official_dpk_application_shapes() {
        let mut api = FakeApi::default();
        let install = request(
            "install_app",
            json!({
                "dpkfile": "/client/demo.dpk",
                "rawFileName": "/client/demo.dpk",
                "dbg_path": "",
                "dpk_identity": "",
                "slice_count": 1,
                "slice_id": 1,
                "board_id": -1,
                "app_id": 0,
            }),
            b"PK fixture".to_vec(),
        );
        let reply = RpcFrame::decode(&handle_wire(&mut api, &install.encode().unwrap())).unwrap();
        assert_eq!(
            reply.header["args"],
            json!({
                "status": 0,
                "app_id": 17,
                "dpk_identity": "a".repeat(64),
                "dpk_sha256": "b".repeat(64),
                "entry": "app/main.py",
                "app_url": "http://127.0.0.1:2038",
                "error_info": "",
                "ports": [2038],
            })
        );
        assert_eq!(api.app_install_calls.len(), 1);
        assert_eq!(api.app_install_calls[0].app_id, 0);
        assert_eq!(api.app_install_calls[0].board_id, -1);
        assert_eq!(api.app_install_calls[0].raw_file_name, "/client/demo.dpk");
        assert_eq!(api.app_install_calls[0].body, b"PK fixture");

        let map = request("app_map_port", json!({"app_id": 17}), Vec::new());
        let reply = RpcFrame::decode(&handle_wire(&mut api, &map.encode().unwrap())).unwrap();
        assert_eq!(reply.header["args"], json!({"status": 0, "ports": [2038]}));

        let uninstall = request("uninstall_app", json!({"app_id": 17}), Vec::new());
        let reply = RpcFrame::decode(&handle_wire(&mut api, &uninstall.encode().unwrap())).unwrap();
        assert_eq!(
            reply.header["args"],
            json!({"status": 0, "msg": "uninstall dpk successfully!"})
        );
        assert_eq!(api.app_port_calls, vec![17]);
        assert_eq!(api.app_uninstall_calls, vec![17]);
    }

    #[test]
    fn malformed_request_still_gets_a_valid_error_reply() {
        let mut api = FakeApi::default();
        let reply = RpcFrame::decode(&handle_wire(&mut api, b"short")).unwrap();

        assert_eq!(reply.header["args"]["status"], 1);
        assert!(reply.header["args"]["error_info"]
            .as_str()
            .unwrap()
            .contains("shorter"));
    }

    #[test]
    fn dispatches_sdk_resource_query_shape_without_status_wrapper() {
        let mut api = FakeApi::default();
        let query = request(
            "clst_hal",
            json!({"get_resource_para": {"get_resource_type": 9, "board_id": 0}}),
            Vec::new(),
        );
        let reply = RpcFrame::decode(&handle_wire(&mut api, &query.encode().unwrap())).unwrap();

        assert_eq!(reply.header["args"]["error_code"], 0);
        assert_eq!(reply.header["args"]["ret_ctx"]["resource_type"], 9);
        assert_eq!(reply.header["args"]["ret_ctx"]["board_id"], 0);
        assert!(reply.header["args"].get("status").is_none());
    }

    #[test]
    fn dispatches_versioned_registry_management_shapes() {
        let mut api = FakeApi::default();
        let requests = [
            request("registry_catalog_status", json!({}), Vec::new()),
            request(
                "registry_catalog_install",
                json!({
                    "version": "v2",
                    "candidate_root": "/srv/darwin/candidates/v2",
                    "activate": true,
                }),
                Vec::new(),
            ),
            request(
                "registry_catalog_activate",
                json!({"version": "v2"}),
                Vec::new(),
            ),
            request(
                "registry_catalog_uninstall",
                json!({"version": "v1"}),
                Vec::new(),
            ),
        ];
        for request in requests {
            let reply =
                RpcFrame::decode(&handle_wire(&mut api, &request.encode().unwrap())).unwrap();
            assert_eq!(reply.header["args"]["status"], 0);
        }

        assert_eq!(api.catalog_calls[0], json!({"operation": "status"}));
        assert_eq!(
            api.catalog_calls[1],
            json!({
                "operation": "install",
                "version": "v2",
                "candidate_root": "/srv/darwin/candidates/v2",
                "activate": true,
            })
        );
        assert_eq!(
            api.catalog_calls[2],
            json!({"operation": "activate", "version": "v2"})
        );
        assert_eq!(
            api.catalog_calls[3],
            json!({"operation": "uninstall", "version": "v1"})
        );
    }
}
