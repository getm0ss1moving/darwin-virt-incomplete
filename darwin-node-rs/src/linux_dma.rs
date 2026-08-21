//! Experimental direct access to the Xilinx DMA proxy devices.
//!
//! This module is feature-gated and requires an explicit exclusive-access
//! acknowledgement. Opening these mappings while DarwinOS-Node owns them can
//! corrupt another task or wedge the DMA engine.

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::ffi::{c_char, c_int, c_ulong, c_void, CString, OsStr};
use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::ptr::NonNull;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use crate::dma::{
    ChipSyncPhase, DmaBackend, DmaError, DmaOutput, DmaPhase, DmaTraceContext, DmaTransfer,
    DMA_SWITCH_TIME_STEP, DMA_TRANSACTION_END, DMA_TRANSACTION_START,
};
use crate::trace::{emit, TraceEvent};

pub const DMA_BUFFER_BYTES: usize = 4 * 1024 * 1024;
pub const DMA_MAPPING_BYTES: usize = 0x400400;
pub const DMA_STATUS_OFFSET: usize = DMA_BUFFER_BYTES;
pub const DMA_LENGTH_OFFSET: usize = DMA_BUFFER_BYTES + 4;
pub const DMA_RX_CHUNK_BYTES: usize = 8192;
pub const DMA_FLIT_END_MARKER: u32 = u32::MAX;
pub const DMA_TENSOR_END_MARKER: u32 = 0xbb00_0001;
pub const DMA_IOCTL_FINISH_TRANSFER: c_ulong = 0x4004_6161;
pub const DMA_IOCTL_START_TRANSFER: c_ulong = 0x4004_6162;
pub const DMA_IOCTL_TRANSFER: c_ulong = 0x8004_6163;
pub const AXI_REGS_PATH: &str = "/dev/axi-regs";
pub const AXI_REGS_ADDR_TICK: u64 = 1;
pub const AXI_REGS_ADDR_INTER_NODE_SYNC: u64 = 16;
pub const AXI_REGS_ADDR_DMA_TRANSMIT_MODE: u64 = 47;
pub const FOUR_CHANNEL_GLOBAL_SYNC: u32 = 0x0000_8421;
pub const ALL_PRIMARY_CHANNELS_GLOBAL_SYNC: u32 = 0x0000_ffff;
pub const SINGLE_NODE_INTER_NODE_SYNC: u32 = 0x0010_0000;
pub const DMA_FLIT_TRANSMIT_MODE: u32 = 0;
pub const DMA_TENSOR_TRANSMIT_MODE: u32 = 1;
pub const DEFAULT_DRIVER_DIR: &str = "/usr/local/darwinos/node/script/drivers";
pub const DEFAULT_MODULE_STATE_DIR: &str = "/sys/module";
pub const DEFAULT_EXCLUSIVE_LOCK_PATH: &str = "/run/lock/darwin-node-rs.lock";
pub const DEFAULT_PROC_ROOT: &str = "/proc";

const O_RDWR: c_int = 0x2;
const O_EXCL: c_int = 0x80;
const O_NOFOLLOW: c_int = 0x2_0000;
const O_CLOEXEC: c_int = 0x8_0000;
const LOCK_EX: c_int = 2;
const LOCK_NB: c_int = 4;
const PROT_READ: c_int = 0x1;
const PROT_WRITE: c_int = 0x2;
const MAP_SHARED: c_int = 0x1;
const MAX_RX_CHUNKS: usize = 1_048_576;
const RX_ARMING_DELAY: Duration = Duration::from_millis(1);
const RESET_SETTLE_DELAY: Duration = Duration::from_secs(1);
const EXCLUSIVE_ACK: &str = "I_HAVE_STOPPED_DARWINOS_NODE";
const SINGLE_CHIP_INIT_FLITS: [u32; 51] = [
    0xe003_d08f,
    0x8040_0020,
    0x0000_4078,
    0x0000_07f8,
    0x47ff_d7d0,
    0x8040_0020,
    0x0000_4780,
    0x0000_0000,
    0x4000_0000,
    0x8040_0020,
    0x0000_5878,
    0x0000_07f8,
    0x47ff_fff8,
    0x8040_0020,
    0x0000_5f80,
    0x0000_07f8,
    0x47ff_fff8,
    0x8040_0020,
    0x0000_6078,
    0x0000_07f8,
    0x47ff_fff8,
    0x8040_0020,
    0x0000_6780,
    0x0000_07f8,
    0x47ff_fff8,
    0x8040_0020,
    0x0000_6878,
    0x0000_07f8,
    0x47ff_fff8,
    0x8040_0020,
    0x0000_6f80,
    0x0000_07f8,
    0x47ff_fff8,
    0x8040_0020,
    0x0000_1078,
    0x0000_0000,
    0x40a6_f010,
    0x8040_0020,
    0x0000_1f80,
    0x0000_0000,
    0x4188_0000,
    0x8040_0020,
    0x0000_0780,
    0x0000_0000,
    0x4080_0068,
    0x8040_0020,
    0x0000_1078,
    0x0000_0000,
    0x40a6_d000,
    0xc000_0001,
    0xc000_0000,
];

extern "C" {
    fn open(path: *const c_char, flags: c_int, ...) -> c_int;
    fn close(fd: c_int) -> c_int;
    fn mmap(
        address: *mut c_void,
        length: usize,
        protection: c_int,
        flags: c_int,
        fd: c_int,
        offset: isize,
    ) -> *mut c_void;
    fn munmap(address: *mut c_void, length: usize) -> c_int;
    fn ioctl(fd: c_int, request: c_ulong, ...) -> c_int;
    fn flock(fd: c_int, operation: c_int) -> c_int;
}

#[derive(Debug)]
pub struct ExclusiveAccess {
    _lock: File,
    lock_path: PathBuf,
}

impl ExclusiveAccess {
    pub fn acquire_from_env(paths: &[DevicePaths]) -> Result<Self, DmaError> {
        match env::var("DARWIN_NODE_RS_EXCLUSIVE") {
            Ok(value) if value == EXCLUSIVE_ACK => {}
            _ => Err(DmaError::Safety(format!(
                "set DARWIN_NODE_RS_EXCLUSIVE={EXCLUSIVE_ACK} only after the official Node is stopped and no task is active"
            )))?,
        }
        Self::acquire(
            paths,
            Path::new(DEFAULT_EXCLUSIVE_LOCK_PATH),
            Path::new(DEFAULT_PROC_ROOT),
            std::process::id(),
        )
    }

    fn acquire(
        paths: &[DevicePaths],
        lock_path: &Path,
        proc_root: &Path,
        own_pid: u32,
    ) -> Result<Self, DmaError> {
        let lock = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .mode(0o600)
            .custom_flags(O_NOFOLLOW | O_CLOEXEC)
            .open(lock_path)
            .map_err(|error| {
                DmaError::Safety(format!(
                    "cannot open exclusive owner lock {}: {error}",
                    lock_path.display()
                ))
            })?;
        if unsafe { flock(lock.as_raw_fd(), LOCK_EX | LOCK_NB) } != 0 {
            return Err(DmaError::Safety(format!(
                "another Rust Node owns exclusive lock {}: {}",
                lock_path.display(),
                std::io::Error::last_os_error()
            )));
        }
        reject_conflicting_processes(proc_root, paths, own_pid)?;
        Ok(Self {
            _lock: lock,
            lock_path: lock_path.to_path_buf(),
        })
    }

    pub fn lock_path(&self) -> &Path {
        &self.lock_path
    }
}

fn reject_conflicting_processes(
    proc_root: &Path,
    paths: &[DevicePaths],
    own_pid: u32,
) -> Result<(), DmaError> {
    let mut protected = paths
        .iter()
        .flat_map(|paths| [&paths.rx, &paths.tx])
        .map(PathBuf::from)
        .collect::<BTreeSet<_>>();
    protected.insert(PathBuf::from(AXI_REGS_PATH));
    for path in protected.clone() {
        if let Ok(canonical) = path.canonicalize() {
            protected.insert(canonical);
        }
    }

    let processes = fs_entries(proc_root, "inspect process table")?;
    for process in processes {
        let Some(pid) = process
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        if pid == own_pid {
            continue;
        }
        let process_path = process.path();
        if is_official_node_process(&process_path)? {
            return Err(DmaError::Safety(format!(
                "official DarwinOS-Node is still running as PID {pid}"
            )));
        }

        let fd_path = process_path.join("fd");
        let descriptors = match std::fs::read_dir(&fd_path) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
                return Err(DmaError::Safety(format!(
                    "cannot inspect PID {pid} file descriptors: {error}"
                )))
            }
            Err(error) => {
                return Err(DmaError::Safety(format!(
                    "cannot inspect PID {pid} file descriptors: {error}"
                )))
            }
        };
        for descriptor in descriptors {
            let descriptor = match descriptor {
                Ok(descriptor) => descriptor,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(DmaError::Safety(format!(
                        "cannot inspect PID {pid} file descriptor: {error}"
                    )))
                }
            };
            let target = match std::fs::read_link(descriptor.path()) {
                Ok(target) => target,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(DmaError::Safety(format!(
                        "cannot resolve PID {pid} file descriptor: {error}"
                    )))
                }
            };
            if protected.contains(&target) {
                return Err(DmaError::Safety(format!(
                    "PID {pid} already holds protected device {}",
                    target.display()
                )));
            }
        }
    }
    Ok(())
}

fn fs_entries(path: &Path, operation: &'static str) -> Result<Vec<std::fs::DirEntry>, DmaError> {
    std::fs::read_dir(path)
        .map_err(|error| DmaError::Safety(format!("{operation} {}: {error}", path.display())))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| DmaError::Safety(format!("{operation} {}: {error}", path.display())))
}

fn is_official_node_process(process_path: &Path) -> Result<bool, DmaError> {
    let comm_path = process_path.join("comm");
    match std::fs::read_to_string(&comm_path) {
        Ok(comm) if comm.trim() == "DarwinOS-Node" => return Ok(true),
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
            return Err(DmaError::Safety(format!(
                "cannot inspect process name {}: {error}",
                comm_path.display()
            )))
        }
        Err(error) => {
            return Err(DmaError::Safety(format!(
                "cannot inspect process name {}: {error}",
                comm_path.display()
            )))
        }
    }
    let cmdline_path = process_path.join("cmdline");
    let cmdline = match std::fs::read(&cmdline_path) {
        Ok(cmdline) => cmdline,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
            return Err(DmaError::Safety(format!(
                "cannot inspect process command {}: {error}",
                cmdline_path.display()
            )))
        }
        Err(error) => {
            return Err(DmaError::Safety(format!(
                "cannot inspect process command {}: {error}",
                cmdline_path.display()
            )))
        }
    };
    Ok(cmdline.split(|byte| *byte == 0).any(|argument| {
        let argument = String::from_utf8_lossy(argument);
        Path::new(argument.as_ref())
            .file_name()
            .is_some_and(|name| name == "DarwinOS-Node")
    }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DevicePaths {
    pub port: u32,
    pub rx: String,
    pub tx: String,
}

#[derive(Debug, Clone, Copy)]
enum TransferDirection {
    Tx,
    Rx,
}

impl DevicePaths {
    pub fn darwin_defaults() -> Vec<Self> {
        vec![
            Self::new(0, "/dev/dma_proxy_rx", "/dev/dma_proxy_tx"),
            Self::new(1, "/dev/dma_proxy_rx1", "/dev/dma_proxy_tx1"),
            Self::new(2, "/dev/dma_proxy_rx3", "/dev/dma_proxy_tx3"),
            Self::new(3, "/dev/dma_proxy_rx4", "/dev/dma_proxy_tx4"),
        ]
    }

    pub fn new(port: u32, rx: impl Into<String>, tx: impl Into<String>) -> Self {
        Self {
            port,
            rx: rx.into(),
            tx: tx.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResetConfig {
    pub driver_dir: PathBuf,
    pub module_state_dir: PathBuf,
    pub rmmod: PathBuf,
    pub insmod: PathBuf,
    pub modules: Vec<String>,
    pub settle_delay: Duration,
}

impl ResetConfig {
    pub fn darwin_four_channel_defaults() -> Self {
        Self {
            driver_dir: env::var_os("DARWIN_NODE_RS_DRIVER_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from(DEFAULT_DRIVER_DIR)),
            module_state_dir: env::var_os("DARWIN_NODE_RS_MODULE_STATE_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from(DEFAULT_MODULE_STATE_DIR)),
            rmmod: env::var_os("DARWIN_NODE_RS_RMMOD")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("/sbin/rmmod")),
            insmod: env::var_os("DARWIN_NODE_RS_INSMOD")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("/sbin/insmod")),
            modules: ["dma_proxy", "dma_proxy1", "dma_proxy3", "dma_proxy4"]
                .into_iter()
                .map(str::to_string)
                .collect(),
            settle_delay: RESET_SETTLE_DELAY,
        }
    }
}

#[derive(Debug)]
pub struct LinuxDma {
    channels: BTreeMap<u32, Channel>,
    axi_regs: Option<AxiRegs>,
    paths: Vec<DevicePaths>,
    reset_config: ResetConfig,
    trace_context: DmaTraceContext,
    _exclusive: ExclusiveAccess,
}

impl LinuxDma {
    pub fn open_exclusive(
        paths: &[DevicePaths],
        exclusive: ExclusiveAccess,
    ) -> Result<Self, DmaError> {
        Self::open_exclusive_with_reset_config(
            paths,
            exclusive,
            ResetConfig::darwin_four_channel_defaults(),
        )
    }

    pub fn open_exclusive_with_reset_config(
        paths: &[DevicePaths],
        exclusive: ExclusiveAccess,
        reset_config: ResetConfig,
    ) -> Result<Self, DmaError> {
        let channels = open_channels(paths)?;
        let axi_regs = AxiRegs::open(AXI_REGS_PATH)?;
        Ok(Self {
            channels,
            axi_regs: Some(axi_regs),
            paths: paths.to_vec(),
            reset_config,
            trace_context: DmaTraceContext::default(),
            _exclusive: exclusive,
        })
    }

    fn reset_hardware(&mut self) -> Result<(), DmaError> {
        // Match DmaIoFinish + UnloadChipDriver before unloading kernel modules.
        self.channels.clear();
        self.axi_regs.take();

        let mut axi_regs = AxiRegs::open(AXI_REGS_PATH)?;
        axi_regs.write_register(0, 0)?;
        axi_regs.write_register(AXI_REGS_ADDR_TICK, FOUR_CHANNEL_GLOBAL_SYNC)?;
        axi_regs.write_register(AXI_REGS_ADDR_DMA_TRANSMIT_MODE, DMA_FLIT_TRANSMIT_MODE)?;
        reinstall_dma_modules(&self.reset_config)?;

        self.channels = open_channels(&self.paths)?;
        self.axi_regs = Some(axi_regs);
        let channel = self.channels.get_mut(&0).ok_or(DmaError::MissingPort(0))?;
        channel.send_receive(&SINGLE_CHIP_INIT_FLITS, false)?;
        thread::sleep(self.reset_config.settle_delay);
        Ok(())
    }

    fn write_global_sync_state(&mut self, synchronized: bool) -> Result<(), DmaError> {
        let tick_state = if synchronized {
            ALL_PRIMARY_CHANNELS_GLOBAL_SYNC
        } else {
            FOUR_CHANNEL_GLOBAL_SYNC
        };
        let axi_regs = self.axi_regs.as_mut().ok_or_else(|| {
            DmaError::Protocol("AXI register device is unavailable after reset failure".to_string())
        })?;
        axi_regs.write_register(AXI_REGS_ADDR_TICK, tick_state)?;
        // sys_accelerate_autoticklen is disabled in the supported single-board
        // configuration, so both official RestGlobalSyncState variants write
        // the same inter-node synchronization value.
        axi_regs.write_register(AXI_REGS_ADDR_INTER_NODE_SYNC, SINGLE_NODE_INTER_NODE_SYNC)
    }

    fn write_dma_transmit_mode(&mut self, mode: u32) -> Result<(), DmaError> {
        let axi_regs = self.axi_regs.as_mut().ok_or_else(|| {
            DmaError::Protocol("AXI register device is unavailable after reset failure".to_string())
        })?;
        axi_regs.write_register(AXI_REGS_ADDR_DMA_TRANSMIT_MODE, mode)
    }
}

fn open_channels(paths: &[DevicePaths]) -> Result<BTreeMap<u32, Channel>, DmaError> {
    let mut channels = BTreeMap::new();
    for path in paths {
        if channels.contains_key(&path.port) {
            return Err(DmaError::Protocol(format!(
                "duplicate DMA port {}",
                path.port
            )));
        }
        channels.insert(path.port, Channel::open(path)?);
    }
    Ok(channels)
}

fn reinstall_dma_modules(config: &ResetConfig) -> Result<(), DmaError> {
    for module in &config.modules {
        let module_state = config.module_state_dir.join(module);
        match module_state.try_exists() {
            Ok(true) => run_module_command(
                &config.rmmod,
                OsStr::new(module),
                "remove DMA driver module",
            )?,
            Ok(false) => {}
            Err(error) => {
                return Err(DmaError::Io {
                    operation: "inspect DMA driver module",
                    detail: format!("{}: {error}", module_state.display()),
                });
            }
        }
        let module_path = resolve_module_path(config, module)?;
        run_module_command(
            &config.insmod,
            module_path.as_os_str(),
            "install DMA driver module",
        )?;
    }
    Ok(())
}

fn resolve_module_path(config: &ResetConfig, module: &str) -> Result<PathBuf, DmaError> {
    let candidates = [
        config
            .driver_dir
            .join(format!("{}.ko", module.replace('_', "-"))),
        config.driver_dir.join(format!("{module}.ko")),
    ];
    for candidate in &candidates {
        match candidate.try_exists() {
            Ok(true) => return Ok(candidate.clone()),
            Ok(false) => {}
            Err(error) => {
                return Err(DmaError::Io {
                    operation: "inspect DMA driver file",
                    detail: format!("{}: {error}", candidate.display()),
                })
            }
        }
    }
    Err(DmaError::Io {
        operation: "locate DMA driver file",
        detail: candidates
            .iter()
            .map(|path| path.display().to_string())
            .collect::<Vec<_>>()
            .join(" or "),
    })
}

fn run_module_command(
    executable: &PathBuf,
    argument: &OsStr,
    operation: &'static str,
) -> Result<(), DmaError> {
    let argument_display = argument.to_string_lossy();
    let output = Command::new(executable)
        .arg(argument)
        .output()
        .map_err(|error| DmaError::Io {
            operation,
            detail: format!("{} {argument_display}: {error}", executable.display()),
        })?;
    if output.status.success() {
        return Ok(());
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    Err(DmaError::Io {
        operation,
        detail: format!(
            "{} {argument_display} exited with {}: {}",
            executable.display(),
            output.status,
            stderr.trim()
        ),
    })
}

impl DmaBackend for LinuxDma {
    fn set_trace_context(&mut self, context: DmaTraceContext) {
        self.trace_context = context;
    }

    fn transact(
        &mut self,
        phase: DmaPhase,
        transfers: &[DmaTransfer],
    ) -> Result<Vec<DmaOutput>, DmaError> {
        let wait_for_reply = phase_waits_for_reply(&phase);
        let frame_transaction = phase_needs_transaction_frame(&phase);
        let end_marker = phase_end_marker(&phase);
        let tensor_mode = phase == DmaPhase::Tensor;
        let phase_name = format!("{phase:?}");
        let ticks = match &phase {
            DmaPhase::Spike { ticks } => Some(*ticks),
            _ => None,
        };
        let trace_context = self.trace_context;
        let mut requested = BTreeSet::new();
        for transfer in transfers {
            if !requested.insert(transfer.port) {
                return Err(DmaError::Protocol(format!(
                    "DMA round contains duplicate port {}",
                    transfer.port
                )));
            }
            if !self.channels.contains_key(&transfer.port) {
                return Err(DmaError::MissingPort(transfer.port));
            }
        }

        if tensor_mode {
            self.write_dma_transmit_mode(DMA_TENSOR_TRANSMIT_MODE)?;
        }

        let transfer_result = thread::scope(|scope| {
            let mut handles = Vec::with_capacity(transfers.len());
            for (port, channel) in self.channels.iter_mut() {
                let Some(transfer) = transfers.iter().find(|item| item.port == *port) else {
                    continue;
                };
                let port = *port;
                let phase_name = phase_name.clone();
                handles.push((
                    port,
                    scope.spawn(move || {
                        let started = std::time::Instant::now();
                        let result = if wait_for_reply {
                            channel.send_receive_timed(
                                &transfer.flits,
                                frame_transaction,
                                end_marker,
                            )
                        } else {
                            channel.send_timed(&transfer.flits)
                        };
                        let mut event = TraceEvent::new("dma", "transact")
                            .request_id(trace_context.request_id)
                            .task_id(trace_context.task_id)
                            .dma_phase(phase_name)
                            .dma_port(port)
                            .duration(started)
                            .input_bytes(transfer.flits.len().saturating_mul(4))
                            .input_flits(transfer.flits.len());
                        if let Some(ticks) = ticks {
                            event = event.ticks(ticks);
                        }
                        match &result {
                            Ok(timed) => {
                                event = event
                                    .output_bytes(timed.flits.len().saturating_mul(4))
                                    .output_flits(timed.flits.len());
                                let mut tx_event = TraceEvent::new("dma", "tx")
                                    .request_id(trace_context.request_id)
                                    .task_id(trace_context.task_id)
                                    .dma_phase(event.dma_phase.clone().unwrap_or_default())
                                    .dma_port(port)
                                    .duration_us(timed.tx_us)
                                    .input_bytes(timed.tx_flits.saturating_mul(4))
                                    .input_flits(timed.tx_flits);
                                if let Some(ticks) = ticks {
                                    tx_event = tx_event.ticks(ticks);
                                }
                                emit(tx_event);
                                if let Some(rx_us) = timed.rx_us {
                                    let mut rx_event = TraceEvent::new("dma", "rx")
                                        .request_id(trace_context.request_id)
                                        .task_id(trace_context.task_id)
                                        .dma_phase(event.dma_phase.clone().unwrap_or_default())
                                        .dma_port(port)
                                        .duration_us(rx_us)
                                        .output_bytes(timed.flits.len().saturating_mul(4))
                                        .output_flits(timed.flits.len());
                                    if let Some(ticks) = ticks {
                                        rx_event = rx_event.ticks(ticks);
                                    }
                                    emit(rx_event);
                                }
                            }
                            Err(error) => {
                                event = event.outcome("error").detail(error.to_string());
                            }
                        }
                        emit(event);
                        result.map(|timed| timed.flits)
                    }),
                ));
            }

            let mut output = Vec::with_capacity(handles.len());
            for (port, handle) in handles {
                let flits = handle.join().map_err(|_| DmaError::Io {
                    operation: "DMA worker",
                    detail: format!("port {port} panicked"),
                })??;
                output.push(DmaOutput { port, flits });
            }
            output.sort_by_key(|item| item.port);
            Ok(output)
        });

        if !tensor_mode {
            return transfer_result;
        }
        finish_tensor_transfer(transfer_result, || {
            self.write_dma_transmit_mode(DMA_FLIT_TRANSMIT_MODE)
        })
    }

    fn synchronize(&mut self, _phase: ChipSyncPhase) -> Result<(), DmaError> {
        // The current board is node 0 in single-node mode. The official Node
        // writes these same values both before and after every spike command.
        self.write_global_sync_state(false)
    }

    fn align_time_parity(&mut self) -> Result<(), DmaError> {
        let transfers = self
            .channels
            .keys()
            .copied()
            .map(|port| DmaTransfer {
                port,
                flits: vec![
                    DMA_TRANSACTION_START,
                    DMA_SWITCH_TIME_STEP,
                    DMA_TRANSACTION_END,
                ]
                .into(),
            })
            .collect::<Vec<_>>();

        let alignment_result = (|| {
            self.write_global_sync_state(true)?;
            self.transact(DmaPhase::TimeParityAlign, &transfers)?;
            Ok(())
        })();
        let restore_result = self.write_global_sync_state(false);

        match (alignment_result, restore_result) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
            (Err(error), Err(restore_error)) => Err(DmaError::Safety(format!(
                "time parity alignment failed: {error}; restoring asynchronous mode also failed: {restore_error}"
            ))),
        }
    }

    fn reset(&mut self) -> Result<(), DmaError> {
        self.reset_hardware()
    }
}

#[derive(Debug)]
struct AxiRegs {
    file: File,
}

impl AxiRegs {
    fn open(path: &str) -> Result<Self, DmaError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map_err(|error| DmaError::Io {
                operation: "open AXI register device",
                detail: error.to_string(),
            })?;
        Ok(Self { file })
    }

    fn write_register(&mut self, register: u64, value: u32) -> Result<(), DmaError> {
        // The axi-regs driver interprets f_pos as a register index, not a byte
        // offset. DarwinOS-Node likewise seeks to 1 and 16 directly.
        self.file
            .seek(SeekFrom::Start(register))
            .map_err(|error| DmaError::Io {
                operation: "seek AXI register",
                detail: error.to_string(),
            })?;
        self.file
            .write_all(&value.to_le_bytes())
            .map_err(|error| DmaError::Io {
                operation: "write AXI register",
                detail: error.to_string(),
            })
    }
}

#[derive(Debug)]
struct Channel {
    port: u32,
    rx_fd: c_int,
    tx_fd: c_int,
    rx_map: NonNull<u8>,
    tx_map: NonNull<u8>,
}

struct TimedChannelTransfer {
    flits: Vec<u32>,
    tx_flits: usize,
    tx_us: u64,
    rx_us: Option<u64>,
}

// Each Channel owns distinct fds and mappings. A round lends each Channel to
// exactly one scoped worker.
unsafe impl Send for Channel {}

impl Channel {
    fn open(paths: &DevicePaths) -> Result<Self, DmaError> {
        let rx_fd = open_device(&paths.rx)?;
        let tx_fd = match open_device(&paths.tx) {
            Ok(fd) => fd,
            Err(error) => {
                unsafe {
                    close(rx_fd);
                }
                return Err(error);
            }
        };
        let rx_map = match map_device(rx_fd, "mmap RX") {
            Ok(mapping) => mapping,
            Err(error) => {
                unsafe {
                    close(rx_fd);
                    close(tx_fd);
                }
                return Err(error);
            }
        };
        let tx_map = match map_device(tx_fd, "mmap TX") {
            Ok(mapping) => mapping,
            Err(error) => {
                unsafe {
                    munmap(rx_map.as_ptr().cast(), DMA_MAPPING_BYTES);
                    close(rx_fd);
                    close(tx_fd);
                }
                return Err(error);
            }
        };

        Ok(Self {
            port: paths.port,
            rx_fd,
            tx_fd,
            rx_map,
            tx_map,
        })
    }

    fn send_receive(&mut self, flits: &[u32], frame: bool) -> Result<Vec<u32>, DmaError> {
        self.send_receive_timed(flits, frame, DMA_FLIT_END_MARKER)
            .map(|transfer| transfer.flits)
    }

    fn send_receive_timed(
        &mut self,
        flits: &[u32],
        frame: bool,
        end_marker: u32,
    ) -> Result<TimedChannelTransfer, DmaError> {
        let port = self.port;
        let rx_fd = self.rx_fd;
        let tx_fd = self.tx_fd;
        let rx_address = self.rx_map.as_ptr() as usize;
        let tx_address = self.tx_map.as_ptr() as usize;
        let (ready_tx, ready_rx) = mpsc::sync_channel(0);

        thread::scope(|scope| {
            let receiver = scope.spawn(move || {
                let started = std::time::Instant::now();
                let result = receive_until_marker(port, rx_fd, rx_address, ready_tx, end_marker);
                (result, crate::trace::elapsed_us(started))
            });
            ready_rx.recv().map_err(|error| DmaError::Io {
                operation: "start RX worker",
                detail: error.to_string(),
            })?;
            // DarwinOS-Node launches a blocking RX XFER in a worker before it
            // submits TX. Give that worker time to enter the driver after the
            // userspace readiness handoff.
            thread::sleep(RX_ARMING_DELAY);

            let framed_flits;
            let tx_flits = if frame {
                framed_flits = frame_transaction(flits);
                framed_flits.as_slice()
            } else {
                flits
            };
            let tx_started = std::time::Instant::now();
            let tx_flit_count = tx_flits.len();
            let send_result = send_all(port, tx_fd, tx_address, tx_flits);
            let tx_us = crate::trace::elapsed_us(tx_started);
            let (receive_result, rx_us) = receiver.join().map_err(|_| DmaError::Io {
                operation: "RX worker",
                detail: format!("port {port} panicked"),
            })?;
            send_result?;
            Ok(TimedChannelTransfer {
                flits: receive_result?,
                tx_flits: tx_flit_count,
                tx_us,
                rx_us: Some(rx_us),
            })
        })
    }

    fn send(&mut self, flits: &[u32]) -> Result<(), DmaError> {
        send_all(self.port, self.tx_fd, self.tx_map.as_ptr() as usize, flits)
    }

    fn send_timed(&mut self, flits: &[u32]) -> Result<TimedChannelTransfer, DmaError> {
        let started = std::time::Instant::now();
        self.send(flits)?;
        Ok(TimedChannelTransfer {
            flits: Vec::new(),
            tx_flits: flits.len(),
            tx_us: crate::trace::elapsed_us(started),
            rx_us: None,
        })
    }
}

impl Drop for Channel {
    fn drop(&mut self) {
        unsafe {
            munmap(self.rx_map.as_ptr().cast(), DMA_MAPPING_BYTES);
            munmap(self.tx_map.as_ptr().cast(), DMA_MAPPING_BYTES);
            close(self.rx_fd);
            close(self.tx_fd);
        }
    }
}

fn open_device(path: &str) -> Result<c_int, DmaError> {
    let c_path = CString::new(path).map_err(|error| DmaError::Io {
        operation: "encode device path",
        detail: error.to_string(),
    })?;
    let fd = unsafe { open(c_path.as_ptr(), O_RDWR | O_EXCL) };
    if fd < 0 {
        return Err(last_os_error("open DMA device"));
    }
    Ok(fd)
}

fn map_device(fd: c_int, operation: &'static str) -> Result<NonNull<u8>, DmaError> {
    let mapped = unsafe {
        mmap(
            std::ptr::null_mut(),
            DMA_MAPPING_BYTES,
            PROT_READ | PROT_WRITE,
            MAP_SHARED,
            fd,
            0,
        )
    };
    if mapped as isize == -1 {
        return Err(last_os_error(operation));
    }
    NonNull::new(mapped.cast()).ok_or_else(|| DmaError::Io {
        operation,
        detail: "mmap returned null".to_string(),
    })
}

fn send_all(port: u32, fd: c_int, address: usize, flits: &[u32]) -> Result<(), DmaError> {
    let bytes = flits.len().checked_mul(4).ok_or(DmaError::InvalidLength {
        port,
        bytes: usize::MAX,
    })?;
    let source = flits.as_ptr().cast::<u8>();
    let mut offset = 0;
    while offset < bytes {
        let chunk = (bytes - offset).min(DMA_BUFFER_BYTES);
        unsafe {
            std::ptr::copy_nonoverlapping(source.add(offset), address as *mut u8, chunk);
            write_length(address, chunk as u32);
        }
        transfer(fd, "transfer DMA TX")?;
        check_status(port, address, TransferDirection::Tx)?;
        offset += chunk;
    }
    Ok(())
}

fn phase_waits_for_reply(phase: &DmaPhase) -> bool {
    // A parity-alignment tick produces RX tick markers even though its output is
    // not returned to Cluster. Drain all participating channels here so those
    // markers cannot leak into the following task's spike reply.
    !matches!(phase, DmaPhase::TickLength)
}

fn phase_needs_transaction_frame(phase: &DmaPhase) -> bool {
    !matches!(
        phase,
        DmaPhase::TickLength
            | DmaPhase::TimeParityAlign
            | DmaPhase::Spike { .. }
            | DmaPhase::Tensor
    )
}

fn phase_end_marker(phase: &DmaPhase) -> u32 {
    match phase {
        DmaPhase::Tensor => DMA_TENSOR_END_MARKER,
        _ => DMA_FLIT_END_MARKER,
    }
}

fn finish_tensor_transfer<F>(
    transfer_result: Result<Vec<DmaOutput>, DmaError>,
    restore_flit_mode: F,
) -> Result<Vec<DmaOutput>, DmaError>
where
    F: FnOnce() -> Result<(), DmaError>,
{
    let restore_result = restore_flit_mode();
    match (transfer_result, restore_result) {
        (Ok(output), Ok(())) => Ok(output),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(error), Err(restore_error)) => Err(DmaError::Safety(format!(
            "Tensor DMA failed: {error}; restoring FLIT transmit mode also failed: {restore_error}"
        ))),
    }
}

fn frame_transaction(flits: &[u32]) -> Vec<u32> {
    let mut framed = Vec::with_capacity(flits.len() + 2);
    framed.push(DMA_TRANSACTION_START);
    framed.extend_from_slice(flits);
    framed.push(DMA_TRANSACTION_END);
    framed
}

fn receive_until_marker(
    port: u32,
    fd: c_int,
    address: usize,
    ready: mpsc::SyncSender<()>,
    end_marker: u32,
) -> Result<Vec<u32>, DmaError> {
    let mut output = Vec::new();
    let mut announced = false;
    for _ in 0..MAX_RX_CHUNKS {
        unsafe {
            write_length(address, DMA_RX_CHUNK_BYTES as u32);
        }
        if !announced {
            ready.send(()).map_err(|error| DmaError::Io {
                operation: "announce RX readiness",
                detail: error.to_string(),
            })?;
            announced = true;
        }
        transfer(fd, "transfer DMA RX")?;
        check_status(port, address, TransferDirection::Rx)?;
        let length = unsafe { read_length(address) as usize };
        if length > DMA_BUFFER_BYTES || length % 4 != 0 {
            return Err(DmaError::InvalidLength {
                port,
                bytes: length,
            });
        }
        let words = length / 4;
        let base = address as *const u32;
        for index in 0..words {
            output.push(unsafe { std::ptr::read_volatile(base.add(index)) });
        }
        if output.last() == Some(&end_marker) {
            output.pop();
            return Ok(output);
        }
    }
    Err(DmaError::Protocol(format!(
        "port {port} did not return DMA end marker 0x{end_marker:08x}"
    )))
}

fn transfer(fd: c_int, operation: &'static str) -> Result<(), DmaError> {
    ioctl_zero(fd, DMA_IOCTL_TRANSFER, operation)
}

fn ioctl_zero(fd: c_int, request: c_ulong, operation: &'static str) -> Result<(), DmaError> {
    let result = unsafe { ioctl(fd, request, 0 as c_int) };
    if result < 0 {
        return Err(last_os_error(operation));
    }
    Ok(())
}

fn check_status(port: u32, address: usize, direction: TransferDirection) -> Result<(), DmaError> {
    let status = unsafe { std::ptr::read_volatile((address + DMA_STATUS_OFFSET) as *const u32) };
    match status {
        0 | 1 => Ok(()),
        2 => Err(match direction {
            TransferDirection::Tx => DmaError::TxTimeout { port },
            TransferDirection::Rx => DmaError::RxTimeout { port },
        }),
        3 => Err(DmaError::Io {
            operation: match direction {
                TransferDirection::Tx => "DMA TX",
                TransferDirection::Rx => "DMA RX",
            },
            detail: format!("port {port} reported an error"),
        }),
        other => Err(DmaError::Protocol(format!(
            "port {port} returned unknown proxy status {other}"
        ))),
    }
}

unsafe fn write_length(address: usize, length: u32) {
    std::ptr::write_volatile((address + DMA_LENGTH_OFFSET) as *mut u32, length);
}

unsafe fn read_length(address: usize) -> u32 {
    std::ptr::read_volatile((address + DMA_LENGTH_OFFSET) as *const u32)
}

fn last_os_error(operation: &'static str) -> DmaError {
    DmaError::Io {
        operation,
        detail: std::io::Error::last_os_error().to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        check_status, finish_tensor_transfer, frame_transaction, phase_end_marker,
        phase_needs_transaction_frame, phase_waits_for_reply, reinstall_dma_modules, DevicePaths,
        ExclusiveAccess, ResetConfig, TransferDirection, ALL_PRIMARY_CHANNELS_GLOBAL_SYNC,
        AXI_REGS_ADDR_DMA_TRANSMIT_MODE, AXI_REGS_ADDR_INTER_NODE_SYNC, AXI_REGS_ADDR_TICK,
        DMA_FLIT_END_MARKER, DMA_FLIT_TRANSMIT_MODE, DMA_IOCTL_FINISH_TRANSFER,
        DMA_IOCTL_START_TRANSFER, DMA_IOCTL_TRANSFER, DMA_MAPPING_BYTES, DMA_STATUS_OFFSET,
        DMA_TENSOR_END_MARKER, DMA_TENSOR_TRANSMIT_MODE, FOUR_CHANNEL_GLOBAL_SYNC,
        SINGLE_CHIP_INIT_FLITS, SINGLE_NODE_INTER_NODE_SYNC,
    };
    use crate::dma::{
        DmaError, DmaOutput, DmaPhase, DMA_SWITCH_TIME_STEP, DMA_TRANSACTION_END,
        DMA_TRANSACTION_START,
    };
    use std::cell::Cell;
    use std::fs;
    use std::os::unix::fs::symlink;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    static TEST_DIRECTORY_SEQUENCE: AtomicU64 = AtomicU64::new(1);

    fn exclusive_test_root(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!(
            "darwin-node-rs-exclusive-{name}-{}-{}",
            std::process::id(),
            TEST_DIRECTORY_SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(root.join("proc")).unwrap();
        root
    }

    fn add_fake_process(root: &std::path::Path, pid: u32, comm: &str, command: &str) -> PathBuf {
        let process = root.join("proc").join(pid.to_string());
        fs::create_dir_all(process.join("fd")).unwrap();
        fs::write(process.join("comm"), format!("{comm}\n")).unwrap();
        fs::write(process.join("cmdline"), format!("{command}\0")).unwrap();
        process
    }

    fn one_test_port() -> Vec<DevicePaths> {
        vec![DevicePaths::new(
            0,
            "/dev/dma_proxy_rx",
            "/dev/dma_proxy_tx",
        )]
    }

    #[test]
    fn dma_proxy_ioctl_numbers_match_driver_abi() {
        assert_eq!(DMA_IOCTL_FINISH_TRANSFER, 0x4004_6161);
        assert_eq!(DMA_IOCTL_START_TRANSFER, 0x4004_6162);
        assert_eq!(DMA_IOCTL_TRANSFER, 0x8004_6163);
    }

    #[test]
    fn synchronous_transfer_is_not_an_async_start() {
        assert_ne!(DMA_IOCTL_TRANSFER, DMA_IOCTL_START_TRANSFER);
        assert_ne!(DMA_IOCTL_TRANSFER, DMA_IOCTL_FINISH_TRANSFER);
    }

    #[test]
    fn transaction_framing_matches_official_node() {
        assert_eq!(
            frame_transaction(&[0x8240_0020, 0x1234_5678]),
            vec![
                DMA_TRANSACTION_START,
                0x8240_0020,
                0x1234_5678,
                DMA_TRANSACTION_END,
            ]
        );
    }

    #[test]
    fn parity_alignment_drains_its_hardware_reply() {
        assert!(!phase_waits_for_reply(&DmaPhase::TickLength));
        assert!(phase_waits_for_reply(&DmaPhase::TimeParityAlign));
        assert!(phase_waits_for_reply(&DmaPhase::Deploy));
        assert!(phase_waits_for_reply(&DmaPhase::Enable));
        assert!(phase_waits_for_reply(&DmaPhase::Spike { ticks: 10 }));
        assert!(phase_waits_for_reply(&DmaPhase::Tensor));
    }

    #[test]
    fn spike_is_already_framed_by_the_tick_aggregator() {
        assert!(phase_needs_transaction_frame(&DmaPhase::Deploy));
        assert!(!phase_needs_transaction_frame(&DmaPhase::TickLength));
        assert!(!phase_needs_transaction_frame(&DmaPhase::TimeParityAlign));
        assert!(!phase_needs_transaction_frame(&DmaPhase::Spike {
            ticks: 10
        }));
        assert!(!phase_needs_transaction_frame(&DmaPhase::Tensor));
    }

    #[test]
    fn single_node_sync_registers_match_the_official_binary() {
        assert_eq!(AXI_REGS_ADDR_TICK, 1);
        assert_eq!(AXI_REGS_ADDR_INTER_NODE_SYNC, 16);
        assert_eq!(FOUR_CHANNEL_GLOBAL_SYNC, 0x8421);
        assert_eq!(ALL_PRIMARY_CHANNELS_GLOBAL_SYNC, 0x0000_ffff);
        assert_eq!(SINGLE_NODE_INTER_NODE_SYNC, 0x0010_0000);
        assert_eq!(
            [
                DMA_TRANSACTION_START,
                DMA_SWITCH_TIME_STEP,
                DMA_TRANSACTION_END,
            ],
            [0xc000_0001, 0xd800_0000, 0xc000_0000]
        );
    }

    #[test]
    fn receive_markers_match_the_two_official_dma_modes() {
        assert_eq!(DMA_FLIT_END_MARKER, 0xffff_ffff);
        assert_eq!(DMA_TENSOR_END_MARKER, 0xbb00_0001);
        assert_eq!(phase_end_marker(&DmaPhase::Read), DMA_FLIT_END_MARKER);
        assert_eq!(phase_end_marker(&DmaPhase::Tensor), DMA_TENSOR_END_MARKER);
    }

    #[test]
    fn tensor_transfer_always_attempts_to_restore_flit_mode() {
        let restore_attempts = Cell::new(0);
        let output = vec![DmaOutput {
            port: 2,
            flits: vec![7],
        }];
        assert_eq!(
            finish_tensor_transfer(Ok(output.clone()), || {
                restore_attempts.set(restore_attempts.get() + 1);
                Ok(())
            }),
            Ok(output)
        );
        assert_eq!(restore_attempts.get(), 1);

        restore_attempts.set(0);
        let transfer_error = DmaError::TxTimeout { port: 2 };
        assert_eq!(
            finish_tensor_transfer(Err(transfer_error.clone()), || {
                restore_attempts.set(restore_attempts.get() + 1);
                Ok(())
            }),
            Err(transfer_error.clone())
        );
        assert_eq!(restore_attempts.get(), 1);

        restore_attempts.set(0);
        let error = finish_tensor_transfer(Err(transfer_error), || {
            restore_attempts.set(restore_attempts.get() + 1);
            Err(DmaError::Io {
                operation: "restore Tensor DMA mode",
                detail: "injected".to_string(),
            })
        })
        .unwrap_err();
        assert_eq!(restore_attempts.get(), 1);
        let DmaError::Safety(detail) = error else {
            panic!("combined Tensor failures must require recovery");
        };
        assert!(detail.contains("DMA TX on port 2 timed out"));
        assert!(detail.contains("restore Tensor DMA mode failed: injected"));
    }

    #[test]
    fn proxy_timeout_and_error_status_keep_transfer_direction() {
        let mut mapping = vec![0_u32; DMA_MAPPING_BYTES / 4];
        let address = mapping.as_mut_ptr() as usize;
        mapping[DMA_STATUS_OFFSET / 4] = 2;
        assert_eq!(
            check_status(2, address, TransferDirection::Tx).unwrap_err(),
            DmaError::TxTimeout { port: 2 }
        );
        assert_eq!(
            check_status(3, address, TransferDirection::Rx).unwrap_err(),
            DmaError::RxTimeout { port: 3 }
        );

        mapping[DMA_STATUS_OFFSET / 4] = 3;
        assert!(check_status(2, address, TransferDirection::Tx)
            .unwrap_err()
            .to_string()
            .contains("DMA TX failed"));
        assert!(check_status(3, address, TransferDirection::Rx)
            .unwrap_err()
            .to_string()
            .contains("DMA RX failed"));
    }

    #[test]
    fn physical_reset_constants_match_the_official_arm_binary() {
        assert_eq!(AXI_REGS_ADDR_DMA_TRANSMIT_MODE, 47);
        assert_eq!(DMA_FLIT_TRANSMIT_MODE, 0);
        assert_eq!(DMA_TENSOR_TRANSMIT_MODE, 1);
        assert_eq!(SINGLE_CHIP_INIT_FLITS.len() * 4, 204);
        assert_eq!(SINGLE_CHIP_INIT_FLITS[0], 0xe003_d08f);
        assert_eq!(
            &SINGLE_CHIP_INIT_FLITS[48..],
            &[0x40a6_d000, 0xc000_0001, 0xc000_0000]
        );

        assert_eq!(
            ResetConfig::darwin_four_channel_defaults().modules,
            ["dma_proxy", "dma_proxy1", "dma_proxy3", "dma_proxy4"]
        );
    }

    #[test]
    fn exclusive_gate_rejects_an_official_node_process_without_open_devices() {
        for (index, comm) in ["DarwinOS-Node", "launcher"].into_iter().enumerate() {
            let root = exclusive_test_root(&format!("official-node-{index}"));
            add_fake_process(
                &root,
                101,
                comm,
                "/usr/local/darwinos/node/bin/DarwinOS-Node",
            );
            let error = ExclusiveAccess::acquire(
                &one_test_port(),
                &root.join("owner.lock"),
                &root.join("proc"),
                999,
            )
            .unwrap_err();
            assert!(error.to_string().contains("still running as PID 101"));
            fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn exclusive_gate_rejects_a_dma_or_axi_file_descriptor_owner() {
        for (index, target) in ["/dev/dma_proxy_tx", "/dev/axi-regs"]
            .into_iter()
            .enumerate()
        {
            let root = exclusive_test_root(&format!("fd-owner-{index}"));
            let process = add_fake_process(&root, 202, "worker", "/usr/bin/worker");
            symlink(target, process.join("fd/7")).unwrap();
            let error = ExclusiveAccess::acquire(
                &one_test_port(),
                &root.join("owner.lock"),
                &root.join("proc"),
                999,
            )
            .unwrap_err();
            assert!(error.to_string().contains("PID 202 already holds"));
            assert!(error.to_string().contains(target));
            fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn exclusive_gate_holds_a_nonblocking_process_lock_for_its_lifetime() {
        let root = exclusive_test_root("rust-owner");
        let lock_path = root.join("owner.lock");
        let proc_root = root.join("proc");
        let first =
            ExclusiveAccess::acquire(&one_test_port(), &lock_path, &proc_root, 1001).unwrap();
        assert_eq!(first.lock_path(), lock_path);

        let error =
            ExclusiveAccess::acquire(&one_test_port(), &lock_path, &proc_root, 1002).unwrap_err();
        assert!(error.to_string().contains("another Rust Node owns"));

        drop(first);
        ExclusiveAccess::acquire(&one_test_port(), &lock_path, &proc_root, 1002).unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn module_reload_can_resume_after_an_install_failure() {
        let root = std::env::temp_dir().join(format!(
            "darwin-node-rs-reset-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let drivers = root.join("drivers");
        let module_state = root.join("modules");
        fs::create_dir_all(&drivers).unwrap();
        fs::create_dir_all(&module_state).unwrap();

        let modules = ["dma_proxy", "dma_proxy1", "dma_proxy3", "dma_proxy4"];
        for module in modules {
            fs::write(drivers.join(format!("{}.ko", module.replace('_', "-"))), []).unwrap();
            fs::create_dir(module_state.join(module)).unwrap();
        }

        let failure_marker = root.join("failed-once");
        let rmmod = root.join("rmmod");
        let insmod = root.join("insmod");
        fs::write(
            &rmmod,
            format!("#!/bin/sh\nrm -rf '{}/'$1\n", module_state.display()),
        )
        .unwrap();
        fs::write(
            &insmod,
            format!(
                "#!/bin/sh\nmodule=$(basename \"$1\" .ko | tr - _)\nif [ \"$module\" = dma_proxy1 ] && [ ! -e '{}' ]; then\n  touch '{}'\n  exit 1\nfi\nmkdir -p '{}/'$module\n",
                failure_marker.display(),
                failure_marker.display(),
                module_state.display()
            ),
        )
        .unwrap();
        for script in [&rmmod, &insmod] {
            let mut permissions = fs::metadata(script).unwrap().permissions();
            permissions.set_mode(0o700);
            fs::set_permissions(script, permissions).unwrap();
        }

        let config = ResetConfig {
            driver_dir: drivers,
            module_state_dir: module_state.clone(),
            rmmod,
            insmod,
            modules: modules.into_iter().map(str::to_string).collect(),
            settle_delay: Duration::ZERO,
        };

        assert!(reinstall_dma_modules(&config).is_err());
        assert!(!module_state.join("dma_proxy1").exists());
        reinstall_dma_modules(&config).unwrap();
        for module in modules {
            assert!(module_state.join(module).exists());
        }

        fs::remove_dir_all(root).unwrap();
    }
}
