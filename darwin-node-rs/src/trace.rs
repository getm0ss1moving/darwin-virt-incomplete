use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::{Mutex, OnceLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde::Serialize;

pub const TRACE_SCHEMA: &str = "darwin.trace.v1";

#[derive(Clone, Debug, Serialize)]
pub struct TraceEvent {
    pub schema: &'static str,
    pub timestamp_unix_ns: u64,
    /// Process-relative monotonic timestamp. Use `(pid, timestamp_monotonic_ns)`
    /// for ordering events without exposure to wall-clock adjustments.
    pub timestamp_monotonic_ns: u64,
    pub component: String,
    pub stage: String,
    pub outcome: String,
    pub pid: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spk_id: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app_id: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rpc_api: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rpc_call_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dma_phase: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dma_port: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_us: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_flits: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_flits: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_events: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_events: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ticks: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl TraceEvent {
    pub fn new(component: impl Into<String>, stage: impl Into<String>) -> Self {
        Self {
            schema: TRACE_SCHEMA,
            timestamp_unix_ns: unix_timestamp_ns(),
            timestamp_monotonic_ns: monotonic_timestamp_ns(),
            component: component.into(),
            stage: stage.into(),
            outcome: "ok".to_string(),
            pid: std::process::id(),
            request_id: None,
            task_id: None,
            spk_id: None,
            app_id: None,
            rpc_api: None,
            rpc_call_id: None,
            command: None,
            dma_phase: None,
            dma_port: None,
            duration_us: None,
            input_bytes: None,
            output_bytes: None,
            input_flits: None,
            output_flits: None,
            input_events: None,
            output_events: None,
            ticks: None,
            detail: None,
        }
    }

    pub fn outcome(mut self, outcome: impl Into<String>) -> Self {
        self.outcome = outcome.into();
        self
    }

    pub fn request_id(mut self, request_id: Option<u64>) -> Self {
        self.request_id = request_id.map(|value| format!("{value:016x}"));
        self
    }

    pub fn task_id(mut self, task_id: Option<u32>) -> Self {
        self.task_id = task_id;
        self
    }

    pub fn spk_id(mut self, spk_id: Option<u32>) -> Self {
        self.spk_id = spk_id;
        self
    }

    pub fn app_id(mut self, app_id: Option<u32>) -> Self {
        self.app_id = app_id;
        self
    }

    pub fn rpc_api(mut self, rpc_api: impl Into<String>) -> Self {
        self.rpc_api = Some(rpc_api.into());
        self
    }

    pub fn rpc_call_id(mut self, rpc_call_id: impl Into<String>) -> Self {
        self.rpc_call_id = Some(rpc_call_id.into());
        self
    }

    pub fn command(mut self, command: impl Into<String>) -> Self {
        self.command = Some(command.into());
        self
    }

    pub fn dma_phase(mut self, phase: impl Into<String>) -> Self {
        self.dma_phase = Some(phase.into());
        self
    }

    pub fn dma_port(mut self, port: u32) -> Self {
        self.dma_port = Some(port);
        self
    }

    pub fn duration(mut self, started: Instant) -> Self {
        self.duration_us = Some(elapsed_us(started));
        self
    }

    pub fn duration_us(mut self, duration_us: u64) -> Self {
        self.duration_us = Some(duration_us);
        self
    }

    pub fn input_bytes(mut self, bytes: usize) -> Self {
        self.input_bytes = Some(saturating_u64(bytes));
        self
    }

    pub fn output_bytes(mut self, bytes: usize) -> Self {
        self.output_bytes = Some(saturating_u64(bytes));
        self
    }

    pub fn input_flits(mut self, flits: usize) -> Self {
        self.input_flits = Some(saturating_u64(flits));
        self
    }

    pub fn output_flits(mut self, flits: usize) -> Self {
        self.output_flits = Some(saturating_u64(flits));
        self
    }

    pub fn input_events(mut self, events: usize) -> Self {
        self.input_events = Some(saturating_u64(events));
        self
    }

    pub fn output_events(mut self, events: usize) -> Self {
        self.output_events = Some(saturating_u64(events));
        self
    }

    pub fn ticks(mut self, ticks: usize) -> Self {
        self.ticks = Some(saturating_u64(ticks));
        self
    }

    pub fn detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }
}

enum TraceSink {
    Disabled,
    Stderr,
    File(Mutex<File>),
}

static TRACE_SINK: OnceLock<TraceSink> = OnceLock::new();
static MONOTONIC_ORIGIN: OnceLock<Instant> = OnceLock::new();

pub fn emit(event: TraceEvent) {
    let sink = TRACE_SINK.get_or_init(configure_sink);
    let TraceSink::Disabled = sink else {
        let mut line = match serde_json::to_vec(&event) {
            Ok(line) => line,
            Err(error) => {
                eprintln!("darwin trace serialization failed: {error}");
                return;
            }
        };
        match sink {
            TraceSink::Disabled => {}
            TraceSink::Stderr => {
                line.push(b'\n');
                if let Err(error) = std::io::stderr().write_all(&line) {
                    eprintln!("darwin trace stderr write failed: {error}");
                }
            }
            TraceSink::File(file) => match file.lock() {
                Ok(mut file) => {
                    line.push(b'\n');
                    // One append write keeps records from separate Cluster and
                    // Node processes contiguous in a shared JSONL destination.
                    if let Err(error) = file.write_all(&line) {
                        eprintln!("darwin trace write failed: {error}");
                    }
                }
                Err(_) => eprintln!("darwin trace file lock is poisoned"),
            },
        }
        return;
    };
}

pub fn elapsed_us(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

fn configure_sink() -> TraceSink {
    if let Some(destination) = std::env::var_os("DARWIN_TRACE_JSONL") {
        if destination == "-" {
            return TraceSink::Stderr;
        }
        match open_trace_file(Path::new(&destination)) {
            Ok(file) => return TraceSink::File(Mutex::new(file)),
            Err(error) => {
                eprintln!(
                    "cannot open DARWIN_TRACE_JSONL {}: {error}",
                    Path::new(&destination).display()
                );
                return TraceSink::Disabled;
            }
        }
    }
    match std::env::var("DARWIN_TRACE").as_deref() {
        Ok("1" | "true" | "yes" | "on") => TraceSink::Stderr,
        _ => TraceSink::Disabled,
    }
}

fn open_trace_file(path: &Path) -> std::io::Result<File> {
    OpenOptions::new().create(true).append(true).open(path)
}

fn unix_timestamp_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_nanos()).ok())
        .unwrap_or_default()
}

fn monotonic_timestamp_ns() -> u64 {
    let origin = MONOTONIC_ORIGIN.get_or_init(Instant::now);
    u64::try_from(origin.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn saturating_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_json_preserves_join_keys_and_numeric_metrics() {
        let event = TraceEvent::new("node", "execute")
            .request_id(Some(0x0004_0000_0000_002a))
            .task_id(Some(1))
            .spk_id(Some(7))
            .command("Spk")
            .dma_phase("Spike")
            .dma_port(3)
            .duration_us(42)
            .input_bytes(16)
            .input_flits(4)
            .ticks(8);
        let value = serde_json::to_value(event).unwrap();

        assert_eq!(value["schema"], TRACE_SCHEMA);
        assert_eq!(value["request_id"], "000400000000002a");
        assert_eq!(value["task_id"], 1);
        assert_eq!(value["spk_id"], 7);
        assert_eq!(value["dma_port"], 3);
        assert_eq!(value["duration_us"], 42);
        assert!(value["timestamp_monotonic_ns"].is_u64());
        assert!(value.get("detail").is_none());
    }

    #[test]
    fn monotonic_timestamps_do_not_move_backwards_within_a_process() {
        let first = TraceEvent::new("cluster", "first");
        let second = TraceEvent::new("cluster", "second");

        assert!(second.timestamp_monotonic_ns >= first.timestamp_monotonic_ns);
    }
}
