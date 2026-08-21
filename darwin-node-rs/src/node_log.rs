use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogCommand {
    pub timestamp_ms: u64,
    pub request_id: u64,
    pub task_id: u32,
    pub cmd_type: u32,
    pub size_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DmaLogKind {
    Start { wait: bool, bytes: usize },
    WriteDone { bytes: usize },
    ReadDone { effective_bytes: usize },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DmaLogEvent {
    pub timestamp_ms: u64,
    pub port: u32,
    pub kind: DmaLogKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NodeLogSummary {
    pub commands: Vec<LogCommand>,
    pub dma_events: Vec<DmaLogEvent>,
}

impl NodeLogSummary {
    pub fn command_counts(&self) -> BTreeMap<u32, usize> {
        let mut counts = BTreeMap::new();
        for command in &self.commands {
            *counts.entry(command.cmd_type).or_default() += 1;
        }
        counts
    }

    pub fn dma_ports(&self) -> Vec<u32> {
        let mut ports = self
            .dma_events
            .iter()
            .map(|event| event.port)
            .collect::<Vec<_>>();
        ports.sort_unstable();
        ports.dedup();
        ports
    }
}

pub fn parse_node_log(text: &str) -> NodeLogSummary {
    let mut summary = NodeLogSummary::default();
    for line in text.lines() {
        let Some(timestamp_ms) = timestamp(line) else {
            continue;
        };
        if let Some(command) = parse_command(line, timestamp_ms) {
            summary.commands.push(command);
        }
        if let Some(event) = parse_dma_event(line, timestamp_ms) {
            summary.dma_events.push(event);
        }
    }
    summary
}

fn timestamp(line: &str) -> Option<u64> {
    let first_end = line.find(']')?;
    let rest = &line[first_end + 1..];
    let start = rest.find('[')? + first_end + 2;
    let end = line[start..].find(']')? + start;
    line[start..end].parse().ok()
}

fn parse_command(line: &str, timestamp_ms: u64) -> Option<LogCommand> {
    let marker = "Received command [ID: ";
    let start = line.find(marker)? + marker.len();
    let id_end = line[start..].find(']')? + start;
    let request_id = u64::from_str_radix(line[start..id_end].trim(), 16).ok()?;
    let task = between(&line[id_end..], "[Task: ", "]")?;
    let cmd = between(&line[id_end..], "[Type: ", "]")?;
    let size = between(&line[id_end..], "[Size: ", "B]")?;
    Some(LogCommand {
        timestamp_ms,
        request_id,
        task_id: u32::from_str_radix(task.trim(), 16).ok()?,
        cmd_type: cmd.trim().parse().ok()?,
        size_bytes: size.trim().parse().ok()?,
    })
}

fn parse_dma_event(line: &str, timestamp_ms: u64) -> Option<DmaLogEvent> {
    let marker = "[DMAIO-";
    let start = line.find(marker)? + marker.len();
    let port_end = line[start..].find(']')? + start;
    let port = line[start..port_end].parse().ok()?;
    let suffix = &line[port_end + 1..];

    let kind = if suffix.contains("I/O wait:") {
        let wait = between(suffix, "I/O wait: ", ",")?.trim() == "true";
        let bytes = between(suffix, "totally input ", " bytes")?.parse().ok()?;
        DmaLogKind::Start { wait, bytes }
    } else if suffix.contains("write done") {
        let bytes = between(suffix, "totally sent data: ", " bytes")?
            .parse()
            .ok()?;
        DmaLogKind::WriteDone { bytes }
    } else if suffix.contains("read done") {
        let effective_bytes = between(suffix, "totally received effective data: ", " bytes")?
            .parse()
            .ok()?;
        DmaLogKind::ReadDone { effective_bytes }
    } else {
        return None;
    };

    Some(DmaLogEvent {
        timestamp_ms,
        port,
        kind,
    })
}

fn between<'a>(input: &'a str, prefix: &str, suffix: &str) -> Option<&'a str> {
    let start = input.find(prefix)? + prefix.len();
    let end = input[start..].find(suffix)? + start;
    Some(&input[start..end])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_official_log_shapes() {
        let log = include_str!("../fixtures/official-node.log");
        let summary = parse_node_log(log);
        assert_eq!(summary.commands.len(), 3);
        assert_eq!(summary.command_counts().get(&3), Some(&1));
        assert_eq!(summary.command_counts().get(&5), Some(&1));
        assert_eq!(summary.command_counts().get(&0), Some(&1));
        assert_eq!(summary.commands[0].task_id, 0x1a);
        assert_eq!(summary.dma_ports(), vec![2]);
        assert_eq!(summary.dma_events.len(), 6);
    }
}
