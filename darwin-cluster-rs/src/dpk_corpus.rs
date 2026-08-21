use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use darwin_node::dma::MockDma;
use darwin_node::dpk_config::parse_hardware_config;
use darwin_node::protocol::{Message, NodeSyncTarget};
use darwin_node::reply::{command_expects_reply, encode_success_reply};
use darwin_node::runtime::NodeRuntime;
use serde::Serialize;
use serde_json::Value;

use crate::allocation::{CoreLedger, ModelFootprint, PlacementPolicy};
use crate::bundle::{build_dpk_bundle, Bundle, DpkBuildOptions, InputEdge, InputMap};
use crate::dpk_archive::{deployment_config_sha256, discover_model_configs, extract_model_config};
use crate::output::{decode_spike_reply, load_output_terminals};
use crate::{invalid_data, invalid_input, Result};

pub const DPK_CORPUS_FORMAT_VERSION: u32 = 1;
const MAX_VALIDATION_TICKS: usize = 1_024;
const DEFAULT_DATA_TICKS: usize = 1;
const DEFAULT_DRAIN_TICKS: usize = 1;

const EDGES: [InputEdge; 4] = [
    InputEdge::Top,
    InputEdge::Right,
    InputEdge::Bottom,
    InputEdge::Left,
];

#[derive(Clone, Debug, Default)]
pub struct CorpusScanOptions {
    pub work_parent: Option<PathBuf>,
    pub keep_bundles: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StageStatus {
    Passed,
    Failed,
    Skipped,
}

#[derive(Clone, Debug, Serialize)]
pub struct StageReport {
    pub status: StageStatus,
    pub duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl StageReport {
    fn passed(started: Instant, detail: impl Into<Option<String>>) -> Self {
        Self {
            status: StageStatus::Passed,
            duration_ms: elapsed_ms(started),
            detail: detail.into(),
            error: None,
        }
    }

    fn failed(started: Instant, error: impl ToString) -> Self {
        Self {
            status: StageStatus::Failed,
            duration_ms: elapsed_ms(started),
            detail: None,
            error: Some(limit_error(error.to_string())),
        }
    }

    fn skipped(reason: impl Into<String>) -> Self {
        Self {
            status: StageStatus::Skipped,
            duration_ms: 0,
            detail: Some(reason.into()),
            error: None,
        }
    }

    fn passed_status(&self) -> bool {
        self.status == StageStatus::Passed
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct TimingHints {
    pub metadata_present: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reported_data_ticks: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reported_drain_ticks: Option<usize>,
    pub validation_data_ticks: usize,
    pub validation_drain_ticks: usize,
    pub data_ticks_source: String,
    pub drain_ticks_source: String,
    pub tick_len_ms: u32,
    pub validation_was_capped: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct ConfigSummary {
    pub deployment_sha256: String,
    pub grid: [u8; 2],
    pub used_cores: usize,
    pub hardware_files: usize,
    pub hardware_blocks: usize,
    pub stored_hardware_bytes: u64,
    pub expanded_config_bytes: u64,
    pub input_ids: usize,
    pub verification_input_id: u64,
    pub output_ids: usize,
    pub timing: TimingHints,
}

#[derive(Clone, Debug, Serialize)]
pub struct BundleStats {
    pub deploy_parts: usize,
    pub output_lookup_entries: usize,
    pub has_readback: bool,
    pub bundle_bytes: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct MockLifecycleStats {
    pub command_count: usize,
    pub reply_count: usize,
    pub decoded_ticks: usize,
    pub readback_executed: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct EdgeReport {
    pub edge: InputEdge,
    pub dma_port: u32,
    pub cache_hit: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset: Option<[u8; 2]>,
    pub placement: StageReport,
    pub bundle_generation: StageReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bundle: Option<BundleStats>,
    pub mock_lifecycle: StageReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mock: Option<MockLifecycleStats>,
}

impl EdgeReport {
    fn compatible(&self) -> bool {
        self.mock_lifecycle.passed_status()
    }

    fn first_failure(&self) -> Option<(&'static str, &str)> {
        for (stage, report) in [
            ("placement", &self.placement),
            ("bundle", &self.bundle_generation),
            ("mock", &self.mock_lifecycle),
        ] {
            if report.status == StageStatus::Failed {
                return Some((stage, report.error.as_deref().unwrap_or("unknown error")));
            }
        }
        None
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct CorpusConfigReport {
    pub selector: String,
    pub extraction: StageReport,
    pub config_parse: StageReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<ConfigSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reused_from: Option<String>,
    pub edges: Vec<EdgeReport>,
}

impl CorpusConfigReport {
    fn compatible_any_edge(&self) -> bool {
        self.config_parse.passed_status() && self.edges.iter().any(EdgeReport::compatible)
    }

    fn compatible_all_edges(&self) -> bool {
        self.config_parse.passed_status()
            && self.edges.len() == EDGES.len()
            && self.edges.iter().all(EdgeReport::compatible)
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct CorpusArchiveReport {
    pub path: String,
    pub size_bytes: u64,
    pub discovery: StageReport,
    pub configs: Vec<CorpusConfigReport>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct CorpusSummary {
    pub archive_count: usize,
    pub archive_discovery_pass_count: usize,
    pub config_count: usize,
    pub unique_config_count: usize,
    pub config_parse_pass_count: usize,
    pub edge_attempt_count: usize,
    pub placement_pass_count: usize,
    pub bundle_generation_pass_count: usize,
    pub mock_lifecycle_pass_count: usize,
    pub runnable_config_count: usize,
    pub runnable_unique_config_count: usize,
    pub all_edges_compatible_config_count: usize,
    pub all_edges_compatible_unique_config_count: usize,
    pub failure_counts_by_stage: BTreeMap<String, usize>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CorpusReport {
    pub format_version: u32,
    pub generated_unix_ms: u64,
    pub search_root: String,
    pub work_root: String,
    pub bundles_retained: bool,
    pub summary: CorpusSummary,
    pub archives: Vec<CorpusArchiveReport>,
}

struct ParsedConfig {
    summary: ConfigSummary,
    footprint: ModelFootprint,
}

#[derive(Clone)]
struct CachedValidation {
    source: String,
    summary: ConfigSummary,
    edges: Vec<EdgeReport>,
}

pub fn scan_dpk_corpus(search_root: &Path, options: CorpusScanOptions) -> Result<CorpusReport> {
    let search_root = fs::canonicalize(search_root).map_err(|error| {
        invalid_input(format!(
            "cannot open DPK corpus root {}: {error}",
            search_root.display()
        ))
    })?;
    let archives = discover_dpk_files(&search_root)?;
    if archives.is_empty() {
        return Err(invalid_input(format!(
            "DPK corpus root {} contains no .dpk files",
            search_root.display()
        )));
    }

    let work_parent = options
        .work_parent
        .unwrap_or_else(|| std::env::temp_dir().join("darwin-dpk-corpus"));
    fs::create_dir_all(&work_parent)?;
    let work_root = create_session_directory(&work_parent)?;
    let mut cache = BTreeMap::<String, CachedValidation>::new();
    let mut archive_reports = Vec::with_capacity(archives.len());

    for archive in archives {
        archive_reports.push(scan_archive(
            &search_root,
            &archive,
            &work_root,
            options.keep_bundles,
            &mut cache,
        ));
    }

    let summary = summarize(&archive_reports);
    let report = CorpusReport {
        format_version: DPK_CORPUS_FORMAT_VERSION,
        generated_unix_ms: unix_ms(),
        search_root: search_root.display().to_string(),
        work_root: work_root.display().to_string(),
        bundles_retained: options.keep_bundles,
        summary,
        archives: archive_reports,
    };
    if !options.keep_bundles {
        fs::remove_dir_all(&work_root).map_err(|error| {
            invalid_data(format!(
                "remove DPK corpus work directory {}: {error}",
                work_root.display()
            ))
        })?;
    }
    Ok(report)
}

pub fn write_corpus_report(report: &CorpusReport, json_path: &Path) -> Result<PathBuf> {
    let markdown_path = json_path.with_extension("md");
    atomic_write(json_path, &serde_json::to_vec_pretty(report)?)?;
    atomic_write(&markdown_path, report.to_markdown().as_bytes())?;
    Ok(markdown_path)
}

impl CorpusReport {
    pub fn to_markdown(&self) -> String {
        let mut output = String::new();
        output.push_str("# Darwin Single-Board DPK Compatibility Matrix\n\n");
        output.push_str(&format!(
            "Archives: **{}**; configs: **{}** ({} unique); four-edge mock lifecycle: **{}/{}**; runnable on at least one edge: **{}** configs / **{}** unique; compatible on all four edges: **{}**.\n\n",
            self.summary.archive_count,
            self.summary.config_count,
            self.summary.unique_config_count,
            self.summary.mock_lifecycle_pass_count,
            self.summary.edge_attempt_count,
            self.summary.runnable_config_count,
            self.summary.runnable_unique_config_count,
            self.summary.all_edges_compatible_config_count
        ));
        output.push_str(
            "| DPK | Config | Digest | Grid / cores | I/O IDs | Top | Right | Bottom | Left |\n",
        );
        output.push_str("|---|---|---|---:|---:|---|---|---|---|\n");
        for archive in &self.archives {
            if archive.configs.is_empty() {
                let error = archive
                    .discovery
                    .error
                    .as_deref()
                    .unwrap_or("no deployment config");
                output.push_str(&format!(
                    "| {} | - | - | - | - | FAIL@discovery: {} | - | - | - |\n",
                    markdown_cell(&archive.path),
                    markdown_cell(error)
                ));
                continue;
            }
            for config in &archive.configs {
                let (digest, grid, io) = match &config.summary {
                    Some(summary) => (
                        summary.deployment_sha256[..12].to_string(),
                        format!(
                            "{}x{} / {}",
                            summary.grid[0], summary.grid[1], summary.used_cores
                        ),
                        format!("{} / {}", summary.input_ids, summary.output_ids),
                    ),
                    None => ("-".to_string(), "-".to_string(), "-".to_string()),
                };
                let mut cells = EDGES
                    .iter()
                    .map(|edge| edge_cell(config, *edge))
                    .collect::<Vec<_>>();
                output.push_str(&format!(
                    "| {} | {} | {} | {} | {} | {} | {} | {} | {} |\n",
                    markdown_cell(&archive.path),
                    markdown_cell(&config.selector),
                    digest,
                    grid,
                    io,
                    cells.remove(0),
                    cells.remove(0),
                    cells.remove(0),
                    cells.remove(0)
                ));
            }
        }
        output.push_str("\n## Failure Counts\n\n");
        if self.summary.failure_counts_by_stage.is_empty() {
            output.push_str("No failures.\n");
        } else {
            for (stage, count) in &self.summary.failure_counts_by_stage {
                output.push_str(&format!("- `{stage}`: {count}\n"));
            }
        }
        output
    }
}

fn scan_archive(
    search_root: &Path,
    archive: &Path,
    work_root: &Path,
    keep_bundles: bool,
    cache: &mut BTreeMap<String, CachedValidation>,
) -> CorpusArchiveReport {
    let relative = archive.strip_prefix(search_root).unwrap_or(archive);
    let relative = if relative.as_os_str().is_empty() {
        archive.file_name().map(Path::new).unwrap_or(archive)
    } else {
        relative
    };
    let path = relative.to_string_lossy().replace('\\', "/");
    let size_bytes = fs::metadata(archive).map(|value| value.len()).unwrap_or(0);
    let started = Instant::now();
    let candidates = match discover_model_configs(archive) {
        Ok(candidates) => candidates,
        Err(error) => {
            return CorpusArchiveReport {
                path,
                size_bytes,
                discovery: StageReport::failed(started, error),
                configs: Vec::new(),
            };
        }
    };
    let discovery = StageReport::passed(
        started,
        Some(format!("{} deployment config(s)", candidates.len())),
    );
    let configs = candidates
        .into_iter()
        .map(|selector| scan_config(archive, &path, &selector, work_root, keep_bundles, cache))
        .collect();
    CorpusArchiveReport {
        path,
        size_bytes,
        discovery,
        configs,
    }
}

fn scan_config(
    archive: &Path,
    archive_label: &str,
    selector: &str,
    work_root: &Path,
    keep_bundles: bool,
    cache: &mut BTreeMap<String, CachedValidation>,
) -> CorpusConfigReport {
    let extract_started = Instant::now();
    let extracted = match extract_model_config(archive, Some(selector)) {
        Ok(extracted) => extracted,
        Err(error) => {
            return CorpusConfigReport {
                selector: selector.to_string(),
                extraction: StageReport::failed(extract_started, error),
                config_parse: StageReport::skipped("extraction failed"),
                summary: None,
                reused_from: None,
                edges: Vec::new(),
            };
        }
    };
    let extraction = StageReport::passed(extract_started, None);
    let parse_started = Instant::now();
    let digest = match deployment_config_sha256(extracted.path()) {
        Ok(digest) => digest,
        Err(error) => {
            return CorpusConfigReport {
                selector: selector.to_string(),
                extraction,
                config_parse: StageReport::failed(parse_started, error),
                summary: None,
                reused_from: None,
                edges: Vec::new(),
            };
        }
    };

    if let Some(cached) = cache.get(&digest) {
        let mut edges = cached.edges.clone();
        for edge in &mut edges {
            edge.cache_hit = true;
        }
        return CorpusConfigReport {
            selector: selector.to_string(),
            extraction,
            config_parse: StageReport::passed(
                parse_started,
                Some(format!("reused deployment config from {}", cached.source)),
            ),
            summary: Some(cached.summary.clone()),
            reused_from: Some(cached.source.clone()),
            edges,
        };
    }

    let parsed = match parse_config(extracted.path(), digest.clone()) {
        Ok(parsed) => parsed,
        Err(error) => {
            return CorpusConfigReport {
                selector: selector.to_string(),
                extraction,
                config_parse: StageReport::failed(parse_started, error),
                summary: None,
                reused_from: None,
                edges: Vec::new(),
            };
        }
    };
    let config_parse = StageReport::passed(
        parse_started,
        Some(format!(
            "{} hardware files, {} blocks",
            parsed.summary.hardware_files, parsed.summary.hardware_blocks
        )),
    );
    let edges = EDGES
        .iter()
        .map(|edge| validate_edge(extracted.path(), work_root, *edge, &parsed, keep_bundles))
        .collect::<Vec<_>>();
    let source = format!("{archive_label}::{selector}");
    cache.insert(
        digest,
        CachedValidation {
            source,
            summary: parsed.summary.clone(),
            edges: edges.clone(),
        },
    );
    CorpusConfigReport {
        selector: selector.to_string(),
        extraction,
        config_parse,
        summary: Some(parsed.summary),
        reused_from: None,
        edges,
    }
}

fn parse_config(config_root: &Path, deployment_sha256: String) -> Result<ParsedConfig> {
    let footprint = ModelFootprint::load(&config_root.join("neuromorphic_grid.json"))?;
    let input_map = InputMap::load(&config_root.join("input_neuron.json"))?;
    let verification_input_id = input_map
        .first_id()
        .ok_or_else(|| invalid_data("input neuron map is empty"))?;
    let output_ids = load_output_terminals(&config_root.join("output_axon_terminal.json"))?.len();
    let timing = load_timing_hints(&config_root.join("model_metadata.json"))?;

    let mut hardware_paths = fs::read_dir(config_root)?
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("hardware-") && name.ends_with(".bin"))
        })
        .collect::<Vec<_>>();
    hardware_paths.sort();
    if hardware_paths.is_empty() {
        return Err(invalid_data("model config has no hardware-*.bin files"));
    }
    let mut hardware_blocks = 0_usize;
    let mut stored_hardware_bytes = 0_u64;
    let mut expanded_config_bytes = 0_u64;
    for path in &hardware_paths {
        let bytes = fs::read(path)?;
        stored_hardware_bytes = stored_hardware_bytes
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| invalid_data("hardware byte count overflows u64"))?;
        let config = parse_hardware_config(&bytes)?;
        hardware_blocks = hardware_blocks
            .checked_add(config.blocks.len())
            .ok_or_else(|| invalid_data("hardware block count overflows usize"))?;
        expanded_config_bytes = expanded_config_bytes
            .checked_add(config.expanded_config_bytes())
            .ok_or_else(|| invalid_data("expanded config byte count overflows u64"))?;
    }

    Ok(ParsedConfig {
        summary: ConfigSummary {
            deployment_sha256,
            grid: [footprint.width(), footprint.height()],
            used_cores: footprint.used_core_count(),
            hardware_files: hardware_paths.len(),
            hardware_blocks,
            stored_hardware_bytes,
            expanded_config_bytes,
            input_ids: input_map.len(),
            verification_input_id,
            output_ids,
            timing,
        },
        footprint,
    })
}

fn validate_edge(
    config_root: &Path,
    work_root: &Path,
    edge: InputEdge,
    parsed: &ParsedConfig,
    keep_bundle: bool,
) -> EdgeReport {
    let dma_port = dma_port_for_edge(edge);
    let placement_started = Instant::now();
    let mut ledger = CoreLedger::darwin3();
    let allocation = match ledger.allocate_at_boundary(
        1,
        &parsed.footprint,
        PlacementPolicy::FirstFit,
        edge.placement_boundary(),
    ) {
        Ok(allocation) => allocation,
        Err(error) => {
            return EdgeReport {
                edge,
                dma_port,
                cache_hit: false,
                offset: None,
                placement: StageReport::failed(placement_started, error),
                bundle_generation: StageReport::skipped("placement failed"),
                bundle: None,
                mock_lifecycle: StageReport::skipped("placement failed"),
                mock: None,
            };
        }
    };
    let placement = StageReport::passed(
        placement_started,
        Some(format!(
            "offset=({}, {}) cores={}",
            allocation.offset[0],
            allocation.offset[1],
            allocation.cores.len()
        )),
    );
    let bundle_root = work_root
        .join(&parsed.summary.deployment_sha256[..16])
        .join(edge_name(edge));
    if bundle_root.exists() {
        let _ = fs::remove_dir_all(&bundle_root);
    }
    let mut dma_ports = [0_u8; 8];
    dma_ports[dma_port as usize] = 1;
    let source_coordinate = edge.adjacent_source_coordinate(allocation.offset, &parsed.footprint);
    let options = DpkBuildOptions {
        name: format!(
            "corpus-{}-{}",
            &parsed.summary.deployment_sha256[..12],
            edge_name(edge)
        ),
        task_id: 1,
        board_node_id: 0,
        offset: [
            i32::from(allocation.offset[0]),
            i32::from(allocation.offset[1]),
        ],
        input_edge: edge,
        input_source_coordinate: source_coordinate,
        input_dma_port: dma_port,
        tick_count: parsed.summary.timing.validation_data_ticks
            + parsed.summary.timing.validation_drain_ticks,
        drain_ticks: parsed.summary.timing.validation_drain_ticks,
        control_input_id: None,
        verification_input_id: parsed.summary.verification_input_id,
        default_spike_type: 0,
        tick_len_ms: parsed.summary.timing.tick_len_ms,
        sync_target: NodeSyncTarget {
            sync_ip_addr: u32::from_le_bytes([127, 0, 0, 1]),
            sync_port: 9_217,
            board_id: 0,
            node_id: 32_768,
            dma_port: dma_ports,
        },
    };
    let bundle_started = Instant::now();
    let (bundle, bundle_stats) = match build_dpk_bundle(config_root, &bundle_root, options)
        .and_then(|bundle| {
            let stats = BundleStats {
                deploy_parts: bundle.manifest.commands.deploy.len(),
                output_lookup_entries: bundle.output_map.len(),
                has_readback: bundle.manifest.commands.inference_read.is_some(),
                bundle_bytes: directory_size(&bundle_root)?,
            };
            Ok((bundle, stats))
        }) {
        Ok(result) => result,
        Err(error) => {
            let _ = fs::remove_dir_all(&bundle_root);
            return EdgeReport {
                edge,
                dma_port,
                cache_hit: false,
                offset: Some(allocation.offset),
                placement,
                bundle_generation: StageReport::failed(bundle_started, error),
                bundle: None,
                mock_lifecycle: StageReport::skipped("bundle generation failed"),
                mock: None,
            };
        }
    };
    let bundle_generation = StageReport::passed(
        bundle_started,
        Some(format!(
            "deploy_parts={} bytes={}",
            bundle_stats.deploy_parts, bundle_stats.bundle_bytes
        )),
    );
    let mock_started = Instant::now();
    let mock_result = validate_mock_lifecycle(&bundle);
    let (mock_lifecycle, mock) = match mock_result {
        Ok(stats) => (
            StageReport::passed(
                mock_started,
                Some(format!(
                    "commands={} replies={}",
                    stats.command_count, stats.reply_count
                )),
            ),
            Some(stats),
        ),
        Err(error) => (StageReport::failed(mock_started, error), None),
    };
    if !keep_bundle {
        let _ = fs::remove_dir_all(&bundle_root);
    }
    EdgeReport {
        edge,
        dma_port,
        cache_hit: false,
        offset: Some(allocation.offset),
        placement,
        bundle_generation,
        bundle: Some(bundle_stats),
        mock_lifecycle,
        mock,
    }
}

fn validate_mock_lifecycle(bundle: &Bundle) -> Result<MockLifecycleStats> {
    let mut node = CorpusNode::new();
    send_bundle_command(&mut node, bundle, &bundle.manifest.commands.node_reset)?;
    for path in &bundle.manifest.commands.deploy {
        send_bundle_command(&mut node, bundle, path)?;
    }
    send_bundle_command(&mut node, bundle, &bundle.manifest.commands.set_tick_len)?;
    send_bundle_command(&mut node, bundle, &bundle.manifest.commands.inference_reset)?;
    send_bundle_command(&mut node, bundle, &bundle.manifest.commands.inference_write)?;

    let mut ticks =
        vec![vec![bundle.manifest.verification.input_id]; bundle.manifest.verification.data_ticks];
    ticks.resize(bundle.manifest.tick_count, Vec::new());
    let template = bundle.read_command(&bundle.manifest.commands.spike_template)?;
    let request_id = Message::parse(&template)?
        .request_id()
        .ok_or_else(|| invalid_data("SPK template has no request ID"))?;
    let spike = bundle.generate_spike_message_exact(&ticks, request_id)?;
    let spike_reply = node
        .send(&spike)?
        .ok_or_else(|| invalid_data("mock Node returned no SPK reply"))?;
    let decoded = decode_spike_reply(&spike_reply, &bundle.output_map, ticks.len())?;

    let readback_executed = if let Some(path) = &bundle.manifest.commands.inference_read {
        send_bundle_command(&mut node, bundle, path)?;
        true
    } else {
        false
    };
    send_bundle_command(&mut node, bundle, &bundle.manifest.commands.release_write)?;
    send_bundle_command(&mut node, bundle, &bundle.manifest.commands.destroy)?;
    if node.runtime.task(bundle.manifest.task_id).is_some() {
        return Err(invalid_data("mock Node retained task after Destroy"));
    }
    Ok(MockLifecycleStats {
        command_count: node.command_count,
        reply_count: node.reply_count,
        decoded_ticks: decoded.len(),
        readback_executed,
    })
}

struct CorpusNode {
    runtime: NodeRuntime<MockDma>,
    command_count: usize,
    reply_count: usize,
}

impl CorpusNode {
    fn new() -> Self {
        Self {
            runtime: NodeRuntime::new(MockDma::default()),
            command_count: 0,
            reply_count: 0,
        }
    }

    fn send(&mut self, wire: &[u8]) -> Result<Option<Vec<u8>>> {
        let message = Message::parse(wire)?;
        let report = self.runtime.execute(&message).map_err(|error| {
            invalid_data(format!(
                "mock Node rejected {:?}: {error}",
                message.header.cmd_type
            ))
        })?;
        let reply = encode_success_reply(&message, &report);
        if command_expects_reply(message.header.cmd_type) != reply.is_some() {
            return Err(invalid_data(format!(
                "mock Node reply presence does not match {:?}",
                message.header.cmd_type
            )));
        }
        if let Some(reply) = &reply {
            let parsed = Message::parse(reply)?;
            if parsed.header.error_code != 0 {
                return Err(invalid_data(format!(
                    "mock Node reply for {:?} reports error {}",
                    message.header.cmd_type, parsed.header.error_code
                )));
            }
            self.reply_count += 1;
        }
        self.command_count += 1;
        Ok(reply)
    }
}

fn send_bundle_command(
    node: &mut CorpusNode,
    bundle: &Bundle,
    relative_path: &str,
) -> Result<Option<Vec<u8>>> {
    node.send(&bundle.read_command(relative_path)?)
}

fn load_timing_hints(path: &Path) -> Result<TimingHints> {
    let metadata_present = path.exists();
    let metadata = if metadata_present {
        serde_json::from_slice::<Value>(&fs::read(path)?)?
    } else {
        Value::Null
    };
    let reported_data = first_named_u64(
        &metadata,
        &[
            ("metadata.profile.time_steps", &["profile", "time_steps"]),
            (
                "metadata.profile.simulation_steps",
                &["profile", "simulation_steps"],
            ),
            ("metadata.time_steps", &["time_steps"]),
            ("metadata.simulation_steps", &["simulation_steps"]),
        ],
    );
    let reported_data_ticks = reported_data
        .and_then(|(value, _)| usize::try_from(value).ok())
        .filter(|value| *value > 0);
    let reported_drain = first_named_u64(
        &metadata,
        &[
            ("metadata.pipeline_delay", &["pipeline_delay"]),
            (
                "metadata.profile.pipeline_delay",
                &["profile", "pipeline_delay"],
            ),
            (
                "metadata.profile.pipeline_steps",
                &["profile", "pipeline_steps"],
            ),
            ("metadata.pipeline_steps", &["pipeline_steps"]),
        ],
    );
    let reported_drain_ticks = reported_drain.and_then(|(value, _)| usize::try_from(value).ok());
    let tick_len_ms = first_u64(&metadata, &[&["profile", "tick_len_ms"], &["tick_len_ms"]])
        .and_then(|value| u32::try_from(value).ok())
        .filter(|value| *value > 0)
        .unwrap_or(1);
    let validation_data_ticks = reported_data_ticks
        .unwrap_or(DEFAULT_DATA_TICKS)
        .clamp(1, MAX_VALIDATION_TICKS);
    let validation_drain_ticks = reported_drain_ticks
        .unwrap_or(DEFAULT_DRAIN_TICKS)
        .min(MAX_VALIDATION_TICKS);
    validation_data_ticks
        .checked_add(validation_drain_ticks)
        .ok_or_else(|| invalid_data("validation tick count overflows usize"))?;
    Ok(TimingHints {
        metadata_present,
        reported_data_ticks,
        reported_drain_ticks,
        validation_data_ticks,
        validation_drain_ticks,
        data_ticks_source: reported_data
            .map(|(_, source)| source)
            .unwrap_or("structural_fallback")
            .to_string(),
        drain_ticks_source: reported_drain
            .map(|(_, source)| source)
            .unwrap_or("structural_fallback")
            .to_string(),
        tick_len_ms,
        validation_was_capped: reported_data_ticks
            .is_some_and(|value| validation_data_ticks != value)
            || reported_drain_ticks.is_some_and(|value| validation_drain_ticks != value),
    })
}

fn first_u64(value: &Value, paths: &[&[&str]]) -> Option<u64> {
    paths.iter().find_map(|path| {
        let mut current = value;
        for field in *path {
            current = current.get(*field)?;
        }
        current.as_u64()
    })
}

fn first_named_u64(
    value: &Value,
    paths: &[(&'static str, &[&str])],
) -> Option<(u64, &'static str)> {
    paths
        .iter()
        .find_map(|(name, path)| first_u64(value, &[*path]).map(|value| (value, *name)))
}

fn discover_dpk_files(root: &Path) -> Result<Vec<PathBuf>> {
    if root.is_file() {
        if is_dpk(root) {
            return Ok(vec![root.to_path_buf()]);
        }
        return Err(invalid_input(format!(
            "DPK corpus input file does not end in .dpk: {}",
            root.display()
        )));
    }
    if !root.is_dir() {
        return Err(invalid_input(format!(
            "DPK corpus root is not a file or directory: {}",
            root.display()
        )));
    }
    let mut output = Vec::new();
    collect_dpk_files(root, &mut output)?;
    output.sort();
    Ok(output)
}

fn collect_dpk_files(directory: &Path, output: &mut Vec<PathBuf>) -> Result<()> {
    let mut entries = fs::read_dir(directory)?.collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let file_type = entry.file_type()?;
        let path = entry.path();
        if file_type.is_symlink() {
            continue;
        }
        if file_type.is_dir() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if matches!(
                name.as_ref(),
                ".git" | "target" | ".toolchain" | "__pycache__"
            ) {
                continue;
            }
            collect_dpk_files(&path, output)?;
        } else if file_type.is_file() && is_dpk(&path) {
            output.push(path);
        }
    }
    Ok(())
}

fn is_dpk(path: &Path) -> bool {
    path.extension()
        .and_then(|value| value.to_str())
        .is_some_and(|value| value.eq_ignore_ascii_case("dpk"))
}

fn summarize(archives: &[CorpusArchiveReport]) -> CorpusSummary {
    let mut summary = CorpusSummary {
        archive_count: archives.len(),
        ..CorpusSummary::default()
    };
    let mut unique = BTreeSet::new();
    let mut unique_runnable = BTreeMap::<String, bool>::new();
    let mut unique_all_edges = BTreeMap::<String, bool>::new();
    for archive in archives {
        if archive.discovery.passed_status() {
            summary.archive_discovery_pass_count += 1;
        } else {
            increment_failure(&mut summary, "discovery");
        }
        for config in &archive.configs {
            summary.config_count += 1;
            if !config.extraction.passed_status() {
                increment_failure(&mut summary, "extraction");
            }
            if config.config_parse.passed_status() {
                summary.config_parse_pass_count += 1;
            } else if config.config_parse.status == StageStatus::Failed {
                increment_failure(&mut summary, "config_parse");
            }
            if config.compatible_any_edge() {
                summary.runnable_config_count += 1;
            }
            if config.compatible_all_edges() {
                summary.all_edges_compatible_config_count += 1;
            }
            if let Some(config_summary) = &config.summary {
                unique.insert(config_summary.deployment_sha256.clone());
                unique_runnable
                    .entry(config_summary.deployment_sha256.clone())
                    .and_modify(|compatible| *compatible |= config.compatible_any_edge())
                    .or_insert_with(|| config.compatible_any_edge());
                unique_all_edges
                    .entry(config_summary.deployment_sha256.clone())
                    .and_modify(|compatible| *compatible |= config.compatible_all_edges())
                    .or_insert_with(|| config.compatible_all_edges());
            }
            for edge in &config.edges {
                summary.edge_attempt_count += 1;
                if edge.placement.passed_status() {
                    summary.placement_pass_count += 1;
                } else {
                    increment_failure(&mut summary, "placement");
                }
                if edge.bundle_generation.passed_status() {
                    summary.bundle_generation_pass_count += 1;
                } else if edge.bundle_generation.status == StageStatus::Failed {
                    increment_failure(&mut summary, "bundle_generation");
                }
                if edge.mock_lifecycle.passed_status() {
                    summary.mock_lifecycle_pass_count += 1;
                } else if edge.mock_lifecycle.status == StageStatus::Failed {
                    increment_failure(&mut summary, "mock_lifecycle");
                }
            }
        }
    }
    summary.unique_config_count = unique.len();
    summary.runnable_unique_config_count = unique_runnable.values().filter(|value| **value).count();
    summary.all_edges_compatible_unique_config_count =
        unique_all_edges.values().filter(|value| **value).count();
    summary
}

fn increment_failure(summary: &mut CorpusSummary, stage: &str) {
    *summary
        .failure_counts_by_stage
        .entry(stage.to_string())
        .or_default() += 1;
}

fn dma_port_for_edge(edge: InputEdge) -> u32 {
    match edge {
        InputEdge::Left => 0,
        InputEdge::Right => 1,
        InputEdge::Top => 2,
        InputEdge::Bottom => 3,
    }
}

fn edge_name(edge: InputEdge) -> &'static str {
    match edge {
        InputEdge::Top => "top",
        InputEdge::Right => "right",
        InputEdge::Bottom => "bottom",
        InputEdge::Left => "left",
    }
}

fn edge_cell(config: &CorpusConfigReport, edge: InputEdge) -> String {
    let Some(report) = config.edges.iter().find(|report| report.edge == edge) else {
        let failure = if config.extraction.status == StageStatus::Failed {
            config.extraction.error.as_deref()
        } else {
            config.config_parse.error.as_deref()
        }
        .unwrap_or("not attempted");
        return format!("SKIP: {}", markdown_cell(failure));
    };
    if report.compatible() {
        let offset = report.offset.unwrap_or_default();
        return format!("PASS ({},{})", offset[0], offset[1]);
    }
    match report.first_failure() {
        Some((stage, error)) => format!("FAIL@{stage}: {}", markdown_cell(error)),
        None => "SKIP".to_string(),
    }
}

fn markdown_cell(value: &str) -> String {
    let value = value.replace('|', "\\|").replace(['\r', '\n'], " ");
    if value.chars().count() <= 160 {
        value
    } else {
        value.chars().take(157).collect::<String>() + "..."
    }
}

fn directory_size(root: &Path) -> Result<u64> {
    let mut total = 0_u64;
    let mut entries = fs::read_dir(root)?.collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let file_type = entry.file_type()?;
        if file_type.is_symlink() {
            return Err(invalid_data(format!(
                "bundle contains symbolic link {}",
                entry.path().display()
            )));
        }
        let bytes = if file_type.is_dir() {
            directory_size(&entry.path())?
        } else if file_type.is_file() {
            entry.metadata()?.len()
        } else {
            return Err(invalid_data(format!(
                "bundle contains unsupported file type {}",
                entry.path().display()
            )));
        };
        total = total
            .checked_add(bytes)
            .ok_or_else(|| invalid_data("bundle size overflows u64"))?;
    }
    Ok(total)
}

fn create_session_directory(parent: &Path) -> Result<PathBuf> {
    for sequence in 0..1_000_u32 {
        let candidate = parent.join(format!(
            "scan-{}-{}-{sequence}",
            std::process::id(),
            unix_ms()
        ));
        match fs::create_dir(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(invalid_data(
        "cannot allocate a unique DPK corpus work directory",
    ))
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::create_dir_all(parent)?;
    }
    let file_name = path
        .file_name()
        .and_then(|value| value.to_str())
        .ok_or_else(|| invalid_input(format!("report path is not UTF-8: {}", path.display())))?;
    let temporary = path.with_file_name(format!(".{file_name}.tmp-{}", std::process::id()));
    fs::write(&temporary, bytes)?;
    fs::rename(&temporary, path)?;
    Ok(())
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn limit_error(mut error: String) -> String {
    const MAX_ERROR_CHARS: usize = 2_000;
    if error.chars().count() > MAX_ERROR_CHARS {
        error = error.chars().take(MAX_ERROR_CHARS - 3).collect::<String>() + "...";
    }
    error
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edge_dma_ports_match_single_board_wiring() {
        assert_eq!(dma_port_for_edge(InputEdge::Left), 0);
        assert_eq!(dma_port_for_edge(InputEdge::Right), 1);
        assert_eq!(dma_port_for_edge(InputEdge::Top), 2);
        assert_eq!(dma_port_for_edge(InputEdge::Bottom), 3);
    }

    #[test]
    fn timing_hints_accept_event_and_brain_metadata_shapes() {
        let event = serde_json::json!({
            "profile": {"time_steps": 50, "tick_len_ms": 2},
            "pipeline_delay": 5
        });
        assert_eq!(first_u64(&event, &[&["profile", "time_steps"]]), Some(50));
        assert_eq!(first_u64(&event, &[&["pipeline_delay"]]), Some(5));

        let brain = serde_json::json!({
            "profile": {"simulation_steps": 60, "pipeline_steps": 4}
        });
        assert_eq!(
            first_u64(&brain, &[&["profile", "simulation_steps"]]),
            Some(60)
        );
        assert_eq!(
            first_u64(&brain, &[&["profile", "pipeline_steps"]]),
            Some(4)
        );
    }

    #[test]
    fn recursive_discovery_skips_generated_and_toolchain_directories() {
        let root = std::env::temp_dir().join(format!(
            "darwin-corpus-discovery-{}-{}",
            std::process::id(),
            unix_ms()
        ));
        fs::create_dir_all(root.join("apps/nested")).unwrap();
        fs::create_dir_all(root.join("target/generated")).unwrap();
        fs::create_dir_all(root.join(".toolchain/cache")).unwrap();
        fs::write(root.join("apps/a.dpk"), []).unwrap();
        fs::write(root.join("apps/nested/b.DPK"), []).unwrap();
        fs::write(root.join("target/generated/ignored.dpk"), []).unwrap();
        fs::write(root.join(".toolchain/cache/ignored.dpk"), []).unwrap();

        let files = discover_dpk_files(&root).unwrap();
        assert_eq!(files.len(), 2);
        assert!(files[0].ends_with("apps/a.dpk"));
        assert!(files[1].ends_with("apps/nested/b.DPK"));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn markdown_cells_escape_table_delimiters_and_limit_errors() {
        assert_eq!(markdown_cell("left|right\nnext"), "left\\|right next");
        assert!(markdown_cell(&"x".repeat(500)).ends_with("..."));
        assert_eq!(limit_error("ok".to_string()), "ok");
        assert_eq!(limit_error("x".repeat(3_000)).chars().count(), 2_000);
    }
}
