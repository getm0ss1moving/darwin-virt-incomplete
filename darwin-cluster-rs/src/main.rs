use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};

use darwin_cluster::app_service::{
    AppControlService, AppManager, AppServiceConfig, UnsupportedTaskService,
};
use darwin_cluster::bundle::{
    build_dpk_bundle, import_capture_bundle, Bundle, DpkBuildOptions, ImportOptions, InputEdge,
};
use darwin_cluster::catalog::RegistryCatalog;
use darwin_cluster::deploy::{
    build_deploy_messages, decode_write_packages, expand_core_config, generate_model_deploy_parts,
    summarize_address_segments, summarize_write_runs,
};
use darwin_cluster::dpk_archive::{build_dpk_archive_bundle, deployment_config_sha256};
use darwin_cluster::dpk_corpus::{scan_dpk_corpus, write_corpus_report, CorpusScanOptions};
use darwin_cluster::installer::install_registry;
use darwin_cluster::journal::load_task_journal;
use darwin_cluster::lifecycle::generate_lifecycle_messages;
use darwin_cluster::node_client::NodeClient;
use darwin_cluster::output::{decode_spike_reply, parse_raw_spike_reply};
use darwin_cluster::recipe::RecipeRegistry;
use darwin_cluster::reconcile::reconcile_node_with_journal;
use darwin_cluster::registry::BundleRegistry;
use darwin_cluster::rpc::{self, RpcFrame};
use darwin_cluster::runtime::{ClusterRuntime, NodeTransport};
use darwin_cluster::task_service::{
    configured_max_inference_batch, default_task_journal_path, gc_dynamic_bundle_cache,
    inspect_dynamic_bundle_cache, prune_dynamic_bundle_cache, trim_dynamic_bundle_cache,
    DynamicCachePolicy, JournalRecoveryPolicy, SingleBoardConfig, SingleBoardTaskService,
};
use darwin_cluster::time_domain::{
    build_composite_lifecycle_plan, build_merged_spike_plan, demux_merged_spike_reply,
    TickDomainMemberInput,
};
use darwin_cluster::wire_diff::{
    compare_wire_captures, write_wire_diff_report, WireDiffRequirements,
};
use darwin_cluster::Result;
use darwin_node::deployment_identity::deployment_digest_hex;
use darwin_node::protocol::{
    encode_message, CmdType, Message, NodeSyncTarget, Payload, RustNodeStatusBody,
};
use darwin_node::zmq::{Context, ZMQ_REQ};

fn main() {
    if let Err(error) = run() {
        eprintln!("error: {error}");
        std::process::exit(1);
    }
}

fn run() -> Result<()> {
    let mut args = env::args().skip(1);
    match args.next().as_deref() {
        Some("wire-diff") => {
            let baseline = args
                .next()
                .ok_or("wire-diff requires <official-capture-dir>")?;
            let candidate = args.next().ok_or("wire-diff requires <rust-records-dir>")?;
            let report_path = args.next().ok_or("wire-diff requires <report.json>")?;
            if args.next().is_some() {
                return Err("wire-diff received too many arguments".into());
            }
            let report = compare_wire_captures(
                Path::new(&baseline),
                Path::new(&candidate),
                WireDiffRequirements::default(),
            )?;
            write_wire_diff_report(&report, Path::new(&report_path))?;
            println!(
                "status={} requests={}/{} deploy_exact={} spk_request_exact={} spk_reply_exact={} read_semantic={}/{} read_records={} task_maps={} report={}",
                report.status,
                report.requests.aligned,
                report.requests.candidate_total
                    - report.candidate_prefix_node_resets_skipped,
                report.requests.deploy_exact_after_identity_normalization,
                report.requests.spike_exact_after_identity_normalization,
                report.replies.spike_exact_after_identity_normalization,
                report.replies.read_semantic_equal,
                report.replies.read_semantic_equal
                    + report
                        .differences
                        .iter()
                        .filter(|difference| difference.phase == "read-reply")
                        .count(),
                report.replies.read_state_records,
                report.task_id_mappings.len(),
                report_path
            );
            if !report.passed() {
                return Err(format!(
                    "wire differential Gate failed with {} difference(s); see {report_path}",
                    report.differences.len()
                )
                .into());
            }
        }
        Some("dpk-corpus-scan") => {
            let search_root = args
                .next()
                .ok_or("dpk-corpus-scan requires <search-root>")?;
            let report_path = args
                .next()
                .ok_or("dpk-corpus-scan requires <report.json>")?;
            let work_parent = args.next().map(PathBuf::from);
            if args.next().is_some() {
                return Err("dpk-corpus-scan received too many arguments".into());
            }
            let report = scan_dpk_corpus(
                Path::new(&search_root),
                CorpusScanOptions {
                    work_parent,
                    keep_bundles: false,
                },
            )?;
            let markdown = write_corpus_report(&report, Path::new(&report_path))?;
            println!(
                "archives={} configs={} unique_configs={} edge_pass={}/{} runnable={} runnable_unique={} all_edges_compatible={} report={} matrix={}",
                report.summary.archive_count,
                report.summary.config_count,
                report.summary.unique_config_count,
                report.summary.mock_lifecycle_pass_count,
                report.summary.edge_attempt_count,
                report.summary.runnable_config_count,
                report.summary.runnable_unique_config_count,
                report.summary.all_edges_compatible_config_count,
                report_path,
                markdown.display()
            );
        }
        Some("global-map-inspect") => {
            let path = args
                .next()
                .ok_or("global-map-inspect requires <global-map.json>")?;
            if args.next().is_some() {
                return Err("global-map-inspect received too many arguments".into());
            }
            let map = rpc::load_global_neuron_id_map_file(Path::new(&path))?;
            let original_range = map
                .first_key_value()
                .zip(map.last_key_value())
                .map(|((first, _), (last, _))| format!("{first}..={last}"))
                .unwrap_or_else(|| "empty".to_string());
            let condensed_range = map
                .values()
                .copied()
                .min()
                .zip(map.values().copied().max())
                .map(|(first, last)| format!("{first}..={last}"))
                .unwrap_or_else(|| "empty".to_string());
            println!(
                "entries={} original_range={} condensed_range={} path={}",
                map.len(),
                original_range,
                condensed_range,
                path
            );
        }
        Some("bundle-build-dpk") => {
            let model_config = args
                .next()
                .ok_or("bundle-build-dpk requires <model-config-dir>")?;
            let output = args
                .next()
                .ok_or("bundle-build-dpk requires <output-dir>")?;
            let name = args.next().ok_or("bundle-build-dpk requires <name>")?;
            let task_id = parse_arg::<u32>(args.next(), "task-id")?;
            let board_node_id = parse_arg::<u32>(args.next(), "board-node-id")?;
            let offset_x = parse_arg::<i32>(args.next(), "offset-x")?;
            let offset_y = parse_arg::<i32>(args.next(), "offset-y")?;
            let source_coordinate = parse_arg::<i32>(args.next(), "input-source-coordinate")?;
            let dma_port = parse_arg::<u32>(args.next(), "dma-port")?;
            let tick_count = parse_arg::<usize>(args.next(), "tick-count")?;
            let drain_ticks = parse_arg::<usize>(args.next(), "drain-ticks")?;
            let control_input_id = parse_optional_u64(args.next(), "control-input-id")?;
            let verification_input_id = parse_arg::<u64>(args.next(), "verification-input-id")?;
            let tick_len_ms = parse_arg::<u32>(args.next(), "tick-len-ms")?;
            let sync_ip = parse_arg::<Ipv4Addr>(args.next(), "sync-ip")?;
            let sync_port = parse_arg::<u32>(args.next(), "sync-port")?;
            let sync_board_id = parse_arg::<u16>(args.next(), "sync-board-id")?;
            let sync_node_id = parse_arg::<u16>(args.next(), "sync-node-id")?;
            let input_edge = parse_input_edge(args.next())?;
            if args.next().is_some() {
                return Err("bundle-build-dpk received too many arguments".into());
            }
            let mut sync_dma_ports = [0_u8; 8];
            let dma_index = usize::try_from(dma_port)?;
            let flag = sync_dma_ports
                .get_mut(dma_index)
                .ok_or_else(|| format!("DMA port {dma_port} cannot be represented"))?;
            *flag = 1;
            let options = DpkBuildOptions {
                name,
                task_id,
                board_node_id,
                offset: [offset_x, offset_y],
                input_edge,
                input_source_coordinate: source_coordinate,
                input_dma_port: dma_port,
                tick_count,
                drain_ticks,
                control_input_id,
                verification_input_id,
                default_spike_type: 0,
                tick_len_ms,
                sync_target: NodeSyncTarget {
                    sync_ip_addr: u32::from_le_bytes(sync_ip.octets()),
                    sync_port,
                    board_id: sync_board_id,
                    node_id: sync_node_id,
                    dma_port: sync_dma_ports,
                },
            };
            let model_source = Path::new(&model_config);
            let bundle = if model_source.is_dir() {
                build_dpk_bundle(model_source, Path::new(&output), options)?
            } else {
                build_dpk_archive_bundle(model_source, None, Path::new(&output), options)?
            };
            print_bundle(&bundle)?;
            println!("source=dpk captures=0 spike_fixture=exact");
        }
        Some("bundle-import") => {
            let capture = args.next().ok_or("bundle-import requires <capture-dir>")?;
            let model_config = args
                .next()
                .ok_or("bundle-import requires <model-config-dir>")?;
            let output = args.next().ok_or("bundle-import requires <output-dir>")?;
            let name = args.next().ok_or("bundle-import requires <name>")?;
            let offset_x = parse_arg::<i32>(args.next(), "offset-x")?;
            let offset_y = parse_arg::<i32>(args.next(), "offset-y")?;
            let source_y = parse_arg::<i32>(args.next(), "top-source-y")?;
            let control_id = parse_optional_u64(args.next(), "control-input-id")?;
            let verification_id = parse_arg::<u64>(args.next(), "verification-input-id")?;
            if args.next().is_some() {
                return Err("bundle-import received too many arguments".into());
            }
            let bundle = import_capture_bundle(
                Path::new(&capture),
                Path::new(&model_config),
                Path::new(&output),
                ImportOptions {
                    name,
                    offset: [offset_x, offset_y],
                    input_edge: InputEdge::Top,
                    input_source_coordinate: source_y,
                    input_dma_port: None,
                    control_input_id: control_id,
                    verification_input_id: verification_id,
                    default_spike_type: 0,
                },
            )?;
            print_bundle(&bundle)?;
            println!("spike_fixture=exact");
        }
        Some("bundle-inspect") => {
            let root = args.next().ok_or("bundle-inspect requires <bundle-dir>")?;
            let bundle = Bundle::load(root)?;
            print_bundle(&bundle)?;
        }
        Some("bundle-verify") => {
            let root = args.next().ok_or("bundle-verify requires <bundle-dir>")?;
            let bundle = Bundle::load(root)?;
            bundle.verify_spike_fixture()?;
            let input_count = bundle.verify_all_input_encodings()?;
            println!(
                "bundle={} spike_fixture=exact all_input_encodings=exact input_count={input_count}",
                bundle.manifest.name
            );
        }
        Some("deployment-config-digest") => {
            let root = args
                .next()
                .ok_or("deployment-config-digest requires <config-dir>")?;
            if args.next().is_some() {
                return Err("deployment-config-digest received too many arguments".into());
            }
            println!("{}", deployment_config_sha256(Path::new(&root))?);
        }
        Some("tickdomain-materialize") => {
            let output = args
                .next()
                .ok_or("tickdomain-materialize requires <output-dir>")?;
            let owner_task_id = parse_arg::<u32>(args.next(), "owner-task-id")?;
            let tick_len_ms = parse_arg::<u32>(args.next(), "tick-len-ms")?;
            let bundle_roots = args.map(PathBuf::from).collect::<Vec<_>>();
            if bundle_roots.is_empty() {
                return Err("tickdomain-materialize requires at least one <bundle-dir>".into());
            }
            let bundles = bundle_roots
                .iter()
                .map(Bundle::load)
                .collect::<Result<Vec<_>>>()?;
            let tick_count = bundles[0].manifest.tick_count;
            let member_ticks = bundles
                .iter()
                .map(|bundle| {
                    let data_ticks = bundle
                        .manifest
                        .tick_count
                        .checked_sub(bundle.manifest.drain_ticks)
                        .ok_or("bundle drain tick count exceeds total tick count")?;
                    let mut ticks = vec![vec![bundle.manifest.verification.input_id]; data_ticks];
                    ticks.resize(tick_count, Vec::new());
                    Ok(ticks)
                })
                .collect::<Result<Vec<_>>>()?;
            let members = bundles
                .iter()
                .zip(&member_ticks)
                .map(|(bundle, ticks)| TickDomainMemberInput {
                    task_id: bundle.manifest.task_id,
                    bundle,
                    ticks,
                    tick_len_ms,
                    time_parity: 0,
                })
                .collect::<Vec<_>>();
            let bundle_refs = bundles.iter().collect::<Vec<_>>();
            let lifecycle =
                build_composite_lifecycle_plan(owner_task_id, tick_len_ms, &bundle_refs)?;
            let request_id = (u64::from(owner_task_id) << 50) | 0x0b86;
            let spike = build_merged_spike_plan(owner_task_id, request_id, &members)?;
            let output = PathBuf::from(output);
            fs::create_dir_all(output.join("deploy"))?;
            for (index, wire) in lifecycle.deploy.wires.iter().enumerate() {
                fs::write(output.join(format!("deploy/{index:03}.bin")), wire)?;
            }
            for (name, wire) in [
                ("set-tick-len.bin", &lifecycle.set_tick_len),
                ("reset.bin", &lifecycle.reset),
                ("state-write.bin", &lifecycle.state_write),
                ("spike.bin", &spike.wire),
                ("release-write.bin", &lifecycle.release_write),
                ("destroy.bin", &lifecycle.destroy),
            ] {
                fs::write(output.join(name), wire)?;
            }
            let summary = serde_json::json!({
                "format_version": 1,
                "owner_task_id": owner_task_id,
                "member_task_ids": spike.member_task_ids,
                "board_node_id": spike.board_node_id,
                "input_dma_port": spike.input_dma_port,
                "tick_len_ms": spike.tick_len_ms,
                "tick_count": spike.tick_count,
                "deploy_messages": lifecycle.deploy.wires.len(),
                "request_id": format!("0x{:016x}", spike.request_id),
                "source_bundles": bundle_roots,
            });
            fs::write(
                output.join("tickdomain.json"),
                serde_json::to_vec_pretty(&summary)?,
            )?;
            println!("{}", serde_json::to_string_pretty(&summary)?);
        }
        Some("tickdomain-run") => {
            let checkpoint = args
                .next()
                .ok_or("tickdomain-run requires <checkpoint.json>")?;
            let owner_task_id = parse_arg::<u32>(args.next(), "owner-task-id")?;
            let tick_len_ms = parse_arg::<u32>(args.next(), "tick-len-ms")?;
            let node_endpoint = args
                .next()
                .ok_or("tickdomain-run requires <node-endpoint>")?;
            let reply_bind = args.next().ok_or("tickdomain-run requires <reply-bind>")?;
            let manage_bind = args.next().ok_or("tickdomain-run requires <manage-bind>")?;
            let bundle_roots = args.map(PathBuf::from).collect::<Vec<_>>();
            if bundle_roots.len() < 2 {
                return Err("tickdomain-run requires at least two <bundle-dir> values".into());
            }
            let bundles = bundle_roots
                .iter()
                .map(Bundle::load)
                .collect::<Result<Vec<_>>>()?;
            let tick_count = bundles[0].manifest.tick_count;
            let member_ticks = bundles
                .iter()
                .map(|bundle| {
                    let data_ticks = bundle
                        .manifest
                        .tick_count
                        .checked_sub(bundle.manifest.drain_ticks)
                        .ok_or("bundle drain tick count exceeds total tick count")?;
                    let mut ticks = vec![vec![bundle.manifest.verification.input_id]; data_ticks];
                    ticks.resize(tick_count, Vec::new());
                    Ok(ticks)
                })
                .collect::<Result<Vec<_>>>()?;
            let members = bundles
                .iter()
                .zip(&member_ticks)
                .map(|(bundle, ticks)| TickDomainMemberInput {
                    task_id: bundle.manifest.task_id,
                    bundle,
                    ticks,
                    tick_len_ms,
                    time_parity: 0,
                })
                .collect::<Vec<_>>();
            let bundle_refs = bundles.iter().collect::<Vec<_>>();
            let lifecycle =
                build_composite_lifecycle_plan(owner_task_id, tick_len_ms, &bundle_refs)?;
            let request_id = (u64::from(owner_task_id) << 50) | 0x0b86;
            let spike = build_merged_spike_plan(owner_task_id, request_id, &members)?;
            let checkpoint = PathBuf::from(checkpoint);
            let mut record = serde_json::json!({
                "schema": "darwin.tickdomain-run.v1",
                "stage": "planned",
                "owner_task_id": owner_task_id,
                "member_task_ids": spike.member_task_ids,
                "tick_len_ms": tick_len_ms,
                "tick_count": spike.tick_count,
                "node_endpoint": node_endpoint,
                "reply_bind": reply_bind,
                "manage_bind": manage_bind,
                "source_bundles": bundle_roots,
                "cleanup": [],
            });
            write_json_checkpoint(&checkpoint, &record)?;

            let mut client =
                NodeClient::connect(&node_endpoint, &reply_bind, Some(&manage_bind), 120_000)?;
            let mut deploy_started = false;
            let execution = (|| -> Result<_> {
                deploy_started = true;
                record["stage"] = serde_json::json!("deploy_started");
                write_json_checkpoint(&checkpoint, &record)?;
                client.transact_many(&lifecycle.deploy.wires)?;
                record["stage"] = serde_json::json!("deployed");
                write_json_checkpoint(&checkpoint, &record)?;

                for (stage, wire) in [
                    ("tick_len_set", &lifecycle.set_tick_len),
                    ("cores_reset", &lifecycle.reset),
                    ("state_written", &lifecycle.state_write),
                ] {
                    client.transact(wire)?;
                    record["stage"] = serde_json::json!(stage);
                    write_json_checkpoint(&checkpoint, &record)?;
                }
                let reply = client
                    .transact(&spike.wire)?
                    .ok_or("merged SPK command returned no reply")?;
                let outputs = demux_merged_spike_reply(&spike, &members, &reply)?;
                record["stage"] = serde_json::json!("reply_demuxed");
                record["outputs"] = serde_json::to_value(&outputs)?;
                record["reply_bytes"] = serde_json::json!(reply.len());
                write_json_checkpoint(&checkpoint, &record)?;

                client.transact(&lifecycle.release_write)?;
                client.transact(&lifecycle.destroy)?;
                record["stage"] = serde_json::json!("cleaned");
                record["status"] = serde_json::json!("pass");
                write_json_checkpoint(&checkpoint, &record)?;
                Ok(outputs)
            })();

            match execution {
                Ok(outputs) => println!("{}", serde_json::to_string_pretty(&outputs)?),
                Err(error) => {
                    record["status"] = serde_json::json!("failed");
                    record["error"] = serde_json::json!(error.to_string());
                    if deploy_started {
                        let mut cleanup = Vec::new();
                        for (name, wire) in [
                            ("release_write", &lifecycle.release_write),
                            ("destroy", &lifecycle.destroy),
                        ] {
                            let result = client.transact(wire);
                            cleanup.push(serde_json::json!({
                                "operation": name,
                                "ok": result.is_ok(),
                                "error": result.err().map(|value| value.to_string()),
                            }));
                        }
                        record["cleanup"] = serde_json::Value::Array(cleanup);
                    }
                    record["stage"] = serde_json::json!("stopped");
                    write_json_checkpoint(&checkpoint, &record)?;
                    return Err(error);
                }
            }
        }
        Some("registry-install") => {
            let manifest = args
                .next()
                .ok_or("registry-install requires <install-manifest.json>")?;
            let output = args
                .next()
                .ok_or("registry-install requires <output-dir>")?;
            if args.next().is_some() {
                return Err("registry-install received too many arguments".into());
            }
            let report = install_registry(&manifest, &output)?;
            println!(
                "registry={} recipes={} board={} models={}",
                report.registry.display(),
                report.recipes.display(),
                report.board_id,
                report.models.len()
            );
            for model in report.models {
                println!(
                    "model={} task={} offset=({},{}) cores={} bundle={}",
                    model.name,
                    model.task_id,
                    model.offset[0],
                    model.offset[1],
                    model.used_cores,
                    model.bundle.display()
                );
            }
        }
        Some("registry-catalog-create") => {
            let catalog_root = args
                .next()
                .ok_or("registry-catalog-create requires <catalog-dir>")?;
            let version = args
                .next()
                .ok_or("registry-catalog-create requires <version>")?;
            let candidate_root = args
                .next()
                .ok_or("registry-catalog-create requires <candidate-dir>")?;
            if args.next().is_some() {
                return Err("registry-catalog-create received too many arguments".into());
            }
            let catalog =
                RegistryCatalog::create_from_candidate(&catalog_root, &version, &candidate_root)?;
            println!("{}", serde_json::to_string_pretty(catalog.document())?);
        }
        Some("registry-catalog-inspect") => {
            let catalog_root = args
                .next()
                .ok_or("registry-catalog-inspect requires <catalog-dir>")?;
            if args.next().is_some() {
                return Err("registry-catalog-inspect received too many arguments".into());
            }
            let catalog = RegistryCatalog::open(&catalog_root)?;
            println!("{}", serde_json::to_string_pretty(catalog.document())?);
        }
        Some("registry-catalog-status") => {
            let endpoint = args
                .next()
                .ok_or("registry-catalog-status requires <rpc-endpoint>")?;
            if args.next().is_some() {
                return Err("registry-catalog-status received too many arguments".into());
            }
            print_registry_catalog_rpc(
                &endpoint,
                "registry_catalog_status",
                serde_json::json!({}),
            )?;
        }
        Some("registry-catalog-publish") => {
            let endpoint = args
                .next()
                .ok_or("registry-catalog-publish requires <rpc-endpoint>")?;
            let version = args
                .next()
                .ok_or("registry-catalog-publish requires <version>")?;
            let candidate_root = args
                .next()
                .ok_or("registry-catalog-publish requires <candidate-dir>")?;
            let activate = parse_catalog_activation(args.next())?;
            if args.next().is_some() {
                return Err("registry-catalog-publish received too many arguments".into());
            }
            let candidate_root = fs::canonicalize(candidate_root)?;
            print_registry_catalog_rpc(
                &endpoint,
                "registry_catalog_install",
                serde_json::json!({
                    "version": version,
                    "candidate_root": candidate_root,
                    "activate": activate,
                }),
            )?;
        }
        Some("registry-catalog-activate") => {
            let endpoint = args
                .next()
                .ok_or("registry-catalog-activate requires <rpc-endpoint>")?;
            let version = args
                .next()
                .ok_or("registry-catalog-activate requires <version>")?;
            if args.next().is_some() {
                return Err("registry-catalog-activate received too many arguments".into());
            }
            print_registry_catalog_rpc(
                &endpoint,
                "registry_catalog_activate",
                serde_json::json!({"version": version}),
            )?;
        }
        Some("registry-catalog-uninstall") => {
            let endpoint = args
                .next()
                .ok_or("registry-catalog-uninstall requires <rpc-endpoint>")?;
            let version = args
                .next()
                .ok_or("registry-catalog-uninstall requires <version>")?;
            if args.next().is_some() {
                return Err("registry-catalog-uninstall received too many arguments".into());
            }
            print_registry_catalog_rpc(
                &endpoint,
                "registry_catalog_uninstall",
                serde_json::json!({"version": version}),
            )?;
        }
        Some("recipe-cache-gc") => {
            let cache_root = args.next().ok_or("recipe-cache-gc requires <cache-dir>")?;
            if args.next().is_some() {
                return Err("recipe-cache-gc received too many arguments".into());
            }
            let stats = gc_dynamic_bundle_cache(&cache_root)?;
            println!(
                "cache={} removed_sessions={} active_sessions={} ignored_entries={}",
                cache_root, stats.removed_sessions, stats.active_sessions, stats.ignored_entries
            );
        }
        Some("recipe-cache-prune") => {
            let cache_root = args
                .next()
                .ok_or("recipe-cache-prune requires <cache-dir>")?;
            if args.next().is_some() {
                return Err("recipe-cache-prune received too many arguments".into());
            }
            let stats = prune_dynamic_bundle_cache(&cache_root)?;
            println!(
                "cache={} removed_sessions={} removed_variants={} removed_model_objects={} removed_staging_directories={} ignored_entries={}",
                cache_root,
                stats.removed_sessions,
                stats.removed_variants,
                stats.removed_model_objects,
                stats.removed_staging_directories,
                stats.ignored_entries
            );
        }
        Some("recipe-cache-status") => {
            let cache_root = args
                .next()
                .ok_or("recipe-cache-status requires <cache-dir>")?;
            if args.next().is_some() {
                return Err("recipe-cache-status received too many arguments".into());
            }
            let status = inspect_dynamic_bundle_cache(&cache_root)?;
            println!("{}", serde_json::to_string_pretty(&status)?);
        }
        Some("recipe-cache-trim") => {
            let cache_root = args
                .next()
                .ok_or("recipe-cache-trim requires <cache-dir>")?;
            let max_bytes = parse_arg::<u64>(args.next(), "max-bytes")?;
            let low_watermark_bytes = args.next().map(|value| value.parse::<u64>()).transpose()?;
            if args.next().is_some() {
                return Err("recipe-cache-trim received too many arguments".into());
            }
            let stats = trim_dynamic_bundle_cache(&cache_root, max_bytes, low_watermark_bytes)?;
            println!("{}", serde_json::to_string_pretty(&stats)?);
        }
        Some("task-journal-inspect") => {
            let journal_path = args
                .next()
                .ok_or("task-journal-inspect requires <task-journal.json>")?;
            if args.next().is_some() {
                return Err("task-journal-inspect received too many arguments".into());
            }
            let document = load_task_journal(&journal_path)?;
            println!("{}", serde_json::to_string_pretty(&document)?);
        }
        Some("node-status") => {
            let node = args.next().ok_or("node-status requires <node-endpoint>")?;
            let reply = args.next().ok_or("node-status requires <reply-bind>")?;
            let board_node_id = parse_arg::<u32>(args.next(), "board-node-id")?;
            if args.next().is_some() {
                return Err("node-status received too many arguments".into());
            }

            let status = fetch_rust_node_status(&node, &reply, board_node_id)?;
            let tasks = status
                .tasks
                .iter()
                .map(|task| {
                    serde_json::json!({
                        "task_id": task.task_id,
                        "deploy_commands": task.deploy_commands,
                        "time_parity": task.time_parity,
                        "sync_target_count": task.sync_target_count,
                        "deployment_sha256": task.deployment_digest.as_ref().map(deployment_digest_hex),
                        "tick_length_flits": task.tick_length_flits.iter().map(|(port, flit)| {
                            serde_json::json!({
                                "dma_port": port,
                                "flit": flit,
                                "flit_hex": format!("0x{flit:08x}"),
                            })
                        }).collect::<Vec<_>>(),
                    })
                })
                .collect::<Vec<_>>();
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "extension": format!("rust-node-status-v{}", status.format_version),
                    "format_version": status.format_version,
                    "runtime_epoch": status.runtime_epoch,
                    "recovery_required": status.recovery_required(),
                    "current_time_parity": status.current_time_parity,
                    "tasks": tasks,
                }))?
            );
        }
        Some("node-journal-reconcile") => {
            let journal_path = args
                .next()
                .ok_or("node-journal-reconcile requires <task-journal.json>")?;
            let node = args
                .next()
                .ok_or("node-journal-reconcile requires <node-endpoint>")?;
            let reply = args
                .next()
                .ok_or("node-journal-reconcile requires <reply-bind>")?;
            let board_node_id = parse_arg::<u32>(args.next(), "board-node-id")?;
            if args.next().is_some() {
                return Err("node-journal-reconcile received too many arguments".into());
            }
            let journal = load_task_journal(&journal_path)?;
            let status = fetch_rust_node_status(&node, &reply, board_node_id)?;
            let reconciliation = reconcile_node_with_journal(&journal, &status)?;
            println!("{}", serde_json::to_string_pretty(&reconciliation)?);
        }
        Some("deploy-write-runs") => {
            let path = args
                .next()
                .ok_or("deploy-write-runs requires <deploy-message.bin>")?;
            if args.next().is_some() {
                return Err("deploy-write-runs received too many arguments".into());
            }
            let wire = fs::read(&path)?;
            let message = Message::parse(&wire)?;
            let Payload::Deploy(deploy) = message.payload()? else {
                return Err("deploy-write-runs input is not a Deploy message".into());
            };
            for unit in &deploy.task_deploy_flits.units {
                let writes = decode_write_packages(&unit.flits)?;
                let runs = summarize_write_runs(&writes);
                println!(
                    "file={} port={} packages={} runs={}",
                    path,
                    unit.dma_port,
                    writes.len(),
                    runs.len()
                );
                for (index, run) in runs.iter().enumerate() {
                    println!(
                        "run={index} header=0x{:08x} packages={} offset={} addresses={}..{}",
                        run.header,
                        run.package_count,
                        run.package_offset,
                        run.first_address,
                        run.last_address
                    );
                }
            }
        }
        Some("deploy-write-segments") => {
            let path = args
                .next()
                .ok_or("deploy-write-segments requires <deploy-message.bin>")?;
            let run_index = parse_arg::<usize>(args.next(), "run-index")?;
            if args.next().is_some() {
                return Err("deploy-write-segments received too many arguments".into());
            }
            let wire = fs::read(&path)?;
            let message = Message::parse(&wire)?;
            let Payload::Deploy(deploy) = message.payload()? else {
                return Err("deploy-write-segments input is not a Deploy message".into());
            };
            for unit in &deploy.task_deploy_flits.units {
                let writes = decode_write_packages(&unit.flits)?;
                let runs = summarize_write_runs(&writes);
                let run = runs
                    .get(run_index)
                    .ok_or_else(|| format!("run index {run_index} exceeds {} runs", runs.len()))?;
                let run_writes =
                    &writes[run.package_offset..run.package_offset + run.package_count];
                println!(
                    "file={} port={} run={} header=0x{:08x} packages={}",
                    path, unit.dma_port, run_index, run.header, run.package_count
                );
                for (index, segment) in summarize_address_segments(run_writes).iter().enumerate() {
                    println!(
                        "segment={index} offset={} packages={} addresses={}..{} values=0x{:x}..0x{:x}",
                        segment.package_offset,
                        segment.package_count,
                        segment.first_address,
                        segment.last_address,
                        segment.first_value,
                        segment.last_value
                    );
                }
            }
        }
        Some("deploy-compare-core") => {
            let hardware = args
                .next()
                .ok_or("deploy-compare-core requires <hardware-*.bin>")?;
            let deploy_path = args
                .next()
                .ok_or("deploy-compare-core requires <deploy-message.bin>")?;
            let run_index = parse_arg::<usize>(args.next(), "run-index")?;
            if args.next().is_some() {
                return Err("deploy-compare-core received too many arguments".into());
            }
            let config = darwin_node::dpk_config::parse_hardware_config(&fs::read(&hardware)?)?;
            let generated = expand_core_config(&config, true)?;
            let deploy_wire = fs::read(&deploy_path)?;
            let message = Message::parse(&deploy_wire)?;
            let Payload::Deploy(deploy) = message.payload()? else {
                return Err("deploy-compare-core input is not a Deploy message".into());
            };
            let unit = deploy
                .task_deploy_flits
                .units
                .first()
                .ok_or("Deploy message has no DMA units")?;
            let captured = decode_write_packages(&unit.flits)?;
            let runs = summarize_write_runs(&captured);
            let run = runs
                .get(run_index)
                .ok_or_else(|| format!("run index {run_index} exceeds {} runs", runs.len()))?;
            let captured = &captured[run.package_offset..run.package_offset + run.package_count];
            println!(
                "hardware={} deploy={} run={} generated={} captured={}",
                hardware,
                deploy_path,
                run_index,
                generated.writes.len(),
                captured.len()
            );
            for span in &generated.spans {
                let end = span.write_offset + span.write_count;
                let compared_end = end.min(captured.len());
                let mismatch_count = if span.write_offset >= compared_end {
                    span.write_count
                } else {
                    generated.writes[span.write_offset..compared_end]
                        .iter()
                        .zip(&captured[span.write_offset..compared_end])
                        .filter(|(left, right)| {
                            left.address != right.address || left.value != right.value
                        })
                        .count()
                        + end.saturating_sub(compared_end)
                };
                let first_mismatch = if span.write_offset >= compared_end {
                    None
                } else {
                    generated.writes[span.write_offset..compared_end]
                        .iter()
                        .zip(&captured[span.write_offset..compared_end])
                        .position(|(left, right)| {
                            left.address != right.address || left.value != right.value
                        })
                        .map(|offset| span.write_offset + offset)
                };
                println!(
                    "area={} block={} offset={} writes={} mismatches={} first_mismatch={:?}",
                    span.storage_area,
                    span.block_id,
                    span.write_offset,
                    span.write_count,
                    mismatch_count,
                    first_mismatch
                );
                if let Some(index) = first_mismatch {
                    println!(
                        "  generated=({},0x{:x}) captured=({},0x{:x})",
                        generated.writes[index].address,
                        generated.writes[index].value,
                        captured[index].address,
                        captured[index].value
                    );
                }
            }
        }
        Some("deploy-verify-model-data") => {
            let model_config = args
                .next()
                .ok_or("deploy-verify-model-data requires <model-config-dir>")?;
            let bundle_root = args
                .next()
                .ok_or("deploy-verify-model-data requires <bundle-dir>")?;
            if args.next().is_some() {
                return Err("deploy-verify-model-data received too many arguments".into());
            }
            let bundle = Bundle::load(&bundle_root)?;
            let terminals = darwin_cluster::output::load_output_terminals(
                &Path::new(&model_config).join("output_axon_terminal.json"),
            )?;
            let generated = generate_model_deploy_parts(
                Path::new(&model_config),
                &bundle.manifest,
                &terminals,
            )?;
            if generated.len() != bundle.manifest.commands.deploy.len() {
                return Err(format!(
                    "generated {} Deploy parts, capture has {}",
                    generated.len(),
                    bundle.manifest.commands.deploy.len()
                )
                .into());
            }
            for (index, (part, command_path)) in generated
                .iter()
                .zip(&bundle.manifest.commands.deploy)
                .enumerate()
            {
                let wire = bundle.read_command(command_path)?;
                let message = Message::parse(&wire)?;
                let Payload::Deploy(deploy) = message.payload()? else {
                    return Err(format!("bundle Deploy part {index} has wrong type").into());
                };
                if deploy.task_deploy_flits.units.len() != 1 {
                    return Err(format!("bundle Deploy part {index} is not single-port").into());
                }
                let unit = &deploy.task_deploy_flits.units[0];
                if unit.dma_port != bundle.manifest.input_dma_port {
                    return Err(format!(
                        "Deploy part {index} uses port {}, expected {}",
                        unit.dma_port, bundle.manifest.input_dma_port
                    )
                    .into());
                }
                if part.flits != unit.flits {
                    let offset = part
                        .flits
                        .iter()
                        .zip(&unit.flits)
                        .position(|(left, right)| left != right)
                        .unwrap_or(part.flits.len().min(unit.flits.len()));
                    return Err(format!(
                        "Deploy part {index} data differs at flit {offset}: generated={} captured={}",
                        part.flits.len(),
                        unit.flits.len()
                    )
                    .into());
                }
                println!(
                    "part={index} cores={} first={:?} last={:?} flits={} data_fixture=exact",
                    part.logical_cores.len(),
                    part.logical_cores.first(),
                    part.logical_cores.last(),
                    part.flits.len()
                );
            }
        }
        Some("spike-reply-summary") => {
            let reply = args
                .next()
                .ok_or("spike-reply-summary requires <node-reply.bin>")?;
            let ticks = parse_arg::<usize>(args.next(), "ticks")?;
            if args.next().is_some() {
                return Err("spike-reply-summary received too many arguments".into());
            }
            let packets = parse_raw_spike_reply(&fs::read(&reply)?, ticks)?;
            let mut groups = BTreeMap::<(u32, u32), (usize, usize, usize)>::new();
            for packet in &packets {
                let entry = groups.entry((packet.header, packet.body)).or_insert((
                    0,
                    packet.tick,
                    packet.tick,
                ));
                entry.0 += 1;
                entry.1 = entry.1.min(packet.tick);
                entry.2 = entry.2.max(packet.tick);
            }
            println!(
                "reply={} ticks={} packets={} unique_pairs={}",
                reply,
                ticks,
                packets.len(),
                groups.len()
            );
            for ((header, body), (count, first_tick, last_tick)) in groups {
                let shifted_body = body >> 3;
                println!(
                    "header=0x{header:08x} lane={} source_dx={} source_dy={} body=0x{body:08x} dendrite={} low12={} count={} ticks={}..{}",
                    (header >> 25) & 0x1f,
                    (header >> 5) & 0x0f,
                    (header >> 1) & 0x0f,
                    (shifted_body >> 12) & 0x7fff,
                    shifted_body & 0x0fff,
                    count,
                    first_tick,
                    last_tick
                );
            }
        }
        Some("spike-reply-decode") => {
            let bundle_root = args
                .next()
                .ok_or("spike-reply-decode requires <bundle-dir>")?;
            let reply = args
                .next()
                .ok_or("spike-reply-decode requires <node-reply.bin>")?;
            let ticks = parse_arg::<usize>(args.next(), "ticks")?;
            if args.next().is_some() {
                return Err("spike-reply-decode received too many arguments".into());
            }
            let bundle = Bundle::load(&bundle_root)?;
            let decoded = decode_spike_reply(&fs::read(&reply)?, &bundle.output_map, ticks)?;
            let mut counts = BTreeMap::<u64, usize>::new();
            for output_id in decoded.iter().flatten() {
                *counts.entry(*output_id).or_default() += 1;
            }
            println!(
                "bundle={} reply={} ticks={} spikes={} observed_output_ids={} declared_output_ids={} lookup_complete={}",
                bundle_root,
                reply,
                decoded.len(),
                decoded.iter().map(Vec::len).sum::<usize>(),
                counts.len(),
                bundle.output_map.declared_output_ids,
                bundle.output_map.complete
            );
            for (output_id, count) in counts {
                println!("output_id={output_id} count={count}");
            }
        }
        Some("deploy-verify-model-message") => {
            let model_config = args
                .next()
                .ok_or("deploy-verify-model-message requires <model-config-dir>")?;
            let bundle_root = args
                .next()
                .ok_or("deploy-verify-model-message requires <bundle-dir>")?;
            let sync_ip = parse_arg::<Ipv4Addr>(args.next(), "sync-ip")?;
            let sync_port = parse_arg::<u32>(args.next(), "sync-port")?;
            let sync_board_id = parse_arg::<u16>(args.next(), "sync-board-id")?;
            let sync_node_id = parse_arg::<u16>(args.next(), "sync-node-id")?;
            if args.next().is_some() {
                return Err("deploy-verify-model-message received too many arguments".into());
            }
            let bundle = Bundle::load(&bundle_root)?;
            let terminals = darwin_cluster::output::load_output_terminals(
                &Path::new(&model_config).join("output_axon_terminal.json"),
            )?;
            let parts = generate_model_deploy_parts(
                Path::new(&model_config),
                &bundle.manifest,
                &terminals,
            )?;
            let mut dma_port = [0_u8; 8];
            let port_index = usize::try_from(bundle.manifest.input_dma_port)?;
            let flag = dma_port.get_mut(port_index).ok_or_else(|| {
                format!(
                    "DMA port {} cannot be represented in sync target",
                    bundle.manifest.input_dma_port
                )
            })?;
            *flag = 1;
            let sync_target = NodeSyncTarget {
                sync_ip_addr: u32::from_le_bytes(sync_ip.octets()),
                sync_port,
                board_id: sync_board_id,
                node_id: sync_node_id,
                dma_port,
            };
            let generated = build_deploy_messages(&parts, &bundle.manifest, &sync_target)?;
            if generated.len() != bundle.manifest.commands.deploy.len() {
                return Err(format!(
                    "generated {} Deploy messages, capture has {}",
                    generated.len(),
                    bundle.manifest.commands.deploy.len()
                )
                .into());
            }
            for (index, (wire, command_path)) in generated
                .iter()
                .zip(&bundle.manifest.commands.deploy)
                .enumerate()
            {
                let captured = bundle.read_command(command_path)?;
                if *wire != captured {
                    let offset = wire
                        .iter()
                        .zip(&captured)
                        .position(|(left, right)| left != right)
                        .unwrap_or(wire.len().min(captured.len()));
                    return Err(format!(
                        "Deploy message {index} differs at byte {offset}: generated={} captured={}",
                        wire.len(),
                        captured.len()
                    )
                    .into());
                }
                println!(
                    "part={index} bytes={} cores={} message_fixture=exact",
                    wire.len(),
                    parts[index].logical_cores.len()
                );
            }
        }
        Some("lifecycle-verify-model") => {
            let model_config = args
                .next()
                .ok_or("lifecycle-verify-model requires <model-config-dir>")?;
            let bundle_root = args
                .next()
                .ok_or("lifecycle-verify-model requires <bundle-dir>")?;
            let tick_len_ms = parse_arg::<u32>(args.next(), "tick-len-ms")?;
            if args.next().is_some() {
                return Err("lifecycle-verify-model received too many arguments".into());
            }
            let bundle = Bundle::load(&bundle_root)?;
            let terminals = darwin_cluster::output::load_output_terminals(
                &Path::new(&model_config).join("output_axon_terminal.json"),
            )?;
            let parts = generate_model_deploy_parts(
                Path::new(&model_config),
                &bundle.manifest,
                &terminals,
            )?;
            let generated = generate_lifecycle_messages(
                Path::new(&model_config),
                &bundle.manifest,
                &parts,
                tick_len_ms,
            )?;
            let commands = &bundle.manifest.commands;
            for (label, generated_wire, command_path) in [
                ("node-reset", &generated.node_reset, &commands.node_reset),
                (
                    "set-tick-len",
                    &generated.set_tick_len,
                    &commands.set_tick_len,
                ),
                (
                    "inference-reset",
                    &generated.inference_reset,
                    &commands.inference_reset,
                ),
                (
                    "inference-write",
                    &generated.inference_write,
                    &commands.inference_write,
                ),
                (
                    "release-write",
                    &generated.release_write,
                    &commands.release_write,
                ),
                ("destroy", &generated.destroy, &commands.destroy),
            ] {
                let captured = bundle.read_command(command_path)?;
                verify_exact_wire(label, generated_wire, &captured)?;
                let message = Message::parse(generated_wire)?;
                println!(
                    "command={label} bytes={} request=0x{:016x} message_fixture=exact",
                    generated_wire.len(),
                    message.request_id().unwrap_or_default()
                );
            }
            match (&generated.inference_read, &commands.inference_read) {
                (Some(generated_wire), Some(command_path)) => {
                    let captured = bundle.read_command(command_path)?;
                    verify_exact_wire("inference-read", generated_wire, &captured)?;
                    let message = Message::parse(generated_wire)?;
                    println!(
                        "command=inference-read bytes={} request=0x{:016x} message_fixture=exact",
                        generated_wire.len(),
                        message.request_id().unwrap_or_default()
                    );
                }
                (None, None) => println!("command=inference-read omitted"),
                _ => {
                    return Err(
                        "generated lifecycle and bundle disagree on inference Read presence".into(),
                    )
                }
            }
        }
        Some("spike-verify-range") => {
            let root = args
                .next()
                .ok_or("spike-verify-range requires <bundle-dir>")?;
            let capture = args
                .next()
                .ok_or("spike-verify-range requires <captured-spk.bin>")?;
            let first_id = parse_arg::<u64>(args.next(), "first-input-id")?;
            let end_id = parse_arg::<u64>(args.next(), "end-input-id-exclusive")?;
            let data_ticks = parse_arg::<usize>(args.next(), "data-ticks")?;
            if args.next().is_some() {
                return Err("spike-verify-range received too many arguments".into());
            }
            if first_id >= end_id {
                return Err("input ID range must be non-empty".into());
            }
            let bundle = Bundle::load(root)?;
            let captured = fs::read(capture)?;
            let captured_message = Message::parse(&captured)?;
            let request_id = captured_message
                .request_id()
                .ok_or("captured SPK has no request ID")?;
            let one_tick = (first_id..end_id).collect::<Vec<_>>();
            let generated =
                bundle.generate_spike_message(&vec![one_tick; data_ticks], request_id)?;
            if generated != captured {
                let offset = generated
                    .iter()
                    .zip(&captured)
                    .position(|(left, right)| left != right)
                    .unwrap_or(generated.len().min(captured.len()));
                return Err(format!(
                    "generated SPK differs at byte {offset}: generated={} captured={}",
                    generated.len(),
                    captured.len()
                )
                .into());
            }
            println!(
                "bundle={} ids={}..{} data_ticks={} bytes={} spike_fixture=exact",
                bundle.manifest.name,
                first_id,
                end_id,
                data_ticks,
                generated.len()
            );
        }
        Some("run-repeat") => {
            let root = args.next().ok_or("run-repeat requires <bundle-dir>")?;
            let node = args.next().ok_or("run-repeat requires <node-endpoint>")?;
            let reply = args.next().ok_or("run-repeat requires <reply-bind>")?;
            let manage = args.next().ok_or("run-repeat requires <manage-bind>")?;
            let input_id = parse_arg::<u64>(args.next(), "input-id")?;
            let repeat_ticks = parse_arg::<usize>(args.next(), "data-ticks")?;
            if args.next().is_some() {
                return Err("run-repeat received too many arguments".into());
            }
            let bundle = Bundle::load(root)?;
            let expected = bundle.manifest.tick_count - bundle.manifest.drain_ticks;
            if repeat_ticks != expected {
                return Err(
                    format!("bundle requires {expected} data ticks, got {repeat_ticks}").into(),
                );
            }
            let total_ticks = bundle.manifest.tick_count;
            let client = NodeClient::connect(&node, &reply, Some(&manage), 120_000)?;
            let mut runtime = ClusterRuntime::new(bundle, client);
            runtime.deploy()?;
            runtime.reset_cores()?;
            runtime.write_initial_state()?;
            let mut ticks = vec![vec![input_id]; repeat_ticks];
            ticks.resize(total_ticks, Vec::new());
            let result = runtime.infer(&ticks);
            match result {
                Ok(result) => {
                    print_reply("spike", &result.spike_reply)?;
                    println!("output_ticks={:?}", result.output_ticks);
                    if let Some(read_reply) = &result.read_reply {
                        print_reply("read", read_reply)?;
                    }
                    runtime.release()?;
                }
                Err(error) => return Err(error),
            }
        }
        Some("rpc-serve") => {
            let rpc_bind = args.next().ok_or("rpc-serve requires <rpc-bind>")?;
            let root = args.next().ok_or("rpc-serve requires <bundle-dir>")?;
            let model_path = args.next().ok_or("rpc-serve requires <model-path-alias>")?;
            let node = args.next().ok_or("rpc-serve requires <node-endpoint>")?;
            let reply = args.next().ok_or("rpc-serve requires <reply-bind>")?;
            let manage = args.next().ok_or("rpc-serve requires <manage-bind>")?;
            if args.next().is_some() {
                return Err("rpc-serve received too many arguments".into());
            }
            let bundle = Bundle::load(root)?;
            let mut service = SingleBoardTaskService::spawn(
                bundle,
                SingleBoardConfig::new(&model_path),
                move || NodeClient::connect(&node, &reply, Some(&manage), 120_000),
            )?;
            println!(
                "rpc={} model={} task={} mode=single-board-static-bundle",
                rpc_bind,
                model_path,
                service.task_id()
            );
            rpc::serve(&mut service, &rpc_bind)?;
        }
        Some("app-rpc-serve") => {
            let rpc_bind = args.next().ok_or("app-rpc-serve requires <rpc-bind>")?;
            let app_config_path = args
                .next()
                .ok_or("app-rpc-serve requires <app-config.json>")?;
            if args.next().is_some() {
                return Err("app-rpc-serve received too many arguments".into());
            }
            let config = AppServiceConfig::load(&app_config_path)?;
            let apps = AppManager::open(config)?;
            let mut service = AppControlService::new(UnsupportedTaskService, apps);
            println!(
                "rpc={} app_config={} mode=single-board-app-control-only",
                rpc_bind, app_config_path
            );
            rpc::serve(&mut service, &rpc_bind)?;
        }
        Some("rpc-serve-registry") => {
            let rpc_bind = args
                .next()
                .ok_or("rpc-serve-registry requires <rpc-bind>")?;
            let registry_path = args
                .next()
                .ok_or("rpc-serve-registry requires <registry.json>")?;
            let node = args
                .next()
                .ok_or("rpc-serve-registry requires <node-endpoint>")?;
            let reply = args
                .next()
                .ok_or("rpc-serve-registry requires <reply-bind>")?;
            let manage = args
                .next()
                .ok_or("rpc-serve-registry requires <manage-bind>")?;
            if args.next().is_some() {
                return Err("rpc-serve-registry received too many arguments".into());
            }
            let registry = BundleRegistry::load(&registry_path)?;
            let registered_models = registry.len();
            let registered_tasks = registry.task_ids().collect::<Vec<_>>();
            let mut service = SingleBoardTaskService::spawn_registry(registry, move || {
                NodeClient::connect(&node, &reply, Some(&manage), 120_000)
            })?;
            println!(
                "rpc={} registry={} models={} tasks={:?} mode=single-board-multi-task",
                rpc_bind, registry_path, registered_models, registered_tasks
            );
            rpc::serve(&mut service, &rpc_bind)?;
        }
        Some("rpc-serve-registry-managed") => {
            let rpc_bind = args
                .next()
                .ok_or("rpc-serve-registry-managed requires <rpc-bind>")?;
            let registry_path = args
                .next()
                .ok_or("rpc-serve-registry-managed requires <registry.json>")?;
            let journal_path = args
                .next()
                .ok_or("rpc-serve-registry-managed requires <task-journal.json>")?;
            let node = args
                .next()
                .ok_or("rpc-serve-registry-managed requires <node-endpoint>")?;
            let reply = args
                .next()
                .ok_or("rpc-serve-registry-managed requires <reply-bind>")?;
            let manage = args
                .next()
                .ok_or("rpc-serve-registry-managed requires <manage-bind>")?;
            let recovery_policy = parse_journal_recovery_policy(args.next())?;
            if args.next().is_some() {
                return Err("rpc-serve-registry-managed received too many arguments".into());
            }
            let registry = BundleRegistry::load(&registry_path)?;
            let registered_models = registry.len();
            let registered_tasks = registry.task_ids().collect::<Vec<_>>();
            let mut service = SingleBoardTaskService::spawn_registry_managed(
                registry,
                &journal_path,
                recovery_policy,
                move || NodeClient::connect(&node, &reply, Some(&manage), 120_000),
            )?;
            println!(
                "rpc={} registry={} models={} tasks={:?} journal={} recovery={} mode=single-board-managed-multi-task",
                rpc_bind,
                registry_path,
                registered_models,
                registered_tasks,
                journal_path,
                recovery_policy.as_str(),
            );
            rpc::serve(&mut service, &rpc_bind)?;
        }
        Some("rpc-serve-catalog-managed") => {
            let rpc_bind = args
                .next()
                .ok_or("rpc-serve-catalog-managed requires <rpc-bind>")?;
            let catalog_root = args
                .next()
                .ok_or("rpc-serve-catalog-managed requires <catalog-dir>")?;
            let journal_path = args
                .next()
                .ok_or("rpc-serve-catalog-managed requires <task-journal.json>")?;
            let node = args
                .next()
                .ok_or("rpc-serve-catalog-managed requires <node-endpoint>")?;
            let reply = args
                .next()
                .ok_or("rpc-serve-catalog-managed requires <reply-bind>")?;
            let manage = args
                .next()
                .ok_or("rpc-serve-catalog-managed requires <manage-bind>")?;
            let recovery_policy = parse_journal_recovery_policy(args.next())?;
            if args.next().is_some() {
                return Err("rpc-serve-catalog-managed received too many arguments".into());
            }
            let mut service = SingleBoardTaskService::spawn_versioned_registry_managed(
                &catalog_root,
                &journal_path,
                recovery_policy,
                move || NodeClient::connect(&node, &reply, Some(&manage), 120_000),
            )?;
            let status = service.registry_catalog_status()?;
            println!(
                "rpc={} catalog={} active={} models={} journal={} recovery={} mode=single-board-versioned-registry",
                rpc_bind,
                catalog_root,
                status["active_version"].as_str().unwrap_or("<unknown>"),
                service.registered_model_count(),
                journal_path,
                recovery_policy.as_str(),
            );
            rpc::serve(&mut service, &rpc_bind)?;
        }
        Some("rpc-serve-recipes") => {
            let rpc_bind = args.next().ok_or("rpc-serve-recipes requires <rpc-bind>")?;
            let recipes_path = args
                .next()
                .ok_or("rpc-serve-recipes requires <recipes.json>")?;
            let cache_root = args
                .next()
                .ok_or("rpc-serve-recipes requires <cache-dir>")?;
            let node = args
                .next()
                .ok_or("rpc-serve-recipes requires <node-endpoint>")?;
            let reply = args
                .next()
                .ok_or("rpc-serve-recipes requires <reply-bind>")?;
            let manage = args
                .next()
                .ok_or("rpc-serve-recipes requires <manage-bind>")?;
            let recovery_policy = parse_journal_recovery_policy(args.next())?;
            let cache_policy = parse_dynamic_cache_policy(args.next(), args.next(), args.next())?;
            let recipes = RecipeRegistry::load(&recipes_path)?;
            let registered_models = recipes.len();
            let journal_path = default_task_journal_path(&cache_root);
            let mut service = SingleBoardTaskService::spawn_recipes_managed_with_cache_policy(
                recipes,
                &cache_root,
                recovery_policy,
                cache_policy,
                move || NodeClient::connect(&node, &reply, Some(&manage), 120_000),
            )?;
            println!(
                "rpc={} recipes={} models={} cache={} journal={} recovery={} cache_max_bytes={} cache_low_watermark_bytes={} mode=single-board-dynamic-placement",
                rpc_bind,
                recipes_path,
                registered_models,
                cache_root,
                journal_path.display(),
                recovery_policy.as_str(),
                cache_policy
                    .max_bytes()
                    .map_or_else(|| "unbounded".to_string(), |value| value.to_string()),
                cache_policy
                    .low_watermark_bytes()
                    .map_or_else(|| "unbounded".to_string(), |value| value.to_string()),
            );
            rpc::serve(&mut service, &rpc_bind)?;
        }
        Some("rpc-serve-recipes-apps") => {
            let rpc_bind = args
                .next()
                .ok_or("rpc-serve-recipes-apps requires <rpc-bind>")?;
            let recipes_path = args
                .next()
                .ok_or("rpc-serve-recipes-apps requires <recipes.json>")?;
            let cache_root = args
                .next()
                .ok_or("rpc-serve-recipes-apps requires <cache-dir>")?;
            let app_config_path = args
                .next()
                .ok_or("rpc-serve-recipes-apps requires <app-config.json>")?;
            let node = args
                .next()
                .ok_or("rpc-serve-recipes-apps requires <node-endpoint>")?;
            let reply = args
                .next()
                .ok_or("rpc-serve-recipes-apps requires <reply-bind>")?;
            let manage = args
                .next()
                .ok_or("rpc-serve-recipes-apps requires <manage-bind>")?;
            let recovery_policy = parse_journal_recovery_policy(args.next())?;
            let cache_policy = parse_dynamic_cache_policy(args.next(), args.next(), args.next())?;
            let recipes = RecipeRegistry::load(&recipes_path)?;
            let registered_models = recipes.len();
            let journal_path = default_task_journal_path(&cache_root);
            let tasks = SingleBoardTaskService::spawn_recipes_managed_with_cache_policy(
                recipes,
                &cache_root,
                recovery_policy,
                cache_policy,
                move || NodeClient::connect(&node, &reply, Some(&manage), 120_000),
            )?;
            let apps = AppManager::open(AppServiceConfig::load(&app_config_path)?)?;
            let mut service = AppControlService::new(tasks, apps);
            println!(
                "rpc={} recipes={} models={} cache={} journal={} apps={} recovery={} cache_max_bytes={} cache_low_watermark_bytes={} mode=single-board-cluster-replacement",
                rpc_bind,
                recipes_path,
                registered_models,
                cache_root,
                journal_path.display(),
                app_config_path,
                recovery_policy.as_str(),
                cache_policy
                    .max_bytes()
                    .map_or_else(|| "unbounded".to_string(), |value| value.to_string()),
                cache_policy
                    .low_watermark_bytes()
                    .map_or_else(|| "unbounded".to_string(), |value| value.to_string()),
            );
            rpc::serve(&mut service, &rpc_bind)?;
        }
        Some("deployment-preflight") => {
            let recipes_path = args
                .next()
                .ok_or("deployment-preflight requires <recipes.json>")?;
            let cache_root = args
                .next()
                .ok_or("deployment-preflight requires <cache-dir>")?;
            let app_config_path = args
                .next()
                .ok_or("deployment-preflight requires <app-config.json>")?;
            let rpc_bind = args
                .next()
                .ok_or("deployment-preflight requires <rpc-bind>")?;
            let node_endpoint = args
                .next()
                .ok_or("deployment-preflight requires <node-endpoint>")?;
            let reply_bind = args
                .next()
                .ok_or("deployment-preflight requires <reply-bind>")?;
            let manage_bind = args
                .next()
                .ok_or("deployment-preflight requires <manage-bind>")?;
            if args.next().is_some() {
                return Err("deployment-preflight received too many arguments".into());
            }
            let recipes = RecipeRegistry::load(&recipes_path)?;
            let app_config = AppServiceConfig::load(&app_config_path)?;
            validate_deployment_endpoints(&rpc_bind, &node_endpoint, &reply_bind, &manage_bind)?;
            let cache_root = absolute_path(Path::new(&cache_root))?;
            let app_state_root = absolute_path(&app_config.state_root)?;
            if cache_root == app_state_root
                || cache_root.starts_with(&app_state_root)
                || app_state_root.starts_with(&cache_root)
            {
                return Err("recipe cache and app state roots must not overlap".into());
            }
            let admitted_batch = configured_max_inference_batch();
            if admitted_batch != 1 {
                return Err(format!(
                    "production deployment requires serial inference admission, got {admitted_batch}"
                )
                .into());
            }
            println!(
                "preflight=pass models={} serial_models={} tickdomain_lockstep_models={} board={} rpc={} node={} reply={} manage={} inference_batch=1 recovery=refuse cache={} app_state={}",
                recipes.len(),
                recipes.serial_model_count(),
                recipes.tickdomain_lockstep_model_count(),
                recipes.board_id(),
                rpc_bind,
                node_endpoint,
                reply_bind,
                manage_bind,
                cache_root.display(),
                app_state_root.display(),
            );
            for admission in recipes.execution_admission_report() {
                println!(
                    "model={} requested={} effective={} profile={} reason={}",
                    admission.model,
                    admission.requested_mode.as_str(),
                    admission.effective_mode.as_str(),
                    admission.profile_id.as_deref().unwrap_or("none"),
                    admission.reason.as_str(),
                );
            }
        }
        _ => print_usage(),
    }
    Ok(())
}

fn absolute_path(path: &Path) -> Result<PathBuf> {
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        Ok(env::current_dir()?.join(path))
    }
}

fn write_json_checkpoint(path: &Path, value: &serde_json::Value) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let temporary = path.with_extension("json.tmp");
    fs::write(&temporary, serde_json::to_vec_pretty(value)?)?;
    fs::rename(temporary, path)?;
    Ok(())
}

fn validate_deployment_endpoints(
    rpc_bind: &str,
    node_endpoint: &str,
    reply_bind: &str,
    manage_bind: &str,
) -> Result<()> {
    let endpoints = [rpc_bind, node_endpoint, reply_bind, manage_bind];
    if endpoints
        .iter()
        .any(|endpoint| !(endpoint.starts_with("tcp://") || endpoint.starts_with("ipc://")))
    {
        return Err("deployment endpoints must use tcp:// or ipc://".into());
    }
    for left in 0..endpoints.len() {
        for right in (left + 1)..endpoints.len() {
            if endpoints[left] == endpoints[right] {
                return Err(
                    format!("deployment endpoints must be distinct: {}", endpoints[left]).into(),
                );
            }
        }
    }
    Ok(())
}

fn fetch_rust_node_status(
    node_endpoint: &str,
    reply_bind: &str,
    board_node_id: u32,
) -> Result<RustNodeStatusBody> {
    let mut client = NodeClient::connect(node_endpoint, reply_bind, None, 5_000)?;
    let request = encode_message(CmdType::RustNodeStatus, &[0], 0, board_node_id, &[]);
    let reply_wire = client
        .transact(&request)?
        .ok_or("Rust Node status request did not receive a reply")?;
    let reply_message = Message::parse(&reply_wire)?;
    let Payload::RustNodeStatus(status) = reply_message.payload()? else {
        return Err("Rust Node status reply has an unexpected body".into());
    };
    Ok(status)
}

fn parse_arg<T>(value: Option<String>, name: &str) -> Result<T>
where
    T: std::str::FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    Ok(value
        .ok_or_else(|| format!("missing <{name}>"))?
        .parse::<T>()?)
}

fn parse_optional_u64(value: Option<String>, name: &str) -> Result<Option<u64>> {
    let value = value.ok_or_else(|| format!("missing <{name}>"))?;
    if matches!(value.as_str(), "none" | "-") {
        Ok(None)
    } else {
        Ok(Some(value.parse()?))
    }
}

fn parse_input_edge(value: Option<String>) -> Result<InputEdge> {
    match value.as_deref() {
        None | Some("top") => Ok(InputEdge::Top),
        Some("right") => Ok(InputEdge::Right),
        Some("bottom") => Ok(InputEdge::Bottom),
        Some("left") => Ok(InputEdge::Left),
        Some(other) => Err(format!(
            "invalid input edge {other:?}; expected top, right, bottom, or left"
        )
        .into()),
    }
}

fn parse_journal_recovery_policy(value: Option<String>) -> Result<JournalRecoveryPolicy> {
    match value.as_deref() {
        None | Some("refuse") => Ok(JournalRecoveryPolicy::Refuse),
        Some("reset") => Ok(JournalRecoveryPolicy::Reset),
        Some(other) => Err(format!(
            "invalid journal recovery policy {other:?}; expected refuse or reset"
        )
        .into()),
    }
}

fn parse_dynamic_cache_policy(
    max_bytes: Option<String>,
    low_watermark_bytes: Option<String>,
    extra: Option<String>,
) -> Result<DynamicCachePolicy> {
    if extra.is_some() {
        return Err("rpc-serve-recipes received too many arguments".into());
    }
    let Some(max_bytes) = max_bytes else {
        if low_watermark_bytes.is_some() {
            return Err("dynamic cache low watermark requires a max byte limit".into());
        }
        return Ok(DynamicCachePolicy::default());
    };
    if matches!(max_bytes.as_str(), "unbounded" | "none" | "-") {
        if low_watermark_bytes.is_some() {
            return Err("unbounded dynamic cache cannot have a low watermark".into());
        }
        return Ok(DynamicCachePolicy::default());
    }
    let max_bytes = max_bytes.parse::<u64>()?;
    let low_watermark_bytes = low_watermark_bytes
        .map(|value| value.parse::<u64>())
        .transpose()?;
    DynamicCachePolicy::bounded(max_bytes, low_watermark_bytes)
}

fn parse_catalog_activation(value: Option<String>) -> Result<bool> {
    match value.as_deref() {
        None | Some("inactive") => Ok(false),
        Some("activate") => Ok(true),
        Some(other) => Err(format!(
            "invalid registry catalog publish mode {other:?}; expected activate or inactive"
        )
        .into()),
    }
}

fn print_registry_catalog_rpc(
    endpoint: &str,
    api_name: &str,
    args: serde_json::Value,
) -> Result<()> {
    let context = Context::new()?;
    let socket = context.socket(ZMQ_REQ)?;
    socket.set_receive_timeout_ms(120_000)?;
    socket.connect(endpoint)?;
    let request = RpcFrame {
        header: serde_json::json!({
            "api_name": api_name,
            "args": args,
            "is_return": 0,
            "point_body": 0,
            "message_id": 0,
            "call_id": 0,
            "bytes_info": {"total_len": 0, "description": "", "reserve": 0},
            "bytes_lens": [],
        }),
        body: Vec::new(),
    };
    socket.send(&request.encode()?)?;
    let reply = RpcFrame::decode(&socket.recv()?)?;
    let reply_args = reply
        .header
        .get("args")
        .cloned()
        .ok_or("registry catalog RPC response has no args")?;
    println!("{}", serde_json::to_string_pretty(&reply_args)?);
    if reply_args.get("status").and_then(serde_json::Value::as_u64) != Some(0) {
        let detail = reply_args
            .get("error_info")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("registry catalog RPC failed");
        return Err(detail.to_string().into());
    }
    Ok(())
}

fn print_bundle(bundle: &Bundle) -> Result<()> {
    let deployment_identity = bundle.deployment_identity()?;
    println!(
        "bundle={} task={} board_node={} region=({},{})->({},{}) inputs={} outputs={}/{} complete={} ticks={}+{} port={} deploy_parts={} deployment_sha256={}",
        bundle.manifest.name,
        bundle.manifest.task_id,
        bundle.manifest.board_node_id,
        bundle.manifest.region_min[0],
        bundle.manifest.region_min[1],
        bundle.manifest.region_max[0],
        bundle.manifest.region_max[1],
        bundle.input_map.len(),
        bundle.output_map.len(),
        bundle.output_map.declared_output_ids,
        bundle.output_map.complete,
        bundle.manifest.tick_count - bundle.manifest.drain_ticks,
        bundle.manifest.drain_ticks,
        bundle.manifest.input_dma_port,
        deployment_identity.deploy_commands,
        deployment_identity.sha256,
    );
    Ok(())
}

fn print_reply(label: &str, wire: &[u8]) -> Result<()> {
    let message = Message::parse(wire)?;
    let shape = match message.payload()? {
        Payload::Common(common) => common
            .units
            .iter()
            .map(|unit| format!("p{}:{}flits", unit.dma_port, unit.flits.len()))
            .collect::<Vec<_>>()
            .join(","),
        _ => "non-common".to_string(),
    };
    println!(
        "{label}_reply bytes={} request=0x{:016x} error={} shape={shape}",
        wire.len(),
        message.request_id().unwrap_or_default(),
        message.header.error_code
    );
    Ok(())
}

fn verify_exact_wire(label: &str, generated: &[u8], captured: &[u8]) -> Result<()> {
    if generated == captured {
        return Ok(());
    }
    let offset = generated
        .iter()
        .zip(captured)
        .position(|(left, right)| left != right)
        .unwrap_or(generated.len().min(captured.len()));
    Err(format!(
        "{label} differs at byte {offset}: generated={} captured={}",
        generated.len(),
        captured.len()
    )
    .into())
}

fn print_usage() {
    println!(
        "darwin-cluster-lab wire-diff <official-capture-dir> <rust-records-dir> <report.json>"
    );
    println!("darwin-cluster-lab dpk-corpus-scan <search-root> <report.json> [work-dir]");
    println!("darwin-cluster-lab global-map-inspect <global-map.json>");
    println!("darwin-cluster-lab bundle-build-dpk <model-config-dir> <output-dir> <name> <task-id> <board-node-id> <offset-x> <offset-y> <input-source-coordinate> <dma-port> <tick-count> <drain-ticks> <control-input-id|none> <verification-input-id> <tick-len-ms> <sync-ip> <sync-port> <sync-board-id> <sync-node-id> [top|right|bottom|left]");
    println!("darwin-cluster-lab bundle-import <capture-dir> <model-config-dir> <output-dir> <name> <offset-x> <offset-y> <top-source-y> <control-input-id> <verification-input-id>");
    println!("darwin-cluster-lab bundle-inspect <bundle-dir>");
    println!("darwin-cluster-lab bundle-verify <bundle-dir>");
    println!("darwin-cluster-lab deployment-config-digest <config-dir>");
    println!("darwin-cluster-lab tickdomain-materialize <output-dir> <owner-task-id> <tick-len-ms> <bundle-dir>...");
    println!("darwin-cluster-lab tickdomain-run <checkpoint.json> <owner-task-id> <tick-len-ms> <node-endpoint> <reply-bind> <manage-bind> <bundle-dir>...");
    println!("darwin-cluster-lab registry-install <install-manifest.json> <output-dir>");
    println!("darwin-cluster-lab registry-catalog-create <catalog-dir> <version> <candidate-dir>");
    println!("darwin-cluster-lab registry-catalog-inspect <catalog-dir>");
    println!("darwin-cluster-lab registry-catalog-status <rpc-endpoint>");
    println!("darwin-cluster-lab registry-catalog-publish <rpc-endpoint> <version> <candidate-dir> [activate|inactive]");
    println!("darwin-cluster-lab registry-catalog-activate <rpc-endpoint> <version>");
    println!("darwin-cluster-lab registry-catalog-uninstall <rpc-endpoint> <version>");
    println!("darwin-cluster-lab recipe-cache-gc <cache-dir>");
    println!("darwin-cluster-lab recipe-cache-prune <cache-dir>");
    println!("darwin-cluster-lab recipe-cache-status <cache-dir>");
    println!("darwin-cluster-lab recipe-cache-trim <cache-dir> <max-bytes> [low-watermark-bytes]");
    println!("darwin-cluster-lab task-journal-inspect <task-journal.json>");
    println!("darwin-cluster-lab node-status <node-endpoint> <reply-bind> <board-node-id>");
    println!("darwin-cluster-lab node-journal-reconcile <task-journal.json> <node-endpoint> <reply-bind> <board-node-id>");
    println!("darwin-cluster-lab deploy-write-runs <deploy-message.bin>");
    println!("darwin-cluster-lab deploy-write-segments <deploy-message.bin> <run-index>");
    println!("darwin-cluster-lab spike-reply-summary <node-reply.bin> <ticks>");
    println!("darwin-cluster-lab spike-reply-decode <bundle-dir> <node-reply.bin> <ticks>");
    println!(
        "darwin-cluster-lab deploy-compare-core <hardware-*.bin> <deploy-message.bin> <run-index>"
    );
    println!("darwin-cluster-lab deploy-verify-model-data <model-config-dir> <bundle-dir>");
    println!("darwin-cluster-lab deploy-verify-model-message <model-config-dir> <bundle-dir> <sync-ip> <sync-port> <sync-board-id> <sync-node-id>");
    println!(
        "darwin-cluster-lab lifecycle-verify-model <model-config-dir> <bundle-dir> <tick-len-ms>"
    );
    println!("darwin-cluster-lab spike-verify-range <bundle-dir> <captured-spk.bin> <first-input-id> <end-input-id-exclusive> <data-ticks>");
    println!("darwin-cluster-lab run-repeat <bundle-dir> <node-endpoint> <reply-bind> <manage-bind> <input-id> <data-ticks>");
    println!("darwin-cluster-lab rpc-serve <rpc-bind> <bundle-dir> <model-path-alias> <node-endpoint> <reply-bind> <manage-bind>");
    println!("darwin-cluster-lab app-rpc-serve <rpc-bind> <app-config.json>");
    println!("darwin-cluster-lab rpc-serve-registry <rpc-bind> <registry.json> <node-endpoint> <reply-bind> <manage-bind>");
    println!("darwin-cluster-lab rpc-serve-registry-managed <rpc-bind> <registry.json> <task-journal.json> <node-endpoint> <reply-bind> <manage-bind> [refuse|reset]");
    println!("darwin-cluster-lab rpc-serve-catalog-managed <rpc-bind> <catalog-dir> <task-journal.json> <node-endpoint> <reply-bind> <manage-bind> [refuse|reset]");
    println!("darwin-cluster-lab rpc-serve-recipes <rpc-bind> <recipes.json> <cache-dir> <node-endpoint> <reply-bind> <manage-bind> [refuse|reset] [max-cache-bytes|unbounded] [low-watermark-bytes]");
    println!("darwin-cluster-lab rpc-serve-recipes-apps <rpc-bind> <recipes.json> <cache-dir> <app-config.json> <node-endpoint> <reply-bind> <manage-bind> [refuse|reset] [max-cache-bytes|unbounded] [low-watermark-bytes]");
    println!("darwin-cluster-lab deployment-preflight <recipes.json> <cache-dir> <app-config.json> <rpc-bind> <node-endpoint> <reply-bind> <manage-bind>");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_edge_cli_defaults_to_top_and_accepts_all_edges() {
        assert_eq!(parse_input_edge(None).unwrap(), InputEdge::Top);
        assert_eq!(
            parse_input_edge(Some("top".to_string())).unwrap(),
            InputEdge::Top
        );
        assert_eq!(
            parse_input_edge(Some("right".to_string())).unwrap(),
            InputEdge::Right
        );
        assert_eq!(
            parse_input_edge(Some("bottom".to_string())).unwrap(),
            InputEdge::Bottom
        );
        assert_eq!(
            parse_input_edge(Some("left".to_string())).unwrap(),
            InputEdge::Left
        );
        assert!(parse_input_edge(Some("diagonal".to_string())).is_err());
    }

    #[test]
    fn dynamic_cache_cli_policy_defaults_to_unbounded() {
        let policy = parse_dynamic_cache_policy(None, None, None).unwrap();
        assert_eq!(policy.max_bytes(), None);
        assert_eq!(policy.low_watermark_bytes(), None);
        assert!(parse_dynamic_cache_policy(
            Some("unbounded".to_string()),
            Some("1".to_string()),
            None,
        )
        .is_err());
    }

    #[test]
    fn deployment_endpoints_must_be_distinct_and_supported() {
        assert!(validate_deployment_endpoints(
            "tcp://127.0.0.1:18089",
            "tcp://172.31.111.35:9217",
            "tcp://0.0.0.0:49227",
            "tcp://0.0.0.0:49228",
        )
        .is_ok());
        assert!(validate_deployment_endpoints(
            "tcp://127.0.0.1:18089",
            "tcp://172.31.111.35:9217",
            "tcp://0.0.0.0:49227",
            "tcp://0.0.0.0:49227",
        )
        .is_err());
        assert!(validate_deployment_endpoints(
            "http://127.0.0.1:18089",
            "tcp://172.31.111.35:9217",
            "tcp://0.0.0.0:49227",
            "tcp://0.0.0.0:49228",
        )
        .is_err());
    }

    #[test]
    fn dynamic_cache_cli_policy_parses_bounded_watermarks() {
        let policy = parse_dynamic_cache_policy(
            Some("20000000".to_string()),
            Some("8000000".to_string()),
            None,
        )
        .unwrap();
        assert_eq!(policy.max_bytes(), Some(20_000_000));
        assert_eq!(policy.low_watermark_bytes(), Some(8_000_000));
    }

    #[test]
    fn dynamic_cache_cli_policy_rejects_invalid_or_extra_arguments() {
        assert!(
            parse_dynamic_cache_policy(Some("10".to_string()), Some("11".to_string()), None,)
                .is_err()
        );
        assert!(parse_dynamic_cache_policy(
            Some("10".to_string()),
            None,
            Some("extra".to_string()),
        )
        .is_err());
    }
}
