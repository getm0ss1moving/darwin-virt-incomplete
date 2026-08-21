use std::env;
use std::error::Error;
use std::fs;
#[cfg(feature = "zmq")]
use std::path::{Path, PathBuf};
#[cfg(feature = "zmq")]
use std::thread;
#[cfg(feature = "zmq")]
use std::time::Duration;

use darwin_node::deployment_identity::deployment_digest_hex;
use darwin_node::dma::{DmaOutput, MockDma};
use darwin_node::dpk_config::parse_hardware_config;
use darwin_node::node_log::parse_node_log;
use darwin_node::protocol::{
    encode_message, CmdType, CommonBody, DeployBody, DmaUnit, Message, Payload, SpikeBody,
};
use darwin_node::runtime::NodeRuntime;
use darwin_node::telemetry::{decode_fired_spike_identity, decode_task_schedule_identity};

fn main() {
    if let Err(error) = run() {
        eprintln!("error: {error}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let mut args = env::args().skip(1);
    match args.next().as_deref() {
        Some("inspect-message") => {
            let path = args.next().ok_or("inspect-message requires a file")?;
            inspect_message(&fs::read(path)?)?;
        }
        Some("inspect-log") | Some("replay-log") => {
            let path = args.next().ok_or("inspect-log requires a file")?;
            inspect_log(&fs::read_to_string(path)?);
        }
        Some("inspect-hardware-config") => {
            let paths = args.collect::<Vec<_>>();
            if paths.is_empty() {
                return Err("inspect-hardware-config requires at least one file".into());
            }
            for path in paths {
                inspect_hardware_config(&path, &fs::read(&path)?)?;
            }
        }
        Some("inspect-hardware-config-blocks") => {
            let path = args
                .next()
                .ok_or("inspect-hardware-config-blocks requires one file")?;
            if args.next().is_some() {
                return Err("inspect-hardware-config-blocks received too many files".into());
            }
            inspect_hardware_config_blocks(&path, &fs::read(&path)?)?;
        }
        Some("mock-demo") => mock_demo()?,
        #[cfg(feature = "zmq")]
        Some("record-proxy") => {
            let listen = args
                .next()
                .ok_or("record-proxy requires a listen endpoint")?;
            let forward = args
                .next()
                .ok_or("record-proxy requires a forward endpoint")?;
            let output = args
                .next()
                .ok_or("record-proxy requires an output directory")?;
            let patch = match args.next() {
                Some(offset) => {
                    let from = args
                        .next()
                        .ok_or("record-proxy patch requires <from-u16>")?;
                    let to = args.next().ok_or("record-proxy patch requires <to-u16>")?;
                    Some(darwin_node::wire_record::PatchU16 {
                        offset: offset.parse()?,
                        from: from.parse()?,
                        to: to.parse()?,
                    })
                }
                None => None,
            };
            darwin_node::wire_record::run_proxy(&listen, &forward, Path::new(&output), patch)?;
        }
        #[cfg(feature = "zmq")]
        Some("send-message") => {
            let endpoint = args
                .next()
                .ok_or("send-message requires a destination endpoint")?;
            let paths = args.collect::<Vec<_>>();
            if paths.is_empty() {
                return Err("send-message requires at least one wire file".into());
            }
            let messages = paths.iter().map(fs::read).collect::<Result<Vec<_>, _>>()?;
            darwin_node::wire_record::send_messages(&endpoint, &messages)?;
        }
        #[cfg(feature = "zmq")]
        Some("direct-run") => {
            let node_endpoint = args.next().ok_or("direct-run requires a Node endpoint")?;
            let reply_endpoint = args
                .next()
                .ok_or("direct-run requires a reply listen endpoint")?;
            let paths = args.collect::<Vec<_>>();
            if paths.is_empty() {
                return Err("direct-run requires at least one wire file".into());
            }
            direct_run(&node_endpoint, &reply_endpoint, &paths)?;
        }
        #[cfg(all(target_os = "linux", feature = "linux-dma", feature = "zmq"))]
        Some("serve") => {
            let mut config = darwin_node::service::ServiceConfig::darwin_defaults(None);
            if let Some(listen) = args.next() {
                config.receiver_port = listen
                    .rsplit(':')
                    .next()
                    .ok_or("serve listen endpoint has no port")?
                    .parse()?;
                config.listen_endpoint = listen;
            }
            if let Some(data) = args.next() {
                config.data_endpoint = data;
            }
            if let Some(manage) = args.next() {
                config.manage_endpoint = manage;
            }
            if let Some(record_dir) = args.next() {
                config.record_dir = Some(PathBuf::from(record_dir));
            }
            if args.next().is_some() {
                return Err("serve received too many arguments".into());
            }
            darwin_node::service::run_node_service(config)?;
        }
        #[cfg(feature = "zmq")]
        Some("serve-mock") => {
            let mut config = darwin_node::service::ServiceConfig::darwin_defaults(None);
            if let Some(listen) = args.next() {
                config.receiver_port = listen
                    .rsplit(':')
                    .next()
                    .ok_or("serve-mock listen endpoint has no port")?
                    .parse()?;
                config.listen_endpoint = listen;
            }
            if let Some(data) = args.next() {
                config.data_endpoint = data;
            }
            if let Some(manage) = args.next() {
                config.manage_endpoint = manage;
            }
            if let Some(record_dir) = args.next() {
                config.record_dir = Some(PathBuf::from(record_dir));
            }
            if args.next().is_some() {
                return Err("serve-mock received too many arguments".into());
            }
            darwin_node::service::run_mock_node_service(config)?;
        }
        _ => print_usage(),
    }
    Ok(())
}

fn print_usage() {
    println!("darwin-node-lab inspect-message <wire-message.bin>");
    println!("darwin-node-lab inspect-log <node.log>");
    println!("darwin-node-lab replay-log <node.log>");
    println!("darwin-node-lab inspect-hardware-config <hardware-*.bin> [...]");
    println!("darwin-node-lab inspect-hardware-config-blocks <hardware-*.bin>");
    println!("darwin-node-lab mock-demo");
    #[cfg(feature = "zmq")]
    println!(
        "darwin-node-lab record-proxy <listen> <forward> <output-dir> [<u16-offset> <from> <to>]"
    );
    #[cfg(feature = "zmq")]
    println!("darwin-node-lab send-message <endpoint> <wire-message.bin> [...]");
    #[cfg(feature = "zmq")]
    println!(
        "darwin-node-lab direct-run <node-endpoint> <reply-listen-endpoint> <wire-message.bin> [...]"
    );
    #[cfg(all(target_os = "linux", feature = "linux-dma", feature = "zmq"))]
    println!(
        "darwin-node-lab serve [listen-endpoint [data-endpoint [manage-endpoint [record-dir]]]]"
    );
    #[cfg(feature = "zmq")]
    println!(
        "darwin-node-lab serve-mock [listen-endpoint [data-endpoint [manage-endpoint [record-dir]]]]"
    );
}

fn inspect_hardware_config(path: &str, bytes: &[u8]) -> Result<(), Box<dyn Error>> {
    let config = parse_hardware_config(bytes)?;
    println!(
        "hardware_config file={} bytes={} blocks={} stored_payload={} expanded_config={} areas={:?}",
        path,
        bytes.len(),
        config.blocks.len(),
        config.stored_payload_bytes(),
        config.expanded_config_bytes(),
        config.blocks_by_storage_area()
    );
    Ok(())
}

fn inspect_hardware_config_blocks(path: &str, bytes: &[u8]) -> Result<(), Box<dyn Error>> {
    let config = parse_hardware_config(bytes)?;
    println!("hardware_config file={path} blocks={}", config.blocks.len());
    for (index, block) in config.blocks.iter().enumerate() {
        println!(
            "block={index} area={} id={} equal={} address={} config_length={} stored={}",
            block.storage_area,
            block.block_id,
            block.word_equal,
            block.address,
            block.config_length,
            block.data.len()
        );
    }
    Ok(())
}

#[cfg(feature = "zmq")]
fn direct_run(
    node_endpoint: &str,
    reply_endpoint: &str,
    paths: &[String],
) -> Result<(), Box<dyn Error>> {
    use darwin_node::reply::command_expects_reply;
    use darwin_node::zmq::{Context, ZMQ_PULL, ZMQ_PUSH};

    let requests = paths
        .iter()
        .map(|path| Ok((path, fs::read(path)?)))
        .collect::<Result<Vec<_>, std::io::Error>>()?;
    for (path, wire) in &requests {
        Message::parse(wire).map_err(|error| format!("invalid request {path}: {error}"))?;
    }

    let context = Context::new()?;
    let replies = context.socket(ZMQ_PULL)?;
    replies.set_receive_timeout_ms(10_000)?;
    replies.bind(reply_endpoint)?;
    let commands = context.socket(ZMQ_PUSH)?;
    commands.connect(node_endpoint)?;
    thread::sleep(Duration::from_millis(250));

    for (index, (path, wire)) in requests.iter().enumerate() {
        let request = Message::parse(wire)?;
        commands.send(wire)?;
        println!(
            "direct request={index} cmd={:?} id=0x{:x} task={:?} bytes={} file={path}",
            request.header.cmd_type,
            request.request_id().unwrap_or_default(),
            request.task_id(),
            wire.len()
        );

        if command_expects_reply(request.header.cmd_type) {
            let reply_wire = replies.recv()?;
            let reply = Message::parse(&reply_wire)?;
            validate_direct_reply(&request, &reply)?;
            println!(
                "direct reply={index} id=0x{:x} bytes={} error={}",
                reply.request_id().unwrap_or_default(),
                reply_wire.len(),
                reply.header.error_code
            );
        }
    }

    // SetTickLen and Destroy intentionally have no reply. Keep the established
    // PUSH connection alive long enough for the final no-reply command to drain.
    thread::sleep(Duration::from_millis(250));
    Ok(())
}

#[cfg(feature = "zmq")]
fn validate_direct_reply(request: &Message<'_>, reply: &Message<'_>) -> Result<(), Box<dyn Error>> {
    let expected_reply = match request.header.cmd_type {
        CmdType::NodeReset => CmdType::NodeReset,
        CmdType::Tensor => CmdType::Tensor,
        CmdType::RustNodeStatus => CmdType::RustNodeStatus,
        CmdType::RustDeployStream => CmdType::RustDeployStream,
        CmdType::RustCachedDeploy => CmdType::RustCachedDeploy,
        _ => CmdType::NodeReply,
    };
    if reply.header.cmd_type != expected_reply {
        return Err(format!(
            "expected {expected_reply:?}, got {:?}",
            reply.header.cmd_type
        )
        .into());
    }
    if reply.header.request_ids != request.header.request_ids {
        return Err("NodeReply request IDs do not match the direct request".into());
    }
    if reply.header.board_node_id != request.header.board_node_id {
        return Err("NodeReply board/node ID does not match the direct request".into());
    }
    if reply.header.error_code != 0 {
        return Err(format!("NodeReply error code {}", reply.header.error_code).into());
    }
    Ok(())
}

fn inspect_message(bytes: &[u8]) -> Result<(), Box<dyn Error>> {
    let message = Message::parse(bytes)?;
    println!(
        "cmd={:?} bytes={} total_length={} requests={} task={:?} error={} board_node={}",
        message.header.cmd_type,
        bytes.len(),
        message.header.total_length,
        message.header.request_ids.len(),
        message.task_id(),
        message.header.error_code,
        message.header.board_node_id
    );
    match message.payload()? {
        Payload::Common(body) => print_common("common", &body),
        Payload::Spike(body) => {
            println!("spike_ticks={}", body.ticks.len());
            for (tick, common) in body.ticks.iter().enumerate() {
                print_common(&format!("tick[{tick}]"), common);
            }
        }
        Payload::Deploy(body) => {
            print_common("enable", &body.task_enable_flits);
            print_common("disable", &body.task_disable_flits);
            print_common("deploy", &body.task_deploy_flits);
            println!("sync_targets={}", body.sync_targets.len());
        }
        Payload::Destroy { task_id } => println!("destroy_task={task_id}"),
        Payload::Heartbeat(body) => println!(
            "heartbeat board={} node={} receiver_port={} cores={}/{} dma_channels={}",
            body.board_id,
            body.node_id,
            body.receiver_port,
            body.remaining_cores,
            body.total_cores,
            body.io_channel_count
        ),
        Payload::TensorComputationGraphDeploy(body) => println!(
            "tensor_graph input_channel={} output_channel={} targets={}",
            body.input_channel,
            body.output_channel,
            body.targets.len()
        ),
        Payload::Tensor(body) => println!(
            "tensor_data_length={} parsed_words={}",
            body.data_length,
            body.data.len()
        ),
        Payload::NodeConfig(body) => println!(
            "node_config type={} ip=0x{:08x} port={} cluster={}",
            body.config_type, body.ip, body.port, body.cluster_id
        ),
        Payload::TaskSchedule(body) => {
            let identity = decode_task_schedule_identity(&message)?;
            println!(
                "task_schedule cluster={} board={} node={} time={} tasks={}",
                identity.cluster_id,
                identity.board_id,
                identity.node_id,
                body.scheduled_time,
                body.task_ids.len()
            );
        }
        Payload::FiredSpike(body) => {
            let identity = decode_fired_spike_identity(&message)?;
            println!(
                "fired_spike cluster={} board={} node={} type={} groups={}",
                identity.node.cluster_id,
                identity.node.board_id,
                identity.node.node_id,
                identity.spike_type,
                body.groups.len()
            );
        }
        Payload::RustNodeStatusRequest => println!("rust_node_status_request"),
        Payload::RustNodeStatus(body) => {
            println!(
                "rust_node_status version={} epoch={} recovery_required={} parity={} tasks={}",
                body.format_version,
                body.runtime_epoch,
                body.recovery_required(),
                body.current_time_parity,
                body.tasks.len()
            );
            for task in body.tasks {
                println!(
                    "task={} deploy_parts={} deployment_sha256={} parity={} sync_targets={} tick_ports={:?}",
                    task.task_id,
                    task.deploy_commands,
                    task.deployment_digest
                        .as_ref()
                        .map(deployment_digest_hex)
                        .as_deref()
                        .unwrap_or("unavailable"),
                    task.time_parity,
                    task.sync_target_count,
                    task.tick_length_flits
                );
            }
        }
        Payload::RustDeployStream(body) => println!(
            "rust_deploy_stream operation={:?} stream_id={}",
            body.operation(),
            body.stream_id()
        ),
        Payload::RustCachedDeploy(body) => {
            println!("rust_cached_deploy entries={}", body.entries.len())
        }
        Payload::NodeReset => println!("node_reset"),
        Payload::Raw(body) => println!("raw_body_bytes={}", body.len()),
    }
    Ok(())
}

fn print_common(name: &str, body: &CommonBody) {
    let detail = body
        .units
        .iter()
        .map(|unit| format!("p{}:{}flits", unit.dma_port, unit.flits.len()))
        .collect::<Vec<_>>()
        .join(",");
    println!(
        "{name}: bytes={} ports=[{detail}]",
        body.common_body_bytes_length
    );
}

fn inspect_log(text: &str) {
    let summary = parse_node_log(text);
    println!("commands={}", summary.commands.len());
    println!("command_counts={:?}", summary.command_counts());
    println!("dma_events={}", summary.dma_events.len());
    println!("dma_ports={:?}", summary.dma_ports());
    if let (Some(first), Some(last)) = (summary.commands.first(), summary.commands.last()) {
        println!(
            "command_window_ms={} first=0x{:x} last=0x{:x}",
            last.timestamp_ms.saturating_sub(first.timestamp_ms),
            first.request_id,
            last.request_id
        );
    }
}

fn mock_demo() -> Result<(), Box<dyn Error>> {
    let task_id = 26_u64;
    let deploy_request = (task_id << 50) | 0x0200_0000_0000;
    let spike_request = (task_id << 50) | 0x0000_0000_0b86;

    let deploy = DeployBody {
        task_enable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xe100_0001])]),
        task_disable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xd100_0001])]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xa000_0001, 0xa000_0002])]),
        sync_targets: vec![],
    };
    let deploy_wire = encode_message(CmdType::Deploy, &[deploy_request], 0, 0, &deploy.encode());

    let mut runtime = NodeRuntime::new(MockDma::default());
    runtime.execute(&Message::parse(&deploy_wire)?)?;

    let tick = CommonBody::new(vec![DmaUnit::new(2, vec![0xe000_03e7])]);
    let tick_wire = encode_message(CmdType::SetTickLen, &[spike_request], 0, 0, &tick.encode());
    runtime.execute(&Message::parse(&tick_wire)?)?;

    runtime.backend_mut().script_outputs(vec![]); // tick length
    runtime.backend_mut().script_outputs(vec![]); // enable
    runtime.backend_mut().script_outputs(vec![DmaOutput {
        port: 2,
        flits: vec![0x0000_0007],
    }]); // aggregated spike input
    runtime.backend_mut().script_outputs(vec![]); // disable

    let spike = SpikeBody::new(vec![
        CommonBody::new(vec![DmaUnit::new(2, vec![0x1000_0001])]),
        CommonBody::new(vec![DmaUnit::new(2, vec![0x1000_0002])]),
    ]);
    let spike_wire = encode_message(CmdType::Spk, &[spike_request], 0, 0, &spike.encode());
    let report = runtime.execute(&Message::parse(&spike_wire)?)?;

    println!(
        "mock deployment+inference complete: task={} deploy_commands={} dma_rounds={} output_flits={:?}",
        report.task_id.unwrap_or_default(),
        runtime.task(task_id as u32).unwrap().deploy_commands,
        runtime.backend().rounds.len(),
        report.outputs
    );
    Ok(())
}
