use std::fs;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use darwin_node::protocol::{encode_message, CmdType, CommonBody, DmaUnit, SpikeBody};

use crate::bundle::{
    Bundle, BundleCommands, BundleManifest, InputEdge, VerificationSample, BUNDLE_FORMAT_VERSION,
};
use crate::lifecycle::{node_reset_message, task_request_id};
use crate::runtime::tick_length_flit;

fn root() -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "darwin-controlled-bundle-{}-{nonce}",
        std::process::id()
    ))
}

fn common(command: CmdType, request_id: u64, flits: Vec<u32>) -> Vec<u8> {
    encode_message(
        command,
        &[request_id],
        0,
        0,
        &CommonBody::new(vec![DmaUnit::new(2, flits)]).encode(),
    )
}

pub fn controlled_bundle() -> Bundle {
    controlled_bundle_with_identity(1, 0, 2_684_362_754, 4097)
}

pub fn controlled_bundle_with_identity(
    task_id: u32,
    input_base: u64,
    output_header: u32,
    output_id: u64,
) -> Bundle {
    let root = root();
    fs::create_dir_all(root.join("commands/deploy")).unwrap();
    fs::create_dir_all(root.join("metadata")).unwrap();
    let control_input_id = input_base + 1024;
    fs::write(
        root.join("metadata/input-neuron.json"),
        format!(
            r#"{{"{}":[0,0,[[0,0,0]]],"{}":[0,0,[[0,0,1]]],"{control_input_id}":[0,0,[[12,0,0]]]}}"#,
            input_base,
            input_base + 1,
        ),
    )
    .unwrap();
    fs::write(
        root.join("metadata/output-lookup.json"),
        format!(
            r#"{{"format_version":1,"complete":true,"declared_output_ids":1,"entries":[{{"header":{output_header},"body":1073741824,"output_id":{output_id}}}]}}"#,
        ),
    )
    .unwrap();

    let commands = BundleCommands {
        node_reset: "commands/node-reset.bin".to_string(),
        deploy: vec![
            "commands/deploy/000.bin".to_string(),
            "commands/deploy/001.bin".to_string(),
        ],
        set_tick_len: "commands/set-tick-len.bin".to_string(),
        inference_reset: "commands/inference-reset.bin".to_string(),
        inference_write: "commands/inference-write.bin".to_string(),
        spike_template: "commands/spike-template.bin".to_string(),
        inference_read: Some("commands/inference-read.bin".to_string()),
        release_write: "commands/release-write.bin".to_string(),
        destroy: "commands/destroy.bin".to_string(),
    };
    let manifest = BundleManifest {
        format_version: BUNDLE_FORMAT_VERSION,
        name: "controlled-test-fixture".to_string(),
        task_id,
        board_node_id: 0,
        offset: [4, 1],
        region_min: [4, 1],
        region_max: [16, 9],
        input_edge: InputEdge::Top,
        input_source_coordinate: 0,
        input_dma_port: 2,
        tick_count: 10,
        drain_ticks: 2,
        control_input_id: Some(control_input_id),
        default_spike_type: 0,
        input_map: "metadata/input-neuron.json".to_string(),
        output_lookup: "metadata/output-lookup.json".to_string(),
        core_footprint: None,
        verification: VerificationSample {
            input_id: input_base,
            data_ticks: 8,
        },
        commands,
    };
    fs::write(
        root.join("bundle.json"),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();

    fs::write(root.join("commands/node-reset.bin"), node_reset_message(0)).unwrap();
    for (index, relative) in manifest.commands.deploy.iter().enumerate() {
        fs::write(
            root.join(relative),
            encode_message(
                CmdType::Deploy,
                &[task_request_id(task_id, u8::try_from(index + 1).unwrap(), 0).unwrap()],
                0,
                0,
                &[],
            ),
        )
        .unwrap();
    }
    fs::write(
        root.join("commands/set-tick-len.bin"),
        common(
            CmdType::SetTickLen,
            task_request_id(task_id, 0, 0).unwrap(),
            vec![tick_length_flit(1).unwrap()],
        ),
    )
    .unwrap();
    fs::write(
        root.join("commands/inference-reset.bin"),
        common(
            CmdType::Reset,
            task_request_id(task_id, 1, 1).unwrap(),
            vec![],
        ),
    )
    .unwrap();
    fs::write(
        root.join("commands/inference-write.bin"),
        common(
            CmdType::Write,
            task_request_id(task_id, 1, 2).unwrap(),
            vec![],
        ),
    )
    .unwrap();
    fs::write(
        root.join("commands/inference-read.bin"),
        common(
            CmdType::Read,
            task_request_id(task_id, 0, 4).unwrap(),
            vec![],
        ),
    )
    .unwrap();
    fs::write(
        root.join("commands/release-write.bin"),
        common(
            CmdType::Write,
            task_request_id(task_id, 0, 0x21).unwrap(),
            vec![],
        ),
    )
    .unwrap();
    fs::write(
        root.join("commands/destroy.bin"),
        encode_message(
            CmdType::Destroy,
            &[task_request_id(task_id, 0, 0x21).unwrap()],
            0,
            0,
            &1_u32.to_le_bytes(),
        ),
    )
    .unwrap();
    fs::write(
        root.join("commands/spike-template.bin"),
        encode_message(
            CmdType::Spk,
            &[task_request_id(task_id, 0, 3).unwrap()],
            0,
            0,
            &SpikeBody::new(vec![CommonBody::new(vec![DmaUnit::new(2, vec![])])]).encode(),
        ),
    )
    .unwrap();

    let bundle = Bundle::load(&root).unwrap();
    let request_id = task_request_id(task_id, 0, 3).unwrap();
    let ticks = vec![vec![input_base]; manifest.verification.data_ticks];
    fs::write(
        root.join("commands/spike-template.bin"),
        bundle.generate_spike_message(&ticks, request_id).unwrap(),
    )
    .unwrap();
    Bundle::load(root).unwrap()
}
