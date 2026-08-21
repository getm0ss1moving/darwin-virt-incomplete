use darwin_node::deployment_identity::extend_deployment_digest;
use darwin_node::dma::{
    ChipSyncPhase, DmaError, DmaOutput, DmaPhase, MockDma, DMA_SWITCH_TIME_STEP,
    DMA_TRANSACTION_END, DMA_TRANSACTION_START,
};
use darwin_node::protocol::{
    encode_message, CmdType, CommonBody, DeployBody, DmaUnit, Message, Payload, RustNodeStatusBody,
    SpikeBody, TensorBody, TensorComputationGraphBody, TensorComputationGraphTarget,
};
use darwin_node::reply::encode_success_reply;
use darwin_node::runtime::{BatchExecutionMode, NodeRuntime};

fn request_id(task_id: u64, sequence: u64) -> u64 {
    (task_id << 50) | (sequence & ((1_u64 << 50) - 1))
}

fn batch_deploy_wire(task_id: u32, port: u32, sequence: u64) -> Vec<u8> {
    let body = DeployBody {
        task_enable_flits: CommonBody::new(vec![DmaUnit::new(port, vec![0xe000 + task_id])]),
        task_disable_flits: CommonBody::new(vec![DmaUnit::new(port, vec![0xd000 + task_id])]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(port, vec![0xa000 + task_id])]),
        sync_targets: vec![],
    };
    encode_message(
        CmdType::Deploy,
        &[request_id(u64::from(task_id), sequence)],
        0,
        0,
        &body.encode(),
    )
}

fn batch_tick_wire(task_id: u32, port: u32, sequence: u64) -> Vec<u8> {
    encode_message(
        CmdType::SetTickLen,
        &[request_id(u64::from(task_id), sequence)],
        0,
        0,
        &CommonBody::new(vec![DmaUnit::new(port, vec![0xe000_03e7])]).encode(),
    )
}

fn batch_spike_wire(task_id: u32, port: u32, sequence: u64, ticks: usize) -> Vec<u8> {
    let ticks = (0..ticks)
        .map(|tick| CommonBody::new(vec![DmaUnit::new(port, vec![tick as u32])]))
        .collect();
    encode_message(
        CmdType::Spk,
        &[request_id(u64::from(task_id), sequence)],
        0,
        0,
        &SpikeBody::new(ticks).encode(),
    )
}

#[test]
fn parallel_deploy_merges_disjoint_task_ports_and_demultiplexes_outputs() {
    let wires = [batch_deploy_wire(1, 0, 1), batch_deploy_wire(2, 2, 1)];
    let messages = wires
        .iter()
        .map(|wire| Message::parse(wire).unwrap())
        .collect::<Vec<_>>();
    let mut runtime = NodeRuntime::new(MockDma::default());
    runtime.backend_mut().script_outputs(vec![
        DmaOutput {
            port: 0,
            flits: vec![0x10],
        },
        DmaOutput {
            port: 2,
            flits: vec![0x20],
        },
    ]);

    let batch = runtime.execute_batch(&messages);

    assert_eq!(batch.mode, BatchExecutionMode::ParallelDeploy);
    assert!(batch.reports.iter().all(Result::is_ok));
    assert_eq!(runtime.backend().rounds.len(), 1);
    assert_eq!(runtime.backend().rounds[0].phase, DmaPhase::Deploy);
    assert_eq!(runtime.backend().rounds[0].transfers.len(), 2);
    assert_eq!(runtime.task(1).unwrap().deploy_commands, 1);
    assert_eq!(runtime.task(2).unwrap().deploy_commands, 1);
    assert_eq!(batch.reports[0].as_ref().unwrap().outputs[0].port, 0);
    assert_eq!(batch.reports[1].as_ref().unwrap().outputs[0].port, 2);
}

#[test]
fn failed_parallel_deploy_commits_no_task_and_fences_the_batch() {
    let wires = [batch_deploy_wire(1, 0, 1), batch_deploy_wire(2, 2, 1)];
    let messages = wires
        .iter()
        .map(|wire| Message::parse(wire).unwrap())
        .collect::<Vec<_>>();
    let mut runtime = NodeRuntime::new(MockDma::default());
    runtime
        .backend_mut()
        .script_transfer_error(DmaError::TxTimeout { port: 2 });

    let batch = runtime.execute_batch(&messages);

    assert_eq!(batch.mode, BatchExecutionMode::ParallelDeploy);
    assert!(batch.reports.iter().all(Result::is_err));
    assert!(runtime.task(1).is_none());
    assert!(runtime.task(2).is_none());
    assert_eq!(runtime.recovery_state().unwrap().operation, "DMA Deploy");
    assert_eq!(runtime.backend().rounds.len(), 1);
    assert_eq!(runtime.backend().rounds[0].transfers.len(), 2);
}

#[test]
fn deploy_batch_with_a_shared_dma_port_falls_back_in_order() {
    let wires = [batch_deploy_wire(1, 0, 1), batch_deploy_wire(2, 0, 1)];
    let messages = wires
        .iter()
        .map(|wire| Message::parse(wire).unwrap())
        .collect::<Vec<_>>();
    let mut runtime = NodeRuntime::new(MockDma::default());

    let batch = runtime.execute_batch(&messages);

    let BatchExecutionMode::Sequential { reason } = batch.mode else {
        panic!("shared DMA port must force sequential execution");
    };
    assert!(reason.contains("DMA port 0 is shared"));
    assert!(batch.reports.iter().all(Result::is_ok));
    assert_eq!(runtime.backend().rounds.len(), 2);
    assert_eq!(runtime.task(1).unwrap().deploy_commands, 1);
    assert_eq!(runtime.task(2).unwrap().deploy_commands, 1);
}

#[test]
fn spike_batch_preserves_global_time_by_serializing_hardware_execution() {
    let mut runtime = NodeRuntime::new(MockDma::default());
    for (task_id, port) in [(1, 0), (2, 2)] {
        let deploy = batch_deploy_wire(task_id, port, 1);
        runtime.execute(&Message::parse(&deploy).unwrap()).unwrap();
        let tick = batch_tick_wire(task_id, port, 2);
        runtime.execute(&Message::parse(&tick).unwrap()).unwrap();
    }
    runtime.backend_mut().rounds.clear();
    runtime.backend_mut().synchronizations.clear();
    let wires = [batch_spike_wire(1, 0, 3, 3), batch_spike_wire(2, 2, 3, 3)];
    let messages = wires
        .iter()
        .map(|wire| Message::parse(wire).unwrap())
        .collect::<Vec<_>>();

    let batch = runtime.execute_batch(&messages);

    let BatchExecutionMode::Sequential { reason } = batch.mode else {
        panic!("SPK batches must preserve the global hardware time source");
    };
    assert!(reason.contains("independent DMA tick markers"));
    assert!(batch.reports.iter().all(Result::is_ok));
    assert_eq!(
        runtime
            .backend()
            .rounds
            .iter()
            .map(|round| round.phase.clone())
            .collect::<Vec<_>>(),
        vec![
            DmaPhase::TickLength,
            DmaPhase::Enable,
            DmaPhase::Spike { ticks: 3 },
            DmaPhase::Disable,
            DmaPhase::TickLength,
            DmaPhase::Enable,
            DmaPhase::Spike { ticks: 3 },
            DmaPhase::Disable,
        ]
    );
    assert!(runtime
        .backend()
        .rounds
        .iter()
        .all(|round| round.transfers.len() == 1));
    assert_eq!(
        runtime.backend().synchronizations,
        [
            ChipSyncPhase::BeforeSpike,
            ChipSyncPhase::AfterSpike,
            ChipSyncPhase::BeforeSpike,
            ChipSyncPhase::AfterSpike,
        ]
    );
    assert_eq!(runtime.current_time_parity(), 1);
    assert_eq!(runtime.task(1).unwrap().time_parity, 1);
    assert_eq!(runtime.task(2).unwrap().time_parity, 1);
    assert_eq!(runtime.task(1).unwrap().scheduled_tick_count, 3);
    assert_eq!(runtime.task(2).unwrap().scheduled_tick_count, 3);
}

#[test]
fn spike_batch_with_different_tick_counts_preserves_sequential_semantics() {
    let mut runtime = NodeRuntime::new(MockDma::default());
    for (task_id, port) in [(1, 0), (2, 2)] {
        let deploy = batch_deploy_wire(task_id, port, 1);
        runtime.execute(&Message::parse(&deploy).unwrap()).unwrap();
        let tick = batch_tick_wire(task_id, port, 2);
        runtime.execute(&Message::parse(&tick).unwrap()).unwrap();
    }
    runtime.backend_mut().rounds.clear();
    let wires = [batch_spike_wire(1, 0, 3, 2), batch_spike_wire(2, 2, 3, 3)];
    let messages = wires
        .iter()
        .map(|wire| Message::parse(wire).unwrap())
        .collect::<Vec<_>>();

    let batch = runtime.execute_batch(&messages);

    let BatchExecutionMode::Sequential { reason } = batch.mode else {
        panic!("different tick counts must force sequential execution");
    };
    assert!(reason.contains("independent DMA tick markers"));
    assert!(batch.reports.iter().all(Result::is_ok));
    assert_eq!(
        runtime
            .backend()
            .rounds
            .iter()
            .filter(|round| matches!(round.phase, DmaPhase::Spike { .. }))
            .count(),
        2
    );
    assert_eq!(runtime.task(1).unwrap().scheduled_tick_count, 2);
    assert_eq!(runtime.task(2).unwrap().scheduled_tick_count, 3);
}

#[test]
fn deploy_set_tick_and_spike_follow_official_lifecycle() {
    let task_id = 26;
    let first_deploy = DeployBody {
        task_enable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xe1])]),
        task_disable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xd1])]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xa1, 0xa2])]),
        sync_targets: vec![],
    };
    let second_deploy = DeployBody {
        task_enable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xe2])]),
        task_disable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xd2])]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xa3])]),
        sync_targets: vec![],
    };
    let mut runtime = NodeRuntime::new(MockDma::default());

    for (sequence, body) in [(1, first_deploy), (2, second_deploy)] {
        let wire = encode_message(
            CmdType::Deploy,
            &[request_id(task_id, sequence)],
            0,
            0,
            &body.encode(),
        );
        runtime.execute(&Message::parse(&wire).unwrap()).unwrap();
    }

    let task = runtime.task(task_id as u32).unwrap();
    assert_eq!(task.deploy_commands, 2);
    assert_eq!(task.enable_flits[&2], vec![0xe1, 0xe2]);
    assert_eq!(task.disable_flits[&2], vec![0xd1, 0xd2]);

    let tick = CommonBody::new(vec![DmaUnit::new(2, vec![0xe000_03e7])]);
    let tick_wire = encode_message(
        CmdType::SetTickLen,
        &[request_id(task_id, 3)],
        0,
        0,
        &tick.encode(),
    );
    runtime
        .execute(&Message::parse(&tick_wire).unwrap())
        .unwrap();
    assert_eq!(
        runtime.task(task_id as u32).unwrap().tick_length_flits[&2],
        0xe000_03e7
    );
    assert_eq!(runtime.backend().rounds.len(), 2);

    runtime.backend_mut().script_outputs(vec![]); // tick length
    runtime.backend_mut().script_outputs(vec![]); // enable
    runtime.backend_mut().script_outputs(vec![DmaOutput {
        port: 2,
        flits: vec![0x1234],
    }]); // aggregated spike
    runtime.backend_mut().script_outputs(vec![]); // disable

    let spike = SpikeBody::new(vec![CommonBody::new(vec![DmaUnit::new(
        2,
        vec![0x10, 0x11],
    )])]);
    let spike_wire = encode_message(
        CmdType::Spk,
        &[request_id(task_id, 4)],
        0,
        0,
        &spike.encode(),
    );
    let report = runtime
        .execute(&Message::parse(&spike_wire).unwrap())
        .unwrap();

    let phases = runtime
        .backend()
        .rounds
        .iter()
        .map(|round| round.phase.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        phases,
        vec![
            DmaPhase::Deploy,
            DmaPhase::Deploy,
            DmaPhase::TickLength,
            DmaPhase::Enable,
            DmaPhase::Spike { ticks: 1 },
            DmaPhase::Disable,
        ]
    );
    assert_eq!(
        runtime.backend().synchronizations,
        vec![ChipSyncPhase::BeforeSpike, ChipSyncPhase::AfterSpike]
    );
    assert_eq!(report.outputs[0].flits, vec![0x1234]);

    // The hardware tick-length register is global per DMA port. Reusing the
    // same task value must not emit another TickLength round.
    runtime.backend_mut().script_outputs(vec![]); // enable
    runtime.backend_mut().script_outputs(vec![]); // spike
    runtime.backend_mut().script_outputs(vec![]); // disable
    runtime
        .execute(&Message::parse(&spike_wire).unwrap())
        .unwrap();
    assert_eq!(
        runtime
            .backend()
            .rounds
            .iter()
            .filter(|round| round.phase == DmaPhase::TickLength)
            .count(),
        1
    );
}

#[test]
fn multi_port_tick_is_one_parallel_round() {
    let task_id = 7;
    let deploy = DeployBody {
        task_enable_flits: CommonBody::new(vec![]),
        task_disable_flits: CommonBody::new(vec![]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(0, vec![1])]),
        sync_targets: vec![],
    };
    let deploy_wire = encode_message(
        CmdType::Deploy,
        &[request_id(task_id, 1)],
        0,
        0,
        &deploy.encode(),
    );
    let mut runtime = NodeRuntime::new(MockDma::default());
    runtime
        .execute(&Message::parse(&deploy_wire).unwrap())
        .unwrap();
    runtime.backend_mut().script_outputs(vec![]);

    let spike = SpikeBody::new(vec![CommonBody::new(vec![
        DmaUnit::new(0, vec![10]),
        DmaUnit::new(3, vec![30]),
    ])]);
    let spike_wire = encode_message(
        CmdType::Spk,
        &[request_id(task_id, 2)],
        0,
        0,
        &spike.encode(),
    );
    runtime
        .execute(&Message::parse(&spike_wire).unwrap())
        .unwrap();
    let spike_round = runtime
        .backend()
        .rounds
        .iter()
        .find(|round| round.phase == DmaPhase::Spike { ticks: 1 })
        .unwrap();
    assert_eq!(spike_round.transfers.len(), 2);
    assert_eq!(
        spike_round.transfers[0].flits,
        vec![
            DMA_TRANSACTION_START,
            DMA_SWITCH_TIME_STEP,
            10,
            DMA_TRANSACTION_END,
        ]
        .into()
    );
    assert_eq!(
        spike_round.transfers[1].flits,
        vec![
            DMA_TRANSACTION_START,
            DMA_SWITCH_TIME_STEP,
            30,
            DMA_TRANSACTION_END,
        ]
        .into()
    );
}

#[test]
fn node_reset_clears_runtime_state_and_resets_backend() {
    let task_id = 3;
    let deploy = DeployBody {
        task_enable_flits: CommonBody::new(vec![]),
        task_disable_flits: CommonBody::new(vec![]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(0, vec![1])]),
        sync_targets: vec![],
    };
    let deploy_wire = encode_message(
        CmdType::Deploy,
        &[request_id(task_id, 1)],
        0,
        0,
        &deploy.encode(),
    );
    let mut runtime = NodeRuntime::new(MockDma::default());
    runtime
        .execute(&Message::parse(&deploy_wire).unwrap())
        .unwrap();

    let reset_wire = encode_message(CmdType::NodeReset, &[1_u64 << 63], 0, 0, &[]);
    runtime
        .execute(&Message::parse(&reset_wire).unwrap())
        .unwrap();

    assert!(runtime.tasks().next().is_none());
    assert_eq!(runtime.backend().rounds.len(), 1);
    assert_eq!(runtime.backend().resets, 1);
}

#[test]
fn set_tick_length_requires_exactly_one_flit_per_port_and_overwrites() {
    let task_id = 5;
    let deploy = DeployBody {
        task_enable_flits: CommonBody::new(vec![]),
        task_disable_flits: CommonBody::new(vec![]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(0, vec![1])]),
        sync_targets: vec![],
    };
    let mut runtime = NodeRuntime::new(MockDma::default());
    let deploy_wire = encode_message(
        CmdType::Deploy,
        &[request_id(task_id, 1)],
        0,
        0,
        &deploy.encode(),
    );
    runtime
        .execute(&Message::parse(&deploy_wire).unwrap())
        .unwrap();

    for (sequence, value) in [(2, 0xe000_03e7), (3, 0xe000_07cf)] {
        let body = CommonBody::new(vec![DmaUnit::new(0, vec![value])]);
        let wire = encode_message(
            CmdType::SetTickLen,
            &[request_id(task_id, sequence)],
            0,
            0,
            &body.encode(),
        );
        runtime.execute(&Message::parse(&wire).unwrap()).unwrap();
    }
    assert_eq!(
        runtime.task(task_id as u32).unwrap().tick_length_flits[&0],
        0xe000_07cf
    );

    let invalid = CommonBody::new(vec![DmaUnit::new(0, vec![1, 2])]);
    let invalid_wire = encode_message(
        CmdType::SetTickLen,
        &[request_id(task_id, 4)],
        0,
        0,
        &invalid.encode(),
    );
    assert!(runtime
        .execute(&Message::parse(&invalid_wire).unwrap())
        .is_err());
}

#[test]
fn failed_deploy_does_not_commit_task_state_and_requires_reset() {
    let task_id = 11;
    let deploy = DeployBody {
        task_enable_flits: CommonBody::new(vec![DmaUnit::new(0, vec![0xe1])]),
        task_disable_flits: CommonBody::new(vec![DmaUnit::new(0, vec![0xd1])]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(0, vec![0xa1])]),
        sync_targets: vec![],
    };
    let deploy_wire = encode_message(
        CmdType::Deploy,
        &[request_id(task_id, 1)],
        0,
        0,
        &deploy.encode(),
    );
    let mut runtime = NodeRuntime::new(MockDma::default());
    runtime
        .backend_mut()
        .script_transfer_error(DmaError::Timeout { port: 0 });

    let first_error = runtime
        .execute(&Message::parse(&deploy_wire).unwrap())
        .unwrap_err();
    assert!(first_error.to_string().contains("timed out"));
    assert!(runtime.task(task_id as u32).is_none());
    assert_eq!(runtime.recovery_state().unwrap().operation, "DMA Deploy");

    let blocked_error = runtime
        .execute(&Message::parse(&deploy_wire).unwrap())
        .unwrap_err();
    assert!(blocked_error
        .to_string()
        .contains("send NODE_RESET before another command"));
    assert_eq!(runtime.backend().rounds.len(), 1);

    let reset_wire = encode_message(CmdType::NodeReset, &[1_u64 << 63], 0, 0, &[]);
    runtime
        .execute(&Message::parse(&reset_wire).unwrap())
        .unwrap();
    assert!(runtime.recovery_state().is_none());

    runtime
        .execute(&Message::parse(&deploy_wire).unwrap())
        .unwrap();
    assert_eq!(runtime.task(task_id as u32).unwrap().deploy_commands, 1);
}

#[test]
fn enable_failure_attempts_disable_before_requiring_reset() {
    let task_id = 12;
    let deploy = DeployBody {
        task_enable_flits: CommonBody::new(vec![DmaUnit::new(0, vec![0xe1])]),
        task_disable_flits: CommonBody::new(vec![DmaUnit::new(0, vec![0xd1])]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(0, vec![0xa1])]),
        sync_targets: vec![],
    };
    let deploy_wire = encode_message(
        CmdType::Deploy,
        &[request_id(task_id, 1)],
        0,
        0,
        &deploy.encode(),
    );
    let mut runtime = NodeRuntime::new(MockDma::default());
    runtime
        .execute(&Message::parse(&deploy_wire).unwrap())
        .unwrap();
    runtime
        .backend_mut()
        .script_transfer_error(DmaError::Timeout { port: 0 });

    let spike = SpikeBody::new(vec![CommonBody::new(vec![DmaUnit::new(0, vec![0x10])])]);
    let spike_wire = encode_message(
        CmdType::Spk,
        &[request_id(task_id, 2)],
        0,
        0,
        &spike.encode(),
    );
    assert!(runtime
        .execute(&Message::parse(&spike_wire).unwrap())
        .is_err());

    let phases = runtime
        .backend()
        .rounds
        .iter()
        .map(|round| round.phase.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        phases,
        vec![DmaPhase::Deploy, DmaPhase::Enable, DmaPhase::Disable]
    );
    assert_eq!(runtime.recovery_state().unwrap().operation, "DMA Enable");
}

#[test]
fn failed_node_reset_keeps_runtime_locked() {
    let mut runtime = NodeRuntime::new(MockDma::default());
    runtime.backend_mut().script_reset_error(DmaError::Io {
        operation: "reload DMA module",
        detail: "injected failure".to_string(),
    });
    let reset_wire = encode_message(CmdType::NodeReset, &[1_u64 << 63], 0, 0, &[]);

    assert!(runtime
        .execute(&Message::parse(&reset_wire).unwrap())
        .is_err());
    assert_eq!(runtime.recovery_state().unwrap().operation, "NodeReset");

    let read = CommonBody::new(vec![DmaUnit::new(0, vec![0x42])]);
    let read_wire = encode_message(CmdType::Read, &[request_id(1, 1)], 0, 0, &read.encode());
    assert!(runtime
        .execute(&Message::parse(&read_wire).unwrap())
        .unwrap_err()
        .to_string()
        .contains("hardware recovery required"));
}

#[test]
fn rust_node_status_is_read_only_and_available_during_recovery() {
    let task_id = 18;
    let epoch = 0x1234_5678_90ab_cdef;
    let mut runtime = NodeRuntime::with_runtime_epoch(MockDma::default(), epoch);
    let status_wire = encode_message(CmdType::RustNodeStatus, &[9], 0, 2, &[]);
    let status_message = Message::parse(&status_wire).unwrap();

    let empty_report = runtime.execute(&status_message).unwrap();
    let empty = RustNodeStatusBody::parse(empty_report.response_body.as_deref().unwrap()).unwrap();
    assert_eq!(empty.runtime_epoch, epoch);
    assert!(!empty.recovery_required());
    assert!(empty.tasks.is_empty());
    assert!(runtime.backend().rounds.is_empty());

    let deploy = DeployBody {
        task_enable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xe1])]),
        task_disable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xd1])]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xa1])]),
        sync_targets: vec![],
    };
    let deploy_body = deploy.encode();
    for sequence in [1, 2] {
        let deploy_wire = encode_message(
            CmdType::Deploy,
            &[request_id(task_id, sequence)],
            0,
            2,
            &deploy.encode(),
        );
        runtime
            .execute(&Message::parse(&deploy_wire).unwrap())
            .unwrap();
    }
    let tick = CommonBody::new(vec![DmaUnit::new(2, vec![0xe000_03e7])]);
    let tick_wire = encode_message(
        CmdType::SetTickLen,
        &[request_id(task_id, 3)],
        0,
        2,
        &tick.encode(),
    );
    runtime
        .execute(&Message::parse(&tick_wire).unwrap())
        .unwrap();

    let rounds_before_status = runtime.backend().rounds.len();
    let deployed_report = runtime.execute(&status_message).unwrap();
    let deployed =
        RustNodeStatusBody::parse(deployed_report.response_body.as_deref().unwrap()).unwrap();
    assert_eq!(runtime.backend().rounds.len(), rounds_before_status);
    assert_eq!(deployed.tasks.len(), 1);
    assert_eq!(deployed.tasks[0].task_id, task_id as u32);
    assert_eq!(deployed.tasks[0].deploy_commands, 2);
    let first_digest = extend_deployment_digest(None, task_id as u32, 2, 1, &deploy_body);
    let expected_digest =
        extend_deployment_digest(Some(&first_digest), task_id as u32, 2, 2, &deploy_body);
    assert_eq!(deployed.tasks[0].deployment_digest, Some(expected_digest));
    assert_eq!(deployed.tasks[0].tick_length_flits, vec![(2, 0xe000_03e7)]);

    runtime
        .backend_mut()
        .script_transfer_error(DmaError::Timeout { port: 2 });
    let read = CommonBody::new(vec![DmaUnit::new(2, vec![0x42])]);
    let read_wire = encode_message(
        CmdType::Read,
        &[request_id(task_id, 4)],
        0,
        2,
        &read.encode(),
    );
    assert!(runtime
        .execute(&Message::parse(&read_wire).unwrap())
        .is_err());

    let rounds_before_locked_status = runtime.backend().rounds.len();
    let locked_report = runtime.execute(&status_message).unwrap();
    let locked =
        RustNodeStatusBody::parse(locked_report.response_body.as_deref().unwrap()).unwrap();
    assert!(locked.recovery_required());
    assert_eq!(locked.tasks[0].deploy_commands, 2);
    assert_eq!(runtime.backend().rounds.len(), rounds_before_locked_status);

    let reset_wire = encode_message(CmdType::NodeReset, &[1_u64 << 63], 0, 2, &[]);
    runtime
        .execute(&Message::parse(&reset_wire).unwrap())
        .unwrap();
    let reset_report = runtime.execute(&status_message).unwrap();
    let reset = RustNodeStatusBody::parse(reset_report.response_body.as_deref().unwrap()).unwrap();
    assert_eq!(reset.runtime_epoch, epoch);
    assert!(!reset.recovery_required());
    assert!(reset.tasks.is_empty());
}

#[test]
fn alternating_tasks_align_single_board_time_parity() {
    let deploy = DeployBody {
        task_enable_flits: CommonBody::new(vec![]),
        task_disable_flits: CommonBody::new(vec![]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(0, vec![0xa1])]),
        sync_targets: vec![],
    };
    let mut runtime = NodeRuntime::new(MockDma::default());
    for task_id in [21, 22] {
        let wire = encode_message(
            CmdType::Deploy,
            &[request_id(task_id, 1)],
            0,
            0,
            &deploy.encode(),
        );
        runtime.execute(&Message::parse(&wire).unwrap()).unwrap();
    }

    let run = |runtime: &mut NodeRuntime<MockDma>, task_id: u64, ticks: usize| {
        let body = SpikeBody::new(
            (0..ticks)
                .map(|_| CommonBody::new(vec![DmaUnit::new(0, vec![0x10])]))
                .collect(),
        );
        let wire = encode_message(
            CmdType::Spk,
            &[request_id(task_id, 2)],
            0,
            0,
            &body.encode(),
        );
        runtime.execute(&Message::parse(&wire).unwrap()).unwrap();
    };

    run(&mut runtime, 21, 1);
    assert_eq!(runtime.current_time_parity(), 1);
    assert_eq!(runtime.task(21).unwrap().time_parity, 1);
    assert_eq!(runtime.backend().time_parity_alignments, 0);

    run(&mut runtime, 22, 2);
    assert_eq!(runtime.current_time_parity(), 0);
    assert_eq!(runtime.task(22).unwrap().time_parity, 0);
    assert_eq!(runtime.backend().time_parity_alignments, 1);

    run(&mut runtime, 21, 1);
    assert_eq!(runtime.current_time_parity(), 0);
    assert_eq!(runtime.task(21).unwrap().time_parity, 0);
    assert_eq!(runtime.backend().time_parity_alignments, 2);
}

#[test]
fn failed_time_parity_alignment_requires_node_reset() {
    let deploy = DeployBody {
        task_enable_flits: CommonBody::new(vec![]),
        task_disable_flits: CommonBody::new(vec![]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(0, vec![0xa1])]),
        sync_targets: vec![],
    };
    let mut runtime = NodeRuntime::new(MockDma::default());
    for task_id in [31, 32] {
        let wire = encode_message(
            CmdType::Deploy,
            &[request_id(task_id, 1)],
            0,
            0,
            &deploy.encode(),
        );
        runtime.execute(&Message::parse(&wire).unwrap()).unwrap();
    }

    let spike = SpikeBody::new(vec![CommonBody::new(vec![DmaUnit::new(0, vec![0x10])])]);
    for task_id in [31, 32] {
        if task_id == 32 {
            runtime
                .backend_mut()
                .script_time_parity_alignment_error(DmaError::Timeout { port: 0 });
        }
        let wire = encode_message(
            CmdType::Spk,
            &[request_id(task_id, 2)],
            0,
            0,
            &spike.encode(),
        );
        let result = runtime.execute(&Message::parse(&wire).unwrap());
        if task_id == 31 {
            result.unwrap();
        } else {
            assert!(result.unwrap_err().to_string().contains("timed out"));
        }
    }

    assert_eq!(runtime.task(32).unwrap().time_parity, 0);
    assert_eq!(runtime.current_time_parity(), 1);
    assert_eq!(
        runtime.recovery_state().unwrap().operation,
        "time parity alignment"
    );
}

#[test]
fn tensor_graph_is_cached_and_terminal_tensor_uses_its_input_dma_channel() {
    let task_id = 41;
    let deploy = DeployBody {
        task_enable_flits: CommonBody::new(vec![]),
        task_disable_flits: CommonBody::new(vec![]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(3, vec![0xa1])]),
        sync_targets: vec![],
    };
    let mut runtime = NodeRuntime::new(MockDma::default());
    let deploy_wire = encode_message(
        CmdType::Deploy,
        &[request_id(task_id, 1)],
        0,
        0,
        &deploy.encode(),
    );
    runtime
        .execute(&Message::parse(&deploy_wire).unwrap())
        .unwrap();

    let graph = TensorComputationGraphBody {
        input_channel: 3,
        output_channel: 2,
        targets: vec![],
    };
    let graph_wire = encode_message(
        CmdType::TensorComputationGraphDeploy,
        &[request_id(task_id, 2)],
        0,
        0,
        &graph.encode(),
    );
    let graph_request = Message::parse(&graph_wire).unwrap();
    runtime.execute(&graph_request).unwrap();
    let stored = runtime
        .task(task_id as u32)
        .unwrap()
        .tensor_graph
        .as_ref()
        .unwrap();
    assert_eq!(stored.input_channel, 3);
    assert_eq!(stored.output_channel, 2);
    assert_eq!(runtime.backend().rounds.len(), 1);

    runtime.backend_mut().script_outputs(vec![DmaOutput {
        port: 3,
        flits: vec![0xdead_beef, 0x0123_4567],
    }]);
    let tensor = TensorBody::new(vec![0x1111_2222, 0x3333_4444]);
    let tensor_wire = encode_message(
        CmdType::Tensor,
        &[request_id(task_id, 3)],
        0,
        0,
        &tensor.encode(),
    );
    let tensor_request = Message::parse(&tensor_wire).unwrap();
    let report = runtime.execute(&tensor_request).unwrap();

    let tensor_round = runtime.backend().rounds.last().unwrap();
    assert_eq!(tensor_round.phase, DmaPhase::Tensor);
    assert_eq!(tensor_round.transfers.len(), 1);
    assert_eq!(tensor_round.transfers[0].port, 3);
    assert_eq!(tensor_round.transfers[0].flits.as_ref(), tensor.data);
    assert_eq!(
        TensorBody::parse(report.response_body.as_deref().unwrap()).unwrap(),
        TensorBody::new(vec![0xdead_beef, 0x0123_4567])
    );

    let reply_wire = encode_success_reply(&tensor_request, &report).unwrap();
    let reply = Message::parse(&reply_wire).unwrap();
    assert_eq!(reply.header.cmd_type, CmdType::Tensor);
    assert_eq!(reply.header.request_ids, tensor_request.header.request_ids);
    assert_eq!(
        reply.payload().unwrap(),
        Payload::Tensor(TensorBody::new(vec![0xdead_beef, 0x0123_4567]))
    );
}

#[test]
fn tensor_rejects_unconfigured_or_cross_node_graphs_without_dma() {
    let task_id = 42;
    let deploy = DeployBody {
        task_enable_flits: CommonBody::new(vec![]),
        task_disable_flits: CommonBody::new(vec![]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(0, vec![0xa1])]),
        sync_targets: vec![],
    };
    let mut runtime = NodeRuntime::new(MockDma::default());
    let deploy_wire = encode_message(
        CmdType::Deploy,
        &[request_id(task_id, 1)],
        0,
        0,
        &deploy.encode(),
    );
    runtime
        .execute(&Message::parse(&deploy_wire).unwrap())
        .unwrap();
    let tensor = TensorBody::new(vec![1]);
    let tensor_wire = encode_message(
        CmdType::Tensor,
        &[request_id(task_id, 2)],
        0,
        0,
        &tensor.encode(),
    );
    let error = runtime
        .execute(&Message::parse(&tensor_wire).unwrap())
        .unwrap_err();
    assert!(error.to_string().contains("no Tensor computation graph"));

    let graph = TensorComputationGraphBody {
        input_channel: 0,
        output_channel: 1,
        targets: vec![TensorComputationGraphTarget {
            ip: 0xac1f_6f23,
            port: 9_219,
            board_id: 2,
            node_id: 1,
        }],
    };
    let graph_wire = encode_message(
        CmdType::TensorComputationGraphDeploy,
        &[request_id(task_id, 3)],
        0,
        0,
        &graph.encode(),
    );
    runtime
        .execute(&Message::parse(&graph_wire).unwrap())
        .unwrap();
    let rounds_before = runtime.backend().rounds.len();
    let error = runtime
        .execute(&Message::parse(&tensor_wire).unwrap())
        .unwrap_err();
    assert!(error.to_string().contains("Tensor forwarding targets"));
    assert_eq!(runtime.backend().rounds.len(), rounds_before);

    let invalid_graph = TensorComputationGraphBody {
        input_channel: 8,
        output_channel: 0,
        targets: vec![],
    };
    let invalid_wire = encode_message(
        CmdType::TensorComputationGraphDeploy,
        &[request_id(task_id, 4)],
        0,
        0,
        &invalid_graph.encode(),
    );
    assert!(runtime
        .execute(&Message::parse(&invalid_wire).unwrap())
        .unwrap_err()
        .to_string()
        .contains("exceeds protocol DMA channel 7"));
}

#[test]
fn successful_spike_reports_official_type_16_input_statistics() {
    let task_id = 43;
    let deploy = DeployBody {
        task_enable_flits: CommonBody::new(vec![]),
        task_disable_flits: CommonBody::new(vec![]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(0, vec![0xa1])]),
        sync_targets: vec![],
    };
    let mut runtime = NodeRuntime::new(MockDma::default());
    let deploy_wire = encode_message(
        CmdType::Deploy,
        &[request_id(task_id, 1)],
        0,
        0,
        &deploy.encode(),
    );
    runtime
        .execute(&Message::parse(&deploy_wire).unwrap())
        .unwrap();

    let tick = CommonBody::new(vec![DmaUnit::new(0, vec![0xe000_c34f])]);
    let tick_wire = encode_message(
        CmdType::SetTickLen,
        &[request_id(task_id, 2)],
        0,
        0,
        &tick.encode(),
    );
    runtime
        .execute(&Message::parse(&tick_wire).unwrap())
        .unwrap();
    assert_eq!(runtime.task(task_id as u32).unwrap().tick_length, 1);

    let spike = SpikeBody::new(vec![
        CommonBody::new(vec![
            DmaUnit::new(0, vec![1, 2, 3]),
            DmaUnit::new(1, vec![4, 5, 6]),
        ]),
        CommonBody::new(vec![DmaUnit::new(0, vec![7, 8])]),
    ]);
    let spike_wire = encode_message(
        CmdType::Spk,
        &[request_id(task_id, 3)],
        0,
        0,
        &spike.encode(),
    );
    let report = runtime
        .execute(&Message::parse(&spike_wire).unwrap())
        .unwrap();
    assert_eq!(report.fired_spike_groups.len(), 2);
    assert_eq!(report.fired_spike_groups[0].task_id, task_id as u32);
    assert_eq!(report.fired_spike_groups[0].tick_length, 1);
    assert_eq!(report.fired_spike_groups[0].tick, 1);
    assert_eq!(report.fired_spike_groups[0].spike_count, 2);
    assert_eq!(report.fired_spike_groups[1].tick, 2);
    assert_eq!(report.fired_spike_groups[1].spike_count, 1);
    assert_eq!(
        report.fired_spike_groups[0].fired_time,
        report.fired_spike_groups[1].fired_time
    );
    assert_eq!(
        runtime.task(task_id as u32).unwrap().scheduled_tick_count,
        2
    );

    let second = runtime
        .execute(&Message::parse(&spike_wire).unwrap())
        .unwrap();
    assert_eq!(second.fired_spike_groups[0].tick, 3);
    assert_eq!(second.fired_spike_groups[1].tick, 4);
}
