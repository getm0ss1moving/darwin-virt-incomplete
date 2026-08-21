use darwin_node::dma::{ChipSyncPhase, DmaFault, DmaPhase, FaultInjectDma, MockDma};
use darwin_node::protocol::{
    encode_message, CmdType, CommonBody, DeployBody, DmaUnit, ErrorCode, Message, SpikeBody,
};
use darwin_node::reply::{encode_error_reply, encode_success_reply};
use darwin_node::runtime::NodeRuntime;

type FaultRuntime = NodeRuntime<FaultInjectDma<MockDma>>;

fn request_id(task_id: u64, sequence: u64) -> u64 {
    (task_id << 50) | (sequence & ((1_u64 << 50) - 1))
}

fn deploy_wire(task_id: u64) -> Vec<u8> {
    let body = DeployBody {
        task_enable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xe1])]),
        task_disable_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xd1])]),
        task_deploy_flits: CommonBody::new(vec![DmaUnit::new(2, vec![0xa1])]),
        sync_targets: vec![],
    };
    encode_message(
        CmdType::Deploy,
        &[request_id(task_id, 1)],
        0,
        0,
        &body.encode(),
    )
}

fn spike_wire(task_id: u64) -> Vec<u8> {
    let body = SpikeBody::new(vec![CommonBody::new(vec![DmaUnit::new(2, vec![0x10])])]);
    encode_message(
        CmdType::Spk,
        &[request_id(task_id, 2)],
        0,
        0,
        &body.encode(),
    )
}

fn read_wire(task_id: u64, sequence: u64, ports: &[u32]) -> Vec<u8> {
    let body = CommonBody::new(
        ports
            .iter()
            .map(|port| DmaUnit::new(*port, vec![0x42]))
            .collect(),
    );
    encode_message(
        CmdType::Read,
        &[request_id(task_id, sequence)],
        0,
        0,
        &body.encode(),
    )
}

fn execute_success(runtime: &mut FaultRuntime, wire: &[u8]) {
    let request = Message::parse(wire).unwrap();
    let report = runtime.execute(&request).unwrap();
    let reply = encode_success_reply(&request, &report).unwrap();
    let reply = Message::parse(&reply).unwrap();
    assert_eq!(reply.header.error_code, ErrorCode::Success as u32);
    assert_eq!(reply.header.request_ids, request.header.request_ids);
}

fn execute_error(runtime: &mut FaultRuntime, wire: &[u8], expected: ErrorCode) -> String {
    let request = Message::parse(wire).unwrap();
    let error = runtime.execute(&request).unwrap_err();
    assert_eq!(error.error_code(), expected);
    let reply = encode_error_reply(&request, error.error_code()).unwrap();
    let reply = Message::parse(&reply).unwrap();
    assert_eq!(reply.header.error_code, expected as u32);
    assert_eq!(reply.header.request_ids, request.header.request_ids);
    error.to_string()
}

fn assert_fenced_then_type9_recovers(runtime: &mut FaultRuntime, task_id: u64) {
    assert!(runtime.recovery_state().is_some());
    let rounds_before_blocked = runtime.backend().inner().rounds.len();
    let blocked = read_wire(task_id, 90, &[2]);
    let detail = execute_error(runtime, &blocked, ErrorCode::StepError);
    assert!(detail.contains("hardware recovery required"));
    assert_eq!(
        runtime.backend().inner().rounds.len(),
        rounds_before_blocked
    );

    let reset = encode_message(CmdType::NodeReset, &[1_u64 << 63], 0, 0, &[]);
    execute_success(runtime, &reset);
    assert!(runtime.recovery_state().is_none());
    assert_eq!(runtime.backend().inner().resets, 1);

    let probe = read_wire(task_id, 91, &[2]);
    execute_success(runtime, &probe);
    assert_eq!(
        runtime.backend().inner().rounds.len(),
        rounds_before_blocked + 1
    );
}

#[test]
fn tx_timeout_returns_code_7_fences_hardware_and_recovers_with_type9() {
    let task_id = 40;
    let mut runtime = NodeRuntime::new(FaultInjectDma::new(MockDma::default()));
    runtime
        .backend_mut()
        .inject_once(DmaFault::tx_timeout(DmaPhase::Deploy, 2));

    let detail = execute_error(&mut runtime, &deploy_wire(task_id), ErrorCode::Timeout);
    assert!(detail.contains("DMA TX on port 2 timed out"));
    assert!(runtime.task(task_id as u32).is_none());
    assert!(runtime.backend().inner().rounds.is_empty());
    assert_eq!(runtime.backend().injected_faults().len(), 1);
    assert_fenced_then_type9_recovers(&mut runtime, task_id);
}

#[test]
fn rx_timeout_returns_code_7_after_cleanup_and_recovers_with_type9() {
    let task_id = 41;
    let mut runtime = NodeRuntime::new(FaultInjectDma::new(MockDma::default()));
    execute_success(&mut runtime, &deploy_wire(task_id));
    runtime
        .backend_mut()
        .inject_once(DmaFault::rx_timeout(DmaPhase::Spike { ticks: 1 }, 2));

    let detail = execute_error(&mut runtime, &spike_wire(task_id), ErrorCode::Timeout);
    assert!(detail.contains("DMA RX on port 2 timed out"));
    let phases = runtime
        .backend()
        .inner()
        .rounds
        .iter()
        .map(|round| round.phase.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        phases,
        [DmaPhase::Deploy, DmaPhase::Enable, DmaPhase::Disable]
    );
    assert_fenced_then_type9_recovers(&mut runtime, task_id);
}

#[test]
fn one_port_error_fails_the_whole_round_with_code_6() {
    let task_id = 42;
    let mut runtime = NodeRuntime::new(FaultInjectDma::new(MockDma::default()));
    runtime
        .backend_mut()
        .inject_once(DmaFault::rx_error(DmaPhase::Read, 3));

    let detail = execute_error(
        &mut runtime,
        &read_wire(task_id, 1, &[2, 3]),
        ErrorCode::StepError,
    );
    assert!(detail.contains("port 3 reported ERROR"));
    assert!(runtime.backend().inner().rounds.is_empty());
    assert_fenced_then_type9_recovers(&mut runtime, task_id);
}

#[test]
fn axi_sync_write_error_returns_code_6_and_attempts_disable() {
    let task_id = 43;
    let mut runtime = NodeRuntime::new(FaultInjectDma::new(MockDma::default()));
    execute_success(&mut runtime, &deploy_wire(task_id));
    runtime
        .backend_mut()
        .inject_once(DmaFault::axi_write_error(ChipSyncPhase::BeforeSpike));

    let detail = execute_error(&mut runtime, &spike_wire(task_id), ErrorCode::StepError);
    assert!(detail.contains("injected AXI write"));
    let phases = runtime
        .backend()
        .inner()
        .rounds
        .iter()
        .map(|round| round.phase.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        phases,
        [DmaPhase::Deploy, DmaPhase::Enable, DmaPhase::Disable]
    );
    assert!(runtime.backend().inner().synchronizations.is_empty());
    assert_fenced_then_type9_recovers(&mut runtime, task_id);
}
