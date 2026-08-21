use std::collections::BTreeMap;

use crate::dma::DmaOutput;
use crate::protocol::{
    encode_message, CmdType, CommonBody, DmaUnit, ErrorCode, Message, TensorBody,
};
use crate::runtime::ExecutionReport;

/// Terminates each DMA-port stream inside an official NodeReply.
pub const NODE_REPLY_PORT_END: u32 = 0xffff_ffff;

pub fn command_expects_reply(cmd_type: CmdType) -> bool {
    matches!(
        cmd_type,
        CmdType::Spk
            | CmdType::Read
            | CmdType::Write
            | CmdType::Deploy
            | CmdType::Reset
            | CmdType::TensorComputationGraphDeploy
            | CmdType::Tensor
            | CmdType::NodeReset
            | CmdType::RustNodeStatus
            | CmdType::RustDeployBatch
            | CmdType::RustDeployStream
            | CmdType::RustCachedDeploy
    )
}

pub fn encode_success_reply(request: &Message<'_>, report: &ExecutionReport) -> Option<Vec<u8>> {
    if !command_expects_reply(request.header.cmd_type) {
        return None;
    }

    let (reply_type, body) = match request.header.cmd_type {
        CmdType::NodeReset => (CmdType::NodeReset, CommonBody::new(vec![]).encode()),
        CmdType::RustNodeStatus => (
            CmdType::RustNodeStatus,
            report.response_body.clone().unwrap_or_default(),
        ),
        CmdType::RustDeployBatch => (
            CmdType::RustDeployBatch,
            report.response_body.clone().unwrap_or_default(),
        ),
        CmdType::RustDeployStream => (
            CmdType::RustDeployStream,
            report.response_body.clone().unwrap_or_default(),
        ),
        CmdType::RustCachedDeploy => (
            CmdType::RustCachedDeploy,
            report.response_body.clone().unwrap_or_default(),
        ),
        CmdType::Tensor => (
            CmdType::Tensor,
            report
                .response_body
                .clone()
                .unwrap_or_else(|| TensorBody::new(Vec::new()).encode()),
        ),
        _ => (
            CmdType::NodeReply,
            CommonBody::new(outputs_to_units(&report.outputs)).encode(),
        ),
    };
    Some(encode_message(
        reply_type,
        &request.header.request_ids,
        0,
        request.header.board_node_id,
        &body,
    ))
}

pub fn encode_error_reply(request: &Message<'_>, error: ErrorCode) -> Option<Vec<u8>> {
    if !command_expects_reply(request.header.cmd_type) {
        return None;
    }
    let (reply_type, body) = match request.header.cmd_type {
        CmdType::NodeReset => (CmdType::NodeReset, CommonBody::new(vec![]).encode()),
        CmdType::RustNodeStatus => (CmdType::RustNodeStatus, Vec::new()),
        CmdType::RustDeployBatch => (CmdType::RustDeployBatch, Vec::new()),
        CmdType::RustDeployStream => (CmdType::RustDeployStream, Vec::new()),
        CmdType::RustCachedDeploy => (CmdType::RustCachedDeploy, Vec::new()),
        CmdType::Tensor => (CmdType::Tensor, TensorBody::new(Vec::new()).encode()),
        _ => (CmdType::NodeReply, CommonBody::new(vec![]).encode()),
    };
    Some(encode_message(
        reply_type,
        &request.header.request_ids,
        error as u32,
        request.header.board_node_id,
        &body,
    ))
}

fn outputs_to_units(outputs: &[DmaOutput]) -> Vec<DmaUnit> {
    let mut by_port = BTreeMap::<u32, Vec<u32>>::new();
    for output in outputs {
        by_port
            .entry(output.port)
            .or_default()
            .extend_from_slice(&output.flits);
    }

    by_port
        .into_iter()
        .map(|(port, mut flits)| {
            flits.push(NODE_REPLY_PORT_END);
            DmaUnit::new(port, flits)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{
        encode_message, Payload, RustNodeStatusBody, RustNodeTaskStatus,
        RUST_NODE_STATUS_FORMAT_VERSION, RUST_NODE_STATUS_RECOVERY_REQUIRED,
    };

    fn assert_rebuilds_fixture(fixture: &[u8], request_cmd: CmdType) {
        let captured = Message::parse(fixture).unwrap();
        let Payload::Common(common) = captured.payload().unwrap() else {
            panic!("NodeReply fixture is not a common body");
        };
        let outputs = common
            .units
            .iter()
            .map(|unit| {
                assert_eq!(unit.flits.last(), Some(&NODE_REPLY_PORT_END));
                DmaOutput {
                    port: unit.dma_port,
                    flits: unit.flits[..unit.flits.len() - 1].to_vec(),
                }
            })
            .collect();
        let request_wire = encode_message(
            request_cmd,
            &captured.header.request_ids,
            0,
            captured.header.board_node_id,
            &[],
        );
        let request = Message::parse(&request_wire).unwrap();
        let report = ExecutionReport {
            request_id: request.request_id(),
            task_id: request.task_id(),
            cmd_type: request_cmd,
            outputs,
            response_body: None,
            fired_spike_groups: vec![],
        };

        assert_eq!(encode_success_reply(&request, &report).unwrap(), fixture);
    }

    #[test]
    fn rebuilds_official_empty_reply_byte_for_byte() {
        assert_rebuilds_fixture(
            include_bytes!("../fixtures/node-reply-empty.bin"),
            CmdType::Deploy,
        );
    }

    #[test]
    fn rebuilds_official_spike_reply_byte_for_byte() {
        assert_rebuilds_fixture(
            include_bytes!("../fixtures/node-reply-spike.bin"),
            CmdType::Spk,
        );
    }

    #[test]
    fn tick_length_and_destroy_do_not_reply() {
        assert!(!command_expects_reply(CmdType::SetTickLen));
        assert!(!command_expects_reply(CmdType::Destroy));
        assert!(command_expects_reply(CmdType::NodeReset));
    }

    #[test]
    fn node_reset_reply_echoes_the_official_command_type() {
        let request_wire = encode_message(CmdType::NodeReset, &[1_u64 << 63], 0, 0, &[]);
        let request = Message::parse(&request_wire).unwrap();
        let report = ExecutionReport {
            request_id: request.request_id(),
            task_id: request.task_id(),
            cmd_type: CmdType::NodeReset,
            outputs: vec![],
            response_body: None,
            fired_spike_groups: vec![],
        };

        let reply_wire = encode_success_reply(&request, &report).unwrap();
        let reply = Message::parse(&reply_wire).unwrap();
        assert_eq!(reply.header.cmd_type, CmdType::NodeReset);
        assert_eq!(reply_wire.len(), 44);
    }

    #[test]
    fn rust_node_status_reply_keeps_private_type_and_structured_body() {
        let request_wire = encode_message(CmdType::RustNodeStatus, &[17], 0, 5, &[]);
        let request = Message::parse(&request_wire).unwrap();
        let status = RustNodeStatusBody {
            format_version: RUST_NODE_STATUS_FORMAT_VERSION,
            flags: RUST_NODE_STATUS_RECOVERY_REQUIRED,
            runtime_epoch: 91,
            current_time_parity: 1,
            tasks: vec![RustNodeTaskStatus {
                task_id: 4,
                deploy_commands: 2,
                time_parity: 1,
                sync_target_count: 1,
                deployment_digest: Some([0x5a; 32]),
                tick_length_flits: vec![(2, 0xe000_03e7)],
            }],
        };
        let report = ExecutionReport {
            request_id: request.request_id(),
            task_id: request.task_id(),
            cmd_type: CmdType::RustNodeStatus,
            outputs: vec![],
            response_body: Some(status.encode()),
            fired_spike_groups: vec![],
        };

        assert!(command_expects_reply(CmdType::RustNodeStatus));
        let reply_wire = encode_success_reply(&request, &report).unwrap();
        let reply = Message::parse(&reply_wire).unwrap();
        assert_eq!(reply.header.cmd_type, CmdType::RustNodeStatus);
        assert_eq!(reply.header.request_ids, vec![17]);
        assert_eq!(reply.header.board_node_id, 5);
        assert_eq!(reply.payload().unwrap(), Payload::RustNodeStatus(status));

        let error_wire = encode_error_reply(&request, ErrorCode::StepError).unwrap();
        let error = Message::parse(&error_wire).unwrap();
        assert_eq!(error.header.cmd_type, CmdType::RustNodeStatus);
        assert_eq!(error.header.error_code, ErrorCode::StepError as u32);
        assert!(error.body.is_empty());
    }

    #[test]
    fn tensor_reply_keeps_type_13_and_uses_a_tensor_body() {
        let request_wire = encode_message(
            CmdType::Tensor,
            &[0x0068_0000_0000_0001],
            0,
            0x0001_0002,
            &TensorBody::new(vec![1]).encode(),
        );
        let request = Message::parse(&request_wire).unwrap();
        let response = TensorBody::new(vec![0x1122_3344, 0xaabb_ccdd]);
        let report = ExecutionReport {
            request_id: request.request_id(),
            task_id: request.task_id(),
            cmd_type: CmdType::Tensor,
            outputs: vec![],
            response_body: Some(response.encode()),
            fired_spike_groups: vec![],
        };

        let reply_wire = encode_success_reply(&request, &report).unwrap();
        let reply = Message::parse(&reply_wire).unwrap();
        assert_eq!(reply.header.cmd_type, CmdType::Tensor);
        assert_eq!(reply.header.request_ids, request.header.request_ids);
        assert_eq!(reply.header.board_node_id, request.header.board_node_id);
        assert_eq!(reply.payload().unwrap(), Payload::Tensor(response));

        let error_wire = encode_error_reply(&request, ErrorCode::StepError).unwrap();
        let error = Message::parse(&error_wire).unwrap();
        assert_eq!(error.header.cmd_type, CmdType::Tensor);
        assert_eq!(error.header.error_code, ErrorCode::StepError as u32);
        assert_eq!(
            error.payload().unwrap(),
            Payload::Tensor(TensorBody::new(vec![]))
        );
    }

    #[test]
    fn runtime_failure_uses_official_error_field_and_empty_common_body() {
        let request_wire = encode_message(CmdType::Spk, &[0x0068_0000_0000_0001], 0, 0, &[]);
        let request = Message::parse(&request_wire).unwrap();
        let reply_wire = encode_error_reply(&request, ErrorCode::StepError).unwrap();
        let reply = Message::parse(&reply_wire).unwrap();

        assert_eq!(reply.header.cmd_type, CmdType::NodeReply);
        assert_eq!(reply.header.error_code, ErrorCode::StepError as u32);
        assert_eq!(
            reply.payload().unwrap(),
            Payload::Common(CommonBody::new(vec![]))
        );
        assert_eq!(reply_wire.len(), 44);
    }
}
