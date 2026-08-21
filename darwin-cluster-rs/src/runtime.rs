use std::thread;
use std::time::{Duration, Instant};

use darwin_node::protocol::{encode_message, CmdType, Message, Payload};
use darwin_node::reply::command_expects_reply;
use darwin_node::trace::{emit, TraceEvent};

use crate::bundle::Bundle;
use crate::output::decode_spike_reply;
use crate::{invalid_data, invalid_input, Result};

pub trait NodeTransport {
    fn transact(&mut self, request_wire: &[u8]) -> Result<Option<Vec<u8>>>;

    fn transact_many(&mut self, request_wires: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
        request_wires
            .iter()
            .map(|wire| self.transact(wire))
            .collect()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeState {
    New,
    Deployed,
    Released,
}

#[derive(Clone, Debug)]
pub struct InferenceResult {
    pub spk_id: u32,
    pub request_id: u64,
    pub output_ticks: Vec<Vec<u64>>,
    pub spike_reply: Vec<u8>,
    pub read_reply: Option<Vec<u8>>,
}

#[derive(Debug)]
pub(crate) struct PreparedInference {
    pub(crate) spk_id: u32,
    pub(crate) request_id: u64,
    pub(crate) tick_count: usize,
    pub(crate) spike_wire: Vec<u8>,
    pub(crate) read_wire: Option<Vec<u8>>,
}

pub struct ClusterRuntime<T> {
    bundle: Bundle,
    transport: T,
    state: RuntimeState,
    next_request_counter: u32,
    next_spk_id: u32,
}

impl<T: NodeTransport> ClusterRuntime<T> {
    pub fn new(bundle: Bundle, transport: T) -> Self {
        Self {
            bundle,
            transport,
            state: RuntimeState::New,
            next_request_counter: 1,
            next_spk_id: 1,
        }
    }

    pub fn state(&self) -> RuntimeState {
        self.state
    }

    pub fn bundle(&self) -> &Bundle {
        &self.bundle
    }

    pub fn deploy(&mut self) -> Result<()> {
        self.deploy_with_tick_len(0)
    }

    pub fn deploy_with_tick_len(&mut self, tick_len_ms: u32) -> Result<()> {
        self.deploy_inner(tick_len_ms, true)
    }

    /// Deploys another task after the shared Node has already completed Type 9 initialization.
    pub fn deploy_on_initialized_node(&mut self, tick_len_ms: u32) -> Result<()> {
        self.deploy_inner(tick_len_ms, false)
    }

    fn deploy_inner(&mut self, tick_len_ms: u32, reset_node: bool) -> Result<()> {
        Self::deploy_batch(std::slice::from_mut(self), &[tick_len_ms], reset_node)
    }

    /// Deploys independent tasks in part-index waves over one shared Node transport.
    ///
    /// State is committed only after every Deploy and tick-length command succeeds. Hardware may
    /// already be partially written when this returns an error, so the caller must retain its
    /// existing board-recovery fence.
    pub(crate) fn deploy_batch(
        runtimes: &mut [Self],
        tick_lengths_ms: &[u32],
        reset_node: bool,
    ) -> Result<()> {
        if runtimes.is_empty() {
            return Err(invalid_input("deploy batch cannot be empty"));
        }
        if runtimes.len() != tick_lengths_ms.len() {
            return Err(invalid_input(format!(
                "deploy batch has {} runtimes but {} tick lengths",
                runtimes.len(),
                tick_lengths_ms.len()
            )));
        }

        let board_node_id = runtimes[0].bundle.manifest.board_node_id;
        let mut task_ids = std::collections::BTreeSet::new();
        for runtime in runtimes.iter() {
            if runtime.state != RuntimeState::New {
                return Err(invalid_input(format!(
                    "deploy requires New state, task {} is {:?}",
                    runtime.bundle.manifest.task_id, runtime.state
                )));
            }
            if runtime.bundle.manifest.board_node_id != board_node_id {
                return Err(invalid_input(
                    "deploy batch cannot span multiple board_node_id values",
                ));
            }
            if !task_ids.insert(runtime.bundle.manifest.task_id) {
                return Err(invalid_input(format!(
                    "deploy batch contains duplicate task {}",
                    runtime.bundle.manifest.task_id
                )));
            }
        }

        if reset_node {
            let node_reset = runtimes[0].bundle.manifest.commands.node_reset.clone();
            runtimes[0].send_static(&node_reset)?;
        }

        let mut deploy_wires = runtimes
            .iter()
            .map(|runtime| {
                runtime
                    .bundle
                    .manifest
                    .commands
                    .deploy
                    .iter()
                    .map(|path| runtime.bundle.read_command(path))
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .map(Vec::into_iter)
            .collect::<Vec<_>>();
        if runtimes.len() == 1 {
            let wires = deploy_wires[0].by_ref().collect::<Vec<_>>();
            runtimes[0].send_wires(&wires)?;
        } else {
            loop {
                let wave = deploy_wires
                    .iter_mut()
                    .filter_map(Iterator::next)
                    .collect::<Vec<_>>();
                if wave.is_empty() {
                    break;
                }
                runtimes[0].send_wires(&wave)?;
            }
        }

        if runtimes.len() == 1 {
            runtimes[0].send_tick_len(tick_lengths_ms[0], None)?;
        } else {
            let tick_wires = runtimes
                .iter()
                .zip(tick_lengths_ms)
                .map(|(runtime, tick_len_ms)| runtime.tick_len_wire(*tick_len_ms, None))
                .collect::<Result<Vec<_>>>()?;
            runtimes[0].send_wires(&tick_wires)?;
        }
        thread::sleep(Duration::from_millis(100));
        for runtime in runtimes {
            runtime.state = RuntimeState::Deployed;
        }
        Ok(())
    }

    pub fn set_tick_len(&mut self, tick_len_ms: u32) -> Result<()> {
        if self.state != RuntimeState::Deployed {
            return Err(invalid_input(format!(
                "set_tick_len requires Deployed state, current state is {:?}",
                self.state
            )));
        }
        let counter = self.take_request_counter();
        self.send_tick_len(tick_len_ms, Some(counter))?;
        Ok(())
    }

    pub fn infer(&mut self, ticks: &[Vec<u64>]) -> Result<InferenceResult> {
        let prepared = self.prepare_inference(ticks)?;
        let spike_reply = self
            .send_wire(&prepared.spike_wire)?
            .ok_or_else(|| invalid_data("SPK command returned no reply"))?;
        let output_ticks = self.decode_prepared_spike(&prepared, &spike_reply)?;
        let read_reply = match &prepared.read_wire {
            Some(read) => Some(
                self.send_wire(read)?
                    .ok_or_else(|| invalid_data("READ command returned no reply"))?,
            ),
            None => None,
        };
        Ok(Self::complete_prepared_inference(
            prepared,
            output_ticks,
            spike_reply,
            read_reply,
        ))
    }

    pub(crate) fn prepare_inference(&mut self, ticks: &[Vec<u64>]) -> Result<PreparedInference> {
        if self.state != RuntimeState::Deployed {
            return Err(invalid_input(format!(
                "infer requires Deployed state, current state is {:?}",
                self.state
            )));
        }
        let spike_counter = self.take_request_counter();
        let spike_template = self
            .bundle
            .read_command(&self.bundle.manifest.commands.spike_template)?;
        let spike_request_id = request_id_with_counter(&spike_template, spike_counter)?;
        let encode_started = Instant::now();
        let spike = self
            .bundle
            .generate_spike_message_exact(ticks, spike_request_id)?;
        emit(
            TraceEvent::new("cluster", "spike_encode")
                .request_id(Some(spike_request_id))
                .task_id(Some(self.bundle.manifest.task_id))
                .command("Spk")
                .duration(encode_started)
                .output_bytes(spike.len())
                .ticks(ticks.len()),
        );
        let read_wire = if let Some(path) = self.bundle.manifest.commands.inference_read.clone() {
            let read_counter = self.take_request_counter();
            Some(self.read_with_counter(&path, read_counter)?)
        } else {
            None
        };
        let spk_id = self.next_spk_id;
        self.next_spk_id = self.next_spk_id.checked_add(1).unwrap_or(1);
        Ok(PreparedInference {
            spk_id,
            request_id: spike_request_id,
            tick_count: ticks.len(),
            spike_wire: spike,
            read_wire,
        })
    }

    pub(crate) fn decode_prepared_spike(
        &self,
        prepared: &PreparedInference,
        spike_reply: &[u8],
    ) -> Result<Vec<Vec<u64>>> {
        let decode_started = Instant::now();
        let output_ticks =
            decode_spike_reply(spike_reply, &self.bundle.output_map, prepared.tick_count)?;
        emit(
            TraceEvent::new("cluster", "spike_decode")
                .request_id(Some(prepared.request_id))
                .task_id(Some(self.bundle.manifest.task_id))
                .command("Spk")
                .duration(decode_started)
                .input_bytes(spike_reply.len())
                .output_events(output_ticks.iter().map(Vec::len).sum())
                .ticks(output_ticks.len()),
        );
        Ok(output_ticks)
    }

    pub(crate) fn complete_prepared_inference(
        prepared: PreparedInference,
        output_ticks: Vec<Vec<u64>>,
        spike_reply: Vec<u8>,
        read_reply: Option<Vec<u8>>,
    ) -> InferenceResult {
        InferenceResult {
            spk_id: prepared.spk_id,
            request_id: prepared.request_id,
            output_ticks,
            spike_reply,
            read_reply,
        }
    }

    pub fn reset_cores(&mut self) -> Result<()> {
        self.send_dynamic_command(
            RuntimeState::Deployed,
            self.bundle.manifest.commands.inference_reset.clone(),
        )
    }

    pub fn write_initial_state(&mut self) -> Result<()> {
        self.send_dynamic_command(
            RuntimeState::Deployed,
            self.bundle.manifest.commands.inference_write.clone(),
        )
    }

    pub fn release(&mut self) -> Result<()> {
        if self.state != RuntimeState::Deployed {
            return Err(invalid_input(format!(
                "release requires Deployed state, current state is {:?}",
                self.state
            )));
        }
        let write_counter = self.take_request_counter();
        let release_write =
            self.read_with_counter(&self.bundle.manifest.commands.release_write, write_counter)?;
        self.send_wire(&release_write)?;
        let destroy = self.bundle.manifest.commands.destroy.clone();
        self.send_static(&destroy)?;
        thread::sleep(Duration::from_millis(250));
        self.state = RuntimeState::Released;
        Ok(())
    }

    pub fn into_transport(self) -> T {
        self.transport
    }

    fn send_static(&mut self, path: &str) -> Result<Option<Vec<u8>>> {
        let wire = self.bundle.read_command(path)?;
        self.send_wire(&wire)
    }

    fn send_tick_len(
        &mut self,
        tick_len_ms: u32,
        request_counter: Option<u32>,
    ) -> Result<Option<Vec<u8>>> {
        let wire = self.tick_len_wire(tick_len_ms, request_counter)?;
        self.send_wire(&wire)
    }

    fn tick_len_wire(&self, tick_len_ms: u32, request_counter: Option<u32>) -> Result<Vec<u8>> {
        let template = self
            .bundle
            .read_command(&self.bundle.manifest.commands.set_tick_len)?;
        rewrite_tick_len(&template, tick_len_ms, request_counter)
    }

    fn send_wire(&mut self, wire: &[u8]) -> Result<Option<Vec<u8>>> {
        let request = Message::parse(wire)?;
        let reply = self.transport.transact(wire)?;
        if command_expects_reply(request.header.cmd_type) != reply.is_some() {
            return Err(invalid_data(format!(
                "transport reply presence does not match {:?} semantics",
                request.header.cmd_type
            )));
        }
        Ok(reply)
    }

    pub(crate) fn send_wires(&mut self, wires: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
        let commands = wires
            .iter()
            .map(|wire| Ok(Message::parse(wire)?.header.cmd_type))
            .collect::<Result<Vec<_>>>()?;
        let replies = self.transport.transact_many(wires)?;
        if replies.len() != wires.len() {
            return Err(invalid_data(format!(
                "transport returned {} batch entries for {} requests",
                replies.len(),
                wires.len()
            )));
        }
        for (command, reply) in commands.into_iter().zip(&replies) {
            if command_expects_reply(command) != reply.is_some() {
                return Err(invalid_data(format!(
                    "transport reply presence does not match {command:?} semantics"
                )));
            }
        }
        Ok(replies)
    }

    fn read_with_counter(&self, path: &str, counter: u32) -> Result<Vec<u8>> {
        let template = self.bundle.read_command(path)?;
        rewrite_request_counter(&template, counter)
    }

    fn send_dynamic_command(&mut self, required: RuntimeState, path: String) -> Result<()> {
        if self.state != required {
            return Err(invalid_input(format!(
                "command requires {required:?} state, current state is {:?}",
                self.state
            )));
        }
        let counter = self.take_request_counter();
        let wire = self.read_with_counter(&path, counter)?;
        self.send_wire(&wire)?;
        Ok(())
    }

    fn take_request_counter(&mut self) -> u32 {
        let value = self.next_request_counter;
        self.next_request_counter = self.next_request_counter.wrapping_add(1);
        value
    }
}

pub fn tick_length_flit(tick_len_ms: u32) -> Result<u32> {
    if tick_len_ms == 0 {
        return Err(invalid_input(
            "tick length 0 selects the bundle default and has no standalone flit",
        ));
    }
    let cycles = tick_len_ms
        .checked_mul(50_000)
        .and_then(|value| value.checked_sub(1))
        .ok_or_else(|| invalid_input(format!("tick length {tick_len_ms} ms overflows")))?;
    if cycles > 0x1fff_ffff {
        return Err(invalid_input(format!(
            "tick length {tick_len_ms} ms exceeds the 29-bit hardware field"
        )));
    }
    Ok(cycles | 0xe000_0000)
}

pub fn rewrite_tick_len(
    template_wire: &[u8],
    tick_len_ms: u32,
    request_counter: Option<u32>,
) -> Result<Vec<u8>> {
    let message = Message::parse(template_wire)?;
    if message.header.cmd_type != CmdType::SetTickLen {
        return Err(invalid_data("tick-length template is not Type 5"));
    }
    let Payload::Common(mut common) = message.payload()? else {
        return Err(invalid_data("tick-length template has no common body"));
    };
    if common.units.is_empty() || common.units.iter().any(|unit| unit.flits.len() != 1) {
        return Err(invalid_data(
            "tick-length template requires one flit on every DMA unit",
        ));
    }
    if tick_len_ms != 0 {
        let flit = tick_length_flit(tick_len_ms)?;
        for unit in &mut common.units {
            unit.flits[0] = flit;
        }
    }
    let request_ids = match request_counter {
        Some(counter) => {
            if message.header.request_ids.len() != 1 {
                return Err(invalid_data(
                    "tick-length template requires exactly one request ID",
                ));
            }
            vec![request_id_with_counter(template_wire, counter)?]
        }
        None => message.header.request_ids.clone(),
    };
    Ok(encode_message(
        CmdType::SetTickLen,
        &request_ids,
        message.header.error_code,
        message.header.board_node_id,
        &common.encode(),
    ))
}

pub fn request_id_with_counter(template_wire: &[u8], counter: u32) -> Result<u64> {
    let message = Message::parse(template_wire)?;
    let request_id = message
        .request_id()
        .ok_or_else(|| invalid_data("template has no request ID"))?;
    Ok((request_id & 0xffff_ffff_0000_0000) | u64::from(counter))
}

pub fn rewrite_request_counter(template_wire: &[u8], counter: u32) -> Result<Vec<u8>> {
    let message = Message::parse(template_wire)?;
    if message.header.request_ids.len() != 1 {
        return Err(invalid_data(format!(
            "template requires exactly one request ID, got {}",
            message.header.request_ids.len()
        )));
    }
    let request_id = request_id_with_counter(template_wire, counter)?;
    Ok(encode_message(
        message.header.cmd_type,
        &[request_id],
        message.header.error_code,
        message.header.board_node_id,
        message.body,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use darwin_node::protocol::{CommonBody, DmaUnit};

    #[test]
    fn rewrites_only_the_low_request_counter() {
        let template = encode_message(
            CmdType::Reset,
            &[0x0004_0100_ffff_ffff],
            0,
            0,
            &[1, 2, 3, 4],
        );
        let rewritten = rewrite_request_counter(&template, 7).unwrap();
        let message = Message::parse(&rewritten).unwrap();

        assert_eq!(message.request_id(), Some(0x0004_0100_0000_0007));
        assert_eq!(message.body, [1, 2, 3, 4]);
    }

    #[test]
    fn rewrites_tick_length_and_preserves_dma_ports() {
        let body = CommonBody::new(vec![
            DmaUnit::new(2, vec![0xe000_c34f]),
            DmaUnit::new(3, vec![0xe000_c34f]),
        ]);
        let template = encode_message(
            CmdType::SetTickLen,
            &[0x0004_0000_ffff_ffff],
            0,
            0,
            &body.encode(),
        );
        let rewritten = rewrite_tick_len(&template, 3, Some(9)).unwrap();
        let message = Message::parse(&rewritten).unwrap();
        let Payload::Common(common) = message.payload().unwrap() else {
            panic!("expected common payload");
        };

        assert_eq!(message.request_id(), Some(0x0004_0000_0000_0009));
        assert_eq!(common.units[0].dma_port, 2);
        assert_eq!(common.units[1].dma_port, 3);
        assert_eq!(common.units[0].flits, [0xe002_49ef]);
        assert_eq!(common.units[1].flits, [0xe002_49ef]);
    }

    #[test]
    fn zero_tick_length_uses_bundle_default() {
        let body = CommonBody::new(vec![DmaUnit::new(2, vec![0xe000_c34f])]);
        let template = encode_message(
            CmdType::SetTickLen,
            &[0x0004_0000_0000_0000],
            0,
            0,
            &body.encode(),
        );

        assert_eq!(rewrite_tick_len(&template, 0, None).unwrap(), template);
    }
}
