use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DmaPhase {
    Deploy,
    TickLength,
    TimeParityAlign,
    Reset,
    Enable,
    Spike { ticks: usize },
    Disable,
    Read,
    Write,
    Tensor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChipSyncPhase {
    BeforeSpike,
    AfterSpike,
}

pub const DMA_TRANSACTION_START: u32 = 0xc000_0001;
pub const DMA_TRANSACTION_END: u32 = 0xc000_0000;
pub const DMA_SWITCH_TIME_STEP: u32 = 0xd800_0000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DmaTransfer {
    pub port: u32,
    pub flits: Arc<[u32]>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DmaOutput {
    pub port: u32,
    pub flits: Vec<u32>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DmaTraceContext {
    pub request_id: Option<u64>,
    pub task_id: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DmaRound {
    pub phase: DmaPhase,
    pub transfers: Vec<DmaTransfer>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DmaError {
    MissingPort(u32),
    InvalidLength {
        port: u32,
        bytes: usize,
    },
    Io {
        operation: &'static str,
        detail: String,
    },
    Timeout {
        port: u32,
    },
    TxTimeout {
        port: u32,
    },
    RxTimeout {
        port: u32,
    },
    Protocol(String),
    Safety(String),
}

impl fmt::Display for DmaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingPort(port) => write!(f, "DMA port {port} is not configured"),
            Self::InvalidLength { port, bytes } => {
                write!(f, "DMA port {port} returned invalid length {bytes}")
            }
            Self::Io { operation, detail } => write!(f, "{operation} failed: {detail}"),
            Self::Timeout { port } => write!(f, "DMA port {port} timed out"),
            Self::TxTimeout { port } => write!(f, "DMA TX on port {port} timed out"),
            Self::RxTimeout { port } => write!(f, "DMA RX on port {port} timed out"),
            Self::Protocol(detail) => write!(f, "DMA protocol error: {detail}"),
            Self::Safety(detail) => write!(f, "DMA safety check failed: {detail}"),
        }
    }
}

impl std::error::Error for DmaError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DmaFaultStage {
    Tx,
    Rx,
    AxiWrite(ChipSyncPhase),
    TimeParityAlign,
    Reset,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DmaFaultKind {
    Timeout,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DmaFault {
    pub stage: DmaFaultStage,
    pub phase: Option<DmaPhase>,
    pub port: Option<u32>,
    pub kind: DmaFaultKind,
}

impl DmaFault {
    pub fn tx_timeout(phase: DmaPhase, port: u32) -> Self {
        Self::transfer(DmaFaultStage::Tx, phase, port, DmaFaultKind::Timeout)
    }

    pub fn rx_timeout(phase: DmaPhase, port: u32) -> Self {
        Self::transfer(DmaFaultStage::Rx, phase, port, DmaFaultKind::Timeout)
    }

    pub fn tx_error(phase: DmaPhase, port: u32) -> Self {
        Self::transfer(DmaFaultStage::Tx, phase, port, DmaFaultKind::Error)
    }

    pub fn rx_error(phase: DmaPhase, port: u32) -> Self {
        Self::transfer(DmaFaultStage::Rx, phase, port, DmaFaultKind::Error)
    }

    pub fn axi_write_error(phase: ChipSyncPhase) -> Self {
        Self {
            stage: DmaFaultStage::AxiWrite(phase),
            phase: None,
            port: None,
            kind: DmaFaultKind::Error,
        }
    }

    pub fn time_parity_error(kind: DmaFaultKind) -> Self {
        Self {
            stage: DmaFaultStage::TimeParityAlign,
            phase: None,
            port: None,
            kind,
        }
    }

    pub fn reset_error(kind: DmaFaultKind) -> Self {
        Self {
            stage: DmaFaultStage::Reset,
            phase: None,
            port: None,
            kind,
        }
    }

    fn transfer(stage: DmaFaultStage, phase: DmaPhase, port: u32, kind: DmaFaultKind) -> Self {
        Self {
            stage,
            phase: Some(phase),
            port: Some(port),
            kind,
        }
    }

    fn matches_transfer(&self, phase: &DmaPhase, transfers: &[DmaTransfer]) -> bool {
        matches!(self.stage, DmaFaultStage::Tx | DmaFaultStage::Rx)
            && self.phase.as_ref() == Some(phase)
            && self
                .port
                .is_some_and(|port| transfers.iter().any(|transfer| transfer.port == port))
    }

    fn error(&self) -> DmaError {
        let port = self.port.unwrap_or_default();
        match (self.stage, self.kind) {
            (DmaFaultStage::Tx, DmaFaultKind::Timeout) => DmaError::TxTimeout { port },
            (DmaFaultStage::Rx, DmaFaultKind::Timeout) => DmaError::RxTimeout { port },
            (DmaFaultStage::Tx, DmaFaultKind::Error) => DmaError::Io {
                operation: "injected DMA TX",
                detail: format!("port {port} reported ERROR"),
            },
            (DmaFaultStage::Rx, DmaFaultKind::Error) => DmaError::Io {
                operation: "injected DMA RX",
                detail: format!("port {port} reported ERROR"),
            },
            (DmaFaultStage::AxiWrite(_), _) => DmaError::Io {
                operation: "injected AXI write",
                detail: "global synchronization register write failed".to_string(),
            },
            (DmaFaultStage::TimeParityAlign, DmaFaultKind::Timeout) => DmaError::Timeout { port },
            (DmaFaultStage::TimeParityAlign, DmaFaultKind::Error) => DmaError::Io {
                operation: "injected time parity alignment",
                detail: "alignment transaction failed".to_string(),
            },
            (DmaFaultStage::Reset, DmaFaultKind::Timeout) => DmaError::Timeout { port },
            (DmaFaultStage::Reset, DmaFaultKind::Error) => DmaError::Io {
                operation: "injected Node reset",
                detail: "hardware reset failed".to_string(),
            },
        }
    }
}

/// One call is one logical round. Transfers in a round must be launched in
/// parallel by hardware backends because Darwin tick synchronization spans ports.
pub trait DmaBackend {
    fn set_trace_context(&mut self, _context: DmaTraceContext) {}

    fn transact(
        &mut self,
        phase: DmaPhase,
        transfers: &[DmaTransfer],
    ) -> Result<Vec<DmaOutput>, DmaError>;

    fn synchronize(&mut self, _phase: ChipSyncPhase) -> Result<(), DmaError> {
        Ok(())
    }

    fn align_time_parity(&mut self) -> Result<(), DmaError>;

    fn reset(&mut self) -> Result<(), DmaError>;
}

#[derive(Debug)]
pub struct FaultInjectDma<B> {
    inner: B,
    pending: VecDeque<DmaFault>,
    injected: Vec<DmaFault>,
}

impl<B> FaultInjectDma<B> {
    pub fn new(inner: B) -> Self {
        Self {
            inner,
            pending: VecDeque::new(),
            injected: Vec::new(),
        }
    }

    pub fn inject_once(&mut self, fault: DmaFault) {
        self.pending.push_back(fault);
    }

    pub fn inner(&self) -> &B {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut B {
        &mut self.inner
    }

    pub fn injected_faults(&self) -> &[DmaFault] {
        &self.injected
    }

    pub fn pending_faults(&self) -> impl Iterator<Item = &DmaFault> {
        self.pending.iter()
    }

    pub fn into_inner(self) -> B {
        self.inner
    }

    fn take_matching(&mut self, predicate: impl Fn(&DmaFault) -> bool) -> Option<DmaError> {
        let index = self.pending.iter().position(predicate)?;
        let fault = self.pending.remove(index)?;
        let error = fault.error();
        self.injected.push(fault);
        Some(error)
    }
}

impl<B: DmaBackend> DmaBackend for FaultInjectDma<B> {
    fn set_trace_context(&mut self, context: DmaTraceContext) {
        self.inner.set_trace_context(context);
    }

    fn transact(
        &mut self,
        phase: DmaPhase,
        transfers: &[DmaTransfer],
    ) -> Result<Vec<DmaOutput>, DmaError> {
        if let Some(error) = self.take_matching(|fault| fault.matches_transfer(&phase, transfers)) {
            return Err(error);
        }
        self.inner.transact(phase, transfers)
    }

    fn synchronize(&mut self, phase: ChipSyncPhase) -> Result<(), DmaError> {
        if let Some(error) = self.take_matching(
            |fault| matches!(fault.stage, DmaFaultStage::AxiWrite(value) if value == phase),
        ) {
            return Err(error);
        }
        self.inner.synchronize(phase)
    }

    fn align_time_parity(&mut self) -> Result<(), DmaError> {
        if let Some(error) =
            self.take_matching(|fault| fault.stage == DmaFaultStage::TimeParityAlign)
        {
            return Err(error);
        }
        self.inner.align_time_parity()
    }

    fn reset(&mut self) -> Result<(), DmaError> {
        if let Some(error) = self.take_matching(|fault| fault.stage == DmaFaultStage::Reset) {
            return Err(error);
        }
        self.inner.reset()
    }
}

#[derive(Debug, Default)]
pub struct MockDma {
    pub rounds: Vec<DmaRound>,
    pub synchronizations: Vec<ChipSyncPhase>,
    pub time_parity_alignments: usize,
    pub resets: usize,
    scripted_transfers: VecDeque<Result<Vec<DmaOutput>, DmaError>>,
    scripted_synchronizations: VecDeque<Result<(), DmaError>>,
    scripted_time_parity_alignments: VecDeque<Result<(), DmaError>>,
    scripted_resets: VecDeque<Result<(), DmaError>>,
}

impl MockDma {
    pub fn script_outputs(&mut self, outputs: Vec<DmaOutput>) {
        self.scripted_transfers.push_back(Ok(outputs));
    }

    pub fn script_transfer_error(&mut self, error: DmaError) {
        self.scripted_transfers.push_back(Err(error));
    }

    pub fn script_synchronization_error(&mut self, error: DmaError) {
        self.scripted_synchronizations.push_back(Err(error));
    }

    pub fn script_time_parity_alignment_error(&mut self, error: DmaError) {
        self.scripted_time_parity_alignments.push_back(Err(error));
    }

    pub fn script_reset_error(&mut self, error: DmaError) {
        self.scripted_resets.push_back(Err(error));
    }
}

impl DmaBackend for MockDma {
    fn transact(
        &mut self,
        phase: DmaPhase,
        transfers: &[DmaTransfer],
    ) -> Result<Vec<DmaOutput>, DmaError> {
        self.rounds.push(DmaRound {
            phase,
            transfers: transfers.to_vec(),
        });
        self.scripted_transfers
            .pop_front()
            .unwrap_or_else(|| Ok(Vec::new()))
    }

    fn synchronize(&mut self, phase: ChipSyncPhase) -> Result<(), DmaError> {
        self.synchronizations.push(phase);
        self.scripted_synchronizations.pop_front().unwrap_or(Ok(()))
    }

    fn align_time_parity(&mut self) -> Result<(), DmaError> {
        self.time_parity_alignments += 1;
        self.scripted_time_parity_alignments
            .pop_front()
            .unwrap_or(Ok(()))
    }

    fn reset(&mut self) -> Result<(), DmaError> {
        self.resets += 1;
        self.scripted_resets.pop_front().unwrap_or(Ok(()))
    }
}
