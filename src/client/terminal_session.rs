use std::io::{self, Write};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use interprocess::local_socket::traits::Stream as _;
use serde::Deserialize;

use crate::ipc::LocalStream;
use crate::protocol::{
    self, ClientMessage, ServerMessage, TerminalFrame, TerminalSessionCloseCode, MAX_FRAME_SIZE,
    MAX_GRAPHICS_FRAME_SIZE,
};

const FRAME_CHUNK_BYTES: usize = 16 * 1024;
const MIN_LEASE: Duration = Duration::from_secs(10);
const MAX_LEASE: Duration = Duration::from_secs(5 * 60);
const OUTPUT_ACK_TIMEOUT: Duration = Duration::from_secs(4);
const OUTPUT_WRITE_TIMEOUT: Duration = Duration::from_secs(8);

mod output_mailbox;

use output_mailbox::{FrameDisposition, OutputItem, OutputMailbox};

#[derive(Clone)]
pub(super) struct SessionLiveness {
    writer: Arc<Mutex<LocalStream>>,
    last_heartbeat: Arc<Mutex<Instant>>,
    lease: Arc<Mutex<Duration>>,
}

impl SessionLiveness {
    pub(super) fn new(stream: LocalStream, requested_ms: u64) -> Self {
        let requested = Duration::from_millis(requested_ms).clamp(MIN_LEASE, MAX_LEASE);
        let _ = stream.set_send_timeout(Some(Duration::from_millis(100)));
        Self {
            writer: Arc::new(Mutex::new(stream)),
            last_heartbeat: Arc::new(Mutex::new(Instant::now())),
            lease: Arc::new(Mutex::new(requested)),
        }
    }

    pub(super) fn received_heartbeat(&self) {
        *lock(&self.last_heartbeat) = Instant::now();
    }

    fn set_effective_lease(&self, lease_ms: u64) {
        *lock(&self.lease) = Duration::from_millis(lease_ms).clamp(MIN_LEASE, MAX_LEASE);
    }

    pub(super) fn send(&self, message: &ClientMessage) -> io::Result<()> {
        protocol::write_message(&mut *lock(&self.writer), message)
            .map_err(|error| io::Error::other(error.to_string()))
    }

    pub(super) fn best_effort_send(&self, message: &ClientMessage) {
        let Ok(mut writer) = self.writer.try_lock() else {
            return;
        };
        let _ = protocol::write_message(&mut *writer, message);
    }

    pub(super) fn spawn_watchdog(&self) {
        let state = self.clone();
        std::thread::spawn(move || loop {
            std::thread::sleep(Duration::from_millis(250));
            let elapsed = lock(&state.last_heartbeat).elapsed();
            if elapsed < *lock(&state.lease) {
                continue;
            }
            state.best_effort_send(&ClientMessage::TerminalSessionDetach {
                code: TerminalSessionCloseCode::HelperHeartbeatExpired,
            });
            std::process::exit(0);
        });
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[derive(Clone, Default)]
struct OutputSupervisor {
    deadline: Arc<Mutex<Option<Instant>>>,
}

impl OutputSupervisor {
    fn write_json_line(
        &self,
        stdout: &mut impl Write,
        value: &serde_json::Value,
    ) -> io::Result<()> {
        *lock(&self.deadline) = Some(Instant::now() + OUTPUT_WRITE_TIMEOUT);
        let result = write_json_line(stdout, value);
        *lock(&self.deadline) = None;
        result
    }

    fn spawn_watchdog(&self, liveness: SessionLiveness) {
        let state = self.clone();
        std::thread::spawn(move || loop {
            std::thread::sleep(Duration::from_millis(100));
            let expired = lock(&state.deadline).is_some_and(|deadline| Instant::now() >= deadline);
            if !expired {
                continue;
            }
            liveness.best_effort_send(&ClientMessage::TerminalSessionDetach {
                code: TerminalSessionCloseCode::HelperOutputStalled,
            });
            std::process::exit(1);
        });
    }
}

struct FrameOutput {
    seq: u64,
    width: u16,
    height: u16,
    full: bool,
    bytes: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct OutputAck {
    seq: u64,
    index: usize,
}

#[derive(Deserialize)]
struct OutputAckEnvelope {
    #[serde(rename = "type")]
    kind: String,
    seq: u64,
    index: usize,
}

pub(super) fn output_ack_from_json(raw: &str) -> Option<OutputAck> {
    let envelope: OutputAckEnvelope = serde_json::from_str(raw).ok()?;
    (envelope.kind == "terminal.output_ack").then_some(OutputAck {
        seq: envelope.seq,
        index: envelope.index,
    })
}

impl From<TerminalFrame> for FrameOutput {
    fn from(frame: TerminalFrame) -> Self {
        Self {
            seq: frame.seq,
            width: frame.width,
            height: frame.height,
            full: frame.full,
            bytes: frame.bytes,
        }
    }
}

pub(super) fn write_leased_output(
    mut stream: LocalStream,
    liveness: SessionLiveness,
    output_ack_rx: mpsc::Receiver<OutputAck>,
) -> io::Result<()> {
    let mailbox = OutputMailbox::shared();
    let output_supervisor = OutputSupervisor::default();
    output_supervisor.spawn_watchdog(liveness.clone());
    let writer_mailbox = Arc::clone(&mailbox);
    let writer_liveness = liveness.clone();
    let writer_supervisor = output_supervisor.clone();
    let writer = std::thread::spawn(move || {
        let result = output_writer(writer_mailbox, output_ack_rx, writer_supervisor);
        if result.is_err() {
            writer_liveness.best_effort_send(&ClientMessage::TerminalSessionDetach {
                code: TerminalSessionCloseCode::HelperOutputStalled,
            });
            std::process::exit(1);
        }
        result
    });
    let mut acquired = false;
    let mut frame_before_ready: Option<FrameOutput> = None;

    let result = loop {
        match protocol::read_message(&mut stream, MAX_GRAPHICS_FRAME_SIZE) {
            Ok(ServerMessage::Terminal(frame)) => {
                let frame = FrameOutput::from(frame);
                if !acquired {
                    frame_before_ready = Some(frame);
                    continue;
                }
                if mailbox.push_frame(frame) == FrameDisposition::RequestResync {
                    liveness.send(&ClientMessage::TerminalSessionResync)?;
                }
            }
            Ok(ServerMessage::TerminalSessionReady {
                mode,
                effective_lease_ms,
                claim_token,
            }) => {
                acquired = true;
                if let Some(lease_ms) = effective_lease_ms {
                    liveness.set_effective_lease(lease_ms);
                }
                if !mailbox.push_control(serde_json::json!({
                    "type": "terminal.ready",
                    "mode": mode,
                    "lease_ms": effective_lease_ms,
                    "claim_token": claim_token,
                })) {
                    break Err(io::Error::other(
                        "terminal session control output queue is full",
                    ));
                }
                if let Some(frame) = frame_before_ready.take() {
                    if mailbox.push_frame(frame) == FrameDisposition::RequestResync {
                        liveness.send(&ClientMessage::TerminalSessionResync)?;
                    }
                }
            }
            Ok(ServerMessage::TerminalSessionHeartbeatAck { nonce }) => {
                if !mailbox.push_control(serde_json::json!({
                    "type": "terminal.heartbeat_ack",
                    "nonce": nonce,
                })) {
                    break Err(io::Error::other(
                        "terminal session control output queue is full",
                    ));
                }
            }
            Ok(ServerMessage::TerminalSessionClosed { code, reason }) => {
                if !mailbox.push_control(serde_json::json!({
                    "type": "terminal.closed",
                    "code": code,
                    "reason": reason,
                })) {
                    break Err(io::Error::other(
                        "terminal session control output queue is full",
                    ));
                }
                break Ok(());
            }
            Ok(ServerMessage::ServerShutdown { reason }) => {
                if !mailbox.push_control(serde_json::json!({
                    "type": "terminal.closed",
                    "reason": reason,
                })) {
                    break Err(io::Error::other(
                        "terminal session control output queue is full",
                    ));
                }
                break Ok(());
            }
            Ok(ServerMessage::Graphics { .. }) => {}
            Ok(_) => {}
            Err(protocol::FramingError::UnexpectedEof) => break Ok(()),
            Err(error) => break Err(io::Error::other(error.to_string())),
        }
    };
    mailbox.close();
    let writer_result = writer
        .join()
        .map_err(|_| io::Error::other("terminal session stdout writer panicked"))?;
    result.and(writer_result)
}

fn output_writer(
    mailbox: Arc<OutputMailbox>,
    output_ack_rx: mpsc::Receiver<OutputAck>,
    output_supervisor: OutputSupervisor,
) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    output_writer_to(&mut stdout, mailbox, output_ack_rx, &output_supervisor)
}

fn output_writer_to(
    stdout: &mut impl Write,
    mailbox: Arc<OutputMailbox>,
    output_ack_rx: mpsc::Receiver<OutputAck>,
    output_supervisor: &OutputSupervisor,
) -> io::Result<()> {
    loop {
        match mailbox.next() {
            OutputItem::Control(control) => {
                output_supervisor.write_json_line(stdout, &control)?;
            }
            OutputItem::Frame(frame) => {
                write_frame(stdout, &mailbox, &output_ack_rx, output_supervisor, frame)?;
            }
            OutputItem::Closed => {
                while let Some(control) = mailbox.try_control() {
                    output_supervisor.write_json_line(stdout, &control)?;
                }
                return Ok(());
            }
        }
    }
}

fn write_frame(
    stdout: &mut impl Write,
    mailbox: &OutputMailbox,
    output_ack_rx: &mpsc::Receiver<OutputAck>,
    output_supervisor: &OutputSupervisor,
    frame: FrameOutput,
) -> io::Result<()> {
    if frame.bytes.len() > MAX_FRAME_SIZE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "terminal frame exceeds limit",
        ));
    }
    output_supervisor.write_json_line(
        stdout,
        &serde_json::json!({
            "type": "terminal.frame.start",
            "seq": frame.seq,
            "width": frame.width,
            "height": frame.height,
            "full": frame.full,
            "total_bytes": frame.bytes.len(),
        }),
    )?;
    for (index, chunk) in frame.bytes.chunks(FRAME_CHUNK_BYTES).enumerate() {
        while let Some(control) = mailbox.try_control() {
            output_supervisor.write_json_line(stdout, &control)?;
        }
        output_supervisor.write_json_line(
            stdout,
            &serde_json::json!({
                "type": "terminal.frame.chunk",
                "seq": frame.seq,
                "index": index,
                "bytes": B64.encode(chunk),
            }),
        )?;
        wait_for_output_ack(
            stdout,
            mailbox,
            output_ack_rx,
            output_supervisor,
            frame.seq,
            index,
            OUTPUT_ACK_TIMEOUT,
        )?;
    }
    output_supervisor.write_json_line(
        stdout,
        &serde_json::json!({ "type": "terminal.frame.end", "seq": frame.seq }),
    )
}

fn wait_for_output_ack(
    stdout: &mut impl Write,
    mailbox: &OutputMailbox,
    output_ack_rx: &mpsc::Receiver<OutputAck>,
    output_supervisor: &OutputSupervisor,
    seq: u64,
    index: usize,
    timeout: Duration,
) -> io::Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        while let Some(control) = mailbox.try_control() {
            output_supervisor.write_json_line(stdout, &control)?;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "terminal session output acknowledgement timed out",
            ));
        }
        match output_ack_rx.recv_timeout(remaining.min(Duration::from_millis(50))) {
            Ok(ack) if ack.seq == seq && ack.index == index => return Ok(()),
            Ok(_) | Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "terminal session output acknowledgements closed",
                ));
            }
        }
    }
}

fn write_json_line(stdout: &mut impl Write, value: &serde_json::Value) -> io::Result<()> {
    serde_json::to_writer(&mut *stdout, value)?;
    stdout.write_all(b"\n")?;
    stdout.flush()
}

#[cfg(test)]
mod tests;
