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
    let (control_tx, control_rx) = mpsc::sync_channel::<serde_json::Value>(32);
    let (frame_tx, frame_rx) = mpsc::sync_channel::<FrameOutput>(1);
    let writer = std::thread::spawn(move || output_writer(control_rx, frame_rx, output_ack_rx));
    let mut awaiting_full_frame = false;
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
                if queue_frame(&frame_tx, &mut awaiting_full_frame, frame) {
                    liveness.send(&ClientMessage::TerminalSessionResync)?;
                }
            }
            Ok(ServerMessage::TerminalSessionReady {
                mode,
                effective_lease_ms,
            }) => {
                acquired = true;
                if let Some(lease_ms) = effective_lease_ms {
                    liveness.set_effective_lease(lease_ms);
                }
                let _ = control_tx.send(serde_json::json!({
                    "type": "terminal.ready",
                    "mode": mode,
                    "lease_ms": effective_lease_ms,
                }));
                if let Some(frame) = frame_before_ready.take() {
                    if queue_frame(&frame_tx, &mut awaiting_full_frame, frame) {
                        liveness.send(&ClientMessage::TerminalSessionResync)?;
                    }
                }
            }
            Ok(ServerMessage::TerminalSessionHeartbeatAck { nonce }) => {
                let _ = control_tx.send(serde_json::json!({
                    "type": "terminal.heartbeat_ack",
                    "nonce": nonce,
                }));
            }
            Ok(ServerMessage::TerminalSessionClosed { code, reason }) => {
                let _ = control_tx.send(serde_json::json!({
                    "type": "terminal.closed",
                    "code": code,
                    "reason": reason,
                }));
                break Ok(());
            }
            Ok(ServerMessage::ServerShutdown { reason }) => {
                let _ = control_tx.send(serde_json::json!({
                    "type": "terminal.closed",
                    "reason": reason,
                }));
                break Ok(());
            }
            Ok(ServerMessage::Graphics { .. }) => {}
            Ok(_) => {}
            Err(protocol::FramingError::UnexpectedEof) => break Ok(()),
            Err(error) => break Err(io::Error::other(error.to_string())),
        }
    };
    drop(control_tx);
    drop(frame_tx);
    let writer_result = writer
        .join()
        .map_err(|_| io::Error::other("terminal session stdout writer panicked"));
    result.and(writer_result)
}

fn queue_frame(
    frame_tx: &mpsc::SyncSender<FrameOutput>,
    awaiting_full_frame: &mut bool,
    frame: FrameOutput,
) -> bool {
    if *awaiting_full_frame && !frame.full {
        return false;
    }
    let full = frame.full;
    match frame_tx.try_send(frame) {
        Ok(()) => {
            if full {
                *awaiting_full_frame = false;
            }
            false
        }
        Err(mpsc::TrySendError::Full(_)) => {
            let request_resync = !*awaiting_full_frame;
            *awaiting_full_frame = true;
            request_resync
        }
        Err(mpsc::TrySendError::Disconnected(_)) => false,
    }
}

fn output_writer(
    control_rx: mpsc::Receiver<serde_json::Value>,
    frame_rx: mpsc::Receiver<FrameOutput>,
    output_ack_rx: mpsc::Receiver<OutputAck>,
) {
    let mut stdout = io::stdout().lock();
    output_writer_to(&mut stdout, control_rx, frame_rx, output_ack_rx);
}

fn output_writer_to(
    stdout: &mut impl Write,
    control_rx: mpsc::Receiver<serde_json::Value>,
    frame_rx: mpsc::Receiver<FrameOutput>,
    output_ack_rx: mpsc::Receiver<OutputAck>,
) {
    loop {
        while let Ok(control) = control_rx.try_recv() {
            if write_json_line(&mut *stdout, &control).is_err() {
                return;
            }
        }
        let frame = match frame_rx.recv_timeout(Duration::from_millis(10)) {
            Ok(frame) => frame,
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                while let Ok(control) = control_rx.try_recv() {
                    if write_json_line(&mut *stdout, &control).is_err() {
                        return;
                    }
                }
                return;
            }
        };
        while let Ok(control) = control_rx.try_recv() {
            if write_json_line(&mut *stdout, &control).is_err() {
                return;
            }
        }
        if write_frame(&mut *stdout, &control_rx, &output_ack_rx, frame).is_err() {
            return;
        }
    }
}

fn write_frame(
    stdout: &mut impl Write,
    control_rx: &mpsc::Receiver<serde_json::Value>,
    output_ack_rx: &mpsc::Receiver<OutputAck>,
    frame: FrameOutput,
) -> io::Result<()> {
    if frame.bytes.len() > MAX_FRAME_SIZE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "terminal frame exceeds limit",
        ));
    }
    write_json_line(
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
        while let Ok(control) = control_rx.try_recv() {
            write_json_line(stdout, &control)?;
        }
        write_json_line(
            stdout,
            &serde_json::json!({
                "type": "terminal.frame.chunk",
                "seq": frame.seq,
                "index": index,
                "bytes": B64.encode(chunk),
            }),
        )?;
        wait_for_output_ack(stdout, control_rx, output_ack_rx, frame.seq, index)?;
    }
    write_json_line(
        stdout,
        &serde_json::json!({ "type": "terminal.frame.end", "seq": frame.seq }),
    )
}

fn wait_for_output_ack(
    stdout: &mut impl Write,
    control_rx: &mpsc::Receiver<serde_json::Value>,
    output_ack_rx: &mpsc::Receiver<OutputAck>,
    seq: u64,
    index: usize,
) -> io::Result<()> {
    loop {
        loop {
            match control_rx.try_recv() {
                Ok(control) => write_json_line(stdout, &control)?,
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => {
                    return Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "terminal session control output closed",
                    ));
                }
            }
        }
        match output_ack_rx.recv_timeout(Duration::from_millis(10)) {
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
