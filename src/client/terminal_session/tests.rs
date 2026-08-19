use super::*;

fn acknowledgements(seq: u64, count: usize) -> mpsc::Receiver<OutputAck> {
    let (tx, rx) = mpsc::channel();
    for index in 0..count {
        tx.send(OutputAck { seq, index }).unwrap();
    }
    rx
}

fn kinds(out: &[u8]) -> Vec<String> {
    out.split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| {
            serde_json::from_slice::<serde_json::Value>(line).unwrap()["type"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect()
}

#[test]
fn frame_chunks_never_exceed_the_interruptible_bound() {
    let frame = FrameOutput {
        seq: 1,
        width: 80,
        height: 24,
        full: true,
        bytes: vec![b'x'; FRAME_CHUNK_BYTES * 2 + 1],
    };
    let (_tx, control_rx) = mpsc::channel();
    let mut out = Vec::new();
    write_frame(&mut out, &control_rx, &acknowledgements(1, 3), frame).unwrap();
    assert_eq!(
        kinds(&out)
            .iter()
            .filter(|kind| kind.as_str() == "terminal.frame.chunk")
            .count(),
        3
    );
}

#[test]
fn control_envelopes_are_written_between_frame_chunks() {
    let frame = FrameOutput {
        seq: 8,
        width: 80,
        height: 24,
        full: true,
        bytes: vec![b'x'; FRAME_CHUNK_BYTES + 1],
    };
    let (control_tx, control_rx) = mpsc::channel();
    control_tx
        .send(serde_json::json!({
            "type": "terminal.heartbeat_ack",
            "nonce": 4,
        }))
        .unwrap();
    let mut out = Vec::new();
    write_frame(&mut out, &control_rx, &acknowledgements(8, 2), frame).unwrap();
    assert_eq!(
        kinds(&out),
        [
            "terminal.frame.start",
            "terminal.heartbeat_ack",
            "terminal.frame.chunk",
            "terminal.frame.chunk",
            "terminal.frame.end",
        ]
    );
}

#[derive(Clone, Default)]
struct SharedOutput(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl Write for SharedOutput {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_second_chunk_is_not_written_before_the_first_is_acknowledged() {
    let frame = FrameOutput {
        seq: 9,
        width: 80,
        height: 24,
        full: true,
        bytes: vec![b'x'; FRAME_CHUNK_BYTES + 1],
    };
    let (_control_tx, control_rx) = mpsc::channel();
    let (ack_tx, ack_rx) = mpsc::channel();
    let output = SharedOutput::default();
    let observed = output.clone();
    let writer = std::thread::spawn(move || {
        let mut output = output;
        write_frame(&mut output, &control_rx, &ack_rx, frame).unwrap();
    });

    std::thread::sleep(Duration::from_millis(30));
    assert_eq!(
        kinds(&observed.0.lock().unwrap())
            .iter()
            .filter(|kind| kind.as_str() == "terminal.frame.chunk")
            .count(),
        1
    );
    ack_tx.send(OutputAck { seq: 9, index: 0 }).unwrap();
    std::thread::sleep(Duration::from_millis(30));
    assert_eq!(
        kinds(&observed.0.lock().unwrap())
            .iter()
            .filter(|kind| kind.as_str() == "terminal.frame.chunk")
            .count(),
        2
    );
    ack_tx.send(OutputAck { seq: 9, index: 1 }).unwrap();
    writer.join().unwrap();
}

#[test]
fn frame_backpressure_requests_one_resync_and_drops_deltas_until_full() {
    let (tx, rx) = mpsc::sync_channel(1);
    let frame = |seq, full| FrameOutput {
        seq,
        width: 80,
        height: 24,
        full,
        bytes: vec![b'x'],
    };
    let mut awaiting_full = false;
    assert!(!queue_frame(&tx, &mut awaiting_full, frame(1, true)));
    assert!(queue_frame(&tx, &mut awaiting_full, frame(2, false)));
    assert!(!queue_frame(&tx, &mut awaiting_full, frame(3, false)));
    assert_eq!(rx.recv().unwrap().seq, 1);
    assert!(!queue_frame(&tx, &mut awaiting_full, frame(4, true)));
    assert!(!awaiting_full);
    assert_eq!(rx.recv().unwrap().seq, 4);
}

#[test]
fn final_control_envelope_is_drained_when_frame_input_disconnects() {
    let (control_tx, control_rx) = mpsc::sync_channel(1);
    let (frame_tx, frame_rx) = mpsc::sync_channel(1);
    control_tx
        .send(serde_json::json!({
            "type": "terminal.closed",
            "code": "owned_by_other",
        }))
        .unwrap();
    drop(control_tx);
    drop(frame_tx);
    let (_ack_tx, ack_rx) = mpsc::channel();
    let mut out = Vec::new();
    output_writer_to(&mut out, control_rx, frame_rx, ack_rx);
    let value: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(value["type"], "terminal.closed");
    assert_eq!(value["code"], "owned_by_other");
}

#[test]
fn output_ack_is_consumed_by_the_helper_instead_of_forwarded_to_the_server() {
    assert_eq!(
        output_ack_from_json(r#"{"type":"terminal.output_ack","seq":12,"index":3}"#),
        Some(OutputAck { seq: 12, index: 3 })
    );
    assert_eq!(
        output_ack_from_json(r#"{"type":"terminal.heartbeat","nonce":1}"#),
        None
    );
}
