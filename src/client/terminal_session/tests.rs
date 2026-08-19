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
    let mailbox = OutputMailbox::shared();
    let mut out = Vec::new();
    write_frame(
        &mut out,
        &mailbox,
        &acknowledgements(1, 3),
        &OutputSupervisor::default(),
        frame,
    )
    .unwrap();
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
    let mailbox = OutputMailbox::shared();
    mailbox.push_control(serde_json::json!({
        "type": "terminal.heartbeat_ack",
        "nonce": 4,
    }));
    let mut out = Vec::new();
    write_frame(
        &mut out,
        &mailbox,
        &acknowledgements(8, 2),
        &OutputSupervisor::default(),
        frame,
    )
    .unwrap();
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
struct SharedOutput(std::sync::Arc<(std::sync::Mutex<Vec<u8>>, std::sync::Condvar)>);

impl SharedOutput {
    fn wait_for_chunks(&self, expected: usize) {
        let (bytes, changed) = &*self.0;
        let mut bytes = bytes.lock().unwrap();
        while kinds(&bytes)
            .iter()
            .filter(|kind| kind.as_str() == "terminal.frame.chunk")
            .count()
            < expected
        {
            bytes = changed.wait(bytes).unwrap();
        }
    }

    fn chunk_count(&self) -> usize {
        kinds(&self.0 .0.lock().unwrap())
            .iter()
            .filter(|kind| kind.as_str() == "terminal.frame.chunk")
            .count()
    }
}

impl Write for SharedOutput {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 .0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0 .1.notify_all();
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
    let mailbox = OutputMailbox::shared();
    let (ack_tx, ack_rx) = mpsc::channel();
    let output = SharedOutput::default();
    let observed = output.clone();
    let writer = std::thread::spawn(move || {
        let mut output = output;
        write_frame(
            &mut output,
            &mailbox,
            &ack_rx,
            &OutputSupervisor::default(),
            frame,
        )
        .unwrap();
    });

    observed.wait_for_chunks(1);
    assert_eq!(observed.chunk_count(), 1);
    ack_tx.send(OutputAck { seq: 9, index: 0 }).unwrap();
    observed.wait_for_chunks(2);
    assert_eq!(observed.chunk_count(), 2);
    ack_tx.send(OutputAck { seq: 9, index: 1 }).unwrap();
    writer.join().unwrap();
}

#[test]
fn frame_backpressure_requests_one_resync_and_drops_deltas_until_full() {
    let mailbox = OutputMailbox::shared();
    let frame = |seq, full| FrameOutput {
        seq,
        width: 80,
        height: 24,
        full,
        bytes: vec![b'x'],
    };
    assert_eq!(mailbox.push_frame(frame(1, true)), FrameDisposition::Queued);
    assert_eq!(
        mailbox.push_frame(frame(2, false)),
        FrameDisposition::RequestResync
    );
    assert_eq!(
        mailbox.push_frame(frame(3, false)),
        FrameDisposition::Dropped
    );
    assert_eq!(mailbox.push_frame(frame(4, true)), FrameDisposition::Queued);
    let OutputItem::Frame(frame) = mailbox.next() else {
        panic!("expected full frame");
    };
    assert_eq!(frame.seq, 4);
}

#[test]
fn final_control_envelope_is_drained_when_frame_input_disconnects() {
    let mailbox = OutputMailbox::shared();
    mailbox.push_control(serde_json::json!({
        "type": "terminal.closed",
        "code": "owned_by_other",
    }));
    mailbox.close();
    let (_ack_tx, ack_rx) = mpsc::channel();
    let mut out = Vec::new();
    output_writer_to(&mut out, mailbox, ack_rx, &OutputSupervisor::default()).unwrap();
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

#[test]
fn missing_output_ack_times_out_while_control_output_keeps_flowing() {
    let mailbox = OutputMailbox::shared();
    mailbox.push_control(serde_json::json!({
        "type": "terminal.heartbeat_ack",
        "nonce": 7,
    }));
    let (_ack_tx, ack_rx) = mpsc::channel();
    let mut out = Vec::new();
    let error = wait_for_output_ack(
        &mut out,
        &mailbox,
        &ack_rx,
        &OutputSupervisor::default(),
        1,
        0,
        Duration::from_millis(5),
    )
    .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert_eq!(kinds(&out), ["terminal.heartbeat_ack"]);
}
