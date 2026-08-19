use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};

use serde_json::Value;

use super::{lock, FrameOutput};

const MAX_CONTROL_ENVELOPES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FrameDisposition {
    Queued,
    Dropped,
    RequestResync,
}

pub(super) enum OutputItem {
    Control(Value),
    Frame(FrameOutput),
    Closed,
}

#[derive(Default)]
struct State {
    controls: VecDeque<Value>,
    frame: Option<FrameOutput>,
    awaiting_full_frame: bool,
    closed: bool,
}

#[derive(Default)]
pub(super) struct OutputMailbox {
    state: Mutex<State>,
    changed: Condvar,
}

impl OutputMailbox {
    pub(super) fn shared() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub(super) fn push_control(&self, control: Value) -> bool {
        let mut state = lock(&self.state);
        if state.closed || state.controls.len() >= MAX_CONTROL_ENVELOPES {
            return false;
        }
        state.controls.push_back(control);
        self.changed.notify_one();
        true
    }

    pub(super) fn push_frame(&self, frame: FrameOutput) -> FrameDisposition {
        let mut state = lock(&self.state);
        if state.closed || (state.awaiting_full_frame && !frame.full) {
            return FrameDisposition::Dropped;
        }

        if frame.full {
            // A full frame is a self-contained baseline. It may atomically
            // replace any queued data, including the invalid frame whose
            // overflow caused the resync request.
            state.frame = Some(frame);
            state.awaiting_full_frame = false;
            self.changed.notify_one();
            return FrameDisposition::Queued;
        }

        if state.frame.is_none() {
            state.frame = Some(frame);
            self.changed.notify_one();
            FrameDisposition::Queued
        } else {
            let first_overflow = !state.awaiting_full_frame;
            state.awaiting_full_frame = true;
            if first_overflow {
                FrameDisposition::RequestResync
            } else {
                FrameDisposition::Dropped
            }
        }
    }

    pub(super) fn next(&self) -> OutputItem {
        let mut state = lock(&self.state);
        loop {
            if let Some(control) = state.controls.pop_front() {
                return OutputItem::Control(control);
            }
            if let Some(frame) = state.frame.take() {
                return OutputItem::Frame(frame);
            }
            if state.closed {
                return OutputItem::Closed;
            }
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    pub(super) fn try_control(&self) -> Option<Value> {
        lock(&self.state).controls.pop_front()
    }

    pub(super) fn close(&self) {
        lock(&self.state).closed = true;
        self.changed.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(seq: u64, full: bool) -> FrameOutput {
        FrameOutput {
            seq,
            width: 80,
            height: 24,
            full,
            bytes: vec![b'x'],
        }
    }

    #[test]
    fn full_frame_replaces_occupied_slot_after_overflow() {
        let mailbox = OutputMailbox::shared();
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
            panic!("expected replacement full frame");
        };
        assert_eq!(frame.seq, 4);
        assert!(frame.full);
    }

    #[test]
    fn control_is_always_selected_before_a_frame() {
        let mailbox = OutputMailbox::shared();
        mailbox.push_frame(frame(1, true));
        mailbox.push_control(serde_json::json!({ "type": "terminal.ready" }));
        assert!(matches!(mailbox.next(), OutputItem::Control(_)));
        assert!(matches!(mailbox.next(), OutputItem::Frame(_)));
    }

    #[test]
    fn control_queue_is_bounded_without_dropping_accepted_items() {
        let mailbox = OutputMailbox::shared();
        for nonce in 0..MAX_CONTROL_ENVELOPES {
            assert!(mailbox.push_control(serde_json::json!({ "nonce": nonce })));
        }
        assert!(!mailbox.push_control(serde_json::json!({ "nonce": 999 })));
        for nonce in 0..MAX_CONTROL_ENVELOPES {
            let OutputItem::Control(control) = mailbox.next() else {
                panic!("expected control envelope");
            };
            assert_eq!(control["nonce"], nonce);
        }
    }
}
