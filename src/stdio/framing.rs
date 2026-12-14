use std::mem;
use std::sync::Arc;

use crate::capture::{Direction, Input, Observer, OmitReason, Terminator, append_bounded};

pub(super) struct Framer {
    observer: Observer,
    direction: Direction,
    partial: Vec<u8>,
    observed_bytes: usize,
    oversized: bool,
    prev_cr: bool,
    max_frame_bytes: usize,
}

impl Framer {
    pub(super) fn new(observer: Observer, direction: Direction, max_frame_bytes: usize) -> Self {
        Self {
            observer,
            direction,
            partial: Vec::new(),
            observed_bytes: 0,
            oversized: false,
            prev_cr: false,
            max_frame_bytes,
        }
    }

    pub(super) fn push(&mut self, bytes: &[u8]) {
        for part in bytes.split_inclusive(|&byte| byte == b'\n') {
            let has_lf = part.ends_with(b"\n");
            let content = if has_lf {
                &part[..part.len() - 1]
            } else {
                part
            };

            let is_crlf = has_lf
                && if content.is_empty() {
                    self.prev_cr
                } else {
                    content.last() == Some(&b'\r')
                };

            let fragment = if is_crlf && !content.is_empty() {
                &content[..content.len() - 1]
            } else {
                content
            };

            if is_crlf && content.is_empty() {
                // The CR arrived at the end of a previous chunk and was already counted.
                self.observed_bytes = self.observed_bytes.saturating_sub(1);
                if !self.oversized {
                    self.partial.pop();
                }
            } else {
                self.observed_bytes = self.observed_bytes.saturating_add(fragment.len());
                if !self.oversized {
                    // Allow one extra byte when it is a trailing CR that might be followed by LF.
                    let trailing_cr_candidate = !has_lf && fragment.last() == Some(&b'\r');
                    let limit = self.max_frame_bytes + usize::from(trailing_cr_candidate);
                    if self.partial.len() + fragment.len() > limit {
                        self.oversized = true;
                        self.partial = Vec::new();
                    } else {
                        append_bounded(&mut self.partial, fragment, self.max_frame_bytes + 1);
                    }
                }
            }

            if has_lf {
                let terminator = if is_crlf {
                    Terminator::Crlf
                } else {
                    Terminator::Lf
                };
                let input = if self.oversized || self.observed_bytes > self.max_frame_bytes {
                    Input::Omitted {
                        direction: self.direction,
                        observed_bytes: self.observed_bytes,
                        terminator,
                        reason: OmitReason::FrameTooLarge,
                    }
                } else {
                    let frame: Arc<[u8]> = Arc::from(mem::take(&mut self.partial));
                    Input::Frame {
                        direction: self.direction,
                        bytes: frame,
                        terminator,
                    }
                };
                self.observer.send(input);
                self.observed_bytes = 0;
                self.oversized = false;
                self.prev_cr = false;
            } else if !content.is_empty() {
                self.prev_cr = content.last() == Some(&b'\r');
            }
        }
    }

    pub(super) fn finish(self) {
        if self.oversized || self.observed_bytes > self.max_frame_bytes {
            self.observer.send(Input::Omitted {
                direction: self.direction,
                observed_bytes: self.observed_bytes,
                terminator: Terminator::None,
                reason: OmitReason::FrameTooLarge,
            });
        } else if self.observed_bytes > 0 {
            self.observer.send(Input::Omitted {
                direction: self.direction,
                observed_bytes: self.observed_bytes,
                terminator: Terminator::None,
                reason: OmitReason::Incomplete,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capture::{DEFAULT_FRAME_BYTES, test_observer};

    #[test]
    fn splits_and_reassembles_chunks_including_split_crlf() {
        let (observer, rx) = test_observer();
        let mut framer = Framer::new(observer, Direction::ClientToServer, DEFAULT_FRAME_BYTES);
        framer.push(b"{\"a\":");
        framer.push(b"1}\r");
        framer.push(b"\n{\"b\":2}\n\ntrailing\r");
        framer.finish();

        match rx.recv().unwrap() {
            Input::Frame {
                bytes, terminator, ..
            } => {
                assert_eq!(&*bytes, b"{\"a\":1}");
                assert_eq!(terminator, Terminator::Crlf);
            }
            _ => panic!("expected first CRLF frame"),
        }
        match rx.recv().unwrap() {
            Input::Frame {
                bytes, terminator, ..
            } => {
                assert_eq!(&*bytes, b"{\"b\":2}");
                assert_eq!(terminator, Terminator::Lf);
            }
            _ => panic!("expected second LF frame"),
        }
        match rx.recv().unwrap() {
            Input::Frame {
                bytes, terminator, ..
            } => {
                assert!(bytes.is_empty());
                assert_eq!(terminator, Terminator::Lf);
            }
            _ => panic!("expected empty frame"),
        }
        match rx.recv().unwrap() {
            Input::Omitted {
                observed_bytes,
                terminator,
                reason,
                ..
            } => {
                assert_eq!(observed_bytes, b"trailing\r".len());
                assert_eq!(terminator, Terminator::None);
                assert_eq!(reason, OmitReason::Incomplete);
            }
            _ => panic!("expected incomplete trailing omission with lone CR counted"),
        }
    }

    #[test]
    fn enforces_max_frame_size_and_counts_observed_bytes() {
        let (observer, rx) = test_observer();
        let mut framer = Framer::new(observer, Direction::ServerToClient, 8);

        // Exact limit with split CRLF
        framer.push(b"12345678\r");
        framer.push(b"\n");

        // Oversized with CRLF
        framer.push(b"1234567890\r\n");

        // Recovery
        framer.push(b"{}\n");

        // Unterminated oversized
        framer.push(b"abcdefghijkl");
        framer.finish();

        match rx.recv().unwrap() {
            Input::Frame {
                bytes, terminator, ..
            } => {
                assert_eq!(&*bytes, b"12345678");
                assert_eq!(terminator, Terminator::Crlf);
            }
            _ => panic!("expected exact-limit CRLF frame"),
        }
        match rx.recv().unwrap() {
            Input::Omitted {
                observed_bytes,
                terminator,
                reason,
                ..
            } => {
                assert_eq!(observed_bytes, 10);
                assert_eq!(terminator, Terminator::Crlf);
                assert_eq!(reason, OmitReason::FrameTooLarge);
            }
            _ => panic!("expected oversized CRLF omission"),
        }
        match rx.recv().unwrap() {
            Input::Frame { bytes, .. } => assert_eq!(&*bytes, b"{}"),
            _ => panic!("expected recovered frame"),
        }
        match rx.recv().unwrap() {
            Input::Omitted {
                observed_bytes,
                terminator,
                reason,
                ..
            } => {
                assert_eq!(observed_bytes, 12);
                assert_eq!(terminator, Terminator::None);
                assert_eq!(reason, OmitReason::FrameTooLarge);
            }
            _ => panic!("expected unterminated oversized omission"),
        }
    }
}
