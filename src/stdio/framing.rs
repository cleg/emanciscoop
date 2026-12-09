use std::mem;

use crate::capture::{Direction, Input, Observer, append_bounded};

pub(super) struct Framer {
    observer: Observer,
    direction: Direction,
    partial: Vec<u8>,
    oversized: bool,
    max_frame_bytes: usize,
}

impl Framer {
    pub(super) fn new(observer: Observer, direction: Direction, max_frame_bytes: usize) -> Self {
        Self {
            observer,
            direction,
            partial: Vec::new(),
            oversized: false,
            max_frame_bytes,
        }
    }

    pub(super) fn push(&mut self, bytes: &[u8]) {
        for part in bytes.split_inclusive(|&byte| byte == b'\n') {
            let content = part.strip_suffix(b"\n");
            let fragment = content.unwrap_or(part);
            if !self.oversized {
                let trailing_cr = fragment.last().or_else(|| self.partial.last()) == Some(&b'\r');
                let inspection_limit = self.max_frame_bytes + usize::from(trailing_cr);
                if self.partial.len() + fragment.len() > inspection_limit {
                    self.oversized = true;
                    self.partial = Vec::new();
                } else {
                    append_bounded(&mut self.partial, fragment, self.max_frame_bytes + 1);
                    if content.is_some() && trailing_cr {
                        self.partial.pop();
                    }
                }
            }
            if content.is_some() {
                let input = if self.oversized {
                    Input::Oversized(self.direction)
                } else {
                    Input::Message(self.direction, mem::take(&mut self.partial))
                };
                self.observer.send(input);
                self.oversized = false;
            }
        }
    }

    pub(super) fn finish(self) {
        if self.oversized || self.partial.len() > self.max_frame_bytes {
            self.observer.send(Input::Oversized(self.direction));
        } else if !self.partial.is_empty() {
            self.observer.send(Input::Incomplete(self.direction));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capture::{DEFAULT_FRAME_BYTES, test_observer};

    #[test]
    fn splits_and_reassembles_chunks() {
        let (observer, rx) = test_observer();
        let mut framer = Framer::new(observer, Direction::ClientToServer, DEFAULT_FRAME_BYTES);
        framer.push(b"{\"a\":");
        framer.push(b"1}\n{\"b\":2}\ntrailing");
        framer.finish();

        match rx.recv().unwrap() {
            Input::Message(_, bytes) => assert_eq!(bytes, b"{\"a\":1}"),
            _ => panic!("expected first message"),
        }
        match rx.recv().unwrap() {
            Input::Message(_, bytes) => assert_eq!(bytes, b"{\"b\":2}"),
            _ => panic!("expected second message"),
        }
        assert!(matches!(rx.recv().unwrap(), Input::Incomplete(_)));
    }

    #[test]
    fn enforces_max_frame_size_and_recovers() {
        let (observer, rx) = test_observer();
        let mut framer = Framer::new(observer, Direction::ServerToClient, DEFAULT_FRAME_BYTES);

        let exact = vec![b'x'; DEFAULT_FRAME_BYTES];
        framer.push(&exact);
        framer.push(b"\n");

        let oversized = vec![b'y'; DEFAULT_FRAME_BYTES + 1];
        framer.push(&oversized);
        framer.push(b"\n{\"ok\":true}\n");

        let unterminated_oversized = vec![b'z'; DEFAULT_FRAME_BYTES + 10];
        framer.push(&unterminated_oversized);
        framer.finish();

        match rx.recv().unwrap() {
            Input::Message(_, bytes) => assert_eq!(bytes.len(), DEFAULT_FRAME_BYTES),
            _ => panic!("expected exact-limit message"),
        }
        assert!(matches!(rx.recv().unwrap(), Input::Oversized(_)));
        match rx.recv().unwrap() {
            Input::Message(_, bytes) => assert_eq!(bytes, b"{\"ok\":true}"),
            _ => panic!("expected recovered message"),
        }
        assert!(matches!(rx.recv().unwrap(), Input::Oversized(_)));
    }
}
