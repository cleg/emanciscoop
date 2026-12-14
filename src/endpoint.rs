use std::io::{self, BufRead, BufReader, IoSlice, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::AsRawFd;
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::json;

use crate::capture::wire::{self, PROTOCOL_VERSION, WireFrame};
use crate::capture::{EndpointQueue, EndpointWork};

pub const ADDRESS_ENV: &str = "EMANCISCOOP_EMANCIPE_ADDR";
pub const TOKEN_ENV: &str = "EMANCISCOOP_EMANCIPE_TOKEN";
const IO_TIMEOUT: Duration = Duration::from_millis(200);
const IDLE_PROBE: Duration = Duration::from_millis(100);
const MIN_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(2);
#[cfg(debug_assertions)]
const DIAGNOSTIC_INTERVAL: Duration = Duration::from_secs(5);

pub struct EmancipeConfig {
    address: SocketAddr,
    token: String,
}

impl EmancipeConfig {
    pub fn from_environment() -> Result<Self, &'static str> {
        let address: SocketAddr = std::env::var(ADDRESS_ENV)
            .ok()
            .and_then(|value| value.parse().ok())
            .filter(|address: &SocketAddr| address.ip().is_loopback() && address.port() != 0)
            .ok_or("EMANCISCOOP_EMANCIPE_ADDR must be a numeric loopback address with a port")?;
        let token = std::env::var(TOKEN_ENV)
            .ok()
            .filter(|value| !value.trim().is_empty() && value.len() <= 4096)
            .ok_or("EMANCISCOOP_EMANCIPE_TOKEN must be nonempty UTF-8 and at most 4096 bytes")?;
        Ok(Self { address, token })
    }

    fn connect(&self, shutdown: &OnceLock<Instant>) -> io::Result<TcpStream> {
        let mut stream =
            TcpStream::connect_timeout(&self.address, time_left(io_deadline(shutdown))?)?;
        stream.set_nodelay(true)?;
        stream.set_write_timeout(Some(IO_TIMEOUT))?;

        let mut hello = serde_json::to_vec(&json!({
            "type": "hello",
            "version": PROTOCOL_VERSION,
            "token": self.token,
        }))?;
        hello.push(b'\n');
        write_bytes(&mut stream, &hello, shutdown)?;

        let deadline = io_deadline(shutdown);
        let mut line = Vec::new();
        // A socket timeout alone would restart after every partial read.
        let mut reader = BufReader::new(HandshakeReader {
            stream: &stream,
            deadline,
        })
        .take(1024);
        reader.read_until(b'\n', &mut line)?;
        if line.ends_with(b"\n")
            && let Ok(ready) = serde_json::from_slice::<Ready>(&line)
            && ready.kind == "ready"
            && ready.version == PROTOCOL_VERSION
        {
            return Ok(stream);
        }
        Err(io::ErrorKind::InvalidData.into())
    }
}

struct HandshakeReader<'a> {
    stream: &'a TcpStream,
    deadline: Instant,
}

impl Read for HandshakeReader<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.stream
            .set_read_timeout(Some(time_left(self.deadline)?))?;
        self.stream.read(buffer)
    }
}

fn io_deadline(shutdown: &OnceLock<Instant>) -> Instant {
    let deadline = Instant::now() + IO_TIMEOUT;
    deadline.min(shutdown.get().copied().unwrap_or(deadline))
}

fn time_left(deadline: Instant) -> io::Result<Duration> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(io::ErrorKind::TimedOut.into());
    }
    Ok(remaining)
}

fn write_bytes(
    stream: &mut TcpStream,
    bytes: &[u8],
    shutdown: &OnceLock<Instant>,
) -> io::Result<()> {
    write_slices(&*stream, &[bytes], shutdown, |duration| {
        stream.set_write_timeout(Some(duration))
    })
}

fn write_frame(
    stream: &mut TcpStream,
    frame: &WireFrame,
    shutdown: &OnceLock<Instant>,
) -> io::Result<()> {
    let body: &[u8] = frame.body.as_deref().unwrap_or(&[]);
    write_slices(&*stream, &[&frame.header, body], shutdown, |duration| {
        stream.set_write_timeout(Some(duration))
    })
}

fn write_slices<const N: usize>(
    mut writer: impl Write,
    slices: &[&[u8]; N],
    shutdown: &OnceLock<Instant>,
    mut set_timeout: impl FnMut(Duration) -> io::Result<()>,
) -> io::Result<()> {
    // Send header and body together. Even a write that ends exactly at the
    // header boundary consumes part of the same frame deadline.
    let deadline = Instant::now() + IO_TIMEOUT;
    let mut buffers = slices.map(IoSlice::new);
    let mut remaining = &mut buffers[..];
    let mut first = true;
    let mut shortened = false;
    while !remaining.is_empty() {
        let stop = shutdown.get().copied();
        if !first || stop.is_some() {
            set_timeout(time_left(deadline.min(stop.unwrap_or(deadline)))?)?;
            shortened = true;
        }
        first = false;
        match writer.write_vectored(remaining) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(written) => IoSlice::advance_slices(&mut remaining, written),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    if shortened && shutdown.get().is_none() {
        set_timeout(IO_TIMEOUT)?;
    }
    Ok(())
}

fn peer_closed(stream: &TcpStream) -> bool {
    let mut fd = libc::pollfd {
        fd: stream.as_raw_fd(),
        events: libc::POLLIN | libc::POLLHUP | libc::POLLERR,
        revents: 0,
    };
    let ready = unsafe { libc::poll(&mut fd, 1, 0) };
    ready > 0 && fd.revents != 0
}

#[derive(Deserialize)]
struct Ready {
    #[serde(rename = "type")]
    kind: String,
    version: u8,
}

pub(crate) fn deliver(
    config: EmancipeConfig,
    records: &EndpointQueue,
    #[cfg_attr(not(debug_assertions), expect(unused))] diagnostics: bool,
    shutdown: &OnceLock<Instant>,
) {
    let EndpointWork::Frame(first) = records.next_work(None, &mut None) else {
        return;
    };
    let mut pending = Some(first);
    let mut backoff = MIN_BACKOFF;
    #[cfg(debug_assertions)]
    let mut next_diagnostic = Instant::now();

    'connect: loop {
        if let Ok(mut stream) = config.connect(shutdown) {
            let (meta, identity) = records.session_snapshot();
            if wire::encode_session_info(&meta, &identity)
                .is_some_and(|header| write_bytes(&mut stream, &header, shutdown).is_ok())
            {
                let mut sent_revision = identity.revision;
                let mut last_write = Instant::now();
                backoff = MIN_BACKOFF;
                #[cfg(debug_assertions)]
                if diagnostics {
                    let _ = writeln!(io::stderr(), "emanciscoop diagnostics: endpoint=connected");
                }

                loop {
                    // Recheck identity even when carrying an unsent event across a FIN.
                    let work = records.next_work(Some(sent_revision), &mut pending);
                    if !matches!(work, EndpointWork::Closed)
                        && last_write.elapsed() >= IDLE_PROBE
                        && peer_closed(&stream)
                    {
                        // No bytes sent. A fresh snapshot subsumes any pending update.
                        if let EndpointWork::Frame(frame) = work {
                            pending = Some(frame);
                        }
                        continue 'connect;
                    }
                    match work {
                        EndpointWork::Identity(identity) => {
                            if !wire::encode_agent_update(&meta.capture_id, &identity).is_some_and(
                                |header| write_bytes(&mut stream, &header, shutdown).is_ok(),
                            ) {
                                break;
                            }
                            sent_revision = identity.revision;
                        }
                        EndpointWork::Frame(frame) => {
                            if write_frame(&mut stream, &frame, shutdown).is_err() {
                                records.discard_in_flight();
                                break;
                            }
                        }
                        EndpointWork::Closed => return,
                    }
                    last_write = Instant::now();
                }
            }
        }

        // A failed write may have sent part of the frame. Never resume it on
        // another connection. Keep the identity outside the discarded queue.
        if pending.take().is_some() {
            records.discard_in_flight();
        }
        records.discard();
        #[cfg(debug_assertions)]
        if diagnostics && Instant::now() >= next_diagnostic {
            let _ = writeln!(io::stderr(), "emanciscoop diagnostics: endpoint=retrying");
            next_diagnostic = Instant::now() + DIAGNOSTIC_INTERVAL;
        }
        let retry_at = Instant::now() + backoff;
        while shutdown.get().is_none() && !records.is_closed() {
            let remaining = retry_at.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            thread::park_timeout(remaining);
        }
        if shutdown.get().is_some() || records.is_closed() {
            return;
        }
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct Fragmented(Vec<u8>, usize);

    impl Write for Fragmented {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.1 += 1;
            match self.1 {
                1 => Err(io::ErrorKind::Interrupted.into()),
                2 => self.0.write(&bytes[..2.min(bytes.len())]),
                _ => self.0.write(bytes),
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn complete_header_does_not_restart_the_body_timeout() {
        // The default Write::write_vectored implementation writes just the
        // first nonempty slice. Force the first call to end at the boundary.
        let mut writer = Fragmented(Vec::new(), 2);
        let mut timeouts = Vec::new();
        write_slices(
            &mut writer,
            &[b"header\n", b"body"],
            &OnceLock::new(),
            |timeout| {
                timeouts.push(timeout);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(writer.0, b"header\nbody");
        assert_eq!(timeouts.len(), 2);
        assert!(timeouts[0] <= IO_TIMEOUT);
        assert_eq!(timeouts[1], IO_TIMEOUT);
    }

    #[test]
    fn retries_share_one_deadline_and_restore_timeout_for_next_frame() {
        let mut writer = Fragmented::default();
        let shutdown = OnceLock::new();
        let mut timeouts = vec![];
        for (hdr, body) in [(b"abc\n".as_slice(), b"XY".as_slice()), (b"def\n", b"")] {
            write_slices(&mut writer, &[hdr, body], &shutdown, |timeout| {
                timeouts.push(timeout);
                Ok(())
            })
            .unwrap();
        }
        assert_eq!(writer.0, b"abc\nXYdef\n");
        assert!(timeouts.len() >= 2);
        assert_eq!(*timeouts.last().unwrap(), IO_TIMEOUT);
    }

    #[test]
    fn shutdown_during_partial_write_prevents_further_retries() {
        let shutdown = OnceLock::new();
        let mut writer = Fragmented::default();
        let result = write_slices(&mut writer, &[b"line\n", b"body"], &shutdown, |_| {
            shutdown.set(Instant::now()).unwrap();
            Ok(())
        });
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert_eq!(writer.1, 2);
        assert_eq!(writer.0, b"li");
    }

    #[test]
    fn expired_shutdown_deadline_prevents_first_write() {
        let mut output = Vec::new();
        let shutdown = OnceLock::from(Instant::now());
        let result = write_slices(&mut output, &[b"line\n"], &shutdown, |_| unreachable!());
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert!(output.is_empty());
    }
}
