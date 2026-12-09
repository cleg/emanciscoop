use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::json;

use crate::capture::EndpointQueue;

pub const ADDRESS_ENV: &str = "EMANCISCOOP_EMANCIPE_ADDR";
pub const TOKEN_ENV: &str = "EMANCISCOOP_EMANCIPE_TOKEN";
const IO_TIMEOUT: Duration = Duration::from_millis(200);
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
            "version": 1,
            "token": self.token,
        }))?;
        hello.push(b'\n');
        write_line(&mut stream, &hello, shutdown)?;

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
            && ready.version == 1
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

fn write_line(
    stream: &mut TcpStream,
    mut line: &[u8],
    shutdown: &OnceLock<Instant>,
) -> io::Result<()> {
    let deadline = io_deadline(shutdown);
    let mut partial = false;
    while !line.is_empty() {
        let shutdown_deadline = shutdown.get().copied();
        if partial || shutdown_deadline.is_some() {
            stream.set_write_timeout(Some(time_left(
                deadline.min(shutdown_deadline.unwrap_or(deadline)),
            )?))?;
        }
        match stream.write(line) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(written) => line = &line[written..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
        if line.is_empty() && partial && shutdown_deadline.is_none() {
            stream.set_write_timeout(Some(IO_TIMEOUT))?;
        }
        partial = true;
    }
    Ok(())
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
    _diagnostics: bool,
    shutdown: &OnceLock<Instant>,
) {
    let mut pending = records.receive();
    let mut connection = None;
    let mut reconnecting = false;
    let mut backoff = MIN_BACKOFF;
    #[cfg(debug_assertions)]
    let mut next_diagnostic = Instant::now();

    while pending.is_some() || reconnecting {
        if connection.is_none() {
            match config.connect(shutdown) {
                Ok(stream) => {
                    connection = Some(stream);
                    reconnecting = false;
                    backoff = MIN_BACKOFF;
                    #[cfg(debug_assertions)]
                    if _diagnostics {
                        eprintln!("emanciscoop diagnostics: endpoint=connected");
                    }
                }
                Err(_) => {
                    if pending.take().is_some() {
                        records.discard_in_flight();
                    }
                    reconnecting = true;
                    records.discard();
                }
            }
        }

        if let Some(stream) = &mut connection {
            let Some(line) = pending.take().or_else(|| records.receive()) else {
                return;
            };
            if write_line(stream, &line, shutdown).is_ok() {
                pending = records.receive();
                continue;
            }
            records.discard_in_flight();
            connection = None;
            reconnecting = true;
            records.discard();
        }

        #[cfg(debug_assertions)]
        if _diagnostics && Instant::now() >= next_diagnostic {
            eprintln!("emanciscoop diagnostics: endpoint=retrying");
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
