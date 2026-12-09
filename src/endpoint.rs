use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::json;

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

    fn connect(&self) -> io::Result<TcpStream> {
        let mut stream = TcpStream::connect_timeout(&self.address, IO_TIMEOUT)?;
        stream.set_nodelay(true)?;

        let mut hello = serde_json::to_vec(&json!({
            "type": "hello",
            "version": 1,
            "token": self.token,
        }))?;
        hello.push(b'\n');
        write_line(&mut stream, &hello)?;

        let deadline = Instant::now() + IO_TIMEOUT;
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
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        self.stream.set_read_timeout(Some(remaining))?;
        self.stream.read(buffer)
    }
}

fn write_line(stream: &mut TcpStream, mut line: &[u8]) -> io::Result<()> {
    let deadline = Instant::now() + IO_TIMEOUT;
    while !line.is_empty() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        stream.set_write_timeout(Some(remaining))?;
        match stream.write(line) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(written) => line = &line[written..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[derive(Deserialize)]
struct Ready {
    #[serde(rename = "type")]
    kind: String,
    version: u8,
}

pub fn deliver(
    config: EmancipeConfig,
    records: impl IntoIterator<Item = Vec<u8>>,
    _diagnostics: bool,
) {
    let mut connection = None;
    #[cfg(debug_assertions)]
    let mut next_diagnostic = Instant::now();
    #[cfg(debug_assertions)]
    let mut reported_connected = false;

    for line in records {
        let mut backoff = MIN_BACKOFF;
        loop {
            if connection.is_none() {
                connection = config.connect().ok();
            }

            if let Some(stream) = &mut connection
                && write_line(stream, &line).is_ok()
            {
                #[cfg(debug_assertions)]
                if _diagnostics && !reported_connected {
                    eprintln!("emanciscoop diagnostics: endpoint=connected");
                    reported_connected = true;
                }
                break;
            }

            connection = None;
            #[cfg(debug_assertions)]
            if _diagnostics && Instant::now() >= next_diagnostic {
                eprintln!("emanciscoop diagnostics: endpoint=retrying");
                reported_connected = false;
                next_diagnostic = Instant::now() + DIAGNOSTIC_INTERVAL;
            }
            thread::sleep(backoff);
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }
}
