use super::{Capture, Result, rss::mib};
use serde::Deserialize;
use std::{
    io::{self, BufRead, BufReader, Read, Write},
    net::{Ipv4Addr, TcpListener, TcpStream},
    os::fd::{AsRawFd, FromRawFd},
    process::Command,
    sync::mpsc::{self, RecvTimeoutError},
    thread,
    time::Duration,
};

const TOKEN: &str = "local-load-test";
const HEADER_LIMIT: usize = 32 * 1024;
const BODY_LIMIT: usize = 8 * 1024 * 1024;

pub enum Receiver {
    Off,
    Offline(TcpListener),
    Online {
        stop: mpsc::Sender<()>,
        result: mpsc::Receiver<Result<Stats>>,
    },
}

// Keep the loopback port reserved, but refuse connections instead of queuing them.
fn offline() -> io::Result<TcpListener> {
    // SAFETY: create a new socket and transfer ownership exactly once.
    let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let socket = unsafe { TcpListener::from_raw_fd(fd) };
    // SAFETY: zero initializes the address including the ephemeral port and padding.
    let mut addr: libc::sockaddr_in = unsafe { std::mem::zeroed() };
    addr.sin_family = libc::AF_INET as _;
    addr.sin_addr.s_addr = u32::from_ne_bytes(Ipv4Addr::LOCALHOST.octets());
    // SAFETY: addr is an IPv4 socket address, and the socket is owned here.
    unsafe {
        if libc::fcntl(socket.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) < 0
            || libc::bind(fd, (&raw const addr).cast(), size_of_val(&addr) as _) < 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(socket)
}

impl Receiver {
    pub fn configure(cmd: &mut Command, mode: Capture) -> Result<Self> {
        let addr = "EMANCISCOOP_EMANCIPE_ADDR";
        let token = "EMANCISCOOP_EMANCIPE_TOKEN";
        cmd.env_remove(addr).env_remove(token);
        let listener = match mode {
            Capture::Off => return Ok(Self::Off),
            Capture::Offline => offline()?,
            Capture::Online => TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?,
        };
        cmd.env(addr, listener.local_addr()?.to_string())
            .env(token, TOKEN);
        if mode == Capture::Offline {
            return Ok(Self::Offline(listener));
        }
        listener.set_nonblocking(true)?;
        let (stop, done) = mpsc::channel();
        let (tx, result) = mpsc::channel();
        thread::Builder::new()
            .name("load-receiver".into())
            .spawn(move || {
                let _ = tx.send(receive(listener, done));
            })?;
        Ok(Self::Online { stop, result })
    }

    pub fn finish(self, timeout: Duration, count: u64) -> Result<()> {
        match self {
            Self::Off => (),
            Self::Offline(socket) => drop(socket),
            Self::Online { stop, result } => {
                let _ = stop.send(());
                result
                    .recv_timeout(timeout)
                    .map_err(|_| "receiver did not finish draining")??
                    .report(count)?;
            }
        }
        Ok(())
    }
}

fn receive(listener: TcpListener, done: mpsc::Receiver<()>) -> Result<Stats> {
    let mut stats = Stats::default();
    loop {
        match listener.accept() {
            Ok((socket, _)) => stats.read(socket)?,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                if !matches!(
                    done.recv_timeout(Duration::from_millis(2)),
                    Err(RecvTimeoutError::Timeout)
                ) {
                    return Ok(stats);
                }
            }
            Err(e) => return Err(e.into()),
        }
    }
}

#[derive(Deserialize)]
struct Header<'a> {
    version: u32,
    #[serde(rename = "type")]
    frame_type: &'a str,
    capture_id: &'a str,
    payload_bytes: usize,
    transport: Option<&'a str>,
    sequence: Option<u64>,
    kind: Option<&'a str>,
    direction: Option<&'a str>,
}

#[derive(Default)]
pub struct Stats {
    id: Option<String>,
    sequence: u64,
    gaps: u64,
    bytes: u64,
    payloads: u64,
    connections: u64,
    state_frames: u64,
    truncated: u64,
    omitted: u64,
    requests: u64,
    replies: u64,
    started: bool,
    ended: bool,
}

impl Stats {
    fn read(&mut self, socket: TcpStream) -> Result<()> {
        socket.set_nonblocking(false)?;
        let mut input = BufReader::with_capacity(65536, socket);
        let mut line = Vec::new();
        let mut body = Vec::new();
        input.by_ref().take(1025).read_until(b'\n', &mut line)?;
        if !line.ends_with(b"\n")
            || serde_json::from_slice::<serde_json::Value>(&line)?
                != serde_json::json!({"type":"hello","version":2,"token":TOKEN})
        {
            return Err("invalid capture handshake".into());
        }
        input
            .get_mut()
            .write_all(b"{\"type\":\"ready\",\"version\":2}\n")?;
        self.connections += 1;
        let mut saw_session_info = false;
        loop {
            line.clear();
            let n = input
                .by_ref()
                .take((HEADER_LIMIT + 2) as u64)
                .read_until(b'\n', &mut line)?;
            if n == 0 {
                return Ok(());
            }
            if n > HEADER_LIMIT + 1 {
                return Err("capture header exceeds v2 limit".into());
            }
            if !line.ends_with(b"\n") {
                self.truncated += 1;
                return Ok(());
            }
            let header: Header = serde_json::from_slice(&line)?;
            if header.version != 2 || header.payload_bytes > BODY_LIMIT {
                return Err("invalid v2 header version or payload_bytes".into());
            }
            let id = self.id.get_or_insert_with(|| header.capture_id.to_owned());
            if header.capture_id != id {
                return Err("capture_id mismatch".into());
            }
            self.bytes += n as u64;

            if header.payload_bytes > 0 {
                body.resize(header.payload_bytes, 0);
                if input.read_exact(&mut body).is_err() {
                    self.truncated += 1;
                    return Ok(());
                }
                self.bytes += header.payload_bytes as u64;
            }

            match header.frame_type {
                "session_info" => {
                    if saw_session_info
                        || header.payload_bytes != 0
                        || header.transport != Some("stdio")
                        || header.sequence.is_some()
                    {
                        return Err("invalid session_info frame".into());
                    }
                    saw_session_info = true;
                    self.state_frames += 1;
                }
                "agent_update" => {
                    if !saw_session_info || header.payload_bytes != 0 || header.sequence.is_some() {
                        return Err("invalid agent_update frame".into());
                    }
                    self.state_frames += 1;
                }
                "event" => {
                    if !saw_session_info {
                        return Err("event arrived before session_info".into());
                    }
                    let seq = header.sequence.ok_or("missing event sequence")?;
                    if seq <= self.sequence {
                        return Err("non-increasing event sequence".into());
                    }
                    self.gaps += seq - self.sequence - 1;
                    self.sequence = seq;
                    match header.kind {
                        Some("capture_started") => self.started = true,
                        Some("capture_ended") => self.ended = true,
                        Some("frame") | Some("omitted") => {
                            match header.direction {
                                Some("client_to_server") => self.requests += 1,
                                Some("server_to_client") => self.replies += 1,
                                _ => return Err("invalid capture direction".into()),
                            }
                            if header.kind == Some("omitted") {
                                self.omitted += 1;
                            } else {
                                self.payloads += 1;
                            }
                        }
                        _ => return Err("unknown event kind".into()),
                    }
                }
                _ => return Err("unknown v2 frame type".into()),
            }
        }
    }

    fn report(&self, count: u64) -> Result<()> {
        if !self.started || self.requests == 0 || self.replies == 0 {
            return Err("receiver needs capture_started and frames in both directions".into());
        }
        if self.requests.max(self.replies) > count {
            return Err("too many captured frames".into());
        }
        println!(
            "Receiver parsed {} capture events (+{} state frames, {:.1} MiB) over {} TCP connections. Agent to server {}/{count}, server to agent {}/{count}, payloads {}, omitted {}, sequence gaps {}, truncated {}, capture ended {}.",
            self.sequence - self.gaps,
            self.state_frames,
            mib(self.bytes),
            self.connections,
            self.requests,
            self.replies,
            self.payloads,
            self.omitted,
            self.gaps,
            self.truncated,
            if self.ended { "yes" } else { "no" }
        );
        let missing = (count - self.requests) + (count - self.replies);
        println!(
            "Missing capture frames: {missing} ({:.5}%).",
            50.0 * missing as f64 / count as f64
        );
        Ok(())
    }
}
