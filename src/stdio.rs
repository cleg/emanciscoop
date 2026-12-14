mod framing;
#[cfg(target_os = "macos")]
mod pipe_space;

use std::ffi::OsString;
use std::fs::File;
use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Child, Command, ExitCode, ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use crate::capture::{Capture, Direction, EndReason};
use crate::endpoint::{ADDRESS_ENV, TOKEN_ENV};
use framing::Framer;

const BUFFER_BYTES: usize = 16 * 1024;
const SIGNAL_GRACE: Duration = Duration::from_secs(2);
const DRAIN_GRACE: Duration = Duration::from_secs(2);

struct ProxyOutcome {
    status: Option<ExitStatus>,
    reason: EndReason,
    failure_code: u8,
    termination_signal: Option<libc::c_int>,
    stdout_drain_incomplete: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CopyOutcome {
    Eof,
    Cancelled,
}

enum PipeResult {
    ClientInput(io::Result<CopyOutcome>),
    ServerOutput(io::Result<CopyOutcome>),
}

pub fn run(command: Vec<OsString>, capture: Option<Capture>) -> ExitCode {
    let outcome = proxy(&command, capture.as_ref());
    let exit_code = outcome.status.and_then(|status| status.code());
    let child_signal = outcome.status.and_then(|status| status.signal());

    if let Some(capture) = capture {
        capture.finish(
            outcome.reason,
            exit_code,
            child_signal,
            outcome.stdout_drain_incomplete,
        );
    }
    if let Some(signal) = outcome.termination_signal.or(child_signal) {
        if matches!(
            signal,
            libc::SIGINT | libc::SIGTERM | libc::SIGHUP | libc::SIGPIPE
        ) {
            let _ = signal_hook::low_level::emulate_default_handler(signal);
        }
        return ExitCode::from((128 + signal) as u8);
    }
    ExitCode::from(exit_code.map_or(outcome.failure_code, |code| code as u8))
}

fn proxy(command: &[OsString], capture: Option<&Capture>) -> ProxyOutcome {
    match forward(command, capture) {
        Ok(outcome) => outcome,
        Err(error) => {
            let _ = writeln!(io::stderr(), "emanciscoop: stdio transport failed: {error}");
            ProxyOutcome {
                status: None,
                reason: EndReason::IoError,
                failure_code: 1,
                termination_signal: None,
                stdout_drain_incomplete: true,
            }
        }
    }
}

fn forward(command: &[OsString], capture: Option<&Capture>) -> io::Result<ProxyOutcome> {
    let client_in = File::from(io::stdin().as_fd().try_clone_to_owned()?);
    let client_out = File::from(io::stdout().as_fd().try_clone_to_owned()?);
    let wake = SupervisorWake::new()?;
    let mut child = match Command::new(&command[0])
        .args(&command[1..])
        .env_remove(ADDRESS_ENV)
        .env_remove(TOKEN_ENV)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .process_group(0)
        .spawn()
    {
        Ok(child) => child,
        Err(error) => {
            let _ = writeln!(io::stderr(), "emanciscoop: could not start server: {error}");
            return Ok(ProxyOutcome {
                status: None,
                reason: EndReason::SpawnFailed,
                failure_code: if error.kind() == io::ErrorKind::NotFound {
                    127
                } else {
                    126
                },
                termination_signal: None,
                stdout_drain_incomplete: false,
            });
        }
    };

    let result = forward_pipes(&mut child, client_in, client_out, capture, &wake);
    if result.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    result
}

fn forward_pipes(
    child: &mut Child,
    mut client_in: File,
    mut client_out: File,
    capture: Option<&Capture>,
    wake: &SupervisorWake,
) -> io::Result<ProxyOutcome> {
    let (stop_input, input_stop) = UnixStream::pair()?;
    let (stop_output, output_stop) = UnixStream::pair()?;
    let mut input_notice = wake.sender.try_clone()?;
    let mut output_notice = wake.sender.try_clone()?;
    let mut server_in = child.stdin.take().expect("piped server stdin");
    let mut server_out = child.stdout.take().expect("piped server stdout");
    set_nonblocking(server_in.as_fd())?;
    set_nonblocking(server_out.as_fd())?;
    let (pipe_results, results) = mpsc::channel();
    let mut request_frames = capture.map(|capture| {
        Framer::new(
            capture.observer(),
            Direction::ClientToServer,
            capture.max_frame_bytes(),
        )
    });
    let mut response_frames = capture.map(|capture| {
        Framer::new(
            capture.observer(),
            Direction::ServerToClient,
            capture.max_frame_bytes(),
        )
    });

    thread::scope(|scope| {
        let input = thread::Builder::new()
            .name("scoop-stdin".into())
            .spawn_scoped(scope, {
                let pipe_results = pipe_results.clone();
                move || {
                    let mut result = copy(
                        &mut client_in,
                        &mut server_in,
                        Output::Nonblocking,
                        &mut request_frames,
                        &input_stop,
                    );
                    if result
                        .as_ref()
                        .is_err_and(|error| error.kind() == io::ErrorKind::BrokenPipe)
                    {
                        result = Ok(CopyOutcome::Eof);
                    }
                    drop(server_in);
                    request_frames.into_iter().for_each(Framer::finish);
                    let _ = pipe_results.send(PipeResult::ClientInput(result));
                    let _ = input_notice.write(&[0]);
                }
            })?;
        let output = thread::Builder::new()
            .name("scoop-stdout".into())
            .spawn_scoped(scope, move || {
                let output = Output::client(client_out.as_fd(), &output_stop);
                let result = copy(
                    &mut server_out,
                    &mut client_out,
                    output,
                    &mut response_frames,
                    &output_stop,
                );
                drop(server_out);
                response_frames.into_iter().for_each(Framer::finish);
                let _ = pipe_results.send(PipeResult::ServerOutput(result));
                let _ = output_notice.write(&[0]);
            });
        let (output, outcome) = match output {
            Ok(output) => (Some(output), supervise(child, &results, &stop_input, wake)),
            Err(error) => (None, Err(error)),
        };
        let _ = stop_input.shutdown(Shutdown::Write);
        let _ = stop_output.shutdown(Shutdown::Write);
        let _ = input.join();
        if let Some(output) = output {
            let _ = output.join();
        }
        outcome
    })
}

struct SupervisorWake {
    receiver: UnixStream,
    sender: UnixStream,
    pending_signal: Arc<AtomicUsize>,
    registrations: Vec<signal_hook::SigId>,
}

impl SupervisorWake {
    fn new() -> io::Result<Self> {
        let (receiver, sender) = UnixStream::pair()?;
        receiver.set_nonblocking(true)?;
        sender.set_nonblocking(true)?;
        let mut wake = Self {
            receiver,
            sender,
            pending_signal: Arc::new(AtomicUsize::new(0)),
            registrations: Vec::new(),
        };
        for signal in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP, libc::SIGQUIT] {
            wake.registrations.push(signal_hook::flag::register_usize(
                signal,
                Arc::clone(&wake.pending_signal),
                signal as usize,
            )?);
            wake.registrations
                .push(signal_hook::low_level::pipe::register(
                    signal,
                    wake.sender.try_clone()?,
                )?);
        }
        wake.registrations
            .push(signal_hook::low_level::pipe::register(
                libc::SIGCHLD,
                wake.sender.try_clone()?,
            )?);
        Ok(wake)
    }

    fn clear(&self) -> io::Result<()> {
        let mut reader = &self.receiver;
        loop {
            match reader.read(&mut [0; 64]) {
                Ok(0) => return Ok(()),
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }
}

impl Drop for SupervisorWake {
    fn drop(&mut self) {
        for registration in self.registrations.drain(..) {
            signal_hook::low_level::unregister(registration);
        }
    }
}

fn supervise(
    child: &mut Child,
    results: &Receiver<PipeResult>,
    stop_input: &UnixStream,
    wake: &SupervisorWake,
) -> io::Result<ProxyOutcome> {
    let mut status = None;
    let mut input_done = false;
    let mut output_done = false;
    let mut output_drained = false;
    let mut reason = EndReason::ChildExited;
    let mut deadline = None;
    let mut interrupted_signal = None;
    let mut termination_signal = None;

    loop {
        wake.clear()?;
        let signal = wake.pending_signal.swap(0, Ordering::Relaxed) as libc::c_int;
        if signal != 0 {
            if interrupted_signal.is_none() {
                interrupted_signal = Some(signal);
                reason = EndReason::Interrupted;
                let _ = stop_input.shutdown(Shutdown::Write);
                if status.is_none() {
                    // A child we have not reaped still owns this PID.
                    unsafe { libc::kill(child.id() as libc::pid_t, signal) };
                }
                deadline = Some(Instant::now() + SIGNAL_GRACE);
            } else if status.is_none() {
                let _ = child.kill();
                status = Some(child.wait()?);
                termination_signal = Some(signal);
                break;
            }
        }

        if status.is_none() {
            status = child.try_wait()?;
            if status.is_some() {
                let _ = stop_input.shutdown(Shutdown::Write);
                deadline.get_or_insert_with(|| Instant::now() + DRAIN_GRACE);
            }
        }

        for result in results.try_iter() {
            let (stream, result) = match result {
                PipeResult::ClientInput(result) => {
                    input_done = true;
                    ("client input", result)
                }
                PipeResult::ServerOutput(result) => {
                    output_done = true;
                    output_drained = matches!(result, Ok(CopyOutcome::Eof));
                    ("server output", result)
                }
            };
            if let Err(error) = result {
                let _ = writeln!(
                    io::stderr(),
                    "emanciscoop: {stream} forwarding failed: {error}"
                );
                if interrupted_signal.is_none() {
                    reason = EndReason::IoError;
                    let _ = stop_input.shutdown(Shutdown::Write);
                    if status.is_none() {
                        let _ = child.kill();
                        status = Some(child.wait()?);
                    }
                    deadline.get_or_insert_with(|| Instant::now() + DRAIN_GRACE);
                }
            }
        }

        if status.is_some() && input_done && output_done {
            break;
        }
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            if status.is_none() {
                let _ = child.kill();
                status = Some(child.wait()?);
                termination_signal = interrupted_signal;
            }
            break;
        }
        poll(
            &mut [descriptor(wake.receiver.as_fd(), libc::POLLIN)],
            deadline,
        )?;
    }

    Ok(ProxyOutcome {
        status,
        reason,
        failure_code: 1,
        termination_signal,
        stdout_drain_incomplete: !output_drained,
    })
}

enum Output {
    Nonblocking,
    Poll,
    #[cfg(target_os = "macos")]
    Pipe(std::os::fd::OwnedFd),
}

impl Output {
    fn client(_fd: BorrowedFd<'_>, _stop: &UnixStream) -> Self {
        #[cfg(target_os = "macos")]
        if let Some(queue) = pipe_space::watch(_fd, _stop) {
            return Self::Pipe(queue);
        }
        Self::Poll
    }

    fn writable(&self, fd: BorrowedFd<'_>, stop: &UnixStream) -> io::Result<usize> {
        match self {
            Self::Nonblocking => Ok(BUFFER_BYTES),
            Self::Poll if wait_ready(fd, libc::POLLOUT, stop)? => Ok(libc::PIPE_BUF),
            Self::Poll => Ok(0),
            #[cfg(target_os = "macos")]
            Self::Pipe(queue) => pipe_space::wait(queue),
        }
    }
}

fn copy(
    source: &mut (impl AsFd + Read),
    destination: &mut (impl AsFd + Write),
    output: Output,
    frames: &mut Option<Framer>,
    stop: &UnixStream,
) -> io::Result<CopyOutcome> {
    let mut buffer = [0; BUFFER_BYTES];
    while wait_ready(source.as_fd(), libc::POLLIN, stop)? {
        let count = match source.read(&mut buffer) {
            Ok(0) => return Ok(CopyOutcome::Eof),
            Ok(count) => count,
            Err(error) if retryable(&error) => continue,
            Err(error) => return Err(error),
        };
        let mut bytes = &buffer[..count];
        // Observe before making the terminating newline visible to the peer.
        if let Some(frames) = frames {
            frames.push(bytes);
        }
        while !bytes.is_empty() {
            let limit = output.writable(destination.as_fd(), stop)?;
            if limit == 0 {
                return Ok(CopyOutcome::Cancelled);
            }
            let chunk = &bytes[..bytes.len().min(limit)];
            match destination.write(chunk) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(written) => bytes = &bytes[written..],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    if !wait_ready(destination.as_fd(), libc::POLLOUT, stop)? {
                        return Ok(CopyOutcome::Cancelled);
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }
    Ok(CopyOutcome::Cancelled)
}

fn retryable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
    )
}

fn set_nonblocking(fd: BorrowedFd<'_>) -> io::Result<()> {
    let fd = fd.as_raw_fd();
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags == -1 {
        return Err(io::Error::last_os_error());
    }
    if flags & libc::O_NONBLOCK == 0
        && unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } == -1
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn wait_ready(fd: BorrowedFd<'_>, events: libc::c_short, stop: &UnixStream) -> io::Result<bool> {
    let mut fds = [
        descriptor(fd, events),
        descriptor(stop.as_fd(), libc::POLLIN),
    ];
    poll(&mut fds, None)?;
    Ok(fds[1].revents == 0)
}

fn descriptor(fd: BorrowedFd<'_>, events: libc::c_short) -> libc::pollfd {
    libc::pollfd {
        fd: fd.as_raw_fd(),
        events,
        revents: 0,
    }
}

fn poll(fds: &mut [libc::pollfd], deadline: Option<Instant>) -> io::Result<()> {
    loop {
        let timeout = deadline.map_or(-1, |deadline| {
            let remaining = deadline.saturating_duration_since(Instant::now());
            remaining
                .as_nanos()
                .div_ceil(1_000_000)
                .min(libc::c_int::MAX as u128) as libc::c_int
        });
        // The descriptors remain open for the duration of the call.
        if unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, timeout) } >= 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}
