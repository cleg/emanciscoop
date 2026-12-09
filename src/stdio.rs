mod framing;

use std::ffi::OsString;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, ChildStdin, Command, ExitCode, ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use crate::capture::{Capture, Direction, EndReason};
use crate::endpoint::{ADDRESS_ENV, TOKEN_ENV};
use framing::Framer;

const BUFFER_BYTES: usize = 16 * 1024;
const POLL_MS: libc::c_int = 25;
const POLL_INTERVAL: Duration = Duration::from_millis(POLL_MS as u64);
const STOP_GRACE: Duration = Duration::from_millis(250);
const DRAIN_GRACE: Duration = Duration::from_secs(2);

struct ProxyOutcome {
    status: Option<ExitStatus>,
    reason: EndReason,
    failure_code: u8,
    termination_signal: Option<libc::c_int>,
}

enum PipeResult {
    ClientInput(io::Result<()>),
    ServerOutput(io::Result<()>),
}

pub fn run(command: Vec<OsString>, capture: Option<Capture>) -> ExitCode {
    let outcome = proxy(&command, capture.as_ref());
    let exit_code = outcome.status.and_then(|status| status.code());
    let child_signal = outcome.status.and_then(|status| status.signal());

    if let Some(capture) = capture {
        capture.finish(outcome.reason, exit_code, child_signal);
    }
    if let Some(signal) = outcome.termination_signal.or(child_signal) {
        let _ = signal_hook::low_level::emulate_default_handler(signal);
        return ExitCode::from((128 + signal) as u8);
    }
    ExitCode::from(exit_code.map_or(outcome.failure_code, |code| code as u8))
}

fn proxy(command: &[OsString], capture: Option<&Capture>) -> ProxyOutcome {
    let (client_in, client_out, pending_signal) = match prepare() {
        Ok(prepared) => prepared,
        Err(error) => {
            eprintln!("emanciscoop: could not prepare stdio transport: {error}");
            return ProxyOutcome {
                status: None,
                reason: EndReason::IoError,
                failure_code: 1,
                termination_signal: None,
            };
        }
    };
    let mut child = match Command::new(&command[0])
        .args(&command[1..])
        .env_remove(ADDRESS_ENV)
        .env_remove(TOKEN_ENV)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
    {
        Ok(child) => child,
        Err(error) => {
            eprintln!("emanciscoop: could not start server: {error}");
            let code = if error.kind() == io::ErrorKind::NotFound {
                127
            } else {
                126
            };
            return ProxyOutcome {
                status: None,
                reason: EndReason::SpawnFailed,
                failure_code: code,
                termination_signal: None,
            };
        }
    };

    let mut server_in = child.stdin.take().expect("piped server stdin");
    let mut server_out = child.stdout.take().expect("piped server stdout");
    let stop_input = Arc::new(AtomicBool::new(false));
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

    let input = thread::spawn({
        let stop_input = Arc::clone(&stop_input);
        let pipe_results = pipe_results.clone();
        move || {
            let result = copy_client(client_in, &mut server_in, &mut request_frames, &stop_input);
            drop(server_in);
            request_frames.into_iter().for_each(Framer::finish);
            let _ = pipe_results.send(PipeResult::ClientInput(result));
        }
    });
    let output = thread::spawn({
        let pipe_results = pipe_results.clone();
        let mut client_out = client_out;
        move || {
            let result = copy_server(&mut server_out, &mut client_out, &mut response_frames);
            drop(server_out);
            response_frames.into_iter().for_each(Framer::finish);
            let _ = pipe_results.send(PipeResult::ServerOutput(result));
        }
    });

    let (status, reason, output_done, termination_signal) =
        supervise(&mut child, &results, &stop_input, &pending_signal);
    stop_input.store(true, Ordering::Relaxed);
    let _ = input.join();
    if output_done {
        let _ = output.join();
    }
    ProxyOutcome {
        status,
        reason,
        failure_code: 1,
        termination_signal,
    }
}

fn prepare() -> io::Result<(File, File, Arc<AtomicUsize>)> {
    let input = File::from(io::stdin().as_fd().try_clone_to_owned()?);
    let output = File::from(io::stdout().as_fd().try_clone_to_owned()?);
    let signal = Arc::new(AtomicUsize::new(0));
    for value in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP, libc::SIGQUIT] {
        signal_hook::flag::register_usize(value, Arc::clone(&signal), value as usize)?;
    }
    Ok((input, output, signal))
}

fn supervise(
    child: &mut Child,
    results: &Receiver<PipeResult>,
    stop_input: &AtomicBool,
    pending_signal: &AtomicUsize,
) -> (Option<ExitStatus>, EndReason, bool, Option<libc::c_int>) {
    let mut status = None;
    let mut input_done = false;
    let mut output_done = false;
    let mut reason = EndReason::ChildExited;
    let mut stop_deadline = None;
    let mut interrupted_signal = None;

    loop {
        let signal = pending_signal.swap(0, Ordering::Relaxed) as libc::c_int;
        if signal != 0 && interrupted_signal.is_none() {
            interrupted_signal = Some(signal);
            reason = EndReason::Interrupted;
            stop_input.store(true, Ordering::Relaxed);
            if status.is_none() {
                // A child we have not reaped still owns this PID.
                unsafe { libc::kill(child.id() as libc::pid_t, signal) };
            }
            stop_deadline = Some(Instant::now() + STOP_GRACE);
        }

        if status.is_none() {
            status = match child.try_wait() {
                Ok(status) => status,
                Err(error) => {
                    eprintln!("emanciscoop: could not wait for server: {error}");
                    let _ = child.kill();
                    return (child.wait().ok(), EndReason::IoError, output_done, None);
                }
            };
            if status.is_some() {
                stop_input.store(true, Ordering::Relaxed);
                if stop_deadline.is_none() {
                    stop_deadline = Some(Instant::now() + DRAIN_GRACE);
                }
            }
        }
        if status.is_some() && input_done && output_done {
            return (status, reason, true, None);
        }
        if stop_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            let mut termination_signal = None;
            if status.is_none() {
                let _ = child.kill();
                status = child.wait().ok();
                termination_signal = interrupted_signal;
            }
            return (status, reason, output_done, termination_signal);
        }

        let (stream, result) = match results.recv_timeout(POLL_INTERVAL) {
            Ok(PipeResult::ClientInput(result)) => {
                input_done = true;
                ("client input", result)
            }
            Ok(PipeResult::ServerOutput(result)) => {
                output_done = true;
                ("server output", result)
            }
            Err(_) => continue,
        };
        if let Err(error) = result {
            eprintln!("emanciscoop: {stream} forwarding failed: {error}");
            if stop_deadline.is_none() {
                reason = EndReason::IoError;
                stop_input.store(true, Ordering::Relaxed);
                if status.is_none() {
                    let _ = child.kill();
                }
                stop_deadline = Some(Instant::now() + STOP_GRACE);
            }
        }
    }
}

fn copy_client(
    mut client: File,
    server: &mut ChildStdin,
    frames: &mut Option<Framer>,
    stop: &AtomicBool,
) -> io::Result<()> {
    set_nonblocking(server.as_fd())?;
    let mut buffer = [0; BUFFER_BYTES];
    while wait_ready(client.as_fd(), libc::POLLIN, Some(stop))? {
        let count = match client.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => count,
            Err(error) if retryable(&error) => continue,
            Err(error) => return Err(error),
        };
        let bytes = &buffer[..count];
        // Observe before making the terminating newline visible to the peer.
        if let Some(frames) = frames {
            frames.push(bytes);
        }
        match write_bytes(server, bytes, Some(stop)) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::BrokenPipe => return Ok(()),
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn copy_server(
    mut server: impl Read,
    client: &mut File,
    frames: &mut Option<Framer>,
) -> io::Result<()> {
    let mut buffer = [0; BUFFER_BYTES];
    loop {
        let count = match server.read(&mut buffer) {
            Ok(0) => return Ok(()),
            Ok(count) => count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        let bytes = &buffer[..count];
        if let Some(frames) = frames {
            frames.push(bytes);
        }
        write_bytes(client, bytes, None)?;
    }
}

fn write_bytes(
    writer: &mut (impl AsFd + Write),
    mut bytes: &[u8],
    stop: Option<&AtomicBool>,
) -> io::Result<()> {
    while !bytes.is_empty() && !stop_requested(stop) {
        match writer.write(bytes) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(count) => {
                bytes = &bytes[count..];
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                if !wait_ready(writer.as_fd(), libc::POLLOUT, stop)? {
                    break;
                }
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn retryable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
    )
}

fn set_nonblocking(fd: BorrowedFd<'_>) -> io::Result<()> {
    let fd = fd.as_raw_fd();
    // This is Scoop's write end of the child pipe, independent of the child's read end.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags == -1 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn stop_requested(stop: Option<&AtomicBool>) -> bool {
    stop.is_some_and(|stop| stop.load(Ordering::Relaxed))
}

fn wait_ready(
    fd: BorrowedFd<'_>,
    events: libc::c_short,
    stop: Option<&AtomicBool>,
) -> io::Result<bool> {
    let mut descriptor = libc::pollfd {
        fd: fd.as_raw_fd(),
        events,
        revents: 0,
    };
    while !stop_requested(stop) {
        // The descriptor stays borrowed throughout poll.
        let ready = unsafe { libc::poll(&mut descriptor, 1, POLL_MS) };
        if ready > 0 {
            return Ok(!stop_requested(stop));
        }
        if ready == -1 {
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }
    Ok(false)
}
