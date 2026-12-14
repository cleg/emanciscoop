use super::{Options, Result, Samples, Workload, rss::mib};
use std::{
    io::{self, BufRead, BufReader, Read, Write},
    os::fd::AsRawFd,
    process::Child,
    time::{Duration, Instant},
};

struct Frames {
    request: String,
    response: String,
}

impl Frames {
    fn new(size: usize) -> Result<Self> {
        let mut payload = String::new();
        payload.try_reserve_exact(size)?;
        payload.extend(std::iter::repeat_n('x', size));
        Ok(Self {
            request: r#","method":"tools/call","params":{"name":"echo","arguments":{"text":""#
                .to_owned()
                + &payload
                + "\"}}}\n",
            response: r#","result":{"content":[{"type":"text","text":""#.to_owned()
                + &payload
                + "\"}]}}\n",
        })
    }
}

fn frame(buf: &mut Vec<u8>, id: u64, body: &str) {
    buf.clear();
    write!(buf, "{{\"jsonrpc\":\"2.0\",\"id\":{id}").unwrap();
    buf.extend_from_slice(body.as_bytes());
}

// Validate the whole synthetic request, including the ID, instead of parsing
// and re-encoding an arbitrary JSON document on every round trip.
pub fn echo(size: usize) -> Result<()> {
    let frames = Frames::new(size)?;
    let mut input = BufReader::with_capacity(65536, io::stdin().lock());
    let mut output = io::stdout().lock();
    let mut expected = Vec::new();
    let mut buf = Vec::new();
    let mut id = 0;
    while !input.fill_buf()?.is_empty() {
        frame(&mut expected, id, &frames.request);
        buf.resize(expected.len(), 0);
        input.read_exact(&mut buf)?;
        if buf != expected {
            return Err(format!("unexpected request at id={id}").into());
        }
        frame(&mut buf, id, &frames.response);
        output.write_all(&buf)?;
        output.flush()?;
        id += 1;
    }
    Ok(())
}

fn nonblocking(pipe: &impl AsRawFd) -> io::Result<()> {
    let fd = pipe.as_raw_fd();
    // Only change the private client ends of the pipes created by Command.
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFL);
        if flags < 0 || libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

fn wait(read: i32, write: Option<i32>, timeout: Duration) -> io::Result<()> {
    let mut fds = [
        libc::pollfd {
            fd: read,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: write.unwrap_or(-1),
            events: libc::POLLOUT,
            revents: 0,
        },
    ];
    let ms = timeout.as_nanos().div_ceil(1_000_000).min(i32::MAX as _) as i32;
    // SAFETY: both descriptors remain live for the duration of poll.
    if unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as _, ms) } < 0 {
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
    Ok(())
}

fn available(n: io::Result<usize>) -> io::Result<usize> {
    match n {
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
            ) =>
        {
            Ok(0)
        }
        Ok(0) => Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "child pipe closed early",
        )),
        other => other,
    }
}

pub fn drive(opts: &Options, child: &mut Child, samples: &mut Samples) -> Result<u64> {
    let pid = child.id();
    let stdin = child.stdin.as_mut().unwrap();
    let stdout = child.stdout.as_mut().unwrap();
    nonblocking(stdin)?;
    nonblocking(stdout)?;
    let frames = Frames::new(opts.payload)?;
    let mut request = Vec::new();
    let mut expected = Vec::new();
    let mut chunk = [0; 65536];
    let (mut sent, mut received, mut bytes) = (0u64, 0u64, 0u64);
    let (mut written, mut matched) = (0, 0);
    let start = Instant::now();
    let mut last = Duration::ZERO;
    loop {
        let elapsed = start.elapsed();
        let mut delay = opts.timeout.saturating_sub(elapsed.saturating_sub(last));
        if delay.is_zero() {
            return Err(format!("response timeout (sent={sent}, validated={received})").into());
        }
        let complete = match opts.workload {
            Workload::Count { requests, .. } => sent == requests,
            Workload::Timed { duration, .. } => {
                samples.sample(opts, pid, received, elapsed, false)?;
                delay = delay.min(samples.next.saturating_sub(elapsed));
                if elapsed < duration {
                    delay = delay.min(duration - elapsed);
                }
                elapsed >= duration
            }
        };
        if complete && written == 0 && sent == received {
            break;
        }
        let can_write = written != 0 || (!complete && sent - received < opts.window);
        let mut progress = false;
        if can_write {
            if request.is_empty() {
                frame(&mut request, sent, &frames.request);
            }
            let n = available(stdin.write(&request[written..]))?;
            bytes += n as u64;
            progress = n != 0;
            written += n;
            if written == request.len() {
                sent += 1;
                written = 0;
                request.clear();
            }
        }
        let n = available(stdout.read(&mut chunk))?;
        bytes += n as u64;
        let mut input = &chunk[..n];
        while !input.is_empty() {
            if matched == 0 {
                frame(&mut expected, received, &frames.response);
            }
            let take = input.len().min(expected.len() - matched);
            if received >= sent || input[..take] != expected[matched..matched + take] {
                return Err(format!("unexpected response at id={received}").into());
            }
            matched += take;
            input = &input[take..];
            if matched == expected.len() {
                matched = 0;
                received += 1;
                last = start.elapsed();
                if matches!(opts.workload, Workload::Count { .. }) {
                    samples.sample(opts, pid, received, last, false)?;
                }
            }
        }
        // Avoid polling before every message when either pipe is making progress.
        if !progress && n == 0 {
            wait(
                stdout.as_raw_fd(),
                can_write.then(|| stdin.as_raw_fd()),
                delay,
            )?;
        }
    }
    if received == 0 {
        return Err("no round trips completed".into());
    }
    let elapsed = start.elapsed();
    samples.sample(opts, pid, received, elapsed, true)?;
    let seconds = elapsed.as_secs_f64();
    print!(
        "Validated {received} round trips in {seconds:.3}s ({:.0}/s, {:.1} MiB/s combined stdio). ",
        received as f64 / seconds,
        mib(bytes) / seconds
    );
    samples.report(if opts.scoop.is_some() {
        "Scoop"
    } else {
        "Worker"
    })?;
    Ok(received)
}
