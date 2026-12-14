//! Drive synthetic JSON-RPC traffic through Scoop and sample its RSS.
mod options;
mod receiver;
mod rss;
mod traffic;

use options::{Capture, Options, Workload};
use rss::Samples;
use std::{
    env,
    io::{self, Read},
    process::{Child, Command, ExitCode, Stdio},
    thread,
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("Load test failed: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<()> {
    if env::args_os().nth(1).as_deref() == Some("--echo-worker".as_ref()) {
        let size = options::positive(&env::args_os().nth(2).ok_or("missing payload size")?)?;
        return traffic::echo(size.try_into()?);
    }
    let opts = options::parse()?;
    let worker = env::current_exe()?;
    let mut cmd = if let Some(path) = &opts.scoop {
        let mut cmd = Command::new(path);
        cmd.args([
            "stdio",
            "--server",
            "load-test",
            "--endpoint",
            "emancipe",
            "--max-frame-bytes",
        ])
        .arg(opts.frame_limit.to_string());
        if opts.diagnostics {
            cmd.arg("--diagnostics");
        }
        cmd.arg("--").arg(worker);
        cmd
    } else {
        Command::new(worker)
    };
    cmd.arg("--echo-worker")
        .arg(opts.payload.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    let mut samples = Samples::create(&opts)?;
    let receiver = receiver::Receiver::configure(&mut cmd, opts.capture)?;
    let mut child = cmd.spawn()?;
    let result = traffic::drive(&opts, &mut child, &mut samples).and_then(|count| {
        shutdown(&mut child, opts.timeout)?;
        Ok(count)
    });
    if result.is_err() && matches!(child.try_wait(), Ok(None)) {
        // Give Scoop a chance to stop its worker before forcing termination.
        unsafe {
            libc::kill(child.id() as i32, libc::SIGTERM);
        }
        drop(child.stdin.take());
        drop(child.stdout.take());
        if wait(&mut child, Instant::now(), Duration::from_secs(3)).is_err() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
    receiver.finish(opts.timeout, result?)
}

fn shutdown(child: &mut Child, timeout: Duration) -> Result<()> {
    drop(child.stdin.take());
    let start = Instant::now();
    let mut stdout = child.stdout.take().unwrap();
    loop {
        match stdout.read(&mut [0]) {
            Ok(0) => break,
            Ok(_) => return Err("unexpected response after final request".into()),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) => {}
            Err(e) => return Err(e.into()),
        }
        if start.elapsed() >= timeout {
            return Err("stdout did not close".into());
        }
        thread::sleep(Duration::from_millis(1));
    }
    wait(child, start, timeout)
}

fn wait(child: &mut Child, start: Instant, timeout: Duration) -> Result<()> {
    loop {
        if let Some(status) = child.try_wait()? {
            return if status.success() {
                Ok(())
            } else {
                Err(format!("child exited with {status}").into())
            };
        }
        if start.elapsed() >= timeout {
            return Err("child did not exit".into());
        }
        thread::sleep(Duration::from_millis(2));
    }
}
