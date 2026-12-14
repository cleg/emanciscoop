use super::{Options, Result, Workload};
use std::{
    fs::{self, File},
    io::{BufWriter, Write},
    time::Duration,
};

const MIB: u64 = 1024 * 1024;

#[cfg(target_os = "macos")]
fn resident(pid: u32) -> Result<u64> {
    let mut info = std::mem::MaybeUninit::<libc::proc_taskinfo>::uninit();
    let size = size_of::<libc::proc_taskinfo>() as i32;
    // SAFETY: proc_pidinfo writes at most size bytes into the matching task struct.
    let n = unsafe {
        libc::proc_pidinfo(
            pid as i32,
            libc::PROC_PIDTASKINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        )
    };
    if n != size {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: the kernel returned the entire structure.
    Ok(unsafe { info.assume_init() }.pti_resident_size)
}

#[cfg(target_os = "linux")]
fn resident(pid: u32) -> Result<u64> {
    let stat = fs::read_to_string(format!("/proc/{pid}/statm"))?;
    let pages: u64 = stat
        .split_whitespace()
        .nth(1)
        .ok_or("missing RSS")?
        .parse()?;
    // SAFETY: sysconf takes a constant selector and no pointers.
    let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    Ok(pages * u64::try_from(size)?)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn resident(pid: u32) -> Result<u64> {
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()?;
    Ok(std::str::from_utf8(&output.stdout)?.trim().parse::<u64>()? * 1024)
}

pub struct Samples {
    file: BufWriter<File>,
    baseline: Option<u64>,
    peak: u64,
    steady_peak: u64,
    last: u64,
    count: Option<u64>,
    progress: Duration,
    pub next: Duration,
}

impl Samples {
    pub fn create(opts: &Options) -> Result<Self> {
        let path = match &opts.csv {
            Some(path) => path.clone(),
            None => {
                fs::create_dir_all("target")?;
                format!("target/stdio-load-rss-{}.csv", uuid::Uuid::new_v4()).into()
            }
        };
        let mut file = BufWriter::new(File::create_new(&path)?);
        println!("RSS CSV: {}", path.display());
        writeln!(file, "validated_requests,elapsed_seconds,rss_bytes")?;
        Ok(Self {
            file,
            baseline: None,
            peak: 0,
            steady_peak: 0,
            last: 0,
            count: None,
            progress: Duration::ZERO,
            next: Duration::ZERO,
        })
    }

    pub fn sample(
        &mut self,
        opts: &Options,
        pid: u32,
        count: u64,
        elapsed: Duration,
        finish: bool,
    ) -> Result<()> {
        if finish && matches!(opts.workload, Workload::Count { .. }) && self.count == Some(count) {
            return Ok(());
        }
        let warmed = match opts.workload {
            Workload::Count { warmup, .. } => {
                let ready = count >= warmup;
                if !finish
                    && !count.is_multiple_of(opts.sample_every)
                    && !(ready && self.baseline.is_none())
                {
                    return Ok(());
                }
                ready
            }
            Workload::Timed { warmup, .. } => {
                if !finish && elapsed < self.next {
                    return Ok(());
                }
                self.next = elapsed.saturating_add(opts.interval);
                if elapsed < warmup {
                    self.next = self.next.min(warmup);
                }
                elapsed >= warmup
            }
        };
        let sampled = std::time::Instant::now();
        for retry in [false, true] {
            let seconds = if retry {
                elapsed.saturating_add(sampled.elapsed())
            } else {
                elapsed
            }
            .as_secs_f64();
            let rss = resident(pid)?;
            self.count = Some(count);
            self.peak = self.peak.max(rss);
            self.last = rss;
            writeln!(self.file, "{count},{seconds:.9},{rss}")?;
            if elapsed >= self.progress {
                self.file.flush()?;
                println!(
                    "{seconds:7.1}s  rss={:6.1} MiB  validated={count}",
                    mib(rss)
                );
                self.progress = elapsed.saturating_add(opts.interval);
            }
            if !warmed || rss == 0 {
                break;
            }
            let base = *self.baseline.get_or_insert(rss);
            self.steady_peak = self.steady_peak.max(rss);
            if rss.saturating_sub(base) <= opts.budget_mib.saturating_mul(MIB) {
                break;
            }
            if retry {
                return Err(format!(
                    "RSS grew by {:.1} MiB above baseline (budget {} MiB, validated={count})",
                    mib(rss - base),
                    opts.budget_mib
                )
                .into());
            }
        }
        Ok(())
    }

    pub fn report(&mut self, process: &str) -> Result<()> {
        self.file.flush()?;
        let base = self.baseline.ok_or("missing post-warmup RSS baseline")?;
        println!(
            "{process} RSS baseline {:.1} MiB, peak {:.1} MiB, final {:.1} MiB, post-warmup peak growth {:.1} MiB.",
            mib(base),
            mib(self.peak),
            mib(self.last),
            mib(self.steady_peak - base)
        );
        Ok(())
    }
}

pub fn mib(bytes: u64) -> f64 {
    bytes as f64 / MIB as f64
}
